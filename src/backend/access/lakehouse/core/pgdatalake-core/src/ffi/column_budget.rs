//! PostgreSQL column views live for one pull. Count additional storage,
//! including the descriptors for every projected occurrence. Arrow backing
//! and the live index already belong to the retained batch.
use super::PgDatalakeBatchColumn;
use crate::parquet::{decimal128_len, BatchColumnView, BatchSpan};
use arrow::array::{Decimal128Array, LargeStringArray, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use std::alloc::Layout;

#[derive(Default)]
struct Required(usize);

impl Required {
    fn add<T>(&mut self, count: usize) -> Option<()> {
        let bytes = Layout::array::<T>(count).ok()?.size();
        self.0 = self.0.checked_add(bytes)?;
        Some(())
    }

    fn strings(&mut self, rows: usize) -> Option<()> {
        self.add::<String>(rows)?;
        self.add::<BatchSpan>(rows)
    }
}

// Keep in step with ParquetRows::batch_columns. Unknown renderers have
// no bound yet. Never construct a temporary view to measure its size.
fn required(batch: &RecordBatch) -> Option<usize> {
    let mut bytes = Required::default();
    bytes.add::<BatchColumnView>(batch.num_columns())?;
    bytes.add::<PgDatalakeBatchColumn>(batch.num_columns())?;
    let rows = batch.num_rows();
    for col in batch.columns() {
        bytes.add::<u8>(rows)?; // per-row null flags, including deleted rows
        match col.data_type() {
            DataType::Int64 | DataType::Date64 | DataType::Float64 => {}
            DataType::Boolean => bytes.add::<u8>(rows)?,
            DataType::Int32 | DataType::Date32 | DataType::Timestamp(_, _) => {
                bytes.add::<i64>(rows)?;
            }
            DataType::Float32 => bytes.add::<f64>(rows)?,
            DataType::Binary | DataType::LargeBinary => bytes.add::<BatchSpan>(rows)?,
            DataType::Utf8 => {
                bytes.strings(rows)?;
                let values = col.as_any().downcast_ref::<StringArray>()?;
                for value in values.iter().flatten() {
                    bytes.add::<u8>(value.len())?;
                }
            }
            DataType::LargeUtf8 => {
                bytes.strings(rows)?;
                let values = col.as_any().downcast_ref::<LargeStringArray>()?;
                for value in values.iter().flatten() {
                    bytes.add::<u8>(value.len())?;
                }
            }
            DataType::Decimal128(_, scale) if *scale >= 0 => {
                let values = col.as_any().downcast_ref::<Decimal128Array>()?;
                if values.iter().flatten().all(|v| i64::try_from(v).is_ok()) {
                    bytes.add::<i64>(rows)?;
                } else {
                    // The speculative i64 vector is smaller and is freed
                    // before the rendered representation is allocated.
                    bytes.strings(rows)?;
                    for value in values.iter().flatten() {
                        bytes.add::<u8>(decimal128_len(value, *scale))?;
                    }
                }
            }
            _ => return None,
        }
    }
    Some(bytes.0)
}

pub(super) fn admit(batch: &RecordBatch, limit: usize) -> Result<(), String> {
    let bytes = required(batch).ok_or("view size unknown or too large")?;
    if bytes > limit {
        return Err(format!("view needs {bytes} bytes, limit {limit}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::ParquetRows;
    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array,
        Int32Array, Int64Array, LargeBinaryArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
    };
    use std::sync::Arc;

    #[test]
    fn funded_views_match_allocated_capacities_on_both_decimal_paths() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![1., 2.])),
            Arc::new(Date64Array::from(vec![1, 2])),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Float32Array::from(vec![1., 2.])),
            Arc::new(Date32Array::from(vec![1, 2])),
            Arc::new(TimestampSecondArray::from(vec![1, 2])),
            Arc::new(TimestampMillisecondArray::from(vec![1, 2])),
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2])),
            Arc::new(TimestampNanosecondArray::from(vec![1, 2])),
            Arc::new(BinaryArray::from(vec![b"a\0b".as_slice(), b""])),
            Arc::new(LargeBinaryArray::from(vec![b"abc".as_slice(), b"d"])),
            Arc::new(StringArray::from(vec![Some("prefix"), None, Some("é")]).slice(1, 2)),
            Arc::new(LargeStringArray::from(vec!["", "exact"])),
            Arc::new(
                Decimal128Array::from(vec![Some(45), None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(-1), Some(i128::from(i64::MAX) + 1)])
                    .with_precision_and_scale(38, 21)
                    .unwrap(),
            ),
        ];
        for column in columns {
            let batch = RecordBatch::try_from_iter([("c", column.clone())]).unwrap();
            let views = ParquetRows::batch_columns(&batch, 0..1, &[]).unwrap();
            let v = &views[0];
            let borrowed = matches!(
                column.data_type(),
                DataType::Int64 | DataType::Float64 | DataType::Date64
            );
            let mut measured = views.capacity() * size_of::<BatchColumnView>()
                + size_of::<PgDatalakeBatchColumn>()
                + v.nulls.capacity()
                + v.bools.capacity()
                + v.spans.capacity() * size_of::<BatchSpan>()
                + v.rendered.capacity() * size_of::<String>()
                + v.rendered.iter().map(String::capacity).sum::<usize>();
            if !borrowed {
                measured += v.i64s.inner().capacity() + v.f64s.inner().capacity();
            }
            assert_eq!(required(&batch), Some(measured), "{:?}", column.data_type());
            assert!(admit(&batch, measured).is_ok());
            assert!(admit(&batch, measured - 1).is_err());
        }
    }

    #[test]
    fn unknown_renderers_and_byte_overflow_are_refused() {
        let batch =
            RecordBatch::try_from_iter([("c", Arc::new(UInt32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(admit(&batch, usize::MAX).is_err());
        assert!(Required::default().add::<BatchSpan>(usize::MAX).is_none());
        assert!(Required(usize::MAX).add::<u8>(1).is_none());
    }
}
