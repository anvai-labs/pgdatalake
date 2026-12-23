//! PostgreSQL column views live for one pull. Count additional storage,
//! including the descriptors for every projected occurrence. Arrow backing
//! and the live index already belong to the retained batch.
use super::PgDatalakeBatchColumn;
use crate::parquet::column_budget;
use arrow::record_batch::RecordBatch;
use std::alloc::Layout;

fn required(batch: &RecordBatch) -> Option<usize> {
    let descriptors = Layout::array::<PgDatalakeBatchColumn>(batch.num_columns()).ok()?;
    column_budget::required(batch, 0..batch.num_columns())?.checked_add(descriptors.size())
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
    use crate::parquet::{BatchColumnView, BatchSpan, ParquetRows};
    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array,
        Int32Array, Int64Array, LargeBinaryArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt32Array,
    };
    use arrow::array::{Decimal128Array, LargeStringArray, StringArray};
    use arrow::datatypes::DataType;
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
            let views = ParquetRows::batch_columns(&batch, 0..1, &[], &[0, 1]).unwrap();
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
    fn unknown_renderers_are_refused() {
        let batch =
            RecordBatch::try_from_iter([("c", Arc::new(UInt32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(admit(&batch, usize::MAX).is_err());
    }

    /// Few live rows take another pass than many. Both must give every live
    /// row the value that went in, or its NULL, out of a sliced array too.
    #[test]
    fn a_batch_converts_to_the_values_that_went_in() {
        use arrow::array::*;
        const SKIP: u8 = 5;
        const ROWS: u8 = 40;
        let some = |value: u8| value % 7 != 3;
        macro_rules! column {
            ($array:ty, $value:expr, $text:expr) => {
                (
                    Arc::new(
                        (0..SKIP + ROWS)
                            .map(|value| some(value).then(|| $value(value)))
                            .collect::<$array>(),
                    ) as ArrayRef,
                    Box::new($text) as Box<dyn Fn(u8) -> String>,
                )
            };
        }
        // Numbers on both sides of zero, texts longer than a length byte holds.
        let signed = |value: u8| i32::from(value) - 20;
        let number = |value: u8| signed(value).to_string();
        let second = |value: u8| match value {
            0..=19 => format!("1969-12-31 23:59:{:02}.000000+00", value + 40),
            _ => format!("1970-01-01 00:00:{:02}.000000+00", value - 20),
        };
        let day = |value: u8| match value {
            0..=19 => format!("1969-12-{:02}", value + 12),
            _ => format!("1970-01-{:02}", value - 19),
        };
        let word = |value: u8| format!("v{value}").repeat(200);
        let bytes = |value: u8| [&[value, 0, 1][..], &[255; 300]].concat();
        let hex = |value: u8| format!("\\x{value:02x}0001{}", "ff".repeat(300));
        // One value too wide for the fast form, or none.
        let decimal = |wide: Option<u8>| {
            let unscaled = move |value: u8| {
                i128::from(signed(value)) - wide.map_or(0, |w| i128::from(w == value) << 64)
            };
            let (array, text) = column!(Decimal128Array, unscaled, move |value| {
                let sign = if unscaled(value) < 0 { "-" } else { "" };
                let digits = format!("{:03}", unscaled(value).unsigned_abs());
                let (whole, rest) = digits.split_at(digits.len() - 2);
                format!("{sign}{whole}.{rest}")
            });
            let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let array = array.clone().with_precision_and_scale(38, 2).unwrap();
            (Arc::new(array) as ArrayRef, text)
        };
        let uuids = (0..SKIP + ROWS).map(|value| some(value).then_some([value; 16]));
        let uuids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids, 16).unwrap();
        let uuid = |value: u8| {
            let two = format!("{value:02x}{value:02x}");
            format!("{two}{two}-{two}-{two}-{two}-{two}{two}{two}")
        };
        let long = |value: u8| i64::from(signed(value));
        let columns = [
            column!(BooleanArray, |value| value & 1 == 0, |value: u8| {
                ["t", "f"][usize::from(value & 1)].into()
            }),
            column!(Int32Array, signed, number),
            column!(Int64Array, long, number),
            column!(Float32Array, |value| f32::from(value) - 20.0, number),
            column!(Float64Array, |value| f64::from(value) - 20.0, number),
            column!(Date32Array, signed, day),
            column!(TimestampSecondArray, long, second),
            column!(
                TimestampMillisecondArray,
                |value| long(value) * 1_000,
                second
            ),
            column!(
                TimestampMicrosecondArray,
                |value| long(value) * 1_000_000,
                second
            ),
            column!(
                TimestampNanosecondArray,
                |value| long(value) * 1_000_000_000,
                second
            ),
            column!(
                Time64MicrosecondArray,
                |value| i64::from(value) * 1_000_000,
                |value| format!("00:00:{value:02}.000000")
            ),
            column!(StringArray, word, word),
            column!(LargeStringArray, word, word),
            column!(BinaryArray, bytes, hex),
            column!(LargeBinaryArray, bytes, hex),
            (Arc::new(uuids) as ArrayRef, Box::new(uuid)),
            decimal(None),
            decimal(Some(35)),
            decimal(Some(36)),
        ];
        let every: Vec<u32> = (0..u32::from(ROWS)).collect();
        for (column, text) in columns {
            let kind = column.data_type().clone();
            let sliced = column.slice(SKIP.into(), ROWS.into());
            let batch = RecordBatch::try_from_iter([("c", sliced)]).unwrap();
            // Below a quarter of the rows, with NULLs among them, at it, and all.
            for live in [
                &[2, 3, 5, 30][..],
                &[3, 4, 5, 9, 10, 11, 12, 30, 31, 39],
                &every,
            ] {
                let views = ParquetRows::batch_columns(&batch, 0..1, &["c".into()], live).unwrap();
                for row in live.iter().map(|&row| row as usize) {
                    let value = SKIP + u8::try_from(row).unwrap();
                    // SAFETY: `batch` keeps the arrays the view leads into.
                    let got = (views[0].nulls[row] == 0)
                        .then(|| unsafe { super::super::render_batch_cell(&views[0], row) });
                    let got = got.map(|text| text.into_string().unwrap());
                    assert_eq!(got, some(value).then(|| text(value)), "{kind} row {row}");
                    // Its text form wraps to 32 bits. PostgreSQL reads the number.
                    if kind == DataType::Date32 && some(value) {
                        assert_eq!(views[0].i64s[row], i64::from(signed(value)));
                    }
                }
            }
        }
    }
}
