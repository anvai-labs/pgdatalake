//! Additional Rust view storage for the selected columns, including
//! repeated fields. Excludes the input Arrow buffers and live indices.
use super::{decimal128_len, BatchColumnView, BatchSpan};
use crate::memory::front::{self, ExecutionPermit};
use crate::storage::StorageError;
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
pub(crate) fn required(
    batch: &RecordBatch,
    indices: impl ExactSizeIterator<Item = usize>,
) -> Option<usize> {
    let mut bytes = Required::default();
    bytes.add::<BatchColumnView>(indices.len())?;
    let rows = batch.num_rows();
    for index in indices {
        let col = batch.columns().get(index)?;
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

/// Only funded workers need a local debit. Never request owner credit
/// here. The consumer accounts for its own view separately.
pub(super) fn worker(
    batch: &RecordBatch,
    indices: &[usize],
) -> Result<ExecutionPermit, StorageError> {
    if !front::on_helper() || !front::enabled() {
        return Ok(ExecutionPermit::Free);
    }
    let bytes = required(batch, indices.iter().copied())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| StorageError::MemoryBudgetExhausted("unknown helper view size".into()))?;
    ExecutionPermit::take(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refuses_unrepresentable_allocations_and_totals() {
        assert!(Required::default().add::<BatchSpan>(usize::MAX).is_none());
        assert!(Required(usize::MAX).add::<u8>(1).is_none());
    }
}
