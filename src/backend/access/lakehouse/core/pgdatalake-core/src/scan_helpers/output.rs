//! PostgreSQL funding and queue policy for private helper output.
use super::{ColumnViews, FileBatch, UnitError};
use crate::memory::front::{self, ExecutionPermit};
use crate::retained_batch::{retain_indexed, RetainedBatchError};
use crate::storage::StorageError;
use arrow::array::ArrayRef;
use arrow::buffer::ScalarBuffer;
use std::sync::Arc;

/// Once transferred, each retained buffer owns a share of the grant.
pub(crate) struct OutputBatch {
    pub(crate) file: u64,
    pub(crate) start_abs: u64,
    pub(crate) live_idx: ScalarBuffer<u32>,
    /// Physical rows, including those omitted from `live_idx`. Keep the
    /// count even when the projection has no columns.
    pub(crate) rows: usize,
    pub(crate) columns: Vec<ArrayRef>,
    pub(crate) view: Option<ColumnViews>,
}

pub(crate) struct IndexCredit {
    bytes: usize,
    _permit: ExecutionPermit,
}

impl From<RetainedBatchError> for UnitError {
    fn from(error: RetainedBatchError) -> Self {
        match error {
            RetainedBatchError::ByteCountOverflow => Self::ByteOverflow,
            RetainedBatchError::UnsupportedType(_) => {
                StorageError::Decode("nested helper output cannot be funded".into()).into()
            }
            RetainedBatchError::InvalidArrow(message) => StorageError::Decode(message).into(),
            other @ (RetainedBatchError::LimitExceeded { .. }
            | RetainedBatchError::HostUnavailable) => {
                StorageError::MemoryBudgetExhausted(other.to_string()).into()
            }
        }
    }
}

impl FileBatch {
    pub(super) fn reserve_index(rows: usize) -> Result<Option<IndexCredit>, StorageError> {
        if !front::on_helper() || !front::enabled() {
            return Ok(None);
        }
        let overflow = || StorageError::MemoryBudgetExhausted("helper index too large".into());
        let bytes = std::alloc::Layout::array::<u32>(rows)
            .map_err(|_| overflow())?
            .size();
        let permit = ExecutionPermit::take(u64::try_from(bytes).map_err(|_| overflow())?)?;
        Ok(Some(IndexCredit {
            bytes,
            _permit: permit,
        }))
    }

    pub(super) fn transfer(mut self, limit: usize) -> Result<(OutputBatch, usize), UnitError> {
        let (data, live_idx, bytes) = if front::enabled() {
            // The copy below leaves the converted columns pointing elsewhere.
            self.view = None;
            // Keep a share here until retain_indexed has either freed the
            // vector on error or attached the grant to its new owner.
            let index = self.index_credit.map(Arc::new);
            let output = retain_indexed(self.data, self.live_idx, |bytes| {
                check_limit(bytes, limit)?;
                // The queue always counts the whole batch. Move the index
                // debit into the shared grant and take only the remainder.
                let paid = index.as_ref().map_or(0, |c| c.bytes);
                let extra = bytes.checked_sub(paid).ok_or(UnitError::ByteOverflow)?;
                let extra = u64::try_from(extra).map_err(|_| UnitError::ByteOverflow)?;
                Ok::<_, UnitError>((index.clone(), ExecutionPermit::take(extra)?))
            })?;
            (output.batch, output.live_idx, output.bytes)
        } else {
            // Without a budget the queue admits a wide batch once it is empty.
            let bytes = self.charge()?;
            (self.data, self.live_idx.into(), bytes)
        };
        // Conversion gets names from the plan. Keep the typed arrays that
        // back the views, without carrying the source schema into the queue.
        let (_, columns, rows) = data.into_parts();
        Ok((
            OutputBatch {
                file: self.file,
                start_abs: self.start_abs,
                live_idx,
                columns,
                rows,
                view: self.view,
            },
            bytes,
        ))
    }
}

fn check_limit(bytes: usize, limit: usize) -> Result<(), UnitError> {
    if bytes > limit {
        return Err(UnitError::BatchTooLarge { bytes, limit });
    }
    Ok(())
}
