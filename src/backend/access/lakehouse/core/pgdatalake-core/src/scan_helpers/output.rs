//! PostgreSQL funding and queue policy for private helper output.
use super::{FileBatch, UnitError};
use crate::memory::front::{self, ExecutionPermit};
use crate::retained_batch::{retain_indexed, RetainedBatchError};
use crate::storage::StorageError;
use arrow::buffer::ScalarBuffer;

pub(crate) type OutputBatch = FileBatch<ScalarBuffer<u32>>;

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
    pub(super) fn transfer(self, limit: usize) -> Result<(OutputBatch, usize), UnitError> {
        let (data, live_idx, bytes) = if front::enabled() {
            let output = retain_indexed(self.data, self.live_idx, |bytes| {
                check_limit(bytes, limit)?;
                let bytes = u64::try_from(bytes).map_err(|_| UnitError::ByteOverflow)?;
                ExecutionPermit::take(bytes).map_err(UnitError::from)
            })?;
            (output.batch, output.live_idx, output.bytes)
        } else {
            let bytes = self.charge()?;
            check_limit(bytes, limit)?;
            (self.data, self.live_idx.into(), bytes)
        };
        Ok((
            FileBatch {
                file: self.file,
                start_abs: self.start_abs,
                live_idx,
                data,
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
