//! Pair batches from selected Parquet row groups with their original file rows.

use super::{BatchReader, ParquetMetaData, RecordBatch, StorageError};
use std::collections::VecDeque;
use std::ops::Range;

pub(super) struct SelectedRows {
    runs: VecDeque<Range<u64>>,
    pending: Option<RecordBatch>,
}

impl SelectedRows {
    /// Group numbers come from the footer scan in increasing file order.
    pub(super) fn from_groups(
        metadata: &ParquetMetaData,
        kept: &[usize],
    ) -> Result<Self, StorageError> {
        let mut runs: VecDeque<Range<u64>> = VecDeque::new();
        let mut selected = kept.iter().copied().peekable();
        let mut start = 0_u64;
        for (index, group) in metadata.row_groups().iter().enumerate() {
            let end = u64::try_from(group.num_rows())
                .ok()
                .and_then(|count| start.checked_add(count))
                .ok_or_else(|| {
                    StorageError::Decode("invalid Parquet row-group row count".into())
                })?;
            if selected.next_if_eq(&index).is_some() && start < end {
                if let Some(last) = runs.back_mut().filter(|last| last.end == start) {
                    last.end = end;
                } else {
                    runs.push_back(start..end);
                }
            }
            start = end;
        }
        if u64::try_from(metadata.file_metadata().num_rows()) != Ok(start) {
            return Err(StorageError::Decode(
                "Parquet file and row-group row counts disagree".into(),
            ));
        }
        Ok(Self {
            runs,
            pending: None,
        })
    }

    /// Arrow may pack multiple selected groups into one batch. The public
    /// batch ABI has a single start position, so slice only at a gap. Slices
    /// share Arrow buffers and a retained tail requires no additional read.
    pub(super) fn next_batch(
        &mut self,
        reader: &mut BatchReader,
    ) -> Result<Option<(u64, RecordBatch)>, StorageError> {
        let batch = match self.pending.take() {
            Some(batch) => batch,
            None => match reader.next().transpose()? {
                Some(batch) => batch,
                None if self.runs.is_empty() => return Ok(None),
                None => {
                    return Err(StorageError::Decode(
                        "Parquet reader ended before the selected rows".into(),
                    ))
                }
            },
        };
        if batch.num_rows() == 0 {
            return Ok(Some((self.runs.front().map_or(0, |r| r.start), batch)));
        }
        let run = self.runs.front_mut().ok_or_else(|| {
            StorageError::Decode("Parquet reader exceeded the selected rows".into())
        })?;
        let start = run.start;
        let count = (run.end - start).min(batch.num_rows() as u64) as usize;
        run.start += count as u64;
        if run.start == run.end {
            self.runs.pop_front();
        }
        let batch = if count == batch.num_rows() {
            batch
        } else {
            self.pending = Some(batch.slice(count, batch.num_rows() - count));
            batch.slice(0, count)
        };
        Ok(Some((start, batch)))
    }
}
