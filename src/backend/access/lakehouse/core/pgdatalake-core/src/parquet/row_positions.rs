//! Pair batches from selected Parquet row groups with their original file rows.

use super::{BatchReader, ParquetMetaData, RecordBatch, StorageError};
#[cfg(feature = "host-integration")]
use crate::memory::front::{self, ExecutionPermit};
use std::collections::VecDeque;
use std::ops::Range;

pub(super) struct SelectedRows {
    runs: VecDeque<Range<u64>>,
    pending: Option<RecordBatch>,
    // Fields drop in declaration order. Popping the last run retains capacity.
    #[cfg(feature = "host-integration")]
    _run_credit: ExecutionPermit,
}

#[cfg(feature = "host-integration")]
fn run_bytes(count: usize) -> Option<u64> {
    let layout = std::alloc::Layout::array::<Range<u64>>(count).ok()?;
    u64::try_from(layout.size()).ok()
}

impl SelectedRows {
    /// Group numbers come from the footer scan in increasing file order.
    pub(super) fn from_groups(
        metadata: &ParquetMetaData,
        kept: &[usize],
    ) -> Result<Self, StorageError> {
        // Only funded helpers need a counting pass. Count and fill with the
        // same immutable metadata, so pushes cannot grow the reserved deque.
        #[cfg(feature = "host-integration")]
        let (capacity, credit) = if front::on_helper() && front::enabled() {
            let mut count = 0;
            Self::each_run(metadata, kept, |_| count += 1)?;
            let bytes = run_bytes(count).ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper selection too large".into())
            })?;
            (count, ExecutionPermit::take(bytes)?)
        } else {
            (0, ExecutionPermit::Free)
        };
        #[cfg(not(feature = "host-integration"))]
        let capacity = 0;
        let mut runs = VecDeque::with_capacity(capacity);
        Self::each_run(metadata, kept, |run| runs.push_back(run))?;
        Ok(Self {
            runs,
            pending: None,
            #[cfg(feature = "host-integration")]
            _run_credit: credit,
        })
    }

    /// Rows of the file, ascending and apart. Helpers that count their memory
    /// do not choose pages.
    pub(super) fn from_runs(runs: impl Iterator<Item = Range<u64>>) -> Self {
        Self {
            runs: runs.collect(),
            pending: None,
            #[cfg(feature = "host-integration")]
            _run_credit: ExecutionPermit::Free,
        }
    }

    fn each_run(
        metadata: &ParquetMetaData,
        kept: &[usize],
        mut emit: impl FnMut(Range<u64>),
    ) -> Result<(), StorageError> {
        let mut current: Option<Range<u64>> = None;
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
                if let Some(last) = current.as_mut().filter(|last| last.end == start) {
                    last.end = end;
                } else if let Some(previous) = current.replace(start..end) {
                    emit(previous);
                }
            }
            start = end;
        }
        if u64::try_from(metadata.file_metadata().num_rows()) != Ok(start) {
            return Err(StorageError::Decode(
                "Parquet file and row-group row counts disagree".into(),
            ));
        }
        if let Some(last) = current {
            emit(last);
        }
        Ok(())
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
        let rows = batch.num_rows();
        let count = usize::try_from(run.end - start).map_or(rows, |left| left.min(rows));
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

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;
    use crate::memory::{front, read::ReadBudget};
    use crate::parquet::{BatchSource, ParquetRows};
    use arrow::array::{ArrayRef, Int64Array};
    use parquet::file::metadata::{FileMetaData, RowGroupMetaData};
    use parquet::schema::types::{SchemaDescriptor, Type};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn metadata(lengths: &[i64], rows: i64) -> ParquetMetaData {
        let root = Type::group_type_builder("root").build().unwrap();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(root)));
        let groups = lengths
            .iter()
            .map(|&len| {
                RowGroupMetaData::builder(schema.clone())
                    .set_num_rows(len)
                    .build()
                    .unwrap()
            })
            .collect();
        ParquetMetaData::new(FileMetaData::new(1, rows, None, None, schema, None), groups)
    }

    #[test]
    fn helper_run_storage_covers_slices_through_drain_or_discard() {
        std::thread::spawn(|| {
            // Skipping the empty group leaves the first two rows adjacent.
            let md = metadata(&[1, 0, 1, 3, 2], 7);
            let bytes = (2 * size_of::<Range<u64>>()) as u64;
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            let open = || SelectedRows::from_groups(&md, &[0, 2, 4]);
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(), Err(StorageError::MemoryBudgetExhausted(_))),
                "two runs opened one byte short"
            );
            drop(held);
            assert_eq!(credit.free(), bytes);

            for discard in [false, true] {
                let selected = open().unwrap();
                assert_eq!(credit.free(), 0);
                assert_eq!(selected.runs.capacity(), 2);
                let data = Arc::new(Int64Array::from(vec![0, 1, 5, 6]));
                let batch = RecordBatch::try_from_iter([("s", data as ArrayRef)]).unwrap();
                let mut batches = Some(Ok(batch));
                let pulls = Arc::new(AtomicUsize::new(0));
                let count = pulls.clone();
                let observed = credit.clone();
                let reader = std::iter::from_fn(move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(observed.free(), 0);
                    batches.take()
                });
                let mut cursor = ParquetRows::from_test_batches(std::iter::empty());
                cursor.batches = BatchSource::Pruned(Box::new(reader), selected);
                cursor.deletes.positions.extend([1, 5]);
                let first = cursor.next_batch().unwrap().unwrap();
                assert_eq!((first.start_abs, first.live_idx), (0, vec![0]));
                assert_eq!(credit.free(), 0);
                if discard {
                    cursor.discard_batches();
                } else {
                    let last = cursor.next_batch().unwrap().unwrap();
                    assert_eq!((last.start_abs, last.live_idx), (5, vec![1]));
                    assert_eq!(last.cols[0].i64s(), [5, 6]);
                    assert_eq!(pulls.load(Ordering::Relaxed), 1);
                    assert_eq!(credit.free(), 0);
                    assert!(cursor.next_batch().unwrap().is_none());
                }
                assert_eq!(credit.free(), bytes);
            }

            let mut cursor = ParquetRows::from_test_batches(std::iter::empty());
            cursor.batches = BatchSource::Pruned(Box::new(std::iter::empty()), open().unwrap());
            for _ in 0..2 {
                assert!(matches!(cursor.next_batch(), Err(StorageError::Decode(_))));
                assert_eq!(credit.free(), bytes);
            }
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_run_storage_keeps_empty_selections_free_and_checks_counts() {
        std::thread::spawn(|| {
            assert_eq!(run_bytes(usize::MAX), None);
            let credit = ReadBudget::for_test(0);
            front::install_helper(Some(credit.clone()));
            let md = metadata(&[2, 0], 2);
            for kept in [&[][..], &[1][..]] {
                let empty = SelectedRows::from_groups(&md, kept).unwrap();
                assert_eq!(empty.runs.capacity(), 0);
            }
            for invalid in [
                metadata(&[-1], 0),
                metadata(&[1], 2),
                metadata(&[i64::MAX, i64::MAX, 2], 0),
            ] {
                assert!(matches!(
                    SelectedRows::from_groups(&invalid, &[0]),
                    Err(StorageError::Decode(_))
                ));
            }
            assert_eq!(credit.free(), 0);
        })
        .join()
        .unwrap();
    }
}
