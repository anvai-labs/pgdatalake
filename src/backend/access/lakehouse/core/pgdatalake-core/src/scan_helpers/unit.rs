//! One file per call, with a private cursor. The pool owns scheduling,
//! backpressure and joining. No thread is started by this module.

use crate::published_reader::RowGroupStats;
use crate::read_binding::{PreparedReadPlan, ReadTaskOptions, TaskOpenError};
use crate::scan::ScanPredicate;
use crate::storage::{ReadCancellation, StorageError};
use arrow::record_batch::RecordBatch;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Preserve physical row numbers. Only `live_idx` is eligible for delivery.
/// These arrays own their buffers, including binary values. No `BatchSpan`
/// or other view into the cursor crosses the thread boundary.
pub(crate) struct FileBatch {
    pub(crate) file: u64,
    pub(crate) start_abs: u64,
    pub(crate) live_idx: Vec<u32>,
    pub(crate) index_credit: Option<super::output::IndexCredit>,
    pub(crate) data: RecordBatch,
}

#[derive(Debug)]
pub(crate) enum UnitError {
    Cancelled,
    Task(TaskOpenError),
    Panicked,
    InvalidLimits,
    InvalidGrant,
    Start(std::io::ErrorKind),
    ByteOverflow,
    BatchTooLarge { bytes: usize, limit: usize },
}

impl From<TaskOpenError> for UnitError {
    fn from(error: TaskOpenError) -> Self {
        match error {
            TaskOpenError::Storage(StorageError::ReadInterrupted) => Self::Cancelled,
            other => Self::Task(other),
        }
    }
}

impl From<StorageError> for UnitError {
    fn from(error: StorageError) -> Self {
        TaskOpenError::from(error).into()
    }
}

/// All per-scan inputs are owned. Helpers may share this immutable plan
/// within one admission. The caller chooses the file at dispatch.
pub(crate) struct HelperPlan {
    read: PreparedReadPlan,
    pub(super) projection: Vec<String>,
    options: ReadTaskOptions<'static>,
    join: Option<ScanPredicate>,
    token: ReadCancellation,
}

impl HelperPlan {
    /// Plan and decoder memory still lack bounds. Check before preparing
    /// inputs at the host boundary and again for direct Rust callers.
    pub(crate) fn budget_allows_start() -> bool {
        !crate::memory::front::enabled()
    }

    pub(crate) fn new(
        read: &PreparedReadPlan,
        projection: Vec<String>,
        options: ReadTaskOptions<'_>,
        token: ReadCancellation,
    ) -> Option<Self> {
        if !Self::budget_allows_start() || options.cancellation.is_some() {
            return None;
        }
        Some(Self {
            read: read.helper_read(&token)?,
            projection,
            join: options.join_predicate.cloned(),
            options: ReadTaskOptions {
                interrupt: None,
                cancellation: None,
                join_predicate: None,
                ..options
            },
            token,
        })
    }

    pub(super) fn file_count(&self) -> usize {
        self.read.plan().tasks.len()
    }

    pub(super) fn token(&self) -> &ReadCancellation {
        &self.token
    }

    pub(super) fn keeps_task(&self, index: usize) -> bool {
        self.read.join_keeps_task(index, self.join.as_ref())
    }

    pub(super) fn wave_end(&self, first: usize, tile_end: &mut usize, limit: usize) -> usize {
        use crate::read_tile::{tile_from, ReadTileLimits};
        if first >= *tile_end {
            *tile_end = tile_from(&self.read.plan().tasks, first, ReadTileLimits::default())
                .map_or(first + 1, |tile| tile.tasks.end);
        }
        let end = (*tile_end).min(first + limit);
        (first + 1..end)
            .find(|&next| !self.read.same_file_format(first, next) || !self.keeps_task(next))
            .unwrap_or(end)
    }

    #[cfg(test)]
    pub(crate) fn run_file(
        &self,
        file: u64,
        emit: impl FnMut(FileBatch) -> Result<(), UnitError>,
    ) -> Result<(), UnitError> {
        self.run_admitted(file, false, |_| {}, emit)
    }

    pub(super) fn run_admitted(
        &self,
        file: u64,
        continued: bool,
        opened: impl FnOnce(RowGroupStats),
        mut emit: impl FnMut(FileBatch) -> Result<(), UnitError>,
    ) -> Result<(), UnitError> {
        // The cursor is local to the unwind boundary and is never resumed.
        catch_unwind(AssertUnwindSafe(|| {
            self.token.check()?;
            let projection: Vec<_> = self.projection.iter().map(String::as_str).collect();
            let options = ReadTaskOptions {
                cancellation: Some(&self.token),
                continued_file: continued || self.options.continued_file,
                join_predicate: self.join.as_ref(),
                ..self.options
            };
            let mut rows = self.read.open_task(file, &projection, options)?;
            opened(RowGroupStats {
                considered: rows.row_groups_total as u64,
                pruned: rows.row_groups_pruned as u64,
            });
            loop {
                self.token.check()?;
                let batch = rows.next_file_batch(file)?;
                self.token.check()?;
                let Some(batch) = batch else { return Ok(()) };
                if !batch.live_idx.is_empty() {
                    emit(batch)?;
                }
            }
        }))
        .unwrap_or(Err(UnitError::Panicked))
    }
}
