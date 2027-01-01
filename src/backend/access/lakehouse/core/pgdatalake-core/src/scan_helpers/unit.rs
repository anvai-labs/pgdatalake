//! One file per call, with a private cursor. The pool owns scheduling,
//! backpressure and joining. No thread is started by this module.

use super::{ColumnViews, Earlier};
use crate::late_coverage::RowCutoff;
use crate::memory::front::{self, ExecutionPermit};
use crate::parquet::{BatchParts, ParquetRows};
use crate::published_reader::RowGroupStats;
use crate::read_binding::{PreparedReadPlan, ReadTaskOptions, TaskOpenError};
use crate::scan::ScanPredicate;
use crate::storage::{ReadCancellation, StorageError};
use crate::visit_order::{task_at, VisitOrder};
use arrow::record_batch::RecordBatch;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Preserve physical row numbers. Only `live_idx` is eligible for delivery.
/// These arrays own their buffers, including binary values. No `BatchSpan`
/// or other view into the cursor crosses the thread boundary: those of `view`
/// lead into `data`.
pub(crate) struct FileBatch {
    pub(crate) file: u64,
    pub(crate) start_abs: u64,
    pub(crate) live_idx: Vec<u32>,
    pub(crate) index_credit: Option<super::output::IndexCredit>,
    pub(crate) data: RecordBatch,
    /// Absent under a memory budget, whose copy of the arrays it would not fit.
    pub(crate) view: Option<ColumnViews>,
}

impl FileBatch {
    /// Pull the next batch of `file` and fund its index from this helper's credit.
    pub(crate) fn next(rows: &mut ParquetRows, file: u64) -> Result<Option<Self>, StorageError> {
        let parts = rows.next_batch_parts(Self::reserve_index)?;
        Ok(parts.map(
            |BatchParts {
                 start_abs,
                 live_idx,
                 index_credit,
                 data,
                 cols,
             }| Self {
                file,
                start_abs,
                live_idx,
                index_credit,
                data,
                view: cols.map(ColumnViews::new),
            },
        ))
    }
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
    as_stored: Vec<String>,
    // A hash join can take its first probe row before it has built the side
    // that bounds the rest. Files opened later read under the later bounds.
    join: Mutex<Option<Arc<ScanPredicate>>>,
    cutoff: Option<Arc<RowCutoff>>,
    token: ReadCancellation,
    decode_rows_skipped: AtomicU64,
    order: Option<Arc<VisitOrder>>,
}

fn reserve_projection(columns: usize) -> Result<ExecutionPermit, UnitError> {
    if !front::on_helper() || !front::enabled() {
        return Ok(ExecutionPermit::Free);
    }
    let bytes = std::alloc::Layout::array::<&str>(columns)
        .map_err(|_| UnitError::ByteOverflow)?
        .size();
    let bytes = u64::try_from(bytes).map_err(|_| UnitError::ByteOverflow)?;
    Ok(ExecutionPermit::take(bytes)?)
}

impl HelperPlan {
    /// Plan and decoder memory still lack bounds. Check before preparing
    /// inputs at the host boundary and again for direct Rust callers.
    pub(crate) fn budget_allows_start() -> bool {
        !front::enabled()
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
            join: Mutex::new(options.join_predicate.cloned()),
            options: ReadTaskOptions {
                join_predicate: None,
                row_predicate: None,
                cutoff: None,
                as_stored: &[],
                interrupt: None,
                cancellation: None,
                preferences: options.preferences,
                continued_file: options.continued_file,
                rows_given: options.rows_given,
                paired_out: options.paired_out,
            },
            as_stored: options.as_stored.to_vec(),
            cutoff: options.cutoff.cloned(),
            token,
            decode_rows_skipped: AtomicU64::new(0),
            order: None,
        })
    }

    /// Hand out the files in this order.
    pub(crate) fn in_order(mut self, order: Option<Arc<VisitOrder>>) -> Self {
        self.order = order;
        self
    }

    /// The file to read at this place of the pass.
    pub(super) fn file_at(&self, position: usize) -> usize {
        task_at(self.order.as_deref(), position)
    }

    pub(super) fn file_count(&self) -> usize {
        self.read.plan().tasks.len()
    }

    pub(super) fn token(&self) -> &ReadCancellation {
        &self.token
    }

    pub(super) fn keeps_task(&self, index: usize) -> bool {
        self.read.join_keeps_task(index, self.join().as_deref())
    }

    fn join(&self) -> Option<Arc<ScanPredicate>> {
        self.join
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Rows of all files so far whose other columns were not decoded.
    pub(super) fn decode_rows_skipped(&self) -> u64 {
        self.decode_rows_skipped.load(Ordering::Relaxed)
    }

    /// Bound the files that are not open yet. One already open keeps the
    /// bounds it has, as in the serial reader. Its rows follow `cutoff`.
    pub(super) fn narrow(&self, join: Option<&Arc<ScanPredicate>>) {
        *self
            .join
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = join.cloned();
    }

    #[cfg(test)]
    pub(crate) fn run_file(
        &self,
        file: u64,
        emit: impl FnMut(FileBatch) -> Result<(), UnitError>,
    ) -> Result<(), UnitError> {
        self.run_admitted(file, Earlier::default(), |_, _, _| {}, emit)
            .map(|_| ())
    }

    fn file_options<'a>(
        &'a self,
        earlier: Earlier,
        join: Option<&'a Arc<ScanPredicate>>,
    ) -> ReadTaskOptions<'a> {
        ReadTaskOptions {
            cancellation: Some(&self.token),
            continued_file: earlier.file || self.options.continued_file,
            rows_given: earlier.rows || self.options.rows_given,
            join_predicate: join,
            cutoff: self.cutoff.as_ref(),
            as_stored: &self.as_stored,
            ..self.options
        }
    }

    /// Whether the file gave rows but none of them was left to emit: a caller
    /// that waits for rows then needs the files after it too.
    pub(super) fn run_admitted(
        &self,
        file: u64,
        earlier: Earlier,
        opened: impl FnOnce(RowGroupStats, u64, u64),
        mut emit: impl FnMut(FileBatch) -> Result<(), UnitError>,
    ) -> Result<bool, UnitError> {
        // The cursor is local to the unwind boundary and is never resumed.
        catch_unwind(AssertUnwindSafe(|| {
            self.token.check()?;
            let mut rows = {
                // A later narrowing can retire this snapshot. Keep it
                // only through open, never across output backpressure.
                let join = self.join();
                let options = self.file_options(earlier, join.as_ref());
                // Only the references are new. Drop them before their debit
                // on every exit from open, before reporting the open.
                let _permit = reserve_projection(self.projection.len())?;
                let mut projection = Vec::with_capacity(self.projection.len());
                projection.extend(self.projection.iter().map(String::as_str));
                self.read.open_task(file, &projection, options)?
            };
            let groups = RowGroupStats {
                considered: rows.row_groups_total as u64,
                pruned: rows.row_groups_pruned as u64,
            };
            opened(groups, rows.page_rows_skipped, self.read.task_bytes(file));
            let mut emitted = false;
            let mut skipped = 0;
            loop {
                self.token.check()?;
                let batch = FileBatch::next(&mut rows, file)?;
                let now = rows.decode_rows_skipped();
                self.decode_rows_skipped
                    .fetch_add(now - skipped, Ordering::Relaxed);
                skipped = now;
                self.token.check()?;
                let Some(batch) = batch else {
                    return Ok(rows.read_rows && !emitted);
                };
                if !batch.live_idx.is_empty() {
                    emitted = true;
                    emit(batch)?;
                }
            }
        }))
        .unwrap_or(Err(UnitError::Panicked))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::read::ReadBudget;
    use crate::read_task_tests::scan_helpers::ffi_fixture;

    #[test]
    fn helper_join_snapshots_share_the_session_tree_across_replacement() {
        let (read, _requests) = ffi_fixture(false, None);
        let hint = |value: i64| {
            Arc::new(ScanPredicate::PruningOnly(Box::new(ScanPredicate::Ge {
                field: "score".into(),
                value: value.into(),
            })))
        };
        let first = hint(10);
        let plan = HelperPlan::new(
            &read,
            vec![],
            ReadTaskOptions {
                join_predicate: Some(&first),
                ..Default::default()
            },
            ReadCancellation::default(),
        )
        .unwrap();
        let opening = plan.join().unwrap();
        assert!(
            Arc::ptr_eq(&first, &opening),
            "helper copied the initial hint"
        );
        let retired = Arc::downgrade(&first);
        drop(first);
        let next = hint(20);
        plan.narrow(Some(&next));
        assert!(Arc::ptr_eq(&next, &plan.join().unwrap()));
        assert!(retired.upgrade().is_some());
        drop(opening);
        assert!(retired.upgrade().is_none());
        plan.narrow(None);
        assert!(plan.join().is_none());
        assert_eq!(Arc::strong_count(&next), 1);
    }

    /// A helper needs no message about a new cutoff: it shares the pass's own.
    #[test]
    fn a_helper_leaves_out_rows_beyond_the_newest_cutoff() {
        use crate::late_coverage::{CutoffChange, KeyOrder, LateCoverage};
        let (read, _requests) = ffi_fixture(false, None);
        let mut late = LateCoverage::default();
        let plan = HelperPlan::new(
            &read,
            vec!["score".into()],
            ReadTaskOptions {
                cutoff: Some(late.rows()),
                ..Default::default()
            },
            ReadCancellation::default(),
        )
        .unwrap();
        let rows = || {
            let mut rows = 0;
            plan.run_file(0, |batch| {
                rows += batch.live_idx.len();
                Ok(())
            })
            .unwrap();
            rows
        };
        assert!(rows() > 0);
        let order = KeyOrder {
            descending: false,
            nulls_first: false,
        };
        assert!(late.start_top(read.schema(), "score", false, 1, order));
        assert!(late.offer_top(&[i64::MIN], 0));
        assert_eq!(late.install_cutoff(read.schema()), CutoffChange::Installed);
        assert_eq!(rows(), 0);
        assert!(late.take_rows_skipped() > 0);
    }

    #[test]
    fn helper_join_snapshot_ends_before_open_notification() {
        let (read, _requests) = ffi_fixture(false, None);
        let plan = HelperPlan::new(
            &read,
            vec!["score".into()],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        )
        .unwrap();
        let hint = Arc::new(ScanPredicate::NotNull {
            field: "score".into(),
        });
        plan.narrow(Some(&hint));
        drop(hint);
        let retired = Arc::downgrade(&plan.join().unwrap());
        assert!(matches!(
            plan.run_file(u64::MAX, |_| unreachable!()),
            Err(UnitError::Task(TaskOpenError::IndexOutOfRange(_)))
        ));
        assert_eq!(retired.strong_count(), 1);
        let mut held = None;
        let result = plan.run_admitted(
            0,
            Earlier::default(),
            |_, _, _| {
                plan.narrow(None);
                held = Some(retired.strong_count());
                plan.token().cancel();
            },
            |_| unreachable!(),
        );
        assert!(matches!(result, Err(UnitError::Cancelled)));
        assert_eq!(held, Some(0), "opened file still retained the retired hint");
        assert!(retired.upgrade().is_none());
    }

    #[test]
    fn a_file_is_told_what_the_scan_did_before_it() {
        let (read, _requests) = ffi_fixture(false, None);
        let plan = |rows_given| {
            let options = ReadTaskOptions {
                rows_given,
                ..Default::default()
            };
            HelperPlan::new(&read, vec![], options, ReadCancellation::default()).unwrap()
        };
        for (before, file, rows) in [
            (false, false, false),
            (false, true, false),
            (false, true, true),
            (true, false, false),
        ] {
            let plan = plan(before);
            let options = plan.file_options(Earlier { file, rows }, None);
            assert_eq!(options.continued_file, file);
            assert_eq!(options.rows_given, before || rows);
        }
    }

    #[test]
    fn helper_projection_requires_credit_before_task_lookup() {
        let (read, _requests) = ffi_fixture(false, None);
        let mut plan = HelperPlan::new(
            &read,
            vec!["score".into(), "score".into()],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        )
        .unwrap();
        std::thread::spawn(move || {
            let bytes = (2 * size_of::<&str>()) as u64;
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            assert!(matches!(
                reserve_projection(usize::MAX),
                Err(UnitError::ByteOverflow)
            ));
            // An invalid file distinguishes projection refusal from any
            // later refusal by the reader.
            let lookup = |plan: &HelperPlan| plan.run_file(u64::MAX, |_| unreachable!());
            let held = front::ExecutionPermit::take(1).unwrap();
            let short = lookup(&plan);
            assert!(
                matches!(
                    short,
                    Err(UnitError::Task(TaskOpenError::Storage(
                        StorageError::MemoryBudgetExhausted(_)
                    )))
                ),
                "one byte short reached task lookup: {short:?}"
            );
            drop(held);
            assert!(matches!(
                lookup(&plan),
                Err(UnitError::Task(TaskOpenError::IndexOutOfRange(_)))
            ));
            assert_eq!(credit.free(), bytes);

            let _all = front::ExecutionPermit::take(bytes).unwrap();
            plan.projection.clear();
            assert!(matches!(
                lookup(&plan),
                Err(UnitError::Task(TaskOpenError::IndexOutOfRange(_)))
            ));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_funds_all_logical_names_for_a_private_key_only() {
        let (read, _requests) = ffi_fixture(false, None);
        let plan = HelperPlan::new(
            &read,
            vec![],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        )
        .unwrap();
        std::thread::spawn(move || {
            // File zero has three renamed roots. Both ID lookups
            // overlap the logical names, then drop before the read set,
            // mask, chunk map and group indices for the single private key.
            let names = 3 * size_of::<&str>();
            let scratch = 3 * (size_of::<(i64, &str)>() + size_of::<(i64, usize)>());
            let total = front::MINIMUM_WINDOW + (names + scratch) as u64;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));

            let held = ExecutionPermit::take(1).unwrap();
            let short = plan.run_file(0, |_| Ok(()));
            assert!(
                matches!(
                    short,
                    Err(UnitError::Task(TaskOpenError::Storage(
                        StorageError::MemoryBudgetExhausted(_)
                    )))
                ),
                "private key opened one scoped ID byte short: {short:?}"
            );
            drop(held);
            assert_eq!(credit.free(), total);

            // The equality delete still excludes row zero.
            let mut live = Vec::new();
            plan.run_file(0, |batch| {
                assert_eq!(batch.data.num_columns(), 0);
                live.extend_from_slice(&batch.live_idx);
                Ok(())
            })
            .unwrap();
            assert_eq!(live, [1, 2]);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_projection_shares_credit_with_open_only() {
        let (read, _requests) = ffi_fixture(false, None);
        let plan = HelperPlan::new(
            &read,
            vec!["score".into(), "score".into()],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        )
        .unwrap();
        std::thread::spawn(move || {
            let bytes = (2 * size_of::<&str>()) as u64;
            let retained = (2 * (size_of::<String>() + "score".len() + size_of::<usize>())) as u64;
            // File zero also indexes one unprojected equality-delete key (label).
            let key = (size_of::<Vec<usize>>() + size_of::<usize>()) as u64;
            // One group index in each of the score and label iterators.
            let copies = (2 * size_of::<usize>()) as u64;
            let map = (2 * (size_of::<std::ops::Range<u64>>() + size_of::<usize>())) as u64;
            // Two output references plus a private key, capped at three roots.
            let read_set = (3 * (size_of::<&str>() + size_of::<usize>())) as u64;
            // The private label precedes score in file order.
            let roots = (2 * size_of::<usize>()) as u64;
            let total =
                front::MINIMUM_WINDOW + bytes + retained + key + copies + map + read_set + roots;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));

            // All temporary projection storage is free when the cursor opens.
            // Unwinding the callback then releases the cursor itself.
            let mut available = None;
            let failed = plan.run_admitted(
                0,
                Earlier::default(),
                |_, _, _| {
                    available = Some(credit.free());
                    panic!("abort after open");
                },
                |_| unreachable!(),
            );
            assert!(matches!(failed, Err(UnitError::Panicked)));
            assert_eq!(available, Some(bytes + read_set + roots));
            assert_eq!(credit.free(), total);

            let mut opened = None;
            let mut run = || {
                plan.run_admitted(
                    0,
                    Earlier::default(),
                    |_, _, _| {
                        opened = Some(credit.free());
                        plan.token().cancel();
                    },
                    |_| unreachable!(),
                )
            };
            let held = front::ExecutionPermit::take(1).unwrap();
            let short = run();
            assert!(
                matches!(
                    short,
                    Err(UnitError::Task(TaskOpenError::Storage(
                        StorageError::MemoryBudgetExhausted(_)
                    )))
                ),
                "open must fund both the projection and the window: {short:?}"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            assert!(matches!(run(), Err(UnitError::Cancelled)));
            assert_eq!(opened, Some(bytes + read_set + roots));
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }
}
