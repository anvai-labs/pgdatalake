//! Main-thread handles for scan helpers. An ordinary read qualifies, a bound
//! one only in the fixtures. The host decides whether to ask.
use super::projection::Projection;
use super::{
    batch_parts_for_c, panic_message, set_err, PgDatalakeBatchColumn, PgDatalakeRowBatch,
    ScanSession,
};
use crate::parquet::{BatchColumnView, ParquetRows};
use crate::read_binding::ReadTaskOptions;
use crate::read_root::PgDatalakeReadStatus;
use crate::scan_helpers::{HelperPlan, Limits, OutputBatch, PoolWork, Pull, ScanPool, UnitError};
use crate::storage::{ReadCancellation, ReadInterruptProbe};
use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};

/// Mask on the creating thread. Doing this inside the worker would leave
/// even its runtime startup eligible for `PostgreSQL` signal handlers.
/// The caller must record a successful spawn in its pool before returning
/// so that a restoration error also cancels and joins the new worker.
#[cfg(unix)]
pub(crate) fn with_helper_signals(
    start: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<()> {
    use std::{io, mem::MaybeUninit, panic::resume_unwind, ptr};

    let mut all = MaybeUninit::uninit();
    let mut old = MaybeUninit::uninit();
    // SAFETY: both sets are disjoint writable sigset_t storage. The input
    // is initialized before use and old is only read after a successful
    // mask change. pthread_sigmask returns error numbers directly.
    unsafe {
        if libc::sigfillset(all.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        let error = libc::pthread_sigmask(libc::SIG_BLOCK, all.as_ptr(), old.as_mut_ptr());
        if error != 0 {
            return Err(io::Error::from_raw_os_error(error));
        }
    }
    let result = catch_unwind(AssertUnwindSafe(start));
    // SAFETY: restore the saved mask on this same thread before propagating
    // a failure or resuming an unwind. We need no second saved mask.
    let error = unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, old.as_ptr(), ptr::null_mut()) };
    if error != 0 {
        return Err(io::Error::from_raw_os_error(error));
    }
    result.unwrap_or_else(|payload| resume_unwind(payload))
}

// Never use a caller-supplied integer as a pointer. IDs are unique across
// threads, but the table and all borrowed SQL views belong to one thread.
static NEXT: AtomicU64 = AtomicU64::new(1);
thread_local! {
    static SCANS: RefCell<HashMap<u64, Scan>> = RefCell::default();
}

#[cfg(test)]
thread_local! {
    pub(super) static BEGIN_STEPS: RefCell<Vec<&'static str>> = const { RefCell::new(Vec::new()) };
}

struct Scan {
    probe: Option<ReadInterruptProbe>,
    // Field drop order also applies to stop, stop-all and registry teardown.
    fallback_cell: Option<CString>,
    columns: Vec<PgDatalakeBatchColumn>,
    view: Vec<BatchColumnView>,
    output: Option<OutputBatch>,
    pool: ScanPool,
    failure: Option<String>,
    /// What the failure said about its file: `ReadOk` while there is none.
    failure_status: PgDatalakeReadStatus,
}

/// What a helper failure says about the file it worked on.
pub(super) fn status_of(error: &UnitError) -> PgDatalakeReadStatus {
    match error {
        UnitError::Task(error) => error.status(),
        _ => PgDatalakeReadStatus::ReadUnavailable,
    }
}

fn describe(error: UnitError) -> String {
    match error {
        UnitError::Cancelled => "scan helper cancelled".into(),
        UnitError::Task(e) => e.to_string(),
        UnitError::Panicked => "scan helper panicked".into(),
        UnitError::InvalidGrant => "invalid scan helper open grant".into(),
        UnitError::InvalidLimits => "invalid scan helper limits".into(),
        UnitError::Start(kind) => format!("scan helper start: {kind}"),
        UnitError::ByteOverflow => "scan helper byte overflow".into(),
        UnitError::BatchTooLarge { bytes, limit } => {
            format!("scan helper batch needs {bytes} bytes, limit {limit}")
        }
    }
}

impl Scan {
    fn new(pool: ScanPool, probe: Option<ReadInterruptProbe>) -> Self {
        Self {
            pool,
            probe,
            output: None,
            view: Vec::new(),
            fallback_cell: None,
            columns: Vec::new(),
            failure: None,
            failure_status: PgDatalakeReadStatus::ReadOk,
        }
    }

    fn invalidate(&mut self) {
        self.fallback_cell = None;
        if self.pool.caller_limit().is_some() {
            // Clearing the vectors would retain their capacity into the
            // next pull, possibly beyond the lifetime of the pool grant.
            self.columns = Vec::new();
            self.view = Vec::new();
        } else {
            self.columns.clear();
            self.view.clear();
        }
        self.output = None;
    }

    fn cell_text(&mut self, col: u64, batch_row: u64) -> Result<*const c_char, String> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        // Argument errors expire only the previous text, never the batch.
        self.fallback_cell = None;
        let output = self.output.as_ref().ok_or("no current batch")?;
        let col = usize::try_from(col).map_err(|_| "column out of range")?;
        let column = self.view.get(col).ok_or("column out of range")?;
        let row = u32::try_from(batch_row).map_err(|_| "batch row out of range")?;
        if row as usize >= output.rows {
            return Err("batch row out of range".into());
        }
        if output.live_idx.binary_search(&row).is_err() {
            return Err("batch row is not live".into());
        }
        if column.nulls[row as usize] != 0 {
            return Err("batch cell is NULL".into());
        }
        // The current caller grant covers column views, not text scratch.
        if self.pool.caller_limit().is_some() {
            return Err("unfunded helper text fallback".into());
        }
        self.run(|scan| {
            // SAFETY: scan.output and scan.view retain every span until the next pull.
            let text = unsafe { super::render_batch_cell(&scan.view[col], row as usize) };
            Ok(scan.fallback_cell.insert(text).as_ptr())
        })
    }

    fn pull(&mut self) -> Result<Pull<(u64, PgDatalakeRowBatch)>, String> {
        self.invalidate();
        let probe = self.probe;
        let pulled = self.pool.next_interruptible(|| probe.is_some_and(|f| f()));
        let batch = match pulled.map_err(|error| self.typed(error))? {
            Pull::Open(n) => return Ok(Pull::Open(n)),
            Pull::End => return Ok(Pull::End),
            Pull::Batch(batch) => batch,
        };
        self.present(batch).map(Pull::Batch)
    }

    fn present(&mut self, mut batch: OutputBatch) -> Result<(u64, PgDatalakeRowBatch), String> {
        let converted = batch.view.take();
        let output = self.output.insert(batch);
        let arrays = &output.columns;
        if let Some(limit) = self.pool.caller_limit() {
            super::column_budget::admit(arrays, limit)?;
            self.columns = Vec::with_capacity(arrays.len());
        }
        self.view = match converted {
            Some(view) => view.into_inner(),
            None => ParquetRows::array_columns(
                arrays,
                0..arrays.len(),
                self.pool.projection(),
                &output.live_idx,
            )
            .map_err(|e| e.to_string())?,
        };
        Ok((
            output.file,
            batch_parts_for_c(
                output.rows,
                output.start_abs,
                &output.live_idx,
                &self.view,
                &mut self.columns,
            ),
        ))
    }

    /// Keep what a failure says about its file, and return its text.
    fn typed(&mut self, error: UnitError) -> String {
        self.failure_status = status_of(&error);
        describe(error)
    }

    fn run<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, String>,
    ) -> Result<T, String> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = catch_unwind(AssertUnwindSafe(|| operation(self)))
            .unwrap_or_else(|panic| Err(panic_message(&panic)));
        if let Err(error) = &result {
            self.invalidate();
            self.pool.stop();
            self.failure = Some(error.clone());
            if self.failure_status == PgDatalakeReadStatus::ReadOk {
                self.failure_status = PgDatalakeReadStatus::ReadUnavailable;
            }
        }
        result
    }
}

fn registry<T>(op: impl FnOnce(&mut HashMap<u64, Scan>) -> Result<T, String>) -> Result<T, String> {
    SCANS
        .try_with(|table| {
            let mut scans = table
                .try_borrow_mut()
                .map_err(|_| "reentrant scan helper call")?;
            op(&mut scans)
        })
        .map_err(|_| "scan helper table unavailable")?
}

/// Maximum useful CPU permits for this inventory and queue, before
/// host limits. Zero also declines inputs the native reader cannot
/// represent. This reserves no resources and does not authorize a scan.
#[no_mangle]
pub extern "C" fn pg_datalake_scan_helpers_capacity(files: u64, batches: u32, bytes: u64) -> u32 {
    let (Ok(files), Ok(bytes)) = (usize::try_from(files), usize::try_from(bytes)) else {
        return 0;
    };
    // The batch count bounds the result by construction.
    u32::try_from(Limits::capacity(files, batches as usize, bytes)).unwrap_or(batches)
}

/// Why this session must read without helpers, as a short static phrase, or
/// NULL when helpers may read it. It takes no permit and sends no request.
///
/// # Safety
/// A non-null session must be live during this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_refusal(
    session: *const ScanSession,
) -> *const c_char {
    let refusal = match session.as_ref() {
        None => Some(c"no planned files"),
        Some(_) if !HelperPlan::budget_allows_start() => Some(c"memory budget"),
        Some(session) => session.read.helper_refusal(),
    };
    refusal.map_or(std::ptr::null(), CStr::as_ptr)
}

/// Begin on first demand. Returns a nonzero thread-local handle or zero on
/// refusal or error. The original session remains owned by its caller.
///
/// # Safety
/// A non-null session must be live during this call. Projection is null or
/// a terminated UTF-8 JSON array. The optional probe must remain callable on
/// this thread until stop and must never raise an error or unwind. Error
/// storage is null or writable for `err_len` bytes and disjoint from inputs.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_begin(
    session: *const ScanSession,
    projection: *const c_char,
    workers: u32,
    batches: u32,
    bytes: u64,
    probe: Option<extern "C" fn() -> bool>,
    err_buf: *mut c_char,
    err_len: usize,
) -> u64 {
    const REFUSED: &str = "scan helper admission refused";
    let result = catch_unwind(AssertUnwindSafe(|| -> Result<u64, Cow<'static, str>> {
        let session = session.as_ref().ok_or("NULL scan session")?;
        let limits = Limits {
            caller_bytes: 0,
            execution_bytes: 0,
            workers: workers as usize,
            batches: batches as usize,
            bytes: usize::try_from(bytes).map_err(|_| "scan helper byte limit out of range")?,
        };
        if probe.is_some_and(|f| f()) {
            return Err(describe(UnitError::Cancelled).into());
        }
        if !HelperPlan::budget_allows_start() || session.read.helper_refusal().is_some() {
            return Err(REFUSED.into());
        }
        let projection = if projection.is_null() {
            Projection::default()
        } else {
            #[cfg(test)]
            BEGIN_STEPS.with_borrow_mut(|steps| steps.push("decode"));
            CStr::from_ptr(projection)
                .to_str()
                .ok()
                .filter(|json| !json.is_empty())
                .and_then(|json| Projection::parse(json).ok())
                .ok_or("invalid scan helper projection")?
        };
        #[cfg(test)]
        BEGIN_STEPS.with_borrow_mut(|steps| steps.push("token"));
        let plan = HelperPlan::new(
            &session.read,
            projection.names,
            ReadTaskOptions {
                as_stored: &projection.as_stored,
                cutoff: Some(session.late.rows()),
                ..session.read_options(None, session.late.hint())
            },
            ReadCancellation::for_helpers(
                session.preferences.resolve(true).range_prefetch_concurrency,
            )
            .ok_or("incompatible helper request limit")?,
        )
        .ok_or(REFUSED)?
        .in_order(session.order.clone());
        let id = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| "scan helper handles exhausted")?;
        registry(|scans| {
            #[cfg(test)]
            BEGIN_STEPS.with_borrow_mut(|steps| steps.push("pool"));
            let pool = ScanPool::start(plan, limits).map_err(describe)?;
            scans.insert(id, Scan::new(pool, probe));
            Ok(id)
        })
        .map_err(Into::into)
    }))
    .unwrap_or_else(|panic| Err(panic_message(&panic).into()));
    result.unwrap_or_else(|message| {
        set_err(err_buf, err_len, &message);
        0
    })
}

/// Pull one nonempty batch on the creating thread. Returns 0 for a batch,
/// 1 for EOF and 2 for an error. A negative result requests up to its
/// absolute value of file opens. Call `pg_datalake_scan_helpers_open` under
/// the host grant, release the grant, then retry this pull.
/// File index and batch are valid only on 0.
/// The next pull, stop or terminal helper failure invalidates all pointers.
///
/// # Safety
/// Non-null outputs must be writable and disjoint from each other, previous
/// results and the optional writable error buffer of length `err_len`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_next_batch(
    id: u64,
    file: *mut u64,
    out: *mut PgDatalakeRowBatch,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    let result = catch_unwind(AssertUnwindSafe(|| -> Result<i32, String> {
        if file.is_null() || out.is_null() {
            return Err("NULL scan helper output".into());
        }
        *file = u64::MAX;
        *out = PgDatalakeRowBatch::default();
        let batch = registry(|scans| {
            scans
                .get_mut(&id)
                .ok_or("invalid scan helper handle")?
                .run(Scan::pull)
        })?;
        match batch {
            Pull::Batch((index, batch)) => {
                *file = index;
                *out = batch;
                Ok(0)
            }
            // At most PG_DATALAKE_FILE_OPEN_MAX files at a time.
            Pull::Open(n) => i32::try_from(n)
                .map(|files| -files)
                .map_err(|_| "scan helper request exceeds the open limit".into()),
            Pull::End => Ok(1),
        }
    }))
    .unwrap_or_else(|panic| Err(panic_message(&panic)));
    result.unwrap_or_else(|message| {
        set_err(err_buf, err_len, &message);
        2
    })
}

/// Give the pool the join bounds its session holds now. Call between pulls
/// when bounds were installed after begin. Files already open are unaffected.
/// An unknown handle is ignored.
///
/// # Safety
/// Call on the owning thread. A non-null session must be live, the one the
/// handle began with and not mutably borrowed.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_narrow(id: u64, session: *const ScanSession) {
    let Some(session) = session.as_ref() else {
        return;
    };
    let _ = catch_unwind(AssertUnwindSafe(|| {
        registry(|scans| {
            if let Some(scan) = scans.get(&id) {
                scan.pool.narrow(session.late.hint());
            }
            Ok(())
        })
    }));
}

/// After an error from this handle: 1 when a file could not be opened, 2 when
/// an opened file could not be read, with its index in `file`. Returns 0 and
/// leaves `file` alone when no single file is to blame. Ask before stop.
///
/// # Safety
/// Call on the owning thread. A non-null `file` must be writable.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_failed_file(id: u64, file: *mut u64) -> i32 {
    let failed = catch_unwind(AssertUnwindSafe(|| {
        registry(|scans| Ok(scans.get(&id).and_then(|scan| scan.pool.failed_file())))
    }));
    let Ok(Ok(Some(failed))) = failed else {
        return 0;
    };
    if !file.is_null() {
        *file = failed.file;
    }
    1 + i32::from(failed.opened)
}

/// What the terminal failure of this handle said about its file, as
/// `pg_datalake_scan_open_failure_status` puts it: `ReadOk` while the handle
/// has not failed, `ReadUnavailable` for a handle that is not there. Ask
/// before stop.
#[no_mangle]
pub extern "C" fn pg_datalake_scan_helpers_failure_status(id: u64) -> PgDatalakeReadStatus {
    catch_unwind(AssertUnwindSafe(|| {
        registry(|scans| Ok(scans.get(&id).map(|scan| scan.failure_status)))
    }))
    .ok()
    .and_then(Result::ok)
    .flatten()
    .unwrap_or(PgDatalakeReadStatus::ReadUnavailable)
}

/// Text for one non-null live cell of the current private helper batch.
/// The row is a physical index from `live_idx`. Returns NULL on error.
/// The result expires on the next text request, pull, stop or terminal failure.
/// On conversion failure stop using all borrowed data from this handle.
/// Funded scans refuse this call until the caller grant covers text scratch.
///
/// # Safety
/// Call on the owning thread. Error storage is null or writable for
/// `err_len` bytes and disjoint from the borrowed batch and text storage.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_batch_cell_text(
    id: u64,
    col: u64,
    batch_row: u64,
    err_buf: *mut c_char,
    err_len: usize,
) -> *const c_char {
    let result = catch_unwind(AssertUnwindSafe(|| {
        registry(|scans| {
            scans
                .get_mut(&id)
                .ok_or("invalid scan helper handle")?
                .cell_text(col, batch_row)
        })
    }))
    .unwrap_or_else(|panic| Err(panic_message(&panic)));
    result.unwrap_or_else(|message| {
        set_err(err_buf, err_len, &message);
        std::ptr::null()
    })
}

/// Let the pool open some or all of the files it asked for, on the owner
/// thread. The host must hold
/// between one and the requested number of file-open permits throughout
/// this call. Returns 0 after all opens finish or 2 on error.
///
/// `more` may be null. It is called on this thread while helpers are idle, with
/// how many files want to open and how many still do. It must neither wait nor
/// raise an error, and returns how many of the waiting files may open now. The
/// host then holds a permit for each of those and for each that still opens.
///
/// # Safety
/// Error storage is null or writable for `err_len` bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_open(
    id: u64,
    grant: u32,
    more: Option<extern "C" fn(u32, u32) -> u32>,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        registry(|scans| {
            let scan = scans.get_mut(&id).ok_or("invalid scan helper handle")?;
            if !scan.pool.accepts(grant) {
                return Err(describe(UnitError::InvalidGrant));
            }
            scan.run(|scan| {
                let probe = scan.probe;
                let opened = scan.pool.open_with(
                    grant,
                    || probe.is_some_and(|f| f()),
                    |want, opening| more.map_or(0, |f| f(want, opening)),
                );
                opened.map_err(|error| scan.typed(error))
            })
        })
    }))
    .unwrap_or_else(|panic| Err(panic_message(&panic)));
    result.map_or_else(
        |message| {
            set_err(err_buf, err_len, &message);
            2
        },
        |()| 0,
    )
}

/// Cumulative observations for one helper scan. Files count plan ordinals.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeScanHelperStats {
    pub files_skipped: u64,
    pub files_opened: u64,
    /// Manifest sizes of those files.
    pub bytes_opened: u64,
    pub row_groups_total: u64,
    pub row_groups_pruned: u64,
    /// Rows in pages left unread, in groups that were read.
    pub page_rows_skipped: u64,
    /// Rows whose other columns were not decoded. Grows while files are read.
    pub decode_rows_skipped: u64,
}

/// Snapshot a live handle on its creating thread without advancing the
/// scan or invalidating a borrowed batch. Only a successful EOF makes
/// counts final. A false result clears non-null output and must never be
/// interpreted as an empty scan or evidence for retry.
///
/// # Safety
/// A non-null output must be writable and disjoint from scan storage.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_stats(
    id: u64,
    out: *mut PgDatalakeScanHelperStats,
) -> bool {
    if out.is_null() {
        return false;
    }
    let observed = catch_unwind(|| {
        SCANS.try_with(|table| {
            let scans = table.try_borrow().ok()?;
            let scan = scans.get(&id)?;
            if scan.failure.is_some() {
                return None;
            }
            scan.pool.pruning_stats()
        })
    });
    let Ok(Ok(Some(stats))) = observed else {
        out.write(PgDatalakeScanHelperStats::default());
        return false;
    };
    out.write(PgDatalakeScanHelperStats {
        files_skipped: stats.files_skipped,
        files_opened: stats.files_opened,
        bytes_opened: stats.bytes_opened,
        row_groups_total: stats.groups.considered,
        row_groups_pruned: stats.groups.pruned,
        page_rows_skipped: stats.page_rows_skipped,
        decode_rows_skipped: stats.decode_rows_skipped,
    });
    true
}

/// What a helper scan did, for a measurement. Times are nanoseconds.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeScanHelperWork {
    /// The most that waited in the queue at once, each at its own moment.
    pub peak_batches: u64,
    pub peak_bytes: u64,
    /// Helpers waiting for room in the queue, summed over them, up to now.
    pub full_ns: u64,
    /// The caller waiting for a batch, for files to open, and at the end of
    /// the files for the helpers to finish.
    pub empty_ns: u64,
    pub open_ns: u64,
    pub join_ns: u64,
}

impl From<&PoolWork> for PgDatalakeScanHelperWork {
    fn from(work: &PoolWork) -> Self {
        let ns = |time: std::time::Duration| u64::try_from(time.as_nanos()).unwrap_or(u64::MAX);
        Self {
            peak_batches: work.peak_batches as u64,
            peak_bytes: work.peak_bytes as u64,
            full_ns: ns(work.full),
            empty_ns: ns(work.empty),
            open_ns: ns(work.open),
            join_ns: ns(work.join),
        }
    }
}

/// Read a live handle's work on its creating thread, at any time before
/// stop. `batches` gets the count each helper queued, for the first `len`
/// of them. A borrowed batch stays valid. False leaves both untouched.
///
/// # Safety
/// `out` must be writable and `batches` writable for `len` counts. Both
/// must be disjoint from scan storage.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_work(
    id: u64,
    out: *mut PgDatalakeScanHelperWork,
    batches: *mut u64,
    len: u32,
) -> bool {
    let observed = catch_unwind(|| {
        SCANS.try_with(|table| Some(table.try_borrow().ok()?.get(&id)?.pool.work()))
    });
    let Ok(Ok(Some(work))) = observed else {
        return false;
    };
    out.write((&work).into());
    for (index, count) in work.batches.iter().take(len as usize).enumerate() {
        batches.add(index).write(*count);
    }
    true
}

/// Stop and join on the creating thread. Returns 0 on stop, 1 for an
/// absent handle (including a repeated stop), or 2 on error.
///
/// # Safety
/// Error storage is null or writable for `err_len` bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_helpers_stop(
    id: u64,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        let removed = registry(|scans| Ok(scans.remove(&id)))?;
        Ok(i32::from(removed.is_none()))
    }))
    .unwrap_or_else(|panic| Err(panic_message(&panic)));
    result.unwrap_or_else(|message| {
        set_err(err_buf, err_len, &message);
        2
    })
}

#[cfg(test)]
pub(super) fn release_probe(id: u64) -> impl Fn() -> bool {
    SCANS.with(|table| table.borrow()[&id].pool.release_probe())
}

/// Cancel and join all scans on the calling thread, invalidating every
/// handle and borrowed batch. For backend exit outside any helper call.
/// Returns false for a busy or unavailable registry or an internal panic.
#[no_mangle]
pub extern "C" fn pg_datalake_scan_helpers_stop_all() -> bool {
    catch_unwind(|| {
        registry(|scans| {
            // Stop dispatch everywhere before waiting for any one pool.
            for scan in scans.values() {
                scan.pool.cancel();
            }
            scans.clear();
            Ok(())
        })
        .is_ok()
    })
    .unwrap_or(false)
}

// Simulate an abandoned active open for the last-resort exit test only.
#[cfg(test)]
pub(super) fn abandon_open(id: u64) {
    SCANS.with(|table| {
        table
            .borrow_mut()
            .get_mut(&id)
            .unwrap()
            .pool
            .dispatch(1)
            .unwrap();
    });
}

// Scripted pool tests can reach the caller without enabling budgeted scans.
#[cfg(all(test, target_os = "linux"))]
pub(super) fn register_output_test(pool: ScanPool) -> u64 {
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    registry(|scans| {
        scans.insert(id, Scan::new(pool, None));
        Ok(id)
    })
    .unwrap()
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn check_caller_storage(id: u64, live: bool) {
    SCANS.with(|table| {
        let scans = table.borrow();
        let scan = &scans[&id];
        if live {
            assert_eq!(scan.columns.capacity(), scan.columns.len());
            assert_eq!(scan.view.capacity(), scan.view.len());
            assert!(scan.output.is_some());
        } else {
            assert_eq!(scan.columns.capacity(), 0);
            assert_eq!(scan.view.capacity(), 0);
            assert!(scan.output.is_none());
            assert!(scan.pool.caller_limit().is_none());
        }
    });
}

#[test]
fn caller_conversion_names_the_original_escaped_field_after_input_release() {
    use arrow::array::StringArray;
    use std::ffi::CString;
    use std::sync::Arc;

    let (read, _server) = crate::read_task_tests::scan_helpers::ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let names = CString::new(r#"["label","caf\u00e9,\"quoted\""]"#).unwrap();
    // SAFETY: the input pointers are live for begin. No callback or error buffer.
    let id = unsafe {
        pg_datalake_scan_helpers_begin(
            &raw const session,
            names.as_ptr(),
            1,
            1,
            1024,
            None,
            std::ptr::null_mut(),
            0,
        )
    };
    assert_ne!(id, 0);
    drop(names);
    drop(session);

    // The real worker checks text before emitting it. Supply a bad second
    // column directly to exercise the caller's own conversion error.
    let mut scan = registry(|scans| Ok(scans.remove(&id).unwrap())).unwrap();
    scan.pool.stop();
    let batch = |live: Vec<u32>| OutputBatch {
        view: None,
        file: 0,
        start_abs: 0,
        live_idx: live.into(),
        rows: 2,
        columns: vec![
            Arc::new(StringArray::from(vec!["ok"; 2])),
            Arc::new(StringArray::from(vec!["good", "bad\0text"])),
        ],
    };
    // Bad text in a row the scan excluded raises nothing here either.
    assert!(scan.present(batch(vec![0])).is_ok());
    let Err(message) = scan.present(batch(vec![0, 1])) else {
        panic!("accepted invalid text")
    };
    assert_eq!(
        message,
        r#"storage decode error: column "café,\"quoted\"" value contains an interior NUL byte and cannot be returned as text"#
    );
}
