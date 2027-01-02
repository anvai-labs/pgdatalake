//! The single C ABI boundary of pgdatalake-core (specs/lakehouse/RULES.md §4).
//!
//! Contract:
//! - no Rust types cross the boundary other than opaque handles, plain C
//!   strings, and caller-owned error buffers;
//! - no panics unwind across the boundary — every entry point runs inside
//!   `catch_unwind` and failures return NULL + a message in the caller buffer.

// Keep the host gate on this module so cbindgen emits one unconditional host header.
#![cfg(feature = "host-integration")]
// Only module allowed to relax the crate-level `deny(unsafe_code)`: the
// `#[no_mangle]` export below is an unsafe attribute.
#![allow(unsafe_code)]

use std::ffi::{c_char, CStr, CString};

use std::collections::HashSet;

mod column_budget;
mod projection;
mod staged;
pub use staged::*;
mod managed_read;
mod scan_helpers;
pub use scan_helpers::*;
mod rewrite;
#[cfg(test)]
mod rewrite_tests;
pub use rewrite::*;
mod orphans;
pub use orphans::*;
#[cfg(all(test, feature = "host-integration"))]
mod copy_tests;
#[cfg(all(test, target_os = "linux", feature = "host-integration"))]
mod instance_tests;
#[cfg(test)]
mod managed_read_tests;
#[cfg(test)]
mod membership_shadow;
#[cfg(all(test, feature = "host-integration"))]
mod panic_tests;
#[cfg(test)]
mod physical_row_tests;
#[cfg(test)]
pub(crate) mod scan_helpers_tests;
#[cfg(test)]
mod stat_tests;
#[cfg(all(test, feature = "host-integration"))]
mod timestamp_range_tests;
#[cfg(test)]
mod write_panic_tests;
pub use managed_read::*;
mod native_send;
mod publication_material;
pub use native_send::*;
pub use publication_material::{
    PgDatalakeCredentialBytes, PgDatalakePublicationCredentialMaterial,
};

use crate::late_coverage::{CutoffChange, LateCoverage};
use crate::parquet::{DecodeBatchRows, ReadWindowGrowth, GROUP_PREFETCH_OFF};
pub use crate::read_binding::PgDatalakeReadStatus;
use crate::read_binding::{PreparedReadPlan, ReadBinding, ReadError, ReadTaskOptions};
use crate::read_controls::ReadProfileV1;
pub use crate::read_estimate::FullPassEstimate;
use crate::read_parallel::{FileOpenQueue, Lookahead};
pub use crate::read_parallel::{FileOpenStats, PG_DATALAKE_FILE_OPEN_MAX};
use crate::read_policy::ReadPreferences;
use crate::read_tile::{tile_in_order, ReadTileLimits};
use crate::session::{CatalogClient, S3ClientOptions};
pub use crate::stats_head::PgDatalakeStatsHead;
use crate::table_reader::{names_snapshot, TableReader};
use crate::visit_order::{task_at, VisitOrder};
use anvai_io_plan::top_n::KeyOrder;
use projection::Projection;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

// Both diagnostic callers supply bounded, NUL-terminated text from PostgreSQL.
unsafe fn shadow_input<T: serde::de::DeserializeOwned>(input: *const c_char) -> Option<T> {
    if input.is_null() {
        return None;
    }
    let bytes = unsafe { CStr::from_ptr(input) }.to_bytes();
    if bytes.len() > 1024 * 1024 {
        return None;
    }
    serde_json::from_slice(bytes).ok()
}

/// Returns a negative sentinel for unsupported evidence.
///
/// # Safety
/// A non-null pointer must address a NUL-terminated input for this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_shadow_integer_join(input: *const c_char) -> f64 {
    std::panic::catch_unwind(|| {
        unsafe { shadow_input::<crate::join_estimate::IntegerJoinEvidence>(input) }?
            .estimated_pairs()
    })
    .ok()
    .flatten()
    .unwrap_or(-1.0)
}

/// Maximum live input rows per side, including rows discarded for NULLs.
pub const PG_DATALAKE_FILTERED_LIMIT: u32 = 32_768;

/// One complete non-NULL row in the host-certified projection.
#[repr(C)]
pub struct PgDatalakeFilteredKey {
    pub first: i64,
    pub second: i64,
    pub selector: i64,
}

/// Counts strict equality pairs after applying both selector equalities.
/// Returns a negative sentinel for unsupported evidence.
///
/// # Safety
/// Each non-null, aligned, in-limit input must name a single initialized
/// array of the given length, immutable for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_shadow_filtered_join(
    left: *const PgDatalakeFilteredKey,
    left_len: u32,
    left_value: i64,
    right: *const PgDatalakeFilteredKey,
    right_len: u32,
    right_value: i64,
) -> f64 {
    let mut stats = crate::shadow::overlap::KeyOverlap::default();
    // SAFETY: same input contract and a local output.
    if unsafe {
        pg_datalake_shadow_overlap(
            left,
            left_len,
            left_value,
            right,
            right_len,
            right_value,
            &raw mut stats,
        )
    } {
        // 32,768 rows per side bound the product to 2^30.
        u32::try_from(stats.pairs).map_or(-1.0, f64::from)
    } else {
        -1.0
    }
}

/// Obtain membership and multiplicity with a single exact verification.
///
/// # Safety
/// Inputs follow `pg_datalake_shadow_filtered_join`. A non-null, aligned
/// output must be writable and disjoint from both inputs.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_shadow_overlap(
    left: *const PgDatalakeFilteredKey,
    left_len: u32,
    left_value: i64,
    right: *const PgDatalakeFilteredKey,
    right_len: u32,
    right_value: i64,
    out: *mut crate::shadow::overlap::KeyOverlap,
) -> bool {
    fn selected(
        rows: &[PgDatalakeFilteredKey],
        value: i64,
    ) -> impl Iterator<Item = [i64; 2]> + Clone + '_ {
        rows.iter()
            .filter(move |row| row.selector == value)
            .map(|row| [row.first, row.second])
    }

    if out.is_null() || !out.is_aligned() {
        return false;
    }
    std::panic::catch_unwind(|| {
        for (rows, len) in [(left, left_len), (right, right_len)] {
            if rows.is_null() || !rows.is_aligned() || len > PG_DATALAKE_FILTERED_LIMIT {
                return None;
            }
        }
        // SAFETY: the caller owns both arrays and the bound keeps byte
        // lengths below isize::MAX even on 32-bit hosts.
        let left = unsafe { std::slice::from_raw_parts(left, left_len as usize) };
        let right = unsafe { std::slice::from_raw_parts(right, right_len as usize) };
        crate::shadow::overlap::overlap(selected(left, left_value), selected(right, right_value))
    })
    .ok()
    .flatten()
    .is_some_and(|stats| {
        // SAFETY: output checked above and exclusive by contract.
        unsafe { out.write(stats) };
        true
    })
}

/// Returns zero matching samples when the caller lacks comparable observations.
///
/// # Safety
/// A non-null pointer must address a NUL-terminated input for this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_shadow_full_pass(input: *const c_char) -> FullPassEstimate {
    std::panic::catch_unwind(|| {
        unsafe { shadow_input::<crate::read_estimate::FullPassHistory>(input) }?.estimate()
    })
    .ok()
    .flatten()
    .unwrap_or_default()
}

/// Available logical CPUs for this process at planning time. The platform
/// estimate accounts for affinity and supported CPU quotas. A failed probe
/// permits only the caller, without launching any additional workers.
#[no_mangle]
pub extern "C" fn pg_datalake_available_parallelism() -> i32 {
    std::panic::catch_unwind(|| {
        std::thread::available_parallelism()
            .ok()
            .and_then(|cpus| i32::try_from(cpus.get()).ok())
            .unwrap_or(1)
    })
    .unwrap_or(1)
}

/// Static, NUL-terminated version string of the core, in the form
/// `pgdatalake-core <major>.<minor>.<patch> (<milestone>)`.
///
/// # C signature (cbindgen-generated `pg_datalake_core.h`)
/// `const char *pg_datalake_core_version(void);`
#[no_mangle]
pub extern "C" fn pg_datalake_core_version() -> *const c_char {
    version_cstr().as_ptr()
}

/// The version string as a borrowed C string; single source of truth for the
/// exported ABI value and its unit test.
fn version_cstr() -> &'static CStr {
    c"pgdatalake-core 0.1.0 (M0)"
}

/// An open planned scan; opaque handle owned by the C side, freed with
/// `pg_datalake_scan_free`. File-path `CStrings` are precomputed so accessors
/// return stable pointers for the session's lifetime.
/// Composed per-column manifest statistics (spec 19 §4b and the planner
/// statistics sources): `value_counts` and null counts summed across the
/// planned data files, bound presence, metric coverage, and the table-wide
/// lower/upper bounds with their own coverage. Composed by
/// `stat_bounds::compose_column_stat`.
pub type ColumnStat = crate::stat_bounds::ComposedColumnStat;

// PostgreSQL compatibility profile shared with GUC boot and RESET.
pub const PG_DATALAKE_GROUP_GAP_DEFAULT: i32 = 16 * 1024;
pub const PG_DATALAKE_RANGE_PREFETCH_DEFAULT: i32 = 4;
pub const PG_DATALAKE_COALESCING_DEFAULT: bool = true;
pub const PG_DATALAKE_PARALLEL_RANGES_DEFAULT: bool = false;

static READ_GROUP_GAP: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(PG_DATALAKE_GROUP_GAP_DEFAULT);
static READ_GROUP_THRESHOLD: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(GROUP_PREFETCH_OFF);

#[no_mangle]
pub extern "C" fn pg_datalake_core_group_gap_set(bytes: i32) {
    READ_GROUP_GAP.store(bytes, std::sync::atomic::Ordering::Relaxed);
}

#[no_mangle]
pub extern "C" fn pg_datalake_core_group_threshold_set(bps: i32) {
    READ_GROUP_THRESHOLD.store(bps, std::sync::atomic::Ordering::Relaxed);
}

static READ_COALESCING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(PG_DATALAKE_COALESCING_DEFAULT);
static PARALLEL_SMALL_RANGES: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(PG_DATALAKE_PARALLEL_RANGES_DEFAULT);
// Stay serial before registration. The GUC assign hook supplies the PG width.
static RANGE_PREFETCH_CONCURRENCY: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(1);
static DECODE_BATCH_ROWS: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(crate::parquet::PG_DATALAKE_BATCH_ROWS_DEFAULT);

/// The Postgres backend snapshots this GUC at scan creation, including
/// parallel workers. Invalid non-Postgres calls revert to the safe default.
#[no_mangle]
pub extern "C" fn pg_datalake_core_set_decode_batch_rows(rows: i32) {
    DECODE_BATCH_ROWS.store(rows, std::sync::atomic::Ordering::Relaxed);
}

pub const PG_DATALAKE_WINDOW_OFF: i32 = 0;
pub const PG_DATALAKE_WINDOW_ON: i32 = 1;
pub const PG_DATALAKE_WINDOW_AUTO: i32 = 2;
pub const PG_DATALAKE_WINDOW_BUDGETED: i32 = 3;
pub const PG_DATALAKE_WINDOW_BULK: i32 = 4;

/// Boot value shared with direct, recorded and Python scans. RESET must
/// restore the reader policy, independent of the current backend override.
#[no_mangle]
pub const extern "C" fn pg_datalake_core_read_window_growth_default() -> i32 {
    match ReadWindowGrowth::DEFAULT {
        ReadWindowGrowth::Off => PG_DATALAKE_WINDOW_OFF,
        ReadWindowGrowth::On => PG_DATALAKE_WINDOW_ON,
        ReadWindowGrowth::Auto => PG_DATALAKE_WINDOW_AUTO,
        ReadWindowGrowth::Budgeted => PG_DATALAKE_WINDOW_BUDGETED,
        ReadWindowGrowth::Bulk => PG_DATALAKE_WINDOW_BULK,
    }
}

// Backend-local GUC, snapshotted once for each PostgreSQL scan.
static READ_WINDOW_GROWTH: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(pg_datalake_core_read_window_growth_default());

fn read_window_growth_mode(code: i32) -> ReadWindowGrowth {
    match code {
        PG_DATALAKE_WINDOW_ON => ReadWindowGrowth::On,
        PG_DATALAKE_WINDOW_AUTO => ReadWindowGrowth::Auto,
        PG_DATALAKE_WINDOW_BUDGETED => ReadWindowGrowth::Budgeted,
        PG_DATALAKE_WINDOW_BULK => ReadWindowGrowth::Bulk,
        _ => ReadWindowGrowth::Off,
    }
}

#[no_mangle]
pub extern "C" fn pg_datalake_core_parallel_small_ranges_set_enabled(enabled: bool) {
    PARALLEL_SMALL_RANGES.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

#[no_mangle]
pub extern "C" fn pg_datalake_core_range_prefetch_concurrency_set(concurrency: i32) {
    RANGE_PREFETCH_CONCURRENCY.store(usize::try_from(concurrency).unwrap_or(1), Ordering::Relaxed);
}

#[no_mangle]
pub extern "C" fn pg_datalake_core_read_coalescing_set_enabled(enabled: bool) {
    READ_COALESCING.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// `lakehouse.skip_file_head`: scans trust the manifest's file sizes and
/// open their Parquet files without a HEAD (spec 23 §5).
#[no_mangle]
pub extern "C" fn pg_datalake_core_skip_file_head_set_enabled(enabled: bool) {
    crate::read_parallel::set_skip_file_head(enabled);
}

/// `lakehouse.metadata_aggregates`: whether a scan that opens may answer
/// [`pg_datalake_scan_exact_column`]. Late range pruning is independent.
static PROVE_AGGREGATES: AtomicBool = AtomicBool::new(false);

#[no_mangle]
pub extern "C" fn pg_datalake_core_metadata_aggregates_set_enabled(enabled: bool) {
    PROVE_AGGREGATES.store(enabled, Ordering::Relaxed);
}

/// Accept a raw integer at the ABI. Unknown codes select Off when sampled.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_window_growth_set_mode(code: i32) {
    READ_WINDOW_GROWTH.store(code, std::sync::atomic::Ordering::Relaxed);
}

/// The item at an index the host counts in 64 bits.
fn at<T>(items: &[T], idx: u64) -> Option<&T> {
    items.get(usize::try_from(idx).ok()?)
}

// PostgreSQL has already applied server, session and transaction scope.
// Capture once on the backend thread, including for helper tasks.
fn scan_preferences() -> ReadPreferences {
    ReadPreferences {
        window_growth: Some(read_window_growth_mode(
            READ_WINDOW_GROWTH.load(Ordering::Relaxed),
        )),
        decode_batch_rows: usize::try_from(DECODE_BATCH_ROWS.load(Ordering::Relaxed))
            .ok()
            .and_then(DecodeBatchRows::new),
        coalescing: Some(READ_COALESCING.load(Ordering::Relaxed)),
        parallel_small_ranges: Some(PARALLEL_SMALL_RANGES.load(Ordering::Relaxed)),
        range_prefetch_concurrency: Some(RANGE_PREFETCH_CONCURRENCY.load(Ordering::Relaxed)),
        group_gap_bytes: Some(READ_GROUP_GAP.load(Ordering::Relaxed)),
        whole_group_threshold_bps: Some(READ_GROUP_THRESHOLD.load(Ordering::Relaxed)),
    }
}

pub struct ScanSession {
    preferences: ReadPreferences,
    read: PreparedReadPlan,
    file_open: FileOpenQueue,
    completed_visible_file: Arc<AtomicBool>,
    rows_given: Arc<AtomicBool>,
    /// What the last task open of this session said: `ReadOk` after an open
    /// that succeeded, and before the first one.
    open_status: PgDatalakeReadStatus,
    tile_end: usize,
    // Exclusive lookahead limit for the next paired probe. No build pointers survive.
    paired_open_end: usize,
    // The task whose manifest entry holds none of the key pairs, though its
    // columns are not proved. Its open decides.
    paired_out: Option<usize>,
    // Pruning can skip task zero. A permit request is not a successful open.
    // A position of the visit order, as the two limits above are.
    last_tiled: Option<usize>,
    // The session publishes immutable hints. A helper opening a file may
    // still own the previous snapshot after narrowing or rewind.
    late: LateCoverage,
    /// The files in another order than the plan's. It outlives a rewind.
    order: Option<Arc<VisitOrder>>,
    file_paths: Vec<CString>,
    field_ids: Vec<i64>,
    field_names: Vec<CString>,
    column_stats: std::collections::BTreeMap<i64, ColumnStat>,
    /// Where the scan had its table's catalog answer, and that answer's age
    /// when the scan opened. `None` for a scan that is not given one: a bound
    /// or managed read, a parallel worker's import.
    table_answer: Option<(crate::reuse::scope::PointerSource, std::time::Duration)>,
    /// Only an ordinary catalog scan opened with [`PROVE_AGGREGATES`]
    /// enabled may answer exact aggregate requests.
    prove_aggregates: bool,
}

impl ScanSession {
    fn continues_tiled_scan(&self, position: usize) -> bool {
        self.last_tiled.is_some_and(|last| last < position)
    }

    fn task_at(&self, position: usize) -> usize {
        task_at(self.order.as_deref(), position)
    }

    fn position_of(&self, task: usize) -> usize {
        self.order
            .as_ref()
            .map_or(task, |order| order.position(task))
    }

    /// Visit the files in another order. Nothing may have been read ahead.
    fn set_order(&mut self, order: Option<VisitOrder>) {
        self.file_open.reset();
        self.tile_end = 0;
        self.last_tiled = None;
        self.order = order.map(Arc::new);
    }

    /// Record where the scan had its table's catalog answer, as of now.
    fn answered_by(mut self, source: Option<crate::reuse::scope::PointerSource>) -> Self {
        use crate::reuse::scope::PointerSource::{Asked, Kept, Planned};
        self.table_answer = source.map(|source| match source {
            Asked => (source, std::time::Duration::ZERO),
            Planned(at) | Kept(at) => (source, at.elapsed()),
        });
        self
    }

    fn read_options<'a>(
        &self,
        read_interrupt: Option<extern "C" fn() -> bool>,
        join_predicate: Option<&'a Arc<crate::scan::ScanPredicate>>,
    ) -> ReadTaskOptions<'a> {
        ReadTaskOptions {
            interrupt: read_interrupt,
            cancellation: None,
            preferences: self.preferences,
            continued_file: self.completed_visible_file.load(Ordering::Relaxed),
            rows_given: self.rows_given.load(Ordering::Relaxed),
            join_predicate,
            row_predicate: None,
            cutoff: None,
            paired_out: false,
            as_stored: &[],
        }
    }

    fn join_keeps_task(&self, index: usize) -> bool {
        self.read
            .join_keeps_task(index, self.late.hint().map(Arc::as_ref))
    }

    fn from_read_plan(read: PreparedReadPlan) -> Self {
        Self::with_preferences(read, scan_preferences())
    }

    fn with_preferences(read: PreparedReadPlan, preferences: ReadPreferences) -> Self {
        let plan = read.plan();
        let schema = read.schema();
        // One entry per schema field, composed over the planned data files.
        // Coverage (`covered`) = EVERY planned file reported `value_counts`
        // for the field: the metric is optional per Iceberg, and a sum over
        // partial coverage is neither an upper bound nor a null floor.
        let data_files: Vec<&crate::manifest::DataFile> =
            plan.tasks.iter().map(|t| &t.entry.data_file).collect();
        let column_stats: std::collections::BTreeMap<i64, ColumnStat> = schema
            .fields
            .iter()
            .map(|f| {
                (
                    f.id,
                    crate::stat_bounds::compose_column_stat(
                        data_files.iter().copied(),
                        f.id,
                        &f.r#type,
                    ),
                )
            })
            .collect();
        Self {
            file_open: FileOpenQueue::new(1),
            completed_visible_file: Arc::default(),
            rows_given: Arc::default(),
            open_status: PgDatalakeReadStatus::ReadOk,
            tile_end: 0,
            paired_open_end: usize::MAX,
            paired_out: None,
            last_tiled: None,
            late: LateCoverage::default(),
            order: None,
            preferences,
            file_paths: plan
                .tasks
                .iter()
                .map(|t| CString::new(t.entry.data_file.file_path.as_str()).unwrap_or_default())
                .collect(),
            field_ids: schema.fields.iter().map(|f| f.id).collect(),
            field_names: schema
                .fields
                .iter()
                .map(|f| CString::new(f.name.as_str()).unwrap_or_default())
                .collect(),
            column_stats,
            read,
            table_answer: None,
            prove_aggregates: false,
        }
    }

    fn resolve_row(&self, task_idx: u64, row_position: u64) -> Option<PgDatalakePhysicalRow> {
        let index = usize::try_from(task_idx).ok()?;
        let plan = self.read.plan();
        let task = plan.tasks.get(index)?;
        let file = &task.entry.data_file;
        let path = self.file_paths.get(index)?;
        if row_position >= u64::try_from(file.record_count).ok()?
            || path.as_bytes().is_empty()
            || task.sequence_number < 0
            || file.file_size_in_bytes < 0
            || plan.table_uuid.is_nil()
            || plan.snapshot_id < 0
        {
            return None;
        }
        Some(PgDatalakePhysicalRow {
            table_uuid: *plan.table_uuid.as_bytes(),
            parent_snapshot_id: plan.snapshot_id,
            file_path: path.as_ptr(),
            data_sequence_number: task.sequence_number,
            row_position,
            record_count: file.record_count,
            file_size_in_bytes: file.file_size_in_bytes,
        })
    }
}

/// Copy `msg` into the caller-owned error buffer (truncated, NUL-terminated).
/// NULL buffer = caller ignores error text.
unsafe fn set_err(buf: *mut c_char, len: usize, msg: &str) {
    if buf.is_null() || len == 0 {
        return;
    }
    let bytes = msg.as_bytes();
    let n = bytes.len().min(len - 1);
    let dst = std::slice::from_raw_parts_mut(buf.cast::<u8>(), len);
    dst[..n].copy_from_slice(&bytes[..n]);
    dst[n] = 0;
}

/// Null-tolerant C string read; allocates a lossy String (boundary calls are
/// per-user-statement, so the copy is trivial next to the scan itself).
unsafe fn borrow_string(p: *const c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    CStr::from_ptr(p).to_string_lossy().into_owned()
}

/// Plan a scan over one catalog table. Returns an opaque session handle, or
/// NULL with `err_buf` populated. All string args are null-tolerant.
///
/// # Safety
/// - all `*const c_char` args must be NULL or valid NUL-terminated strings;
/// - `err_buf` must be NULL or writable for `err_len` bytes;
/// - the returned handle must be freed exactly once with
///   `pg_datalake_scan_free`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_new(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    predicate_json: *const c_char,
    snapshot_selector_json: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ScanSession {
    pg_datalake_scan_new_guarded_interruptible(
        endpoint,
        warehouse,
        token,
        namespace,
        table,
        s3_endpoint,
        s3_access_key,
        s3_secret_key,
        predicate_json,
        snapshot_selector_json,
        std::ptr::null(),
        std::ptr::null(),
        std::ptr::null(),
        None,
        std::ptr::null_mut(),
        err_buf,
        err_len,
    )
}

fn plan_panic_msg(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unexpected panic in pgdatalake-core".to_string()
    }
}

// Internal DSM envelope, never a persistent or cross-version plan.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct WorkerScanPlan {
    read: crate::read_binding::PlanExport,
    preferences: ReadProfileV1,
}

/// Export the planned read of a live scan session as a JSON document for
/// parallel workers (spec 02-iceberg-reader: workers consume the leader's
/// authorized immutable task list).  Contains the task inventory, delete
/// membership, schema, storage options and predicate.  The caller frees the
/// returned string with `pg_datalake_import_result_free`.  Returns NULL and
/// fills `err_buf` on failure.
///
/// # Safety
/// `session` must be a live `ScanSession`; `err_buf` is NULL or `err_len`
/// writable bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_export_plan(
    session: *mut ScanSession,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        session
            .as_ref()
            .ok_or_else(|| "NULL scan session".to_string())
            .and_then(|s| {
                serde_json::to_string(&WorkerScanPlan {
                    read: s.read.to_export(),
                    preferences: ReadProfileV1::snapshot(s.preferences, true),
                })
                .map_err(|e| format!("plan export: {e}"))
            })
    }));
    let json: Result<CString, String> = result
        .unwrap_or_else(|panic| Err(plan_panic_msg(panic.as_ref())))
        .and_then(|json| CString::new(json).map_err(|_| "plan export: interior NUL".to_string()));
    match json {
        Ok(c) => c.into_raw(),
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            std::ptr::null_mut()
        }
    }
}

/// Build a scan session from a leader's exported plan WITHOUT any catalog
/// request: the worker opens exactly the tasks the leader planned, under the
/// leader's delete membership.  Workers keep the leader's preferences
/// and recheck interruption support on open.  Object-store credentials are
/// not part of the plan (an export lives in shared memory):
/// the caller supplies this process's own through
/// `s3_access_key` / `s3_secret_key` (NULL or empty = none).
///
/// # Safety
/// `plan_json` must be a valid NUL-terminated C string. The parser
/// checks the same-build export format. Key arguments are NULL or valid
/// NUL-terminated C strings; the returned session is freed exactly once with
/// `pg_datalake_scan_free`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_import_plan(
    plan_json: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ScanSession {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let json = borrow_string(plan_json);
        let export: WorkerScanPlan =
            serde_json::from_str(&json).map_err(|e| format!("plan import: {e}"))?;
        let key = || -> Option<String> {
            let k = unsafe { borrow_string(s3_access_key) };
            (!k.is_empty()).then_some(k)
        };
        let secret = || -> Option<String> {
            let k = unsafe { borrow_string(s3_secret_key) };
            (!k.is_empty()).then_some(k)
        };
        let preferences = export.preferences.complete()?;
        let read = PreparedReadPlan::from_worker_export(export.read, key(), secret())?;
        Ok(ScanSession::with_preferences(read, preferences))
    }));
    return_credit();
    match result.unwrap_or_else(|panic| Err(plan_panic_msg(panic.as_ref()))) {
        Ok(session) => Box::into_raw(Box::new(session)),
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            std::ptr::null_mut()
        }
    }
}

/// Server-owned inputs for an enrolled S3 read. A non-null binding always
/// requires all fields, with an empty catalog prefix representing no prefix.
#[repr(C)]
pub struct PgDatalakeReadBinding {
    pub expected_table_uuid: *const c_char,
    pub storage_root: *const c_char,
    pub catalog_prefix: *const c_char,
    pub s3_region: *const c_char,
}

/// Select a scan predicate using the schema from the same catalog
/// observation that will supply the scan's snapshot and tasks.
#[repr(C)]
pub struct PgDatalakeScanPredicateGuard {
    pub exact_fields: *const c_char,
    pub fallback_json: *const c_char,
    pub fallback_used: *mut bool,
}

// Schema alone must suffice. Reading column statistics here would sum
// record counts over the entire task inventory for each projected column.
fn projected_types(
    schema: &crate::catalog::metadata::Schema,
    names: &[&str],
) -> Option<Vec<(i32, u32, u32)>> {
    // Index just the requested names. Do not retain a second copy of the
    // schema or perform one scan of it per projected column.
    let mut requested: std::collections::HashMap<_, _> =
        names.iter().map(|&name| (name, None)).collect();
    for field in &schema.fields {
        if let Some(slot) = requested.get_mut(field.name.as_str()) {
            if slot.is_some() {
                return None;
            }
            let (code, precision, scale) = crate::stat_bounds::stat_type(&field.r#type);
            *slot = Some((code as i32, precision, scale));
        }
    }
    names
        .iter()
        .map(|name| requested.get(name).copied().flatten())
        .collect()
}

/// One requested name and its resolved schema type.
#[repr(C)]
pub struct PgDatalakeProjectedType {
    pub name: *const c_char,
    pub type_code: i32,
    pub precision: u32,
    pub scale: u32,
}

/// Resolve the open scan's projection in a single schema pass.
///
/// # Safety
/// The session must be live or NULL. The array must contain `count`
/// writable records with valid NUL-terminated names, disjoint from the
/// session and name storage. NULL pointers decline the proof.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_projection_types(
    session: *const ScanSession,
    columns: *mut PgDatalakeProjectedType,
    count: usize,
) -> bool {
    let Some(s) = (unsafe { session.as_ref() }) else {
        return false;
    };
    if columns.is_null() || count == 0 || count > s.read.schema().fields.len() {
        return false;
    }
    let columns = unsafe { std::slice::from_raw_parts_mut(columns, count) };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut names = Vec::with_capacity(count);
        for column in columns.iter() {
            if column.name.is_null() {
                return None;
            }
            names.push(unsafe { CStr::from_ptr(column.name) }.to_str().ok()?);
        }
        projected_types(s.read.schema(), &names)
    }));
    let Ok(Some(types)) = result else {
        return false;
    };
    for (column, (code, precision, scale)) in columns.iter_mut().zip(types) {
        column.type_code = code;
        column.precision = precision;
        column.scale = scale;
    }
    true
}

fn exact_fields_hold(schema: &crate::catalog::metadata::Schema, proof: &str) -> bool {
    !proof.is_empty()
        && proof.split(';').all(|field| {
            let mut parts = field.rsplitn(4, ':');
            let (Some(scale), Some(precision), Some(code), Some(name)) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return false;
            };
            let mut matches = schema.fields.iter().filter(|field| field.name == name);
            let Some(field) = matches.next() else {
                return false;
            };
            let (actual, actual_precision, actual_scale) =
                crate::stat_bounds::stat_type(&field.r#type);
            matches.next().is_none()
                && code.parse::<i32>() == Ok(actual as i32)
                && precision.parse::<u32>() == Ok(actual_precision)
                && scale.parse::<u32>() == Ok(actual_scale)
        })
}

fn scan_predicate_from_json(json: &str) -> Result<Option<crate::scan::ScanPredicate>, ReadError> {
    if json.is_empty() {
        return Ok(None);
    }
    let value = serde_json::from_str(json)
        .map_err(|e| ReadError::unsupported(format!("predicate JSON: {e}")))?;
    crate::scan::predicate_from_json(&value)
        .map(Some)
        .map_err(ReadError::unsupported)
}

/// What a scan open names: the catalog, the table and its snapshot, and the
/// probe that can interrupt the load.
struct ScanOpenTarget<'a> {
    endpoint: &'a str,
    warehouse: &'a str,
    ns_levels: &'a [&'a str],
    table: &'a str,
    selector: Option<&'a crate::catalog::metadata::SnapshotSelector>,
    read_interrupt: Option<extern "C" fn() -> bool>,
}

/// The predicates of a scan open: the pushed one, and under a guard the
/// producer's own.
struct GuardedPredicates<'a> {
    guard: Option<&'a PgDatalakeScanPredicateGuard>,
    predicate: Option<crate::scan::ScanPredicate>,
    own_predicate: Option<crate::scan::ScanPredicate>,
}

/// The read an unbound scan open planned from the table it observed.
struct ObservedRead {
    read: PreparedReadPlan,
    fallback_used: bool,
    source: crate::reuse::scope::PointerSource,
}

/// Prepare the read of a bound scan: the binding enrolls the S3 read.
///
/// # Safety
/// The strings of `binding` must be NULL or valid NUL-terminated strings.
unsafe fn bound_read(
    target: &ScanOpenTarget<'_>,
    binding: &PgDatalakeReadBinding,
    token: String,
    s3: S3ClientOptions,
    predicate: Option<&crate::scan::ScanPredicate>,
) -> Result<PreparedReadPlan, ReadError> {
    if binding.catalog_prefix.is_null() || target.warehouse.is_empty() {
        return Err(ReadError::unsupported(
            "bound reads require warehouse and catalog prefix options",
        ));
    }
    let binding = ReadBinding::new(
        &unsafe { borrow_string(binding.expected_table_uuid) },
        unsafe { borrow_string(binding.storage_root) },
        unsafe { borrow_string(binding.catalog_prefix) },
        unsafe { borrow_string(binding.s3_region) },
        target.endpoint,
        token,
    )?;
    binding
        .scan(
            target.ns_levels,
            target.table,
            s3,
            predicate,
            target.selector,
            target.read_interrupt,
        )?
        .prepare()
}

/// Observe the table, plan its files and prepare the read of an unbound scan,
/// checking the guard's conversion proof against the observed schema.
///
/// # Safety
/// `projection_json` and the strings of the guard must be NULL or valid
/// NUL-terminated strings.
unsafe fn observed_read(
    target: &ScanOpenTarget<'_>,
    token: &str,
    s3: &S3ClientOptions,
    predicates: GuardedPredicates<'_>,
    projection_json: *const c_char,
) -> Result<ObservedRead, ReadError> {
    let GuardedPredicates {
        guard,
        predicate,
        own_predicate,
    } = predicates;
    let client = TableReader::new(target.endpoint, target.warehouse, token, s3)?;
    let explicit =
        s3.endpoint.is_some() && s3.access_key_id.is_some() && s3.secret_access_key.is_some();
    let _scope = crate::reuse::scope::implicit();
    let projection = unsafe { borrow_string(projection_json) };
    let projection = Projection::parse(&projection)
        .map_err(|e| ReadError::unsupported(format!("projection JSON: {e}")))?;
    // An exact SQL conversion does not prove that an old file's
    // projected names still match, for example after an Iceberg
    // rename. Open the same files the producer would have opened.
    // Only the producer's own predicate may prune the inventory.
    let file_predicate = if guard.is_some() {
        own_predicate.as_ref()
    } else {
        predicate.as_ref()
    };
    let (observation, plan) = client.observe_and_plan(
        target.ns_levels,
        target.table,
        names_snapshot(target.selector),
        &projection.names,
        |observation| {
            observation.plan_interruptible(target.selector, file_predicate, target.read_interrupt)
        },
    )?;
    let schema = observation.schema()?;
    let fallback_used = guard.is_some_and(|guard| {
        let proof = unsafe { borrow_string(guard.exact_fields) };
        !exact_fields_hold(&schema, &proof)
    });
    let (ordinary, shared) = if guard.is_some() {
        (own_predicate, if fallback_used { None } else { predicate })
    } else {
        (predicate, None)
    };
    let read = PreparedReadPlan::legacy_under(
        plan,
        schema,
        observation.s3().clone(),
        ordinary,
        observation.authority().clone(),
    )?
    .with_schema_history(&observation.metadata().schemas)?
    .with_static_data_grant(explicit)
    .with_guarded_row_groups(shared)?;
    Ok(ObservedRead {
        read,
        fallback_used,
        source: observation.source(),
    })
}

/// Resolve a scan and check an optional conversion proof before planning
/// tasks from the observed snapshot. A binding enrolls an S3 read. The probe
/// can interrupt the scoped REST LOAD.
///
/// `projection_json` is the JSON array of the column names the scan will
/// read, or NULL. It decides one thing: a table answer kept from an earlier
/// statement whose schema lacks one of them is dropped, and the table loaded
/// again (spec 23 §4).
///
/// # Safety
/// String and error-buffer arguments follow [`pg_datalake_scan_new`]. If
/// non-null, `binding` must point to a valid descriptor for this call and
/// `status_out` to writable storage for one status. If supplied, the guard
/// and its strings must be live for the call, and its optional output must
/// be writable. The probe must run on the caller's thread and never unwind or
/// raise a PostgreSQL error. It is used only during this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_new_guarded_interruptible(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    predicate_json: *const c_char,
    snapshot_selector_json: *const c_char,
    projection_json: *const c_char,
    binding: *const PgDatalakeReadBinding,
    guard: *const PgDatalakeScanPredicateGuard,
    read_interrupt: Option<extern "C" fn() -> bool>,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut ScanSession {
    let _profile = crate::read_profile::Timer::new(|p| &mut p.scan_open_ns);
    let result = std::panic::catch_unwind(|| -> Result<ScanSession, ReadError> {
        let endpoint = unsafe { borrow_string(endpoint) };
        let warehouse = unsafe { borrow_string(warehouse) };
        let token = unsafe { borrow_string(token) };
        let namespace = unsafe { borrow_string(namespace) };
        let table = unsafe { borrow_string(table) };
        let s3 = S3ClientOptions {
            endpoint: Some(unsafe { borrow_string(s3_endpoint) }).filter(|s| !s.is_empty()),
            region: None,
            access_key_id: Some(unsafe { borrow_string(s3_access_key) }).filter(|s| !s.is_empty()),
            secret_access_key: Some(unsafe { borrow_string(s3_secret_key) })
                .filter(|s| !s.is_empty()),
            path_style: true,
        };
        let pred_json = unsafe { borrow_string(predicate_json) };
        let guard = unsafe { guard.as_ref() };
        let predicate = scan_predicate_from_json(&pred_json)?;
        let own_predicate = if let Some(guard) = guard {
            scan_predicate_from_json(&unsafe { borrow_string(guard.fallback_json) })?
        } else {
            None
        };
        let ns_levels: Vec<&str> = namespace.split('.').collect();
        // NULL/empty selector = current snapshot (time travel: slices 18/19)
        let sel_json = unsafe { borrow_string(snapshot_selector_json) };
        let selector = if sel_json.is_empty() {
            None
        } else {
            let v: serde_json::Value = serde_json::from_str(&sel_json)
                .map_err(|e| ReadError::unsupported(format!("snapshot selector JSON: {e}")))?;
            Some(
                serde_json::from_value::<crate::catalog::metadata::SnapshotSelector>(v)
                    .map_err(|e| ReadError::unsupported(format!("snapshot selector: {e}")))?,
            )
        };
        let target = ScanOpenTarget {
            endpoint: &endpoint,
            warehouse: &warehouse,
            ns_levels: &ns_levels,
            table: &table,
            selector: selector.as_ref(),
            read_interrupt,
        };
        let (read, fallback_used, source) = if let Some(binding) = unsafe { binding.as_ref() } {
            // The planning stats never prove a bound scan.
            let predicate = if guard.is_some() {
                own_predicate
            } else {
                predicate
            };
            let read = unsafe { bound_read(&target, binding, token, s3, predicate.as_ref()) }?;
            (read, guard.is_some(), None)
        } else {
            let predicates = GuardedPredicates {
                guard,
                predicate,
                own_predicate,
            };
            let observed =
                unsafe { observed_read(&target, &token, &s3, predicates, projection_json) }?;
            (observed.read, observed.fallback_used, Some(observed.source))
        };
        if let Some(guard) = guard {
            if !guard.fallback_used.is_null() {
                unsafe { guard.fallback_used.write(fallback_used) };
            }
        }
        let mut session = ScanSession::from_read_plan(read).answered_by(source);
        session.prove_aggregates = source.is_some() && PROVE_AGGREGATES.load(Ordering::Relaxed);
        Ok(session)
    });
    let session = result.unwrap_or_else(|panic| {
        let msg = if let Some(s) = panic.downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = panic.downcast_ref::<String>() {
            s.clone()
        } else {
            "unexpected panic in pgdatalake-core".to_string()
        };
        Err(ReadError(
            PgDatalakeReadStatus::ReadUnavailable,
            format!("pgdatalake-core panic: {msg}"),
        ))
    });
    return_read_handle(session, status_out, err_buf, err_len)
}

/// Transfer a successful read owner or report a typed refusal.
unsafe fn return_read_handle<T>(
    result: Result<T, ReadError>,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut T {
    return_credit();
    match result {
        Ok(s) => {
            if !status_out.is_null() {
                unsafe { status_out.write(PgDatalakeReadStatus::ReadOk) };
            }
            Box::into_raw(Box::new(s))
        }
        Err(ReadError(status, message)) => {
            if !status_out.is_null() {
                unsafe { status_out.write(status) };
            }
            unsafe { set_err(err_buf, err_len, &message) };
            std::ptr::null_mut()
        }
    }
}

/// Free a scan session. NULL is a no-op; the handle must not be used again.
///
/// # Safety
/// `session` must be NULL or a pointer returned by `pg_datalake_scan_new`
/// that has not been freed yet.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_free(session: *mut ScanSession) {
    contained("scan free", (), || {
        if !session.is_null() {
            drop(unsafe { Box::from_raw(session) });
        }
    });
    return_credit();
}

/// Number of planned tasks (ADDED + EXISTING data/delete files).
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_task_count(session: *mut ScanSession) -> u64 {
    match unsafe { session.as_ref() } {
        Some(s) => s.read.plan().tasks.len() as u64,
        None => 0,
    }
}

/// Return the next position in [start, end) whose task is eligible, or the
/// bounded end. `pg_datalake_scan_task_at` gives the task.
/// Hosts may check for cancellation between inventory windows.
///
/// # Safety
/// The caller owns a live session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_next_task_before(
    session: *const ScanSession,
    start: u64,
    end: u64,
) -> u64 {
    contained("join next task", start, || {
        let Some(s) = (unsafe { session.as_ref() }) else {
            return start;
        };
        let len = s.read.plan().tasks.len();
        let start = usize::try_from(start).unwrap_or(len).min(len);
        let end = usize::try_from(end).unwrap_or(len).clamp(start, len);
        (start..end)
            .find(|&at| s.join_keeps_task(s.task_at(at)))
            .unwrap_or(end) as u64
    })
}

/// Serial two-key semi join. Apply paired file evidence after the ordinary
/// bounds and retain the original task indexes. No input pointer escapes.
/// Only for a session in the order of the plan, where a position is a task:
/// a join and a top N never meet on one scan. Another one skips nothing.
///
/// # Safety
/// The caller exclusively owns a live session and supplies NUL-terminated names and
/// two aligned arrays of count signed keys from one complete build. The
/// host has proved exact projection and absence of NULLs in both arrays.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_next_paired_task_before(
    session: *mut ScanSession,
    start: u64,
    end: u64,
    left_name: *const c_char,
    left: *const i64,
    right_name: *const c_char,
    right: *const i64,
    count: usize,
) -> u64 {
    contained("join next paired task", start, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return start;
        };
        s.paired_open_end = usize::MAX;
        s.paired_out = None;
        if s.order.is_some()
            || s.late.hint().is_none()
            || left_name.is_null()
            || right_name.is_null()
            || left.is_null()
            || right.is_null()
            || !(1..=anvai_io_contracts::predicate::JOIN_PAIR_MAX).contains(&count)
        {
            return start;
        }
        let names = unsafe { [CStr::from_ptr(left_name), CStr::from_ptr(right_name)] };
        let [Ok(a), Ok(b)] = names.map(CStr::to_str) else {
            return start;
        };
        let keys = unsafe {
            [
                std::slice::from_raw_parts(left, count),
                std::slice::from_raw_parts(right, count),
            ]
        };
        let plan = s.read.plan();
        let check = if s.read.permits_join_coverage(a) && s.read.permits_join_coverage(b) {
            plan.paired_file_check(s.read.schema(), [a, b], keys)
        } else {
            None
        };
        let proved = [a, b]
            .iter()
            .all(|name| s.read.metric_field(name).is_some());
        let len = plan.tasks.len();
        let start = usize::try_from(start).unwrap_or(len).min(len);
        let end = usize::try_from(end).unwrap_or(len).clamp(start, len);
        let next = (start..end)
            .find(|&i| {
                s.join_keeps_task(i) && (!proved || check.as_ref().is_none_or(|keep| keep(i)))
            })
            .unwrap_or(end);
        // Speculative opens must stop at the first disjoint pair, even
        // when each column overlaps its independent scalar domain.
        if next < end && !proved {
            s.paired_out = check.filter(|keep| !keep(next)).map(|_| next);
        } else if next < end && s.read.is_scoped() {
            if let Some(keep) = check {
                s.paired_open_end = next + s.file_open.requested(next, end, keep);
            }
        }
        next as u64
    })
}

/// Narrow this scan to the files and row groups whose `field` can equal a
/// key of a completed join build (`lo <= field <= hi`), AND-composed with
/// the ranges installed by earlier calls. When `is_date` is false, `field`
/// must be an Iceberg `int` or `long`; when `is_date` is true, `field` must
/// be an Iceberg `date` and `lo`/`hi` are Unix-epoch days fitting in `i32`.
/// Only subsequent file opens see the range, as do
/// `pg_datalake_join_next_task_before` and `pg_datalake_join_keeps_task`;
/// `pg_datalake_join_clear` and `pg_datalake_scan_file_open_rewind` remove it.
/// A file whose manifest entry may describe another column is kept by the task
/// checks, and its open applies the range once the footer proves the field.
/// Returns false (leaving the session unchanged) when `field` does not match,
/// the schema uses its name or ID twice, `lo > hi`, or a row was offered to the
/// pass of `pg_datalake_top_start`.
///
/// # Safety
/// The session is exclusive and the name is a valid NUL-terminated string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_add_range(
    session: *mut ScanSession,
    field: *const c_char,
    lo: i64,
    hi: i64,
    is_date: bool,
) -> bool {
    contained("join add range", false, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return false;
        };
        if field.is_null() {
            return false;
        }
        let Ok(name) = (unsafe { CStr::from_ptr(field) }).to_str() else {
            return false;
        };
        if !s.read.permits_join_coverage(name) {
            return false;
        }
        s.late.add_range(s.read.schema(), name, (lo, hi), is_date)
    })
}

/// The largest bound whose best keys are kept, at 8 bytes each.
pub const PG_DATALAKE_TOP_KEYS_MAX: usize = 10_000;
const _: () = assert!(PG_DATALAKE_TOP_KEYS_MAX == anvai_io_plan::top_n::TOP_KEYS_MAX);

/// The word of a shared cutoff that says there is none yet.
pub const PG_DATALAKE_TOP_NO_CUTOFF: u64 = 0xFFFF_FFFF_FFFF_FFFF;
const _: () = assert!(PG_DATALAKE_TOP_NO_CUTOFF == anvai_io_plan::top_n::NO_CUTOFF);

/// What `pg_datalake_top_install` did with the newest cutoff.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgDatalakeTopCutoff {
    TopCutoffUnchanged = 0,
    TopCutoffInstalled = 1,
    /// The scan has no pass of this kind, or its column takes no cutoff.
    TopCutoffDeclined = 2,
}

/// The task that this session visits at `position` of a pass: the position
/// itself without another order, and past the last task.
///
/// # Safety
/// `session` must be NULL or a live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_task_at(
    session: *const ScanSession,
    position: u64,
) -> u64 {
    contained("scan task at", position, || {
        match (unsafe { session.as_ref() }, usize::try_from(position)) {
            (Some(s), Ok(at)) => s.task_at(at) as u64,
            _ => position,
        }
    })
}

/// Visit the files that can hold the best keys of `field` first, in this and
/// later passes, by the manifest entries. No file may be open. Every task is
/// still visited once and keeps its number. Returns a fingerprint of the order
/// for the processes of one statement to compare. Returns 0 for the order of
/// the plan: for a NULL `field`, one that is no integer or date, or when no
/// file would move.
///
/// # Safety
/// The session is exclusive or NULL and the name is NULL or a valid
/// NUL-terminated string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_order_by_key(
    session: *mut ScanSession,
    field: *const c_char,
    descending: bool,
    nulls_first: bool,
) -> u64 {
    contained("scan order by key", 0, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return 0;
        };
        let name = (!field.is_null()).then(|| unsafe { CStr::from_ptr(field) }.to_str());
        let order = name.and_then(Result::ok).and_then(|name| {
            let tasks = &s.read.plan().tasks;
            let order = KeyOrder {
                descending,
                nulls_first,
            };
            VisitOrder::by_key(tasks, 0..tasks.len(), s.read.schema(), name, order)
        });
        s.set_order(order);
        s.order.as_ref().map_or(0, |order| order.fingerprint())
    })
}

/// Start a pass of `ORDER BY field LIMIT bound`, in place of an earlier pass and
/// its cutoff. Close the files of that pass first. Late ranges and keys stay,
/// and none can be added once a row was offered. The field rules are those of
/// `pg_datalake_join_add_range`. Returns false when the pass can have no
/// cutoff: the field is declined, `bound` is 0 or above
/// `PG_DATALAKE_TOP_KEYS_MAX`, or there is no memory for the keys.
///
/// # Safety
/// The session is exclusive or NULL and the name is a valid NUL-terminated
/// string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_top_start(
    session: *mut ScanSession,
    field: *const c_char,
    is_date: bool,
    bound: u32,
    descending: bool,
    nulls_first: bool,
) -> bool {
    contained("top start", false, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return false;
        };
        if field.is_null() {
            return false;
        }
        let Ok(name) = (unsafe { CStr::from_ptr(field) }).to_str() else {
            return false;
        };
        if !s.read.permits_join_coverage(name) {
            return false;
        }
        let order = KeyOrder {
            descending,
            nulls_first,
        };
        let bound = bound as usize;
        (s.late).start_top(s.read.schema(), name, is_date, bound, order)
    })
}

/// Count rows of the pass: the keys of `count` rows, and `nulls` rows whose key
/// is NULL. Offer a row only once it has passed every condition of the query:
/// one that is dropped later makes the cutoff leave out rows of the result. So
/// does a row offered twice. Returns false when the scan has no pass started, or
/// for a date key outside 32 bits, which ends the pass.
///
/// # Safety
/// The session is exclusive or NULL, and `keys` holds `count` values.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_top_offer(
    session: *mut ScanSession,
    keys: *const i64,
    count: usize,
    nulls: usize,
) -> bool {
    contained("top offer", false, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return false;
        };
        let keys = if count == 0 {
            &[]
        } else if keys.is_null() {
            return false;
        } else {
            unsafe { std::slice::from_raw_parts(keys, count) }
        };
        s.late.offer_top(keys, nulls)
    })
}

/// Make the cutoff of the rows counted so far the one that later opens and
/// task checks use, and every file that this pass has open for its next batch.
///
/// The participants of a parallel read give `word`, a copy of the one they
/// share for the pass. It comes back as the tightest cutoff of all, and the
/// caller then lowers the shared one to it. A smaller word is a tighter cutoff
/// and `PG_DATALAKE_TOP_NO_CUTOFF` is none. Each of them has started the pass
/// with the same field, bound and order, and the rows that each has counted
/// reach one final sort. NULL for a read that shares nothing.
///
/// # Safety
/// The session is exclusive or NULL, and `word` is NULL or points to one value.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_top_install(
    session: *mut ScanSession,
    word: *mut u64,
) -> PgDatalakeTopCutoff {
    use PgDatalakeTopCutoff::{TopCutoffDeclined, TopCutoffInstalled, TopCutoffUnchanged};
    contained("top install", TopCutoffDeclined, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return TopCutoffDeclined;
        };
        if let Some(word) = unsafe { word.as_mut() } {
            *word = s.late.share_cutoff(*word);
        }
        match s.late.install_cutoff(s.read.schema()) {
            CutoffChange::Unchanged => TopCutoffUnchanged,
            CutoffChange::Installed => TopCutoffInstalled,
            CutoffChange::Declined => TopCutoffDeclined,
        }
    })
}

/// Rows of decoded batches that only the cutoff left out, here and in helpers,
/// since the last call. Zero for NULL.
///
/// # Safety
/// The session is live or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_top_take_rows_skipped(session: *const ScanSession) -> u64 {
    unsafe { session.as_ref() }.map_or(0, |s| s.late.take_rows_skipped())
}

/// Add one complete serial integer build, preserving other installed hints.
/// A rejected offer leaves the scan unchanged.
///
/// This entry point installs set coverage without evaluating host input
/// functions. The caller must prove every projected probe column converts
/// losslessly. The PostgreSQL adapter performs that proof before calling.
///
/// # Safety
/// The caller owns the session, supplies a NUL-terminated field name and
/// all `count` non-NULL keys of this edge after successful build EOF.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_add_keys(
    session: *mut ScanSession,
    field: *const c_char,
    keys: *const i64,
    count: usize,
) -> bool {
    contained("join add keys", false, || {
        let Some(s) = (unsafe { session.as_mut() }) else {
            return false;
        };
        if field.is_null()
            || keys.is_null()
            || !(1..=crate::published_reader::pruning::PG_DATALAKE_JOIN_BUILD_MAX).contains(&count)
        {
            return false;
        }
        let Ok(name) = (unsafe { CStr::from_ptr(field) }).to_str() else {
            return false;
        };
        if !s.read.permits_join_coverage(name) {
            return false;
        }
        let keys = unsafe { std::slice::from_raw_parts(keys, count) };
        s.late.add_keys(s.read.schema(), name, keys)
    })
}

/// Remove any runtime join ranges installed on `session` so subsequent opens
/// and task checks read the full pinned inventory.
///
/// # Safety
/// The session is exclusive or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_clear(session: *mut ScanSession) {
    if let Some(s) = unsafe { session.as_mut() } {
        s.late.clear();
        s.paired_open_end = usize::MAX;
        s.paired_out = None;
    }
}

/// Whether data task `index` can hold a row that matches under the installed
/// join ranges: true when none is installed or the file's bounds intersect
/// every range. A file the ranges exclude holds no match and is skipped whole.
///
/// # Safety
/// The caller owns a live session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_join_keeps_task(
    session: *const ScanSession,
    index: u64,
) -> bool {
    contained("join keeps task", true, || {
        let Some(s) = (unsafe { session.as_ref() }) else {
            return true;
        };
        match usize::try_from(index) {
            Ok(i) if i < s.read.plan().tasks.len() => s.join_keeps_task(i),
            _ => true,
        }
    })
}

/// Configure file-open concurrency for a serial tile cursor before its first pull.
///
/// # Safety
/// `session` must be NULL or an exclusively owned live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_file_open_configure(
    session: *mut ScanSession,
    width: u32,
) {
    contained("scan file open configure", (), || {
        if let Some(session) = unsafe { session.as_mut() } {
            session.file_open = FileOpenQueue::new(width as usize);
            session.tile_end = 0;
            session.paired_open_end = usize::MAX;
            session.paired_out = None;
            session.last_tiled = None;
        }
    });
}

/// Number of data-file opens this cursor can issue on this pull. A cached
/// footer, legacy session or first pull needs only the demanded permit.
/// Tile boundaries use the already selected inventory, including managed cuts.
///
/// # Safety
/// The caller exclusively owns the live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_file_open_request(
    session: *mut ScanSession,
    task: u64,
) -> u32 {
    contained("scan file open request", 1, || {
        let (Some(s), Ok(index)) = (unsafe { session.as_mut() }, usize::try_from(task)) else {
            return 1;
        };
        if !s.read.is_scoped() {
            return 1;
        }
        let at = s.position_of(index);
        if at >= s.tile_end {
            let tasks = &s.read.plan().tasks;
            s.tile_end = tile_in_order(tasks, s.order.as_deref(), at, ReadTileLimits::default())
                .map_or(at, |tile| tile.tasks.end);
        }
        if !s.continues_tiled_scan(at) || at >= s.tile_end || !s.join_keeps_task(index) {
            1
        } else {
            let files = s
                .file_open
                .requested(at, s.tile_end.min(s.paired_open_end), |next| {
                    let next = s.task_at(next);
                    s.join_keeps_task(next) && s.read.same_file_format(index, next)
                });
            // At most the open width, PG_DATALAKE_FILE_OPEN_MAX.
            u32::try_from(files).unwrap_or(1)
        }
    })
}

/// Release unused lookahead before rewinding a session's task cursor.
///
/// # Safety
/// `session` must be NULL or an exclusively owned live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_file_open_rewind(session: *mut ScanSession) {
    contained("scan file open rewind", (), || {
        if let Some(session) = unsafe { session.as_mut() } {
            session.late.clear();
            session.tile_end = 0;
            session.paired_open_end = usize::MAX;
            session.paired_out = None;
            session.last_tiled = None;
            // A detached old row handle cannot mark a rewound scan.
            session.completed_visible_file = Arc::default();
            session.rows_given = Arc::default();
            // Last: it ends the handles read ahead.
            session.file_open.reset();
        }
    });
}

/// Return this scan's file-open observations, or zeroes for a NULL session.
///
/// # Safety
/// `session` must be NULL or a live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_file_open_stats(
    session: *mut ScanSession,
) -> FileOpenStats {
    unsafe { session.as_ref() }.map_or_else(FileOpenStats::default, |s| s.file_open.stats())
}

/// True when the pinned snapshot carries ANY delete work (v2 position/
/// equality delete files, or v3 deletion vectors — puffin routing is
/// the authoritative signal). P0b4 slice A's COUNT elision MUST decline
/// when this is true: a data file with an attached DV still carries its
/// pre-delete `record_count`, so the manifest sum would overcount. The
/// plain scan applies deletes via `load_row_deletes` and stays exact.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_has_deletes(session: *mut ScanSession) -> bool {
    match unsafe { session.as_ref() } {
        Some(s) => !s.read.plan().delete_tasks.is_empty(),
        None => false,
    }
}

/// Manifest counts can serve COUNT only when no deletes or footer validation
/// need a file read.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_manifest_count_safe(session: *mut ScanSession) -> bool {
    unsafe { session.as_ref() }.is_some_and(|s| s.read.manifest_count_safe())
}

/// File path of task `idx` (stable for the session's lifetime); NULL when
/// out of range or session NULL.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_task_file(
    session: *mut ScanSession,
    idx: u64,
) -> *const c_char {
    let Some(s) = (unsafe { session.as_ref() }) else {
        return std::ptr::null();
    };
    match at(&s.file_paths, idx) {
        Some(c) => c.as_ptr(),
        None => std::ptr::null(),
    }
}

/// One absolute row position in a data file at the scan's selected snapshot.
/// The file path borrows from the live scan session.
#[repr(C)]
#[derive(Default)]
#[cfg_attr(test, derive(Debug, Clone, Copy, PartialEq, Eq))]
pub struct PgDatalakePhysicalRow {
    pub table_uuid: [u8; 16],
    pub parent_snapshot_id: i64,
    pub file_path: *const c_char,
    pub data_sequence_number: i64,
    pub row_position: u64,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
}

/// Resolve task metadata from this session without I/O. The caller supplies
/// the absolute file position and establishes visibility separately, e.g. by
/// taking the position of a row returned by this scan after delete filtering.
/// Returns false on invalid input and clears the output when supplied.
///
/// # Safety
/// A non-null session must be live for the call and while its returned path
/// is used. A non-null output must point to one writable, aligned struct.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_resolve_row(
    session: *const ScanSession,
    task_idx: u64,
    row_position: u64,
    out: *mut PgDatalakePhysicalRow,
) -> bool {
    if out.is_null() {
        return false;
    }
    let row = unsafe { session.as_ref() }.and_then(|s| s.resolve_row(task_idx, row_position));
    let found = row.is_some();
    unsafe { out.write(row.unwrap_or_default()) };
    found
}

/// Prove that an absolute position is in bounds and not masked in a scoped
/// Iceberg v3 plan with deletion vectors alone. This reads the loaded delete
/// membership and never opens the data file. Other delete profiles return false.
/// # Safety
/// A non-null session must be a live scan handle while this call runs.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_v3_position_is_live(
    session: *const ScanSession,
    task_idx: u64,
    position: u64,
) -> bool {
    contained("v3 position is live", false, || {
        unsafe { session.as_ref() }.is_some_and(|s| s.read.v3_position_is_live(task_idx, position))
    })
}

/// Number of schema fields in the scanned table (spec 19 §4b).
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_field_count(session: *mut ScanSession) -> u64 {
    match unsafe { session.as_ref() } {
        Some(s) => s.field_ids.len() as u64,
        None => 0,
    }
}

/// The field id at schema position `idx` (0 when out of range).
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_field_id(session: *mut ScanSession, idx: u64) -> i64 {
    match unsafe { session.as_ref() } {
        Some(s) => at(&s.field_ids, idx).copied().unwrap_or(0),
        None => 0,
    }
}

/// The field name at schema position `idx` (NULL when out of range).
/// The pointer borrows from the session.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`;
/// the returned pointer must not outlive the session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_field_name(
    session: *mut ScanSession,
    idx: u64,
) -> *const c_char {
    let Some(s) = (unsafe { session.as_ref() }) else {
        return std::ptr::null();
    };
    match at(&s.field_names, idx) {
        Some(c) => c.as_ptr(),
        None => std::ptr::null(),
    }
}

/// Composed per-column manifest statistics (spec 19 §4b): null count,
/// `value_counts` summed across files (an explicit UPPER bound — values
/// repeat across files), and bound presence; `out_covered` is true only
/// when EVERY planned file reported `value_counts` for the field (the
/// metric is optional per Iceberg). Writes zeros/false when the writer
/// supplied no metrics. Returns false when out of range.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`;
/// the out pointers must be valid.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_column_stats(
    session: *mut ScanSession,
    idx: u64,
    out_nulls: *mut i64,
    out_values: *mut i64,
    out_has_bounds: *mut bool,
    out_covered: *mut bool,
) -> bool {
    let Some(s) = (unsafe { session.as_ref() }) else {
        return false;
    };
    let Some(id) = at(&s.field_ids, idx) else {
        return false;
    };
    let stat = s.column_stats.get(id).copied().unwrap_or_default();
    if !out_nulls.is_null() {
        unsafe { *out_nulls = stat.nulls };
    }
    if !out_values.is_null() {
        unsafe { *out_values = stat.values };
    }
    if !out_has_bounds.is_null() {
        unsafe { *out_has_bounds = stat.has_bounds };
    }
    if !out_covered.is_null() {
        unsafe { *out_covered = stat.covered };
    }
    true
}

/// A decoded bound for the C side. `kind` is 0 when there is no bound; 1
/// for an exact value (ints, dates in days, times in micros, timestamps in
/// micros or nanos by field type, decimal unscaled values) carried in `lo`
/// and `hi` as the low and high halves of a 128-bit two's complement value;
/// 2 for a 32-bit float and 3 for a 64-bit float, whose IEEE bits are in
/// `lo`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeStatVal {
    pub kind: i32,
    pub lo: u64,
    pub hi: u64,
}

impl From<Option<crate::stat_bounds::StatVal>> for PgDatalakeStatVal {
    fn from(value: Option<crate::stat_bounds::StatVal>) -> Self {
        use crate::stat_bounds::StatVal;
        match value {
            None => Self::default(),
            Some(StatVal::Int(v)) => {
                let bits = v.cast_unsigned();
                Self {
                    kind: 1,
                    lo: (bits & 0xffff_ffff_ffff_ffff) as u64,
                    hi: (bits >> 64) as u64,
                }
            }
            Some(StatVal::F32(v)) => Self {
                kind: 2,
                lo: u64::from(v.to_bits()),
                hi: 0,
            },
            Some(StatVal::F64(v)) => Self {
                kind: 3,
                lo: v.to_bits(),
                hi: 0,
            },
        }
    }
}

/// Table-wide manifest statistics of one field (spec 19, planner statistics
/// sources): what the snapshot's metadata says without reading data.
/// `lower`/`upper` are composed over the `files_with_bounds` files that
/// reported both bounds; a caller that needs an exact bound requires
/// `files_with_bounds == files`, one that needs exact null fractions
/// requires `files_with_null_counts == files`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeColumnStats {
    pub field_id: i64,
    pub type_code: i32,
    pub precision: u32,
    pub scale: u32,
    /// Sum of the data files' record counts.
    pub record_count: i64,
    pub nulls: i64,
    pub values: i64,
    pub files: u64,
    pub files_with_counts: u64,
    pub files_with_null_counts: u64,
    pub files_with_bounds: u64,
    pub lower: PgDatalakeStatVal,
    pub upper: PgDatalakeStatVal,
}

impl PgDatalakeColumnStats {
    /// One field's table-wide statistics in the C representation: the
    /// field's composed `ColumnStat`, its type's code and the record count
    /// it stands for. A scan session and a statistics head both return
    /// this.
    pub(crate) fn from_stat(
        field: &crate::catalog::metadata::Field,
        stat: ColumnStat,
        record_count: i64,
    ) -> Self {
        let (type_code, precision, scale) = crate::stat_bounds::stat_type(&field.r#type);
        Self {
            field_id: field.id,
            type_code: type_code as i32,
            precision,
            scale,
            record_count,
            nulls: stat.nulls,
            values: stat.values,
            files: stat.files,
            files_with_counts: stat.files_with_counts,
            files_with_null_counts: stat.files_with_null_counts,
            files_with_bounds: stat.files_with_bounds,
            lower: stat.lower.into(),
            upper: stat.upper.into(),
        }
    }
}

impl ScanSession {
    /// Table-wide statistics of field `idx` (an index into the session's
    /// field list). `None` when `idx` is out of range.
    fn column_stats_v2(&self, idx: usize) -> Option<PgDatalakeColumnStats> {
        let field = self.read.schema().fields.get(idx)?;
        let stat = self
            .column_stats
            .get(&field.id)
            .copied()
            .unwrap_or_default();
        let record_count = self.read.plan().tasks.iter().fold(0i64, |sum, t| {
            sum.saturating_add(t.entry.data_file.record_count)
        });
        Some(PgDatalakeColumnStats::from_stat(field, stat, record_count))
    }
}

/// Table-wide manifest statistics of field `idx`, written to `out`.
/// Returns false and writes nothing when `session` is NULL, `idx` is out
/// of range or `out` is NULL.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`;
/// `out` must be valid for writing when this returns true.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_column_stats_v2(
    session: *mut ScanSession,
    idx: u64,
    out: *mut PgDatalakeColumnStats,
) -> bool {
    contained("scan column stats", false, || {
        let Some(s) = (unsafe { session.as_ref() }) else {
            return false;
        };
        let Ok(index) = usize::try_from(idx) else {
            return false;
        };
        match s.column_stats_v2(index) {
            Some(stats) if !out.is_null() => {
                unsafe { *out = stats };
                true
            }
            _ => false,
        }
    })
}

/// What the manifests of a scan prove about one column, without reading a
/// data file. `lower` and `upper` are its smallest and largest value when
/// `range_proved` holds and `nonnull` is above zero; with `nonnull` zero a
/// proved range is empty.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeExactColumn {
    pub type_code: i32,
    pub precision: u32,
    pub scale: u32,
    pub rows: i64,
    pub nonnull: i64,
    pub range_proved: bool,
    pub lower: i64,
    pub upper: i64,
}

impl ScanSession {
    /// The plan holds every file of the snapshot only when the host sent no
    /// predicate with the scan; that is the caller's to know.
    fn exact_column(&self, name: &str) -> Option<PgDatalakeExactColumn> {
        use crate::stat_bounds::ExactRange;
        if !self.prove_aggregates || !self.read.manifest_count_safe() {
            return None;
        }
        let field = self.read.metric_field(name)?;
        let files = self.read.plan().tasks.iter().map(|t| &t.entry.data_file);
        let exact = crate::stat_bounds::exact_column(files, field.id, &field.r#type)?;
        let (type_code, precision, scale) = crate::stat_bounds::stat_type(&field.r#type);
        let (range_proved, lower, upper) = match exact.range {
            ExactRange::Unknown => (false, 0, 0),
            ExactRange::Empty => (true, 0, 0),
            ExactRange::Between(lower, upper) => (true, lower, upper),
        };
        Some(PgDatalakeExactColumn {
            type_code: type_code as i32,
            precision,
            scale,
            rows: exact.rows,
            nonnull: exact.nonnull,
            range_proved,
            lower,
            upper,
        })
    }
}

/// Prove the counts and the integer range of column `name` from the manifests
/// of an unfiltered scan. Returns false and writes nothing when the snapshot
/// carries deletes, the scan opened while `lakehouse.metadata_aggregates` was
/// off, a file does not report its counts, the column or its name
/// belonged together differently in an earlier schema, or there is no such
/// column.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`;
/// `name` must be NULL or a valid C string; `out` must be NULL or writable.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_exact_column(
    session: *mut ScanSession,
    name: *const c_char,
    out: *mut PgDatalakeExactColumn,
) -> bool {
    contained("scan exact column", false, || {
        let Some(s) = (unsafe { session.as_ref() }) else {
            return false;
        };
        if name.is_null() || out.is_null() {
            return false;
        }
        let Ok(name) = unsafe { CStr::from_ptr(name) }.to_str() else {
            return false;
        };
        s.exact_column(name).is_some_and(|exact| {
            unsafe { *out = exact };
            true
        })
    })
}

/// The scan's pinned Iceberg snapshot id — the basis of the parallel
/// stable-task-mapping contract (13-review #7): workers plan THIS id,
/// so concurrent commits can never make task index N mean different
/// files on different processes.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_snapshot_id(session: *mut ScanSession) -> i64 {
    match unsafe { session.as_ref() } {
        Some(s) => s.read.plan().snapshot_id,
        None => 0,
    }
}

/// The planner statistics of one table at the snapshot `selector_json` names
/// (`{"kind":"id","value":N}` as the scan open takes it; NULL or empty for
/// the current snapshot), with the breadth of [`pg_datalake_scan_new`]'s
/// arguments: catalog `endpoint`, `warehouse` and `token`; `namespace`
/// levels joined by `.`; `table`; the storage endpoint and credentials.
///
/// The answer costs the catalog's configuration and load-table requests and
/// nothing else while the catalog keeps answering the `metadata-location`
/// the statistics were composed at (then `hit` is true): the statistics are
/// kept per backend, keyed by digests of the credentials, the table and the
/// selector ([`crate::stats_head`]). Otherwise metadata and the manifests
/// are read once and the statistics are kept for the next plan.
///
/// NULL with `status_out` and `err_buf` set on a refusal, as a scan open
/// reports one. Release with [`pg_datalake_stats_head_free`].
///
/// # Safety
/// String arguments must be NULL or valid C strings; `status_out`, if not
/// NULL, must be writable; `err_buf` must be NULL or valid for `err_len`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_new(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    selector_json: *const c_char,
    status_out: *mut PgDatalakeReadStatus,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut PgDatalakeStatsHead {
    let result = std::panic::catch_unwind(|| -> Result<PgDatalakeStatsHead, ReadError> {
        let endpoint = unsafe { borrow_string(endpoint) };
        let warehouse = unsafe { borrow_string(warehouse) };
        let token = unsafe { borrow_string(token) };
        let namespace = unsafe { borrow_string(namespace) };
        let table = unsafe { borrow_string(table) };
        let s3 = S3ClientOptions {
            endpoint: Some(unsafe { borrow_string(s3_endpoint) }).filter(|s| !s.is_empty()),
            region: None,
            access_key_id: Some(unsafe { borrow_string(s3_access_key) }).filter(|s| !s.is_empty()),
            secret_access_key: Some(unsafe { borrow_string(s3_secret_key) })
                .filter(|s| !s.is_empty()),
            path_style: true,
        };
        let sel_json = unsafe { borrow_string(selector_json) };
        let selector = if sel_json.is_empty() {
            None
        } else {
            let v: serde_json::Value = serde_json::from_str(&sel_json)
                .map_err(|e| ReadError::unsupported(format!("snapshot selector JSON: {e}")))?;
            Some(
                serde_json::from_value::<crate::catalog::metadata::SnapshotSelector>(v)
                    .map_err(|e| ReadError::unsupported(format!("snapshot selector: {e}")))?,
            )
        };
        let ns_levels: Vec<&str> = namespace.split('.').collect();
        let key = crate::stats_head::key(
            &endpoint, &warehouse, &token, &s3, &ns_levels, &table, &sel_json,
        );
        let client = CatalogClient::new(&endpoint, &warehouse, &token, &s3)?;
        let (stats, hit) = client.stats_head(&ns_levels, &table, selector.as_ref(), key)?;
        Ok(PgDatalakeStatsHead::new(stats, hit))
    });
    let result = result.unwrap_or_else(|panic| {
        let msg = if let Some(s) = panic.downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = panic.downcast_ref::<String>() {
            s.clone()
        } else {
            "unexpected panic in pgdatalake-core".to_string()
        };
        Err(ReadError(
            PgDatalakeReadStatus::ReadUnavailable,
            format!("pgdatalake-core panic: {msg}"),
        ))
    });
    unsafe { return_read_handle(result, status_out, err_buf, err_len) }
}

/// Release a statistics head. NULL is a no-op; the handle must not be used
/// again.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_free(head: *mut PgDatalakeStatsHead) {
    contained("stats head free", (), || {
        if !head.is_null() {
            drop(unsafe { Box::from_raw(head) });
        }
    });
}

/// Did the head come from the memo, with no object read? False for NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_hit(head: *const PgDatalakeStatsHead) -> bool {
    unsafe { head.as_ref() }.is_some_and(|h| h.hit)
}

/// The data files' record count; 0 for NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_rows(head: *const PgDatalakeStatsHead) -> i64 {
    unsafe { head.as_ref() }.map_or(0, |h| h.stats().rows)
}

/// Published manifest facts only. The digest follows the scan unit
/// inventory encoding. It is neither a visibility nor a freshness check.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgDatalakeScanFactsV1 {
    pub row_upper: u64,
    pub data_files: u64,
    pub inventory: [u8; 32],
}

/// Copy the physical row ceiling and exact data file count from an
/// existing statistics head. No I/O. False leaves the output untouched.
/// Excludes host overlays. The caller must independently check scope.
///
/// # Safety
/// `head` must be NULL or a live statistics head. A non-NULL `out` must
/// be writable, aligned and disjoint from the head.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_scan_facts_v1(
    head: *const PgDatalakeStatsHead,
    out: *mut PgDatalakeScanFactsV1,
) -> bool {
    use anvai_io_contracts::scan_evidence::{Measure, Origin};

    let Some((inventory, facts)) = unsafe { head.as_ref() }.and_then(|h| h.stats().scan) else {
        return false;
    };
    let (Measure::Upper(row_upper, Origin::Manifest), Measure::Exact(data_files, Origin::Manifest)) =
        (facts.rows, facts.files)
    else {
        return false;
    };
    if out.is_null() {
        return false;
    }
    unsafe {
        out.write(PgDatalakeScanFactsV1 {
            row_upper,
            data_files,
            inventory,
        });
    }
    true
}

/// The snapshot the statistics describe; 0 for NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_snapshot(head: *const PgDatalakeStatsHead) -> i64 {
    unsafe { head.as_ref() }.map_or(0, |h| h.stats().snapshot_id)
}

/// The catalog's `metadata-location` the statistics were composed at, valid
/// while the head lives; NULL for NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_location(
    head: *const PgDatalakeStatsHead,
) -> *const c_char {
    unsafe { head.as_ref() }.map_or(std::ptr::null(), |h| h.location().as_ptr())
}

/// Number of schema fields; 0 for NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_field_count(
    head: *const PgDatalakeStatsHead,
) -> u64 {
    unsafe { head.as_ref() }.map_or(0, |h| h.stats().fields.len() as u64)
}

/// Name of schema field `idx`, valid while the head lives; NULL when out of
/// range or head NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_field_name(
    head: *const PgDatalakeStatsHead,
    idx: u64,
) -> *const c_char {
    unsafe { head.as_ref() }
        .and_then(|h| h.name(usize::try_from(idx).unwrap_or(usize::MAX)))
        .map_or(std::ptr::null(), std::ffi::CStr::as_ptr)
}

/// Copy a single field's complete manifest column size in bytes from
/// the existing head. A false result leaves the output untouched.
///
/// # Safety
/// `head` must be NULL or a live statistics head. A non-NULL `out` must
/// be writable, aligned and disjoint from the head.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_field_bytes_v1(
    head: *const PgDatalakeStatsHead,
    idx: u64,
    out: *mut u64,
) -> bool {
    use anvai_io_contracts::scan_evidence::{Measure, Origin};

    let Some(facts) = unsafe { head.as_ref() }
        .and_then(|h| h.stats().field_projection(usize::try_from(idx).ok()?))
    else {
        return false;
    };
    let Measure::Exact(bytes, Origin::Manifest) = facts.projected_bytes else {
        return false;
    };
    if out.is_null() {
        return false;
    }
    unsafe { out.write(bytes) };
    true
}

/// Write field `idx`'s metrics to `out`, the shape
/// [`pg_datalake_scan_column_stats_v2`] writes. Returns false and writes
/// nothing when the head is NULL, `idx` is out of range or `out` is NULL.
///
/// # Safety
/// `head` must be NULL or a live handle from `pg_datalake_stats_head_new`;
/// `out` must be writable when this returns true.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_stats_head_column_stats(
    head: *const PgDatalakeStatsHead,
    idx: u64,
    out: *mut PgDatalakeColumnStats,
) -> bool {
    match unsafe { head.as_ref() } {
        Some(h) if !out.is_null() => match usize::try_from(idx)
            .ok()
            .and_then(|i| h.stats().fields.get(i))
        {
            Some((_, stats, _)) => unsafe { out.write(*stats) },
            None => return false,
        },
        _ => return false,
    }
    true
}

/// How many tables' statistics this backend keeps (first in first out when
/// full). Zero keeps nothing: every plan pays the full walk. Defaults to
/// [`crate::stats_head::DEFAULT_CAPACITY`].
#[no_mangle]
pub extern "C" fn pg_datalake_stats_memo_capacity(capacity: u32) {
    contained("stats memo capacity", (), || {
        crate::stats_head::set_capacity(capacity as usize);
    });
}

/// `record_count` of task `idx`; 0 when out of range or session NULL.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_task_rows(session: *mut ScanSession, idx: u64) -> i64 {
    match unsafe { session.as_ref() } {
        Some(s) => at(&s.read.plan().tasks, idx).map_or(0, |t| t.entry.data_file.record_count),
        None => 0,
    }
}

/// A projected row iterator over one planned task's parquet file.
pub struct RowsHandle {
    rows: crate::parquet::ParquetRows,
    completed_visible_file: Option<Arc<AtomicBool>>,
    rows_given: Option<Arc<AtomicBool>>,
    current_row: Vec<CString>,
    current_null: Vec<bool>,
    /// Terminal diagnostic returned by all subsequent advance calls.
    last_err: Option<String>,
    /// What that failure said about the file: `ReadOk` while there is none.
    last_status: PgDatalakeReadStatus,
    /// M3-R1 batch view: the materialized batch (keeps arrow buffers
    /// alive for the spans) plus the flat C-facing column array.
    current_batch: Option<crate::parquet::BatchView>,
    batch_cols: Vec<PgDatalakeBatchColumn>,
    /// backing store for `pg_datalake_rows_batch_cell_text`
    fallback_cell: CString,
}

/// Append a borrowed batch. With NULL rows, finalize at EOF using the
/// task count in place of the index. Failure invalidates the whole sample.
///
/// # Safety
/// The state must be exclusively writable, initially zeroed. Non-null
/// rows must be a live handle, disjoint and immutable during this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_reader_observe(
    state: *mut crate::shadow::ReaderObservation,
    rows: *const RowsHandle,
    task: u64,
    selection: crate::shadow::ShadowSelection,
) -> bool {
    if state.is_null() || !state.is_aligned() || !rows.is_aligned() {
        return false;
    }
    contained("reader observation", None, || {
        // SAFETY: pointers checked above, lifetimes and exclusivity by contract.
        let state = unsafe { &mut *state };
        *state = if let Some(h) = unsafe { rows.as_ref() } {
            let view = h.current_batch.as_ref()?;
            let (batch, projection) = h.rows.observed_projection()?;
            state.append(task, batch, projection, &view.live_idx, selection)?
        } else {
            state.finish(task)?
        };
        Some(())
    })
    .is_some()
}

/// A failed open or read: what it says about the file, and its text.
struct RowsFailure(PgDatalakeReadStatus, String);

impl RowsFailure {
    /// A failure that says nothing about the file.
    fn untyped(text: impl Into<String>) -> Self {
        Self(PgDatalakeReadStatus::ReadUnavailable, text.into())
    }

    fn storage(error: &crate::storage::StorageError) -> Self {
        Self(crate::read_root::storage_status(error), error.to_string())
    }
}

impl RowsHandle {
    fn complete_file(&self) {
        if let Some(flag) = self
            .completed_visible_file
            .as_ref()
            .filter(|_| self.rows.read_rows)
        {
            flag.store(true, Ordering::Relaxed);
        }
    }

    fn give_row(&self) {
        if let Some(flag) = &self.rows_given {
            flag.store(true, Ordering::Relaxed);
        }
    }

    fn invalidate_views(&mut self) {
        self.current_row.clear();
        self.current_null.clear();
        self.current_batch = None;
        self.batch_cols.clear();
    }

    fn advance<T>(
        &mut self,
        read: impl FnOnce(&mut Self) -> Result<T, RowsFailure>,
        describe_panic: impl FnOnce(&Box<dyn std::any::Any + Send>) -> String,
    ) -> Result<T, &str> {
        if self.last_err.is_none() {
            self.invalidate_views();
            let RowsFailure(status, error) =
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| read(self))) {
                    Ok(Ok(value)) => return Ok(value),
                    Ok(Err(failure)) => failure,
                    Err(panic) => RowsFailure::untyped(describe_panic(&panic)),
                };
            self.invalidate_views();
            contained("rows discard", (), || self.rows.discard_batches());
            self.last_err = Some(error);
            self.last_status = status;
        }
        Err(self.last_err.as_deref().expect("terminal advance error"))
    }

    fn advance_row(&mut self) -> Result<bool, &str> {
        self.advance(
            |h| {
                if !h
                    .rows
                    .advance()
                    .map_err(|error| RowsFailure::storage(&error))?
                {
                    h.complete_file();
                    return Ok(false);
                }
                let (values, nulls) = render_row(&mut h.rows).map_err(RowsFailure::untyped)?;
                h.current_row = values;
                h.current_null = nulls;
                h.give_row();
                Ok(true)
            },
            |panic| {
                if let Some(message) = panic.downcast_ref::<&str>() {
                    format!("pgdatalake-core panic: {message}")
                } else if let Some(message) = panic.downcast_ref::<String>() {
                    format!("pgdatalake-core panic: {message}")
                } else {
                    "pgdatalake-core panic".to_string()
                }
            },
        )
    }

    fn advance_batch(&mut self) -> Result<Option<PgDatalakeRowBatch>, &str> {
        self.advance(
            |h| {
                let Some(view) = h
                    .rows
                    .next_batch()
                    .map_err(|error| RowsFailure::storage(&error))?
                else {
                    h.complete_file();
                    return Ok(None);
                };
                if !view.live_idx.is_empty() {
                    h.give_row();
                }
                let batch = batch_for_c(&view, &mut h.batch_cols);
                h.current_batch = Some(view);
                Ok(Some(batch))
            },
            panic_message,
        )
    }
}

fn batch_for_c(
    view: &crate::parquet::BatchView,
    columns: &mut Vec<PgDatalakeBatchColumn>,
) -> PgDatalakeRowBatch {
    batch_parts_for_c(
        view.rows,
        view.start_abs,
        &view.live_idx,
        &view.cols,
        columns,
    )
}

pub(crate) fn batch_parts_for_c(
    rows: usize,
    start_abs: u64,
    live_idx: &[u32],
    cols: &[crate::parquet::BatchColumnView],
    columns: &mut Vec<PgDatalakeBatchColumn>,
) -> PgDatalakeRowBatch {
    columns.reserve(cols.len());
    for c in cols {
        // The kind, the values, the scale and the spans all come from the
        // one variant the column holds.
        let data = c.data.for_c();
        columns.push(PgDatalakeBatchColumn {
            kind: data.kind as i32,
            decimal_scale: data.decimal_scale,
            values: data.values,
            nulls: c.nulls.as_ptr(),
            spans: data.spans,
        });
    }
    PgDatalakeRowBatch {
        rows: rows as u64,
        live_count: live_idx.len() as u64,
        live_idx: live_idx.as_ptr(),
        start_abs,
        n_cols: cols.len() as u64,
        cols: columns.as_ptr(),
    }
}

/// C view of one materialized batch column (M3-R1). `kind` selects the
/// buffer: Bool → `values` as *const u8 (0/1 per row); Int64/TimestampUs/
/// Date32/Time64Us → `values` as *const i64; Float64 → `values` as *const f64;
/// Int32/Date32Days → `values` as *const i32; Float32 → `values` as *const
/// f32; Decimal64 → `values` as *const i64 unscaled, with `decimal_scale`
/// the power of ten to divide by (0 or more); Decimal128 → the same with
/// `values` as *const i128; Bytes16 → `values` as *const u8,
/// 16 bytes per row; Text/Bytes/Rendered → `spans`.
/// `nulls` is a byte per batch row (1 = NULL). All pointers are valid until
/// the next advance or close.
#[repr(C)]
pub struct PgDatalakeBatchColumn {
    pub kind: i32,
    pub decimal_scale: i32,
    pub values: *const std::ffi::c_void,
    pub nulls: *const u8,
    pub spans: *const crate::parquet::BatchSpan,
}

/// C view of one materialized arrow batch (M3-R1): total rows, the
/// ascending live-row list (deletes applied in Rust), and one column
/// entry per projected column.
#[repr(C)]
#[derive(Default)]
pub struct PgDatalakeRowBatch {
    pub rows: u64,
    pub live_count: u64,
    /// batch-LOCAL positions of surviving rows (buffer indexes)
    pub live_idx: *const u32,
    /// file-absolute position of batch row 0 (tombstone/TID identity:
    /// absolute = `start_abs` + `live_idx`[k]; position deletes are
    /// file-scoped, doc 07)
    pub start_abs: u64,
    pub n_cols: u64,
    pub cols: *const PgDatalakeBatchColumn,
}

/// `PgDatalakeBatchColumn.kind` as C names it: the discriminants of
/// `BatchKind`, which the header does not carry as an enum.
pub const PG_DATALAKE_BATCH_KIND_BOOL: i32 = 1;
pub const PG_DATALAKE_BATCH_KIND_INT64: i32 = 2;
pub const PG_DATALAKE_BATCH_KIND_FLOAT64: i32 = 3;
pub const PG_DATALAKE_BATCH_KIND_TIMESTAMP_US: i32 = 4;
pub const PG_DATALAKE_BATCH_KIND_TEXT: i32 = 5;
pub const PG_DATALAKE_BATCH_KIND_BYTES: i32 = 6;
pub const PG_DATALAKE_BATCH_KIND_DATE32: i32 = 7;
pub const PG_DATALAKE_BATCH_KIND_RENDERED: i32 = 8;
pub const PG_DATALAKE_BATCH_KIND_DECIMAL64: i32 = 9;
pub const PG_DATALAKE_BATCH_KIND_INT32: i32 = 10;
pub const PG_DATALAKE_BATCH_KIND_FLOAT32: i32 = 11;
pub const PG_DATALAKE_BATCH_KIND_DATE32_DAYS: i32 = 12;
pub const PG_DATALAKE_BATCH_KIND_DECIMAL128: i32 = 13;
pub const PG_DATALAKE_BATCH_KIND_TIME64_US: i32 = 14;
pub const PG_DATALAKE_BATCH_KIND_BYTES16: i32 = 15;

// The batch interface is fixed: C was compiled against these numbers and
// this layout. A new kind takes a new number; none of these may move.
const _: () = {
    use crate::parquet::{BatchKind, BatchSpan};
    use std::mem::{align_of, offset_of, size_of};
    assert!(BatchKind::Bool as i32 == 1 && PG_DATALAKE_BATCH_KIND_BOOL == 1);
    assert!(BatchKind::Int64 as i32 == 2 && PG_DATALAKE_BATCH_KIND_INT64 == 2);
    assert!(BatchKind::Float64 as i32 == 3 && PG_DATALAKE_BATCH_KIND_FLOAT64 == 3);
    assert!(BatchKind::TimestampUs as i32 == 4 && PG_DATALAKE_BATCH_KIND_TIMESTAMP_US == 4);
    assert!(BatchKind::Text as i32 == 5 && PG_DATALAKE_BATCH_KIND_TEXT == 5);
    assert!(BatchKind::Bytes as i32 == 6 && PG_DATALAKE_BATCH_KIND_BYTES == 6);
    assert!(BatchKind::Date32 as i32 == 7 && PG_DATALAKE_BATCH_KIND_DATE32 == 7);
    assert!(BatchKind::Rendered as i32 == 8 && PG_DATALAKE_BATCH_KIND_RENDERED == 8);
    assert!(BatchKind::Decimal64 as i32 == 9 && PG_DATALAKE_BATCH_KIND_DECIMAL64 == 9);
    assert!(BatchKind::Int32 as i32 == 10 && PG_DATALAKE_BATCH_KIND_INT32 == 10);
    assert!(BatchKind::Float32 as i32 == 11 && PG_DATALAKE_BATCH_KIND_FLOAT32 == 11);
    assert!(BatchKind::Date32Days as i32 == 12 && PG_DATALAKE_BATCH_KIND_DATE32_DAYS == 12);
    assert!(BatchKind::Decimal128 as i32 == 13 && PG_DATALAKE_BATCH_KIND_DECIMAL128 == 13);
    assert!(BatchKind::Time64Us as i32 == 14 && PG_DATALAKE_BATCH_KIND_TIME64_US == 14);
    assert!(BatchKind::Bytes16 as i32 == 15 && PG_DATALAKE_BATCH_KIND_BYTES16 == 15);
    assert!(size_of::<BatchKind>() == 4);

    assert!(size_of::<BatchSpan>() == 16 && align_of::<BatchSpan>() == 8);
    assert!(offset_of!(BatchSpan, ptr) == 0 && offset_of!(BatchSpan, len) == 8);

    assert!(size_of::<PgDatalakeBatchColumn>() == 32);
    assert!(align_of::<PgDatalakeBatchColumn>() == 8);
    assert!(offset_of!(PgDatalakeBatchColumn, kind) == 0);
    assert!(offset_of!(PgDatalakeBatchColumn, decimal_scale) == 4);
    assert!(offset_of!(PgDatalakeBatchColumn, values) == 8);
    assert!(offset_of!(PgDatalakeBatchColumn, nulls) == 16);
    assert!(offset_of!(PgDatalakeBatchColumn, spans) == 24);

    assert!(size_of::<PgDatalakeRowBatch>() == 48);
    assert!(align_of::<PgDatalakeRowBatch>() == 8);
    assert!(offset_of!(PgDatalakeRowBatch, rows) == 0);
    assert!(offset_of!(PgDatalakeRowBatch, live_count) == 8);
    assert!(offset_of!(PgDatalakeRowBatch, live_idx) == 16);
    assert!(offset_of!(PgDatalakeRowBatch, start_abs) == 24);
    assert!(offset_of!(PgDatalakeRowBatch, n_cols) == 32);
    assert!(offset_of!(PgDatalakeRowBatch, cols) == 40);
};

/// Render the current row into C strings; nulls become empty strings with
/// the null flag set in parallel.
/// Render one row; Err on any cell that cannot cross the C boundary
/// (interior NUL bytes previously became EMPTY strings — 13-review #8).
/// Uniform panic-to-message formatting for the C boundary (13-review #8).
fn panic_message(panic: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(x) = panic.downcast_ref::<&str>() {
        (*x).to_string()
    } else if let Some(x) = panic.downcast_ref::<String>() {
        x.clone()
    } else {
        "pgdatalake-core panic".to_string()
    }
}

/// Send the credit that ended handles left behind. An export calls this after
/// its own work, whose outcome a panic here must not replace. What was not
/// sent stays pending for the next call.
fn return_credit() {
    contained("return read credit", (), crate::memory::front::flush_all);
}

/// Run an export's body and turn a panic into its own error (RULES §4): the
/// message goes to `err_buf` and the caller gets `refused`, the value the
/// export already returns for a failure. For a body that changes the session,
/// the export must also leave the session refusing further use of it.
///
/// # Safety
/// `err_buf` must be NULL or writable for `err_len` bytes.
unsafe fn guarded<T>(
    what: &'static str,
    refused: T,
    err_buf: *mut c_char,
    err_len: usize,
    body: impl FnOnce() -> T,
) -> T {
    let work = || {
        #[cfg(all(test, feature = "host-integration"))]
        crate::test_fault::trip(what);
        body()
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|panic| {
        let text = format!("{what}: internal panic: {}", panic_message(&panic));
        unsafe { set_err(err_buf, err_len, &text) };
        refused
    })
}

/// [`guarded`] for an export without an error buffer. Its caller sees only
/// `refused`, so that must be a value it already handles safely; the panic
/// itself is on stderr, the server log.
fn contained<T>(what: &'static str, refused: T, body: impl FnOnce() -> T) -> T {
    // SAFETY: a NULL buffer takes no message.
    unsafe { guarded(what, refused, std::ptr::null_mut(), 0, body) }
}

fn render_row(rows: &mut crate::parquet::ParquetRows) -> Result<(Vec<CString>, Vec<bool>), String> {
    let mut vals = Vec::with_capacity(rows.column_names().len());
    let mut nulls = Vec::with_capacity(rows.column_names().len());
    for i in 0..rows.column_names().len() {
        let c = match rows.checked_value(i).map_err(|error| error.to_string())? {
            crate::parquet::CellValue::Null => {
                vals.push(CString::new("").unwrap_or_default());
                nulls.push(true);
                continue;
            }
            crate::parquet::CellValue::Bool(b) => if b { "t" } else { "f" }.to_string(),
            crate::parquet::CellValue::Int64(n) => n.to_string(),
            crate::parquet::CellValue::TimestampMicros(us) => {
                crate::parquet::format_timestamp_micros(us)
            }
            crate::parquet::CellValue::Float64(f) => f.to_string(),
            crate::parquet::CellValue::Str(s) => s,
            crate::parquet::CellValue::Bytes(b) => {
                // text form: bytea-hex (\x…, byteaout-compatible) — typed
                // binary Datum conversion is the FDW's job. Deliberate
                // behavior change vs the old bare-hex render here: the
                // per-row path now matches the batch and delta paths (all
                // three share hex_escape_bytes).
                crate::parquet::hex_escape_bytes(&b)
            }
        };
        let cstr = CString::new(c).map_err(|_| {
            format!(
                "column {:?} value contains an interior NUL byte and cannot be \
                 returned as text",
                rows.column_names().get(i).cloned().unwrap_or_default()
            )
        })?;
        vals.push(cstr);
        nulls.push(false);
    }
    Ok((vals, nulls))
}

/// Open a task with a nonthrowing read probe retained by its row reader.
/// PostgreSQL processes the pending interrupt after the native call returns.
/// `projection` is a JSON array of column names (empty selects zero output
/// columns). Returns NULL + `err_buf` on failure.
///
/// # Safety
/// Same pointer rules as `pg_datalake_scan_new`; `rows` returned here must be
/// freed exactly once with `pg_datalake_rows_close`, and is invalid after the
/// session is freed. If provided, the probe must stay valid
/// until the handle closes, run on the caller's thread and never unwind or
/// invoke PostgreSQL error handling.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_open_interruptible(
    session: *mut ScanSession,
    task_idx: u64,
    projection: *const c_char,
    read_interrupt: Option<extern "C" fn() -> bool>,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut RowsHandle {
    unsafe {
        rows_open_impl(
            session,
            task_idx,
            projection,
            read_interrupt,
            None,
            err_buf,
            err_len,
        )
    }
}

/// Open a file on demand. It and those opened ahead of need are at most
/// `files`, the opens the caller holds permits for: what
/// `pg_datalake_scan_file_open_request` asked, or fewer. The files ahead are
/// the next of the visit. The first successful open takes only the demanded file, even
/// if join pruning or a skipped prefix made its task index nonzero.
///
/// # Safety
/// Same as `pg_datalake_rows_open_interruptible`. The session is exclusively
/// owned by this cursor. Use the same probe throughout the scan.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_open_tiled(
    session: *mut ScanSession,
    task_idx: u64,
    projection: *const c_char,
    read_interrupt: Option<extern "C" fn() -> bool>,
    files: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut RowsHandle {
    unsafe {
        rows_open_impl(
            session,
            task_idx,
            projection,
            read_interrupt,
            Some(files),
            err_buf,
            err_len,
        )
    }
}

unsafe fn rows_open_impl(
    session: *mut ScanSession,
    task_idx: u64,
    projection: *const c_char,
    read_interrupt: Option<extern "C" fn() -> bool>,
    files: Option<u32>,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut RowsHandle {
    let _profile = crate::read_profile::Timer::new(|p| &mut p.task_open_ns);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
        || -> Result<RowsHandle, RowsFailure> {
            let Some(s) = session.as_mut() else {
                return Err(RowsFailure::untyped("NULL scan session"));
            };
            let projection = borrow_string(projection);
            // counted JSON ARRAY (13-review #8b): comma-separated names broke
            // on column names containing commas
            let projection = Projection::parse(&projection).map_err(|e| {
                RowsFailure::untyped(format!("projection is not a JSON array: {e}"))
            })?;
            let as_stored = &projection.as_stored[..];
            let projection = projection.names();
            let options = ReadTaskOptions {
                as_stored,
                paired_out: s.paired_out.is_some_and(|out| out as u64 == task_idx),
                cutoff: Some(s.late.rows()),
                ..s.read_options(read_interrupt, s.late.hint())
            };
            let position = usize::try_from(task_idx).map_or(usize::MAX, |task| s.position_of(task));
            let rows = if let Some(files) = files
                .filter(|_| s.continues_tiled_scan(position))
                .and_then(|files| usize::try_from(files).ok())
            {
                s.read.open_task_with_lookahead(
                    task_idx,
                    &projection,
                    options,
                    Some(Lookahead {
                        queue: &mut s.file_open,
                        position,
                        end: position.saturating_add(files),
                        order: s.order.as_deref(),
                    }),
                )
            } else {
                s.read.open_task(task_idx, &projection, options)
            }
            .map_err(|e| RowsFailure(e.status(), e.to_string()))?;
            if files.is_some() {
                s.last_tiled = Some(position);
            }
            Ok(RowsHandle {
                rows,
                completed_visible_file: Some(s.completed_visible_file.clone()),
                rows_given: Some(s.rows_given.clone()),
                current_row: Vec::new(),
                current_null: Vec::new(),
                last_err: None,
                last_status: PgDatalakeReadStatus::ReadOk,
                current_batch: None,
                batch_cols: Vec::new(),
                fallback_cell: CString::new("").unwrap_or_default(),
            })
        },
    ));
    let handle = result.unwrap_or_else(|panic| {
        if files.is_some() {
            unsafe { pg_datalake_scan_file_open_rewind(session) };
        }
        Err(RowsFailure::untyped(
            if let Some(x) = panic.downcast_ref::<&str>() {
                format!("pgdatalake-core panic: {x}")
            } else if let Some(x) = panic.downcast_ref::<String>() {
                format!("pgdatalake-core panic: {x}")
            } else {
                "pgdatalake-core panic".to_string()
            },
        ))
    });
    let status = handle
        .as_ref()
        .map_or_else(|failure| failure.0, |_| PgDatalakeReadStatus::ReadOk);
    if let Some(s) = unsafe { session.as_mut() } {
        s.open_status = status;
    }
    match handle {
        Ok(h) => Box::into_raw(Box::new(h)),
        Err(RowsFailure(_, e)) => {
            unsafe { set_err(err_buf, err_len, &e) };
            std::ptr::null_mut()
        }
    }
}

/// What the last task open of this session said about its file: `ReadOk`
/// after an open that succeeded and before the first one, `ReadObjectAbsent`
/// when the store answered that the file is not there, `ReadDenied` when it
/// refused the read, and `ReadUnavailable` for every other failure. Ask after
/// a `pg_datalake_rows_open_interruptible` or `pg_datalake_rows_open_tiled`
/// that returned null, before the next open of the session.
///
/// # Safety
/// `session` is null or a live scan session.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_open_failure_status(
    session: *const ScanSession,
) -> PgDatalakeReadStatus {
    unsafe { session.as_ref() }.map_or(PgDatalakeReadStatus::ReadUnavailable, |s| s.open_status)
}

/// What the terminal failure of this handle said about its file, as
/// `pg_datalake_scan_open_failure_status` puts it: `ReadOk` while the handle
/// has not failed.
///
/// # Safety
/// `rows` is null or a live handle from a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_failure_status(
    rows: *const RowsHandle,
) -> PgDatalakeReadStatus {
    unsafe { rows.as_ref() }.map_or(PgDatalakeReadStatus::ReadUnavailable, |h| h.last_status)
}

/// Advance to the next row. Status 0 selects a row for the column accessors,
/// 1 indicates EOF, and 2 indicates a terminal error (message in `err_buf`).
///
/// # Safety
/// `rows` must be a live handle from a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_next(
    rows: *mut RowsHandle,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    /// Explicit advance status (13-review #8): a caught panic used to
    /// return `false` — INDISTINGUISHABLE FROM EOF, silently truncating
    /// result sets.
    pub const ROW: i32 = 0;
    pub const EOF: i32 = 1;
    pub const ERROR: i32 = 2;
    let Some(h) = rows.as_mut() else {
        unsafe { set_err(err_buf, err_len, "NULL rows handle") };
        return ERROR;
    };
    match h.advance_row() {
        Ok(true) => ROW,
        Ok(false) => EOF,
        Err(error) => {
            unsafe { set_err(err_buf, err_len, error) };
            ERROR
        }
    }
}

/// Advance the batch cursor (M3-R1, 13-review perf #3): materialize the
/// next arrow batch with surviving rows and fill `out` with typed
/// per-column views plus the live-row index list. Status: 0 = batch
/// delivered (possibly zero candidates after filtering), 1 = EOF, 2 = terminal
/// ERROR (message in `err_buf`). Pointers inside
/// `out` are valid until the next advance or `rows_close` — the C
/// consumer must copy any varlena it keeps. Deletes (position/equality/
/// DV) are already applied via `live_idx`; the C side never sees dead rows.
///
/// # Safety
/// `rows` must be a live handle from a `pg_datalake_rows_open_*` export; `out` must
/// point to writable memory owned by the caller.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_batch_next(
    rows: *mut RowsHandle,
    out: *mut PgDatalakeRowBatch,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    pub const BATCH: i32 = 0;
    pub const EOF: i32 = 1;
    pub const ERROR: i32 = 2;
    let _profile = crate::read_profile::Timer::new(|p| &mut p.batch_ns);
    let Some(h) = rows.as_mut() else {
        unsafe { set_err(err_buf, err_len, "NULL rows handle") };
        return ERROR;
    };
    if out.is_null() {
        unsafe { set_err(err_buf, err_len, "NULL batch out pointer") };
        return ERROR;
    }
    match h.advance_batch() {
        Ok(Some(batch)) => {
            *out = batch;
            BATCH
        }
        Ok(None) => EOF,
        Err(error) => {
            unsafe { set_err(err_buf, err_len, error) };
            ERROR
        }
    }
}

// SAFETY: only `BatchSpan` keeps this from being Send. Its pointers lead into
// the values of the arrays this was made from, or into `rendered`, which it
// owns. Both are heap buffers that stay in place when their owner moves, and
// nothing writes to them. `FileBatch` and `OutputBatch` carry those arrays
// beside it, and the caller keeps both until its next pull.
unsafe impl Send for crate::scan_helpers::ColumnViews {}

/// The text PostgreSQL would read. The arrays behind `col` must be alive.
#[cfg(test)]
pub(crate) fn text_at(col: &crate::parquet::BatchColumnView, row: usize) -> &str {
    let span = &col.spans()[row];
    // SAFETY: the caller keeps the arrays the span leads into.
    let bytes = unsafe { std::slice::from_raw_parts(span.ptr, usize::try_from(span.len).unwrap()) };
    std::str::from_utf8(bytes).unwrap()
}

/// Render the text accepted by the backend's type input functions.
///
/// # Safety
/// The batch backing the column's spans must remain alive through this call.
pub(crate) unsafe fn render_batch_cell(
    cview: &crate::parquet::BatchColumnView,
    r: usize,
) -> CString {
    use crate::parquet::ColumnData;
    let rendered = match &cview.data {
        ColumnData::Bool(values) => {
            if values[r] != 0 {
                "t".into()
            } else {
                "f".into()
            }
        }
        ColumnData::Int64(values) => values[r].to_string(),
        ColumnData::TimestampUs(values) => crate::parquet::format_timestamp_micros(values[r]),
        // A day count held in an i64 column, and a scale of at most 18: the
        // low bits of each, as the casts took them.
        ColumnData::Date32(values) => crate::parquet::format_date32(crate::num::low_32(values[r])),
        ColumnData::Decimal64 { unscaled, scale } => {
            let [scale, ..] = scale.to_le_bytes();
            crate::parquet::format_decimal128(i128::from(unscaled[r]), scale.cast_signed())
        }
        ColumnData::Float64(values) => crate::parquet::format_f64(values[r]),
        ColumnData::Int32(values) => values[r].to_string(),
        // The shortest text of the same number in 64 bits, as ever: a tenth in
        // 32 bits reads 0.10000000149011612.
        ColumnData::Float32(values) => crate::parquet::format_f64(f64::from(values[r])),
        ColumnData::Date32Days(values) => crate::parquet::format_date32(values[r]),
        ColumnData::Bytes16(_) => crate::parquet::format_uuid16(&cview.bytes16()[r]),
        ColumnData::Time64Us(values) => crate::parquet::format_time(values[r]),
        ColumnData::Decimal128 { unscaled, scale } => {
            let [scale, ..] = scale.to_le_bytes();
            crate::parquet::format_decimal128(unscaled[r], scale.cast_signed())
        }
        ColumnData::Text(spans) | ColumnData::Rendered { spans, .. } => {
            let sp = &spans[r];
            let len = usize::try_from(sp.len).unwrap_or(0);
            std::str::from_utf8(unsafe { std::slice::from_raw_parts(sp.ptr, len) })
                .unwrap_or("")
                .to_string()
        }
        ColumnData::Bytes(spans) => {
            let sp = &spans[r];
            let len = usize::try_from(sp.len).unwrap_or(0);
            let b = unsafe { std::slice::from_raw_parts(sp.ptr, len) };
            crate::parquet::hex_escape_bytes(b)
        }
    };
    CString::new(rendered).unwrap_or_default()
}

/// Text form of one cell of the CURRENT batch (M3-R1 fallback path): the
/// C consumers use this for (kind, type) combinations without an exact
/// fast mapping, feeding `InputFunctionCall` exactly as the old per-row
/// path did. The bytes are identical to the per-row renderer — both go
/// through the shared date/timestamp renderers (#183). The returned
/// pointer is valid until the next call on this handle.
///
/// # Safety
/// Same pointer rules as `pg_datalake_rows_batch_next`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_batch_cell_text(
    rows: *mut RowsHandle,
    col: u64,
    batch_row: u64,
    err_buf: *mut c_char,
    err_len: usize,
) -> *const c_char {
    guarded(
        "rows batch cell text",
        std::ptr::null(),
        err_buf,
        err_len,
        || {
            let Some(h) = rows.as_mut() else {
                unsafe { set_err(err_buf, err_len, "NULL rows handle") };
                return std::ptr::null();
            };
            h.fallback_cell = {
                let Some(view) = h.current_batch.as_ref() else {
                    unsafe { set_err(err_buf, err_len, "no current batch") };
                    return std::ptr::null();
                };
                let Some(cview) = at(&view.cols, col) else {
                    unsafe { set_err(err_buf, err_len, "column out of range") };
                    return std::ptr::null();
                };
                let Some(r) = usize::try_from(batch_row)
                    .ok()
                    .filter(|row| *row < view.rows)
                else {
                    unsafe { set_err(err_buf, err_len, "batch row out of range") };
                    return std::ptr::null();
                };
                // SAFETY: the rows handle still owns this batch and its spans.
                unsafe { render_batch_cell(cview, r) }
            };
            h.fallback_cell.as_ptr()
        },
    )
}

/// Whether column `idx` of the current row is NULL.
///
/// # Safety
/// `rows` must be a live handle from a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_col_null(rows: *mut RowsHandle, idx: u64) -> bool {
    match rows.as_ref() {
        Some(h) => at(&h.current_null, idx).copied().unwrap_or(true),
        None => true,
    }
}

/// Text form of column `idx` of the current row; NULL for NULL cells.
///
/// # Safety
/// `rows` must be a live handle from a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_col_text(
    rows: *mut RowsHandle,
    idx: u64,
) -> *const c_char {
    match rows.as_ref().and_then(|h| at(&h.current_row, idx)) {
        Some(c) => c.as_ptr(),
        None => std::ptr::null(),
    }
}

/// Non-deleted manifest entries examined before predicate pruning.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_files_before_pruning(session: *mut ScanSession) -> u64 {
    match unsafe { session.as_ref() } {
        Some(s) => s.read.plan().files_before_pruning as u64,
        None => 0,
    }
}

/// Entries surviving pruning (the tasks that will be read).
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_files_after_pruning(session: *mut ScanSession) -> u64 {
    match unsafe { session.as_ref() } {
        Some(s) => s.read.plan().files_after_pruning as u64,
        None => 0,
    }
}

/// Where a scan had its table's catalog answer (spec 23 §4).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgDatalakeTableAnswer {
    /// The scan records none: a bound or managed read, or a worker's import.
    TableAnswerNone = 0,
    /// The statement asked the catalog itself.
    TableAnswerFetched = 1,
    /// The planning of this statement asked the catalog.
    TableAnswerPlanned = 2,
    /// The backend had kept it from an earlier statement.
    TableAnswerCached = 3,
}

/// Where the scan had its table's catalog answer. For a planned or cached
/// one, `age_ms` receives its age when the scan opened, counted from just
/// before its request was sent; otherwise zero.
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`;
/// `age_ms` must be writable.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_table_answer(
    session: *const ScanSession,
    age_ms: *mut u64,
) -> PgDatalakeTableAnswer {
    use crate::reuse::scope::PointerSource::{Asked, Kept, Planned};
    let answer = unsafe { session.as_ref() }.and_then(|s| s.table_answer);
    let age = answer.map_or(0, |(_, age)| {
        u64::try_from(age.as_millis()).unwrap_or(u64::MAX)
    });
    unsafe { age_ms.write(age) };
    match answer {
        None => PgDatalakeTableAnswer::TableAnswerNone,
        Some((Asked, _)) => PgDatalakeTableAnswer::TableAnswerFetched,
        Some((Planned(_), _)) => PgDatalakeTableAnswer::TableAnswerPlanned,
        Some((Kept(_), _)) => PgDatalakeTableAnswer::TableAnswerCached,
    }
}

/// Row groups skipped by exact min/max stats at `rows_open` (2a, spec 15
/// §6.3a / doc 06 §1 step 5). 0 when no pruning ran.
///
/// # Safety
/// `rows` must be NULL or a pointer returned by a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_row_groups_pruned(rows: *mut RowsHandle) -> u64 {
    match rows.as_ref() {
        Some(h) => h.rows.row_groups_pruned as u64,
        None => 0,
    }
}

/// Rows left unread because the bounds of their pages rule them out. Rows of
/// pruned row groups are not among them.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_page_rows_skipped(rows: *const RowsHandle) -> u64 {
    unsafe { rows.as_ref() }.map_or(0, |rows| rows.rows.page_rows_skipped)
}

/// Rows so far whose other columns were not decoded, since the filter columns
/// rule them out. Grows while the file is read.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_decode_rows_skipped(rows: *const RowsHandle) -> u64 {
    unsafe { rows.as_ref() }.map_or(0, |rows| rows.rows.decode_rows_skipped())
}

/// Physical rows examined by final batch masks so far. Zero means no evidence.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_mask_examined(rows: *const RowsHandle) -> u64 {
    unsafe { rows.as_ref() }.map_or(0, |rows| rows.rows.mask_examined)
}

/// Physical rows rejected by final batch masks before applying deletes.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_mask_rejected(rows: *const RowsHandle) -> u64 {
    unsafe { rows.as_ref() }.map_or(0, |rows| rows.rows.mask_rejected)
}

/// Leave out rows of this file that only repeat a key's value, for an
/// aggregate that asks which keys have two distinct values. `key` and `value`
/// name the two columns, and the projection holds just these. Call before the
/// first batch. False leaves an ordinary scan. The caller has proved that nothing
/// else looks at the rows, and adds no rows of its own to them.
///
/// # Safety
/// `rows` is NULL or a live row handle that no other thread uses. Both names
/// are NUL-terminated or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_reduce_membership(
    rows: *mut RowsHandle,
    key: *const c_char,
    value: *const c_char,
) -> bool {
    let name = |text: *const c_char| {
        (!text.is_null())
            .then(|| unsafe { CStr::from_ptr(text) }.to_str().ok())
            .flatten()
    };
    match (unsafe { rows.as_mut() }, name(key), name(value)) {
        (Some(rows), Some(key), Some(value)) => rows.rows.reduce_membership(key, value),
        _ => false,
    }
}

/// What reduction did with this file so far. All zero for NULL and for an
/// ordinary scan.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_reduction(
    rows: *const RowsHandle,
) -> crate::parquet::PgDatalakeReduction {
    unsafe { rows.as_ref() }.map_or_else(Default::default, |rows| rows.rows.reduction())
}

/// Number of row groups in this opened data file's footer.
///
/// # Safety
/// `rows` is NULL or a live row handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_row_groups_total(rows: *const RowsHandle) -> u64 {
    unsafe { rows.as_ref() }.map_or(0, |rows| rows.rows.row_groups_total as u64)
}

/// Free a rows handle. NULL is a no-op.
///
/// # Safety
/// `rows` must be NULL or a pointer returned by a `pg_datalake_rows_open_*` export.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_close(rows: *mut RowsHandle) {
    contained("rows close", (), || {
        if !rows.is_null() {
            drop(Box::from_raw(rows));
        }
    });
    return_credit();
}

/// Classification of the latest commit error for PostgreSQL callers.
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Clone, Copy)]
pub enum PgDatalakeCommitFailure {
    Other,
    Conflict,
    Unknown,
    /// Spec 15 §4.3.1 rule 3: the base already carried this operation (both
    /// marker keys); `last_snapshot_id` holds that snapshot. Finalize
    /// against it — nothing was committed.
    AlreadyCommitted,
    /// Spec 15 §4.3.2: the freshly loaded base carried a snapshot stamped by
    /// the bound transport (the per-attempt half of the certified-target
    /// refusal); the publisher raises its `0A000` refusal. Nothing was
    /// committed.
    CertifiedTarget,
    /// Spec 15 §4.3.1 rule 3: the base carried some of this set's segments
    /// under another operation. Restart the publish with a fresh selection.
    Overlap,
    /// The final data file failed before any catalog commit request.
    Flush,
}

/// An open managed-append write session (M2 slice 27b): accumulates rows
/// into the slice-24 `BatchWriter` and flushes/commits via session.rs's
/// write pipeline. Opaque handle owned by the C side.
pub struct WriteSession {
    client: crate::session::CatalogClient,
    namespace: Vec<String>,
    table: String,
    state: crate::session::TableWriteState,
    columns: Vec<crate::writer::WriteColumn>,
    writer: crate::writer::emission::Emission,
    notices: crate::writer::emission::Notices,
    io: crate::storage::StorageIo,
    /// S3 keys are bucket-relative: the location's path prefix must ride
    /// on every data-file put (`write_snapshot` handles its own metadata
    /// keys; this covers the data files).
    key_prefix: String,
    flushed: Vec<crate::snapshot_write::NewDataFile>,
    /// The subtransaction id of the rows in each flushed file, parallel to
    /// `flushed` (module 05c); 0 for files written through the plain push,
    /// which never carries ids and is never discarded.
    flushed_subids: Vec<u32>,
    /// The subtransaction id of the rows currently in the buffer (0 = none
    /// or untracked); a file never mixes ids.
    buffer_subid: u32,
    /// Rows whose flush or discard failed, so the buffer can neither be
    /// published nor trusted to be empty. A child can trigger a destructive
    /// flush of its parent's last group. Keep the owner's liability until a
    /// rollback that covers the owner discards the buffer.
    failed_flush_rows: Option<usize>,
    repair: Option<rewrite::Prepared>,
    file_seq: usize,
    /// The files after which the publisher ends a batch; `None` outside a publish.
    publish_batch_files: Option<usize>,
    /// snapshot id of the LAST successful commit (P4 ledger)
    last_snapshot_id: i64,
    /// what `pg_datalake_write_reserve` promised for the next commit
    reserved: Option<crate::session::Reserved>,
    last_commit_failure: PgDatalakeCommitFailure,
    /// Spec 15 §4.3.1: the operation marker the next append commit stamps and
    /// checks against every freshly loaded base. Set by the C publisher
    /// after it has sent the rows, kept until it clears it (the post-commit
    /// verify reads it back). `None` for unmarked commits (COW overwrite).
    marker: Option<crate::catalog::publication::LegacyMarker>,
    /// The ledger this session publishes for: named before the first rule-1
    /// lookup, inherited by every marker armed after it, and kept after a
    /// marker is cleared.
    ledger_id: Option<String>,
    /// The carriers of that ledger the last rule-1 pass found not ours by
    /// content (module 03, "A ledger rewound under its identity"); every
    /// marker armed after it carries them into rule 3.
    foreign_segments: Vec<(i64, i64)>,
}

/// Check that the row's source scan and the write session resolved the same COW base.
///
/// # Safety
/// Both arguments must be NULL or live handles.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_matches_scan(
    ws: *const WriteSession,
    scan: *const ScanSession,
) -> bool {
    let (Some(ws), Some(scan)) = (unsafe { ws.as_ref() }, unsafe { scan.as_ref() }) else {
        return false;
    };
    let plan = scan.read.plan();
    ws.state.table_uuid == plan.table_uuid
        // the plan of a table without a snapshot says 0
        && ws.state.base_snapshot_id.unwrap_or(0) == plan.snapshot_id
        && ws.state.schema_id == Some(plan.schema_id)
        && ws.state.partition_spec_id == plan.default_spec_id
}

/// # Safety
/// The argument must be NULL or a live write session following a failed commit.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_last_commit_failure(
    ws: *const WriteSession,
) -> PgDatalakeCommitFailure {
    unsafe { ws.as_ref() }.map_or(PgDatalakeCommitFailure::Other, |w| w.last_commit_failure)
}

/// Read the `{"name", "type"}` entries of a write or create column list. The
/// error text is ready for `err_buf`.
fn schema_entries_to_columns(
    arr: &[serde_json::Value],
) -> Result<Vec<(String, crate::catalog::metadata::IcebergType)>, String> {
    let mut out = Vec::with_capacity(arr.len());
    for c in arr {
        let (Some(name), Some(t)) = (c.get("name"), c.get("type")) else {
            return Err("write path: schema entries need name+type".into());
        };
        let (Some(name), Some(t)) = (name.as_str(), t.as_str()) else {
            return Err("write path: schema entries need name+type strings".into());
        };
        // type names go through the same parser the metadata
        // reader uses (canonical text form)
        let ty: crate::catalog::metadata::IcebergType =
            match serde_json::from_str(&serde_json::json!(t).to_string()) {
                Ok(t) => t,
                Err(e) => return Err(format!("write path: bad type {t:?}: {e}")),
            };
        out.push((name.to_string(), ty));
    }
    Ok(out)
}

impl WriteSession {
    /// Assemble the session of a table opened for writing: its columns with
    /// their field ids, the writer, and the storage under the table's
    /// location. The error text is ready for `err_buf`.
    ///
    /// The `unwrap` parses a constant `file://` location, which always
    /// parses.
    fn opened(
        client: CatalogClient,
        namespace: Vec<String>,
        table: String,
        state: crate::session::TableWriteState,
        cols: Vec<(String, crate::catalog::metadata::IcebergType)>,
    ) -> Result<Box<Self>, String> {
        let columns: Vec<crate::writer::WriteColumn> = cols
            .into_iter()
            .map(|(name, ty)| crate::writer::WriteColumn {
                field_id: state.field_ids.get(&name).copied(),
                name,
                ty,
            })
            .collect();
        let mut writer = match crate::writer::emission::Emission::new(columns.clone()) {
            Ok(w) => w,
            Err(e) => return Err(format!("lakehouse write open: {e}")),
        };
        writer.required_ids.clone_from(&state.required_ids);
        let io = match crate::storage::StorageIo::open(
            &crate::storage::parse_location(&state.location)
                .unwrap_or_else(|_| crate::storage::parse_location("file:///nonexistent").unwrap()),
            Some(&state.s3),
        ) {
            Ok(io) => io,
            Err(e) => return Err(format!("lakehouse write open: {e}")),
        };
        let key_prefix = match crate::storage::parse_location(&state.location) {
            Ok(crate::storage::Location::S3 { key, .. }) => key.trim_matches('/').to_string(),
            _ => String::new(),
        };
        Ok(Box::new(WriteSession {
            client,
            namespace,
            table,
            state,
            columns,
            writer,
            notices: crate::writer::emission::Notices::default(),
            io,
            key_prefix,
            flushed: Vec::new(),
            flushed_subids: Vec::new(),
            buffer_subid: 0,
            failed_flush_rows: None,
            repair: None,
            file_seq: 0,
            publish_batch_files: None,
            last_snapshot_id: 0,
            reserved: None,
            last_commit_failure: PgDatalakeCommitFailure::Other,
            marker: None,
            ledger_id: None,
            foreign_segments: Vec::new(),
        }))
    }
}

/// Error class of `pg_datalake_write_new`, written through its `err_kind`
/// out-parameter so the C host can map SQLSTATEs: 1 = the table has format
/// version 3 or is partitioned, which the writer does not support; 0 = other,
/// metadata that does not decode (another format version) included.
pub const PG_DATALAKE_WRITE_ERR_UNSUPPORTED: i32 = 1;

/// Open a write session. `schema_json` is `[{"name": ..., "type":
/// "<iceberg type name>"}...]` — names must exist in the table's current
/// schema (field-ids resolved server-side). Returns NULL + err message on
/// any failure (no panics across the FFI), and its class in `err_kind`.
///
/// # Safety
/// All `CStrings` must be valid NUL-terminated pointers; `err_kind` is NULL
/// or writable.
///
/// # Panics
/// Does not panic: the `unwrap` parses a constant `file://` location, which
/// always parses, and the body runs under `guarded`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_new(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    schema_json: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
    err_kind: *mut i32,
) -> *mut WriteSession {
    let set_kind = |kind: i32| {
        if !err_kind.is_null() {
            unsafe { *err_kind = kind };
        }
    };
    set_kind(0);
    guarded(
        "lakehouse write open",
        std::ptr::null_mut(),
        err_buf,
        err_len,
        || {
            use std::ffi::CStr;
            let cstr = |p: *const c_char| -> String {
                if p.is_null() {
                    String::new()
                } else {
                    unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
                }
            };
            let fail = |msg: String, err_buf: *mut c_char, err_len: usize| -> *mut WriteSession {
                unsafe { set_err(err_buf, err_len, &msg) };
                std::ptr::null_mut()
            };
            let (endpoint, warehouse, token, ns, table) = (
                cstr(endpoint),
                cstr(warehouse),
                cstr(token),
                cstr(namespace),
                cstr(table),
            );
            let (s3_endpoint_c, s3_access_key_c, s3_secret_key_c) =
                (cstr(s3_endpoint), cstr(s3_access_key), cstr(s3_secret_key));
            let schema_json = cstr(schema_json);
            let cols: Vec<(String, crate::catalog::metadata::IcebergType)> =
                match serde_json::from_str::<serde_json::Value>(&schema_json) {
                    Ok(v) => match v.as_array() {
                        Some(arr) => match schema_entries_to_columns(arr) {
                            Ok(out) => out,
                            Err(msg) => return fail(msg, err_buf, err_len),
                        },
                        None => {
                            return fail(
                                "write path: schema_json is not an array".into(),
                                err_buf,
                                err_len,
                            );
                        }
                    },
                    Err(e) => {
                        return fail(
                            format!("write path: bad schema_json: {e}"),
                            err_buf,
                            err_len,
                        )
                    }
                };

            let ns_levels: Vec<String> = ns
                .split('.')
                .filter(|s| !s.is_empty())
                .map(std::string::ToString::to_string)
                .collect();
            let ns_refs: Vec<&str> = ns_levels.iter().map(std::string::String::as_str).collect();

            let client = match crate::session::CatalogClient::new(
                &endpoint,
                &warehouse,
                &token,
                &crate::session::S3ClientOptions {
                    endpoint: (!cstr(s3_endpoint).is_empty()).then(|| s3_endpoint_c.clone()),
                    region: None,
                    access_key_id: (!s3_access_key_c.is_empty()).then(|| s3_access_key_c.clone()),
                    secret_access_key: (!s3_secret_key_c.is_empty())
                        .then(|| s3_secret_key_c.clone()),
                    path_style: true,
                },
            ) {
                Ok(c) => c,
                Err(e) => return fail(format!("lakehouse write open: {e}"), err_buf, err_len),
            };
            let state = match client.write_table_open(&ns_refs, &table, &cols) {
                Ok(s) => s,
                Err(e) => {
                    if matches!(e, crate::storage::StorageError::UnsupportedTable(_)) {
                        set_kind(PG_DATALAKE_WRITE_ERR_UNSUPPORTED);
                    }
                    return fail(format!("lakehouse write open: {e}"), err_buf, err_len);
                }
            };
            match WriteSession::opened(client, ns_levels, table, state, cols) {
                Ok(ws) => Box::into_raw(ws),
                Err(msg) => fail(msg, err_buf, err_len),
            }
        },
    )
}

/// Parse a row's JSON into the session's cells (`Ok(None)` for the empty
/// string, which pushes nothing). The error text is ready for `err_buf`.
fn parse_row_for(
    ws: &WriteSession,
    row_json: *const c_char,
) -> Result<Option<Vec<crate::parquet::CellValue>>, String> {
    let row = unsafe { std::ffi::CStr::from_ptr(row_json) }.to_string_lossy();
    let parsed: serde_json::Value = match serde_json::from_str(&row) {
        Ok(v) => v,
        Err(e) => return Err(format!("write push: bad row json: {e}")),
    };
    match crate::writer::parse_row_json(&ws.columns, &parsed) {
        Ok(c) => Ok(Some(c)),
        Err(e) => Err(e.to_string()),
    }
}

/// Push one row. Returns false + err message on arity/type mismatch.
///
/// # Safety
/// `ws` must be a live handle; `row_json` a valid NUL-terminated string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_push(
    ws: *mut WriteSession,
    row_json: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    guarded("write push", false, err_buf, err_len, || {
        let Some(ws) = (unsafe { ws.as_mut() }) else {
            unsafe { set_err(err_buf, err_len, "write push: NULL session") };
            return false;
        };
        let cells = match parse_row_for(ws, row_json) {
            Ok(Some(c)) => c,
            Ok(None) => return true,
            Err(e) => {
                unsafe { set_err(err_buf, err_len, &e) };
                return false;
            }
        };
        unsafe { push_cells(ws, &cells, 0, err_buf, err_len) }
    })
}

fn accept_row(ws: &mut WriteSession, cells: &[crate::parquet::CellValue]) -> Result<(), String> {
    if let Some(file) = ws.writer.push(cells)? {
        store_encoded(ws, file)?;
    }
    Ok(())
}

unsafe fn push_cells(
    ws: &mut WriteSession,
    cells: &[crate::parquet::CellValue],
    id: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        refuse_unsettled(ws)?;
        if id != ws.buffer_subid {
            flush_writer_buffer(ws)?;
            ws.buffer_subid = id;
        }
        accept_row(ws, cells)
    }))
    .unwrap_or_else(|p| Err(panic_message(&p)));
    if let Err(e) = result {
        unsafe { set_err(err_buf, err_len, &format!("write push: {e}")) };
        return false;
    }
    true
}

/// Streamed push preserves single-owner files across savepoint changes.
/// The output-byte rule is identical to the plain path (05d).
///
/// # Safety
/// `ws` must be a live handle; `row_json` a valid NUL-terminated string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_push_sub(
    ws: *mut WriteSession,
    row_json: *const c_char,
    subid: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    guarded("write push", false, err_buf, err_len, || {
        let Some(ws) = (unsafe { ws.as_mut() }) else {
            unsafe { set_err(err_buf, err_len, "write push: NULL session") };
            return false;
        };
        let cells = match parse_row_for(ws, row_json) {
            Ok(Some(c)) => c,
            Ok(None) => return true,
            Err(e) => {
                unsafe { set_err(err_buf, err_len, &e) };
                return false;
            }
        };
        unsafe { push_cells(ws, &cells, subid, err_buf, err_len) }
    })
}

/// Discard every row staged for subtransactions with id `>= from_subid`
/// (module 05c): their flushed files leave the session — the uploaded
/// objects stay under the table location as orphans, never referenced by a
/// snapshot — and the buffer is dropped when it belongs to one of them.
/// Files written through the plain push (id 0) are never discarded.
/// Returns the number of rows discarded, or -1 + err.
///
/// # Safety
/// `ws` must be NULL or a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_discard_from(
    ws: *mut WriteSession,
    from_subid: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> i64 {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        unsafe { set_err(err_buf, err_len, "write discard: NULL session") };
        return -1;
    };
    let mut discarded = 0i64;
    let mut kept = Vec::new();
    let mut kept_ids = Vec::new();
    for (file, id) in ws
        .flushed
        .drain(..)
        .zip(std::mem::take(&mut ws.flushed_subids))
    {
        if id >= from_subid {
            discarded += file.record_count;
        } else {
            kept.push(file);
            kept_ids.push(id);
        }
    }
    ws.flushed = kept;
    ws.flushed_subids = kept_ids;
    ws.notices.discard_from(from_subid);
    if ws.buffer_subid != 0 && ws.buffer_subid >= from_subid {
        let rows = ws.failed_flush_rows.unwrap_or_else(|| ws.writer.num_rows());
        // The buffer still holds the aborted rows if this fails, and the
        // caller, an abort callback, can only warn. Refuse every flush, and
        // so every commit, until a discard of their owner succeeds.
        ws.failed_flush_rows = Some(rows);
        let dropped = guarded("write discard", false, err_buf, err_len, || {
            ws.writer
                .discard()
                .map_err(|e| set_err(err_buf, err_len, &format!("write discard: {e}")))
                .is_ok()
        });
        if !dropped {
            return -1;
        }
        // Rows held in the writer's buffer, far below 2^63.
        discarded += i64::try_from(rows).unwrap_or(i64::MAX);
        ws.failed_flush_rows = None;
        ws.buffer_subid = 0;
    }
    discarded
}

/// Rows the session would commit right now: the records of its flushed
/// files plus the rows in its buffer (0 for a NULL session). The C side
/// commits only when this is above zero — the writer refuses an empty
/// commit — and refuses PREPARE while it is.
///
/// # Safety
/// `ws` must be NULL or a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_pending_rows(ws: *const WriteSession) -> i64 {
    match unsafe { ws.as_ref() } {
        None => 0,
        Some(ws) => {
            let buffered = ws.failed_flush_rows.unwrap_or_else(|| ws.writer.num_rows());
            // Rows held in the writer's buffer, far below 2^63.
            ws.flushed.iter().map(|f| f.record_count).sum::<i64>()
                + i64::try_from(buffered).unwrap_or(i64::MAX)
        }
    }
}

use crate::staged::{decode_hex, visit_segment};

/// An ordered member of a marker. Only commit drains the final tail. The
/// caller ends a batch when it has `batch_files` files
/// ([`pg_datalake_publish_files`]); a snapshot of more than twice as
/// many is refused.
///
/// # Safety
/// `ws` is live and the payload is readable for exactly `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_publish_segment_bytes(
    ws: *mut WriteSession,
    payload: *const u8,
    len: usize,
    batch_files: usize,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        return false;
    };
    if payload.is_null() {
        return false;
    }
    let bytes = unsafe { std::slice::from_raw_parts(payload, len) };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ws.publish_batch_files = Some(batch_files);
        visit_segment(bytes, |index, row| {
            if index % 1024 == 0 {
                if let Some(probe) = ws.io.read_interrupt() {
                    probe.check().map_err(|e| e.to_string())?;
                }
            }
            let cells = crate::writer::parse_row_json_padded(&ws.columns, row)
                .map_err(|e| format!("row {index}: {e}"))?;
            accept_row(ws, &cells)
        })
    }))
    .unwrap_or_else(|p| Err(panic_message(&p)));
    if let Err(e) = result {
        unsafe { set_err(err_buf, err_len, &format!("publish segment: {e}")) };
        return false;
    }
    true
}

/// How many data files the session has closed for its next commit. The caller
/// ends a batch of a publish by it.
///
/// # Safety
/// `ws` must be a live handle or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_publish_files(ws: *const WriteSession) -> usize {
    unsafe { ws.as_ref() }.map_or(0, |ws| ws.flushed.len())
}

/// Snapshot id of the LAST successful commit on this session (P4
/// ledger flip). 0 when no commit has happened.
///
/// # Safety
/// `ws` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_last_snapshot_id(ws: *mut WriteSession) -> i64 {
    match unsafe { ws.as_ref() } {
        Some(w) => w.last_snapshot_id,
        None => 0,
    }
}

/// Fix the id of the next commit's snapshot, so that the host can record it
/// before the commit. That commit then succeeds only as a direct child of
/// `parent`. Returns 0, and reserves nothing, if `parent` is not the head of
/// `main` now; -1 on error (message in `err_buf`).
///
/// # Safety
/// `ws` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_reserve(
    ws: *mut WriteSession,
    parent: i64,
    err_buf: *mut c_char,
    err_len: usize,
) -> i64 {
    guarded("lakehouse snapshot id", -1, err_buf, err_len, || {
        let Some(ws) = (unsafe { ws.as_mut() }) else {
            unsafe { set_err(err_buf, err_len, "write reserve: NULL session") };
            return -1;
        };
        let ns_refs: Vec<&str> = ws.namespace.iter().map(String::as_str).collect();
        match ws
            .client
            .reserve_snapshot(&ws.state, &ns_refs, &ws.table, parent)
        {
            Ok(reserved) => {
                ws.reserved = reserved;
                reserved.map_or(0, |r| r.id)
            }
            Err(e) => {
                unsafe { set_err(err_buf, err_len, &e.to_string()) };
                -1
            }
        }
    })
}

/// Read a NUL-terminated C string; `None` on NULL or invalid UTF-8.
///
/// # Safety
/// `ptr` must be NULL or a valid NUL-terminated string.
unsafe fn read_c_str(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: the caller guarantees a valid NUL-terminated string
    unsafe { std::ffi::CStr::from_ptr(ptr) }
        .to_str()
        .ok()
        .map(std::borrow::ToOwned::to_owned)
}

/// Spec 15 §4.3.1 rule 2: name the LEDGER this session publishes for, before
/// the first reconciliation lookup (rule 1) and marker (rule 2). Segment ids
/// are ledger-local (every database's identity sequence starts at 1), so
/// reconciliation and overlap only ever consider carriers of this ledger;
/// `ledger_id` is the database's identity (decimal text of the value
/// `lakehouse.ledger_identity()` reads), read by the C publisher. Last
/// call wins and drops any armed marker (a marker belongs to the ledger it
/// was armed under); the ledger itself survives
/// `pg_datalake_write_clear_marker`.
///
/// # Safety
/// `ws` must be a live handle; `ledger_id` a valid NUL-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_set_ledger(
    ws: *mut WriteSession,
    ledger_id: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    let ws_opt = unsafe { ws.as_mut() };
    let Some(ws) = ws_opt else {
        unsafe { set_err(err_buf, err_len, "write set ledger: NULL session") };
        return false;
    };
    let Some(ledger_id) = (unsafe { read_c_str(ledger_id) })
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    else {
        unsafe { set_err(err_buf, err_len, "write set ledger: ledger id is missing") };
        return false;
    };
    ws.ledger_id = Some(ledger_id);
    ws.marker = None;
    true
}

/// Spec 15 §4.3.2 (#201): is the session's remote table a certified
/// publication target -- a snapshot on `main`'s ancestry stamped by the bound
/// transport? Returns 1 when it is, 0 when it is not, and -1 with `err` set
/// when the table could not be loaded. One table load.
///
/// # Safety
/// `ws` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_certified_target(
    ws: *mut WriteSession,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    guarded(
        "lakehouse certified target check",
        -1,
        err_buf,
        err_len,
        || {
            let ws_opt = unsafe { ws.as_ref() };
            let Some(ws) = ws_opt else {
                unsafe { set_err(err_buf, err_len, "write certified target: NULL session") };
                return -1;
            };
            let ns_refs: Vec<&str> = ws.namespace.iter().map(String::as_str).collect();
            match ws
                .client
                .certified_transport_target(&ws.state, &ns_refs, &ws.table)
            {
                Ok(true) => 1,
                Ok(false) => 0,
                Err(e) => {
                    unsafe {
                        set_err(
                            err_buf,
                            err_len,
                            &format!("lakehouse certified target check: {e}"),
                        );
                    }
                    -1
                }
            }
        },
    )
}

/// Spec 15 §4.3.1 rule 2: how many of the `count` segments `ids`, ascending,
/// the next batch may take: as many as the note of its snapshot has room for.
/// It takes fewer when its files fill the snapshot first
/// ([`pg_datalake_publish_files`]). Zero for no segments. `group_size`
/// receives how many segments share one content digest in that batch.
///
/// # Safety
/// `ids` must point to `count` readable values, or `count` be 0; `group_size`
/// must be a valid pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_publish_batch(
    ids: *const i64,
    count: usize,
    group_size: *mut usize,
) -> usize {
    let ids = if ids.is_null() || count == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(ids, count) }
    };
    let taken = crate::catalog::segment_note::batch_len(ids);
    unsafe { *group_size = crate::catalog::segment_note::group_size(taken) };
    taken
}

/// Spec 15 §4.3.1 rule 2: arm the session with the operation marker its next
/// append commit stamps and checks. `input_digest_hex` is the 64-character
/// hex SHA-256 over the set's `(seg_id, payload length, sha256(payload))`
/// triples; the operation id is derived from it (first 16 bytes, UUID form),
/// so the caller never forms it separately. `segment_ids_csv` is the
/// comma-separated segment ids, ascending and once each;
/// `segment_digests_csv` one 16-hex-digit content digest per group of
/// segments, in order, the group size being the batch's
/// ([`pg_datalake_publish_batch`]; module 03, "A ledger rewound under its
/// identity"). The marker carries the ledger set with
/// `pg_datalake_write_set_ledger` (required first). Replaces any previous
/// marker.
///
/// # Safety
/// `ws` must be a live handle; the strings must be valid NUL-terminated C
/// strings or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_set_marker(
    ws: *mut WriteSession,
    input_digest_hex: *const c_char,
    segment_ids_csv: *const c_char,
    segment_digests_csv: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    guarded("write set marker", false, err_buf, err_len, || {
        let ws_opt = unsafe { ws.as_mut() };
        let Some(ws) = ws_opt else {
            unsafe { set_err(err_buf, err_len, "write set marker: NULL session") };
            return false;
        };
        let fail = |msg: &str| {
            unsafe { set_err(err_buf, err_len, msg) };
            false
        };
        let hex_opt = unsafe { read_c_str(input_digest_hex) };
        let Some(hex) = hex_opt else {
            return fail("write set marker: input digest is missing");
        };
        let Some(input_digest) = decode_hex(hex.trim()) else {
            return fail("write set marker: input digest is not hex");
        };
        let Ok(input_digest) = <[u8; 32]>::try_from(input_digest.as_slice()) else {
            return fail("write set marker: input digest is not 32 bytes");
        };
        let ids: Vec<i64> = unsafe { read_c_str(segment_ids_csv) }
            .unwrap_or_default()
            .split(',')
            .filter_map(|part| part.trim().parse::<i64>().ok())
            .collect();
        if ids.is_empty() {
            return fail("write set marker: no segment ids");
        }
        let Some(ledger_id) = ws.ledger_id.clone() else {
            return fail("write set marker: no ledger id armed");
        };
        let digests_text = unsafe { read_c_str(segment_digests_csv) }.unwrap_or_default();
        let groups = ids
            .len()
            .div_ceil(crate::catalog::segment_note::group_size(ids.len()));
        let Some(digests) = crate::catalog::segment_note::parse_digests(&digests_text, groups)
        else {
            return fail("write set marker: not one 16-hex-digit digest per segment group");
        };
        let mut marker = crate::catalog::publication::LegacyMarker::from_digest(
            input_digest,
            ids.clone(),
            ledger_id,
        );
        if !marker.attach_segment_digests(&ids, digests) {
            return fail("write set marker: segment ids are not in ascending order, once each");
        }
        marker.foreign_segments.clone_from(&ws.foreign_segments);
        ws.marker = Some(marker);
        true
    })
}

/// Module 03, "A ledger rewound under its identity": name the
/// `(carrier snapshot, segment id)` pairs of this session's ledger that the C
/// publisher's rule-1 pass found not ours by content (`pairs_csv`,
/// comma-separated `snapshot:segment`; empty for none). Every marker armed
/// after this call skips exactly those ids of those carriers in rule 3.
/// Replaces the previous list.
///
/// # Safety
/// `ws` must be a live handle or NULL; `pairs_csv` a valid NUL-terminated C
/// string or NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_write_set_foreign_segments(
    ws: *mut WriteSession,
    pairs_csv: *const c_char,
) {
    if let Some(ws) = unsafe { ws.as_mut() } {
        ws.foreign_segments = unsafe { read_c_str(pairs_csv) }
            .unwrap_or_default()
            .split(',')
            .filter_map(|pair| {
                let (snapshot, segment) = pair.trim().split_once(':')?;
                Some((snapshot.parse::<i64>().ok()?, segment.parse::<i64>().ok()?))
            })
            .collect();
    }
}

/// Drop the session's operation marker (the publisher does so after its
/// post-commit verify, or before re-arming for the next set).
///
/// # Safety
/// `ws` must be a live handle or NULL.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_clear_marker(ws: *mut WriteSession) {
    if let Some(ws) = unsafe { ws.as_mut() } {
        ws.marker = None;
    }
}

/// Spec 15 §4.3.1 rule 1: the carriers of this session's ledger in
/// `main`'s ancestry that list any of `segment_ids_csv`, oldest first.
/// Returns a JSON array `[{"snapshot": <id>, "groups": [{"segments":
/// [<seg_id>, ...], "digest": "<16 or 64 hex>" | null}, ...]},
/// ...]` (caller frees with
/// `pg_datalake_write_commit_result_free`), NULL on error. The caller
/// reconciles a segment only against a carrier whose digest its own rows
/// reproduce (module 03, "A ledger rewound under its identity").
///
/// # Safety
/// `ws` must be a live handle; `segment_ids_csv` a valid C string.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_find_published(
    ws: *mut WriteSession,
    segment_ids_csv: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    guarded(
        "lakehouse find published",
        std::ptr::null_mut(),
        err_buf,
        err_len,
        || {
            let ws_opt = unsafe { ws.as_ref() };
            let Some(ws) = ws_opt else {
                unsafe { set_err(err_buf, err_len, "write find published: NULL session") };
                return std::ptr::null_mut();
            };
            let ids: Vec<i64> = unsafe { read_c_str(segment_ids_csv) }
                .unwrap_or_default()
                .split(',')
                .filter_map(|part| part.trim().parse::<i64>().ok())
                .collect();
            let empty = || match std::ffi::CString::new("[]") {
                Ok(c) => c.into_raw(),
                Err(_) => std::ptr::null_mut(),
            };
            if ids.is_empty() {
                return empty();
            }
            let ns_refs: Vec<&str> = ws.namespace.iter().map(String::as_str).collect();
            let Some(ledger_id) = ws.ledger_id.as_deref() else {
                unsafe { set_err(err_buf, err_len, "write find published: no ledger id armed") };
                return std::ptr::null_mut();
            };
            match ws
                .client
                .ledger_carriers(&ws.state, &ns_refs, &ws.table, &ids, ledger_id)
            {
                Ok(found) => {
                    let text = serde_json::to_string(&found).unwrap_or_else(|_| "[]".into());
                    match std::ffi::CString::new(text) {
                        Ok(c) => c.into_raw(),
                        Err(_) => std::ptr::null_mut(),
                    }
                }
                Err(e) => {
                    unsafe { set_err(err_buf, err_len, &format!("lakehouse find published: {e}")) };
                    std::ptr::null_mut()
                }
            }
        },
    )
}

/// Module 03, "the published base": the newest of `landed_csv`, the snapshots
/// that hold a publish's rows, and of `base`, the base until now (0 for none),
/// by `main`'s ancestry, from one table load; 0 when one of `landed_csv` is
/// not in it, -1 on error (message in `err_buf`). The publisher names a
/// relation's base by ancestry, never by the numeric order of ids.
///
/// # Safety
/// `ws` must be a live handle; `landed_csv` a valid C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_write_newest_snapshot(
    ws: *mut WriteSession,
    landed_csv: *const c_char,
    base: i64,
    err_buf: *mut c_char,
    err_len: usize,
) -> i64 {
    guarded("lakehouse newest snapshot", -1, err_buf, err_len, || {
        let ws_opt = unsafe { ws.as_ref() };
        let Some(ws) = ws_opt else {
            unsafe { set_err(err_buf, err_len, "write newest snapshot: NULL session") };
            return -1;
        };
        let ids: Vec<i64> = unsafe { read_c_str(landed_csv) }
            .unwrap_or_default()
            .split(',')
            .filter_map(|part| part.trim().parse::<i64>().ok())
            .filter(|id| *id > 0)
            .collect();
        if ids.is_empty() {
            return 0;
        }
        let ns_refs: Vec<&str> = ws.namespace.iter().map(String::as_str).collect();
        match ws
            .client
            .newest_snapshot(&ws.state, &ns_refs, &ws.table, &ids, base)
        {
            Ok(newest) => newest,
            Err(e) => {
                unsafe { set_err(err_buf, err_len, &format!("lakehouse newest snapshot: {e}")) };
                -1
            }
        }
    })
}

/// Spec 15 §4.3.1 rule 4: after the commit, exactly one snapshot in `main`'s
/// ancestry carries the session's marker; returns its id, or 0 with `err`
/// set when the publication cannot be verified.
///
/// # Safety
/// `ws` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_verify_marker(
    ws: *mut WriteSession,
    err_buf: *mut c_char,
    err_len: usize,
) -> i64 {
    guarded("lakehouse verify marker", 0, err_buf, err_len, || {
        let ws_opt = unsafe { ws.as_ref() };
        let Some(ws) = ws_opt else {
            unsafe { set_err(err_buf, err_len, "write verify marker: NULL session") };
            return 0;
        };
        let Some(marker) = ws.marker.as_ref() else {
            unsafe { set_err(err_buf, err_len, "write verify marker: no marker armed") };
            return 0;
        };
        let ns_refs: Vec<&str> = ws.namespace.iter().map(String::as_str).collect();
        match ws
            .client
            .verify_marker(&ws.state, &ns_refs, &ws.table, marker)
        {
            Ok(id) => id,
            Err(e) => {
                unsafe { set_err(err_buf, err_len, &format!("lakehouse verify marker: {e}")) };
                0
            }
        }
    })
}

/// Per-backend limit for private Parquet spill. Zero closes the descriptor.
#[no_mangle]
pub extern "C" fn pg_datalake_core_disk_cache_set_kb(kb: i32) {
    contained("disk cache size", (), || {
        crate::reuse::ranges::set_disk_capacity(u64::try_from(kb).unwrap_or_default() * 1024);
    });
}

/// Update the live policy of the backend that owns the active cursors.
#[no_mangle]
pub extern "C" fn pg_datalake_instance_permit(enabled: bool) {
    crate::reuse::ranges::instance::permit(enabled);
}

/// Capture a host partition for one constructor. No grant is exported.
///
/// # Safety
/// Non-null pointers must name NUL-terminated strings for this call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_attach(
    path: *const c_char,
    db: u32,
    role: u32,
    server: u32,
    mapping: u32,
    endpoint: *const c_char,
    warehouse: *const c_char,
    ns: *const c_char,
    table: *const c_char,
) {
    let name = (!path.is_null()).then(|| unsafe { borrow_string(path) });
    let route = [endpoint, warehouse, ns, table].map(|p| {
        if p.is_null() {
            &[][..]
        } else {
            unsafe { std::ffi::CStr::from_ptr(p) }.to_bytes()
        }
    });
    crate::reuse::ranges::instance::attach_catalog(name, [db, role, server, mapping], route);
}

/// Check the completed plan before electing a cache owner.
///
/// # Safety
/// A non-null session must be live and not mutably borrowed.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_eligible(session: *const ScanSession) -> bool {
    unsafe { session.as_ref() }.is_some_and(|s| s.read.instance_eligible())
}

/// Capture the backend's current catalog partition and cache address.
///
/// # Safety
/// A non-null session must be exclusively held, before any scan work starts.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_configure(session: *mut ScanSession) {
    if let Some(session) = unsafe { session.as_mut() } {
        session.read.set_instance();
    }
}

/// Start the cache owner in a PostgreSQL background process. Its cold
/// ranges live on the directories of the setting, under the owner's rule.
///
/// # Safety
/// The host supplies an unused socket name in a private server directory, the
/// directory setting it owns, the cluster's system identifier and its data
/// directory, all NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_start(
    path: *const c_char,
    memory_kb: i32,
    dirs: *const c_char,
    system_id: u64,
    data_dir: *const c_char,
    table: *mut u8,
    table_len: usize,
    epoch: u64,
    total_bytes: u64,
    reserve_bytes: u64,
) -> bool {
    #[cfg(target_os = "linux")]
    {
        if path.is_null()
            || dirs.is_null()
            || data_dir.is_null()
            || memory_kb < 0
            || (memory_kb == 0 && table.is_null())
        {
            return false;
        }
        let (name, dirs, data_dir) = unsafe {
            (
                borrow_string(path),
                borrow_string(dirs),
                borrow_string(data_dir),
            )
        };
        // The tracked budget's table lives in a named DSM segment, which
        // outlives this owner; the FFI boundary is where its bytes become a
        // slice (memory plan M1).
        // The table's presence is the host's word that the budget is on: a
        // cap of zero is a live state (nothing is admitted), not its absence.
        let limits = crate::memory::admission::Limits::new(total_bytes, reserve_bytes);
        if !table.is_null() && (table_len == 0 || limits.is_none()) {
            return false;
        }
        let budget = (!table.is_null()).then_some((table, table_len));
        std::panic::catch_unwind(|| {
            let Ok(config) = instance_directories(&dirs, system_id, &data_dir) else {
                return false;
            };
            match budget.map(|(table, len)| unsafe { std::slice::from_raw_parts_mut(table, len) }) {
                Some(table) => crate::reuse::ranges::instance::local::start_with_table(
                    &name,
                    u64::from(memory_kb.cast_unsigned()) * 1024,
                    &config,
                    Some((table, store_memory_marker)),
                    epoch,
                    limits,
                )
                .is_ok(),
                _ => crate::reuse::ranges::instance::local::start(
                    &name,
                    u64::from(memory_kb.cast_unsigned()) * 1024,
                    &config,
                )
                .is_ok(),
            }
        })
        .unwrap_or(false)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (path, memory_kb, dirs, system_id, data_dir);
        false
    }
}

/// Read the directory setting for the owner. A directory may not sit inside
/// the data directory.
fn instance_directories(
    spec: &str,
    system_id: u64,
    data_dir: &str,
) -> Result<crate::reuse::ranges::segments::Config, String> {
    crate::reuse::ranges::segments::parse(spec, system_id, std::path::Path::new(data_dir))
}

/// The GUC's check hook: is the directory setting readable? On failure the
/// reason is copied into `err`.
///
/// # Safety
/// `spec` and `data_dir` are NUL-terminated; `err` has `len` writable bytes or is null.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_dirs_valid(
    spec: *const c_char,
    data_dir: *const c_char,
    err: *mut c_char,
    len: usize,
) -> bool {
    guarded("instance directories", false, err, len, || {
        let spec = unsafe { borrow_string(spec) };
        let data_dir = unsafe { borrow_string(data_dir) };
        match instance_directories(&spec, 0, &data_dir) {
            Ok(_) => true,
            Err(text) => {
                unsafe { set_err(err, len, &text) };
                false
            }
        }
    })
}

/// Apply a changed directory list in the owner. A no-op in a process that
/// owns no server, and when the new list does not read.
///
/// # Safety
/// Same strings as the start call.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_reconfigure(
    dirs: *const c_char,
    system_id: u64,
    data_dir: *const c_char,
) {
    #[cfg(target_os = "linux")]
    contained("instance reconfigure", (), || {
        let dirs = unsafe { borrow_string(dirs) };
        let data_dir = unsafe { borrow_string(data_dir) };
        if let Ok(config) = instance_directories(&dirs, system_id, &data_dir) {
            crate::reuse::ranges::instance::local::reconfigure(&config);
        }
    });
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (dirs, system_id, data_dir);
    }
}

// Markers this thread's store published. Tests use the count to prove that
// an owner attached through this store and not through a plain write.
#[cfg(test)]
thread_local! {
    static MARKER_STORES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// How many markers this thread's store published.
#[cfg(all(test, target_os = "linux", feature = "host-integration"))]
pub(crate) fn markers_stored() -> u64 {
    MARKER_STORES.with(std::cell::Cell::get)
}

// Only a disposable owner child calls this. Its parent passes a fresh
// memory file on stdin, keeps no mapping and reaps each child before
// handing the same descriptor to the next one.
#[cfg(all(test, target_os = "linux", feature = "host-integration"))]
pub(crate) fn start_mapped_test_owner(path: &std::path::Path, epoch: u64, total: u64, slots: u32) {
    use rustix::fs::{fcntl_get_seals, fstat, SealFlags};
    use std::os::fd::AsRawFd;
    // This fixture retains the mapping for the life of the child.
    // Never allow another start in this process to alias its bytes.
    static MAPPED: AtomicBool = AtomicBool::new(false);
    assert!(!MAPPED.swap(true, Ordering::Relaxed));
    let input = std::io::stdin();
    assert!(fcntl_get_seals(&input)
        .unwrap()
        .contains(SealFlags::SHRINK | SealFlags::GROW));
    let len = usize::try_from(fstat(&input).unwrap().st_size).unwrap();
    assert_eq!(len, pg_datalake_core_memory_table_bytes(slots));
    let socket = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: The sealed descriptor has exactly len initialized bytes.
    // The kernel chooses a page-aligned address. The mapping lives until
    // process exit, including after the start call returns.
    let table = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            input.as_raw_fd(),
            0,
        )
    };
    assert_ne!(table, libc::MAP_FAILED);
    assert!(!table.is_null());
    // SAFETY: The terminated strings live through this call. The table
    // is exclusively held by this child and has never been borrowed here.
    assert!(unsafe {
        pg_datalake_instance_start(
            socket.as_ptr(),
            4,
            c"none".as_ptr(),
            7,
            c"/pgdata".as_ptr(),
            table.cast(),
            len,
            epoch,
            total,
            0,
        )
    });
}

/// Publish an aligned DSM marker. The host is the only process that has
/// a mutable view of the segment when this runs.
fn store_memory_marker(word: &mut [u8; 8], value: u64) {
    use std::sync::atomic::{AtomicU64, Ordering};
    #[cfg(test)]
    MARKER_STORES.with(|stored| stored.set(stored.get() + 1));
    // SAFETY: every bit pattern in the initialized bytes is a valid u64.
    let (_, aligned, _) = unsafe { word.align_to_mut::<u64>() };
    let [word] = aligned else {
        panic!("the DSM marker is not aligned");
    };
    let address = std::ptr::from_mut(word);
    assert!((address as usize).is_multiple_of(std::mem::align_of::<AtomicU64>()));
    // SAFETY: a live, aligned eight-byte word with exclusive access.
    unsafe { AtomicU64::from_ptr(address) }.store(value.to_le(), Ordering::SeqCst);
}

/// The bytes of the tracked budget's table for `slots` records (memory plan
/// M1). Zero when the size is not representable.
#[no_mangle]
pub extern "C" fn pg_datalake_core_memory_table_bytes(slots: u32) -> usize {
    crate::memory::host::table_bytes(slots as usize).unwrap_or(0)
}

/// Record the owner address and how to refresh it if that socket disappears.
///
/// # Safety
/// `path` must be NULL or a valid NUL-terminated C string. The optional
/// callback can write at most the provided capacity, returns the byte length,
/// and must never raise a PostgreSQL error.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_owner(
    path: *const c_char,
    enabled: bool,
    refresh: Option<extern "C" fn(*mut u8, usize) -> usize>,
) {
    #[cfg(target_os = "linux")]
    {
        let path = (!path.is_null()).then(|| unsafe { borrow_string(path) });
        std::panic::catch_unwind(|| {
            #[cfg(feature = "host-integration")]
            crate::memory::front::set_enabled(enabled);
            crate::reuse::ranges::instance::set_published_address(refresh);
            let _ = enabled;
            crate::reuse::ranges::instance::set_owner(path.as_deref());
            if enabled && path.is_some() {
                crate::memory::front::flush_all();
            }
        })
        .unwrap_or_else(|_| crate::reuse::ranges::instance::set_owner(None));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (path, enabled, refresh);
}

/// Apply the tracked budget's limits as a live target: existing credit
/// stays booked, a lower limit shows as debt until it drains. A no-op
/// without a budget, or when the pair is not a limit.
#[no_mangle]
pub extern "C" fn pg_datalake_instance_limits(total_bytes: u64, reserve_bytes: u64) {
    contained("instance limits", (), || {
        #[cfg(target_os = "linux")]
        if let Some(limits) = crate::memory::admission::Limits::new(total_bytes, reserve_bytes) {
            crate::reuse::ranges::instance::local::set_limits(limits);
        }
    });
}

/// Observe every booked generation once: a confirmed exit frees its credit,
/// an unreadable one keeps it. The owner's timer asks for this pass; it
/// never reclaims by itself.
#[no_mangle]
pub extern "C" fn pg_datalake_instance_reconcile() {
    contained("instance reconcile", (), || {
        #[cfg(target_os = "linux")]
        crate::reuse::ranges::instance::local::reconcile();
    });
}

/// Once a second: refresh mount availability and drain pending unlinks.
#[no_mangle]
pub extern "C" fn pg_datalake_instance_maintain() {
    #[cfg(target_os = "linux")]
    {
        let _ = std::panic::catch_unwind(crate::reuse::ranges::instance::local::maintain);
    }
}

/// Take the next queued warning into `out`, NUL-terminated within `cap` bytes.
/// Returns its length, or 0 when none is pending or `cap` is too small for one.
///
/// # Safety
/// `out` has `cap` writable bytes or is null.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_warning(out: *mut c_char, cap: usize) -> usize {
    contained("instance warning", 0, || {
        #[cfg(target_os = "linux")]
        {
            let Some(warning) = crate::reuse::ranges::instance::local::take_warning() else {
                return 0;
            };
            unsafe { set_err(out, cap, &warning) };
            warning.len().min(cap.saturating_sub(1))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (out, cap);
            0
        }
    })
}

#[no_mangle]
pub extern "C" fn pg_datalake_instance_socket() -> i32 {
    #[cfg(target_os = "linux")]
    {
        crate::reuse::ranges::instance::local::socket()
    }
    #[cfg(not(target_os = "linux"))]
    {
        -1
    }
}

#[no_mangle]
pub extern "C" fn pg_datalake_instance_tick() -> bool {
    #[cfg(target_os = "linux")]
    {
        std::panic::catch_unwind(crate::reuse::ranges::instance::local::tick).unwrap_or(false)
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

#[no_mangle]
pub extern "C" fn pg_datalake_instance_stop() {
    contained("instance stop", (), || {
        #[cfg(target_os = "linux")]
        crate::reuse::ranges::instance::local::stop();
    });
}

/// Configure the study using the effective host preference.
#[no_mangle]
pub extern "C" fn pg_datalake_validation_shadow_configure(enabled: bool, seconds: u32) {
    contained("validation shadow configure", (), || {
        let age = crate::ValidationMaxAge::resolve(None, Some(seconds));
        crate::reuse::ranges::set_shadow(
            enabled.then(|| crate::ValidationAgeShadow::with_max_age(age)),
        );
    });
}

/// Selected-window counters. The original C statistics struct keeps its layout.
#[no_mangle]
pub extern "C" fn pg_datalake_validation_shadow_selected(conflicts: bool) -> u64 {
    crate::reuse::ranges::shadow_selected()
        .map_or(0, |(hit, conflict)| if conflicts { conflict } else { hit })
}

/// Copy aggregate counters for the current observer.
/// # Safety
/// A non-null output must point to a writable `ValidationAgeStats`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_validation_age_stats(
    out: *mut crate::ValidationAgeStats,
) -> bool {
    let Some(out) = (unsafe { out.as_mut() }) else {
        return false;
    };
    let Some(stats) = crate::reuse::ranges::shadow_stats() else {
        return false;
    };
    *out = stats;
    true
}

/// Data-object probes only. An existing lease retains its original policy.
#[no_mangle]
pub extern "C" fn pg_datalake_core_data_cache_prefix_probe(enabled: bool) {
    crate::reuse::ranges::set_validation_probe(crate::ValidationProbe::from_prefix(enabled));
}

/// PostgreSQL backend budget for validated Parquet ranges. Zero purges.
#[no_mangle]
pub extern "C" fn pg_datalake_core_data_cache_set_kb(kb: i32) {
    contained("data cache size", (), || {
        crate::reuse::ranges::set_capacity(u64::try_from(kb).unwrap_or_default() * 1024);
    });
}

/// Initialize or resize the per-backend cache on each assignment of
/// `lakehouse.cache_max_bytes_kb`, including reset and transaction rollback.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_cache_init(max_bytes: i64) {
    contained("cache init", (), || {
        crate::cache::global_init(u64::try_from(max_bytes).unwrap_or(0));
    });
}

/// Diagnostic counters for the per-backend immutable-path block cache
/// (spec 15 §6.3a measurement gate; keying law §6.2). Zeros when the
/// cache is uninitialized ("no cache yet"), never NULL-fails.
#[repr(C)]
pub struct PgDatalakeCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub fetched_bytes: u64,
    pub entries: u64,
    pub used_bytes: u64,
}

/// C signature: `void pg_datalake_core_cache_stats(PgDatalakeCacheStats *out)`
///
/// # Safety
/// `out` may be NULL (no-op); otherwise a valid writable pointer.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_cache_stats(out: *mut PgDatalakeCacheStats) {
    if out.is_null() {
        return;
    }
    let (hits, misses, fetched, entries, used) = crate::cache::global().stats();
    *out = PgDatalakeCacheStats {
        hits,
        misses,
        fetched_bytes: fetched,
        entries: entries as u64,
        used_bytes: used,
    };
}

/// Tracked memory of this process's caches as one JSON object (memory plan
/// M0): the block cache, the metadata store, the private range cache and its
/// spool. Diagnostics only. Writes at most `cap` bytes including the NUL
/// (truncated when it does not fit) and returns the full length; a NULL
/// buffer writes nothing.
///
/// `owner`, when not null, is the owner's status document as the host
/// obtained it from the published owner; it joins under `owner`.
///
/// # Safety
/// `out` has `cap` writable bytes or is null; `owner` is null or
/// NUL-terminated.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_memory_stats(
    out: *mut c_char,
    cap: usize,
    owner: *const c_char,
) -> usize {
    let owner = if owner.is_null() {
        None
    } else {
        Some(unsafe { borrow_string(owner) })
    };
    // The caller parses the text, so a refusal is still a document.
    let json = contained("memory statistics", "null".to_owned(), || {
        crate::memory::global_json(owner.as_deref())
    });
    unsafe { set_err(out, cap, &json) };
    json.len()
}

/// Ask the published owner (socket `path`) for its status document. Writes at
/// most `cap` bytes including the NUL (truncated when it does not fit) and
/// returns the full length, or 0 when there is no owner on this system or it
/// does not answer.
///
/// # Safety
/// `path` is null or NUL-terminated; `out` has `cap` writable bytes or is null.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_instance_status(
    path: *const c_char,
    out: *mut c_char,
    cap: usize,
) -> usize {
    contained("instance status", 0, || {
        #[cfg(target_os = "linux")]
        {
            if path.is_null() {
                return 0;
            }
            let path = unsafe { borrow_string(path) };
            let Some(status) = crate::reuse::ranges::instance::local::status(&path) else {
                return 0;
            };
            let Ok(text) = String::from_utf8(status) else {
                return 0;
            };
            unsafe { set_err(out, cap, &text) };
            text.len()
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (path, out, cap);
            0
        }
    })
}

/// Process-local logical storage operations and consumed bytes. Use an
/// independent recorder for individual HTTP attempts.
#[repr(C)]
pub struct PgDatalakeOriginStats {
    pub head_gets: u64,
    pub whole_gets: u64,
    pub whole_bytes: u64,
    pub range_gets: u64,
    pub range_bytes: u64,
    pub stream_gets: u64,
    pub stream_bytes: u64,
}

/// C signature: `void pg_datalake_core_origin_stats(PgDatalakeOriginStats *out)`
///
/// # Safety
/// `out` may be NULL (no-op); otherwise a valid writable pointer.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_origin_stats(out: *mut PgDatalakeOriginStats) {
    if out.is_null() {
        return;
    }
    *out = crate::storage::origin_snapshot().into();
}

impl From<crate::storage::OriginCounters> for PgDatalakeOriginStats {
    fn from(s: crate::storage::OriginCounters) -> Self {
        Self {
            head_gets: s.head_gets,
            whole_gets: s.whole_gets,
            range_gets: s.range_gets,
            stream_gets: s.stream_gets,
            whole_bytes: s.whole_bytes,
            range_bytes: s.range_bytes,
            stream_bytes: s.stream_bytes,
        }
    }
}

/// Range deliveries since process start, independent of SQL resets.
///
/// # Safety
/// `out` must be NULL or a valid writable output.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_delivery_lifetime(
    out: *mut crate::storage::DeliveryCounters,
) {
    if let Some(out) = out.as_mut() {
        *out = crate::storage::origin_lifetime().delivery;
    }
}

/// Backend-wide logical origin operations since process start, unaffected by diagnostic resets.
///
/// # Safety
/// `out` must be NULL or a valid writable output.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_origin_lifetime(out: *mut PgDatalakeOriginStats) {
    if let Some(out) = out.as_mut() {
        *out = crate::storage::origin_lifetime().into();
    }
}

/// C signature: `void pg_datalake_core_origin_stats_reset(void)`
///
/// # Safety
/// Always safe.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_origin_stats_reset() {
    crate::storage::origin_reset();
}

/// Reader request counters (spec 23 §2): the catalog requests that
/// completed, by purpose, the live reader scopes, and the metadata
/// validator's storage-operation counters (spec 21 §6.4). The other
/// object-store operations are in `PgDatalakeOriginStats`.
#[derive(Debug, Default)]
#[repr(C)]
pub struct PgDatalakeRequestStats {
    pub catalog_config_gets: u64,
    pub catalog_load_table_gets: u64,
    pub catalog_list_gets: u64,
    /// Reader scopes live in this backend whose statement is not running
    /// (spec 23 §4). Zero between statements; one per cursor the
    /// transaction holds open; anything else is a scope that outlived its
    /// statement.
    pub read_scopes: u64,
    /// Validation requests for retained metadata and Parquet data
    /// (spec 23 §6), counted when each is sent, whatever comes back.
    pub validate_gets: u64,
    /// Matching 206 responses in automatic mode or 304 in validate mode.
    pub validated_reuses: u64,
    /// Stored entries dropped because the provider showed them changed,
    /// gone, replaced after validation or unqualified.
    pub invalidated_discards: u64,
    /// Probes answered 401 or 403.
    pub auth_failures: u64,
    /// Table answers kept across statements that a lookup used instead of
    /// a load-table request (spec 23 §4, `lakehouse.catalog_table_ttl_sec`).
    pub table_answers_used: u64,
    /// Stored metadata served without a probe (spec 23 §6,
    /// `lakehouse.metadata_validation_ttl_sec`).
    pub validations_skipped: u64,
    /// Data files whose cached ranges were served without a probe (spec 23
    /// §6, `lakehouse.parquet_validation_ttl_sec`).
    pub data_checks_skipped: u64,
}

impl PgDatalakeRequestStats {
    fn assembled(
        catalog: crate::reuse::meter::RequestCounters,
        reuse: crate::reuse::store::Counters,
        read_scopes: u64,
    ) -> Self {
        Self {
            catalog_config_gets: catalog.config,
            catalog_load_table_gets: catalog.load_table,
            catalog_list_gets: catalog.list_tables,
            // The live scopes are not a counter; the export fills this in.
            read_scopes,
            validate_gets: reuse.validate_gets,
            validated_reuses: reuse.validated_reuses,
            invalidated_discards: reuse.invalidated_discards,
            auth_failures: reuse.auth_failures,
            // The export fills this in too.
            table_answers_used: 0,
            validations_skipped: reuse.validations_skipped,
            data_checks_skipped: reuse.data_checks_skipped,
        }
    }
}

/// C signature: `void pg_datalake_core_request_stats(PgDatalakeRequestStats *out)`
///
/// # Safety
/// `out` may be NULL (no-op); otherwise a valid writable pointer.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_request_stats(out: *mut PgDatalakeRequestStats) {
    if let Some(out) = out.as_mut() {
        *out = PgDatalakeRequestStats::assembled(
            crate::reuse::meter::snapshot(),
            crate::reuse::store::snapshot(),
            crate::reuse::scope::paused() as u64,
        );
        #[cfg(feature = "host-integration")]
        {
            out.table_answers_used = crate::reuse::table_answers::used();
        }
    }
}

/// C signature: `void pg_datalake_core_request_stats_reset(void)`
///
/// # Safety
/// Always safe.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_request_stats_reset() {
    crate::reuse::meter::reset();
    crate::reuse::store::reset();
    #[cfg(feature = "host-integration")]
    crate::reuse::table_answers::reset_used();
}

/// Statement reuse policy codes (spec 23 §4).
pub const PG_DATALAKE_REUSE_SCOPE_OFF: i32 = 0;
pub const PG_DATALAKE_REUSE_SCOPE_STATEMENT: i32 = 1;

/// Set what a statement may share (spec 23 §4). Read when a statement
/// enters a scope, so a statement shares as the setting was at its start.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_reuse_scope_set_mode(code: i32) {
    crate::reuse::scope::set_mode(if code == PG_DATALAKE_REUSE_SCOPE_STATEMENT {
        crate::reuse::scope::ReuseScope::Statement
    } else {
        crate::reuse::scope::ReuseScope::Off
    });
}

/// Enter the scope of the statement identified by `statement`, running.
/// Always entered, whatever the setting: a live statement then always has
/// a scope of its own. `writes` says the statement asks the catalog, as
/// every one does but a plain `SELECT`: it then takes no table answer kept
/// from an earlier statement (spec 23 §4).
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_scope_enter(statement: u64, writes: bool) {
    contained("read scope enter", (), || {
        crate::reuse::scope::enter_as(statement, writes);
    });
}

/// Whether the host is running statement `statement` now: true around its
/// executor's run, false from the end of its start until then (a cursor's
/// DECLARE) and after each run (between its fetches). Nothing shares a
/// scope that is not running.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_scope_set_running(statement: u64, running: bool) {
    contained("read scope running", (), || {
        crate::reuse::scope::set_running(statement, running);
    });
}

/// Leave the scope of `statement`, and no other: each ends with its own
/// statement. True when a release or unanswered reserve still needs an owner.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_scope_leave(statement: u64) -> bool {
    if statement != 0 {
        contained("read scope leave", (), || {
            crate::reuse::scope::leave(statement);
        });
    }
    return_credit();
    crate::memory::front::has_pending_releases()
}

/// Leave every scope: the host's transaction aborted.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_scope_clear() {
    contained("read scope clear", (), crate::reuse::scope::clear);
    return_credit();
}

/// One table of a statement for [`pg_datalake_catalog_batch_load`], with the
/// arguments [`pg_datalake_stats_head_new`] takes for it: catalog `endpoint`,
/// `warehouse` and `token`; `namespace_path`, the namespace levels joined by
/// `.`; `table`; the storage endpoint and credentials. NULL strings read as
/// empty.
#[repr(C)]
pub struct PgDatalakeCatalogLookup {
    pub endpoint: *const c_char,
    pub warehouse: *const c_char,
    pub token: *const c_char,
    pub namespace_path: *const c_char,
    pub table: *const c_char,
    pub s3_endpoint: *const c_char,
    pub s3_access_key: *const c_char,
    pub s3_secret_key: *const c_char,
}

/// What [`pg_datalake_catalog_batch_load`] did: lookups sent, answers kept,
/// and its wall time in microseconds.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct PgDatalakeCatalogBatch {
    pub asked: u32,
    pub answered: u32,
    pub wall_us: u64,
}

/// Look up `count` tables of the query level being planned together, at most
/// `concurrency` at a time (spec 23 §4, "Concurrent table lookups";
/// `lakehouse.catalog_concurrency`). Each answer, a refusal or a 404
/// included, stays in the planning cycle's scope for that table's statistics
/// walk, which then makes no load-table request and treats the answer as its
/// own request's. Nothing is sent outside a sharing planning cycle, for
/// fewer than two tables, or at a concurrency of one.
///
/// Returns false only when `read_interrupt` reported an interruption; every
/// request has ended by then and no answer of the batch is kept. `out` may be
/// NULL.
///
/// # Safety
/// `lookups` must be NULL or valid for `count` elements whose strings are NULL
/// or valid C strings; `out`, if not NULL, must be writable.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_catalog_batch_load(
    lookups: *const PgDatalakeCatalogLookup,
    count: usize,
    concurrency: i32,
    read_interrupt: Option<extern "C" fn() -> bool>,
    out: *mut PgDatalakeCatalogBatch,
) -> bool {
    let (ok, report) = contained(
        "catalog batch",
        (true, crate::catalog_batch::Report::default()),
        || {
            let items: &[PgDatalakeCatalogLookup] = if lookups.is_null() || count == 0 {
                &[]
            } else {
                unsafe { std::slice::from_raw_parts(lookups, count) }
            };
            let lookups: Vec<crate::catalog_batch::Lookup> = items
                .iter()
                .map(|item| {
                    let text = |p| unsafe { borrow_string(p) };
                    crate::catalog_batch::Lookup {
                        endpoint: text(item.endpoint),
                        warehouse: text(item.warehouse),
                        token: text(item.token),
                        // as pg_datalake_stats_head_new builds them: the walk
                        // that takes the answer keys it by these options
                        s3: S3ClientOptions {
                            endpoint: Some(text(item.s3_endpoint)).filter(|s| !s.is_empty()),
                            region: None,
                            access_key_id: Some(text(item.s3_access_key)).filter(|s| !s.is_empty()),
                            secret_access_key: Some(text(item.s3_secret_key))
                                .filter(|s| !s.is_empty()),
                            path_style: true,
                        },
                        namespace: text(item.namespace_path)
                            .split('.')
                            .map(str::to_string)
                            .collect(),
                        table: text(item.table),
                    }
                })
                .collect();
            let interrupt = read_interrupt.map(crate::storage::ReadInterrupt::Probe);
            let width = usize::try_from(concurrency).unwrap_or(1);
            match crate::catalog_batch::load_all(&lookups, width, interrupt.as_ref()) {
                Ok(report) => (true, report),
                Err(crate::storage::StorageError::ReadInterrupted) => {
                    (false, crate::catalog_batch::Report::default())
                }
                // any other failure leaves every table to its walk
                Err(_) => (true, crate::catalog_batch::Report::default()),
            }
        },
    );
    if let Some(out) = unsafe { out.as_mut() } {
        *out = PgDatalakeCatalogBatch {
            asked: u32::try_from(report.asked).unwrap_or(u32::MAX),
            answered: u32::try_from(report.answered).unwrap_or(u32::MAX),
            wall_us: u64::try_from(report.wall.as_micros()).unwrap_or(u64::MAX),
        };
    }
    ok
}

/// Whether [`pg_datalake_catalog_batch_load`] would send a batch now: a
/// planning cycle that shares is open and no statement is running. The host
/// asks before it names a statement's tables, so it reads no table options
/// and logs no batch when none would be sent.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_catalog_batch_open() -> bool {
    contained("catalog batch open", false, crate::catalog_batch::open)
}

/// The default of `lakehouse.catalog_table_ttl_sec`, in seconds.
pub const PG_DATALAKE_DEFAULT_CATALOG_TABLE_TTL_SEC: i32 = 300;

/// Common upper bound for the four PostgreSQL reader TTL settings.
pub const PG_DATALAKE_MAX_READER_TTL_SEC: i32 = 600;

/// The most lake tables a statement served from kept answers may read: it
/// remembers what it observed of no more, so another scan of one past them
/// could ask the catalog for a table it had read from a kept answer.
pub const PG_DATALAKE_STATEMENT_TABLES_MAX: i32 = 256;

// The Reader's limits as the host sees them are these.
const _: () = {
    use crate::reuse::{scope, table_answers};
    assert!(scope::CAPACITY == PG_DATALAKE_STATEMENT_TABLES_MAX as usize);
    assert!(table_answers::MAX_AGE.as_secs() == PG_DATALAKE_MAX_READER_TTL_SEC as u64);
    assert!(
        table_answers::DEFAULT_AGE.as_secs() == PG_DATALAKE_DEFAULT_CATALOG_TABLE_TTL_SEC as u64
    );
};

/// How long this backend keeps each table's load-table answer across its
/// statements (spec 23 §4, "Table answers across statements";
/// `lakehouse.catalog_table_ttl_sec`). Zero keeps nothing. Any change drops what
/// was kept.
///
/// # Safety
/// No pointers; always safe.
#[cfg(feature = "host-integration")]
#[no_mangle]
pub extern "C" fn pg_datalake_table_answers_max_age_set(seconds: i32) {
    contained("table answer age", (), || {
        crate::reuse::table_answers::set_max_age(std::time::Duration::from_secs(
            u64::try_from(seconds).unwrap_or(0),
        ));
    });
}

/// How long this backend takes an earlier check of a stored metadata object
/// for a new one (spec 23 §6; `lakehouse.metadata_validation_ttl_sec`), at most the
/// ceiling of `lakehouse.catalog_table_ttl_sec`. Zero always asks the provider.
///
/// # Safety
/// No pointers; always safe.
#[cfg(feature = "host-integration")]
#[no_mangle]
pub extern "C" fn pg_datalake_metadata_max_age_set(seconds: i32) {
    contained("metadata validation age", (), || {
        crate::reuse::metadata_age::set_max_age(std::time::Duration::from_secs(
            u64::try_from(seconds).unwrap_or(0),
        ));
    });
}

/// How long a check of a data file that any process of the instance made
/// stands for a new one (spec 23 §6; `lakehouse.parquet_validation_ttl_sec`),
/// at most the ceiling of `lakehouse.catalog_table_ttl_sec`. Zero always asks the
/// provider. Read when a scan is prepared.
///
/// # Safety
/// No pointers; always safe.
#[cfg(feature = "host-integration")]
#[no_mangle]
pub extern "C" fn pg_datalake_data_max_age_set(seconds: i32) {
    contained("data validation age", (), || {
        crate::reuse::data_age::set_max_age(std::time::Duration::from_secs(
            u64::try_from(seconds).unwrap_or(0),
        ));
    });
}

/// Register the instance-wide catalog write epoch: `read` returns it, `bump`
/// moves it after every commit or table creation this process sends, with
/// `true` when the change's outcome is unknown (the host then makes `read`
/// return a value no kept answer matches, its top bit set, for the ceiling
/// of `lakehouse.catalog_table_ttl_sec`; a settled epoch never has that bit). Both are called on the calling thread from
/// inside the core and must never throw. Called once when the library loads;
/// until it is, the core keeps no table answer.
///
/// # Safety
/// The function pointers must be NULL or valid for the process's lifetime.
#[cfg(feature = "host-integration")]
#[no_mangle]
pub extern "C" fn pg_datalake_table_answers_epoch_hooks(
    read: Option<extern "C" fn() -> u64>,
    bump: Option<extern "C" fn(bool)>,
) {
    contained("table answer epoch", (), || {
        if let (Some(read), Some(bump)) = (read, bump) {
            crate::reuse::table_answers::set_epoch_hooks(read, bump);
        }
    });
}

/// The ceiling of `lakehouse.catalog_concurrency`: the most table lookups one
/// batch has in flight.
pub const PG_DATALAKE_CATALOG_CONCURRENCY_MAX: i32 = 32;

/// The default of `lakehouse.catalog_concurrency`.
pub const PG_DATALAKE_CATALOG_CONCURRENCY_DEFAULT: i32 = 8;

/// Begin (`true`) or end a command that is no executor statement, such as
/// COPY or ANALYZE. Until it ends no kept table answer is used, as with
/// `pg_datalake_core_table_answers_ask`, and its scans share nothing with a
/// statement around it (spec 23 §4). Calls nest and must balance, but for
/// those around the end of a transaction, which ends every scope.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_scope_command(begin: bool) {
    contained("read scope command", (), || {
        crate::reuse::scope::set_command(begin);
    });
}

/// Begin (`true`) or end the write state a transaction has of managed
/// tables: until it ends no table answer kept from an earlier statement is
/// used (spec 23 §4). Calls nest and must balance.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_table_answers_ask(begin: bool) {
    contained("table answers ask", (), || {
        crate::reuse::scope::set_asking(begin);
    });
}

/// A statement failed: drop every table answer this backend keeps, so that
/// the next one cannot fail for what a kept answer lacks (spec 23 §4).
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_table_answers_drop() {
    contained("table answers drop", (), || {
        crate::reuse::table_answers::clear_all();
        #[cfg(feature = "host-integration")]
        crate::reuse::data_age::end_all();
    });
}

/// Enter the scope of the planning cycle the host begins (spec 23 §4):
/// until `pg_datalake_core_plan_scope_leave` the table walks the planner
/// makes, with no statement running, take the configuration response the
/// first of them fetched. The scope holds configurations and the walks'
/// load-table answers, and it ends with the cycle, before any executor
/// starts; the answers stay pending for the executor that runs the plan
/// (`pg_datalake_core_plan_loads_adopt`). `writes` is as for
/// `pg_datalake_core_read_scope_enter`.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_plan_scope_enter(writes: bool) {
    contained("plan scope enter", (), || {
        crate::reuse::scope::enter_plan_as(writes);
    });
}

/// Leave the planning scope. The host calls it once per
/// `pg_datalake_core_plan_scope_enter`, including after an error.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_plan_scope_leave() {
    contained("plan scope leave", (), || {
        crate::reuse::scope::leave_plan();
    });
}

/// Hand the load-table answers of the planning cycle that ended last to the
/// statement whose scope the host just entered (spec 23 §4). The host calls
/// it for the first executor to start since that cycle, in the client
/// message that ran it, over the relations that plan reads; a subtransaction
/// abort or the end of the transaction drops them first. The statement's
/// first scan of each such table, whenever it opens, then reads the metadata
/// at the pointer the planner was answered and makes no load-table request;
/// a pointer whose metadata cannot be read is loaded afresh.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_plan_loads_adopt() {
    contained("plan loads adopt", (), || {
        crate::reuse::scope::adopt_plan_loads();
    });
}

/// Check the manifest lists of the tables whose answers the running
/// statement adopted, `concurrency` at a time (spec 23 §4). Each is the
/// check the table's scan would make, and a scan that opens within the next
/// moment sends none for a list the provider confirmed. Any other list is
/// left to its scan.
///
/// Returns how many checks were sent, or -1 when `read_interrupt` reported
/// an interruption; every request has ended by then.
#[no_mangle]
pub extern "C" fn pg_datalake_core_plan_lists_check(
    concurrency: i32,
    read_interrupt: Option<extern "C" fn() -> bool>,
) -> i32 {
    contained("plan lists check", 0, || {
        let width = usize::try_from(concurrency).unwrap_or(1);
        match crate::reuse::validate::lists::check_together(width, read_interrupt) {
            Ok(sent) => i32::try_from(sent).unwrap_or(i32::MAX),
            Err(crate::storage::StorageError::ReadInterrupted) => -1,
            // any other failure leaves every list to its scan
            Err(_) => 0,
        }
    })
}

/// Drop the load-table answers of the planning cycle that ended last: the
/// executor that starts does not run that cycle's plan, or not first.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_plan_loads_drop() {
    contained("plan loads drop", (), || {
        crate::reuse::scope::drop_plan_loads();
    });
}

const _: () =
    assert!(crate::reuse::config_cache::MAX_AGE.as_secs() == PG_DATALAKE_MAX_READER_TTL_SEC as u64);

#[no_mangle]
pub extern "C" fn pg_datalake_core_catalog_config_age_set(seconds: i32) {
    crate::reuse::config_cache::set_max_age(std::time::Duration::from_secs(
        u64::try_from(seconds).unwrap_or_default(),
    ));
}

/// Metadata reuse policy codes (spec 23 §6). `root`, which would serve the
/// objects a validated metadata names without a request of their own, has
/// no code: it amends invariant I1 and is not implemented.
pub const PG_DATALAKE_REUSE_METADATA_AUTO: i32 = 2;
pub const PG_DATALAKE_REUSE_METADATA_AUTO_PREFIX: i32 = 3;
pub const PG_DATALAKE_REUSE_METADATA_OFF: i32 = 0;
pub const PG_DATALAKE_REUSE_METADATA_VALIDATE: i32 = 1;

#[no_mangle]
pub extern "C" fn pg_datalake_core_manifest_validation_set_width(width: i32) {
    crate::reuse::validate::window::set_width(usize::try_from(width).unwrap_or(1));
}

/// The default of `lakehouse.reuse_max_bytes`, in bytes: 64 MB.
pub use crate::reuse::store::PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT;

/// Set what a statement may reuse from earlier statements (spec 23 §6).
/// Read at each read of a metadata object, so the setting applies as it is.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_reuse_metadata_set_mode(code: i32) {
    use crate::reuse::store::{set_mode, ReuseMetadata};
    set_mode(match code {
        PG_DATALAKE_REUSE_METADATA_AUTO => ReuseMetadata::Auto,
        PG_DATALAKE_REUSE_METADATA_AUTO_PREFIX => ReuseMetadata::AutoPrefix,
        PG_DATALAKE_REUSE_METADATA_VALIDATE => ReuseMetadata::Validate,
        _ => ReuseMetadata::Off,
    });
}

/// Set the metadata store's byte cap (spec 23 §6). Lowering it evicts what
/// no longer fits, longest unused first.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub extern "C" fn pg_datalake_core_reuse_max_bytes_set(bytes: i32) {
    contained("metadata store size", (), || {
        crate::reuse::store::global().set_max_bytes(u64::try_from(bytes).unwrap_or(0));
    });
    return_credit();
}

/// Toggle phase timing on this backend thread.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_profile_set_enabled(on: bool) {
    crate::read_profile::set_enabled(on);
}

/// Start an optional capture for this thread's active executor interval.
/// A nested caller retains the outer capture and receives false.
#[no_mangle]
pub extern "C" fn pg_datalake_core_s3_capture_begin() -> bool {
    crate::storage::begin_request_capture()
}

/// End the active capture. NULL discards the sample on an executor error.
///
/// # Safety
/// A non-null `out` must be writable for one `S3RequestMetrics`. Only a
/// caller whose begin returned true may end the capture.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_s3_capture_end(
    out: *mut crate::storage::S3RequestMetrics,
) {
    let metrics = crate::storage::end_request_capture();
    if !out.is_null() {
        unsafe { out.write(metrics.unwrap_or_default()) };
    }
}

/// Read phase totals, optionally clearing them after copying.
///
/// # Safety
/// `out` must be null or writable for one phase summary.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_read_profile(
    out: *mut crate::read_profile::PgDatalakeReadProfile,
    reset: bool,
) {
    if let Some(out) = unsafe { out.as_mut() } {
        *out = crate::read_profile::snapshot(reset);
    }
}

/// Read backend-local successful logical Parquet ranges, optionally resetting.
///
/// # Safety
/// `out` must be null or writable for one range summary.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_parquet_ranges(
    out: *mut crate::read_profile::PgDatalakeParquetRanges,
    reset: bool,
) {
    if let Some(out) = unsafe { out.as_mut() } {
        *out = crate::read_profile::parquet_ranges(reset);
    }
}

/// Add the timed PostgreSQL slot materialization work for one finished scan.
#[no_mangle]
pub extern "C" fn pg_datalake_core_read_profile_slots(ns: u64, rows: u64) {
    crate::read_profile::add_slots(ns, rows);
}

/// Runtime measurement gate (spec 15 §6.3a): false = pass-through reads
/// (no cache fills, no counter updates). The PostgreSQL capacity hook sets this gate.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_cache_set_enabled(on: bool) {
    crate::cache::set_enabled(on);
}

pub const PG_DATALAKE_DESCRIPTORS_OFF: i32 = 0;
pub const PG_DATALAKE_DESCRIPTORS_SHADOW: i32 = 1;
pub const PG_DATALAKE_DESCRIPTORS_FOOTER: i32 = 2;
pub const PG_DATALAKE_DESCRIPTORS_FULL: i32 = 3;

/// Select backend-local physical metadata reuse. Unknown codes disable it.
#[no_mangle]
pub extern "C" fn pg_datalake_core_parquet_metadata_mode(code: i32) {
    use crate::cache::MetadataMode;
    let mode = match code {
        PG_DATALAKE_DESCRIPTORS_SHADOW => MetadataMode::Shadow,
        PG_DATALAKE_DESCRIPTORS_FOOTER => MetadataMode::Footer,
        PG_DATALAKE_DESCRIPTORS_FULL => MetadataMode::Full,
        _ => MetadataMode::Off,
    };
    crate::cache::global().set_metadata_mode(mode);
}

/// Enable direct S3 transport reuse for scan readers in this backend.
///
/// # Safety
/// No pointers; always safe.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_core_read_transport_pool_set_enabled(on: bool) {
    crate::storage::set_read_transport_pool_enabled(on);
}

/// Freeze the resolved table policy before the first row.
///
/// # Safety
/// `ws` is a live writer. The options are a NUL-terminated JSON object.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_set_policy(
    ws: *mut WriteSession,
    policy_json: *const c_char,
    interrupt: Option<extern "C" fn() -> bool>,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        return false;
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if ws.file_seq > 0 || ws.writer.num_rows() > 0 {
            return Err("cannot change policy after writing".to_owned());
        }
        let json = unsafe { read_c_str(policy_json) }.ok_or("missing writer policy")?;
        ws.writer.policy =
            crate::writer::emission::WritePolicy::resolve(&json, &ws.state.properties)?;
        let notices = ws.writer.notices().map_err(|e| e.to_string())?;
        ws.notices.add(notices);
        Ok(())
    }))
    .unwrap_or_else(|p| Err(panic_message(&p)));
    match result {
        Ok(()) => {
            ws.io = ws.io.clone().with_read_interrupt(interrupt);
            true
        }
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            false
        }
    }
}

/// The next text the user should see about what this session writes. False when
/// there is none.
///
/// # Safety
/// `ws` is NULL or a live writer, `buf` has room for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_next_notice(
    ws: *mut WriteSession,
    buf: *mut c_char,
    len: usize,
) -> bool {
    contained("write notice", false, || {
        let next = unsafe { ws.as_mut() }.and_then(|ws| ws.notices.next());
        next.is_some_and(|text| {
            let end = text.floor_char_boundary(len.saturating_sub(1));
            unsafe { set_err(buf, len, &text[..end]) };
            true
        })
    })
}

/// Refuse to add to or publish a buffer whose last flush or discard failed.
fn refuse_unsettled(ws: &WriteSession) -> Result<(), String> {
    if ws.failed_flush_rows.is_some() {
        return Err(
            "earlier file flush or discard failed, roll back a savepoint \
             that encloses its rows or the transaction"
                .into(),
        );
    }
    Ok(())
}

fn flush_writer_buffer(ws: &mut WriteSession) -> Result<(), String> {
    refuse_unsettled(ws)?;
    let rows = ws.writer.num_rows();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if let Some(file) = ws.writer.finish()? {
            store_encoded(ws, file)?;
        }
        Ok(())
    }))
    .unwrap_or_else(|p| Err(panic_message(&p)));
    if result.is_err() && rows > 0 {
        ws.failed_flush_rows = Some(rows);
    }
    result
}

/// Whether a publication that holds `closed` files for its next snapshot, and
/// has made `made` in all, may store one more. The manifest is built in memory,
/// so a snapshot has a limit: twice `batch_files`. The publisher ends a batch
/// after the segment that brings it to `batch_files`, and a segment goes into
/// one snapshot whole. So a segment that needs no more than that always fits,
/// with the file it finishes for the segments before it.
///
/// The error is what an operator reads when a segment needs more. The target
/// closes most files; in a wide table with small row groups the writer's bound
/// on column chunks does, and there only larger row groups help. The advice
/// comes before the fact because the row stream's position is appended.
fn admit_file(batch_files: usize, closed: usize, made: usize) -> Result<(), String> {
    let limit = 2 * batch_files;
    if closed >= limit {
        return Err(format!(
            "publication file limit exceeded before marker commit (raise the table's \
             target_file_size, or parquet_row_group_rows and parquet_row_group_size where small \
             row groups keep its files small): the snapshot needs more than {limit} data files"
        ));
    }
    if made >= 4096 {
        return Err("publication file limit exceeded before marker commit".into());
    }
    Ok(())
}

fn store_encoded(
    ws: &mut WriteSession,
    encoded: crate::writer::emission::Encoded,
) -> Result<(), String> {
    if let Some(batch_files) = ws.publish_batch_files {
        admit_file(batch_files, ws.flushed.len(), ws.file_seq)?;
    }
    let data_dir = if ws.key_prefix.is_empty() {
        "data".to_owned()
    } else {
        format!("{}/data", ws.key_prefix)
    };
    let key = format!(
        "{data_dir}/{}-{}-{}.parquet",
        encoded.rows,
        uuid::Uuid::new_v4(),
        ws.file_seq
    );
    ws.file_seq += 1;
    let record_count =
        crate::num::recorded(encoded.rows, "data file row count").map_err(|e| e.to_string())?;
    let file_size_in_bytes =
        crate::num::recorded(encoded.bytes, "data file size").map_err(|e| e.to_string())?;
    ws.io
        .put_file_new(&key, encoded.spool)
        .map_err(|e| e.to_string())?;
    let wf = encoded.stats;
    let relative = if ws.key_prefix.is_empty() {
        key.as_str()
    } else {
        &key[ws.key_prefix.len() + 1..]
    };
    ws.flushed.push(crate::snapshot_write::NewDataFile {
        file_path: format!("{}/{relative}", ws.state.location.trim_end_matches('/')),
        record_count,
        file_size_in_bytes,
        column_sizes: wf.column_sizes,
        value_counts: wf.value_counts,
        null_value_counts: wf.null_value_counts,
        lower_bounds: wf.lower_bounds,
        upper_bounds: wf.upper_bounds,
        sort_order_id: None,
    });
    ws.flushed_subids.push(ws.buffer_subid);
    ws.notices.unfiltered(encoded.unfiltered, ws.buffer_subid);
    Ok(())
}

/// Flush remainder + commit the append snapshot. Returns a heap `CString`
/// with the new metadata-location, or NULL + err. THE CALLER FREES the
/// returned string with `pg_datalake_write_commit_result_free`.
///
/// # Safety
/// `ws` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_commit(
    ws: *mut WriteSession,
    retries: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        unsafe { set_err(err_buf, err_len, "write commit: NULL session") };
        return std::ptr::null_mut();
    };
    commit_internal(ws, &[], retries, err_buf, err_len)
}

/// Shared commit tail (append or overwrite): flush remainder, commit via
/// session.rs, hand back the metadata-location. `deleted` non-empty makes
/// the snapshot an overwrite (M2 slice 28 COW UPDATE/DELETE).
///
/// # Safety
/// `ws` must be a live handle; `err_buf` rules as usual.
unsafe fn commit_internal(
    ws: &mut WriteSession,
    deleted: &[crate::snapshot_write::DeletedDataFile],
    retries: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    ws.last_commit_failure = PgDatalakeCommitFailure::Other;
    // spec 15 §4.3.1: a legacy publish's marker belongs to an APPEND. A
    // session that still carries one (a publish that failed after arming it)
    // must never stamp the transaction's own copy-on-write commit: refuse,
    // and drop the marker so the retry is clean.
    if !deleted.is_empty() {
        if let Some(marker) = ws.marker.take() {
            unsafe {
                set_err(
                    err_buf,
                    err_len,
                    &format!(
                        "write commit: a copy-on-write commit cannot run under a legacy publish marker (segments {:?}); the marker is dropped, retry",
                        marker.segment_ids
                    ),
                );
            }
            return std::ptr::null_mut();
        }
    }
    if let Err(e) = flush_writer_buffer(ws) {
        unsafe { set_err(err_buf, err_len, &format!("write flush: {e}")) };
        ws.last_commit_failure = PgDatalakeCommitFailure::Flush;
        return std::ptr::null_mut();
    }
    if ws.flushed.is_empty() && deleted.is_empty() {
        unsafe { set_err(err_buf, err_len, "write commit: no rows staged") };
        return std::ptr::null_mut();
    }
    let ns_refs: Vec<&str> = ws
        .namespace
        .iter()
        .map(std::string::String::as_str)
        .collect();
    let commit = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ws.client.commit_append_marked(
            &ws.state,
            &ns_refs,
            &ws.table,
            &ws.flushed,
            deleted,
            crate::session::MarkedCommit {
                retries,
                marker: ws.marker.as_ref(),
                reserved: ws.reserved,
            },
        )
    }));
    unsafe { record_commit_outcome(ws, commit, err_buf, err_len) }
}

/// Record what a commit attempt did in the session and hand its result to C:
/// the metadata-location, or NULL with the error and its failure class.
///
/// # Safety
/// `err_buf` rules as usual.
unsafe fn record_commit_outcome(
    ws: &mut WriteSession,
    commit: std::thread::Result<
        Result<crate::session::AppendOutcome, crate::storage::StorageError>,
    >,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    match commit {
        Ok(Ok(crate::session::AppendOutcome::Committed(loc, snap_id))) => {
            ws.last_snapshot_id = snap_id;
            ws.reserved = None;
            ws.flushed.clear();
            ws.flushed_subids.clear();
            if let Ok(c) = std::ffi::CString::new(loc) {
                c.into_raw()
            } else {
                ws.last_commit_failure = PgDatalakeCommitFailure::Unknown;
                unsafe {
                    set_err(
                        err_buf,
                        err_len,
                        "invalid metadata location in commit response",
                    );
                }
                std::ptr::null_mut()
            }
        }
        Ok(Ok(crate::session::AppendOutcome::AlreadyCommitted(id))) => {
            // spec 15 §4.3.1 rule 3: an earlier attempt of this very set
            // landed; nothing was committed, the caller finalizes against `id`
            ws.last_snapshot_id = id;
            ws.flushed.clear();
            ws.flushed_subids.clear();
            ws.last_commit_failure = PgDatalakeCommitFailure::AlreadyCommitted;
            unsafe {
                set_err(
                    err_buf,
                    err_len,
                    &format!("lakehouse commit: operation already committed as snapshot {id}"),
                );
            };
            std::ptr::null_mut()
        }
        Ok(Ok(crate::session::AppendOutcome::Overlap(id))) => {
            // spec 15 §4.3.1 rule 3: a concurrent publisher covered part of
            // this set. The staged files are orphans (never referenced);
            // restart with a fresh selection.
            ws.flushed.clear();
            ws.flushed_subids.clear();
            ws.last_commit_failure = PgDatalakeCommitFailure::Overlap;
            unsafe {
                set_err(
                    err_buf,
                    err_len,
                    &format!(
                        "lakehouse commit: snapshot {id} already carries some of these segments"
                    ),
                );
            }
            std::ptr::null_mut()
        }
        Ok(Err(e)) => {
            ws.last_commit_failure = match &e {
                crate::storage::StorageError::Conflict(_) => PgDatalakeCommitFailure::Conflict,
                crate::storage::StorageError::CommitStateUnknown(_) => {
                    PgDatalakeCommitFailure::Unknown
                }
                crate::storage::StorageError::CertifiedTarget(_) => {
                    PgDatalakeCommitFailure::CertifiedTarget
                }
                _ => PgDatalakeCommitFailure::Other,
            };
            // a failed commit leaves no armed marker behind: the publisher
            // re-arms per batch, and a later commit of this session (the
            // transaction's own COW work) must not inherit a dead one
            ws.marker = None;
            unsafe { set_err(err_buf, err_len, &format!("lakehouse commit: {e}")) };
            std::ptr::null_mut()
        }
        Err(panic) => {
            ws.last_commit_failure = PgDatalakeCommitFailure::Unknown;
            ws.marker = None;
            let m = panic_message(&panic);
            unsafe { set_err(err_buf, err_len, &format!("lakehouse commit: {m}")) };
            std::ptr::null_mut()
        }
    }
}

/// Finish and upload the file that holds the last pushed rows. The commit does
/// it too; a transaction over several tables does it for all of them first.
///
/// # Safety
/// Same rules as `pg_datalake_write_commit`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_flush(
    ws: *mut WriteSession,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        unsafe { set_err(err_buf, err_len, "write flush: NULL session") };
        return false;
    };
    if let Err(e) = flush_writer_buffer(ws) {
        unsafe { set_err(err_buf, err_len, &format!("write flush: {e}")) };
        return false;
    }
    true
}

/// Commit an OVERWRITE snapshot (M2 slice 28 COW UPDATE/DELETE):
/// flushed rows become ADDED files, `deleted_json` rows become DELETED
/// manifest entries. `deleted_json` is `[["path", record_count, size],
/// ...]` — identity of files REMOVED by this statement, as read from the
/// base snapshot's task list. Returns/ownership like `pg_datalake_write_commit`.
///
/// # Safety
/// Same rules as `pg_datalake_write_commit`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_commit_overwrite(
    ws: *mut WriteSession,
    deleted_json: *const c_char,
    retries: u32,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut c_char {
    let Some(ws) = (unsafe { ws.as_mut() }) else {
        unsafe { set_err(err_buf, err_len, "overwrite commit: NULL session") };
        return std::ptr::null_mut();
    };
    // Only the list is parsed here. The commit contains its own panics,
    // because it alone knows whether the outcome is unknown.
    ws.last_commit_failure = PgDatalakeCommitFailure::Other;
    let deleted = guarded(
        "overwrite commit",
        None,
        err_buf,
        err_len,
        || match serde_json::from_str::<Vec<(String, i64, i64)>>(&borrow_string(deleted_json)) {
            Ok(rows) => Some(
                rows.into_iter()
                    .map(|(file_path, record_count, file_size_in_bytes)| {
                        crate::snapshot_write::DeletedDataFile {
                            file_path,
                            record_count,
                            file_size_in_bytes,
                        }
                    })
                    .collect::<Vec<_>>(),
            ),
            Err(e) => {
                set_err(
                    err_buf,
                    err_len,
                    &format!("overwrite commit: deleted list must be [[path,count,size],...]: {e}"),
                );
                None
            }
        },
    );
    let Some(deleted) = deleted else {
        return std::ptr::null_mut();
    };
    unsafe { commit_internal(ws, &deleted, retries, err_buf, err_len) }
}

/// `names` as quoted SQL identifiers with commas between them, in `room`
/// bytes. `...` stands for those that do not fit.
fn quoted_names(names: &[String], room: usize) -> String {
    const REST: &str = "...";
    let mut text = String::new();
    for name in names {
        let comma = if text.is_empty() { "" } else { ", " };
        let name = format!("{comma}\"{}\"", name.replace('"', "\"\""));
        if text.len() + name.len() + ", ".len() + REST.len() > room {
            return text + comma + REST;
        }
        text += &name;
    }
    text
}

/// How many columns the lake table of a write session has that its definition
/// lacks. Their names go to `buf`, as quoted SQL identifiers with commas
/// between them, and `...` for those that do not fit. A statement that copies
/// rows of the table would lose their values.
///
/// # Safety
/// `ws` must be NULL or a live handle; `buf` must be writable for `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_undeclared_columns(
    ws: *const WriteSession,
    buf: *mut c_char,
    len: usize,
) -> u32 {
    guarded("write undeclared columns", u32::MAX, buf, len, || {
        let undeclared = unsafe { ws.as_ref() }.map_or(&[][..], |ws| &ws.state.undeclared);
        unsafe { set_err(buf, len, &quoted_names(undeclared, len.saturating_sub(1))) };
        u32::try_from(undeclared.len()).unwrap_or(u32::MAX)
    })
}

/// Open one data file BY PATH for a COW rewrite pass (slice 28), with a host
/// cancellation probe: rows are re-read from the BASE snapshot's files (never
/// the catalog's current snapshot — a concurrent writer may have moved it)
/// using the write session's storage credentials. The path is scope-gated to
/// the session's table root. Projection is a counted JSON array of column
/// names, as in `pg_datalake_rows_open_interruptible`. The rows have the
/// values that a scan of the table reads, also for a column that the file
/// lacks. A file whose text cells would not be the values it stores is
/// refused here, before any row, and so is every file of a table that has a
/// column the definition lacks (`pg_datalake_write_undeclared_columns`).
///
/// # Safety
/// `ws` must be a live handle; the returned handle is freed exactly once
/// with `pg_datalake_rows_close`. The probe must stay valid until then and
/// never unwind.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rows_open_path_interruptible(
    ws: *mut WriteSession,
    path: *const c_char,
    projection: *const c_char,
    read_interrupt: Option<extern "C" fn() -> bool>,
    err_buf: *mut c_char,
    err_len: usize,
) -> *mut RowsHandle {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
        || -> Result<RowsHandle, String> {
            let Some(w) = ws.as_ref() else {
                return Err("NULL write session".into());
            };
            let file_path = borrow_string(path);
            if file_path.is_empty() {
                return Err("empty file path".into());
            }
            if !w.state.undeclared.is_empty() {
                return Err(crate::storage::StorageError::UnsupportedTable(format!(
                    "the definition lacks these columns of table {}: {}",
                    w.table,
                    w.state.undeclared.join(", ")
                ))
                .to_string());
            }
            // transport policy: every hop stays inside the table root
            crate::scan::ensure_within_table_root(&file_path, &w.state.location)
                .map_err(|e| e.to_string())?;
            let projection = borrow_string(projection);
            let projection = Projection::parse(&projection)
                .map_err(|e| format!("projection is not a JSON array: {e}"))?;
            let projection = projection.names();
            let (io, key) =
                crate::scan::open_for(&file_path, Some(&w.state.s3)).map_err(|e| e.to_string())?;
            let io = io.with_read_interrupt(read_interrupt);
            let rows = crate::parquet::ParquetRows::open_to_copy(
                &io,
                &key,
                &projection,
                &w.columns,
                &w.state.read_columns,
            )
            .map_err(|e| e.to_string())?;
            Ok(RowsHandle {
                rows,
                completed_visible_file: None,
                rows_given: None,
                current_row: Vec::new(),
                current_null: Vec::new(),
                last_err: None,
                last_status: PgDatalakeReadStatus::ReadOk,
                current_batch: None,
                batch_cols: Vec::new(),
                fallback_cell: CString::new("").unwrap_or_default(),
            })
        },
    ));
    let handle = result.unwrap_or_else(|panic| Err(panic_message(&panic)));
    match handle {
        Ok(h) => Box::into_raw(Box::new(h)),
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            std::ptr::null_mut()
        }
    }
}

/// Size in bytes of one task's data file (deleted manifest entries carry
/// the ORIGINAL file's size; 0 when NULL session or out of range).
///
/// # Safety
/// `session` must be NULL or a live handle from `pg_datalake_scan_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_scan_task_size(session: *mut ScanSession, idx: u64) -> i64 {
    let Some(s) = (unsafe { session.as_ref() }) else {
        return 0;
    };
    at(&s.read.plan().tasks, idx).map_or(0, |t| t.entry.data_file.file_size_in_bytes)
}

/// Create the remote Iceberg table from a column list (managed CREATE,
/// slice 27c). Namespace is created if missing. Returns 0 + err on
/// failure; on success returns a heap `CString` with the server-assigned
/// metadata-location (freed via `pg_datalake_write_commit_result_free`).
///
/// # Safety
/// All `CStrings` must be valid NUL-terminated pointers.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_create_table(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    s3_endpoint: *const c_char,
    s3_access_key: *const c_char,
    s3_secret_key: *const c_char,
    schema_json: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
    err_kind: *mut i32,
) -> *mut c_char {
    guarded(
        "lakehouse create",
        std::ptr::null_mut(),
        err_buf,
        err_len,
        || {
            let cstr = |p: *const c_char| -> String {
                if p.is_null() {
                    String::new()
                } else {
                    unsafe { std::ffi::CStr::from_ptr(p) }
                        .to_string_lossy()
                        .into_owned()
                }
            };
            // error KIND (13-review #6): the caller must never classify failures
            // by searching the message for "409" — 0 = other, 1 = conflict.
            let set_kind = |k: i32| {
                if !err_kind.is_null() {
                    unsafe { *err_kind = k };
                }
            };
            set_kind(0);
            let fail = |msg: String, err_buf: *mut c_char, err_len: usize| -> *mut c_char {
                unsafe { set_err(err_buf, err_len, &msg) };
                std::ptr::null_mut()
            };
            let (endpoint, warehouse, token, ns, table) = (
                cstr(endpoint),
                cstr(warehouse),
                cstr(token),
                cstr(namespace),
                cstr(table),
            );
            let (s3_e, s3_access, s3_secret) =
                (cstr(s3_endpoint), cstr(s3_access_key), cstr(s3_secret_key));
            let schema_json = cstr(schema_json);
            let cols: Vec<(String, crate::catalog::metadata::IcebergType)> =
                match serde_json::from_str::<serde_json::Value>(&schema_json) {
                    Ok(serde_json::Value::Array(arr)) => match schema_entries_to_columns(&arr) {
                        Ok(out) => out,
                        Err(msg) => return fail(msg, err_buf, err_len),
                    },
                    _ => {
                        return fail(
                            "write path: schema_json is not an array".into(),
                            err_buf,
                            err_len,
                        );
                    }
                };
            let ns_levels: Vec<String> = ns
                .split('.')
                .filter(|s| !s.is_empty())
                .map(std::string::ToString::to_string)
                .collect();
            let client = match crate::session::CatalogClient::new(
                &endpoint,
                &warehouse,
                &token,
                &crate::session::S3ClientOptions {
                    endpoint: (!s3_e.is_empty()).then(|| s3_e.clone()),
                    region: None,
                    access_key_id: (!s3_access.is_empty()).then(|| s3_access.clone()),
                    secret_access_key: (!s3_secret.is_empty()).then(|| s3_secret.clone()),
                    path_style: true,
                },
            ) {
                Ok(c) => c,
                Err(e) => return fail(format!("lakehouse create: {e}"), err_buf, err_len),
            };
            let ns_refs: Vec<&str> = ns_levels.iter().map(std::string::String::as_str).collect();
            match client.create_table(&ns_refs, &table, &cols) {
                Ok(loc) => match std::ffi::CString::new(loc) {
                    Ok(c) => c.into_raw(),
                    Err(_) => std::ptr::null_mut(),
                },
                Err(crate::storage::StorageError::Conflict(m)) => {
                    set_kind(1);
                    fail(format!("lakehouse create conflict: {m}"), err_buf, err_len)
                }
                Err(e) => fail(format!("lakehouse create: {e}"), err_buf, err_len),
            }
        },
    )
}

fn iceberg_type_to_pg_sql(ty: &crate::catalog::metadata::IcebergType) -> Result<String, String> {
    use crate::catalog::metadata::IcebergType;
    Ok(match ty {
        IcebergType::Boolean => "boolean".into(),
        IcebergType::Int => "integer".into(),
        IcebergType::Long => "bigint".into(),
        IcebergType::Float => "real".into(),
        IcebergType::Double => "double precision".into(),
        IcebergType::Date => "date".into(),
        IcebergType::Time => "time without time zone".into(),
        IcebergType::Timestamp | IcebergType::TimestampNanos => {
            "timestamp without time zone".into()
        }
        IcebergType::Timestamptz | IcebergType::TimestamptzNanos => {
            "timestamp with time zone".into()
        }
        IcebergType::String => "text".into(),
        // fixed(16) renders as canonical hyphenated text for uuid_in.
        IcebergType::Uuid => "uuid".into(),
        IcebergType::Fixed(_) | IcebergType::Binary => "bytea".into(),
        IcebergType::Decimal { precision, scale } => format!("numeric({precision},{scale})"),
        // The Parquet reader rejects nested/variant/unknown Arrow types
        // outright (parquet.rs is_supported_arrow_type): refuse the import
        // instead of creating an unreadable foreign table.
        other => {
            return Err(match other {
                IcebergType::Unknown => "unknown".to_string(),
                IcebergType::Variant => "variant".to_string(),
                IcebergType::Struct(_) => "struct".to_string(),
                IcebergType::List(_) => "list".to_string(),
                IcebergType::Map(_) => "map".to_string(),
                _ => format!("{other:?}"),
            })
        }
    })
}

/// Error class for `pg_datalake_list_namespace_tables_with_options`, written through the
/// `err_kind` out-parameter so the C host can map SQLSTATEs: 0 = other,
/// 1 = namespace/table not found, 2 = authentication/authorization refused.
pub const PG_DATALAKE_IMPORT_ERR_NOT_FOUND: i32 = 1;
pub const PG_DATALAKE_IMPORT_ERR_DENIED: i32 = 2;

/// List tables in an Iceberg REST namespace and return a record stream of
/// `name <US> col <US> type <US> required ("1"/"0") <US> ...` per table,
/// tables separated by `<RS>` (0x1E), fields by `<US>` (0x1F).  `filter` is
/// a JSON object `{"include": [...], "exclude": [...]}` (empty = all tables)
/// applied BEFORE any `load_table` so `LIMIT TO` / `EXCEPT` never pay one
/// metadata fetch per namespace table.  Pagination (`next-page-token`) is
/// followed to completion (cycle- and cap-bounded).
///
/// Caller frees the returned string with `pg_datalake_import_result_free`.
/// Returns NULL and fills `err_buf` / `err_kind` on failure.
///
/// # Safety
/// All non-null string pointers must be valid NUL-terminated C strings;
/// `err_buf` must either be NULL or point to `err_len` writable bytes.
/// The optional interrupt callback must not unwind or jump out of Rust.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_list_namespace_tables_with_options(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    filter: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
    err_kind: *mut i32,
    concurrency: i32,
    read_interrupt: Option<extern "C" fn() -> bool>,
) -> *mut c_char {
    let set_kind = |k: i32| {
        if !err_kind.is_null() {
            unsafe { *err_kind = k };
        }
    };
    set_kind(0);
    let fail = |msg: String| -> *mut c_char {
        unsafe { set_err(err_buf, err_len, &msg) };
        std::ptr::null_mut()
    };

    let run = || -> Result<Vec<u8>, (String, i32)> {
        let endpoint = unsafe { borrow_string(endpoint) };
        let warehouse = unsafe { borrow_string(warehouse) };
        let token = unsafe { borrow_string(token) };
        let ns = unsafe { borrow_string(namespace) };
        let filter = unsafe { borrow_string(filter) };
        // Filter JSON: "" (all), or {"include": [...]} (LIMIT TO), or
        // {"exclude": [...]} (EXCEPT).  Both are applied BEFORE load_table.
        let (allow, deny): (HashSet<String>, HashSet<String>) = if filter.is_empty() {
            (HashSet::new(), HashSet::new())
        } else {
            #[derive(serde::Deserialize, Default)]
            #[serde(default)]
            struct Filter {
                include: HashSet<String>,
                exclude: HashSet<String>,
            }
            let flt: Filter = serde_json::from_str(&filter)
                .map_err(|e| (format!("lakehouse import: invalid filter JSON: {e}"), 0))?;
            (flt.include, flt.exclude)
        };

        let ns_levels: Vec<String> = ns
            .split('.')
            .filter(|s| !s.is_empty())
            .map(std::string::ToString::to_string)
            .collect();
        if ns_levels.is_empty() {
            return Err((
                "lakehouse import: remote_schema must not be empty".into(),
                0,
            ));
        }
        let ns_refs: Vec<&str> = ns_levels.iter().map(std::string::String::as_str).collect();

        let rest = crate::catalog::credential::authorizer(&token)
            .and_then(|auth| crate::catalog::rest::RestCatalog::new_scoped_with(&endpoint, auth))
            .map_err(|e| (format!("lakehouse import: {e}"), 0))?;

        // Resolve the catalog prefix exactly as the scan path does.  A
        // failed config fetch is NOT swallowed: without the prefix every
        // later request targets the wrong route and surfaces as a
        // misleading 404.
        // fetch_config installs the merged prefix itself.  A 404 on /v1/config
        // means the endpoint is not a REST catalog (HV00N), not a missing schema.
        rest.fetch_config(Some(warehouse.as_str())).map_err(|e| {
            let kind = match &e {
                crate::catalog::rest::RestError::NotFound(_) => 0,
                other => import_err_kind(other),
            };
            (format!("lakehouse import config: {e}"), kind)
        })?;

        let tables = rest.list_tables(&ns_refs).map_err(|e| {
            (
                format!("lakehouse import list_tables: {e}"),
                import_err_kind(&e),
            )
        })?;

        let names = import_names(&tables, &allow, &deny);
        let interrupt = read_interrupt.map(crate::storage::ReadInterrupt::Probe);
        load_import(&rest, &ns_refs, &names, concurrency, interrupt.as_ref())
    };

    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        Ok(Ok(payload)) => match CString::new(payload) {
            Ok(c) => c.into_raw(),
            Err(_) => fail("lakehouse import: interior NUL in table metadata".into()),
        },
        Ok(Err((msg, kind))) => {
            set_kind(kind);
            fail(msg)
        }
        Err(_) => {
            fail("lakehouse import: internal panic (reported through Rust panic hook)".into())
        }
    }
}

// Page tokens can be unique while table names repeat. Keep the first
// occurrence in listing order and never load a rejected name.
fn import_names<'a>(
    tables: &'a [String],
    allow: &HashSet<String>,
    deny: &HashSet<String>,
) -> Vec<&'a str> {
    let mut seen = HashSet::new();
    tables
        .iter()
        .map(String::as_str)
        .filter(|&name| {
            (allow.is_empty() || allow.contains(name)) && !deny.contains(name) && seen.insert(name)
        })
        .collect()
}

fn load_import(
    rest: &crate::catalog::rest::RestCatalog,
    namespace: &[&str],
    names: &[&str],
    concurrency: i32,
    interrupt: Option<&crate::storage::ReadInterrupt>,
) -> Result<Vec<u8>, (String, i32)> {
    use futures_util::stream::{self, StreamExt};
    let mut out = Vec::new();
    if names.is_empty() {
        return Ok(out);
    }
    let width = usize::try_from(concurrency)
        .unwrap_or(1)
        .clamp(1, crate::catalog_batch::MAX_CONCURRENCY);
    if interrupt.is_none() && (width == 1 || names.len() == 1) {
        for &name in names {
            append_import(&mut out, name, rest.load_table(namespace, name))?;
        }
        return Ok(out);
    }
    let _profile = crate::read_profile::Timer::new(|p| &mut p.catalog_ns);
    let http = crate::catalog::rest::RestCatalog::import_client()
        .map_err(|e| (format!("lakehouse import client: {e}"), 0))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| (format!("lakehouse import runtime: {e}"), 0))?;
    // Drain in listing order. Decode errors and unsupported types at an
    // earlier position win even if a later request fails first.
    let wave = async {
        let mut answers = stream::iter(
            names
                .iter()
                .map(|name| rest.load_table_async(&http, namespace, name)),
        )
        .buffered(width);
        for &name in names {
            let answer = answers.next().await.expect("one request per name");
            append_import(&mut out, name, answer)?;
        }
        Ok(out)
    };
    runtime
        .block_on(crate::storage::wait_for_read(interrupt, wave))
        .map_err(|e| (format!("lakehouse import: {e}"), 0))?
}

fn append_import(
    out: &mut Vec<u8>,
    tbl: &str,
    answer: Result<crate::catalog::types::LoadTableResult, crate::catalog::rest::RestError>,
) -> Result<(), (String, i32)> {
    let loaded = answer.map_err(|e| {
        // A 404 here is a table that vanished after listTables, not a
        // missing schema: report it as a generic import failure.
        let kind = match &e {
            crate::catalog::rest::RestError::NotFound(_) => 0,
            other => import_err_kind(other),
        };
        (format!("lakehouse import load_table({tbl}): {e}"), kind)
    })?;
    // loadTable returns metadata inline (REST spec); a missing
    // schema would silently drop the table from the import.
    let Some(schema) = loaded.metadata.as_ref().and_then(|m| m.current_schema()) else {
        return Err((
            format!("lakehouse import load_table({tbl}): response carried no current schema"),
            0,
        ));
    };
    if !out.is_empty() {
        out.push(0x1e);
    }
    out.extend_from_slice(tbl.as_bytes());
    for f in &schema.fields {
        let ty = iceberg_type_to_pg_sql(&f.r#type).map_err(|t| {
                    (
                        format!(
                            "lakehouse import: table \"{tbl}\" column \"{}\" has unsupported Iceberg type {t} (nested/variant types are not readable yet)",
                            f.name
                        ),
                        0,
                    )
                })?;
        out.push(0x1f);
        out.extend_from_slice(f.name.as_bytes());
        out.push(0x1f);
        out.extend_from_slice(ty.as_bytes());
        out.push(0x1f);
        out.push(if f.required { b'1' } else { b'0' });
    }
    Ok(())
}

fn import_err_kind(e: &crate::catalog::rest::RestError) -> i32 {
    use crate::catalog::rest::RestError;
    match e {
        RestError::NotFound(_) => PG_DATALAKE_IMPORT_ERR_NOT_FOUND,
        RestError::Denied(_) => PG_DATALAKE_IMPORT_ERR_DENIED,
        _ => 0,
    }
}

/// Free a string returned by `pg_datalake_list_namespace_tables_with_options`.
///
/// # Safety
/// `ptr` must be NULL or a pointer returned by
/// `pg_datalake_list_namespace_tables_with_options`, freed exactly once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_import_result_free(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { CString::from_raw(ptr) });
    }
}

/// Does the remote Iceberg table exist for writing?  Returns 1 when the
/// catalog serves it, 0 when the catalog answers "not found" (the only
/// legitimate "nothing to overwrite" for a TRUNCATE of a ledger-only table),
/// and -1 on any other error (message in `err_buf`).
///
/// # Safety
/// All non-null string pointers must be valid NUL-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_write_table_exists(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let cstr = |p: *const c_char| -> String {
            if p.is_null() {
                String::new()
            } else {
                unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
            }
        };
        let (endpoint, warehouse, token, ns, table) = (
            cstr(endpoint),
            cstr(warehouse),
            cstr(token),
            cstr(namespace),
            cstr(table),
        );
        let ns_levels: Vec<String> = ns
            .split('.')
            .filter(|s| !s.is_empty())
            .map(std::string::ToString::to_string)
            .collect();
        let ns_refs: Vec<&str> = ns_levels.iter().map(std::string::String::as_str).collect();
        let rest = crate::catalog::credential::authorizer(&token)
            .and_then(|auth| crate::catalog::rest::RestCatalog::with_authorizer(&endpoint, auth))
            .map_err(|e| e.to_string())?;
        rest.fetch_config((!warehouse.is_empty()).then_some(warehouse.as_str()))
            .map_err(|e| e.to_string())?;
        match rest.load_table(&ns_refs, &table) {
            Ok(_) => Ok(1),
            Err(crate::catalog::rest::RestError::NotFound(_)) => Ok(0),
            Err(e) => Err(e.to_string()),
        }
    }));
    let outcome = result.unwrap_or_else(|panic| {
        let msg = if let Some(s) = panic.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = panic.downcast_ref::<String>() {
            s.clone()
        } else {
            "unexpected panic in pgdatalake-core".to_string()
        };
        Err(msg)
    });
    match outcome {
        Ok(v) => v,
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            -1
        }
    }
}

/// Module 03, "adopt the published base": the snapshot a staged table that
/// has nothing of its own published may adopt — `main`'s head of the table.
/// One table load answers both questions a restore leaves open. Returns 0
/// and sets `*head_out` to the head snapshot id; 1 when the table has no
/// snapshot (`*head_out` is 0); 2 when `main`'s ancestry carries a snapshot
/// published from `ledger_id` that names a segment id above
/// `ledger_max_segment`, the highest that ledger has produced — a logical
/// dump carries the ledger identity and not the ledger, so a restored
/// database's segment ids start again under the same identity, and rule 1
/// would reconcile its next publish against that carrier: rotate the
/// identity first (spec 15 §4.3.1); -1 on any error (message in
/// `err_buf`). A NULL or empty `ledger_id` skips the carrier question (no
/// identity armed: extension ≤ 1.31).
///
/// # Safety
/// All non-null string pointers must be valid NUL-terminated C strings;
/// `head_out`, when not NULL, must point to writable memory.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pg_datalake_write_adoptable_head(
    endpoint: *const c_char,
    warehouse: *const c_char,
    token: *const c_char,
    namespace: *const c_char,
    table: *const c_char,
    ledger_id: *const c_char,
    ledger_max_segment: i64,
    head_out: *mut i64,
    err_buf: *mut c_char,
    err_len: usize,
) -> i32 {
    if !head_out.is_null() {
        unsafe { *head_out = 0 };
    }
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<i32, String> {
            let cstr = |p: *const c_char| -> String {
                if p.is_null() {
                    String::new()
                } else {
                    unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
                }
            };
            let (endpoint, warehouse, token, ns, table, ledger) = (
                cstr(endpoint),
                cstr(warehouse),
                cstr(token),
                cstr(namespace),
                cstr(table),
                cstr(ledger_id),
            );
            let ns_levels: Vec<String> = ns
                .split('.')
                .filter(|s| !s.is_empty())
                .map(std::string::ToString::to_string)
                .collect();
            let ns_refs: Vec<&str> = ns_levels.iter().map(std::string::String::as_str).collect();
            let rest = crate::catalog::credential::authorizer(&token)
                .and_then(|auth| {
                    crate::catalog::rest::RestCatalog::with_authorizer(&endpoint, auth)
                })
                .map_err(|e| e.to_string())?;
            rest.fetch_config((!warehouse.is_empty()).then_some(warehouse.as_str()))
                .map_err(|e| e.to_string())?;
            let loaded = rest
                .load_table(&ns_refs, &table)
                .map_err(|e| e.to_string())?;
            let Some(md) = loaded.metadata.as_ref() else {
                return Ok(1);
            };
            let head = md.write_head()?.unwrap_or(0);
            if !ledger.is_empty()
                && crate::catalog::publication::carriers_ahead(md, &ledger, ledger_max_segment) > 0
            {
                return Ok(2);
            }
            if head == 0 {
                return Ok(1);
            }
            if !head_out.is_null() {
                unsafe { *head_out = head };
            }
            Ok(0)
        }));
    let outcome = result.unwrap_or_else(|panic| {
        let msg = if let Some(s) = panic.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = panic.downcast_ref::<String>() {
            s.clone()
        } else {
            "unexpected panic in pgdatalake-core".to_string()
        };
        Err(msg)
    });
    match outcome {
        Ok(v) => v,
        Err(e) => {
            unsafe { set_err(err_buf, err_len, &e) };
            -1
        }
    }
}

/// Free a commit result string.
///
/// # Safety
/// `ptr` must be NULL or a pointer returned by `pg_datalake_write_commit`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_commit_result_free(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { std::ffi::CString::from_raw(ptr) });
    }
}

/// Free a write session WITHOUT committing (abort semantics: staged
/// unflushed rows are dropped; flushed files are orphans cleaned by
/// orphan GC per doc 07 §2 ABORT).
///
/// # Safety
/// `ws` must be NULL or a live handle from `pg_datalake_write_new`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_write_free(ws: *mut WriteSession) {
    contained("write free", (), || {
        if !ws.is_null() {
            drop(unsafe { Box::from_raw(ws) });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    // All admitted pair counts fit exactly in float8: compare them bit for bit.
    fn filtered_join_checks_both_selectors_and_ordered_keys() {
        let row = |first, second, selector| PgDatalakeFilteredKey {
            first,
            second,
            selector,
        };
        let left = [row(-1, 2, -7), row(-1, 2, -7), row(-1, 2, 4)];
        let right = [
            row(-1, 2, 4),
            row(-1, 2, 4),
            row(-1, 2, 4),
            row(-1, 2, -7),
            row(2, -1, 4),
        ];
        // SAFETY: both arrays remain live and immutable throughout the calls.
        let pairs = |l, r, value| unsafe {
            pg_datalake_shadow_filtered_join(left.as_ptr(), l, -7, right.as_ptr(), r, value)
        };
        assert_eq!(pairs(3, 5, 4).to_bits(), 6.0_f64.to_bits());
        assert_eq!(pairs(3, 5, 0).to_bits(), 0.0_f64.to_bits());
        assert_eq!(pairs(0, 5, 4).to_bits(), 0.0_f64.to_bits());
        assert_eq!(pairs(3, 0, 4).to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    // The maximum pair count is 2^30, which float8 holds exactly.
    fn filtered_join_refuses_invalid_inputs_and_excess_candidates() {
        let limit = PG_DATALAKE_FILTERED_LIMIT;
        let mut rows: Vec<_> = (0..=limit)
            .map(|_| PgDatalakeFilteredKey {
                first: 1,
                second: 2,
                selector: 3,
            })
            .collect();
        let p = rows.as_ptr();
        // SAFETY: invalid pointers must be refused, all admitted spans are live.
        let pairs = |a, n, b, m| unsafe { pg_datalake_shadow_filtered_join(a, n, 3, b, m, 3) };
        assert!(pairs(std::ptr::null(), 0, p, 1) < 0.0);
        assert!(pairs(p, 1, std::ptr::null(), 0) < 0.0);
        assert!(pairs(p.wrapping_byte_add(1), 1, p, 1) < 0.0);
        assert!(pairs(p, limit + 1, p, 1) < 0.0);
        assert!(pairs(p, 1, p, limit + 1) < 0.0);
        assert_eq!(
            pairs(p, limit, p, limit).to_bits(),
            1_073_741_824.0_f64.to_bits()
        );
        for (i, row) in rows.iter_mut().enumerate() {
            row.first = i64::try_from(i).unwrap();
        }
        let p = rows.as_ptr();
        assert!(pairs(p, 10_001, p, 10_001) < 0.0);
    }

    /// The 513th file of a snapshot is refused, by naming each setting that can
    /// help, and the 4,097th of a publication.
    #[test]
    fn a_publication_stops_at_its_file_limits() {
        assert_eq!(admit_file(256, 511, 511), Ok(()));
        let refused = admit_file(256, 512, 512).unwrap_err();
        for part in [
            "target_file_size",
            "parquet_row_group_rows",
            "parquet_row_group_size",
            "more than 512 data files",
        ] {
            assert!(refused.contains(part), "{part}");
        }
        assert_eq!(admit_file(256, 0, 4095), Ok(()));
        assert!(admit_file(256, 0, 4096).is_err());
    }

    /// A host probe that never asks to stop.
    pub(super) extern "C" fn keep_reading() -> bool {
        false
    }

    /// Opens a task as the PostgreSQL scan opens its first file: through the
    /// tiled export, with a probe and no read-ahead.
    pub(super) fn open_as_scan(
        session: *mut ScanSession,
        task: u64,
        projection: &CStr,
        err: &mut [c_char],
    ) -> *mut RowsHandle {
        // SAFETY: the caller owns the live session; the buffers are borrowed.
        unsafe {
            pg_datalake_rows_open_tiled(
                session,
                task,
                projection.as_ptr(),
                Some(keep_reading),
                1,
                err.as_mut_ptr(),
                err.len(),
            )
        }
    }

    fn publish_text(ws: *mut WriteSession, segment: &CStr, err: &mut [c_char]) -> bool {
        let bytes = segment.to_bytes();
        // SAFETY: the caller owns the live session; the buffers are borrowed.
        unsafe {
            pg_datalake_publish_segment_bytes(
                ws,
                bytes.as_ptr(),
                bytes.len(),
                256,
                err.as_mut_ptr(),
                err.len(),
            )
        }
    }

    #[test]
    fn projected_types_need_only_a_unique_schema_field() {
        let schema = serde_json::from_str(
            r#"{"type":"struct","schema-id":7,"fields":[
                {"id":1,"name":"k","required":false,"type":"long"},
                {"id":2,"name":"v","required":false,"type":"decimal(15, 2)"},
                {"id":3,"name":"k","required":true,"type":"int"},
                {"id":4,"name":"i","required":false,"type":"int"}]}"#,
        )
        .unwrap();
        assert_eq!(
            projected_types(&schema, &["i", "v"]),
            Some(vec![(1, 0, 0), (11, 15, 2)])
        );
        for missing in ["k", "V", "missing"] {
            assert_eq!(projected_types(&schema, &["v", missing]), None);
        }
    }

    #[test]
    fn schema_import_filters_unique_names_in_listing_order() {
        let tables = ["b", "a", "b", "c", "A"].map(str::to_string);
        let include = ["a", "A", "b"].map(str::to_string).into_iter().collect();
        let exclude = ["a".to_string()].into_iter().collect();
        assert_eq!(super::import_names(&tables, &include, &exclude), ["b", "A"]);
        assert_eq!(
            super::import_names(&tables, &super::HashSet::new(), &super::HashSet::new()),
            ["b", "a", "c", "A"]
        );
    }

    #[test]
    fn worker_import_rejects_bare_and_partial_plans_before_io() {
        let (read, requests) = crate::read_task_tests::scan_helpers::ffi_fixture(false, None);
        let initial = requests();
        let mut leader = ScanSession::from_read_plan(read);
        let mut error = [0; 256];
        // SAFETY: live leader, writable buffer, and a single free after copying.
        let record: serde_json::Value = unsafe {
            let json =
                pg_datalake_scan_export_plan(&raw mut leader, error.as_mut_ptr(), error.len());
            assert!(!json.is_null());
            let copy = borrow_string(json);
            pg_datalake_import_result_free(json);
            serde_json::from_str(&copy).unwrap()
        };
        let fields = record["preferences"].as_object().unwrap();
        assert_eq!(fields.len(), 8);
        let partial = fields.keys().map(|field| {
            let mut changed = record.clone();
            changed["preferences"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            changed
        });
        // With only a root URI, read reconstruction rejects the export.
        // Hold the invalid read constant to check which validation runs first.
        let mut invalid_read = record.clone();
        invalid_read["read"]["root_uri"] = serde_json::json!("s3://worker-fixture/table");
        invalid_read["read"]["field_mode"] = serde_json::Value::Null;
        let mut both_invalid = invalid_read.clone();
        assert!(both_invalid["preferences"]
            .as_object_mut()
            .unwrap()
            .remove("decode_batch_rows")
            .is_some());
        let order = [
            (both_invalid, Some("incomplete worker read preferences")),
            (
                invalid_read,
                Some("plan import: the exported scope is incomplete"),
            ),
        ];
        let incompatible = std::iter::once(record["read"].clone())
            .chain(partial)
            .map(|candidate| (candidate, None));
        for (candidate, expected) in incompatible.chain(order) {
            let wire = CString::new(serde_json::to_vec(&candidate).unwrap()).unwrap();
            error.fill(0);
            // SAFETY: valid live C string, absent credentials and writable
            // diagnostics. A successful import must be freed even on failure.
            let imported = unsafe {
                pg_datalake_scan_import_plan(
                    wire.as_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            if !imported.is_null() {
                // SAFETY: the unexpected live session is exclusively owned.
                unsafe { pg_datalake_scan_free(imported) };
                panic!("incomplete worker plan accepted");
            }
            assert_ne!(error[0], 0);
            if let Some(expected) = expected {
                // SAFETY: set_err terminates the message in the live buffer.
                let message = unsafe { borrow_string(error.as_ptr()) };
                assert!(
                    message.starts_with(expected),
                    "expected {expected}, got {message}"
                );
            }
            assert_eq!(requests(), initial);
        }
    }

    #[test]
    fn worker_import_keeps_the_leader_physical_preferences() {
        let (read, requests) = crate::read_task_tests::scan_helpers::ffi_fixture(false, None);
        let initial = requests();
        let mut leader = ScanSession::from_read_plan(read);
        leader.preferences = ReadPreferences {
            window_growth: Some(ReadWindowGrowth::Bulk),
            decode_batch_rows: DecodeBatchRows::new(8192),
            coalescing: Some(false),
            parallel_small_ranges: Some(true),
            range_prefetch_concurrency: Some(3),
            group_gap_bytes: Some(0),
            whole_group_threshold_bps: Some(9300),
        };
        let mut error = [0; 256];
        // SAFETY: live session and error buffer. The export remains valid until
        // import returns. Worker credentials are intentionally absent.
        let worker = unsafe {
            let json =
                pg_datalake_scan_export_plan(&raw mut leader, error.as_mut_ptr(), error.len());
            assert!(!json.is_null());
            let imported = pg_datalake_scan_import_plan(
                json,
                std::ptr::null(),
                std::ptr::null(),
                error.as_mut_ptr(),
                error.len(),
            );
            pg_datalake_import_result_free(json);
            assert!(!imported.is_null());
            let preferences = (*imported).preferences;
            pg_datalake_scan_free(imported);
            preferences
        };
        assert_eq!(requests(), initial);
        assert_eq!(worker, leader.preferences);
        assert_eq!(worker.resolve(false).window_growth, ReadWindowGrowth::Off);
    }

    #[test]
    fn read_window_growth_abi_codes() {
        assert_eq!(
            read_window_growth_mode(pg_datalake_core_read_window_growth_default()),
            ReadWindowGrowth::default()
        );
        assert_eq!(read_window_growth_mode(0), ReadWindowGrowth::Off);
        assert_eq!(read_window_growth_mode(1), ReadWindowGrowth::On);
        assert_eq!(read_window_growth_mode(2), ReadWindowGrowth::Auto);
        assert_eq!(read_window_growth_mode(3), ReadWindowGrowth::Budgeted);
        assert_eq!(read_window_growth_mode(4), ReadWindowGrowth::Bulk);
        for unknown in [-1, 5, i32::MAX] {
            assert_eq!(read_window_growth_mode(unknown), ReadWindowGrowth::Off);
        }
    }

    /// The exported version ABI keeps its documented format (M0 anchor).
    #[test]
    fn version_abi_format_stable() {
        let v = unsafe { CStr::from_ptr(pg_datalake_core_version()) };
        assert!(v.to_string_lossy().starts_with("pgdatalake-core "), "{v:?}");
    }

    /// A mock catalog that answers `requests` config and loadTable requests
    /// with the metadata at `md_path`. Returns its address.
    fn serve_config_and_load_table(md_path: std::path::PathBuf, requests: usize) -> String {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        std::thread::spawn(move || {
            for _ in 0..requests {
                let Some(req) = server.recv().ok() else {
                    break;
                };
                let is_config = req.url().contains("/v1/config");
                let body = if is_config {
                    r#"{"defaults": {"prefix": "pfx"}, "overrides": {}}"#.to_string()
                } else {
                    format!(
                        r#"{{"metadata-location": "file://{}", "config": {{}}}}"#,
                        md_path.display()
                    )
                };
                let resp = tiny_http::Response::from_string(body).with_header(
                    tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                        .unwrap(),
                );
                let _ = req.respond(resp);
            }
        });
        addr
    }

    /// The data file of the roundtrip fixture (ids 1, 2, 3) and a position
    /// delete file that removes absolute position 1.
    fn write_roundtrip_data_and_position_delete(dir: &tempfile::TempDir) {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        std::fs::create_dir_all(dir.path().join("table").join("data")).unwrap();

        let schema = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let f =
            std::fs::File::create(dir.path().join("table").join("data").join("a.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let del_schema = ArrowSchema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]);
        let del_batch = RecordBatch::try_new(
            Arc::new(del_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec![format!(
                    "file://{}/table/data/a.parquet",
                    dir.path().display()
                )])),
                Arc::new(Int64Array::from(vec![1i64])),
            ],
        )
        .unwrap();
        let df = std::fs::File::create(
            dir.path()
                .join("table")
                .join("data")
                .join("del-pos.parquet"),
        )
        .unwrap();
        let mut dw = parquet::arrow::ArrowWriter::try_new(df, del_batch.schema(), None).unwrap();
        dw.write(&del_batch).unwrap();
        dw.close().unwrap();
    }

    /// The manifest of the roundtrip fixture's data file: one ADDED entry.
    fn write_roundtrip_data_manifest(dir: &tempfile::TempDir) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1));
        entry.put("snapshot_id", Value::Long(42));
        entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(1))));
        entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(1))),
        );
        let data_file = Value::Record(vec![
            ("content".into(), Value::Int(0)),
            (
                "file_path".into(),
                Value::String(format!(
                    "file://{}/table/data/a.parquet",
                    dir.path().display()
                )),
            ),
            ("file_format".into(), Value::String("parquet".into())),
            ("partition".into(), Value::Union(0, Box::new(Value::Null))),
            ("record_count".into(), Value::Long(77)),
            ("file_size_in_bytes".into(), Value::Long(4096)),
            // real column stats: id (field 1) spans [1, 3] — needed for the
            // predicate-pruning assertion below (bounds must be present or
            // pruning conservatively keeps the file)
            (
                "column_sizes".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "null_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Bytes(1i64.to_le_bytes().to_vec())),
                    ])])),
                ),
            ),
            (
                "upper_bounds".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Bytes(3i64.to_le_bytes().to_vec())),
                    ])])),
                ),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]);
        entry.put("data_file", data_file);
        writer.append(entry).unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("mn1.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The manifest of the roundtrip fixture's position-delete file.
    fn write_roundtrip_delete_manifest(dir: &tempfile::TempDir) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut del_writer = Writer::new(&schema, Vec::new());
        let mut del_entry = Record::new(&schema).unwrap();
        del_entry.put("status", Value::Int(1));
        del_entry.put("snapshot_id", Value::Long(42));
        del_entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(2))));
        del_entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(2))),
        );
        let del_data_file = Value::Record(vec![
            ("content".into(), Value::Int(1)),
            (
                "file_path".into(),
                Value::String(format!(
                    "file://{}/table/data/del-pos.parquet",
                    dir.path().display()
                )),
            ),
            ("file_format".into(), Value::String("parquet".into())),
            ("partition".into(), Value::Union(0, Box::new(Value::Null))),
            ("record_count".into(), Value::Long(1)),
            ("file_size_in_bytes".into(), Value::Long(4096)),
            (
                "column_sizes".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "null_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "upper_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]);
        del_entry.put("data_file", del_data_file);
        del_writer.append(del_entry).unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("mn2.avro"),
            del_writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The manifest list of the roundtrip fixture: both manifests.
    fn write_roundtrip_manifest_list(dir: &tempfile::TempDir) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        // empty manifest list
        let lschema = AvroSchema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let lwriter = Writer::new(&lschema, Vec::new());
        let _ = lwriter; // empty writer serializes a zero-row avro on into_inner
        std::fs::write(
            dir.path()
                .join("table")
                .join("metadata")
                .join("mn-list.avro"),
            lwriter.into_inner().unwrap(),
        )
        .unwrap();

        // hmm: empty list loses the added file — use a list WITH the entry instead
        let mut lwriter = Writer::new(&lschema, Vec::new());
        let mut mrec = Record::new(&lschema).unwrap();
        mrec.put(
            "manifest_path",
            format!("file://{}/table/metadata/mn1.avro", dir.path().display()),
        );
        mrec.put("manifest_length", 100i64);
        mrec.put("partition_spec_id", 0i32);
        mrec.put("added_snapshot_id", 42i64);
        mrec.put("added_files_count", Some(1i64));
        mrec.put("existing_files_count", Some(0i64));
        mrec.put("deleted_files_count", Some(0i64));
        mrec.put("added_rows_count", Some(77i64));
        mrec.put("existing_rows_count", Some(0i64));
        mrec.put("deleted_rows_count", Some(0i64));
        mrec.put("partitions", None::<Value>);
        mrec.put("key_metadata", None::<Value>);
        mrec.put("sequence_number", Some(1i64));
        mrec.put("min_sequence_number", Some(1i64));
        lwriter.append(mrec).unwrap();
        let mut mrec2 = Record::new(&lschema).unwrap();
        mrec2.put(
            "manifest_path",
            format!("file://{}/table/metadata/mn2.avro", dir.path().display()),
        );
        mrec2.put("manifest_length", 100i64);
        mrec2.put("partition_spec_id", 0i32);
        mrec2.put("added_snapshot_id", 42i64);
        mrec2.put("added_files_count", Some(1i64));
        mrec2.put("existing_files_count", Some(0i64));
        mrec2.put("deleted_files_count", Some(0i64));
        mrec2.put("added_rows_count", Some(1i64));
        mrec2.put("existing_rows_count", Some(0i64));
        mrec2.put("deleted_rows_count", Some(0i64));
        mrec2.put("partitions", None::<Value>);
        mrec2.put("key_metadata", None::<Value>);
        mrec2.put("sequence_number", Some(2i64));
        mrec2.put("min_sequence_number", Some(2i64));
        lwriter.append(mrec2).unwrap();
        std::fs::write(
            dir.path()
                .join("table")
                .join("metadata")
                .join("mn-list.avro"),
            lwriter.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The table metadata of the roundtrip fixture: snapshot 42 is current.
    fn write_roundtrip_table_metadata(dir: &tempfile::TempDir) {
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}/table",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "file://{}/table/metadata/mn-list.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42}}"#,
            dir.path().display(),
            dir.path().display(),
        );
        std::fs::write(
            dir.path().join("metadata").join("00000-x.metadata.json"),
            metadata_json,
        )
        .unwrap();
    }

    /// Reading task 0 of the roundtrip fixture skips the row the position
    /// delete names.
    fn assert_position_delete_removes_id_2(session: *mut ScanSession) {
        let mut err = [0 as c_char; 1024];
        let proj = CString::new(r#"["id"]"#).unwrap();
        let rows = open_as_scan(session, 0, &proj, &mut err);
        assert!(!rows.is_null(), "rows_open: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        let mut ids = Vec::new();
        let mut next_err = [0i8; 1024];
        while unsafe { pg_datalake_rows_next(rows, next_err.as_mut_ptr().cast(), 1024) } == 0 {
            let v = unsafe { pg_datalake_rows_col_text(rows, 0) };
            assert!(!v.is_null());
            ids.push(unsafe { CStr::from_ptr(v) }.to_string_lossy().into_owned());
        }
        unsafe { pg_datalake_rows_close(rows) };
        assert_eq!(ids, vec!["1", "3"], "position delete removed id=2");
    }

    /// The scan opens of the roundtrip fixture under a predicate, under a
    /// snapshot selector that matches and one that does not, and against an
    /// unreachable endpoint.
    fn assert_roundtrip_scan_variants(
        endpoint: &CStr,
        warehouse: &CStr,
        token: &CStr,
        namespace: &CStr,
        table: &CStr,
    ) {
        let mut err = [0 as c_char; 1024];
        // predicate JSON prunes at plan time: id > 100 drops the only file
        // (bounds 1..3) -> zero tasks, no error
        let pred = CString::new(r#"{"op":"gt","field":"id","value":100}"#).unwrap();
        let sel_ok = CString::new(r#"{"kind":"id","value":42}"#).unwrap();
        let pruned = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                pred.as_ptr(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!pruned.is_null(), "pruned error: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        assert_eq!(unsafe { pg_datalake_scan_task_count(pruned) }, 0);
        unsafe {
            pg_datalake_scan_free(pruned);
            pg_datalake_scan_free(std::ptr::null_mut()); // no-op
        }

        // slice 19: a snapshot selector JSON pins the scan (id form), and a
        // selector matching no snapshot is a NULL + error message
        let pinned = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                sel_ok.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!pinned.is_null(), "pinned error: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        assert_eq!(unsafe { pg_datalake_scan_task_count(pinned) }, 1);
        unsafe {
            pg_datalake_scan_free(pinned);
        }

        let sel_bad = CString::new(r#"{"kind":"id","value":999}"#).unwrap();
        let unpinned = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                sel_bad.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(unpinned.is_null());
        let msg = unsafe { CStr::from_ptr(err.as_ptr()).to_string_lossy() };
        assert!(msg.contains("matches no snapshot"), "{msg}");

        // failure path: unreachable endpoint -> NULL + populated err buffer
        let bad = CString::new("http://127.0.0.1:9").unwrap();
        let session = unsafe {
            pg_datalake_scan_new(
                bad.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(session.is_null());
        let msg = unsafe { CStr::from_ptr(err.as_ptr()).to_string_lossy() };
        assert!(!msg.is_empty(), "error buffer populated");
    }

    /// End-to-end FFI test over an in-process mock catalog + local store:
    /// `scan_new` -> task accessors -> free (RULES §4 panic-free boundary).
    #[test]
    fn ffi_scan_roundtrip_with_mock_catalog() {
        // The mock's manifest declares a placeholder file size, which the HEAD
        // used to correct. The manifest-length open, the default (spec 23 §5),
        // refuses it, so the scans here send the HEAD.
        let _head = crate::read_parallel::test_skip_file_head(false);

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        // slice 20: real data parquet (3 rows) + a position-delete parquet
        // removing absolute position 1 (id=2)
        write_roundtrip_data_and_position_delete(&dir);

        // manifest with one ADDED file
        write_roundtrip_data_manifest(&dir);

        // slice 20: a second manifest holding the position-delete file
        // (content = 1) — it must NOT become a scan task
        write_roundtrip_delete_manifest(&dir);

        write_roundtrip_manifest_list(&dir);

        write_roundtrip_table_metadata(&dir);

        // mock catalog serving config + loadTable
        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        // serve config + loadTable pairs; enough for the session
        // variants in this test (plain + predicate + selector + failure
        // paths)
        let addr = serve_config_and_load_table(md_path, 8);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let token = CString::new("").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let mut err = [0 as c_char; 1024];

        let session = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!session.is_null(), "error: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        assert_eq!(unsafe { pg_datalake_scan_task_count(session) }, 1);
        let file = unsafe { pg_datalake_scan_task_file(session, 0) };
        assert!(!file.is_null());
        let f = unsafe { CStr::from_ptr(file) };
        assert!(f.to_string_lossy().ends_with("a.parquet"));
        assert_eq!(unsafe { pg_datalake_scan_task_rows(session, 0) }, 77);
        // P0b4: delete files are routed OUT of tasks — has_deletes must
        // reflect their presence so the count elision can decline.
        assert!(
            unsafe { pg_datalake_scan_has_deletes(session) },
            "fixture carries 1 pos-delete + 1 eq-delete file"
        );
        assert_eq!(unsafe { pg_datalake_scan_task_rows(session, 99) }, 0);

        // slice 20: rows_open applies the position deletes — the delete
        // manifest entry is NOT a task (count stayed 1) and reading task 0
        // skips absolute position 1 (id=2)
        assert_position_delete_removes_id_2(session);
        unsafe {
            pg_datalake_scan_free(session);
        }

        assert_roundtrip_scan_variants(&endpoint, &warehouse, &token, &namespace, &table);
    }
    /// TDD anchor (M2 slice 27b-i): the FFI WRITE path end-to-end against
    /// the mock catalog — `write_new` -> push rows -> `write_commit` (mock
    /// captures the commitTable body: requirements pin the base, updates
    /// carry the `AddSnapshot` + `SetSnapshotRef`) -> the captured snapshot is
    /// merged into the on-disk metadata -> `pg_datalake_scan_new` reads OUR
    /// A write session over a `file://` store behind a mock catalog that
    /// answers the open (config, loadTable) and nothing else: the session
    /// tests below push, roll and discard without committing.
    pub(super) fn open_session_for_session_tests(
        dir: &std::path::Path,
        fields_json: &str,
        schema_json: &str,
    ) -> *mut WriteSession {
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.join("table").join("data")).unwrap();
        std::fs::create_dir_all(dir.join("metadata")).unwrap();
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "file://{}/table",
                "last-sequence-number": 0,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [{fields_json}]}}],
                "current-schema-id": 0}}"#,
            dir.display()
        );
        let md_path = dir.join("metadata").join("00000-x.metadata.json");
        std::fs::write(&md_path, &metadata_json).unwrap();
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let md_path_srv = md_path.clone();
        std::thread::spawn(move || {
            // config, then loadTable
            for _ in 0..2 {
                let Some(req) = server.recv().ok() else {
                    break;
                };
                let url = req.url().to_string();
                let body = if url.contains("/v1/config") {
                    r#"{"defaults": {"prefix": "pfx"}, "overrides": {}}"#.to_string()
                } else {
                    format!(
                        r#"{{"metadata-location": "file://{}", "config": {{}}}}"#,
                        md_path_srv.display()
                    )
                };
                let _ = req.respond(tiny_http::Response::from_string(body));
            }
        });
        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let schema_json = CString::new(schema_json).unwrap();
        let mut err = [0 as c_char; 1024];
        let ws = unsafe {
            pg_datalake_write_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                schema_json.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
                std::ptr::null_mut(),
            )
        };
        assert!(!ws.is_null(), "open: {}", {
            unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
                .to_string_lossy()
                .into_owned()
        });
        ws
    }

    fn session_test_err(err: &[c_char]) -> String {
        unsafe { std::ffi::CStr::from_ptr(err.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    }

    /// The write open and the managed CREATE refuse a malformed column list
    /// with these texts and class 0, before any catalog request.
    #[test]
    fn write_open_and_create_refuse_a_malformed_column_list() {
        let cases = [
            (
                "",
                "write path: bad schema_json: EOF while parsing a value at line 1 column 0",
                "write path: schema_json is not an array",
            ),
            (
                "{}",
                "write path: schema_json is not an array",
                "write path: schema_json is not an array",
            ),
            (
                r#"[{"name":"a","type":"int"},{"name":"b"}]"#,
                "write path: schema entries need name+type",
                "write path: schema entries need name+type",
            ),
            (
                r#"[{"name":1,"type":"int"}]"#,
                "write path: schema entries need name+type strings",
                "write path: schema entries need name+type strings",
            ),
            (
                r#"[{"name":"a","type":"nope"}]"#,
                r#"write path: bad type "nope": unrecognized iceberg type: "nope""#,
                r#"write path: bad type "nope": unrecognized iceberg type: "nope""#,
            ),
        ];
        let null = std::ptr::null();
        for (schema_json, write_text, create_text) in cases {
            let schema_json = CString::new(schema_json).unwrap();
            let mut err = [0 as c_char; 1024];
            let mut kind = 7;
            let ws = unsafe {
                pg_datalake_write_new(
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    schema_json.as_ptr(),
                    err.as_mut_ptr(),
                    err.len(),
                    &raw mut kind,
                )
            };
            assert!(ws.is_null());
            assert_eq!((session_test_err(&err).as_str(), kind), (write_text, 0));

            let mut err = [0 as c_char; 1024];
            let mut kind = 7;
            let location = unsafe {
                pg_datalake_create_table(
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    schema_json.as_ptr(),
                    err.as_mut_ptr(),
                    err.len(),
                    &raw mut kind,
                )
            };
            assert!(location.is_null());
            assert_eq!((session_test_err(&err).as_str(), kind), (create_text, 0));
        }
    }

    /// A bound scan open without a warehouse or a catalog prefix is refused
    /// before the binding is read.
    #[test]
    fn bound_scan_open_requires_warehouse_and_catalog_prefix() {
        let null = std::ptr::null();
        for (warehouse, catalog_prefix) in [(c"", c"enrolled".as_ptr()), (c"smoke", null)] {
            let binding = PgDatalakeReadBinding {
                expected_table_uuid: null,
                storage_root: null,
                catalog_prefix,
                s3_region: null,
            };
            let mut status = PgDatalakeReadStatus::ReadOk;
            let mut err = [0 as c_char; 1024];
            let session = unsafe {
                pg_datalake_scan_new_guarded_interruptible(
                    null,
                    warehouse.as_ptr(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    &raw const binding,
                    null.cast(),
                    None,
                    &raw mut status,
                    err.as_mut_ptr(),
                    err.len(),
                )
            };
            assert!(session.is_null());
            assert_eq!(
                (session_test_err(&err).as_str(), status),
                (
                    "bound reads require warehouse and catalog prefix options",
                    PgDatalakeReadStatus::ReadUnsupported
                )
            );
        }
    }

    /// Module 05c: the id-carrying push flushes at every subtransaction-id
    /// change (a file never mixes ids), tags each file with its id, and the
    /// discard drops the files and the buffer of every id `>= from`, leaving
    /// the others; the pending count follows.
    #[test]
    fn ffi_write_push_sub_flushes_at_id_change_and_discards_by_id() {
        let dir = tempfile::tempdir().unwrap();
        let ws = open_session_for_session_tests(
            dir.path(),
            r#"{"id": 1, "name": "id", "required": false, "type": "long"},
               {"id": 2, "name": "label", "required": false, "type": "string"}"#,
            r#"[{"name": "id", "type": "long"}, {"name": "label", "type": "string"}]"#,
        );
        let mut err = [0 as c_char; 1024];
        // a target no test row reaches: only id changes flush
        unsafe { &mut *ws }.writer.policy.set_target(1 << 20);
        let mut push = |subid: u32, label: &str| {
            let row = CString::new(format!(r#"[{subid},"{label}"]"#)).unwrap();
            assert!(
                unsafe {
                    pg_datalake_write_push_sub(ws, row.as_ptr(), subid, err.as_mut_ptr(), err.len())
                },
                "{}",
                session_test_err(&err)
            );
        };
        push(1, "top-a");
        push(2, "savepoint");
        push(1, "top-b");
        assert_eq!(unsafe { pg_datalake_write_pending_rows(ws) }, 3);
        // every id change flushed: a file for top-a (id 1), a file for the
        // savepoint's row (id 2); the buffer holds top-b under id 1
        assert_eq!(session(ws).flushed.len(), 2);
        assert_eq!(session(ws).flushed_subids[0], 1);
        assert_eq!(session(ws).flushed_subids[1], 2);
        assert_eq!(session(ws).buffer_subid, 1);
        assert_eq!(session(ws).writer.num_rows(), 1);
        let notices = unsafe { &mut (*ws).notices };
        notices.unfiltered(vec!["id".into()], 1);
        notices.unfiltered(vec!["id".into(), "label".into()], 2);

        // aborting the savepoint (id 2): its file goes, the rest stays
        assert_eq!(
            unsafe { pg_datalake_write_discard_from(ws, 2, err.as_mut_ptr(), err.len()) },
            1
        );
        // and so does what there was to say about it
        let notices = unsafe { &mut (*ws).notices };
        assert!(notices.next().unwrap().contains("column \"id\""));
        assert_eq!(notices.next(), None);
        assert_eq!(unsafe { pg_datalake_write_pending_rows(ws) }, 2);
        assert_eq!(session(ws).flushed.len(), 1);
        assert_eq!(session(ws).buffer_subid, 1);

        // a whole-top-level discard (id 1) empties the session
        assert_eq!(
            unsafe { pg_datalake_write_discard_from(ws, 1, err.as_mut_ptr(), err.len()) },
            2
        );
        assert_eq!(unsafe { pg_datalake_write_pending_rows(ws) }, 0);
        assert!(session(ws).flushed.is_empty());
        assert_eq!(session(ws).buffer_subid, 0);
        assert_eq!(
            unsafe { pg_datalake_write_pending_rows(std::ptr::null()) },
            0
        );
        unsafe { pg_datalake_write_free(ws) };
    }

    #[test]
    fn emission_cancelled_member_cannot_upload_a_partial_file() {
        extern "C" fn cancel() -> bool {
            true
        }
        let dir = tempfile::tempdir().unwrap();
        let ws = open_session_for_session_tests(
            dir.path(),
            r#"{"id": 1, "name": "id", "required": false, "type": "long"}"#,
            r#"[{"name": "id", "type": "long"}]"#,
        );
        let mut err = [0 as c_char; 1024];
        let policy = CString::new("{}").unwrap();
        assert!(unsafe {
            pg_datalake_write_set_policy(
                ws,
                policy.as_ptr(),
                Some(cancel),
                err.as_mut_ptr(),
                err.len(),
            )
        });
        let member = CString::new("[[1],[2]]").unwrap();
        assert!(!publish_text(ws, &member, &mut err));
        assert_eq!(unsafe { pg_datalake_write_pending_rows(ws) }, 0);
        unsafe { pg_datalake_write_free(ws) };
    }

    #[test]
    fn emission_geometry_is_independent_of_call_shape() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let mut expected = None;
        for shape in ["plain", "sub", "segments", "one-segment"] {
            let dir = tempfile::tempdir().unwrap();
            let ws = open_session_for_session_tests(
                dir.path(),
                r#"{"id": 1, "name": "id", "required": false, "type": "long"}"#,
                r#"[{"name": "id", "type": "long"}]"#,
            );
            let mut err = [0 as c_char; 1024];
            let rows: Vec<_> = (-100..100).map(|i| format!("[{i}]")).collect();
            for row in &rows {
                let r = CString::new(row.as_str()).unwrap();
                let seg = CString::new(format!("[{row}]")).unwrap();
                assert!(
                    unsafe {
                        match shape {
                            "plain" => {
                                pg_datalake_write_push(ws, r.as_ptr(), err.as_mut_ptr(), err.len())
                            }
                            "sub" => pg_datalake_write_push_sub(
                                ws,
                                r.as_ptr(),
                                3,
                                err.as_mut_ptr(),
                                err.len(),
                            ),
                            "segments" => publish_text(ws, &seg, &mut err),
                            _ => true,
                        }
                    },
                    "{}",
                    session_test_err(&err)
                );
            }
            if shape == "one-segment" {
                let seg = CString::new(format!("[{}]", rows.join(","))).unwrap();
                assert!(publish_text(ws, &seg, &mut err));
            }
            flush_writer_buffer(unsafe { &mut *ws }).unwrap();
            let files = &session(ws).flushed;
            assert_eq!(files.len(), 1, "{shape}");
            let file = &files[0];
            assert_eq!(file.record_count, 200);
            assert_eq!(file.lower_bounds[&1], (-100i64).to_le_bytes());
            assert_eq!(file.upper_bounds[&1], 99i64.to_le_bytes());
            assert_eq!(
                *expected.get_or_insert(file.file_size_in_bytes),
                file.file_size_in_bytes
            );
            let f = std::fs::File::open(file.file_path.strip_prefix("file://").unwrap()).unwrap();
            let reader = SerializedFileReader::new(f).unwrap();
            assert!(matches!(
                reader.metadata().row_group(0).column(0).compression(),
                parquet::basic::Compression::ZSTD(_)
            ));
            unsafe { pg_datalake_write_free(ws) };
        }
    }

    /// The session behind a live pointer, for the tests' field checks.
    fn session<'a>(ws: *mut WriteSession) -> &'a WriteSession {
        unsafe { &*ws }
    }

    /// A fresh `events` table in a new directory: no snapshot, sequence
    /// number 3, one optional long `id`. Returns the directory and the path
    /// of the metadata file.
    fn fresh_events_table() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("table").join("data")).unwrap();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "file://{}/table",
                "last-sequence-number": 3,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": false, "type": "long"}}]}}],
                "current-schema-id": 0}}"#,
            dir.path().display(),
        );
        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        std::fs::write(&md_path, &metadata_json).unwrap();
        (dir, md_path)
    }

    /// A mock catalog that answers `requests` requests: config, loadTable
    /// with the metadata at `md_path`, and a commitTable POST whose body it
    /// keeps. Returns its address and the kept body.
    fn serve_and_capture_commit(
        md_path: &std::path::Path,
        requests: usize,
    ) -> (String, std::sync::Arc<std::sync::Mutex<String>>) {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let md_capture = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let md_capture_t = std::sync::Arc::clone(&md_capture);
        let md_path_srv = md_path.to_path_buf();
        std::thread::spawn(move || {
            for _ in 0..requests {
                let Some(mut req) = server.recv().ok() else {
                    break;
                };
                let url = req.url().to_string();
                let body = if url.contains("/v1/config") {
                    r#"{"defaults": {"prefix": "pfx"}, "overrides": {}}"#.to_string()
                } else if url.contains("namespaces") && req.method().as_str() == "POST" {
                    let mut body_s = String::new();
                    {
                        let _ = req.as_reader().read_to_string(&mut body_s);
                    }
                    *md_capture_t.lock().unwrap() = body_s;
                    r#"{"metadata-location": "file:///committed/00005.metadata.json", "config": {}}"#.to_string()
                } else {
                    format!(
                        r#"{{"metadata-location": "file://{}", "config": {{}}}}"#,
                        md_path_srv.display()
                    )
                };
                let resp = tiny_http::Response::from_string(body).with_header(
                    tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                        .unwrap(),
                );
                let _ = req.respond(resp);
            }
        });
        (addr, md_capture)
    }

    /// The commitTable body of the append over the fresh table, and what it
    /// left on the store. Returns the snapshot id and the manifest list path.
    fn assert_append_commit_body(body: &str, dir: &tempfile::TempDir) -> (i64, String) {
        let v: serde_json::Value = serde_json::from_str(body).unwrap();
        let reqs = v["requirements"].as_array().unwrap();
        // uuid + main-ref pin, then the base's current schema id and the
        // default spec id the files were written for (every commit, appends
        // included)
        assert_eq!(reqs.len(), 4, "{body}");
        assert_eq!(reqs[0]["type"], "assert-table-uuid");
        assert_eq!(reqs[1]["type"], "assert-ref-snapshot-id");
        assert!(
            reqs[1]["snapshot-id"].is_null(),
            "fresh table: main must not exist: {body}"
        );
        assert_eq!(reqs[2]["type"], "assert-current-schema-id", "{body}");
        assert_eq!(reqs[2]["current-schema-id"], 0, "{body}");
        assert_eq!(reqs[3]["type"], "assert-default-spec-id", "{body}");
        assert_eq!(reqs[3]["default-spec-id"], 0, "{body}");
        let updates = v["updates"].as_array().unwrap();
        assert_eq!(updates.len(), 2, "{body}");
        assert_eq!(updates[0]["action"], "add-snapshot");
        let snap = &updates[0]["snapshot"];
        assert_eq!(snap["sequence-number"], 4, "base seq 3 + 1: {body}");
        assert!(snap["manifest-list"]
            .as_str()
            .unwrap()
            .starts_with("file://"));
        let ml_path = snap["manifest-list"].as_str().unwrap().to_string();
        assert_eq!(updates[1]["action"], "set-snapshot-ref");
        assert_eq!(updates[1]["ref-name"], "main");
        assert_eq!(updates[1]["type"], "branch");

        // data file + avros exist on the local store
        let snap_id = snap["snapshot-id"].as_i64().unwrap();
        assert!(dir
            .path()
            .join("table")
            .join("data")
            .read_dir()
            .unwrap()
            .next()
            .is_some());
        let ml_key = ml_path.trim_start_matches("file://");
        assert!(std::path::Path::new(ml_key).exists(), "{ml_path}");
        let manifest_list =
            crate::manifest::parse_manifest_list(&std::fs::read(ml_key).unwrap()).unwrap();
        assert_eq!(manifest_list.len(), 1);
        let manifest_path = manifest_list[0].manifest_path.clone();
        let entries = crate::manifest::parse_manifest(
            &std::fs::read(manifest_path.trim_start_matches("file://")).unwrap(),
        )
        .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].data_file.record_count, 2, "value_counts rows");
        assert_eq!(entries[0].data_file.value_counts.get(&1), Some(&2));
        (snap_id, ml_path)
    }

    /// Merge a committed snapshot into the on-disk metadata, as the catalog
    /// does remotely.
    fn write_metadata_with_committed_snapshot(
        dir: &tempfile::TempDir,
        md_path: &std::path::Path,
        snap_id: i64,
        ml_path: &str,
    ) {
        let merged_metadata = format!(
            r#"{{"format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "file://{}/table",
                "last-sequence-number": 4,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": false, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": {}, "timestamp-ms": 1712345678000,
                                "manifest-list": "{}",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": {}}}"#,
            dir.path().display(),
            snap_id,
            ml_path,
            snap_id,
        );
        std::fs::write(md_path, merged_metadata).unwrap();
    }

    /// OWN written rows back. Write->commit->read, full circle, no
    /// external engine.
    #[test]
    fn ffi_write_commit_read_back_with_mock_catalog() {
        fn errmsg(err: &[c_char]) -> String {
            unsafe { CStr::from_ptr(err.as_ptr()) }
                .to_string_lossy()
                .into_owned()
        }
        // fresh table: no snapshots, no manifest list yet; the table
        // location must exist for the local store root to canonicalize
        let (dir, md_path) = fresh_events_table();

        // scripted mock: config, loadTable, POST commitTable (capture),
        // config, loadTable (read-back pass)
        // detached, like the scan mock above: the request count here is
        // config+loadTable (open) + loadTable (commit pre-load, slice-25
        // retry protocol) + POST commitTable + config+loadTable (read-back)
        let (addr, md_capture) = serve_and_capture_commit(&md_path, 6);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let schema_json = CString::new(r#"[{"name": "id", "type": "long"}]"#).unwrap();
        let mut err = [0 as c_char; 1024];

        let ws = unsafe {
            pg_datalake_write_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(), // token
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(), // s3 endpoint (file:// store)
                std::ptr::null(),
                std::ptr::null(),
                schema_json.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
                std::ptr::null_mut(),
            )
        };
        assert!(!ws.is_null(), "write_new: {}", errmsg(&err));

        // push rows: bare JSON numbers for a long column
        for row in ["[1]", "[2]"] {
            let rj = CString::new(row).unwrap();
            assert!(
                unsafe { pg_datalake_write_push(ws, rj.as_ptr(), err.as_mut_ptr(), err.len()) },
                "push {row}: {}",
                errmsg(&err)
            );
        }
        // arity mismatch fails cleanly
        let bad = CString::new("[1, 2]").unwrap();
        assert!(!unsafe { pg_datalake_write_push(ws, bad.as_ptr(), err.as_mut_ptr(), err.len()) });

        // commit
        let loc = unsafe { pg_datalake_write_commit(ws, 0, err.as_mut_ptr(), err.len()) };
        assert!(!loc.is_null(), "commit: {}", errmsg(&err));
        let loc_s = unsafe { CStr::from_ptr(loc) }
            .to_string_lossy()
            .into_owned();
        unsafe { pg_datalake_write_commit_result_free(loc) };
        assert!(loc_s.ends_with("00005.metadata.json"), "{loc_s}");

        // captured commitTable body: requirements + updates, pinned base
        let body = md_capture.lock().unwrap().clone();
        let (snap_id, ml_path) = assert_append_commit_body(&body, &dir);

        unsafe { pg_datalake_write_free(ws) };

        // read-back: merge the committed snapshot into the on-disk metadata
        // (what the catalog does remotely), then scan through the FFI
        write_metadata_with_committed_snapshot(&dir, &md_path, snap_id, &ml_path);

        let session = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!session.is_null(), "scan_new: {}", errmsg(&err));
        assert_eq!(unsafe { pg_datalake_scan_task_count(session) }, 1);
        assert_eq!(unsafe { pg_datalake_scan_task_rows(session, 0) }, 2);
        {
            let proj = CString::new(r#"["id"]"#).unwrap();
            let rows = open_as_scan(session, 0, &proj, &mut err);
            assert!(!rows.is_null(), "rows_open: {}", errmsg(&err));
            let mut ids = Vec::new();
            let mut next_err = [0i8; 1024];
            while unsafe { pg_datalake_rows_next(rows, next_err.as_mut_ptr().cast(), 1024) } == 0 {
                let v = unsafe { pg_datalake_rows_col_text(rows, 0) };
                ids.push(unsafe { CStr::from_ptr(v) }.to_string_lossy().into_owned());
            }
            unsafe { pg_datalake_rows_close(rows) };
            assert_eq!(ids, vec!["1", "2"], "WROTE 1,2; READ 1,2");
        }
        unsafe { pg_datalake_scan_free(session) };
    }

    /// 13-review #8: unsupported Arrow types fail AT OPEN with a loud
    /// message — they used to surface as SQL NULL per cell (fabricated
    /// empty data).
    #[test]
    fn unsupported_arrow_type_is_loud_at_open() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "nested",
                DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into()),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                arrow::array::new_null_array(
                    &DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into()),
                    1,
                ),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("nested.parquet")).unwrap();
        let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = crate::storage::StorageIo::open(
            &crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let err = crate::parquet::ParquetRows::open(&io, "nested.parquet", &["id", "nested"])
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("unsupported type"),
            "unsupported type must be a loud open error: {msg}"
        );
    }

    /// 13-review #8: an interior NUL in a text value is an ERROR status —
    /// it used to become an EMPTY string silently.
    #[test]
    fn interior_nul_is_error_status() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::ffi::CStr;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![Some("a\0b")])) as ArrayRef],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("nul.parquet")).unwrap();
        let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = crate::storage::StorageIo::open(
            &crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let rows = crate::parquet::ParquetRows::open(&io, "nul.parquet", &["s"]).expect("open ok");
        let h = Box::into_raw(Box::new(RowsHandle {
            rows,
            completed_visible_file: None,
            rows_given: None,
            current_row: Vec::new(),
            current_null: Vec::new(),
            last_err: None,
            last_status: PgDatalakeReadStatus::ReadOk,
            current_batch: None,
            batch_cols: Vec::new(),
            fallback_cell: CString::new("").unwrap_or_default(),
        }));
        let mut err = [0 as c_char; 1024];
        let st = unsafe { pg_datalake_rows_next(h, err.as_mut_ptr(), 1024) };
        assert_eq!(st, 2, "NUL value must be ERROR status, got {st}");
        let msg = unsafe { CStr::from_ptr(err.as_ptr()) }.to_string_lossy();
        assert!(
            msg.contains("NUL"),
            "diagnostic must name the problem: {msg}"
        );
        unsafe { drop(Box::from_raw(h)) };
    }

    /// 13-review #8: `LargeUtf8` columns decode — downcasting them to
    /// `StringArray` silently produced SQL NULL.
    #[test]
    fn large_utf8_decodes() {
        use arrow::array::{ArrayRef, LargeStringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::ffi::CStr;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            DataType::LargeUtf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(LargeStringArray::from(vec![Some("big")])) as ArrayRef],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("large.parquet")).unwrap();
        let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = crate::storage::StorageIo::open(
            &crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let rows = crate::parquet::ParquetRows::open(&io, "large.parquet", &["s"])
            .expect("LargeUtf8 must open");
        let h = Box::into_raw(Box::new(RowsHandle {
            rows,
            completed_visible_file: None,
            rows_given: None,
            current_row: Vec::new(),
            current_null: Vec::new(),
            last_err: None,
            last_status: PgDatalakeReadStatus::ReadOk,
            current_batch: None,
            batch_cols: Vec::new(),
            fallback_cell: CString::new("").unwrap_or_default(),
        }));
        let mut err = [0i8; 1024];
        assert_eq!(
            unsafe { pg_datalake_rows_next(h, err.as_mut_ptr().cast(), 1024) },
            0,
            "row status"
        );
        let v = unsafe { pg_datalake_rows_col_text(h, 0) };
        assert_eq!(
            unsafe { CStr::from_ptr(v) }.to_string_lossy(),
            "big",
            "LargeUtf8 value must decode, not NULL"
        );
        unsafe { drop(Box::from_raw(h)) };
    }

    /// The base table of the overwrite test: a data file with rows 1 and 2,
    /// live in snapshot 42. Returns the file's path and size and the path of
    /// the metadata file.
    fn write_overwrite_base_table(
        dir: &tempfile::TempDir,
        location: &str,
    ) -> (String, i64, std::path::PathBuf) {
        // base data file: rows 1 and 2 (the file an UPDATE/DELETE rewrites)
        let mut w = crate::writer::BatchWriter::new(vec![crate::writer::WriteColumn {
            name: "id".into(),
            ty: crate::catalog::metadata::IcebergType::Long,
            field_id: Some(1),
        }])
        .unwrap();
        w.push(&[crate::parquet::CellValue::Int64(1)]).unwrap();
        w.push(&[crate::parquet::CellValue::Int64(2)]).unwrap();
        let wf = w
            .write_file(
                &crate::storage::StorageIo::open(
                    &crate::storage::parse_location(location).unwrap(),
                    None,
                )
                .unwrap(),
                "data",
                0,
            )
            .unwrap();
        let data_path = format!("{location}/{}", wf.key);
        let data_size = wf.file_size_in_bytes;

        // base snapshot 42: the data file is LIVE (the liveness check
        // re-verifies deleted paths against this base before committing)
        let manifest_bytes = crate::snapshot_write::build_manifest_bytes(
            &[crate::snapshot_write::NewDataFile {
                file_path: data_path.clone(),
                record_count: 2,
                file_size_in_bytes: data_size,
                ..Default::default()
            }],
            &[],
            42,
            3,
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("m0.avro"),
            &manifest_bytes,
        )
        .unwrap();
        let list_bytes = crate::snapshot_write::build_manifest_list_bytes(&[
            crate::manifest::ManifestListEntry {
                manifest_path: format!("{location}/metadata/m0.avro"),
                manifest_length: i64::try_from(manifest_bytes.len()).unwrap(),
                partition_spec_id: 0,
                content: Some(0),
                added_snapshot_id: 42,
                added_files_count: Some(1),
                existing_files_count: None,
                deleted_files_count: None,
                added_rows_count: Some(2),
                existing_rows_count: None,
                deleted_rows_count: None,
                sequence_number: Some(3),
                min_sequence_number: Some(3),
            },
        ])
        .unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("snap.avro"),
            list_bytes,
        )
        .unwrap();

        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "{location}",
                "last-sequence-number": 3,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": false, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "{location}/metadata/snap.avro",
                                "summary": {{"operation": "append", "added-records": "2"}}}}],
                "current-snapshot-id": 42}}"#,
        );
        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        std::fs::write(&md_path, &metadata_json).unwrap();
        (data_path, data_size, md_path)
    }

    /// `rows_open_path` reads the base file back through the session's
    /// storage, and refuses a path outside the table root.
    fn assert_base_file_reads_back_within_root(ws: *mut WriteSession, data_path: &str) {
        let mut err = [0 as c_char; 1024];
        let path = CString::new(data_path).unwrap();
        let proj = CString::new(r#"["id"]"#).unwrap();
        let rows = unsafe {
            pg_datalake_rows_open_path_interruptible(
                ws,
                path.as_ptr(),
                proj.as_ptr(),
                Some(keep_reading),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(
            !rows.is_null(),
            "rows_open_path: {}",
            session_test_err(&err)
        );
        let mut got = |h: *mut RowsHandle| -> i64 {
            let st = unsafe { pg_datalake_rows_next(h, err.as_mut_ptr().cast(), err.len()) };
            assert_eq!(
                st,
                0,
                "row expected, status {st}: {}",
                session_test_err(&err)
            );
            unsafe { CStr::from_ptr(pg_datalake_rows_col_text(h, 0)) }
                .to_string_lossy()
                .parse::<i64>()
                .unwrap()
        };
        assert_eq!(got(rows), 1);
        assert_eq!(got(rows), 2);
        let st = unsafe { pg_datalake_rows_next(rows, err.as_mut_ptr().cast(), err.len()) };
        assert_eq!(st, 1, "EOF");
        unsafe { pg_datalake_rows_close(rows) };

        // transport policy: OUT-OF-ROOT paths are rejected
        let evil = CString::new("file:///etc/passwd").unwrap();
        let blocked = unsafe {
            pg_datalake_rows_open_path_interruptible(
                ws,
                evil.as_ptr(),
                proj.as_ptr(),
                Some(keep_reading),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(blocked.is_null(), "out-of-root path must be rejected");
        assert!(
            session_test_err(&err).contains("outside") || session_test_err(&err).contains("root")
        );
    }

    /// COW rewrite plumbing (M2 slice 28): `rows_open_path` re-reads a BASE
    /// snapshot file through the write session's credentials, scope-gated
    /// to the table root; `commit_overwrite` emits the overwrite snapshot
    /// with the deleted file's identity.
    #[test]
    fn ffi_rows_open_path_and_overwrite_commit() {
        fn errmsg(err: &[c_char]) -> String {
            unsafe { CStr::from_ptr(err.as_ptr()) }
                .to_string_lossy()
                .into_owned()
        }
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().join("table").display());
        std::fs::create_dir_all(dir.path().join("table").join("data")).unwrap();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        let (data_path, data_size, md_path) = write_overwrite_base_table(&dir, &location);

        let (addr, md_capture) = serve_and_capture_commit(&md_path, 4);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let schema_json = CString::new(r#"[{"name": "id", "type": "long"}]"#).unwrap();
        let mut err = [0 as c_char; 1024];

        let ws = unsafe {
            pg_datalake_write_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                schema_json.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
                std::ptr::null_mut(),
            )
        };
        assert!(!ws.is_null(), "write_new: {}", errmsg(&err));

        // rows_open_path: read the base file back (the C rewrite pass's
        // "survivors" source), through the session's storage credentials
        assert_base_file_reads_back_within_root(ws, &data_path);

        // commit_overwrite: deleted identity travels to the snapshot
        let deleted_json = CString::new(format!(r#"[["{data_path}", 2, {data_size}]]"#)).unwrap();
        let loc = unsafe {
            pg_datalake_write_commit_overwrite(
                ws,
                deleted_json.as_ptr(),
                0,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!loc.is_null(), "overwrite commit: {}", errmsg(&err));
        unsafe { pg_datalake_write_commit_result_free(loc) };

        let body = md_capture.lock().unwrap().clone();
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let snap = &v["updates"][0]["snapshot"];
        assert_eq!(snap["summary"]["operation"], "overwrite", "{body}");
        assert_eq!(snap["summary"]["deleted-data-files"], "1", "{body}");
        assert_eq!(snap["summary"]["deleted-records"], "2", "{body}");

        unsafe { pg_datalake_write_free(ws) };
    }

    // ===== M3-R1: typed batch read ABI (13-review perf #3) =====
    // pg_datalake_rows_batch_next: one call per arrow batch returns typed
    // per-column views + a live-row index list (deletes applied in Rust),
    // so the C consumers build Datums directly — no per-row CString, no
    // InputFunctionCall on the hot path.

    /// The data file of the batch fixture and, when positions are given, its
    /// position-delete file. Returns the row count and the data file's path.
    fn write_batch_fixture_data_files(
        dir: &tempfile::TempDir,
        batches: &[arrow::record_batch::RecordBatch],
        delete_positions: &[i64],
    ) -> (i64, String) {
        let total_rows: i64 = batches
            .iter()
            .map(|b| i64::try_from(b.num_rows()).unwrap())
            .sum();
        let data_path = format!("file://{}/table/data/m.parquet", dir.path().display());
        let f =
            std::fs::File::create(dir.path().join("table").join("data").join("m.parquet")).unwrap();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(batches[0].num_rows()))
            .build();
        let mut w =
            parquet::arrow::ArrowWriter::try_new(f, batches[0].schema(), Some(props)).unwrap();
        for b in batches {
            w.write(b).unwrap();
        }
        w.close().unwrap();

        if !delete_positions.is_empty() {
            let del_schema = arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("file_path", arrow::datatypes::DataType::Utf8, false),
                arrow::datatypes::Field::new("pos", arrow::datatypes::DataType::Int64, false),
            ]);
            let n = delete_positions.len();
            let del_batch = arrow::record_batch::RecordBatch::try_new(
                std::sync::Arc::new(del_schema),
                vec![
                    std::sync::Arc::new(arrow::array::StringArray::from(vec![
                        data_path.as_str();
                        n
                    ])),
                    std::sync::Arc::new(arrow::array::Int64Array::from(delete_positions.to_vec())),
                ],
            )
            .unwrap();
            let df = std::fs::File::create(
                dir.path()
                    .join("table")
                    .join("data")
                    .join("del-pos.parquet"),
            )
            .unwrap();
            let mut dw =
                parquet::arrow::ArrowWriter::try_new(df, del_batch.schema(), None).unwrap();
            dw.write(&del_batch).unwrap();
            dw.close().unwrap();
        }
        (total_rows, data_path)
    }

    /// The manifest of the batch fixture's data file: one ADDED entry.
    fn write_batch_fixture_data_manifest(
        dir: &tempfile::TempDir,
        data_path: &str,
        total_rows: i64,
    ) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1));
        entry.put("snapshot_id", Value::Long(42));
        entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(1))));
        entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(1))),
        );
        let data_file = Value::Record(vec![
            ("content".into(), Value::Int(0)),
            ("file_path".into(), Value::String(data_path.to_owned())),
            ("file_format".into(), Value::String("parquet".into())),
            ("partition".into(), Value::Union(0, Box::new(Value::Null))),
            ("record_count".into(), Value::Long(total_rows)),
            ("file_size_in_bytes".into(), Value::Long(4096)),
            (
                "column_sizes".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "null_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "upper_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]);
        entry.put("data_file", data_file);
        writer.append(entry).unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("mn1.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The manifest of the batch fixture's position-delete file.
    fn write_batch_fixture_delete_manifest(dir: &tempfile::TempDir, delete_positions: &[i64]) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut del_writer = Writer::new(&schema, Vec::new());
        let mut del_entry = Record::new(&schema).unwrap();
        del_entry.put("status", Value::Int(1));
        del_entry.put("snapshot_id", Value::Long(42));
        del_entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(2))));
        del_entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(2))),
        );
        let del_data_file = Value::Record(vec![
            ("content".into(), Value::Int(1)),
            (
                "file_path".into(),
                Value::String(format!(
                    "file://{}/table/data/del-pos.parquet",
                    dir.path().display()
                )),
            ),
            ("file_format".into(), Value::String("parquet".into())),
            ("partition".into(), Value::Union(0, Box::new(Value::Null))),
            (
                "record_count".into(),
                Value::Long(i64::try_from(delete_positions.len()).unwrap()),
            ),
            ("file_size_in_bytes".into(), Value::Long(4096)),
            (
                "column_sizes".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "null_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "upper_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]);
        del_entry.put("data_file", del_data_file);
        del_writer.append(del_entry).unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("mn2.avro"),
            del_writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The manifest list of the batch fixture: the data manifest, and the
    /// delete manifest when `mn2` says there is one.
    fn write_batch_fixture_manifest_list(
        dir: &tempfile::TempDir,
        total_rows: i64,
        delete_positions: &[i64],
        mn2: bool,
    ) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let lschema = AvroSchema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let mut lwriter = Writer::new(&lschema, Vec::new());
        let mut mrec = Record::new(&lschema).unwrap();
        mrec.put(
            "manifest_path",
            format!("file://{}/table/metadata/mn1.avro", dir.path().display()),
        );
        mrec.put("manifest_length", 100i64);
        mrec.put("partition_spec_id", 0i32);
        mrec.put("added_snapshot_id", 42i64);
        mrec.put("added_files_count", Some(1i64));
        mrec.put("existing_files_count", Some(0i64));
        mrec.put("deleted_files_count", Some(0i64));
        mrec.put("added_rows_count", Some(total_rows));
        mrec.put("existing_rows_count", Some(0i64));
        mrec.put("deleted_rows_count", Some(0i64));
        mrec.put("partitions", None::<Value>);
        mrec.put("key_metadata", None::<Value>);
        mrec.put("sequence_number", Some(1i64));
        mrec.put("min_sequence_number", Some(1i64));
        lwriter.append(mrec).unwrap();
        if mn2 {
            let mut mrec2 = Record::new(&lschema).unwrap();
            mrec2.put(
                "manifest_path",
                format!("file://{}/table/metadata/mn2.avro", dir.path().display()),
            );
            mrec2.put("manifest_length", 100i64);
            mrec2.put("partition_spec_id", 0i32);
            mrec2.put("added_snapshot_id", 42i64);
            mrec2.put("added_files_count", Some(1i64));
            mrec2.put("existing_files_count", Some(0i64));
            mrec2.put("deleted_files_count", Some(0i64));
            mrec2.put(
                "added_rows_count",
                Some(i64::try_from(delete_positions.len()).unwrap()),
            );
            mrec2.put("existing_rows_count", Some(0i64));
            mrec2.put("deleted_rows_count", Some(0i64));
            mrec2.put("partitions", None::<Value>);
            mrec2.put("key_metadata", None::<Value>);
            mrec2.put("sequence_number", Some(2i64));
            mrec2.put("min_sequence_number", Some(2i64));
            lwriter.append(mrec2).unwrap();
        }
        std::fs::write(
            dir.path()
                .join("table")
                .join("metadata")
                .join("mn-list.avro"),
            lwriter.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// The table metadata of the batch fixture: snapshot 42 is current.
    fn write_batch_fixture_table_metadata(dir: &tempfile::TempDir, fields_json: &str) {
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}/table",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [{}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "file://{}/table/metadata/mn-list.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42}}"#,
            dir.path().display(),
            fields_json,
            dir.path().display(),
        );
        std::fs::write(
            dir.path().join("metadata").join("00000-x.metadata.json"),
            metadata_json,
        )
        .unwrap();
    }

    /// Build a local multi-type table + mock catalog; returns (session,
    /// endpoint). Caller frees the session. Modelled on
    /// `ffi_scan_roundtrip_with_mock_catalog` (slice 20 harness).
    fn batch_fixture(
        dir: &tempfile::TempDir,
        fields_json: &str,
        batches: &[arrow::record_batch::RecordBatch],
        delete_positions: &[i64],
        predicate: Option<&CStr>,
    ) -> (*mut ScanSession, CString) {
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("table").join("data")).unwrap();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        let (total_rows, data_path) =
            write_batch_fixture_data_files(dir, batches, delete_positions);

        // manifest with one ADDED data entry (+ the delete entry when present)
        write_batch_fixture_data_manifest(dir, &data_path, total_rows);

        let mn2 = !delete_positions.is_empty();
        if mn2 {
            write_batch_fixture_delete_manifest(dir, delete_positions);
        }

        // manifest list: mn1 (+ mn2)
        write_batch_fixture_manifest_list(dir, total_rows, delete_positions, mn2);

        write_batch_fixture_table_metadata(dir, fields_json);

        // mock catalog serving config + loadTable
        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        let addr = serve_config_and_load_table(md_path, 4);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let token = CString::new("").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let mut err = [0 as c_char; 1024];
        let session = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                token.as_ptr(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                predicate.map_or(std::ptr::null(), CStr::as_ptr),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!session.is_null(), "scan_new: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        (session, endpoint)
    }

    #[test]
    fn filtered_physical_batch_is_progress_before_two_candidates() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        // The mock's manifest declares a placeholder file size, which the HEAD
        // used to correct. The manifest-length open, the default (spec 23 §5),
        // refuses it, so the scans here send the HEAD.
        let _head = crate::read_parallel::test_skip_file_head(false);

        // One group spans two decoder batches. Its bounds include 20, but
        // the predicate matches only the two values in the second batch.
        let mut ids = vec![10_i64; 1024];
        ids.extend([20, 20]);
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(ids))],
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let fields = r#"{"id":1,"name":"id","required":false,"type":"long"}"#;
        let (session, _endpoint) = batch_fixture(
            &dir,
            fields,
            &[input],
            &[],
            Some(c"{\"op\":\"eq\",\"field\":\"id\",\"value\":20}"),
        );
        let mut err = [0 as c_char; 1024];
        unsafe {
            let rows = open_as_scan(session, 0, c"[\"id\"]", &mut err);
            assert!(!rows.is_null());
            let mut batch: PgDatalakeRowBatch = std::mem::zeroed();
            assert_eq!(
                pg_datalake_rows_batch_next(rows, &raw mut batch, err.as_mut_ptr(), err.len()),
                0
            );
            assert_eq!((batch.rows, batch.live_count), (1024, 0));
            assert_eq!(
                pg_datalake_rows_batch_next(rows, &raw mut batch, err.as_mut_ptr(), err.len()),
                0
            );
            assert_eq!(
                (batch.start_abs, batch.rows, batch.live_count),
                (1024, 2, 2)
            );
            assert_eq!(std::slice::from_raw_parts(batch.live_idx, 2), &[0, 1]);
            assert_eq!(
                std::slice::from_raw_parts((*batch.cols).values.cast::<i64>(), 2),
                &[20, 20]
            );
            assert_eq!(
                pg_datalake_rows_batch_next(rows, &raw mut batch, err.as_mut_ptr(), err.len()),
                1
            );
            pg_datalake_rows_close(rows);
            pg_datalake_scan_free(session);
        }
    }

    /// The nine typed fields of the batch ABI anchor and one batch of three
    /// rows for them.
    fn multitype_fields_and_batch() -> (&'static str, arrow::record_batch::RecordBatch) {
        use arrow::array::{
            BinaryArray, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array,
            StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
        };
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        let fields = r#"
            {"id": 1, "name": "b", "required": false, "type": "boolean"},
            {"id": 2, "name": "i4", "required": false, "type": "int"},
            {"id": 3, "name": "i8", "required": false, "type": "long"},
            {"id": 4, "name": "f8", "required": false, "type": "double"},
            {"id": 5, "name": "s", "required": false, "type": "string"},
            {"id": 6, "name": "ts", "required": false, "type": "timestamp"},
            {"id": 7, "name": "bin", "required": false, "type": "binary"},
            {"id": 8, "name": "d32", "required": false, "type": "date"},
            {"id": 9, "name": "t64", "required": false, "type": "time"}"#;
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i4", DataType::Int32, true),
            Field::new("i8", DataType::Int64, true),
            Field::new("f8", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("bin", DataType::Binary, true),
            Field::new("d32", DataType::Date32, true),
            Field::new("t64", DataType::Time64(TimeUnit::Microsecond), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])),
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
                Arc::new(TimestampMicrosecondArray::from(
                    vec![1_600_000_000_000_000i64; 3],
                )),
                Arc::new(BinaryArray::from(vec![
                    vec![0x01u8, 0xff].as_slice(),
                    [].as_slice(),
                    [0x00u8, 0x7f].as_slice(),
                ])),
                Arc::new(Date32Array::from(vec![19000, 19001, 19002])),
                Arc::new(Time64MicrosecondArray::from(vec![
                    3_600_000_000i64,
                    0,
                    86_399_000_000,
                ])),
            ],
        )
        .unwrap();
        (fields, batch)
    }

    /// The batch ABI acceptance anchor: one arrow batch, nine column types,
    /// a null in text and bool columns, an empty (non-null) binary, a
    /// position delete removing absolute position 1. Kinds, live indices,
    /// null bytes, values and rendered spans must all match the per-row
    /// path's semantics.
    #[test]
    fn batch_ffi_multitype_with_nulls_and_position_delete() {
        // The mock's manifest declares a placeholder file size, which the HEAD
        // used to correct. The manifest-length open, the default (spec 23 §5),
        // refuses it, so the scans here send the HEAD.
        let _head = crate::read_parallel::test_skip_file_head(false);

        let (fields, batch) = multitype_fields_and_batch();

        let dir = tempfile::tempdir().unwrap();
        let (session, _endpoint) = batch_fixture(&dir, fields, &[batch], &[1], None);

        let proj = CString::new(r#"["b","i4","i8","f8","s","ts","bin","d32","t64"]"#).unwrap();
        let mut err = [0 as c_char; 1024];
        let rows = open_as_scan(session, 0, &proj, &mut err);
        assert!(!rows.is_null(), "rows_open: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });

        let mut rb: PgDatalakeRowBatch = unsafe { std::mem::zeroed() };
        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 0, "first batch: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });
        assert_eq!(rb.rows, 3);
        assert_eq!(rb.live_count, 2, "position delete removed local row 1");
        let live = unsafe {
            std::slice::from_raw_parts(rb.live_idx, usize::try_from(rb.live_count).unwrap())
        };
        assert_eq!(live, &[0, 2]);
        let cols =
            unsafe { std::slice::from_raw_parts(rb.cols, usize::try_from(rb.n_cols).unwrap()) };

        // kinds: bool, i32, i64, f64, text, ts_us, bytes, date in i32 days, time in us
        let expect_kinds = [1i32, 10, 2, 3, 5, 4, 6, 12, 14];
        for (i, k) in expect_kinds.iter().enumerate() {
            assert_eq!(cols[i].kind, *k, "column {i} kind");
        }

        // nulls: bool[2] and text[1]
        let b_nulls = unsafe { std::slice::from_raw_parts(cols[0].nulls, 3) };
        assert_eq!(b_nulls, &[0, 0, 1]);
        let s_nulls = unsafe { std::slice::from_raw_parts(cols[4].nulls, 3) };
        assert_eq!(s_nulls, &[0, 1, 0]);

        // the int32 buffer as stored
        let i4 = unsafe { std::slice::from_raw_parts(cols[1].values.cast::<i32>(), 3) };
        assert_eq!(i4, &[10, 20, 30]);
        let i8 = unsafe { std::slice::from_raw_parts(cols[2].values.cast::<i64>(), 3) };
        assert_eq!(i8, &[1, 2, 3]);
        let f8 = unsafe { std::slice::from_raw_parts(cols[3].values.cast::<f64>(), 3) };
        assert_eq!(f8, &[1.5, 2.5, 3.5]);
        let ts = unsafe { std::slice::from_raw_parts(cols[5].values.cast::<i64>(), 3) };
        assert_eq!(ts, &[1_600_000_000_000_000i64; 3]);
        let d32 = unsafe { std::slice::from_raw_parts(cols[7].values.cast::<i32>(), 3) };
        assert_eq!(d32, &[19000, 19001, 19002]);

        // text spans (zero-copy) + binary spans incl. EMPTY NON-NULL and
        // an interior-NUL byte (allowed in binary — the loud check is for
        // TEXT columns only)
        let spans = unsafe { std::slice::from_raw_parts(cols[4].spans, 3) };
        assert_eq!(
            unsafe { std::slice::from_raw_parts(spans[0].ptr, 5) },
            b"alpha"
        );
        assert_eq!(spans[1].len, 0, "null text has a span but len 0");
        assert_eq!(
            unsafe { std::slice::from_raw_parts(spans[2].ptr, 5) },
            b"gamma"
        );
        let bspans = unsafe { std::slice::from_raw_parts(cols[6].spans, 3) };
        assert_eq!(
            unsafe { std::slice::from_raw_parts(bspans[0].ptr, 2) },
            &[0x01u8, 0xff]
        );
        assert_eq!(bspans[1].len, 0, "empty binary is NOT null");
        assert_eq!(
            unsafe { std::slice::from_raw_parts(bspans[2].ptr, 2) },
            &[0x00u8, 0x7f]
        );

        // times in microseconds, and the text of the per-row path
        let times = unsafe { std::slice::from_raw_parts(cols[8].values.cast::<i64>(), 3) };
        assert_eq!(times, &[3_600_000_000, 0, 86_399_000_000]);
        for (row, spelled) in [(0, c"01:00:00.000000"), (2, c"23:59:59.000000")] {
            let text = unsafe {
                pg_datalake_rows_batch_cell_text(rows, 8, row, err.as_mut_ptr(), err.len())
            };
            assert_eq!(unsafe { CStr::from_ptr(text) }, spelled);
        }

        // second call: EOF
        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 1, "EOF after the single batch");
        unsafe { pg_datalake_rows_close(rows) };
        unsafe { pg_datalake_scan_free(session) };
    }

    /// Batches advance across the reader's `RecordBatch` boundaries
    /// (arrow-rs yields up to 1024 rows per batch, merging row groups);
    /// a position delete must die in whichever batch holds its absolute
    /// position, and live indices are batch-local (never misread).
    #[test]
    fn batch_ffi_advances_across_batches() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        // The mock's manifest declares a placeholder file size, which the HEAD
        // used to correct. The manifest-length open, the default (spec 23 §5),
        // refuses it, so the scans here send the HEAD.
        let _head = crate::read_parallel::test_skip_file_head(false);

        let fields = r#"{"id": 1, "name": "id", "required": false, "type": "long"}"#;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            true,
        )]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(
                (1..=1025i64).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(
                (1026..=2050i64).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        // absolute position 1024 (id=1025) dies: it sits in the SECOND
        // reader batch (batch_size 1024), local index 0
        let (session, _endpoint) = batch_fixture(&dir, fields, &[b1, b2], &[1024], None);

        let proj = CString::new(r#"["id"]"#).unwrap();
        let mut err = [0 as c_char; 1024];
        let rows = open_as_scan(session, 0, &proj, &mut err);
        assert!(!rows.is_null(), "rows_open: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });

        let mut rb: PgDatalakeRowBatch = unsafe { std::mem::zeroed() };
        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 0);
        assert_eq!(rb.rows, 1024, "first reader batch");
        assert_eq!(rb.live_count, 1024);
        let live = unsafe { std::slice::from_raw_parts(rb.live_idx, 2) };
        assert_eq!(&live[..2], &[0, 1]);
        let cols = unsafe { std::slice::from_raw_parts(rb.cols, 1) };
        let ids = unsafe { std::slice::from_raw_parts(cols[0].values.cast::<i64>(), 2) };
        assert_eq!(ids, &[1, 2]);

        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 0);
        assert_eq!(rb.rows, 1024, "second reader batch");
        assert_eq!(
            rb.start_abs, 1024,
            "second batch starts at absolute row 1024"
        );
        assert_eq!(rb.live_count, 1023, "abs position 1024 died in this batch");
        let live = unsafe {
            std::slice::from_raw_parts(rb.live_idx, usize::try_from(rb.live_count).unwrap())
        };
        assert_eq!(
            live[0], 1,
            "local index 0 (id=1024) is dead; 1 (id=1025) survives"
        );
        assert_eq!(*live.last().unwrap(), 1023);
        let cols = unsafe { std::slice::from_raw_parts(rb.cols, 1) };
        let ids = unsafe { std::slice::from_raw_parts(cols[0].values.cast::<i64>(), 2) };
        assert_eq!(ids[0], 1025, "dead row's raw buffer slot still holds 1025");
        assert_eq!(ids[1], 1026);

        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 0, "third batch (46 remaining rows)");
        assert_eq!(rb.rows, 2, "2050 - 2*1024 = 2");
        assert_eq!(rb.live_count, 2);

        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 1, "EOF");
        unsafe { pg_datalake_rows_close(rows) };
        unsafe { pg_datalake_scan_free(session) };
    }

    /// The `render_row` law carries over: interior NUL in a TEXT column is a
    /// loud batch error, never a truncated string (a silent truncation
    /// would fabricate a value).
    #[test]
    fn batch_interior_nul_text_is_loud() {
        use arrow::array::StringArray;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        // The mock's manifest declares a placeholder file size, which the HEAD
        // used to correct. The manifest-length open, the default (spec 23 §5),
        // refuses it, so the scans here send the HEAD.
        let _head = crate::read_parallel::test_skip_file_head(false);

        let fields = r#"{"id": 1, "name": "s", "required": false, "type": "string"}"#;
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                "ok".to_string(),
                "a\u{0}b".to_string(),
            ]))],
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let (session, _endpoint) = batch_fixture(&dir, fields, &[batch], &[], None);

        let proj = CString::new(r#"["s"]"#).unwrap();
        let mut err = [0 as c_char; 1024];
        let rows = open_as_scan(session, 0, &proj, &mut err);
        assert!(!rows.is_null(), "rows_open: {:?}", unsafe {
            CStr::from_ptr(err.as_ptr()).to_string_lossy()
        });

        let mut rb: PgDatalakeRowBatch = unsafe { std::mem::zeroed() };
        let st =
            unsafe { pg_datalake_rows_batch_next(rows, &raw mut rb, err.as_mut_ptr(), err.len()) };
        assert_eq!(st, 2, "loud ERROR, not a batch");
        let msg = unsafe { CStr::from_ptr(err.as_ptr()) }.to_string_lossy();
        assert!(msg.contains("interior NUL"), "error names the cause: {msg}");
        unsafe { pg_datalake_rows_close(rows) };
        unsafe { pg_datalake_scan_free(session) };
    }

    /// The manifest entry of the committed file carries the bounds of ids
    /// 1..5; then the committed snapshot is merged into the on-disk metadata
    /// (what the catalog does remotely) so the scans re-plan from it.
    fn assert_committed_bounds_and_merge_snapshot(
        body: &str,
        dir: &tempfile::TempDir,
        md_path: &std::path::Path,
    ) {
        let v: serde_json::Value = serde_json::from_str(body).unwrap();
        let snap = &v["updates"][0]["snapshot"];
        let snap_id = snap["snapshot-id"].as_i64().unwrap();
        let ml_path = snap["manifest-list"].as_str().unwrap().to_string();
        // wire-level proof: the manifest ENTRY carries the bounds
        // (LE i64, keyed by field id) that the prune above decoded
        let manifest_list = crate::manifest::parse_manifest_list(
            &std::fs::read(ml_path.trim_start_matches("file://")).unwrap(),
        )
        .unwrap();
        let entries = crate::manifest::parse_manifest(
            &std::fs::read(manifest_list[0].manifest_path.trim_start_matches("file://")).unwrap(),
        )
        .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].data_file.lower_bounds.get(&1),
            Some(&1i64.to_le_bytes().to_vec()),
            "lower bound"
        );
        assert_eq!(
            entries[0].data_file.upper_bounds.get(&1),
            Some(&5i64.to_le_bytes().to_vec()),
            "upper bound"
        );
        assert_eq!(entries[0].data_file.value_counts.get(&1), Some(&5));
        let updated = format!(
            r#"{{"format-version": 2,
                    "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                    "location": "file://{}/table",
                    "last-sequence-number": 4,
                    "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                        {{"id": 1, "name": "id", "required": false, "type": "long"}}]}}],
                    "current-schema-id": 0,
                    "snapshots": [{{"snapshot-id": {}, "timestamp-ms": 1712345678000,
                                    "manifest-list": "{}",
                                    "summary": {{"operation": "append"}}}}],
                    "current-snapshot-id": {}}}"#,
            dir.path().display(),
            snap_id,
            ml_path,
            snap_id,
        );
        std::fs::write(md_path, updated).unwrap();
    }

    /// M3-R2 e2e anchor: OUR OWN committed table must carry prunable
    /// bounds. Write ids 1..5 via the FFI write path, commit against the
    /// mock, then plan two scans: `id > 1000` MUST prune to zero tasks
    /// (bounds present in OUR manifest), no predicate reads all 5 rows.
    /// Before this slice the writer emitted EMPTY metric maps — pruning
    /// was inert on every PG-written table (conservative keep forever).
    #[test]
    fn ffi_write_commit_stats_prune_predicate() {
        fn errmsg2(err: &[c_char]) -> String {
            unsafe { CStr::from_ptr(err.as_ptr()) }
                .to_string_lossy()
                .into_owned()
        }
        let (dir, md_path) = fresh_events_table();

        let (addr, md_capture) = serve_and_capture_commit(&md_path, 10);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let schema_json = CString::new(r#"[{"name": "id", "type": "long"}]"#).unwrap();
        let mut err = [0 as c_char; 1024];

        let ws = unsafe {
            pg_datalake_write_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                schema_json.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
                std::ptr::null_mut(),
            )
        };
        assert!(!ws.is_null(), "write_new: {}", errmsg2(&err));
        for row in ["[1]", "[2]", "[3]", "[4]", "[5]"] {
            let rj = CString::new(row).unwrap();
            assert!(
                unsafe { pg_datalake_write_push(ws, rj.as_ptr(), err.as_mut_ptr(), err.len()) },
                "push {row}: {}",
                errmsg2(&err)
            );
        }
        let loc = unsafe { pg_datalake_write_commit(ws, 0, err.as_mut_ptr(), err.len()) };
        assert!(!loc.is_null(), "commit: {}", errmsg2(&err));
        unsafe { pg_datalake_write_commit_result_free(loc) };

        // read-back: merge the committed snapshot into the on-disk metadata
        // (what the catalog does remotely) so the scans re-plan from it
        {
            let body = md_capture.lock().unwrap().clone();
            assert_committed_bounds_and_merge_snapshot(&body, &dir, &md_path);
        }

        let pred = CString::new(r#"{"op":"gt","field":"id","value":1000}"#).unwrap();
        let pruned = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                pred.as_ptr(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!pruned.is_null(), "pruned scan: {}", errmsg2(&err));
        assert_eq!(
            unsafe { pg_datalake_scan_task_count(pruned) },
            0,
            "id > 1000 must prune OUR file (bounds 1..5)"
        );
        unsafe { pg_datalake_scan_free(pruned) };

        // sanity: no predicate keeps the file with all 5 rows
        let full = unsafe {
            pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!full.is_null(), "full scan: {}", errmsg2(&err));
        assert_eq!(unsafe { pg_datalake_scan_task_count(full) }, 1);
        assert_eq!(unsafe { pg_datalake_scan_task_rows(full, 0) }, 5);
        unsafe { pg_datalake_scan_free(full) };
    }

    /// P1 (spec 15 §7.2): writer rollover at the target-file-size
    /// threshold — one transaction emitting MANY size-bounded files in
    /// ONE append snapshot (small-file prevention, G3). With a 1-byte
    /// threshold every push rolls a file: 6 rows -> 6 files, each with
    /// exact `record_count` and per-file bounds, committed as ONE
    /// snapshot; read-back sees all 6 rows.
    #[test]
    fn ffi_write_commit_rollover_multi_file() {
        fn errmsg3(err: &[c_char]) -> String {
            unsafe { CStr::from_ptr(err.as_ptr()) }
                .to_string_lossy()
                .into_owned()
        }
        let (_dir, md_path) = fresh_events_table();

        let (addr, md_capture) = serve_and_capture_commit(&md_path, 10);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let schema_json = CString::new(r#"[{"name": "id", "type": "long"}]"#).unwrap();
        let mut err = [0 as c_char; 1024];

        let ws = unsafe {
            pg_datalake_write_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                std::ptr::null(),
                schema_json.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
                std::ptr::null_mut(),
            )
        };
        assert!(!ws.is_null(), "write_new: {}", errmsg3(&err));
        // 1-byte threshold: every buffered row rolls its own file. No table
        // option can ask for it; the shipped policy starts at 32 MiB.
        unsafe { &mut *ws }.writer.policy.set_target(1);

        for row in ["[1]", "[2]", "[3]", "[4]", "[5]", "[6]"] {
            let rj = CString::new(row).unwrap();
            assert!(
                unsafe { pg_datalake_write_push(ws, rj.as_ptr(), err.as_mut_ptr(), err.len()) },
                "push {row}: {}",
                errmsg3(&err)
            );
        }
        let loc = unsafe { pg_datalake_write_commit(ws, 0, err.as_mut_ptr(), err.len()) };
        assert!(!loc.is_null(), "commit: {}", errmsg3(&err));
        unsafe { pg_datalake_write_commit_result_free(loc) };

        // ONE snapshot carrying SIX files
        {
            let body = md_capture.lock().unwrap().clone();
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            let snap = &v["updates"][0]["snapshot"];
            assert_eq!(snap["summary"]["added-data-files"], "6", "{body}");
            let ml_path = snap["manifest-list"].as_str().unwrap().to_string();
            let manifest_list = crate::manifest::parse_manifest_list(
                &std::fs::read(ml_path.trim_start_matches("file://")).unwrap(),
            )
            .unwrap();
            let entries = crate::manifest::parse_manifest(
                &std::fs::read(manifest_list[0].manifest_path.trim_start_matches("file://"))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(entries.len(), 6, "six manifest entries");
            for (i, e) in entries.iter().enumerate() {
                assert_eq!(e.data_file.record_count, 1, "entry {i} rows");
                assert_eq!(
                    e.data_file.lower_bounds.get(&1),
                    Some(&i64::try_from(i + 1).unwrap().to_le_bytes().to_vec()),
                    "entry {i} lower bound"
                );
            }
        }
        unsafe { pg_datalake_write_free(ws) };
    }

    /// The table of the block cache test: a data file of three rows, its
    /// metadata, and a manifest and manifest list built by the write side.
    fn write_block_cache_fixture_table(dir: &tempfile::TempDir) {
        // data parquet (3 rows)
        {
            use arrow::array::Int64Array;
            use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
            use arrow::record_batch::RecordBatch;
            use std::sync::Arc;
            let schema = Arc::new(ArrowSchema::new(vec![Field::new(
                "id",
                DataType::Int64,
                true,
            )]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])
                    .unwrap();
            let f = std::fs::File::create(dir.path().join("table").join("data").join("a.parquet"))
                .unwrap();
            let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        }
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}/table",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "file://{}/table/metadata/mn-list.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42}}"#,
            dir.path().display(),
            dir.path().display(),
        );
        std::fs::write(
            dir.path().join("metadata").join("00000-x.metadata.json"),
            metadata_json,
        )
        .unwrap();

        // build manifest list + manifest on disk via the write-side helpers
        let manifest_bytes = crate::snapshot_write::build_manifest_bytes(
            &[crate::snapshot_write::NewDataFile {
                file_path: format!("file://{}/table/data/a.parquet", dir.path().display()),
                record_count: 3,
                file_size_in_bytes: 4096,
                ..Default::default()
            }],
            &[],
            42,
            1,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("table").join("metadata").join("mn1.avro"),
            &manifest_bytes,
        )
        .unwrap();
        let list_bytes = crate::snapshot_write::build_manifest_list_bytes(&[
            crate::manifest::ManifestListEntry {
                manifest_path: format!("file://{}/table/metadata/mn1.avro", dir.path().display()),
                manifest_length: i64::try_from(manifest_bytes.len()).unwrap(),
                partition_spec_id: 0,
                added_snapshot_id: 42,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(3),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                content: Some(0),
                sequence_number: Some(1),
                min_sequence_number: Some(1),
            },
        ])
        .unwrap();
        std::fs::write(
            dir.path()
                .join("table")
                .join("metadata")
                .join("mn-list.avro"),
            &list_bytes,
        )
        .unwrap();
    }

    /// P0 integration proof: the scan path's manifest-list/manifest/puffin
    /// reads go through the immutable-path block cache — after one scan
    /// has cached them, the FILES can be deleted from the store and a
    /// second scan STILL plans correctly (no second GET exists).
    /// metadata.json itself is deliberately uncached (the catalog's
    /// pointer target — spec 15 §2a correction).
    #[test]
    fn scan_reads_served_from_block_cache_after_store_deletion() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("table").join("data")).unwrap();
        std::fs::create_dir_all(dir.path().join("table").join("metadata")).unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();
        write_block_cache_fixture_table(&dir);

        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        let addr = serve_config_and_load_table(md_path, 8);

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let mut err = [0 as c_char; 1024];
        let scan_once = |err: &mut [c_char]| -> u64 {
            let session = unsafe {
                pg_datalake_scan_new(
                    endpoint.as_ptr(),
                    warehouse.as_ptr(),
                    std::ptr::null(),
                    namespace.as_ptr(),
                    table.as_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    err.as_mut_ptr(),
                    err.len(),
                )
            };
            assert!(!session.is_null(), "scan_new failed");
            let n = unsafe { pg_datalake_scan_task_count(session) };
            unsafe { pg_datalake_scan_free(session) };
            n
        };

        // first scan: fills the cache (manifest list + manifest)
        assert_eq!(scan_once(&mut err), 1, "first scan plans 1 task");
        // delete the immutable objects from the store entirely
        std::fs::remove_file(
            dir.path()
                .join("table")
                .join("metadata")
                .join("mn-list.avro"),
        )
        .unwrap();
        std::fs::remove_file(dir.path().join("table").join("metadata").join("mn1.avro")).unwrap();
        // second scan: planned ENTIRELY from cache
        assert_eq!(
            scan_once(&mut err),
            1,
            "second scan plans from cache despite deletion"
        );
    }

    /// A table whose one snapshot has an empty manifest list, which keeps a
    /// scan open to two catalog requests. Returns the metadata file's path.
    fn write_table_with_empty_manifest_list(dir: &tempfile::TempDir) -> std::path::PathBuf {
        // An empty manifest list keeps the fixture to two catalog requests.
        let schema =
            apache_avro::Schema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let writer = apache_avro::Writer::new(&schema, Vec::new());
        std::fs::write(
            dir.path().join("metadata").join("mn-list.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();
        let metadata_json = format!(
            r#"{{"format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "file://{}/metadata/mn-list.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42}}"#,
            dir.path().display(),
            dir.path().display(),
        );
        let md_path = dir.path().join("metadata").join("00000-x.metadata.json");
        std::fs::write(&md_path, metadata_json).unwrap();
        md_path
    }

    /// Held by the tests that reset the process-global request ledger: a
    /// reset between another test's request and its read hides the request.
    static LEDGER_RESET: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Spec 23 §2: the request ledger reaches SQL. A scan opened through
    /// the FFI export walks config and loadTable once each, and the export
    /// reports it. The ledger is process-global and tests run in parallel,
    /// so the exact count comes from this thread's capture and the export is
    /// asserted monotonically.
    #[test]
    fn request_stats_export_reports_the_catalog_walk() {
        let _reset = crate::lock::lock(&LEDGER_RESET);
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();
        let md_path = write_table_with_empty_manifest_list(&dir);

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        std::thread::spawn(move || {
            // one config + loadTable pair for each of the two walks below
            for _ in 0..2 {
                let req = server.recv().unwrap();
                let _ = req.respond(tiny_http::Response::from_string(
                    r#"{"defaults": {}, "overrides": {}}"#,
                ));
                let req = server.recv().unwrap();
                let _ = req.respond(tiny_http::Response::from_string(format!(
                    r#"{{"metadata-location": "file://{}", "config": {{}}}}"#,
                    md_path.display()
                )));
            }
            assert!(server
                .recv_timeout(std::time::Duration::from_millis(100))
                .unwrap()
                .is_none());
        });

        let endpoint = CString::new(format!("http://{addr}")).unwrap();
        let warehouse = CString::new("smoke").unwrap();
        let namespace = CString::new("analytics").unwrap();
        let table = CString::new("events").unwrap();
        let mut err = [0 as c_char; 1024];
        let walk = |err: &mut [c_char]| {
            crate::reuse::meter::begin_capture();
            let session = unsafe {
                pg_datalake_scan_new(
                    endpoint.as_ptr(),
                    warehouse.as_ptr(),
                    std::ptr::null(),
                    namespace.as_ptr(),
                    table.as_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null(),
                    err.as_mut_ptr(),
                    err.len(),
                )
            };
            assert!(!session.is_null(), "scan_new failed: {err:?}");
            unsafe { pg_datalake_scan_free(session) };
            crate::reuse::meter::end_capture()
        };

        let mut stats = PgDatalakeRequestStats::default();
        unsafe { pg_datalake_core_request_stats_reset() };
        assert_eq!(
            walk(&mut err),
            crate::reuse::meter::RequestCounters {
                config: 1,
                load_table: 1,
                ..Default::default()
            }
        );
        unsafe { pg_datalake_core_request_stats(&raw mut stats) };
        assert!(stats.catalog_config_gets >= 1, "{stats:?}");
        assert!(stats.catalog_load_table_gets >= 1, "{stats:?}");

        // The reset moves the baseline; a walk after it counts from there.
        unsafe { pg_datalake_core_request_stats_reset() };
        let mut base = PgDatalakeRequestStats {
            catalog_config_gets: u64::MAX,
            catalog_load_table_gets: u64::MAX,
            catalog_list_gets: u64::MAX,
            read_scopes: u64::MAX,
            ..Default::default()
        };
        unsafe { pg_datalake_core_request_stats(&raw mut base) };
        assert_eq!(
            walk(&mut err),
            crate::reuse::meter::RequestCounters {
                config: 1,
                load_table: 1,
                ..Default::default()
            }
        );
        unsafe { pg_datalake_core_request_stats(&raw mut stats) };
        assert!(
            stats.catalog_config_gets > base.catalog_config_gets
                && stats.catalog_load_table_gets > base.catalog_load_table_gets,
            "{stats:?} after reset at {base:?}"
        );
        unsafe { pg_datalake_core_request_stats(std::ptr::null_mut()) };
    }

    /// Opens and reads the fixture table's one file the way a scan does:
    /// `pg_datalake_scan_new`, then `pg_datalake_rows_open_tiled` for the `id`
    /// column, closed at once.
    fn open_fixture_file(origin: &crate::reuse::test_origin::Origin) {
        let text = |value: &str| CString::new(value).unwrap();
        let (endpoint, warehouse, namespace, table) = (
            text(&origin.endpoint),
            text("smoke"),
            text("analytics"),
            text("events"),
        );
        let (key, secret, projection) = (text("fixture"), text("secret-a"), text(r#"["id"]"#));
        let mut err = [0 as c_char; 1024];
        let session = unsafe {
            crate::ffi::pg_datalake_scan_new(
                endpoint.as_ptr(),
                warehouse.as_ptr(),
                std::ptr::null(),
                namespace.as_ptr(),
                table.as_ptr(),
                endpoint.as_ptr(),
                key.as_ptr(),
                secret.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(!session.is_null(), "scan_new failed");
        let rows = open_as_scan(session, 0, &projection, &mut err);
        assert!(
            !rows.is_null(),
            "rows_open failed: {:?}",
            err.iter()
                .take_while(|byte| **byte != 0)
                .map(|byte| byte.to_ne_bytes()[0] as char)
                .collect::<String>()
        );
        unsafe { crate::ffi::pg_datalake_rows_close(rows) };
        unsafe { crate::ffi::pg_datalake_scan_free(session) };
    }

    /// R1 as the executor sees it. With reuse off, opening a table's file twice
    /// is two walks and two footer reads. In one statement the second scan plans
    /// from the observation the first left and reopens the file through the
    /// statement's handle, so its footer comes from the block cache and only the
    /// length probe reaches the provider.
    #[test]
    fn a_file_reopened_in_a_statement_reads_its_footer_from_the_block_cache() {
        use crate::reuse::scope::{self, ReuseScope};
        use crate::reuse::test_origin::{table_objects, Origin, DATA, METADATA, WALK};
        use tiny_http::Method;
        // The statement scope is the subject and the counts include the length
        // probe, so the manifest-length open, the default (spec 23 §5), is off.
        let _head = crate::read_parallel::test_skip_file_head(false);

        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Off);
        let mark = origin.mark();
        open_fixture_file(&origin);
        open_fixture_file(&origin);
        // each: the five-request walk, then HEAD, footer tail, footer metadata
        assert_eq!(origin.since(mark).len(), 2 * (WALK + 3));

        scope::set_mode(ReuseScope::Statement);
        scope::enter(1);
        let mark = origin.mark();
        open_fixture_file(&origin);
        open_fixture_file(&origin);
        scope::leave(1);
        let requests = origin.since(mark);
        assert_eq!(
            requests.len(),
            WALK + 3 + 1,
            "the second open reaches the provider once"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|served| served.method == Method::Head && served.path == DATA)
                .count(),
            2,
            "the length probe is never cached"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|served| served.method == Method::Get && served.path == DATA)
                .count(),
            2,
            "one footer: two ranges, read once"
        );
    }

    /// Under the defaults (spec 23 §9), sharing inside a statement and the
    /// manifest-length open, a file the statement opens again reaches the
    /// provider zero times: no HEAD (§5), and the footer comes from the
    /// statement's handle (§4). Two opens in one statement cost what one does:
    /// the five-request walk, then the footer's two ranges. The smoke holds
    /// the wire to this shape; here the requests are counted one by one.
    #[test]
    fn a_file_reopened_in_a_statement_reaches_the_provider_zero_times() {
        use crate::reuse::scope;
        use crate::reuse::test_origin::{table_objects, Origin, METADATA, WALK};
        // Neither setting is forced: the defaults are the subject.

        let origin = Origin::start(table_objects(), METADATA);
        scope::enter(1);
        let mark = origin.mark();
        open_fixture_file(&origin);
        scope::leave(1);
        let one = origin.since(mark);
        assert_eq!(
            one.len(),
            WALK + 2,
            "one open: the walk, then the footer's two ranges: {one:?}"
        );

        scope::enter(2);
        let mark = origin.mark();
        open_fixture_file(&origin);
        open_fixture_file(&origin);
        scope::leave(2);
        let two = origin.since(mark);
        // The same requests, one for one: the second open sent none.
        assert_eq!(two, one, "the second open reaches the provider zero times");
    }

    /// `read_scopes` must let an operator see a scope that outlived its
    /// statement. It counts the live scopes whose statement is not running:
    /// none while a statement runs on its own, one per cursor the
    /// transaction holds open, and the same number whatever statement reads
    /// it. A statement without an executor scope (a DO block) has none of
    /// its own to leave out.
    #[test]
    fn request_stats_counts_the_scopes_whose_statement_is_not_running() {
        use crate::reuse::scope;
        let scopes = |scopes: u64| {
            let mut stats = PgDatalakeRequestStats::default();
            unsafe { pg_datalake_core_request_stats(&raw mut stats) };
            assert_eq!(stats.read_scopes, scopes);
        };
        scopes(0);
        scope::enter(11);
        scopes(0);
        // a cursor, paused between its fetches
        scope::set_running(11, false);
        scopes(1);
        // another statement reads the count: the cursor's scope is still there
        scope::enter(12);
        scopes(1);
        scope::set_running(12, false);
        scopes(2);
        // the cursor is fetched
        scope::set_running(11, true);
        scopes(1);
        scope::set_running(11, false);
        scope::leave(12);
        scopes(1);
        scope::leave(11);
        scopes(0);
    }

    /// The C struct's fields are read by name on the SQL side. Every walk
    /// issues one config and one loadTable request, and a probe answered
    /// 304 is one `validate_gets` and one `validated_reuses`, so a swap of
    /// either pair would pass any walk-based test; pin the mapping with
    /// distinct values.
    #[test]
    fn request_stats_export_keeps_each_counter_in_its_field() {
        let stats = PgDatalakeRequestStats::assembled(
            crate::reuse::meter::RequestCounters {
                config: 1,
                load_table: 2,
                list_tables: 3,
            },
            crate::reuse::store::Counters {
                validate_gets: 4,
                validated_reuses: 5,
                invalidated_discards: 6,
                auth_failures: 7,
                validations_skipped: 9,
                data_checks_skipped: 10,
            },
            8,
        );
        assert_eq!(
            (
                stats.catalog_config_gets,
                stats.catalog_load_table_gets,
                stats.catalog_list_gets,
                stats.read_scopes,
                stats.validate_gets,
                stats.validated_reuses,
                stats.invalidated_discards,
                stats.auth_failures,
                stats.validations_skipped
            ),
            (1, 2, 3, 8, 4, 5, 6, 7, 9)
        );
        assert_eq!(stats.data_checks_skipped, 10);
    }

    /// The validator's counters reach the ledger the export reads, and the
    /// reset moves their baseline with the catalog's.
    #[test]
    fn request_stats_counts_the_validators_events() {
        // More probes than other tests can record between the reset and the
        // read that follows it.
        const PROBES: u64 = 10_000;
        let _reset = crate::lock::lock(&LEDGER_RESET);
        let mut stats = PgDatalakeRequestStats::default();
        unsafe { pg_datalake_core_request_stats_reset() };
        for _ in 0..PROBES {
            crate::reuse::store::record(crate::reuse::store::Event::Probe);
        }
        crate::reuse::store::record(crate::reuse::store::Event::Reuse);
        unsafe { pg_datalake_core_request_stats(&raw mut stats) };
        // process-global: other threads may record meanwhile; ours are a floor
        assert!(
            stats.validate_gets >= PROBES && stats.validated_reuses >= 1,
            "{stats:?}"
        );
        let before = stats.validate_gets;
        unsafe { pg_datalake_core_request_stats_reset() };
        unsafe { pg_datalake_core_request_stats(&raw mut stats) };
        assert!(stats.validate_gets < before, "{stats:?} after the reset");
    }
}

/// Status of a read-only lookup of one retained managed proposal.
#[repr(C)]
#[derive(Debug, PartialEq, Eq)]
pub enum PgDatalakeManagedLookupStatus {
    ManagedLookupInvalid,
    ManagedLookupUnavailable,
    ManagedLookupUnresolved,
    ManagedLookupAccepted,
}

#[derive(serde::Deserialize)]
struct NativeLookupRequest {
    target: crate::publication_transport::PublicationTarget,
    operation_id: uuid::Uuid,
    owner_generation: i64,
    input_digest: String,
    expected_parent: Option<i64>,
    proposed_snapshot_id: i64,
    proposal_digest: String,
}

fn parse_digest_hex(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(digest)
}

/// Verify the retained request against the catalog and a bounded manifest read.
/// Only the lookup credential purpose can be constructed at this boundary.
///
/// # Safety
/// The request and body point to readable UTF-8 JSON and byte ranges of the
/// supplied lengths. Credential byte ranges are readable UTF-8 throughout
/// the call. No PostgreSQL callbacks occur inside Rust.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_lookup_managed_publication(
    request: *const u8,
    request_len: usize,
    body: *const u8,
    body_len: usize,
    credentials: *const PgDatalakePublicationCredentialMaterial,
) -> PgDatalakeManagedLookupStatus {
    use std::time::Duration;

    use crate::catalog::publication::{
        AuthorizedPublication, PublicationIdentity, PublicationLookup,
    };
    use crate::publication_transport::{PublicationLimits, PublicationPurpose, ScopedPublisher};
    use crate::publication_worker::{
        ClaimState, PublicationCatalog, PublicationClaim, RetainedAttempt,
    };
    use PgDatalakeManagedLookupStatus::{
        ManagedLookupAccepted, ManagedLookupInvalid, ManagedLookupUnavailable,
        ManagedLookupUnresolved,
    };

    if request.is_null()
        || !(1..=16384).contains(&request_len)
        || body.is_null()
        || !(1..=65536).contains(&body_len)
        || credentials.is_null()
    {
        return ManagedLookupInvalid;
    }

    std::panic::catch_unwind(|| {
        let request: NativeLookupRequest =
            match serde_json::from_slice(std::slice::from_raw_parts(request, request_len)) {
                Ok(value) => value,
                Err(_) => return ManagedLookupInvalid,
            };
        let (Some(input_digest), Some(request_digest)) = (
            parse_digest_hex(&request.input_digest),
            parse_digest_hex(&request.proposal_digest),
        ) else {
            return ManagedLookupInvalid;
        };
        if request.owner_generation <= 0 || request.operation_id.is_nil() {
            return ManagedLookupInvalid;
        }
        let identity = PublicationIdentity {
            operation_id: request.operation_id,
            table_uuid: request.target.table_uuid,
            input_digest,
        };
        let intent = AuthorizedPublication {
            identity,
            expected_parent: request.expected_parent,
            snapshot_id: request.proposed_snapshot_id,
            request_digest,
            request_body: std::slice::from_raw_parts(body, body_len),
        };
        if !intent.matches_retained_request() {
            return ManagedLookupInvalid;
        }
        let purpose = PublicationPurpose::Lookup;
        let Some(credential) = (&*credentials).resolve(request.target.clone(), purpose) else {
            return ManagedLookupInvalid;
        };
        let claim = PublicationClaim {
            identity,
            binding: Some(request.target.binding),
            generation: request.owner_generation,
            state: ClaimState::Reserved(RetainedAttempt {
                expected_parent: intent.expected_parent,
                snapshot_id: intent.snapshot_id,
                request_digest: intent.request_digest,
                request_body: Some(intent.request_body.to_vec()),
            }),
            chain: None,
            ledger_id: None,
        };
        let Ok(publisher) = ScopedPublisher::new(
            request.target,
            purpose,
            credential,
            Vec::new(),
            PublicationLimits {
                captured_bytes: 0,
                captured_rows: 0,
                manifest_bytes: 1024 * 1024,
                manifest_timeout: Duration::from_secs(4),
            },
        ) else {
            return ManagedLookupInvalid;
        };
        match publisher.lookup(&claim, intent) {
            Ok(PublicationLookup::Accepted { snapshot_id })
                if snapshot_id == intent.snapshot_id =>
            {
                ManagedLookupAccepted
            }
            Ok(_) => ManagedLookupUnresolved,
            Err(_) => ManagedLookupUnavailable,
        }
    })
    .unwrap_or(ManagedLookupUnavailable)
}

#[cfg(test)]
mod native_lookup_tests {
    use super::*;

    #[test]
    fn native_lookup_rejects_unbounded_or_malformed_input() {
        let malformed = b"{";
        let body = b"{}";
        let oversized = vec![b'a'; 16385];
        let present = PgDatalakeCredentialBytes {
            data: b"unused".as_ptr(),
            len: 6,
        };
        let credentials = PgDatalakePublicationCredentialMaterial {
            catalog_token: present,
            access_key: present,
            secret_key: present,
            session_token: PgDatalakeCredentialBytes {
                data: std::ptr::null(),
                len: 0,
            },
            expires_unix_seconds: u64::MAX,
        };
        for request in [malformed.as_slice(), oversized.as_slice()] {
            let status = unsafe {
                pg_datalake_lookup_managed_publication(
                    request.as_ptr(),
                    request.len(),
                    body.as_ptr(),
                    body.len(),
                    &raw const credentials,
                )
            };
            assert_eq!(status, PgDatalakeManagedLookupStatus::ManagedLookupInvalid);
        }
    }
}

#[cfg(test)]
mod scan_advance_tests {
    use super::*;

    /// A read that fails after the file opened keeps what the store said of
    /// the file, for both ways of advancing, and keeps it for good.
    #[test]
    fn a_failed_read_says_what_the_store_said_about_the_file() {
        use crate::storage::StorageError;
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        for (error, status) in [
            (
                StorageError::NotFound("gone".into()),
                PgDatalakeReadStatus::ReadObjectAbsent,
            ),
            (
                StorageError::ReadDenied("no".into()),
                PgDatalakeReadStatus::ReadDenied,
            ),
            (
                StorageError::Decode("bad page".into()),
                PgDatalakeReadStatus::ReadUnavailable,
            ),
        ] {
            for by_batch in [false, true] {
                let text = error.to_string();
                let array = Arc::new(StringArray::from(vec!["kept"])) as ArrayRef;
                let mut pulls = vec![
                    Err(error.clone()),
                    Ok(RecordBatch::try_from_iter([("s", array)]).unwrap()),
                ];
                let mut h = RowsHandle {
                    rows: crate::parquet::ParquetRows::from_test_batches(std::iter::from_fn(
                        move || pulls.pop(),
                    )),
                    completed_visible_file: None,
                    rows_given: None,
                    current_row: Vec::new(),
                    current_null: Vec::new(),
                    last_err: None,
                    last_status: PgDatalakeReadStatus::ReadOk,
                    current_batch: None,
                    batch_cols: Vec::new(),
                    fallback_cell: CString::default(),
                };
                let said = |h: &RowsHandle| unsafe { pg_datalake_rows_failure_status(h) };
                assert_eq!(said(&h), PgDatalakeReadStatus::ReadOk);
                if by_batch {
                    assert!(h.advance_batch().unwrap().is_some());
                    assert_eq!(said(&h), PgDatalakeReadStatus::ReadOk);
                    assert_eq!(h.advance_batch().err().unwrap(), text);
                } else {
                    assert!(h.advance_row().unwrap());
                    assert_eq!(said(&h), PgDatalakeReadStatus::ReadOk);
                    assert_eq!(h.advance_row().unwrap_err(), text);
                }
                assert_eq!(said(&h), status, "{text}");
                assert_eq!(h.advance_row().unwrap_err(), text);
                assert_eq!(said(&h), status, "the failure is final");
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum AdvanceFailure {
        RowRender,
        RowPanic,
        BatchPanic,
        DiscardPanic,
    }

    #[test]
    fn a_panic_while_discarding_keeps_the_row_error() {
        check_terminal_advance_releases_payload(AdvanceFailure::DiscardPanic);
    }

    fn check_terminal_advance_releases_payload(failure: AdvanceFailure) {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let values = if matches!(
            failure,
            AdvanceFailure::RowRender | AdvanceFailure::DiscardPanic
        ) {
            vec!["readable prefix", "interior\0nul"]
        } else {
            vec!["readable prefix"]
        };
        let array = Arc::new(StringArray::from(values)) as ArrayRef;
        let batch_ref = Arc::downgrade(&array);
        let mut batch = Some(RecordBatch::try_from_iter([("s", array)]).unwrap());
        let pulls = Arc::new(AtomicUsize::new(0));
        let reader = Arc::new(pulls.clone());
        let reader_ref = Arc::downgrade(&reader);
        let batches = std::iter::from_fn(move || {
            reader.fetch_add(1, Ordering::Relaxed);
            Some(Ok(batch.take().expect("synthetic decoder panic")))
        });
        let mut h = RowsHandle {
            rows: crate::parquet::ParquetRows::from_test_batches(batches),
            completed_visible_file: None,
            rows_given: None,
            current_row: Vec::new(),
            current_null: Vec::new(),
            last_err: None,
            last_status: PgDatalakeReadStatus::ReadOk,
            current_batch: None,
            batch_cols: Vec::new(),
            fallback_cell: CString::default(),
        };

        if matches!(failure, AdvanceFailure::BatchPanic) {
            assert_eq!(h.advance_batch().unwrap().unwrap().live_count, 1);
            assert_eq!(
                text_at(&h.current_batch.as_ref().unwrap().cols[0], 0),
                "readable prefix"
            );
        } else {
            assert!(h.advance_row().unwrap());
            assert_eq!(h.current_row[0].to_str().unwrap(), "readable prefix");
        }
        assert_eq!(pulls.load(Ordering::Relaxed), 1);
        assert!(reader_ref.upgrade().is_some());
        assert!(batch_ref.upgrade().is_some());

        if matches!(failure, AdvanceFailure::DiscardPanic) {
            // Letting the reader go can end its storage handle.
            crate::test_fault::arm("rows discard");
            let error = h.advance_row().unwrap_err().to_owned();
            assert!(crate::test_fault::fired(), "the discard has no panic guard");
            assert!(error.contains("interior NUL"), "{error}");
            assert_eq!(h.advance_row().unwrap_err(), error, "the failure is final");
            return;
        }
        let error = match failure {
            AdvanceFailure::BatchPanic => h.advance_batch().err().unwrap(),
            _ => h.advance_row().unwrap_err(),
        }
        .to_owned();
        match failure {
            AdvanceFailure::RowRender => assert!(error.contains("interior NUL"), "{error}"),
            AdvanceFailure::RowPanic => {
                assert_eq!(error, "pgdatalake-core panic: synthetic decoder panic");
            }
            AdvanceFailure::BatchPanic => assert_eq!(error, "synthetic decoder panic"),
            AdvanceFailure::DiscardPanic => unreachable!(),
        }
        assert_eq!(h.current_row, [] as [CString; 0]);
        assert!(h.current_batch.is_none());
        assert!(h.batch_cols.is_empty());
        assert!(
            reader_ref.upgrade().is_none(),
            "retained reader after {failure:?}"
        );
        assert!(
            batch_ref.upgrade().is_none(),
            "retained decoded batch after {failure:?}"
        );
        assert_eq!(h.advance_row().unwrap_err(), error);
        assert_eq!(h.advance_batch().err(), Some(error.as_str()));
        let expected_pulls = if matches!(failure, AdvanceFailure::RowRender) {
            1
        } else {
            2
        };
        assert_eq!(pulls.load(Ordering::Relaxed), expected_pulls);
    }

    #[test]
    fn later_file_admission_requires_rows_and_eof() {
        use arrow::{array::StringArray, record_batch::RecordBatch};
        use std::sync::Arc;

        let completed = Arc::new(AtomicBool::new(false));
        let given = Arc::new(AtomicBool::new(false));
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec!["one"])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let make = |batch: Option<RecordBatch>| RowsHandle {
            rows: crate::parquet::ParquetRows::from_test_batches(batch.into_iter().map(Ok)),
            completed_visible_file: Some(completed.clone()),
            rows_given: Some(given.clone()),
            current_row: Vec::new(),
            current_null: Vec::new(),
            last_err: None,
            last_status: PgDatalakeReadStatus::ReadOk,
            current_batch: None,
            batch_cols: Vec::new(),
            fallback_cell: CString::default(),
        };
        let mut empty = make(None);
        assert!(empty.advance_batch().unwrap().is_none());
        assert!(!completed.load(Ordering::Relaxed));

        // A batch without a live row gives none.
        let mut filtered = make(Some(batch.clone()));
        filtered.rows.delete_first_row();
        assert!(filtered.advance_batch().unwrap().is_none());
        assert!(!given.load(Ordering::Relaxed));
        assert!(completed.swap(false, Ordering::Relaxed));
        let mut unmatched = make(None);
        unmatched.rows = crate::parquet::ParquetRows::from_unmatched_group(&batch);
        assert_eq!(unmatched.advance_batch().unwrap().unwrap().live_count, 0);
        assert!(!given.load(Ordering::Relaxed));
        let mut taken = make(Some(batch.clone()));
        assert!(taken.advance_batch().unwrap().is_some());
        assert!(given.swap(false, Ordering::Relaxed));

        let mut stopped = make(Some(batch.clone()));
        assert!(stopped.advance_row().unwrap());
        drop(stopped);
        assert!(given.load(Ordering::Relaxed));
        assert!(!completed.load(Ordering::Relaxed));

        let mut exhausted = make(Some(batch));
        assert_eq!(exhausted.advance_batch().unwrap().unwrap().live_count, 1);
        assert!(!completed.load(Ordering::Relaxed));
        assert!(exhausted.advance_batch().unwrap().is_none());
        assert!(completed.load(Ordering::Relaxed));
    }

    #[test]
    fn decimal_batch_mask_declines_late_join_coverage() {
        let (mut read, requests) = crate::read_task_tests::scan_helpers::join_gap_fixture();
        read.set_decimal_batch_mask(crate::scan::ScanPredicate::NotNull {
            field: "prefix".into(),
        })
        .unwrap();
        let mut session = ScanSession::from_read_plan(read);
        let ptr = &raw mut session;
        let keys = [10, 12, 20];
        let field = c"prefix".as_ptr();
        // SAFETY: exclusive session, static name and complete key slice.
        unsafe {
            assert!(!pg_datalake_join_add_range(ptr, field, 10, 12, false));
            assert!(!pg_datalake_join_add_keys(
                ptr,
                field,
                keys.as_ptr(),
                keys.len()
            ));
        }
        assert!(session.late.hint().is_none());
        assert_eq!(requests(), [] as [&str; 0]);
    }

    #[test]
    fn join_replacements_reuse_unshared_keys_and_preserve_snapshots() {
        use crate::scan::ScanPredicate::{And, IntegerIn};

        let (read, requests) = crate::read_task_tests::scan_helpers::join_gap_fixture();
        let mut session = ScanSession::from_read_plan(read);
        let keys = [10, 12, 20];
        let key_storage = |s: &ScanSession| {
            let mut first = s.late.hint().unwrap().as_ref();
            if let And(parts) = first {
                first = &parts[0];
            }
            let IntegerIn { keys: set, .. } = first else {
                panic!("missing sparse key set")
            };
            assert_eq!(set.values(), keys);
            set.values().as_ptr()
        };

        // SAFETY: an exclusive live session, static names and complete key slices.
        unsafe {
            let add = |s: &mut ScanSession, name: &CStr| {
                pg_datalake_join_add_keys(s, name.as_ptr(), keys.as_ptr(), keys.len())
            };
            let range = |s: &mut ScanSession, lo, hi| {
                pg_datalake_join_add_range(s, c"prefix".as_ptr(), lo, hi, false)
            };
            assert!(add(&mut session, c"prefix"));
            let storage = key_storage(&session);
            assert!(range(&mut session, 10, 20));
            assert_eq!(key_storage(&session), storage, "range copied previous keys");
            assert!(add(&mut session, c"prefix"));
            assert_eq!(key_storage(&session), storage, "keys copied previous keys");

            let opening = session.late.hint().cloned().unwrap();
            assert!(!range(&mut session, 20, 10));
            assert!(!add(&mut session, c"missing"));
            crate::test_fault::arm("join add keys");
            assert!(!add(&mut session, c"prefix"));
            assert!(crate::test_fault::fired());
            assert!(Arc::ptr_eq(&opening, session.late.hint().unwrap()));
            assert!(range(&mut session, 10, 12));
            assert!(matches!(&*opening, And(parts) if parts.len() == 3));
            assert!(session.read.join_keeps_task(0, Some(&opening)));
            assert!(!session.join_keeps_task(0));
            assert!(session.join_keeps_task(1));
        }
        assert_eq!(requests(), [] as [&str; 0]);
    }

    #[test]
    fn first_demand_after_pruning_is_not_a_lookahead_wave() {
        let (read, requests) = crate::read_task_tests::scan_helpers::leading_gap_fixture();
        let mut session = ScanSession::from_read_plan(read);
        let mut error = [0; 256];
        // SAFETY: the live session is exclusively owned and each open handle
        // is closed once. All strings are static and error is writable.
        unsafe {
            pg_datalake_scan_file_open_configure(&raw mut session, 4);
            for _ in 0..2 {
                assert!(pg_datalake_join_add_range(
                    &raw mut session,
                    c"prefix".as_ptr(),
                    10,
                    12,
                    false
                ));
                let first = pg_datalake_join_next_task_before(&raw const session, 0, 10);
                assert_eq!(first, 4);
                let before = requests();
                for _ in 0..2 {
                    assert_eq!(
                        pg_datalake_scan_file_open_request(&raw mut session, first),
                        1
                    );
                }
                assert_eq!(requests(), before);
                let failed =
                    super::tests::open_as_scan(&raw mut session, first, c"invalid", &mut error);
                assert!(failed.is_null());
                assert_eq!(
                    pg_datalake_scan_file_open_request(&raw mut session, first),
                    1
                );
                assert_eq!(requests(), before);
                // A wider caller bound must not open later files either.
                let rows = pg_datalake_rows_open_tiled(
                    &raw mut session,
                    first,
                    c"[\"prefix\"]".as_ptr(),
                    Some(super::tests::keep_reading),
                    3,
                    error.as_mut_ptr(),
                    error.len(),
                );
                assert!(!rows.is_null());
                pg_datalake_rows_close(rows);
                assert_eq!(
                    pg_datalake_scan_file_open_request(&raw mut session, first),
                    1
                );
                assert_eq!(
                    pg_datalake_scan_file_open_request(&raw mut session, first + 1),
                    2
                );
                assert!(!requests()
                    .iter()
                    .any(|k| matches!(*k, "keep5.parquet" | "keep6.parquet")));
                pg_datalake_scan_file_open_rewind(&raw mut session);
                // A new cursor can start farther into the inventory.
                assert_eq!(
                    pg_datalake_scan_file_open_request(&raw mut session, first + 1),
                    1
                );
            }
        }
    }

    #[test]
    fn opens_ahead_follow_the_visit_order() {
        let (read, _requests) = crate::read_task_tests::scan_helpers::leading_gap_fixture();
        let mut session = ScanSession::from_read_plan(read);
        let session = &raw mut session;
        let mut error = [0; 256];
        // SAFETY: the live session is exclusively owned, the one handle is
        // closed once, all strings are static and error is writable.
        unsafe {
            pg_datalake_scan_file_open_configure(session, 4);
            let order = pg_datalake_scan_order_by_key(session, c"prefix".as_ptr(), false, false);
            assert_ne!(order, 0);
            // Files with low keys, files with high keys, and one without bounds.
            let visits: Vec<_> = (0..11)
                .map(|at| pg_datalake_scan_task_at(session, at))
                .collect();
            assert_eq!(visits, [4, 6, 8, 0, 1, 2, 3, 7, 9, 5, 10]);
            assert!(pg_datalake_join_add_range(
                session,
                c"prefix".as_ptr(),
                10,
                12,
                false
            ));
            assert_eq!(pg_datalake_join_next_task_before(session, 0, 10), 0);
            assert_eq!(pg_datalake_join_next_task_before(session, 3, 10), 9);
            let rows = super::tests::open_as_scan(session, 4, c"[\"prefix\"]", &mut error);
            assert!(!rows.is_null());
            pg_datalake_rows_close(rows);
            // The next two visits, and not the third: the range leaves it out.
            assert_eq!(pg_datalake_scan_file_open_request(session, 6), 2);
            // Key pairs take positions for tasks, so they skip nothing here.
            let keys = [500_i64];
            let name = c"prefix".as_ptr();
            let paired = |session| {
                let keys = keys.as_ptr();
                pg_datalake_join_next_paired_task_before(session, 3, 10, name, keys, name, keys, 1)
            };
            assert_eq!(paired(session), 3);
            // A rewind keeps the order. Without a field it is the plan's again.
            pg_datalake_scan_file_open_rewind(session);
            assert_eq!(pg_datalake_scan_task_at(session, 0), 4);
            let plan = pg_datalake_scan_order_by_key(session, std::ptr::null(), false, false);
            assert_eq!((plan, pg_datalake_scan_task_at(session, 0)), (0, 0));
        }
    }

    #[test]
    fn a_session_tells_its_next_file_that_a_row_was_given() {
        let (read, _requests) = crate::read_task_tests::scan_helpers::ffi_fixture(false, None);
        let mut session = ScanSession::from_read_plan(read);
        assert!(!session.read_options(None, None).rows_given);
        session.rows_given.store(true, Ordering::Relaxed);
        assert!(session.read_options(None, None).rows_given);
        // SAFETY: the session is live and not shared.
        #[allow(unsafe_code)]
        unsafe {
            pg_datalake_scan_file_open_rewind(&raw mut session);
        }
        assert!(!session.read_options(None, None).rows_given);
    }

    #[test]
    fn row_render_failure_releases_reader_payload() {
        check_terminal_advance_releases_payload(AdvanceFailure::RowRender);
    }

    #[test]
    fn row_panic_releases_reader_payload() {
        check_terminal_advance_releases_payload(AdvanceFailure::RowPanic);
    }

    #[test]
    fn batch_panic_releases_reader_payload() {
        check_terminal_advance_releases_payload(AdvanceFailure::BatchPanic);
    }
}

// Manifest-only inventory (module 08-file-inventory). Do not prepare a
// readable session: that would fetch delete bodies before returning metadata.
#[repr(C)]
pub struct PgDatalakeInventoryOptions {
    pub endpoint: *const c_char,
    pub warehouse: *const c_char,
    pub token: *const c_char,
    pub table_namespace: *const c_char,
    pub table: *const c_char,
    pub s3_endpoint: *const c_char,
    pub s3_access_key: *const c_char,
    pub s3_secret_key: *const c_char,
    pub snapshot_id: i64,
    pub binding: *const PgDatalakeReadBinding,
    pub policy: *const c_char,
}

#[repr(C)]
pub struct PgDatalakeInventorySummary {
    pub snapshot_id: i64,
    pub target_bytes: i64,
    pub file_count: i64,
    pub small_files: i64,
    pub total_bytes: *const c_char,
}

#[repr(C)]
pub struct PgDatalakeInventoryRow {
    pub path: *const c_char,
    pub rows: i64,
    pub bytes: i64,
}

pub struct FileInventory {
    entries: Vec<(CString, i64, i64)>,
    _total: CString,
}

fn inventory_target(
    policy: Option<&str>,
    md: Option<&crate::catalog::metadata::TableMetadata>,
) -> Result<i64, ReadError> {
    let Some(json) = policy else { return Ok(0) };
    let empty = std::collections::BTreeMap::new();
    let properties = md.map_or(&empty, |m| &m.properties);
    let target = crate::writer::emission::inventory_target(json, properties)
        .map_err(ReadError::unsupported)?;
    i64::try_from(target).map_err(|_| ReadError::unsupported("file target exceeds i64"))
}

unsafe fn inventory_plan(
    input: &PgDatalakeInventoryOptions,
    policy: Option<&str>,
    interrupt: Option<extern "C" fn() -> bool>,
) -> Result<(crate::scan::ScanPlan, i64), ReadError> {
    use crate::catalog::metadata::SnapshotSelector;
    let text = |p| unsafe { borrow_string(p) };
    let optional = |p| Some(text(p)).filter(|s| !s.is_empty());
    let endpoint = text(input.endpoint);
    let warehouse = text(input.warehouse);
    let token = text(input.token);
    let namespace = text(input.table_namespace);
    let levels: Vec<_> = namespace.split('.').collect();
    let table = text(input.table);
    let s3 = S3ClientOptions {
        endpoint: optional(input.s3_endpoint),
        region: None,
        access_key_id: optional(input.s3_access_key),
        secret_access_key: optional(input.s3_secret_key),
        path_style: true,
    };
    if let Some(binding) = unsafe { input.binding.as_ref() } {
        if warehouse.is_empty() || binding.catalog_prefix.is_null() || input.snapshot_id <= 0 {
            return Err(ReadError::unsupported(
                "bound inventory requires a warehouse, catalog prefix and exact snapshot",
            ));
        }
        let read = ReadBinding::new(
            &text(binding.expected_table_uuid),
            text(binding.storage_root),
            text(binding.catalog_prefix),
            text(binding.s3_region),
            &endpoint,
            token,
        )?
        .observe(&levels, &table, s3, interrupt)?;
        let target = inventory_target(policy, Some(read.metadata()))?;
        let plan = read
            .plan_snapshot(input.snapshot_id, None)?
            .into_inventory();
        Ok((plan, target))
    } else {
        let _scope = crate::reuse::scope::implicit();
        let client = TableReader::new(&endpoint, &warehouse, &token, &s3)?;
        let selector = (input.snapshot_id != 0).then_some(SnapshotSelector::Id {
            value: input.snapshot_id,
        });
        // A history with no resolved head cannot justify reporting zero
        // physical files. An explicit pin is independent of the default.
        let valid = |md: &crate::catalog::metadata::TableMetadata| {
            if input.snapshot_id == 0 {
                md.write_head().is_ok()
            } else {
                input.snapshot_id > 0
                    && md
                        .snapshots
                        .iter()
                        .filter(|s| s.snapshot_id == input.snapshot_id)
                        .count()
                        == 1
            }
        };
        let unavailable = std::cell::Cell::new(false);
        let walked = client.observe_and_plan(
            &levels,
            &table,
            names_snapshot(selector.as_ref()),
            &[],
            |read| {
                unavailable.set(!valid(read.metadata()));
                if unavailable.get() {
                    return Err(crate::storage::StorageError::Config(
                        "inventory pin is absent or ambiguous".into(),
                    ));
                }
                read.plan(selector.as_ref(), None)
            },
        );
        let (read, plan) = match walked {
            Err(_) if unavailable.get() => {
                return Err(ReadError(
                    PgDatalakeReadStatus::ReadPinUnavailable,
                    "inventory pin is absent or ambiguous".into(),
                ))
            }
            walked => walked?,
        };
        let md = read.metadata();
        let root = crate::read_binding::ScopedReadRoot::parse_s3(
            md.location.trim_end_matches('/').to_owned(),
        )?;
        for task in plan.tasks.iter().chain(&plan.delete_tasks) {
            let file = &task.entry.data_file;
            root.check_object(&file.file_path)?;
            if let Some(target) = file.referenced_data_file.as_deref() {
                root.check_object(target)?;
            }
        }
        Ok((plan, inventory_target(policy, Some(md))?))
    }
}

/// Obtain a physical inventory. A null endpoint means no staged base.
/// A non-null policy asks for aggregate health instead of individual rows.
/// All strings in output records borrow the returned handle.
///
/// # Safety
/// Input and all populated C strings and binding pointers must be valid for
/// the call. Output arguments must point to writable storage. Release success
/// exactly once with `pg_datalake_inventory_free`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_inventory_open(
    input: *const PgDatalakeInventoryOptions,
    interrupt: Option<extern "C" fn() -> bool>,
    summary: *mut PgDatalakeInventorySummary,
    status: *mut PgDatalakeReadStatus,
) -> *mut FileInventory {
    let result = std::panic::catch_unwind(|| -> Result<FileInventory, ReadError> {
        let input = unsafe { input.as_ref() }
            .ok_or_else(|| ReadError::unsupported("missing inventory input"))?;
        let policy = (!input.policy.is_null()).then(|| unsafe { borrow_string(input.policy) });
        let (snapshot_id, tasks, target_bytes) = if input.endpoint.is_null() {
            (0, Vec::new(), inventory_target(policy.as_deref(), None)?)
        } else {
            let (plan, target) = unsafe { inventory_plan(input, policy.as_deref(), interrupt) }?;
            (plan.snapshot_id, plan.tasks, target)
        };
        let file_count = i64::try_from(tasks.len())
            .map_err(|_| ReadError::unsupported("file count overflow"))?;
        let mut entries = Vec::new();
        let mut total = 0_i128;
        let mut small_files = 0;
        for task in tasks {
            let f = task.entry.data_file;
            if f.file_size_in_bytes < 0 || f.record_count < 0 {
                return Err(ReadError::unsupported("negative file metric"));
            }
            // At most i64::MAX entries of at most i64::MAX bytes fit in i128.
            let bytes = i128::from(f.file_size_in_bytes);
            total += bytes;
            small_files += i64::from(bytes * 4 < i128::from(target_bytes));
            if policy.is_none() {
                let path = CString::new(f.file_path)
                    .map_err(|_| ReadError::unsupported("invalid path"))?;
                entries.push((path, f.record_count, f.file_size_in_bytes));
            }
        }
        let total =
            CString::new(total.to_string()).map_err(|_| ReadError::unsupported("invalid total"))?;
        unsafe {
            summary.write(PgDatalakeInventorySummary {
                snapshot_id,
                target_bytes,
                file_count,
                small_files,
                total_bytes: total.as_ptr(),
            });
        };
        Ok(FileInventory {
            entries,
            _total: total,
        })
    })
    .unwrap_or_else(|_| Err(ReadError::unsupported("inventory failure")));
    // Do not propagate provider text, which can contain signed object URIs.
    unsafe { return_read_handle(result, status, std::ptr::null_mut(), 0) }
}

/// # Safety
/// The inventory must be live and output must be writable for one row.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_inventory_row(
    inventory: *const FileInventory,
    index: i64,
    out: *mut PgDatalakeInventoryRow,
) -> bool {
    let Some(inventory) = (unsafe { inventory.as_ref() }) else {
        return false;
    };
    let Ok(index) = usize::try_from(index) else {
        return false;
    };
    let Some((path, rows, bytes)) = inventory.entries.get(index) else {
        return false;
    };
    unsafe {
        out.write(PgDatalakeInventoryRow {
            path: path.as_ptr(),
            rows: *rows,
            bytes: *bytes,
        });
    };
    true
}

/// # Safety
/// The pointer must be NULL or a live inventory handle, freed only once.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_inventory_free(inventory: *mut FileInventory) {
    if !inventory.is_null() {
        drop(unsafe { Box::from_raw(inventory) });
    }
}

// Linux host unit tests only. Leave other binaries and builds on their
// normal allocator. Count requested layouts on one synchronous thread,
// including library containers whose backing capacity is private.
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod allocation_probe {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    #[derive(Clone, Copy, Default, Debug)]
    pub(crate) struct Sample {
        pub(crate) live: usize,
        pub(crate) peak: usize,
        pub(crate) allocations: usize,
    }

    thread_local! {
        // Const TLS with no destructor, formatting, locking or allocation.
        static ACTIVE: Cell<Option<Result<Sample, ()>>> = const { Cell::new(None) };
    }

    // No panics from allocator callbacks. Detect invalid arithmetic here
    // and report it only after the measurement has ended.
    fn record(old: usize, new: usize) {
        let _ = ACTIVE.try_with(|cell| {
            if let Some(Ok(mut sample)) = cell.get() {
                let live = sample
                    .live
                    .checked_sub(old)
                    .and_then(|n| n.checked_add(new));
                let count = sample.allocations.checked_add(usize::from(new != 0));
                let (Some(live), Some(count)) = (live, count) else {
                    cell.set(Some(Err(())));
                    return;
                };
                sample.live = live;
                sample.allocations = count;
                sample.peak = sample.peak.max(live);
                cell.set(Some(Ok(sample)));
            }
        });
    }

    struct Meter;
    #[global_allocator]
    static ALLOCATOR: Meter = Meter;

    // SAFETY: Forward every allocation and free unmodified to System.
    // The observer never accesses the buffers or unwinds into the caller.
    unsafe impl GlobalAlloc for Meter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc(layout) };
            if !ptr.is_null() {
                record(0, layout.size());
            }
            ptr
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc_zeroed(layout) };
            if !ptr.is_null() {
                record(0, layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe {
                System.dealloc(ptr, layout);
            }
            record(layout.size(), 0);
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let new = unsafe { System.realloc(ptr, layout, size) };
            // A failed resize leaves the original allocation live.
            if !new.is_null() {
                record(layout.size(), size);
            }
            new
        }
    }

    struct Window;
    impl Drop for Window {
        fn drop(&mut self) {
            ACTIVE.set(None);
        }
    }

    // A snapshot neither resets the running peak nor allocates.
    pub(crate) fn checkpoint() -> Sample {
        ACTIVE
            .get()
            .expect("inactive heap measurement")
            .expect("unbalanced heap measurement")
    }

    // Use only for closed operations. All drops inside must release storage
    // allocated in this window on this thread. An input may be borrowed or
    // moved through intact. No cross-thread allocation transfer or nesting.
    pub(crate) fn measure<T>(operation: impl FnOnce() -> T) -> (T, Sample) {
        assert!(ACTIVE.get().is_none(), "nested heap measurement");
        let guard = Window;
        ACTIVE.set(Some(Ok(Sample::default())));
        let result = operation();
        let sample = checkpoint();
        drop(guard);
        (result, sample)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod allocation_probe_tests {
    use super::allocation_probe::{checkpoint, measure};
    use std::hint::black_box;

    #[test]
    fn one_thread_counts_only_the_live_layout_and_retains_the_peak() {
        let (survivor, sample) = measure(|| {
            let mut retained = Vec::<u8>::with_capacity(8);
            retained.extend_from_slice(&[1, 2, 3, 4]);
            black_box(&retained);
            let scratch = black_box(vec![0_u8; 64]);
            let before = checkpoint();
            assert_eq!(before.live, 72);
            assert_eq!(before.peak, 72);
            assert_eq!(before.allocations, 2);
            retained.reserve_exact(28);
            black_box(&retained);
            drop(scratch);
            retained
        });
        assert_eq!(survivor.capacity(), 32);
        assert_eq!(sample.live, 32);
        assert_eq!(sample.peak, 96);
        assert_eq!(sample.allocations, 3);
    }

    #[test]
    fn concurrent_windows_are_independent_and_unwind_closes_the_window() {
        let barrier = std::sync::Barrier::new(2);
        let trace = |len| {
            barrier.wait();
            let (bytes, sample) = measure(|| {
                let bytes = black_box(vec![1_u8; len]);
                barrier.wait();
                bytes
            });
            assert_eq!(sample.live, bytes.len());
        };
        std::thread::scope(|scope| {
            scope.spawn(|| trace(16));
            trace(64);
        });
        assert!(std::panic::catch_unwind(|| measure(|| measure(|| ()))).is_err());
        let ((), sample) = measure(|| ());
        assert_eq!(sample.allocations, 0);
    }
}
