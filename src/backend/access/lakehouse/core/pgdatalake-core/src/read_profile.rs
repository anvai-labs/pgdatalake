//! Optional executor diagnostics on the caller's thread. Timings are inclusive.

use std::cell::Cell;
use std::time::Instant;

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct PgDatalakeReadProfile {
    pub scan_open_ns: u64,
    pub catalog_ns: u64,
    pub manifest_plan_ns: u64,
    pub delete_plan_ns: u64,
    pub task_open_ns: u64,
    pub batch_ns: u64,
    pub head_ns: u64,
    pub whole_headers_ns: u64,
    pub whole_body_ns: u64,
    pub range_headers_ns: u64,
    pub range_body_ns: u64,
    pub stream_headers_ns: u64,
    pub stream_body_ns: u64,
    pub slot_fill_ns: u64,
    pub slot_rows: u64,
}

/// Declared-length footer work on this thread. A parse is independent of
/// whether acquisition hit a byte cache or reached a provider.
#[derive(Clone, Copy, Default, serde::Serialize)]
pub(crate) struct MetadataWork {
    pub opens: u64,
    pub footer_bytes: u64,
    pub parses: u64,
    pub parsed: u64,
    pub matches: u64,
    pub hits: u64,
    pub admissions: u64,
    pub evictions: u64,
    pub bypasses: u64,
    pub duplicate_loads: u64,
    pub offset_hits: u64,
    pub column_hits: u64,
    pub bloom_hits: u64,
    pub identities: u64,
    pub lookup_locks: u64,
    pub sizing_attempts: u64,
    pub input_copy_bytes: u64,
    pub offset_locations_copied: u64,
    pub page_columns_built: u64,
    pub predicate_groups: u64,
    pub decoder_group_copies: u64,
}

pub(crate) fn metadata_work() -> MetadataWork {
    METADATA.get()
}

pub(crate) fn observe_metadata(update: impl FnOnce(&mut MetadataWork)) {
    if ENABLED.get() {
        let mut work = METADATA.get();
        update(&mut work);
        METADATA.set(work);
    }
}

thread_local! {
    static METADATA: Cell<MetadataWork> = Cell::new(MetadataWork::default());
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static TOTALS: Cell<PgDatalakeReadProfile> = Cell::new(PgDatalakeReadProfile::default());
}

#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn set_enabled(enabled: bool) {
    ENABLED.set(enabled);
}

#[cfg(feature = "host-integration")]
pub(crate) fn snapshot(reset: bool) -> PgDatalakeReadProfile {
    if reset {
        METADATA.take();
        TOTALS.take()
    } else {
        TOTALS.get()
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PgDatalakeRangeTotals {
    pub reads: u64,
    pub bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PgDatalakeParquetRanges {
    pub footer: PgDatalakeRangeTotals,
    pub exact: PgDatalakeRangeTotals,
    pub window: PgDatalakeRangeTotals,
    pub sequential_exact: PgDatalakeRangeTotals,
    pub coalesced: PgDatalakeRangeTotals,
    pub exact_reused_bytes: u64,
    pub exact_reread_bytes: u64,
}

thread_local! {
    static PARQUET_RANGES: Cell<PgDatalakeParquetRanges> = Cell::new(PgDatalakeParquetRanges::default());
}

#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn parquet_ranges(reset: bool) -> PgDatalakeParquetRanges {
    if reset {
        PARQUET_RANGES.take()
    } else {
        PARQUET_RANGES.get()
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ParquetRangePath {
    Footer,
    Exact,
    Window,
    SequentialExact,
    Coalesced,
}

pub(crate) fn add_parquet_range(path: ParquetRangePath, bytes: u64) {
    if ENABLED.get() {
        let mut profile = PARQUET_RANGES.get();
        let totals = match path {
            ParquetRangePath::Footer => &mut profile.footer,
            ParquetRangePath::Exact => &mut profile.exact,
            ParquetRangePath::Window => &mut profile.window,
            ParquetRangePath::SequentialExact => &mut profile.sequential_exact,
            ParquetRangePath::Coalesced => &mut profile.coalesced,
        };
        totals.reads = totals.reads.saturating_add(1);
        totals.bytes = totals.bytes.saturating_add(bytes);
        PARQUET_RANGES.set(profile);
    }
}

pub(crate) fn add_exact_overlap(reused: u64, reread: u64) {
    if ENABLED.get() {
        let mut profile = PARQUET_RANGES.get();
        profile.exact_reused_bytes = profile.exact_reused_bytes.saturating_add(reused);
        profile.exact_reread_bytes = profile.exact_reread_bytes.saturating_add(reread);
        PARQUET_RANGES.set(profile);
    }
}

#[cfg(feature = "host-integration")]
pub(crate) fn add_slots(ns: u64, rows: u64) {
    let mut totals = TOTALS.get();
    totals.slot_fill_ns = totals.slot_fill_ns.saturating_add(ns);
    totals.slot_rows = totals.slot_rows.saturating_add(rows);
    TOTALS.set(totals);
}

pub(crate) struct Timer {
    start: Option<Instant>,
    field: fn(&mut PgDatalakeReadProfile) -> &mut u64,
}

impl Timer {
    pub(crate) fn new(field: fn(&mut PgDatalakeReadProfile) -> &mut u64) -> Self {
        Self {
            start: ENABLED.get().then(Instant::now),
            field,
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(start) = self.start {
            let mut totals = TOTALS.get();
            let total = (self.field)(&mut totals);
            let elapsed = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            *total = total.saturating_add(elapsed);
            TOTALS.set(totals);
        }
    }
}

pub(crate) async fn measure<T>(
    field: fn(&mut PgDatalakeReadProfile) -> &mut u64,
    operation: impl std::future::Future<Output = T>,
) -> T {
    let _timer = Timer::new(field);
    operation.await
}
