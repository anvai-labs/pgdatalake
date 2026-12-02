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

thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static TOTALS: Cell<PgDatalakeReadProfile> = Cell::new(PgDatalakeReadProfile::default());
}

pub(crate) fn set_enabled(enabled: bool) {
    ENABLED.set(enabled);
}

pub(crate) fn snapshot(reset: bool) -> PgDatalakeReadProfile {
    if reset {
        TOTALS.take()
    } else {
        TOTALS.get()
    }
}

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

pub(crate) fn measure<T>(
    field: fn(&mut PgDatalakeReadProfile) -> &mut u64,
    operation: impl FnOnce() -> T,
) -> T {
    let _timer = Timer::new(field);
    operation()
}
