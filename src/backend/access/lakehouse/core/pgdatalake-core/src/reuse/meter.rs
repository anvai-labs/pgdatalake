//! The reader request ledger (specs/lakehouse/23-reader-reuse.md §2).
//!
//! `storage::OriginCounters` counts object-store operations and no catalog
//! request: "REST catalog calls bypass these counters". A claim about the
//! requests a reader issues therefore had nothing to reconcile with a wire
//! recorder. This ledger counts the catalog requests that complete, by
//! purpose, and is shaped like the origin counters: process-global, with a
//! diagnostic reset baseline.

use std::cell::RefCell;
use std::sync::{LazyLock, Mutex};

/// One catalog request the reader issues.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CatalogCall {
    /// `GET /v1/config`.
    Config,
    /// loadTable, on the blocking client or through the scoped pointer
    /// reader.
    LoadTable,
    /// One page of listTables.
    ListTables,
}

/// Reader request counters. Every field counts the requests the client
/// sends, once their exchange completes, whatever the status. A request that
/// got no response is not counted, because a recorder at the wire may never
/// have seen it. A redirect the client follows is one request, so a
/// redirecting catalog shows more on the wire than in the ledger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RequestCounters {
    pub config: u64,
    pub load_table: u64,
    pub list_tables: u64,
}

impl RequestCounters {
    fn add(&mut self, call: CatalogCall) {
        match call {
            CatalogCall::Config => self.config += 1,
            CatalogCall::LoadTable => self.load_table += 1,
            CatalogCall::ListTables => self.list_tables += 1,
        }
    }

    #[cfg(feature = "host-integration")]
    fn since(self, reset_at: Self) -> Self {
        Self {
            config: self.config.saturating_sub(reset_at.config),
            load_table: self.load_table.saturating_sub(reset_at.load_table),
            list_tables: self.list_tables.saturating_sub(reset_at.list_tables),
        }
    }
}

#[derive(Default)]
struct Ledger {
    total: RequestCounters,
    #[cfg(feature = "host-integration")]
    reset_at: RequestCounters,
}

impl Ledger {
    fn record(&mut self, call: CatalogCall) {
        self.total.add(call);
    }

    #[cfg(feature = "host-integration")]
    fn snapshot(&self) -> RequestCounters {
        self.total.since(self.reset_at)
    }

    #[cfg(feature = "host-integration")]
    fn reset(&mut self) {
        self.reset_at = self.total;
    }
}

static LEDGER: LazyLock<Mutex<Ledger>> = LazyLock::new(Default::default);

thread_local! {
    static CAPTURE: RefCell<Option<RequestCounters>> = const { RefCell::new(None) };
}

fn ledger() -> std::sync::MutexGuard<'static, Ledger> {
    // A poisoned ledger still holds valid counters; a later reader must not
    // panic because an earlier one did.
    LEDGER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Count one completed catalog request on the process ledger and on this
/// thread's capture, when one is active.
pub(crate) fn record(call: CatalogCall) {
    ledger().record(call);
    CAPTURE.with(|capture| {
        if let Some(counters) = capture.borrow_mut().as_mut() {
            counters.add(call);
        }
    });
}

/// Reader requests since the last diagnostic reset.
#[cfg(feature = "host-integration")]
pub fn snapshot() -> RequestCounters {
    ledger().snapshot()
}

/// Move the diagnostic reset baseline to the current totals.
#[cfg(feature = "host-integration")]
pub fn reset() {
    ledger().reset();
}

/// Count this thread's catalog requests until the matching `end_capture`.
/// The ledger is process-global and the test harness runs tests in parallel,
/// so an exact assertion needs attribution to one thread.
#[cfg(test)]
pub(crate) fn begin_capture() {
    CAPTURE.with(|capture| *capture.borrow_mut() = Some(RequestCounters::default()));
}

/// Stop the capture started by `begin_capture` and return its counters.
#[cfg(test)]
pub(crate) fn end_capture() -> RequestCounters {
    CAPTURE.with(|capture| {
        capture
            .borrow_mut()
            .take()
            .expect("end_capture without a begin_capture")
    })
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::{CatalogCall, Ledger, RequestCounters};

    /// A diagnostic reset moves the baseline, not the history: the next
    /// snapshot starts empty and later requests still count. Exercised on a
    /// local ledger, where nothing else records.
    #[test]
    fn ledger_reset_moves_the_baseline() {
        let mut ledger = Ledger::default();
        ledger.record(CatalogCall::Config);
        ledger.record(CatalogCall::LoadTable);
        assert_eq!(
            ledger.snapshot(),
            RequestCounters {
                config: 1,
                load_table: 1,
                ..RequestCounters::default()
            }
        );

        ledger.reset();
        assert_eq!(ledger.snapshot(), RequestCounters::default());

        ledger.record(CatalogCall::ListTables);
        assert_eq!(
            ledger.snapshot(),
            RequestCounters {
                list_tables: 1,
                ..RequestCounters::default()
            }
        );
        assert_eq!(ledger.total.config, 1, "history is kept");
    }
}
