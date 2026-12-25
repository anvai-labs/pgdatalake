//! Opt-in counters for the reader handle that asked to wait. No identifiers,
//! payloads or references to the cache or a reservation escape into the meter.
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::time::Instant;

/// One coherent snapshot across the tasks using a metered reader handle.
/// Counts saturate. Elapsed time sums completed waits, including overlaps.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct RangeWaitStats {
    /// Subscribers admitted to an existing reservation.
    pub joined: u64,
    /// Admitted subscribers whose receiver has not yet retired.
    pub pending: u64,
    /// Producer ended, with or without publishing bytes.
    pub notified: u64,
    /// The admitted wait reached its timeout.
    pub timed_out: u64,
    /// Subscriber dropped before it observed either outcome.
    pub abandoned: u64,
    /// Aggregate time from registration through retirement.
    pub elapsed: Duration,
    /// Existing reservation was already past its shared deadline.
    pub expired: u64,
    /// Admission denied by the follower, range or demand limits.
    pub limited: u64,
    /// Successful cache rechecks after an admitted wait.
    pub recheck_hits: u64,
    /// Empty rechecks after an admitted wait. Count physical GETs separately.
    pub recheck_misses: u64,
}

/// Read-only observation for one group of reader clones.
#[derive(Clone, Default)]
pub struct RangeWaitMeter(Arc<Mutex<RangeWaitStats>>);

impl RangeWaitMeter {
    fn lock(&self) -> MutexGuard<'_, RangeWaitStats> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Observe this opening without acquiring a cache lock or resetting totals.
    #[must_use]
    pub fn stats(&self) -> RangeWaitStats {
        *self.lock()
    }

    pub(super) fn register(&self) -> Registration {
        let mut s = self.lock();
        s.joined = s.joined.saturating_add(1);
        s.pending += 1;
        Registration {
            meter: self.clone(),
            start: Instant::now(),
            outcome: None,
        }
    }

    pub(super) fn bypass(&self, expired: bool) {
        let mut s = self.lock();
        if expired {
            s.expired = s.expired.saturating_add(1);
        } else {
            s.limited = s.limited.saturating_add(1);
        }
    }

    pub(super) fn recheck(&self, hit: bool) {
        let mut s = self.lock();
        if hit {
            s.recheck_hits = s.recheck_hits.saturating_add(1);
        } else {
            s.recheck_misses = s.recheck_misses.saturating_add(1);
        }
    }
}

pub(super) enum Outcome {
    Notified,
    TimedOut,
}

pub(super) struct Registration {
    meter: RangeWaitMeter,
    start: Instant,
    pub(super) outcome: Option<Outcome>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed();
        let mut s = self.meter.lock();
        s.pending -= 1;
        s.elapsed = s.elapsed.saturating_add(elapsed);
        let counter = match self.outcome {
            Some(Outcome::Notified) => &mut s.notified,
            Some(Outcome::TimedOut) => &mut s.timed_out,
            None => &mut s.abandoned,
        };
        *counter = counter.saturating_add(1);
    }
}
