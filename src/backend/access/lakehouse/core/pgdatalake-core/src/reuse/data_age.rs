//! How long a check of a data file counts, for every process of the instance
//! (specs/lakehouse/23-reader-reuse.md §6, "Checks of data files that count
//! for a while").
//!
//! A handle asks the provider about each data file before it serves cached
//! ranges of it. Within `lakehouse.data_validation_max_age`, off unless a
//! superuser sets it, a [`Check`] any process of the instance made stands
//! for a new one. The instance cache's owner keeps them ([`Checks`]) and
//! decides nothing: [`DataAge::counts`] is the one place that does.
//!
//! The backend that prepares a scan takes the [`DataAge`] once ([`permit`]),
//! on its own thread, and parallel workers and scan helpers read under the
//! same one: neither knows the statement's kind or the write epoch.

use super::ranges::Id;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::time::Duration;

/// Nanoseconds since the machine started, the same clock in every process,
/// suspended time included. Zero where the instance cache does not exist.
pub(crate) fn now() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let time = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
        u64::try_from(time.tv_sec)
            .unwrap_or(0)
            .saturating_mul(1_000_000_000)
            .saturating_add(u64::try_from(time.tv_nsec).unwrap_or(0))
    }
    #[cfg(not(target_os = "linux"))]
    0
}

/// A request that showed a data file unchanged and readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Check {
    /// [`now`] before the request was sent; zero is no check.
    pub(crate) at: u64,
    /// The instance's write epoch the asking scan was prepared under.
    pub(crate) writes: u64,
}

/// Which checks count for one scan. A scan that must ask has one too while
/// the setting is on: it takes and records no check, and still tells the
/// owner when a data file it reads through the instance cache is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct DataAge {
    /// Nanoseconds; zero for a scan that asks about each file.
    age: u64,
    /// The instance's write epoch when the scan was prepared.
    writes: u64,
    /// When something last went wrong in the backend that prepared it.
    not_before: u64,
}

/// While a change of unknown outcome may still land, the host's epoch has
/// this bit and is each process's own count (`catalog_epoch.c`): two
/// processes may count to the same value, so none is ever compared.
const UNSETTLED: u64 = 1 << 63;

fn settled(epoch: u64) -> bool {
    epoch & UNSETTLED == 0
}

thread_local! {
    /// Zero until the host sets it: every scan asks.
    static AGE: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    static NOT_BEFORE: Cell<u64> = const { Cell::new(0) };
}

/// The host's setting, at most the ceiling of kept table answers. Read when
/// a scan is prepared. A change ends no check: the record is the instance's.
pub(crate) fn set_max_age(age: Duration) {
    AGE.set(age.min(super::table_answers::MAX_AGE));
}

/// Something went wrong in this backend: no check made so far counts for the
/// scans it prepares from now on.
pub(crate) fn end_all() {
    NOT_BEFORE.set(now());
}

/// The rule of a scan prepared now, or `None` with the setting at zero.
pub(crate) fn permit() -> Option<DataAge> {
    let age = u64::try_from(AGE.get().as_nanos()).unwrap_or(0);
    if age == 0 || !cfg!(target_os = "linux") {
        return None;
    }
    let writes = super::table_answers::epoch();
    let takes = settled(writes)
        && super::table_answers::instance_open()
        && super::scope::sharing_now()
        && !super::scope::must_ask();
    Some(DataAge {
        age: if takes { age } else { 0 },
        writes,
        not_before: NOT_BEFORE.get(),
    })
}

impl DataAge {
    /// Whether the scan takes earlier checks, and leaves its own to others.
    pub(crate) fn takes(self) -> bool {
        self.age > 0
    }

    /// Whether `check` stands for a request to the provider at `now`.
    pub(crate) fn counts(self, check: Check, now: u64) -> bool {
        check.at > self.not_before
            && check.writes == self.writes
            && now.checked_sub(check.at).is_some_and(|age| age < self.age)
    }

    /// A check about to be sent. A commit since the scan was prepared ends
    /// it for later scans, as the epoch is the older one.
    pub(crate) fn asking(self) -> Check {
        Check {
            at: now(),
            writes: self.writes,
        }
    }
}

/// The most checks the owner keeps; it forgets all of them past it.
const CHECKS_MAX: usize = 16_384;

/// The owner's record of the instance's checks, in memory only.
#[derive(Default)]
pub(crate) struct Checks {
    files: BTreeMap<Id, (u64, Box<str>, Check)>,
    doubted: u64,
}

impl Checks {
    /// Keep a check of the file's length and validator, the latest one.
    pub(crate) fn note(&mut self, id: Id, len: u64, tag: &str, check: Check) {
        // Sent before the last doubt, however late it is told.
        if check.at <= self.doubted
            || self
                .files
                .get(&id)
                .is_some_and(|(_, _, kept)| kept.at >= check.at)
        {
            return;
        }
        if self.files.len() >= CHECKS_MAX && !self.files.contains_key(&id) {
            self.files.clear();
        }
        self.files.insert(id, (len, tag.into(), check));
    }

    /// The last check of exactly this file.
    pub(crate) fn of(&self, id: &Id, len: u64, tag: &str) -> Option<Check> {
        let (seen_len, seen_tag, check) = self.files.get(id)?;
        (*seen_len == len && **seen_tag == *tag).then_some(*check)
    }

    /// A process saw a file refused, missing or changed.
    pub(crate) fn doubt(&mut self) {
        self.files.clear();
        self.doubted = now();
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "data_age_tests.rs"]
mod tests;
