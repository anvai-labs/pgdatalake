//! Observation only: every provider check runs, including checks inside either window.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

/// Counts for one observer. A hit is a successful probe inside a modeled
/// window. A conflict is a confirmed refusal or generation change inside that window.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ValidationAgeStats {
    pub probes: u64,
    pub failures: u64,
    pub inconclusive: u64,
    pub hits_300s: u64,
    pub hits_600s: u64,
    pub conflicts_300s: u64,
    pub conflicts_600s: u64,
    pub overlaps: u64,
    pub capacity_resets: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ProbeOutcome {
    Verified,
    Conflict,
    Inconclusive,
}

impl ProbeOutcome {
    pub(super) fn classify(result: &Result<(), crate::storage::RangeFailure>) -> Self {
        use super::StorageError;
        match result {
            Ok(()) => Self::Verified,
            Err(failure)
                if failure.generation_conflict
                    || matches!(
                        failure.error,
                        StorageError::ReadDenied(_) | StorageError::NotFound(_)
                    ) =>
            {
                Self::Conflict
            }
            // Local proof failures and pre-dispatch errors are inconclusive.
            Err(_) => Self::Inconclusive,
        }
    }
}

/// Bounded counterfactual for one host authorization domain. No read path consults its answers.
#[derive(Clone, Default)]
pub struct ValidationAgeShadow(Arc<Mutex<Study>>);

pub(super) struct WeakShadow(Weak<Mutex<Study>>);

impl WeakShadow {
    pub(super) fn begin(&self, id: [u8; 32], len: u64, tag: &Arc<str>) -> Option<ProbeObservation> {
        Some(ProbeObservation {
            shadow: ValidationAgeShadow(self.0.upgrade()?),
            id,
            len,
            tag: tag.clone(),
            start: Instant::now(),
            outcome: ProbeOutcome::Inconclusive,
        })
    }
}

/// Dropping a pending read future is also a completed observation. Its
/// outcome stays inconclusive unless the provider result has arrived.
pub(super) struct ProbeObservation {
    shadow: ValidationAgeShadow,
    id: [u8; 32],
    len: u64,
    tag: Arc<str>,
    start: Instant,
    outcome: ProbeOutcome,
}

impl ProbeObservation {
    pub(super) fn finish(mut self, result: &Result<(), crate::storage::RangeFailure>) {
        self.outcome = ProbeOutcome::classify(result);
    }
}

impl Drop for ProbeObservation {
    fn drop(&mut self) {
        self.shadow.observe(
            self.id,
            self.len,
            &self.tag,
            self.start,
            Instant::now(),
            self.outcome,
        );
    }
}

#[derive(Default)]
struct Study {
    entries: BTreeMap<[u8; 32], Entry>,
    stats: ValidationAgeStats,
}

struct Entry {
    tag: Arc<str>,
    len: u64,
    end: Instant,
    anchors: [Option<Instant>; 2],
}

impl ValidationAgeShadow {
    pub(super) fn downgrade(&self) -> WeakShadow {
        WeakShadow(Arc::downgrade(&self.0))
    }

    /// Snapshot the counters. Dropping the last copy releases the entire study.
    #[must_use]
    pub fn stats(&self) -> ValidationAgeStats {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stats
    }

    pub(super) fn observe(
        &self,
        id: [u8; 32],
        len: u64,
        tag: &Arc<str>,
        start: Instant,
        end: Instant,
        outcome: ProbeOutcome,
    ) {
        let mut study = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Study { entries, stats } = &mut *study;
        stats.probes += 1;
        let verified = outcome == ProbeOutcome::Verified;
        stats.failures += u64::from(!verified);
        stats.inconclusive += u64::from(outcome == ProbeOutcome::Inconclusive);
        // A sample can complete out of order. Give overlapping observations
        // no savings credit and discard both anchors until a serial success.
        if let Some(entry) = entries.get_mut(&id).filter(|entry| start < entry.end) {
            entry.end = entry.end.max(end);
            entry.anchors = [None; 2];
            stats.overlaps += 1;
            return;
        }
        if entries.len() == 4096 && !entries.contains_key(&id) {
            entries.clear();
            stats.capacity_resets += 1;
        }
        let entry = entries.entry(id).or_insert_with(|| Entry {
            tag: tag.clone(),
            len,
            end,
            anchors: [None; 2],
        });
        if entry.len != len || entry.tag != *tag {
            entry.len = len;
            entry.tag = tag.clone();
            entry.anchors = [None; 2];
        }
        entry.end = end;
        for (i, (seconds, hits, conflicts)) in [
            (300, &mut stats.hits_300s, &mut stats.conflicts_300s),
            (600, &mut stats.hits_600s, &mut stats.conflicts_600s),
        ]
        .into_iter()
        .enumerate()
        {
            let valid = entry.anchors[i]
                .is_some_and(|anchor| start.duration_since(anchor) < Duration::from_secs(seconds));
            if valid {
                if verified {
                    *hits += 1;
                } else if outcome == ProbeOutcome::Conflict {
                    *conflicts += 1;
                }
            }
            if !verified {
                entry.anchors[i] = None;
            } else if !valid {
                entry.anchors[i] = Some(start);
            }
        }
    }
}

#[cfg(test)]
#[path = "validation_age_tests.rs"]
mod tests;
