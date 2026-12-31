//! Statement-level shadow estimates for a caller-certified full read.
//! The host binds execution scope. This module never inspects a PostgreSQL plan.

#![cfg(feature = "host-integration")]

pub mod file_pass;
pub mod projected_range;

use std::collections::BTreeSet;

use serde::Deserialize;

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FullPassScope {
    /// Identifies the authorized visibility context.
    pub visibility: String,
    /// Identifies pins, field IDs, predicates, demand and input multiplicities.
    pub coverage: String,
    /// Identifies engine, storage route, cache state, read policy and settings.
    pub reader_profile: String,
}

fn valid_scope_key(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256
}

impl FullPassScope {
    fn valid(&self) -> bool {
        [&self.visibility, &self.coverage, &self.reader_profile]
            .iter()
            .all(|value| valid_scope_key(value))
    }
}

#[derive(Deserialize)]
pub struct FullPassObservation {
    pub scope: FullPassScope,
    pub execution_id: String,
    pub completed_full_pass: bool,
    pub logical_requests: Option<i64>,
    pub body_bytes: Option<i64>,
}

#[derive(Deserialize)]
pub struct FullPassHistory {
    pub target: FullPassScope,
    pub samples: Vec<FullPassObservation>,
}

/// Marginal upper medians across distinct, complete and comparable attempts.
#[derive(Default, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct FullPassEstimate {
    pub matching_samples: u32,
    pub logical_requests: i64,
    pub body_bytes: i64,
}

impl FullPassHistory {
    #[must_use]
    pub fn estimate(&self) -> Option<FullPassEstimate> {
        if !self.target.valid() || self.samples.len() > 64 {
            return None;
        }
        let mut seen = BTreeSet::new();
        let mut requests = Vec::new();
        let mut bytes = Vec::new();
        for sample in &self.samples {
            if sample.scope != self.target || !sample.completed_full_pass {
                continue;
            }
            let (Some(r), Some(b)) = (sample.logical_requests, sample.body_bytes) else {
                continue;
            };
            if r < 0
                || b < 0
                || (r == 0 && b > 0)
                || sample.execution_id.trim().is_empty()
                || sample.execution_id.len() > 256
            {
                return None;
            }
            if !seen.insert(&sample.execution_id) {
                return None;
            }
            requests.push(r);
            bytes.push(b);
        }
        if requests.is_empty() {
            return None;
        }
        requests.sort_unstable();
        bytes.sort_unstable();
        let median = requests.len() / 2;
        Some(FullPassEstimate {
            matching_samples: u32::try_from(requests.len()).ok()?,
            logical_requests: requests[median],
            body_bytes: bytes[median],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope(coverage: &str) -> FullPassScope {
        FullPassScope {
            visibility: "role+cut".into(),
            coverage: coverage.into(),
            reader_profile: "cold".into(),
        }
    }

    fn sample(id: &str, coverage: &str, complete: bool, count: i64) -> FullPassObservation {
        FullPassObservation {
            scope: scope(coverage),
            execution_id: id.into(),
            completed_full_pass: complete,
            logical_requests: Some(count),
            body_bytes: Some(10 * count),
        }
    }

    #[test]
    fn ignores_censored_and_unmatched_reads_and_declines_duplicate_attempts() {
        let mut evidence = FullPassHistory {
            target: scope("a"),
            samples: vec![
                sample("first", "a", true, 4),
                sample("second", "a", true, 5),
                sample("wrong pin", "b", true, 100),
                sample("timeout", "a", false, 50),
            ],
        };
        assert_eq!(
            evidence.estimate(),
            Some(FullPassEstimate {
                matching_samples: 2,
                logical_requests: 5,
                body_bytes: 50
            })
        );
        evidence.samples.push(sample("first", "a", true, 4));
        assert_eq!(evidence.estimate(), None);
        evidence.target = scope("missing");
        assert_eq!(evidence.estimate(), None);
    }
}
