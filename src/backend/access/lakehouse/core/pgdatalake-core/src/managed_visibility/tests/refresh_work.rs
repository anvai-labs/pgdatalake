//! Compare host-qualified evidence maintenance options in shadow only.
//! A profile is supplied for one decision and one demand horizon. This
//! module neither authorizes reuse nor dispatches work.

use anvai_io_plan::work::{estimate, Amount, Work};

/// The host certifies a prior summary and any reusable contributions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Prior {
    Unavailable,
    Identical,
    Changed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Alternative {
    Abstain,
    Reuse,
    Partial,
    Rebuild,
}

/// Comparable end-to-end work in requests, fetched bytes and decoded rows.
/// Include setup and validation on the pass that incurs them. Other Work
/// fields are outside this comparison. Peak bytes are a cap, not a price.
#[derive(Clone, Copy, Debug)]
pub struct Profile {
    pub first: Work,
    pub repeat: Work,
    pub peak_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub struct Assessment {
    pub uses: Option<u64>,
    pub memory_limit: u64,
    /// Existing host behavior. It requires no grant from this comparison.
    pub baseline: Profile,
    pub reuse: Profile,
    pub partial: Profile,
    pub rebuild: Profile,
}

impl Profile {
    fn totals(self, uses: u64) -> Option<[u64; 3]> {
        let work = estimate(Some(uses), self.first, self.repeat);
        match (work.requests, work.fetched_bytes, work.decoded_rows) {
            (Amount::Known(r), Amount::Known(b), Amount::Known(n)) => Some([r, b, n]),
            _ => None,
        }
    }
}

fn no_worse(a: [u64; 3], b: [u64; 3]) -> bool {
    a.iter().zip(&b).all(|(x, y)| x <= y)
}

/// Recommend only a strict improvement over the baseline, no worse than
/// any other eligible option. Prefer retained work on an exact tie between
/// candidates. Missing costs or unresolved tradeoffs mean abstention.
#[must_use]
pub fn assess(prior: Prior, input: &Assessment) -> Alternative {
    use Alternative::{Abstain, Partial, Rebuild, Reuse};

    let Some(uses @ 1..) = input.uses else {
        return Abstain;
    };
    let Some(baseline) = input.baseline.totals(uses) else {
        return Abstain;
    };
    let retained = match prior {
        Prior::Unavailable => None,
        Prior::Identical => Some((Reuse, input.reuse)),
        Prior::Changed => Some((Partial, input.partial)),
    };
    let mut best = None;
    for (action, profile) in retained.into_iter().chain([(Rebuild, input.rebuild)]) {
        let Some(peak) = profile.peak_bytes else {
            return Abstain;
        };
        if peak > input.memory_limit {
            continue;
        }
        let Some(cost) = profile.totals(uses) else {
            return Abstain;
        };
        if let Some((_, previous)) = best {
            if no_worse(previous, cost) {
                continue;
            }
            if !no_worse(cost, previous) {
                return Abstain;
            }
        }
        best = Some((action, cost));
    }
    match best {
        Some((action, cost)) if cost != baseline && no_worse(cost, baseline) => action,
        _ => Abstain,
    }
}
