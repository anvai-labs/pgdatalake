//! Cumulative physical work for a host-supplied sequence of similar passes.
//!
//! This arithmetic has no knowledge of storage, authorization or join
//! semantics. Count each component once, separating a shared producer from
//! consumers of its buffered result. A peak resource limit is not additive.

/// One nonnegative measure. Known values can themselves be estimates.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Amount {
    /// A required value is missing.
    #[default]
    Unknown,
    /// The supplied estimate or computed total in this field's units.
    Known(u64),
    /// A contributing term already exceeds the representable range.
    Overflow,
}

impl Amount {
    fn accumulate(self, repeat: Self, repeats: u64) -> Self {
        use Amount::{Known, Overflow, Unknown};
        if repeats == 0 {
            return self;
        }
        // A known overflow is decisive even if the other nonnegative
        // term is unavailable.
        let repeated = match repeat {
            Known(n) => n.checked_mul(repeats).map_or(Overflow, Known),
            value => value,
        };
        match (self, repeated) {
            (Overflow, _) | (_, Overflow) => Overflow,
            (Unknown, _) | (_, Unknown) => Unknown,
            (Known(a), Known(b)) => a.checked_add(b).map_or(Overflow, Known),
        }
    }
}

/// Additive measures for one component. Absent evidence defaults to unknown.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Work {
    pub requests: Amount,
    pub fetched_bytes: Amount,
    pub decoded_bytes: Amount,
    pub rows_inspected: Amount,
    pub rows_emitted: Amount,
    pub temp_read_bytes: Amount,
    pub temp_written_bytes: Amount,
}

/// Combine the first pass with the remaining passes at a stable repeat cost.
/// An unknown pass count leaves all totals unknown. Zero passes do no work.
/// The caller must split runs with different repeat behavior or withhold
/// the affected measures.
#[must_use]
pub fn estimate(passes: Option<u64>, first: Work, repeat: Work) -> Work {
    let total = |a: Amount, b| match passes {
        None => Amount::Unknown,
        Some(0) => Amount::Known(0),
        Some(n) => a.accumulate(b, n - 1),
    };
    Work {
        requests: total(first.requests, repeat.requests),
        fetched_bytes: total(first.fetched_bytes, repeat.fetched_bytes),
        decoded_bytes: total(first.decoded_bytes, repeat.decoded_bytes),
        rows_inspected: total(first.rows_inspected, repeat.rows_inspected),
        rows_emitted: total(first.rows_emitted, repeat.rows_emitted),
        temp_read_bytes: total(first.temp_read_bytes, repeat.temp_read_bytes),
        temp_written_bytes: total(first.temp_written_bytes, repeat.temp_written_bytes),
    }
}
