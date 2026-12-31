//! Shadow cardinality for one strict integer equijoin. Hosts supply local
//! evidence for both inputs, including multiplicities and NULL mass.

#![cfg(feature = "host-integration")]

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use crate::float_conv::{i128_to_f64, u128_to_f64, usize_to_f64};

/// PostgreSQL ANALYZE targets allow up to 10,000 statistics entries.
const MAX_STATS: usize = 10_001;
/// A bounded diagnostic for small build domains, including their duplicates.
pub const MAX_BUILD_KEYS: usize = 4096;

/// Supply one frequency per distinct fact key, including a NULL bucket
/// when present. The host must certify both inputs for the same query
/// scope. Equality with an independent row total checks accounting only.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegerJoinCounts {
    pub fact_rows: u64,
    pub complete_counts: Vec<(Option<i64>, u64)>,
    pub build_keys: Vec<Option<i64>>,
}

fn complete_groups<K: Copy + Ord>(
    rows: u64,
    groups: &[(Option<K>, u64)],
) -> Option<BTreeMap<Option<K>, u64>> {
    if groups.len() > MAX_STATS {
        return None;
    }
    let mut frequencies = BTreeMap::new();
    let mut total = 0_u64;
    for &(key, count) in groups {
        if count == 0 || frequencies.insert(key, count).is_some() {
            return None;
        }
        total = total.checked_add(count)?;
    }
    (total == rows).then_some(frequencies)
}

// Each validated side has at most u64::MAX rows. The Cartesian product
// fits u128, including when all rows on each side have the same key.
fn strict_pairs<K: Ord>(
    left: &BTreeMap<Option<K>, u64>,
    right: impl Iterator<Item = (Option<K>, u64)>,
) -> u128 {
    right
        .filter(|(key, _)| key.is_some())
        .filter_map(|(key, n)| Some(u128::from(*left.get(&key)?) * u128::from(n)))
        .sum()
}

impl IntegerJoinCounts {
    /// Count strict equality pairs before rounding to the host's float8.
    #[must_use]
    pub fn pairs(&self) -> Option<u128> {
        if self.build_keys.len() > MAX_BUILD_KEYS {
            return None;
        }
        let left = complete_groups(self.fact_rows, &self.complete_counts)?;
        Some(strict_pairs(
            &left,
            self.build_keys.iter().map(|&key| (key, 1)),
        ))
    }
}

// A NULL in either component cannot match. Pool such rows in one bucket.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PairCounts {
    rows: u64,
    groups: Vec<(Option<[i64; 2]>, u64)>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum IntegerJoinEvidence {
    Counts(IntegerJoinCounts),
    Sample(IntegerJoinSample),
    Composite { left: PairCounts, right: PairCounts },
}

impl IntegerJoinEvidence {
    pub(crate) fn estimated_pairs(&self) -> Option<f64> {
        // The diagnostic SQL result is float8: a count rounds to the nearest.
        match self {
            Self::Counts(counts) => counts.pairs().map(u128_to_f64),
            Self::Sample(sample) => sample.estimated_pairs(),
            Self::Composite { left, right } => {
                let counts = complete_groups(left.rows, &left.groups)?;
                let build = complete_groups(right.rows, &right.groups)?;
                Some(u128_to_f64(strict_pairs(&counts, build.into_iter())))
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegerJoinSample {
    pub fact_rows: f64,
    pub null_fraction: f64,
    pub common_keys: Vec<i64>,
    pub common_frequencies: Vec<f64>,
    pub histogram: Vec<i64>,
    pub build_keys: Vec<Option<i64>>,
}

impl IntegerJoinSample {
    /// Estimate pairs using MCV probability mass and equal-depth histogram
    /// bins. Non-MCV integer positions within a bin share its mass uniformly.
    /// A missing estimate cannot certify empty output or exclude storage.
    #[must_use]
    pub fn estimated_pairs(&self) -> Option<f64> {
        let valid_fraction = |v: f64| (0.0..=1.0).contains(&v);
        if !self.fact_rows.is_finite()
            || self.fact_rows < 0.0
            || !valid_fraction(self.null_fraction)
            || self.common_keys.len() != self.common_frequencies.len()
            || self.common_keys.len() > MAX_STATS
            || self.histogram.len() > MAX_STATS
            || self.build_keys.len() > MAX_BUILD_KEYS
            // ANALYZE picks ranks after removing MCVs. Values can tie,
            // but a histogram requires at least two distinct values.
            || !self.histogram.is_sorted()
            || (!self.histogram.is_empty() && self.histogram.first() == self.histogram.last())
        {
            return None;
        }
        let mut counts = BTreeMap::<i64, u32>::new();
        for &key in self.build_keys.iter().flatten() {
            *counts.entry(key).or_default() += 1;
        }
        let mut common = BTreeSet::new();
        let mut mass = self.null_fraction;
        let mut weighted = 0.0;
        for (&key, &freq) in self.common_keys.iter().zip(&self.common_frequencies) {
            if !valid_fraction(freq)
                || !common.insert(key)
                || self.histogram.binary_search(&key).is_ok()
            {
                return None;
            }
            mass += freq;
            weighted += freq * f64::from(counts.remove(&key).unwrap_or(0));
        }
        // pg_statistic stores fractions as float4. Allow their rounding error.
        let tolerance = f64::from(f32::EPSILON) * 2.0;
        if mass > 1.0 + tolerance {
            return None;
        }
        let residual = (1.0 - mass).max(0.0);
        if !counts.is_empty() {
            // Even a sample composed entirely of MCVs cannot establish the
            // frequency of an unseen key on another file of this snapshot.
            if residual <= tolerance || self.histogram.len() < 2 {
                return None;
            }
            let last = *self.histogram.last()?;
            if *counts.first_key_value()?.0 < self.histogram[0]
                || *counts.last_key_value()?.0 > last
            {
                // Sample endpoints cannot prove the tails are empty.
                return None;
            }
            let bins = self.histogram.len() - 1;
            let bin_mass = residual / usize_to_f64(bins);
            for (i, pair) in self.histogram.windows(2).enumerate() {
                // Each tied interval puts its own mass on the shared key.
                // Other bins are half-open except the final bin by position:
                // the maximum may itself repeat.
                let lo = pair[0];
                let hi = if lo == pair[1] || i + 1 == bins {
                    pair[1]
                } else {
                    pair[1] - 1
                };
                let occurrences: u32 = counts.range(lo..=hi).map(|(_, count)| *count).sum();
                if occurrences == 0 {
                    continue;
                }
                // Interpolation is approximate. Subtract keys in i128 first.
                let slots =
                    i128::from(hi) - i128::from(lo) + 1 - common.range(lo..=hi).count() as i128;
                debug_assert!(slots > 0);
                weighted += bin_mass * f64::from(occurrences) / i128_to_f64(slots);
            }
        }
        let estimate = weighted * self.fact_rows;
        estimate.is_finite().then_some(estimate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composite_counts_require_complete_correlated_keys() {
        let estimate = |text: &str| {
            serde_json::from_str::<IntegerJoinEvidence>(text)
                .ok()?
                .estimated_pairs()
        };
        let input = r#"{"left":{"rows":9,"groups":[[[1,2],3],[[2,1],4],[null,2]]},
            "right":{"rows":9,"groups":[[[2,1],5],[[1,2],2],[null,2]]}}"#;
        assert_eq!(estimate(input), Some(26.0));
        // Identical first and second domains cannot prove any overlap.
        let crossed = input.replace("[[2,1],5],[[1,2],2]", "[[2,2],5],[[1,1],2]");
        assert_eq!(estimate(&crossed), Some(0.0));
        for bad in [
            input.replace("[[1,2],3]", "[[2,1],3]"),
            input.replace("[[2,1],5]", "[[1,2],5]"),
            input.replace("[1,2]", "[1,null]"),
            input.replace("[1,2]", "[1,2,3]"),
            input.replace("null,2", "null,0"),
            input.replace("],5", "],6"),
            input.replace("],3", "],2"),
            input.replace("\"left\"", "\"build_keys\":[],\"left\""),
        ] {
            assert_eq!(estimate(&bad), None);
        }
    }

    #[test]
    fn complete_counts_validate_mass_and_multiplicity() {
        let mut counts = IntegerJoinCounts {
            fact_rows: u64::MAX,
            complete_counts: vec![(Some(i64::MIN), u64::MAX)],
            build_keys: vec![Some(i64::MIN); MAX_BUILD_KEYS],
        };
        assert_eq!(
            counts.pairs(),
            Some(u128::from(u64::MAX) * MAX_BUILD_KEYS as u128)
        );
        counts.build_keys.push(None);
        assert_eq!(counts.pairs(), None);
        counts.build_keys.clear();
        counts.complete_counts.push((None, 1));
        assert_eq!(counts.pairs(), None);
        counts.fact_rows = 2;
        for key in [Some(1), None] {
            counts.complete_counts = vec![(key, 1), (key, 1)];
            assert_eq!(counts.pairs(), None);
        }
        counts.complete_counts = vec![(Some(1), 2), (None, 0)];
        assert_eq!(counts.pairs(), None);
        counts.complete_counts = (0..=MAX_STATS)
            .map(|k| (Some(i64::try_from(k).unwrap()), 1))
            .collect();
        counts.fact_rows = counts.complete_counts.len() as u64;
        assert_eq!(counts.pairs(), None);
        counts.complete_counts.clear();
        counts.fact_rows = 0;
        assert_eq!(counts.pairs(), Some(0));
    }

    #[test]
    fn mixed_evidence_cannot_fall_back_to_a_sample() {
        let mixed = r#"{"fact_rows":10,"complete_counts":[],"build_keys":[1],
            "null_fraction":0,"common_keys":[1],"common_frequencies":[1],"histogram":[]}"#;
        assert!(serde_json::from_str::<IntegerJoinEvidence>(mixed).is_err());
    }

    fn sample(keys: &[Option<i64>]) -> IntegerJoinSample {
        IntegerJoinSample {
            fact_rows: 1000.0,
            null_fraction: 0.1,
            common_keys: vec![2],
            common_frequencies: vec![0.3],
            histogram: vec![0, 4, 7],
            build_keys: keys.to_vec(),
        }
    }

    #[test]
    fn accounts_for_duplicates_nulls_and_common_keys_inside_bins() {
        let mixed = sample(&[Some(0), Some(2), Some(2), Some(4), None]);
        assert!((mixed.estimated_pairs().unwrap() - 775.0).abs() < 1e-8);
        assert_eq!(sample(&[None]).estimated_pairs(), Some(0.0));
    }

    #[test]
    fn repeated_bounds_preserve_bin_mass_and_build_multiplicity() {
        let mut s = sample(&[Some(0), Some(4), Some(4), Some(7), Some(2), None]);
        s.histogram = vec![0, 0, 4, 4, 7, 7];
        // Five bins of 120 rows each. The positive-width bins cover
        // {0,1,3} and {4,5,6}. Only the final point bin owns 7.
        let expected = 160.0 + 2.0 * 160.0 + 120.0 + 300.0;
        assert!((s.estimated_pairs().unwrap() - expected).abs() < 1e-8);
        s.build_keys = (0..=7).map(Some).collect();
        assert!((s.estimated_pairs().unwrap() - 900.0).abs() < 1e-8);
        s.build_keys.push(Some(8));
        assert_eq!(s.estimated_pairs(), None);
    }

    #[test]
    fn ties_at_integer_extremes_do_not_overflow_or_drop_mass() {
        let mut s = sample(&[Some(i64::MIN), Some(i64::MAX)]);
        s.histogram = vec![i64::MIN, i64::MIN, i64::MAX, i64::MAX, i64::MAX];
        assert!((s.estimated_pairs().unwrap() - 450.0).abs() < 1e-8);
    }

    #[test]
    fn declines_invalid_residual_histograms() {
        let mut s = sample(&[Some(1)]);
        for bounds in [
            vec![0, 4, 3, 7],
            vec![1],
            vec![1, 1, 1],
            vec![0, 2, 7], // 2 is already a most-common key.
            vec![0, 2, 2, 7],
        ] {
            s.histogram = bounds;
            assert_eq!(s.estimated_pairs(), None);
        }
    }

    #[test]
    fn declines_unknown_residuals_and_handles_extreme_bounds() {
        assert_eq!(sample(&[Some(8)]).estimated_pairs(), None);
        let mut s = sample(&[Some(2)]);
        s.histogram.clear();
        assert_eq!(s.estimated_pairs(), Some(300.0));
        s.build_keys = vec![Some(1)];
        assert_eq!(s.estimated_pairs(), None);
        s.histogram = vec![i64::MIN, i64::MAX];
        assert!(s.estimated_pairs().unwrap() > 0.0);
        s.common_frequencies[0] = 0.9;
        assert_eq!(s.estimated_pairs(), None);
        s.common_frequencies[0] = 0.3;
        s.histogram = vec![1, 1];
        assert_eq!(s.estimated_pairs(), None);
    }
}
