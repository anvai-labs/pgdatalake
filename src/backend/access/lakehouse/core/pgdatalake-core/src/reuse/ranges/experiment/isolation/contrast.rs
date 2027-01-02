//! Three observations of one ordered pair of states for one demand and metric.
#[derive(Debug)]
pub(super) struct Contrast {
    pub(super) pairs: [(u64, u64); 3],
    pub(super) outside: [bool; 3],
}

impl Contrast {
    /// Minimum, median and maximum of left minus right.
    pub(super) fn delta(&self) -> [i128; 3] {
        let mut delta = self.pairs.map(|(a, b)| i128::from(a) - i128::from(b));
        delta.sort_unstable();
        delta
    }
}

pub(super) fn compare(pairs: [(u64, u64); 3], bps: u16) -> Option<Contrast> {
    if bps > 10_000 || pairs.iter().any(|&(a, b)| a == 0 || b == 0) {
        return None;
    }
    // Widen before multiplying. Equality is inside the supplied budget.
    let outside = pairs
        .map(|(a, b)| 10_000 * u128::from(a.abs_diff(b)) > u128::from(bps) * u128::from(a.min(b)));
    Some(Contrast { pairs, outside })
}

#[test]
fn invalid_duration_or_budget_invalidates_all_attempts() {
    for bad in [(0, 1), (1, 0)] {
        for attempt in 0..3 {
            let mut pairs = [(1, 2); 3];
            pairs[attempt] = bad;
            assert!(compare(pairs, 0).is_none());
        }
    }
    assert!(compare([(1, 1); 3], 10_001).is_none());
}

#[test]
fn the_shorter_duration_sets_the_boundary_in_either_direction() {
    let pairs = [(1010, 1000), (990, 1000), (1000, 1010)];
    let result = compare(pairs, 100).unwrap();
    assert_eq!(result.pairs, pairs);
    assert_eq!(result.outside, [false, true, false]);
    assert_eq!(result.delta(), [-10, -10, 10]);
    let reversed = pairs.map(|(a, b)| (b, a));
    let other = compare(reversed, 100).unwrap();
    assert_eq!(other.outside, result.outside);
    assert_eq!(other.delta(), [-10, 10, 10]);
    assert_eq!(compare(pairs, 200).unwrap().outside, [false; 3]);
}

#[test]
fn one_excess_survives_a_zero_median() {
    let pairs = [(1000, 1000), (1000, 1000), (1011, 1000)];
    let result = compare(pairs, 100).unwrap();
    assert_eq!(result.outside, [false, false, true]);
    assert_eq!(result.delta(), [0, 0, 11]);
    assert_eq!(compare(pairs, 0).unwrap().outside, result.outside);
}

#[test]
fn products_and_signed_differences_cover_the_full_duration_range() {
    let max = u64::MAX;
    let pairs = [(max, 1), (1, max), (max / 2, max - 1)];
    let result = compare(pairs, 10_000).unwrap();
    assert_eq!(result.outside, [true, true, false]);
    let span = i128::from(max) - 1;
    assert_eq!(result.delta(), [-span, -(span / 2), span]);
    assert_eq!(
        compare([(max / 2, max); 3], 10_000).unwrap().outside,
        [true; 3]
    );
}
