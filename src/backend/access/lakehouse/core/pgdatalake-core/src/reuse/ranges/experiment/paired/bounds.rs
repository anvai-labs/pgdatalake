//! A diagnostic proposal only. Three pairs cannot prove privacy.
pub(super) const PAIRS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Decision {
    Within,
    Outside,
    Inconclusive,
}

pub(super) fn screen(pairs: &[(u64, u64)]) -> Decision {
    if pairs.len() != PAIRS || pairs.iter().any(|&(a, b)| a == 0 || b == 0) {
        return Decision::Inconclusive;
    }
    // Integer ticks make this equivalent to 20 * delta > min
    // without overflowing for widely separated durations.
    if pairs.iter().any(|&(a, b)| a.abs_diff(b) > a.min(b) / 20) {
        Decision::Outside
    } else {
        Decision::Within
    }
}

#[test]
fn only_complete_positive_pairs_can_decide() {
    use Decision::{Inconclusive, Outside, Within};
    assert_eq!(screen(&[(100, 105); 3]), Within);
    assert_eq!(screen(&[(105, 100); 3]), Within);
    assert_eq!(screen(&[(100, 105), (106, 100), (101, 100)]), Outside);
    assert_eq!(screen(&[(100, 106), (105, 100), (101, 100)]), Outside);
    assert_eq!(screen(&[(100, 100); 4]), Inconclusive);
    assert_eq!(screen(&[(u64::MAX, 1); 3]), Outside);
    assert_eq!(screen(&[(u64::MAX, u64::MAX - 1); 3]), Within);
    for bad in [(0, 1), (1, 0)] {
        assert_eq!(screen(&[(100, 200), (100, 101), bad]), Inconclusive);
    }
}
