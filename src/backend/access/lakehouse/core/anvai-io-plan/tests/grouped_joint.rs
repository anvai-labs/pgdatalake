use anvai_io_plan::grouped_keys::{covered_overlap, Membership};

fn counts(total: u64, covered: u64) -> Membership {
    Membership { total, covered }
}

#[test]
fn enumeration_matches_extremes_over_every_unobserved_assignment() {
    // Enumerate all three-filter populations on four keys, including
    // collisions, absent classes and zero or complete coverage.
    for n in 0..=4 {
        let prefix = (1_u64 << n) - 1;
        let mut outcomes = std::collections::BTreeMap::new();
        for bits in 0..4096_u64 {
            let masks = [bits & 15, (bits >> 4) & 15, bits >> 8];
            let both = masks[0] & masks[1] & masks[2];
            let cardinality = |v: u64| u64::from(v.count_ones());
            let key = (
                cardinality(both & prefix),
                masks.map(|v| (cardinality(v), cardinality(v & prefix))),
            );
            let value = cardinality(both);
            let pair = outcomes.entry(key).or_insert((value, value));
            pair.0 = pair.0.min(value);
            pair.1 = pair.1.max(value);
        }
        for ((common, stats), (lo, hi)) in outcomes {
            let refs = stats.map(|(all, part)| counts(all, part));
            assert_eq!(covered_overlap(4, n, common, &refs), Some(lo..=hi));
        }
    }
}

#[test]
fn rejects_impossible_joint_evidence_even_when_an_earlier_filter_is_empty() {
    let c = counts(4, 3);
    assert!(covered_overlap(0, 0, 0, &[counts(0, 0); 2]).is_none());
    assert!(covered_overlap(8, 4, 2, &[c]).is_none());
    assert!(covered_overlap(8, 9, 2, &[c, c]).is_none());
    assert!(covered_overlap(8, 4, 1, &[c, c]).is_none());
    assert!(covered_overlap(8, 4, 4, &[c, c]).is_none());
    for bad in [counts(2, 3), counts(8, 3), counts(5, 5)] {
        assert!(covered_overlap(8, 4, 0, &[counts(0, 0), c, bad]).is_none());
    }
    let m = u64::MAX;
    assert_eq!(
        covered_overlap(m, m - 1, m - 1, &[counts(m, m - 1); 3]),
        Some(m..=m)
    );
}
