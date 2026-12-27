use anvai_io_plan::grouped_keys::{equality_overlap, EqualityFilter, FilterPass};

fn scan(expression: u32, class: u32, passed: u64, removed: u64) -> EqualityFilter {
    EqualityFilter {
        expression,
        class,
        rows: FilterPass { passed, removed },
    }
}

#[test]
fn equal_marginals_can_agree_be_disjoint_or_be_unrelated() {
    let a = scan(7, 3, 50, 50);
    assert_eq!(equality_overlap(100, &mut [a, a]), Some(50..=50));
    assert_eq!(
        equality_overlap(100, &mut [a, scan(7, 9, 50, 50)]),
        Some(0..=0)
    );
    assert_eq!(
        equality_overlap(100, &mut [a, scan(8, 3, 50, 50)]),
        Some(0..=50)
    );
}

#[test]
fn intersect_partial_evidence_once_per_predicate() {
    let a = scan(1, 1, 6, 2);
    let b = scan(1, 1, 5, 3);
    let c = scan(2, 1, 8, 2);
    assert_eq!(equality_overlap(10, &mut [a, b]), Some(6..=7));
    for mut refs in [[b, c, a], [c, a, b], [a, b, c]] {
        assert_eq!(equality_overlap(10, &mut refs), Some(4..=7));
    }
}

#[test]
fn invalid_evidence_abstains_even_after_a_disjoint_pair() {
    let a = scan(1, 1, 5, 5);
    let b = scan(1, 2, 4, 6);
    assert_eq!(equality_overlap(10, &mut [a]), None);
    assert_eq!(equality_overlap(0, &mut [a, b]), None);
    for bad in [
        scan(0, 1, 1, 9),
        scan(1, 0, 1, 9),
        scan(1, 1, 4, 6),
        scan(1, 3, 2, 8),
        scan(2, 1, 10, 1),
        scan(2, 1, 1, 11),
    ] {
        assert_eq!(equality_overlap(10, &mut [a, b, bad]), None);
    }
    let all = scan(1, 1, u64::MAX, 0);
    assert_eq!(
        equality_overlap(u64::MAX, &mut [all, all]),
        Some(u64::MAX..=u64::MAX)
    );
    assert_eq!(
        equality_overlap(u64::MAX, &mut [all, scan(1, 2, 1, 0)]),
        None
    );
}
