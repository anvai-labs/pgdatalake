use super::*;

#[test]
fn age_windows_are_independent_fixed_and_generation_scoped() {
    let shadow = ValidationAgeShadow::default();
    let base = Instant::now();
    let check = |sec, ok, tag: &str| {
        let at = base + Duration::from_secs(sec);
        shadow.observe([1; 32], 32, &Arc::from(tag), at, at, ok);
    };
    check(0, true, "a");
    check(299, true, "a");
    check(300, true, "a");
    check(599, true, "a");
    check(600, true, "a");
    let stats = shadow.stats();
    assert_eq!((stats.hits_300s, stats.hits_600s), (2, 3));
    check(601, false, "a");
    check(602, true, "a");
    check(603, true, "b");
    let stats = shadow.stats();
    assert_eq!((stats.conflicts_300s, stats.conflicts_600s), (1, 1));
    assert_eq!((stats.hits_300s, stats.hits_600s), (2, 3));
}

#[test]
fn overlaps_reset_windows_and_capacity_is_bounded() {
    let shadow = ValidationAgeShadow::default();
    let tag = Arc::from("tag");
    let time = Instant::now();
    let later = time + Duration::from_secs(2);
    let id = [0; 32];
    shadow.observe(id, 32, &tag, time, later, true);
    shadow.observe(id, 32, &tag, time, later, true);
    shadow.observe(id, 32, &tag, later, later, true);
    let stats = shadow.stats();
    assert_eq!((stats.probes, stats.overlaps, stats.hits_300s), (3, 1, 0));
    for i in 1u32..=4096 {
        let mut other = id;
        other[..4].copy_from_slice(&i.to_le_bytes());
        shadow.observe(other, 32, &tag, later, later, true);
    }
    assert_eq!(shadow.stats().capacity_resets, 1);
    shadow.observe(id, 32, &tag, later, later, true);
    assert_eq!(shadow.stats().hits_600s, 0);
}
