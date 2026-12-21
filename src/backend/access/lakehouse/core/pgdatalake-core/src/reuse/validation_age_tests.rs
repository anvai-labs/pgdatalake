use super::*;
use ProbeOutcome::{Conflict, Verified};

#[test]
fn age_windows_are_independent_fixed_and_generation_scoped() {
    let shadow = ValidationAgeShadow::default();
    let base = Instant::now();
    let check = |sec, outcome, tag: &str| {
        let at = base + Duration::from_secs(sec);
        shadow.observe([1; 32], 32, &Arc::from(tag), at, at, outcome);
    };
    check(0, Verified, "a");
    check(299, Verified, "a");
    check(300, Verified, "a");
    check(599, Verified, "a");
    check(600, Verified, "a");
    let stats = shadow.stats();
    assert_eq!((stats.hits_300s, stats.hits_600s), (2, 3));
    check(601, Conflict, "a");
    check(602, Verified, "a");
    check(603, Verified, "b");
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
    shadow.observe(id, 32, &tag, time, later, Verified);
    shadow.observe(id, 32, &tag, time, later, Verified);
    shadow.observe(id, 32, &tag, later, later, Verified);
    let stats = shadow.stats();
    assert_eq!((stats.probes, stats.overlaps, stats.hits_300s), (3, 1, 0));
    for i in 1u32..=4096 {
        let mut other = id;
        other[..4].copy_from_slice(&i.to_le_bytes());
        shadow.observe(other, 32, &tag, later, later, Verified);
    }
    assert_eq!(shadow.stats().capacity_resets, 1);
    shadow.observe(id, 32, &tag, later, later, Verified);
    assert_eq!(shadow.stats().hits_600s, 0);
}

#[test]
fn inconclusive_attempts_clear_windows_without_a_provider_conflict() {
    use super::super::StorageError;
    for error in [
        StorageError::ReadInterrupted,
        StorageError::Http("connection closed".into()),
        StorageError::Precondition("response proof unavailable".into()),
    ] {
        let shadow = ValidationAgeShadow::default();
        let at = Instant::now();
        let tag = Arc::from("a");
        for result in [Ok(()), Err(error.into()), Ok(())] {
            shadow.observe([1; 32], 32, &tag, at, at, ProbeOutcome::classify(&result));
        }
        assert_eq!(
            shadow.stats(),
            ValidationAgeStats {
                probes: 3,
                failures: 1,
                inconclusive: 1,
                ..Default::default()
            }
        );
    }
}
