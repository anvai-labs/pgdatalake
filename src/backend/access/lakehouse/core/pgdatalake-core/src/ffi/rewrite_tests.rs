use super::rewrite::*;

#[test]
fn thresholds_are_inclusive_and_large_files_stay_put() {
    let options = Limits {
        min_files: 3,
        min_bytes: 60,
        max_file: 30,
    };
    assert!(options.select(30));
    assert!(!options.select(31));
    assert!(options.eligible(3, 60));
    assert!(!options.eligible(2, 60));
    assert!(!options.eligible(3, 59));
}

#[test]
fn replay_requires_the_exact_parent_and_operation() {
    assert!(matches_rewrite(
        Some(21),
        "replace",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(20),
        "replace",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(21),
        "append",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(21),
        "replace",
        Some("other"),
        21,
        "work"
    ));
}
