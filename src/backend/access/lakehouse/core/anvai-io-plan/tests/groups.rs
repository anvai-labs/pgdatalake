use anvai_io_plan::parquet::groups::{GroupPolicy, RangeQuote, WholeGroup};

#[test]
fn quote_surviving_ranges_before_replacing_them() {
    let leaves = [4..504, 504..1004, 1024..1524];
    let plan = GroupPolicy::from_settings(10, 9500)
        .plan(&leaves, 4..1534, 1534, true)
        .unwrap();
    assert_eq!(
        plan.demand,
        RangeQuote {
            ranges: 3,
            bytes: 1500
        }
    );
    assert_eq!(
        plan.union,
        RangeQuote {
            ranges: 2,
            bytes: 1500
        }
    );
    assert_eq!(plan.whole, WholeGroup::Selected);
    assert_eq!(plan.windows, vec![4..1534]);
    let plan = GroupPolicy::from_settings(20, 9500)
        .plan(&leaves, 4..1534, 1534, false)
        .unwrap();
    assert_eq!(plan.windows, vec![4..1524]);
    assert_eq!(
        plan.union,
        RangeQuote {
            ranges: 1,
            bytes: 1520
        }
    );
    assert_eq!(plan.whole, WholeGroup::Redundant);
    let plan = GroupPolicy::default()
        .plan(&leaves, 4..1534, 1534, false)
        .unwrap();
    assert_eq!(plan.windows, leaves);
    assert_eq!(plan.whole, WholeGroup::Disabled);
}

#[test]
fn reject_invalid_unbounded_and_overlapping_geometry() {
    let policy = GroupPolicy::from_settings(65536, 0);
    for chunks in [
        [3..4, 4..5],
        [4..6, 5..8],
        [6..7, 4..5],
        [4..4, 5..6],
        [4..6, 7..10],
    ] {
        assert!(policy.plan(&chunks, 4..9, 9, true).is_none());
    }
    let end = u64::MAX;
    let chunks = [4..5, end - 2..end];
    assert!(policy.plan(&chunks, 4..end, end - 1, true).is_none());
    let plan = policy.plan(&chunks, 4..end, end, true).unwrap();
    assert_eq!(plan.windows, chunks);
    assert_eq!(plan.whole, WholeGroup::WindowLimit);
    assert!(policy.plan(&[4..6, 6..end], 4..end, end, true).is_none());
}

#[test]
fn cumulative_gap_and_total_window_are_separate_caps() {
    let rule = GroupPolicy::from_settings(65536, 0);
    let plan = rule
        .plan(&[4..5, 65541..65542, 65543..65544], 4..65544, 65544, false)
        .unwrap();
    assert_eq!(plan.windows, [4..65542, 65543..65544]);
    assert_eq!(plan.whole, WholeGroup::ExtraLimit);
    let plan = rule
        .plan(&[4..5, 6..1_048_581], 4..1_048_581, 1_048_581, true)
        .unwrap();
    assert_eq!(plan.union, plan.demand);
    assert_eq!(plan.whole, WholeGroup::WindowLimit);
}

#[test]
fn exact_threshold_and_independent_gap_limits() {
    let quote = |required: u64, coverage| {
        GroupPolicy::from_settings(0, coverage)
            .plan(&[4..5, 6..(5 + required)], 4..10_004, 10_004, false)
            .unwrap()
    };
    assert_eq!(quote(9500, 9500).whole, WholeGroup::BelowOrAtThreshold);
    assert_eq!(quote(9501, 9500).whole, WholeGroup::Selected);
    assert_eq!(
        GroupPolicy::default()
            .plan(&[4..5, 5..10_004], 4..10_004, 10_004, false)
            .unwrap()
            .whole,
        WholeGroup::Disabled
    );

    // 92% coverage with 24 KiB between leaves and a trailing gap.
    let required = [4..240_004, 264_580..484_580];
    let windows = |gap, coverage| {
        GroupPolicy::from_settings(gap, coverage)
            .plan(&required, 4..500_004, 500_004, true)
            .unwrap()
            .windows
    };
    assert_eq!(windows(16_384, 9500), required);
    assert_eq!(windows(16_384, 9000), vec![4..500_004]);
    for threshold in [9000, 9500] {
        assert_eq!(windows(32_768, threshold), vec![4..484_580]);
    }
    let rule = GroupPolicy::from_settings(16_384, 9500);
    assert_eq!(
        rule.plan(&[4..14, 16_398..16_408], 4..16_408, 16_408, true)
            .unwrap()
            .windows,
        vec![4..16_408]
    );
    let just_over = [4..14, 16_399..16_409];
    assert_eq!(
        rule.plan(&just_over, 4..16_409, 16_409, true)
            .unwrap()
            .windows,
        just_over
    );
}
