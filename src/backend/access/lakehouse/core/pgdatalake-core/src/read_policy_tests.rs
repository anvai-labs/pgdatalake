//! Shared contract for direct, recorded and host-controlled reads.
use crate::published_reader::{DecodeBatchRows, ReadPreferences, ReadWindowGrowth};

#[test]
fn read_policy_layers_inherit_and_preserve_explicit_bypass() {
    use ReadWindowGrowth::{Budgeted, Bulk, Off};
    let defaults = ReadPreferences::default();
    let profile = ReadPreferences {
        coalescing: Some(true),
        group_gap_bytes: Some(16_384),
        range_prefetch_concurrency: Some(4),
        ..defaults
    };
    let server = ReadPreferences {
        decode_batch_rows: DecodeBatchRows::new(8192),
        parallel_small_ranges: Some(true),
        whole_group_threshold_bps: Some(7500),
        ..defaults
    };
    let session = ReadPreferences {
        window_growth: Some(ReadWindowGrowth::Bulk),
        group_gap_bytes: Some(0),
        range_prefetch_concurrency: Some(2),
        ..defaults
    };
    let call = ReadPreferences {
        window_growth: Some(ReadWindowGrowth::Off),
        coalescing: Some(false),
        parallel_small_ranges: Some(false),
        whole_group_threshold_bps: Some(0),
        ..defaults
    };
    let base = defaults.with_overrides(profile).with_overrides(server);
    let local = base.with_overrides(session);
    let no_coalescing = session.with_overrides(ReadPreferences {
        coalescing: Some(false),
        ..defaults
    });
    // Window, coalescing, parallel small ranges, width, gap, threshold, rows.
    for (input, expected) in [
        (defaults, (Budgeted, false, false, 1, 0, 10_000, 1024)),
        (profile, (Budgeted, true, false, 4, 16_384, 10_000, 1024)),
        (base, (Budgeted, true, true, 4, 16_384, 7500, 8192)),
        (local, (Bulk, true, true, 2, 0, 7500, 8192)),
        (
            local.with_overrides(call),
            (Off, false, false, 2, 0, 0, 8192),
        ),
        (session, (Bulk, true, false, 2, 0, 10_000, 1024)),
        (no_coalescing, (Bulk, false, false, 2, 0, 10_000, 1024)),
    ] {
        let policy = input.resolve(true);
        assert_eq!(policy.requested, input);
        assert!(policy.interruptible);
        assert_eq!(
            (
                policy.window_growth,
                policy.coalescing,
                policy.parallel_small_ranges,
                policy.range_prefetch_concurrency,
                policy.group_gap_bytes(),
                policy.whole_group_threshold_bps(),
                policy.decode_batch_rows.get()
            ),
            expected
        );
    }
}

#[test]
fn read_policy_limits_apply_after_overrides() {
    for (width, gap, threshold, effective) in [
        (0, 65_536, 0, (1, 65_536, 0)),
        (16, 65_537, 5000, (16, 0, 5000)),
        (usize::MAX, 16_384, 10_001, (16, 16_384, 10_000)),
        (2, -1, -1, (2, 0, 10_000)),
    ] {
        let input = ReadPreferences {
            range_prefetch_concurrency: Some(width),
            group_gap_bytes: Some(gap),
            whole_group_threshold_bps: Some(threshold),
            window_growth: Some(ReadWindowGrowth::Bulk),
            coalescing: Some(true),
            parallel_small_ranges: Some(true),
            decode_batch_rows: DecodeBatchRows::new(4096),
        };
        let policy = input.resolve(true);
        assert_eq!(
            (
                policy.range_prefetch_concurrency,
                policy.group_gap_bytes(),
                policy.whole_group_threshold_bps()
            ),
            effective
        );
        let blocked = input.resolve(false);
        assert_eq!(blocked.requested, input);
        assert!(!blocked.interruptible);
        assert_eq!(blocked.window_growth, ReadWindowGrowth::Off);
        assert!(!blocked.coalescing && !blocked.parallel_small_ranges);
        assert_eq!(blocked.range_prefetch_concurrency, 1);
        assert_eq!(blocked.group_gap_bytes(), 0);
        assert_eq!(blocked.whole_group_threshold_bps(), 10_000);
        assert_eq!(blocked.decode_batch_rows.get(), 4096);
    }
}

// The independent review of #475 exercised this Cartesian product. Keep
// expected limits literal so a change to a reader constant needs review.
#[test]
fn read_policy_matrix() {
    use ReadWindowGrowth::{Auto, Budgeted, Bulk, Off, On};

    let profile = ReadPreferences {
        window_growth: Some(Bulk),
        decode_batch_rows: DecodeBatchRows::new(8192),
        ..Default::default()
    };
    let mut cases = std::collections::HashSet::new();
    for growth in [Off, On, Auto, Budgeted, Bulk] {
        for coal in [None, Some(true), Some(false)] {
            for parallel in [None, Some(false), Some(true)] {
                for (width, gap, threshold) in range_settings() {
                    let call = ReadPreferences {
                        window_growth: Some(growth),
                        coalescing: coal,
                        parallel_small_ranges: parallel,
                        range_prefetch_concurrency: Some(width),
                        group_gap_bytes: Some(gap),
                        whole_group_threshold_bps: Some(threshold),
                        ..Default::default()
                    };
                    for interruptible in [true, false] {
                        let key = (
                            std::mem::discriminant(&call.window_growth.unwrap()),
                            call.coalescing,
                            call.parallel_small_ranges,
                            call.range_prefetch_concurrency,
                            call.group_gap_bytes,
                            call.whole_group_threshold_bps,
                            interruptible,
                        );
                        assert!(
                            cases.insert(key),
                            "duplicate {call:?}, interruptible={interruptible}"
                        );
                        check_read_policy(profile, call, interruptible);
                    }
                }
            }
        }
    }
    assert_eq!(cases.len(), 16_200);
}

fn range_settings() -> impl Iterator<Item = (usize, i32, i32)> {
    [0, 1, 2, 16, 17, usize::MAX].into_iter().flat_map(|width| {
        [-1, 0, 1, 65_536, 65_537].into_iter().flat_map(move |gap| {
            [-1, 0, 1, 9999, 10_000, 10_001]
                .into_iter()
                .map(move |threshold| (width, gap, threshold))
        })
    })
}

fn check_read_policy(profile: ReadPreferences, call: ReadPreferences, interruptible: bool) {
    use ReadWindowGrowth::{Bulk, Off};
    let policy = profile.with_overrides(call).resolve(interruptible);
    let expected_request = ReadPreferences {
        decode_batch_rows: profile.decode_batch_rows,
        ..call
    };
    assert_eq!(policy.requested, expected_request);
    assert_eq!(policy.interruptible, interruptible);
    assert_eq!(policy.decode_batch_rows.get(), 8192);

    let expected = if interruptible {
        let growth = call.window_growth.unwrap();
        let gap = call.group_gap_bytes.unwrap();
        let threshold = call.whole_group_threshold_bps.unwrap();
        (
            growth,
            call.coalescing.unwrap_or(growth == Bulk),
            call.parallel_small_ranges.unwrap_or(false),
            call.range_prefetch_concurrency.unwrap().clamp(1, 16),
            if (0..=65_536).contains(&gap) {
                u64::try_from(gap).unwrap()
            } else {
                0
            },
            if (0..=10_000).contains(&threshold) {
                u64::try_from(threshold).unwrap()
            } else {
                10_000
            },
        )
    } else {
        (Off, false, false, 1, 0, 10_000)
    };
    assert_eq!(
        (
            policy.window_growth,
            policy.coalescing,
            policy.parallel_small_ranges,
            policy.range_prefetch_concurrency,
            policy.group_gap_bytes(),
            policy.whole_group_threshold_bps(),
        ),
        expected,
        "{call:?}, interruptible={interruptible}"
    );
}

#[test]
fn controller_profiles_are_checked_sparse_and_versioned() {
    use crate::published_reader::ReadProfileV1;
    let empty = ReadPreferences::default();
    let profile = ReadProfileV1::try_from(empty).unwrap();
    assert_eq!(
        serde_json::to_value(profile).unwrap(),
        serde_json::json!({"version":1})
    );
    let profile: ReadProfileV1 = serde_json::from_str(
        r#"{"version":1,"window_growth":"bulk","group_gap_bytes":0,"coalescing":false}"#,
    )
    .unwrap();
    let intent = profile.preferences();
    assert_eq!(intent.group_gap_bytes, Some(0));
    assert_eq!(intent.coalescing, Some(false));
    assert_eq!(intent.range_prefetch_concurrency, None);
    assert!(!intent.resolve(true).coalescing);
    assert_eq!(intent.resolve(false).window_growth, ReadWindowGrowth::Off);
    for invalid in [
        r#"[1,"off",1024,false,true,1,0,0]"#,
        "{}",
        r#"{"version":2}"#,
        r#"{"version":1,"max_requests":1}"#,
        r#"{"version":1,"group_gap_bytes":-1}"#,
        r#"{"version":1,"group_gap_bytes":65537}"#,
        r#"{"version":1,"range_prefetch_concurrency":17}"#,
        r#"{"version":1,"range_prefetch_concurrency":0}"#,
        r#"{"version":1,"whole_group_threshold_bps":10001}"#,
        r#"{"version":1,"decode_batch_rows":1023}"#,
        r#"{"version":1,"coalescing":null}"#,
        r#"{"version":1,"coalescing":true,"coalescing":false}"#,
        r#"{"version":1,"parallel_small_ranges":1}"#,
        r#"{"version":1,"decode_batch_rows":1.5}"#,
    ] {
        assert!(
            serde_json::from_str::<ReadProfileV1>(invalid).is_err(),
            "{invalid}"
        );
    }
    assert!(ReadProfileV1::try_from(ReadPreferences {
        range_prefetch_concurrency: Some(0),
        ..empty
    })
    .is_err());
}

#[test]
fn controller_range_prefetch_limits_are_inclusive() {
    use crate::published_reader::ReadProfileV1;
    // Literal limits: a changed constant must not move this test with it.
    for (width, accepted) in [(0, false), (1, true), (16, true), (17, false)] {
        let intent = ReadPreferences {
            range_prefetch_concurrency: Some(width),
            ..ReadPreferences::default()
        };
        let typed = ReadProfileV1::try_from(intent);
        let json = format!(r#"{{"version":1,"range_prefetch_concurrency":{width}}}"#);
        let parsed = serde_json::from_str::<ReadProfileV1>(&json);
        if accepted {
            assert_eq!(typed.unwrap().preferences(), intent, "{width}");
            assert_eq!(parsed.unwrap().preferences(), intent, "{width}");
        } else {
            assert_eq!(
                typed.unwrap_err(),
                "range_prefetch_concurrency outside the reader limits",
                "{width}"
            );
            assert!(parsed.is_err(), "{width}");
        }
    }
}

#[test]
fn controller_capabilities_match_the_resolver_and_worker_snapshot() {
    use crate::published_reader::ReadProfileV1;
    let defaults = ReadProfileV1::default();
    assert!(defaults.complete().is_err());
    let snapshot = defaults.resolved(true);
    let caps = ReadProfileV1::capabilities();
    assert_eq!(caps["defaults"], serde_json::to_value(snapshot).unwrap());
    // Literal limits: controllers parse this text, whatever names the core uses.
    assert_eq!(
        caps["fields"].to_string(),
        concat!(
            r#"{"coalescing":{"inherit":"bulk","values":[false,true]},"#,
            r#""decode_batch_rows":{"max":131072,"min":1024,"unit":"rows"},"#,
            r#""group_gap_bytes":{"max":65536,"min":0,"unit":"bytes"},"#,
            r#""parallel_small_ranges":{"values":[false,true]},"#,
            r#""range_prefetch_concurrency":{"max":16,"min":1,"unit":"requests"},"#,
            r#""whole_group_threshold_bps":{"max":10000,"min":0,"off":10000,"unit":"basis_points"},"#,
            r#""window_growth":{"values":["off","on","auto","budgeted","bulk"]}}"#,
        )
    );
    let all = snapshot.complete().unwrap();
    assert_eq!(
        all.resolve(true).decode_batch_rows,
        DecodeBatchRows::default()
    );
    assert_eq!(all.resolve(false).window_growth, ReadWindowGrowth::Off);
    for field in caps["fields"].as_object().unwrap().keys() {
        let mut value = caps["defaults"].clone();
        assert!(value.as_object_mut().unwrap().remove(field).is_some());
        assert!(serde_json::from_value::<ReadProfileV1>(value)
            .unwrap()
            .complete()
            .is_err());
    }
    for invalid in [
        r#"{"version":1,"window_growth":{"bulk":null}}"#,
        r#"{"version":1,"decode_batch_rows":131073}"#,
    ] {
        assert!(serde_json::from_str::<ReadProfileV1>(invalid).is_err());
    }
}
