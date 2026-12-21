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
