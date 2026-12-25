use anvai_io_plan::parquet::plan_touching;

const MIB: u64 = 1024 * 1024;

#[test]
fn invalid_geometry_or_allowance_declines_the_whole_plan() {
    // A valid prefix must not be returned on a bad suffix.
    for bad in [3..4, 4..5, 5..7, 7..7, 7..9] {
        assert!(plan_touching(&[4..5, 5..6, bad], 8, 4, MIB, u64::MAX).is_none());
    }
    for (slots, bytes) in [(0, 1), (1, 1), (4, 0), (4, MIB + 1), (65, 1), (2, u64::MAX)] {
        assert!(plan_touching(&[4..5, 5..6], 6, slots, bytes, u64::MAX).is_none());
    }
}

#[test]
fn runs_stop_at_gaps_and_both_inclusive_byte_bounds() {
    let end = u64::MAX;
    let chunks = [4..5, 5..6, 7..8, 8..9, end - 2..end - 1, end - 1..end];
    let plan = plan_touching(&chunks, end, 6, MIB / 2, u64::MAX).unwrap();
    assert_eq!(plan.runs, [4..6, 7..9, end - 2..end]);
    assert_eq!(plan.slots, 0);
    for (slots, bytes, limit) in [
        (4, MIB, 2 * MIB),
        (6, MIB / 2, 2 * MIB),
        (5, MIB / 2, 7 * MIB / 4),
    ] {
        for extra in 0..=1 {
            let chunks = [4..5, 5..4 + limit + extra];
            let plan = plan_touching(&chunks, end, slots, bytes, u64::MAX).unwrap();
            assert_eq!(plan.runs.len(), usize::from(extra == 0));
            assert_eq!(plan.slots, slots - 2 * plan.runs.len());
            let retained = plan.slots as u64 * plan.bytes_per_slot;
            assert!(plan.bytes_per_slot <= bytes);
            if extra == 0 {
                assert!(retained + limit <= slots as u64 * bytes);
                assert!(plan.bytes_per_slot >= MIB / 4);
            } else {
                assert_eq!(plan.bytes_per_slot, bytes);
            }
        }
    }
}

#[test]
fn touching_runs_stop_at_the_independent_request_ceiling() {
    let chunks = [4..10, 10..15, 15..16, 16..20];
    let plan = plan_touching(&chunks, 20, 4, MIB, 11).unwrap();
    assert_eq!(plan.runs, [4..15, 15..20]);
}
