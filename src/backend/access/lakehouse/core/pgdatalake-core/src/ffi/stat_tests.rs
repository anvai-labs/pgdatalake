use super::*;
use crate::read_task_tests::with_retained_locator_plan;
use crate::reuse::authority::ReadAuthority;
use crate::stat_bounds::{PgDatalakeStatType, StatVal};
use crate::storage::S3Options;
use std::ptr;

/// `pg_datalake_scan_column_stats_v2` and `pg_datalake_scan_rows` report the
/// composed manifest metrics of the pinned snapshot's data files, and
/// nothing else: no origin is contacted and a refusal writes nothing.
#[test]
fn column_stats_v2_reports_composed_manifest_metrics() {
    with_retained_locator_plan(|read| {
        let mut plan = read.plan().clone();
        plan.delete_tasks.clear();
        let score = read
            .schema()
            .fields
            .iter()
            .find(|f| f.name == "score")
            .expect("the fixture has a score field");
        let bound = |value: i64| value.to_le_bytes().to_vec();

        // The first data file reports every metric; the second reports only
        // a value count, so counts are partial and bounds come from one file.
        {
            let data_file = &mut plan.tasks[0].entry.data_file;
            data_file.record_count = 3;
            data_file.value_counts.insert(score.id, 3);
            data_file.null_value_counts.insert(score.id, 0);
            data_file.lower_bounds.insert(score.id, bound(20));
            data_file.upper_bounds.insert(score.id, bound(99));
        }
        {
            let data_file = &mut plan.tasks[1].entry.data_file;
            data_file.record_count = 2;
            data_file.value_counts.insert(score.id, 3);
        }

        let prepared = PreparedReadPlan::legacy_under(
            plan,
            read.schema().clone(),
            S3Options::default(),
            None,
            ReadAuthority::PerOpen,
        )
        .unwrap();
        let mut session = ScanSession::from_read_plan(prepared);
        let owner = &raw mut session;
        let index = session
            .field_ids
            .iter()
            .position(|id| *id == score.id)
            .unwrap() as u64;

        let mut out = PgDatalakeColumnStats::default();
        assert!(unsafe { pg_datalake_scan_column_stats_v2(owner, index, &raw mut out) });
        assert_eq!(out.field_id, score.id);
        assert_eq!(
            out.type_code,
            PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_LONG as i32
        );
        assert_eq!(out.precision, 0);
        assert_eq!(out.scale, 0);
        assert_eq!(
            (out.record_count, out.nulls, out.values),
            (5, 0, 6),
            "record counts sum over files; null counts and value counts sum over the files that report them"
        );
        assert_eq!(
            (
                out.files,
                out.files_with_counts,
                out.files_with_null_counts,
                out.files_with_bounds
            ),
            (2, 2, 1, 1)
        );
        assert_eq!(out.lower, PgDatalakeStatVal::from(Some(StatVal::Int(20))));
        assert_eq!(out.upper, PgDatalakeStatVal::from(Some(StatVal::Int(99))));
        assert_eq!(unsafe { pg_datalake_scan_rows(owner) }, 5);

        // A NULL session, an out-of-range index or a NULL output pointer is a
        // refusal, and a refusal leaves the caller's buffer untouched.
        let past_the_end = session.field_ids.len() as u64;
        for (scan, idx) in [
            (ptr::null_mut(), 0),
            (owner, past_the_end),
            (owner, u64::MAX),
        ] {
            let untouched = PgDatalakeColumnStats {
                record_count: 42,
                ..Default::default()
            };
            let mut out = untouched;
            assert!(!unsafe { pg_datalake_scan_column_stats_v2(scan, idx, &raw mut out) });
            assert_eq!(out.record_count, 42);
        }
        assert!(!unsafe { pg_datalake_scan_column_stats_v2(owner, index, ptr::null_mut()) });
        assert_eq!(unsafe { pg_datalake_scan_rows(ptr::null_mut()) }, 0);
    });
}

/// A field no file reports anything for is still addressable: zero counts,
/// no bounds, and coverage that says so.
#[test]
fn column_stats_v2_reports_a_field_without_metrics_as_uncovered() {
    with_retained_locator_plan(|read| {
        let mut plan = read.plan().clone();
        plan.delete_tasks.clear();
        let files = plan.tasks.len() as u64;
        let prepared = PreparedReadPlan::legacy_under(
            plan,
            read.schema().clone(),
            S3Options::default(),
            None,
            ReadAuthority::PerOpen,
        )
        .unwrap();
        let mut session = ScanSession::from_read_plan(prepared);
        let owner = &raw mut session;

        let mut out = PgDatalakeColumnStats::default();
        assert!(unsafe { pg_datalake_scan_column_stats_v2(owner, 0, &raw mut out) });
        assert_eq!((out.nulls, out.values), (0, 0));
        assert_eq!(out.files, files);
        assert_eq!(
            (
                out.files_with_counts,
                out.files_with_null_counts,
                out.files_with_bounds
            ),
            (0, 0, 0)
        );
        assert_eq!((out.lower.kind, out.upper.kind), (0, 0));
    });
}

/// The bound ABI carries exact values as the two halves of a 128-bit two's
/// complement integer and floats as their IEEE bits.
#[test]
fn stat_val_abi_carries_exact_values_and_float_bits() {
    assert_eq!(PgDatalakeStatVal::from(None), PgDatalakeStatVal::default());

    let negative = PgDatalakeStatVal::from(Some(StatVal::Int(-5)));
    assert_eq!(
        (negative.kind, negative.lo, negative.hi),
        (1, u64::MAX - 4, u64::MAX)
    );
    let restored = (i128::from(negative.hi) << 64) | i128::from(negative.lo);
    assert_eq!(restored, -5);

    let widest = PgDatalakeStatVal::from(Some(StatVal::Int(i128::MAX)));
    assert_eq!(
        (widest.kind, widest.hi, widest.lo),
        (1, i64::MAX as u64, u64::MAX)
    );
    let narrowest = PgDatalakeStatVal::from(Some(StatVal::Int(i128::MIN)));
    assert_eq!(
        (narrowest.kind, narrowest.hi, narrowest.lo),
        (1, 1_u64 << 63, 0)
    );

    let single = PgDatalakeStatVal::from(Some(StatVal::F32(1.5)));
    assert_eq!(
        (single.kind, single.lo as u32, single.hi),
        (2, 1.5f32.to_bits(), 0)
    );
    let double = PgDatalakeStatVal::from(Some(StatVal::F64(-2.25)));
    assert_eq!(
        (double.kind, double.lo, double.hi),
        (3, (-2.25f64).to_bits(), 0)
    );
}
