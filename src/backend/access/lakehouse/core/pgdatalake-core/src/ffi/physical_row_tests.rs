use super::*;
use crate::read_task_tests::with_retained_locator_plan;
use crate::storage::S3Options;
use std::ptr;

#[test]
fn physical_row_resolves_equal_values_at_the_selected_pin() {
    with_retained_locator_plan(|read| {
        let session = ScanSession::from_read_plan(read);
        let owner = &raw const session;
        let resolve = |task, pos| {
            let mut row = PgDatalakePhysicalRow::default();
            assert!(unsafe { pg_datalake_scan_resolve_row(owner, task, pos, &raw mut row) });
            assert_eq!(
                row.table_uuid,
                *uuid::uuid!("2a830328-da37-4b0b-a867-78912e62c620").as_bytes()
            );
            assert_eq!(row.parent_snapshot_id, 9_007_199_254_740_993);
            assert_eq!(row.row_position, pos);
            assert_eq!(row.record_count, 3);
            assert_eq!(
                row.file_size_in_bytes,
                session.read.plan().tasks[usize::try_from(task).unwrap()]
                    .entry
                    .data_file
                    .file_size_in_bytes
            );
            row
        };

        // The first file has scores [99,20,20], the second [99,20,NULL].
        let first = resolve(0, 1);
        let other_file = resolve(1, 1);
        assert_eq!(
            unsafe { CStr::from_ptr(first.file_path) },
            c"s3://warehouse/ns/events/first.parquet"
        );
        assert_eq!(
            unsafe { CStr::from_ptr(other_file.file_path) },
            c"s3://warehouse/ns/events/later.parquet"
        );
        assert_eq!(first.data_sequence_number, 1);
        assert_eq!(other_file.data_sequence_number, 2);
        assert_eq!(resolve(0, 2).file_path, first.file_path);

        // The equality delete suppresses first.parquet's position 0 in a
        // scan. Its metadata address is still in range.
        assert_eq!(resolve(0, 0).file_path, first.file_path);
        let mut out = first;
        for (scan, task, pos) in [
            (ptr::null(), 0, 0),
            (owner, 2, 0),
            (owner, u64::MAX, 0),
            (owner, 0, 3),
            (owner, 1, u64::MAX),
        ] {
            assert!(!unsafe { pg_datalake_scan_resolve_row(scan, task, pos, &raw mut out) });
            assert_eq!(out, PgDatalakePhysicalRow::default());
            out = other_file;
        }
        assert!(!unsafe { pg_datalake_scan_resolve_row(owner, 0, 0, ptr::null_mut()) });
    });
}

#[test]
fn physical_row_refuses_invalid_metadata_and_preserves_zero_ids() {
    with_retained_locator_plan(|read| {
        let mut base = read.plan().clone();
        base.delete_tasks.clear();
        base.snapshot_id = 0;
        base.tasks[0].sequence_number = 0; // inherited data sequence
        base.tasks[0].entry.sequence_number = None;
        let resolve = |plan| {
            let prepared = PreparedReadPlan::legacy_under(
                plan,
                read.schema().clone(),
                S3Options::default(),
                None,
                crate::reuse::authority::ReadAuthority::PerOpen,
            )
            .unwrap();
            let owner = ScanSession::from_read_plan(prepared);
            let mut out = PgDatalakePhysicalRow::default();
            let ok = unsafe { pg_datalake_scan_resolve_row(&raw const owner, 0, 1, &raw mut out) };
            if ok {
                assert_eq!((out.parent_snapshot_id, out.data_sequence_number), (0, 0));
            } else {
                assert_eq!(out, PgDatalakePhysicalRow::default());
            }
            ok
        };
        assert!(resolve(base.clone()));
        for path in ["", "s3://warehouse/ns/events/bad\0path"] {
            let mut plan = base.clone();
            plan.tasks[0].entry.data_file.file_path = path.into();
            assert!(!resolve(plan));
        }
        let mut plan = base.clone();
        plan.table_uuid = uuid::Uuid::nil();
        assert!(!resolve(plan));
        let mut plan = base.clone();
        plan.snapshot_id = -1;
        assert!(!resolve(plan));
        let mut plan = base.clone();
        plan.tasks[0].sequence_number = -1;
        assert!(!resolve(plan));
        let mut plan = base.clone();
        plan.tasks[0].entry.data_file.record_count = -1;
        assert!(!resolve(plan));
        base.tasks[0].entry.data_file.file_size_in_bytes = -1;
        assert!(!resolve(base));
    });
}
