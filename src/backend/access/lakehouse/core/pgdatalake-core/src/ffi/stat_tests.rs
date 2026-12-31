use super::*;
use crate::read_task_tests::with_retained_locator_plan;
use crate::reuse::authority::ReadAuthority;
use crate::reuse::test_origin::{table_objects, Origin, DEFAULT_KEY, DEFAULT_WAREHOUSE, METADATA};
use crate::stat_bounds::{PgDatalakeStatType, StatVal};
use crate::storage::S3Options;
use std::ffi::{CStr, CString};
use std::ptr;

#[test]
fn late_ranges_on_reused_names_leave_files_to_their_open() {
    use crate::reuse::test_origin::object_path;
    use serde_json::json;

    // An ID-less file still reads old id (1) by name. The new id (2)
    // inherited w's bounds. The other column keeps its identity.
    let mut objects = table_objects();
    let bytes = objects.get_mut(&object_path(METADATA)).unwrap();
    let mut metadata: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    let field =
        |id: i64, name: &str| json!({"id": id, "name": name, "type": "long", "required": false});
    let stable = field(3, "stable");
    metadata["schemas"] = json!([
        {"type": "struct", "schema-id": 0, "fields": [field(1, "id"), field(2, "w"), stable]},
        {"type": "struct", "schema-id": 1, "fields": [field(2, "id"), stable]}
    ]);
    metadata["current-schema-id"] = json!(1);
    *bytes = serde_json::to_vec(&metadata).unwrap();
    let origin = Origin::start(objects, METADATA);
    let endpoint = CString::new(origin.endpoint.as_str()).unwrap();
    let mut error = [0; 256];
    // SAFETY: the names and output buffer outlive each call. The returned
    // session is exclusively owned here and freed once.
    unsafe {
        let leader = pg_datalake_scan_new(
            endpoint.as_ptr(),
            c"smoke".as_ptr(),
            ptr::null(),
            c"analytics".as_ptr(),
            c"events".as_ptr(),
            endpoint.as_ptr(),
            c"fixture".as_ptr(),
            c"secret".as_ptr(),
            ptr::null(),
            ptr::null(),
            error.as_mut_ptr(),
            error.len(),
        );
        assert!(!leader.is_null(), "{:?}", CStr::from_ptr(error.as_ptr()));
        let mut wire = serde_json::to_value((*leader).read.to_export()).unwrap();
        // Give the worker disjoint bounds for the ambiguous column so
        // even a paired probe with an unrelated range cannot skip it.
        let file = &mut wire["plan"]["tasks"][0]["entry"]["data_file"];
        let bounds = json!({"2": 0_i64.to_le_bytes(), "3": 1_i64.to_le_bytes()});
        file["lower_bounds"] = bounds.clone();
        file["upper_bounds"] = bounds;
        let read = PreparedReadPlan::from_export(serde_json::from_value(wire).unwrap()).unwrap();
        let mut worker = ScanSession::from_read_plan(read);
        let keys = [1_i64];
        for scan in [leader, &raw mut worker] {
            assert!(pg_datalake_join_add_range(
                scan,
                c"stable".as_ptr(),
                1,
                1,
                false
            ));
            // The manifest describes w here, so neither the range nor the
            // keys may skip the file by it.
            assert!(pg_datalake_join_add_range(
                scan,
                c"id".as_ptr(),
                1,
                i64::MAX,
                false
            ));
            assert!(pg_datalake_join_add_keys(
                scan,
                c"id".as_ptr(),
                keys.as_ptr(),
                1
            ));
            assert!(pg_datalake_join_keeps_task(scan, 0));
            assert_eq!(
                pg_datalake_join_next_paired_task_before(
                    scan,
                    0,
                    1,
                    c"stable".as_ptr(),
                    keys.as_ptr(),
                    c"id".as_ptr(),
                    keys.as_ptr(),
                    1
                ),
                0
            );
        }
        // No key pair is in the worker's entry, so the open is told.
        assert_eq!(worker.paired_out, Some(0));
        pg_datalake_join_clear(&raw mut worker);
        assert_eq!(worker.paired_out, None);
        // The column that kept its name still skips it.
        let stable = c"stable".as_ptr();
        assert!(pg_datalake_join_add_range(
            &raw mut worker,
            stable,
            2,
            3,
            false
        ));
        assert!(!pg_datalake_join_keeps_task(&raw const worker, 0));
        pg_datalake_scan_free(leader);
    }
}

/// `pg_datalake_scan_column_stats_v2` reports the composed manifest metrics
/// of the pinned snapshot's data files, and nothing else: no origin is
/// contacted and a refusal writes nothing.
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
        (single.kind, u32::try_from(single.lo).unwrap(), single.hi),
        (2, 1.5f32.to_bits(), 0)
    );
    let double = PgDatalakeStatVal::from(Some(StatVal::F64(-2.25)));
    assert_eq!(
        (double.kind, double.lo, double.hi),
        (3, (-2.25f64).to_bits(), 0)
    );
}

/// The C strings of one call; they only need to outlive it.
struct StatsHeadArgs {
    endpoint: CString,
    warehouse: CString,
    token: CString,
    ns: CString,
    table: CString,
    s3: CString,
    key: CString,
    secret: CString,
}
impl StatsHeadArgs {
    fn new(origin: &Origin) -> Self {
        let c = |s: &str| CString::new(s).unwrap();
        Self {
            endpoint: c(&origin.endpoint),
            warehouse: c(DEFAULT_WAREHOUSE),
            token: c(""),
            ns: c("analytics"),
            table: c("events"),
            s3: c(&origin.endpoint),
            key: c(DEFAULT_KEY),
            secret: c("secret"),
        }
    }

    fn open(
        &self,
        status: &mut PgDatalakeReadStatus,
        err: &mut [std::ffi::c_char],
        selector: Option<&CString>,
    ) -> *mut PgDatalakeStatsHead {
        unsafe {
            pg_datalake_stats_head_new(
                self.endpoint.as_ptr(),
                self.warehouse.as_ptr(),
                self.token.as_ptr(),
                self.ns.as_ptr(),
                self.table.as_ptr(),
                self.s3.as_ptr(),
                self.key.as_ptr(),
                self.secret.as_ptr(),
                selector.map_or(ptr::null(), |s| s.as_ptr()),
                &raw mut *status,
                err.as_mut_ptr(),
                err.len(),
            )
        }
    }
}

/// What the head of a miss reports through each accessor, and what a refusal
/// leaves untouched. Returns the scan facts and the column statistics read.
fn assert_missed_head_reports_the_table(
    head: *mut PgDatalakeStatsHead,
) -> (PgDatalakeScanFactsV1, PgDatalakeColumnStats) {
    let mut facts = PgDatalakeScanFactsV1::default();
    assert!(unsafe { pg_datalake_stats_head_scan_facts_v1(head, &raw mut facts) });
    assert_eq!(facts.row_upper, 3);
    assert_eq!(facts.data_files, 1);
    assert_ne!(facts.inventory, [0; 32]);
    assert!(!unsafe { pg_datalake_stats_head_scan_facts_v1(head, ptr::null_mut()) });
    let mut bytes = 42;
    // This manifest omits column sizes even for the valid first field.
    assert!(!unsafe { pg_datalake_stats_head_field_bytes_v1(head, 0, &raw mut bytes) });
    assert!(!unsafe { pg_datalake_stats_head_field_bytes_v1(head, 1, &raw mut bytes) });
    assert!(!unsafe { pg_datalake_stats_head_field_bytes_v1(head, 0, ptr::null_mut()) });
    assert!(!unsafe { pg_datalake_stats_head_field_bytes_v1(ptr::null(), 0, &raw mut bytes) });
    assert_eq!(bytes, 42);
    let saved = facts;
    assert!(!unsafe { pg_datalake_stats_head_scan_facts_v1(ptr::null(), &raw mut facts) });
    assert_eq!(facts, saved);
    assert_eq!(unsafe { pg_datalake_stats_head_rows(head) }, 3);
    assert_eq!(unsafe { pg_datalake_stats_head_snapshot(head) }, 42);
    assert_eq!(unsafe { pg_datalake_stats_head_field_count(head) }, 1);
    assert_eq!(
        unsafe { CStr::from_ptr(pg_datalake_stats_head_field_name(head, 0)) }.to_bytes(),
        b"id"
    );
    assert!(unsafe { pg_datalake_stats_head_field_name(head, 1) }.is_null());
    assert_eq!(
        unsafe { CStr::from_ptr(pg_datalake_stats_head_location(head)) }.to_bytes(),
        METADATA.as_bytes()
    );
    let mut out = PgDatalakeColumnStats::default();
    assert!(unsafe { pg_datalake_stats_head_column_stats(head, 0, &raw mut out) });
    assert_eq!(
        (out.field_id, out.type_code, out.record_count, out.files),
        (1, 2, 3, 1)
    );
    assert!(!unsafe { pg_datalake_stats_head_column_stats(head, 1, &raw mut out) });
    assert_eq!(
        (out.field_id, out.record_count),
        (1, 3),
        "a refusal writes nothing"
    );
    assert!(!unsafe { pg_datalake_stats_head_column_stats(head, 0, ptr::null_mut()) });
    (saved, out)
}

/// The statistics head through its C boundary, against the mock origin: a
/// miss reads objects and is remembered; a hit costs two catalog requests;
/// every accessor tolerates NULL; a malformed selector is a typed refusal
/// that sets the error buffer and writes no handle.
#[test]
fn stats_head_ffi_hits_on_an_unchanged_pointer_and_refuses_cleanly() {
    let _serial = crate::stats_head::test_serial();
    crate::storage::test_allow_local_stores();
    crate::stats_head::clear();
    assert_eq!(crate::stats_head::len(), 0);
    let origin = Origin::start(table_objects(), METADATA);
    let args = StatsHeadArgs::new(&origin);
    let mut status = PgDatalakeReadStatus::ReadOk;
    let mut err = [0 as std::ffi::c_char; 256];

    let mark = origin.mark();
    let head = args.open(&mut status, &mut err, None);
    assert!(!head.is_null());
    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
    assert!(!unsafe { pg_datalake_stats_head_hit(head) });
    let (saved, mut out) = assert_missed_head_reports_the_table(head);
    assert!(
        origin
            .since(mark)
            .iter()
            .any(|served| served.path.contains("/metadata/")),
        "a miss reads objects"
    );
    unsafe { pg_datalake_stats_head_free(head) };
    assert_eq!(crate::stats_head::len(), 1);

    let mark = origin.mark();
    let head = args.open(&mut status, &mut err, None);
    let mut cached = PgDatalakeScanFactsV1::default();
    assert!(unsafe { pg_datalake_stats_head_scan_facts_v1(head, &raw mut cached) });
    assert_eq!(cached, saved);
    assert!(unsafe { pg_datalake_stats_head_hit(head) });
    assert_eq!(unsafe { pg_datalake_stats_head_snapshot(head) }, 42);
    let served = origin.since(mark);
    assert_eq!(
        served.len(),
        2,
        "configuration and load-table only: {served:?}"
    );
    unsafe { pg_datalake_stats_head_free(head) };

    // NULL is refused everywhere without a soundness problem.
    assert!(!unsafe { pg_datalake_stats_head_hit(ptr::null()) });
    assert_eq!(unsafe { pg_datalake_stats_head_rows(ptr::null()) }, 0);
    assert_eq!(unsafe { pg_datalake_stats_head_snapshot(ptr::null()) }, 0);
    assert_eq!(
        unsafe { pg_datalake_stats_head_field_count(ptr::null()) },
        0
    );
    assert!(unsafe { pg_datalake_stats_head_field_name(ptr::null(), 0) }.is_null());
    assert!(unsafe { pg_datalake_stats_head_location(ptr::null()) }.is_null());
    assert!(!unsafe { pg_datalake_stats_head_column_stats(ptr::null(), 0, &raw mut out) });
    unsafe { pg_datalake_stats_head_free(ptr::null_mut()) };

    // A selector that is not JSON: a typed refusal, a message, no handle.
    err[0] = 0;
    let head = args.open(
        &mut status,
        &mut err,
        Some(&CString::new("not json").unwrap()),
    );
    assert!(head.is_null());
    assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
    assert!(err[0] != 0, "the error buffer names the refusal");
    assert_eq!(crate::stats_head::len(), 1, "a refusal remembers nothing");

    // The capacity control: zero keeps nothing; the default is restored.
    pg_datalake_stats_memo_capacity(0);
    assert_eq!(crate::stats_head::len(), 0);
    let head = args.open(&mut status, &mut err, None);
    assert!(
        !unsafe { pg_datalake_stats_head_hit(head) },
        "nothing is kept to hit"
    );
    unsafe { pg_datalake_stats_head_free(head) };
    assert_eq!(crate::stats_head::len(), 0);
    pg_datalake_stats_memo_capacity(u32::try_from(crate::stats_head::DEFAULT_CAPACITY).unwrap());
}
