use super::*;
use crate::published_reader::{IntegerComparison as Op, IntegerPredicate};

fn bound(comparison: Op, value: i64) -> IntegerPredicate {
    IntegerPredicate {
        field_id: 17,
        test: crate::published_reader::IntegerCondition::Compare(comparison, value),
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct DataRequests {
    total: usize,
    ranges: usize,
    response_bytes: usize,
}

pub(super) fn filter_objects(metrics: bool) -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(Some(7));
    if metrics {
        let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
        for (entry, (lo, hi)) in entries.iter_mut().zip([(10_i64, 12_i64), (20, 22)]) {
            entry
                .data_file
                .lower_bounds
                .insert(17, lo.to_le_bytes().to_vec());
            entry
                .data_file
                .upper_bounds
                .insert(17, hi.to_le_bytes().to_vec());
        }
        let bytes = build_manifest_bytes_entries(&entries).unwrap();
        let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
        list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
        objects.insert("data.avro", bytes);
        objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    }
    objects
}

fn scan(
    hints: &[IntegerPredicate],
    metrics: bool,
) -> (Vec<i64>, DataRequests, DataRequests, u64, u64) {
    let objects = filter_objects(metrics);
    let lengths = [objects[FIRST].len(), objects[LATER].len()];
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let plan = fixture
        .published_table()
        .prepare_pruned(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
            hints,
        )
        .unwrap();
    assert_ne!(object_requests(&fixture, 0, DELETE), []);
    assert_eq!(object_requests(&fixture, 0, FIRST), []);
    assert_eq!(plan.join_pruning_stats(), None);
    assert_eq!(plan.filter_pruning_stats().is_some(), !hints.is_empty());
    let mut stream = plan.open_all(ReadCancellation::default()).unwrap();
    let mut rows = vec![];
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
    }
    let groups = stream.row_group_stats();
    let count = |name, length| {
        let mut data = DataRequests::default();
        for request in object_requests(&fixture, 0, name) {
            data.total += 1;
            if request.method == Method::Get {
                data.response_bytes += if let Some((start, end)) = request.range {
                    data.ranges += 1;
                    end - start + 1
                } else {
                    length
                };
            }
        }
        data
    };
    let first = count(FIRST, lengths[0]);
    let later = count(LATER, lengths[1]);
    println!(
        "metrics={metrics} hints={hints:?} [{first:?}, {later:?}] groups {groups:?} rows {rows:?}"
    );
    (rows, first, later, groups.considered, groups.pruned)
}

#[test]
fn integer_filter_skips_files_or_groups_and_preserves_host_residual() {
    for metrics in [false, true] {
        let (all, first, later, _, _) = scan(&[], metrics);
        let (rows, kept_first, kept_later, considered, pruned) =
            scan(&[bound(Op::Gt, 20)], metrics);
        assert_eq!(kept_later, later);
        assert!(kept_first.total < first.total);
        assert!(kept_first.ranges < first.ranges);
        assert!(kept_first.response_bytes < first.response_bytes);
        assert_eq!(kept_first.total == 0, metrics);
        assert_eq!((considered, pruned), if metrics { (1, 0) } else { (2, 1) });
        // The group also holds 20, which the hint leaves out row by row.
        assert_eq!(rows, [21, 22]);
        let residual =
            |values: Vec<i64>| values.into_iter().filter(|&n| n > 20).collect::<Vec<_>>();
        assert_eq!(residual(rows), residual(all));
    }
}

#[test]
fn integer_filter_preserves_order_deletes_and_exact_boundaries() {
    let (all, _, _, _, _) = scan(&[], true);
    assert!(!all.contains(&10)); // Deleted in the older physical schema.
    for (op, value, expected) in [
        (Op::Lt, 20, vec![11, 12]),
        (Op::Le, 12, vec![11, 12]),
        (Op::Eq, 11, vec![11]),
        (Op::Ge, 20, vec![20, 21, 22]),
        (Op::Gt, i64::MAX, vec![]),
        (Op::Lt, i64::MIN, vec![]),
        (Op::Ge, i64::MIN, all.clone()),
    ] {
        assert_eq!(scan(&[bound(op, value)], true).0, expected);
    }
    assert_eq!(
        scan(&[bound(Op::Ge, 13), bound(Op::Lt, 20)], true).0,
        Vec::<i64>::new()
    );
    for field_id in [7, 11, 999] {
        let bad = IntegerPredicate {
            field_id,
            ..bound(Op::Gt, 20)
        };
        assert_eq!(scan(&[bound(Op::Gt, 20), bad], true).0, all);
    }
}

fn recorded_fixture(
    metrics: bool,
) -> (
    SignedFixture,
    crate::catalog::run_input::RunRequest,
    crate::catalog::run_input::RunRecord,
) {
    use crate::catalog::digest::{hex_digest, sha256};
    use crate::catalog::run_input::{RunRecord, RunRequest};
    let objects = filter_objects(metrics);
    let digest = hex_digest(sha256(&objects["list.avro"]));
    let mut target = json!({"resolved_by":"catalog","authority":"trial","profile":"direct-rest-s3","binding_id":"events",
        "generation":1,"table_uuid":UUID,"ref":"main","field_ids":[17],"snapshot_id":PIN.to_string()});
    let selection = json!({"kind":"exact"});
    let request = RunRequest::decode(
        &serde_json::to_vec(&json!({
            "version":1,"selection":selection,"inputs":{"events":target}
        }))
        .unwrap(),
    )
    .unwrap();
    target["schema_id"] = json!(0);
    target["metadata_identity"] = json!({"kind":"manifest_list_sha256","value":digest});
    let record=RunRecord::decode(&serde_json::to_vec(&json!({
        "version":1,"installation":"trial","run_id":"read","intent_sha256":request.intent_sha256(),
        "selection":selection,"inputs":{"events":target}
    })).unwrap()).unwrap();
    (
        SignedFixture::new(objects, ProviderResponse::Available),
        request,
        record,
    )
}

fn recorded_binding(
    table: &PublishedTable,
) -> crate::published_reader::catalog_run::CatalogRunBinding<'_> {
    use crate::published_reader::catalog_run::CatalogRunBinding;
    CatalogRunBinding {
        table,
        namespace: &["ns"],
        table_name: "events",
        installation: "trial",
        authority: "trial",
        profile: "direct-rest-s3",
        binding_id: "events",
        generation: 1,
        reference: "main",
    }
}

#[test]
fn recorded_filter_keeps_grant_checks_and_does_not_fetch_impossible_data() {
    use crate::published_reader::run::{RecordedRun, RunAccess, RunReadLimits};
    let (fixture, request, record) = recorded_fixture(false);
    let table = fixture.published_table();
    let binding = recorded_binding(&table);
    let allowed = std::cell::Cell::new(false);
    let revoke_after_walk = std::cell::Cell::new(None);
    let open = |limit, expected: Option<arrow::datatypes::SchemaRef>| {
        binding.open(
            RecordedRun {
                request: &request,
                record: &record,
                run_id: "read",
                alias: "events",
            },
            fixture_credentials(),
            {
                let options = RunReadLimits {
                    max_outstanding_batches: 1,
                    max_retained_bytes: BYTE_BUDGET,
                    cancellation: ReadCancellation::default(),
                }
                .with_integer_pruning(vec![bound(Op::Gt, limit)]);
                match expected {
                    Some(schema) => options.with_expected_schema(schema),
                    None => options,
                }
            },
            |_| {
                if allowed.get() {
                    if let Some(start) = revoke_after_walk.get() {
                        if !object_requests(&fixture, start, "deletes.avro").is_empty() {
                            allowed.set(false);
                        }
                    }
                    Ok(RunAccess::Direct { generation: 1 })
                } else {
                    Err(VisibleReadError::PermissionDenied("revoked".into()))
                }
            },
        )
    };
    assert!(matches!(
        open(i64::MAX, None),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    assert_eq!(fixture.requests(), []);
    allowed.set(true);
    let projection = |id: &str| {
        let field = Field::new("prefix", DataType::Int64, true).with_metadata(
            std::collections::HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                id.to_owned(),
            )]),
        );
        Arc::new(ArrowSchema::new(vec![field]))
    };
    // Even with no possible matches, the field ID in Arrow metadata
    // must agree before fetching the equality delete.
    for stale in [Arc::new(ArrowSchema::empty()), projection("7")] {
        assert!(matches!(
            open(i64::MAX, Some(stale)),
            Err(VisibleReadError::BindingChanged(_))
        ));
    }
    // Grant the post-manifest check, then revoke. The next check
    // must still take precedence over the stale projection.
    revoke_after_walk.set(Some(fixture.requests().len()));
    assert!(matches!(
        open(i64::MAX, Some(projection("7"))),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    revoke_after_walk.set(None);
    allowed.set(true);
    assert_ne!(object_requests(&fixture, 0, "deletes.avro"), []);
    for name in [DELETE, FIRST, LATER] {
        assert_eq!(object_requests(&fixture, 0, name), []);
    }
    let mut stream = open(20, Some(projection("17"))).unwrap();
    assert_ne!(object_requests(&fixture, 0, DELETE), []);
    assert_eq!(stream.completed_observation(), None);
    let batch = stream.next_batch().unwrap().unwrap();
    assert_eq!(stream.completed_observation(), None);
    assert_eq!(
        long_column(batch.record_batch(), 0).values().as_ref(),
        &[21_i64, 22]
    );
    assert_eq!(object_requests(&fixture, 0, FIRST).len(), 2);
    drop(batch);
    allowed.set(false);
    assert!(matches!(
        stream.next_batch(),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    assert_eq!(stream.completed_observation(), None);
    allowed.set(true);
    assert!(matches!(
        stream.next_batch(),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    assert_eq!(stream.completed_observation(), None);
}

/// Pruning terms, whether they bind, the files selected, the row groups
/// pruned and the rows read.
type CoverageCase = (Vec<IntegerPredicate>, Option<bool>, usize, u64, usize);

/// The cases of the coverage test; statistics prune only when the files
/// carry `metrics`.
fn coverage_cases(metrics: bool) -> [CoverageCase; 5] {
    let impossible = bound(Op::Gt, i64::MAX);
    let bad = IntegerPredicate {
        field_id: 999,
        ..impossible.clone()
    };
    [
        (vec![], None, 2, 0, 5),
        (vec![bound(Op::Ge, i64::MIN)], Some(true), 2, 0, 5),
        (vec![impossible.clone(), bad], Some(false), 2, 0, 5),
        (
            vec![bound(Op::Gt, 20)],
            Some(true),
            if metrics { 1 } else { 2 },
            u64::from(!metrics),
            2,
        ),
        (
            vec![impossible.clone()],
            Some(true),
            if metrics { 0 } else { 2 },
            if metrics { 0 } else { 2 },
            0,
        ),
    ]
}

#[test]
fn only_authorized_eof_reports_recorded_file_and_group_coverage() {
    use crate::published_reader::run::{RecordedRun, RunAccess, RunReadLimits};
    use crate::published_reader::{FilterPruningStats, RowGroupStats};
    for metrics in [false, true] {
        let (fixture, request, record) = recorded_fixture(metrics);
        let table = fixture.published_table();
        let binding = recorded_binding(&table);
        let admission = crate::published_reader::ReaderAdmission::new(1, 1, BYTE_BUDGET);
        let checks = std::cell::Cell::new(usize::MAX);
        let open = |terms, cancellation| {
            binding
                .open(
                    RecordedRun {
                        request: &request,
                        record: &record,
                        run_id: "read",
                        alias: "events",
                    },
                    fixture_credentials(),
                    RunReadLimits {
                        max_outstanding_batches: 1,
                        max_retained_bytes: BYTE_BUDGET,
                        cancellation,
                    }
                    .with_integer_pruning(terms)
                    .with_admission(&admission),
                    |_| {
                        checks.set(checks.get().saturating_sub(1));
                        if checks.get() == 0 {
                            Err(VisibleReadError::PermissionDenied("revoked".into()))
                        } else {
                            Ok(RunAccess::Direct { generation: 1 })
                        }
                    },
                )
                .unwrap()
        };
        let impossible = bound(Op::Gt, i64::MAX);
        for (terms, bound, selected, pruned, row_count) in coverage_cases(metrics) {
            let mut stream = open(terms, ReadCancellation::default());
            let mut rows = 0;
            assert_eq!(stream.completed_observation(), None);
            while let Some(batch) = stream.next_batch().unwrap() {
                rows += batch.record_batch().num_rows();
                assert_eq!(stream.completed_observation(), None);
            }
            assert_eq!(rows, row_count);
            assert_eq!(admission.active_streams(), 0);
            let before = (checks.get(), fixture.requests().len());
            let observed = stream.completed_observation().unwrap();
            assert_eq!(
                observed.filter,
                bound.map(|bound| FilterPruningStats {
                    bound,
                    files_considered: 2,
                    files_selected: selected
                })
            );
            assert_eq!(
                observed.scan.groups,
                RowGroupStats {
                    considered: u64::try_from(selected).unwrap(),
                    pruned,
                }
            );
            assert!(stream.next_batch().unwrap().is_none());
            assert_eq!(stream.completed_observation(), Some(observed));
            assert_eq!((checks.get(), fixture.requests().len()), before);
        }
        let cancel = ReadCancellation::default();
        let mut stream = open(vec![], cancel.clone());
        cancel.cancel();
        assert!(stream.next_batch().is_err());
        assert_eq!(stream.completed_observation(), None);
        let mut empty = open(vec![impossible], ReadCancellation::default());
        // The pre-pull grant succeeds. Deny the final check after underlying EOF.
        checks.set(2);
        assert!(matches!(
            empty.next_batch(),
            Err(VisibleReadError::PermissionDenied(_))
        ));
        assert_eq!(empty.completed_observation(), None);
        assert_eq!(admission.active_streams(), 0);
    }
}

#[test]
fn integer_filter_binding_declines_unsafe_coverage() {
    use crate::catalog::metadata::Schema;
    use crate::published_reader::pruning::bind;
    let mut schema: Schema =
        serde_json::from_value(json!({"type":"struct","schema-id":2,"fields":[
            {"id":17,"name":"amount","type":"int","required":false},
            {"id":11,"name":"text","type":"string","required":false}
        ]}))
        .unwrap();
    let term = bound(Op::Eq, i64::from(i32::MAX));
    assert!(bind(&schema, std::slice::from_ref(&term)).is_some());
    assert!(bind(&schema, &[bound(Op::Gt, i64::from(i32::MAX) + 1)]).is_none());
    assert!(bind(
        &schema,
        &[IntegerPredicate {
            field_id: 11,
            ..term.clone()
        }]
    )
    .is_none());
    assert!(bind(&schema, &vec![term.clone(); 65]).is_none());
    schema.fields[1].name = "amount".into();
    assert!(bind(&schema, std::slice::from_ref(&term)).is_none());
    schema.fields[1].id = 17;
    assert!(bind(&schema, std::slice::from_ref(&term)).is_none());
}

#[test]
fn sparse_integer_membership_is_not_a_min_max_envelope() {
    use crate::published_reader::{IntegerCondition, IntegerSet};
    let term = |test| IntegerPredicate { field_id: 17, test };
    let list = |values| term(IntegerCondition::In(IntegerSet::try_from(values).unwrap()));
    assert!(IntegerSet::try_from(Vec::new()).is_err());
    assert!(IntegerSet::try_from(vec![1; 65]).is_err());
    for metrics in [false, true] {
        let (empty, first, later, _, _) = scan(&[list(vec![23, 19, 13, 9, 13])], metrics);
        assert_eq!(empty, Vec::<i64>::new());
        assert_eq!((first.total == 0, later.total == 0), (metrics, metrics));
        let (matches, ..) = scan(&[list(vec![11, 9, 23, 11])], metrics);
        assert_eq!(matches, vec![11]);
        assert_eq!(
            scan(&[term(IntegerCondition::Between(12, 20))], metrics).0,
            vec![12, 20]
        );
        assert_eq!(
            scan(&[term(IntegerCondition::Between(13, 19))], metrics).0,
            Vec::<i64>::new()
        );
    }
}

#[test]
fn published_partition_proof_precedes_file_open_but_preserves_deletes() {
    use crate::published_reader::{IntegerCondition, IntegerSet};
    // No file metrics. The Avro name differs from the current spec name.
    for test in [
        IntegerCondition::Compare(Op::Eq, 1234),
        IntegerCondition::In(IntegerSet::try_from(vec![1234, 9999]).unwrap()),
        IntegerCondition::Between(1200, 1234),
    ] {
        let fixture = SignedFixture::new(
            partitioned_equality_objects(false, true),
            ProviderResponse::Available,
        );
        let plan = fixture
            .published_table()
            .prepare_pruned(
                &["ns"],
                "events",
                fixture_credentials(),
                VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
                &[IntegerPredicate { field_id: 17, test }],
            )
            .unwrap();
        assert_ne!(object_requests(&fixture, 0, DELETE), []);
        let mut stream = plan.open_all(ReadCancellation::default()).unwrap();
        let mut rows = vec![];
        while let Some(batch) = stream.next_batch().unwrap() {
            rows.extend(long_column(batch.record_batch(), 0));
        }
        assert_eq!(rows, [Some(1234)]);
        assert_eq!(object_requests(&fixture, 0, LATER), []);
    }
}

#[test]
fn helper_snapshots_prevent_late_pruning_and_keep_private_pruning_in_place() {
    let fixture = SignedFixture::new(filter_objects(true), ProviderResponse::Available);
    let base = ScanPredicate::NotNull {
        field: "prefix".into(),
    };
    let mut read = fixture.plan(Some(&base)).prepare_managed().unwrap();
    let hint = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Ge {
        field: "prefix".into(),
        value: json!(20),
    }));
    let before = read.plan().clone();
    let prepared = serde_json::to_value(read.to_export()).unwrap();
    assert_eq!(prepared["predicate"], json!(base));
    let tasks = read.plan().tasks.as_ptr();
    let token = ReadCancellation::default();
    let first = read.helper_read(&ReadCancellation::default()).unwrap();
    let second = read.helper_read(&ReadCancellation::default()).unwrap();
    drop(first);
    assert!(
        matches!(
            read.restrict_coverage(hint.clone(), &token),
            Err(StorageError::Config(_))
        ),
        "pruned an inventory with a live helper"
    );
    assert_eq!(read.plan(), &before);
    assert_eq!(second.plan(), &before);
    assert_eq!(serde_json::to_value(second.to_export()).unwrap(), prepared);
    drop(second);
    let cancelled = ReadCancellation::default();
    cancelled.cancel();
    assert!(matches!(
        read.restrict_coverage(hint.clone(), &cancelled),
        Err(StorageError::ReadInterrupted)
    ));
    assert_eq!(read.plan(), &before);
    assert_eq!(serde_json::to_value(read.to_export()).unwrap(), prepared);
    read.restrict_coverage(hint.clone(), &token).unwrap();
    let plan = read.plan();
    assert_eq!(plan.tasks.as_ptr(), tasks);
    assert_eq!(plan.tasks, before.tasks[1..]);
    // The manifest count includes the retained equality delete file.
    assert_eq!(plan.delete_tasks, before.delete_tasks);
    assert_eq!(
        (plan.data_files, plan.files_after_pruning, plan.total_rows),
        (1, 2, 3)
    );
    let next = read.helper_read(&ReadCancellation::default()).unwrap();
    assert!(std::ptr::eq(plan, next.plan()));
    assert_eq!(
        serde_json::to_value(next.to_export()).unwrap()["predicate"],
        json!(ScanPredicate::And(vec![base, hint]))
    );
    assert_eq!(
        next.plan().tasks[0].entry.data_file.file_path,
        format!("{ROOT}/{LATER}")
    );
}

/// `score` was field 7 and was dropped, then `prefix` (17) took its name. Just
/// the last schema is left, with this number. The files are from before that.
/// With field IDs, the first file is also from before `added` (18) was there.
/// `later_low` starts the manifest's range of the later file, 20 in truth.
fn objects_after_schema_expiry(
    schema_id: i64,
    tagged: bool,
    later_low: i64,
) -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(None);
    let file = |prefix: Vec<i64>, score: Vec<i64>, added: bool| {
        let id = |id| tagged.then_some(id);
        let mut columns = vec![
            (
                "prefix",
                id(17),
                Arc::new(Int64Array::from(prefix)) as ArrayRef,
            ),
            ("score", id(7), Arc::new(Int64Array::from(score.clone()))),
        ];
        if added {
            columns.push(("added", id(18), Arc::new(Int64Array::from(score))));
        }
        parquet(columns)
    };
    let first = file(vec![10, 11, 12], vec![99, 100, 101], !tagged);
    let later = file(vec![20, 21, 22], vec![1, 2, 3], true);
    let mut entries =
        [(FIRST, &first, 10_i64), (LATER, &later, later_low)].map(|(path, bytes, low)| {
            let mut entry = added_entry(path, bytes, DataContent::Data, 1, 3, None);
            let bound = |value: i64| value.to_le_bytes().to_vec();
            entry.data_file.lower_bounds.insert(17, bound(low));
            entry.data_file.upper_bounds.insert(17, bound(low + 2));
            entry
        });
    entries.sort_by(|a, b| a.data_file.file_path.cmp(&b.data_file.file_path));
    let data = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list.truncate(1);
    list[0].manifest_length = i64::try_from(data.len()).unwrap();
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["schemas"] = json!([{"type": "struct", "schema-id": schema_id, "fields": [
        {"id": 17, "name": "score", "type": "long", "required": false},
        {"id": 18, "name": "added", "type": "long", "required": false}]}]);
    metadata["current-schema-id"] = json!(schema_id);
    metadata["snapshots"][0]["schema-id"] = json!(schema_id);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects.insert("data.avro", data);
    objects.insert(FIRST, first);
    objects.insert(LATER, later);
    objects
}

/// A read by name keeps a file until the file itself shows its field IDs, for
/// a filter that comes after planning as for one that planning has.
#[test]
fn removed_schemas_leave_the_filter_to_each_file() {
    // A later schema alone, without IDs: the names decide, not the manifest.
    // With IDs, or with the first schema, the manifest describes the column.
    // A file that is ruled out can lack a column that a bound read requires.
    for (schema_id, tagged, later_low, value, files, rows) in [
        (1, false, 20, 100, 2, vec![100]),
        (1, true, 20, 21, 2, vec![21]),
        (1, true, 20, 100, 2, vec![]),
        (0, true, 20, 21, 1, vec![21]),
        // Only the manifest can rule this file out: its own statistics keep it.
        (1, true, 30, 21, 2, vec![]),
        (0, true, 30, 21, 0, vec![]),
    ] {
        let case = (schema_id, tagged, later_low, value);
        let fixture = SignedFixture::new(
            objects_after_schema_expiry(schema_id, tagged, later_low),
            ProviderResponse::Available,
        );
        let request = VisibleScanRequest::new(PIN, &[17, 18], 1, BYTE_BUDGET);
        let hints = [bound(Op::Eq, value)];
        let plan = fixture
            .published_table()
            .prepare_pruned(&["ns"], "events", fixture_credentials(), request, &hints)
            .unwrap();
        let mut stream = plan.open_all(ReadCancellation::default()).unwrap();
        let mut got = vec![];
        while let Some(batch) = stream.next_batch().unwrap() {
            got.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
        }
        got.retain(|&score| score == value);
        assert_eq!(got, rows, "{case:?}");

        let hint = ScanPredicate::Eq {
            field: "score".into(),
            value: json!(value),
        };
        let mut read = fixture.plan(None).prepare_managed().unwrap();
        read.restrict_coverage(hint.clone(), &ReadCancellation::default())
            .unwrap();
        let planned = fixture.plan(Some(&hint)).prepare_managed().unwrap();
        for read in [read, planned] {
            assert_eq!(read.plan().tasks.len(), files, "{case:?}");
        }
    }
}
