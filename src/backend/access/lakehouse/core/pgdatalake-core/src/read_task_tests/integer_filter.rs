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

fn scan(
    hints: &[IntegerPredicate],
    metrics: bool,
) -> (Vec<i64>, DataRequests, DataRequests, u64, u64) {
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
        assert!(rows.contains(&20)); // Mixed group is intentionally a superset.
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
        (Op::Eq, 11, vec![11, 12]),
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

#[test]
fn recorded_filter_keeps_grant_checks_and_does_not_fetch_impossible_data() {
    use crate::catalog::publication::{hex_digest, sha256};
    use crate::catalog::run_input::{RunRecord, RunRequest};
    use crate::published_reader::catalog_run::CatalogRunBinding;
    use crate::published_reader::run::{RecordedRun, RunAccess, RunReadLimits};
    let objects = fixture_objects(Some(7));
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
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let table = fixture.published_table();
    let binding = CatalogRunBinding {
        table: &table,
        namespace: &["ns"],
        table_name: "events",
        installation: "trial",
        authority: "trial",
        profile: "direct-rest-s3",
        binding_id: "events",
        generation: 1,
        reference: "main",
    };
    let allowed = std::cell::Cell::new(false);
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
    let stale = std::sync::Arc::new(arrow::datatypes::Schema::empty());
    assert!(matches!(
        open(i64::MAX, Some(stale)),
        Err(VisibleReadError::BindingChanged(_))
    ));
    assert_eq!(object_requests(&fixture, 0, FIRST), []);
    assert_eq!(object_requests(&fixture, 0, LATER), []);
    let mut stream = open(20, None).unwrap();
    let batch = stream.next_batch().unwrap().unwrap();
    assert_eq!(
        long_column(batch.record_batch(), 0).values().as_ref(),
        &[20_i64, 21, 22]
    );
    assert_eq!(object_requests(&fixture, 0, FIRST).len(), 2);
    drop(batch);
    allowed.set(false);
    assert!(matches!(
        stream.next_batch(),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    allowed.set(true);
    assert!(matches!(
        stream.next_batch(),
        Err(VisibleReadError::PermissionDenied(_))
    ));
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
        assert_eq!(matches, vec![11, 12]);
        assert_eq!(
            scan(&[term(IntegerCondition::Between(12, 20))], metrics).0,
            vec![11, 12, 20, 21, 22]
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
