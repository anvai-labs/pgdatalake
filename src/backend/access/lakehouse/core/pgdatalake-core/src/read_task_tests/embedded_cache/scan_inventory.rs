//! 06h F2 compares the v1 record with the host's manifest inventory.
//! The fixture checks the plan boundary. No executor consumes the unit.
use super::*;
use anvai_io_contracts::run_input::MetadataIdentity;
use anvai_io_contracts::scan_evidence::ScanFacts;
use anvai_io_contracts::scan_unit::{
    check_tiled_coverage, write_inventory, InventoryDelete, InventoryFile, ScanUnit,
    ScanUnitClaims, ScanUnitRefusal, TrustedInventory,
};

mod authority;
mod vectors;

// Derive the expected record from the writer's inputs, independently of
// the manifest decoder, planner and statistics head.
fn expected(
    objects: &BTreeMap<&str, Vec<u8>>,
    witness: &str,
    later_sequence: i64,
    predicate: Option<[u8; 32]>,
) -> ScanUnit {
    expected_files(
        objects,
        witness,
        [(FIRST, 1), (LATER, later_sequence)],
        predicate,
    )
}

fn expected_files<const N: usize>(
    objects: &BTreeMap<&str, Vec<u8>>,
    witness: &str,
    files: [(&str, i64); N],
    predicate: Option<[u8; 32]>,
) -> ScanUnit {
    expected_inventory(
        objects,
        witness,
        files,
        predicate,
        &[InventoryDelete {
            file: InventoryFile {
                path: &format!("{ROOT}/{DELETE}"),
                size: Some(i64::try_from(objects[DELETE].len()).unwrap()),
                sequence_number: 2,
            },
            content_offset: None,
            content_length: None,
        }],
    )
}

fn expected_with_deletes(
    objects: &BTreeMap<&str, Vec<u8>>,
    witness: &str,
    later_sequence: i64,
    predicate: Option<[u8; 32]>,
    deletes: &[InventoryDelete<'_>],
) -> ScanUnit {
    expected_inventory(
        objects,
        witness,
        [(FIRST, 1), (LATER, later_sequence)],
        predicate,
        deletes,
    )
}

fn expected_inventory<const N: usize>(
    objects: &BTreeMap<&str, Vec<u8>>,
    witness: &str,
    files: [(&str, i64); N],
    predicate: Option<[u8; 32]>,
    deletes: &[InventoryDelete<'_>],
) -> ScanUnit {
    let (_, record) = assignment(1, witness, &[17]);
    let paths = files.map(|(name, _)| format!("{ROOT}/{name}"));
    let tasks = u64::try_from(N).unwrap();
    let mut bytes = Vec::new();
    write_inventory(
        UUID.parse().unwrap(),
        PIN,
        0,
        files
            .into_iter()
            .zip(&paths)
            .map(|((name, sequence_number), path)| InventoryFile {
                path,
                size: Some(i64::try_from(objects[name].len()).unwrap()),
                sequence_number,
            }),
        deletes.iter().copied(),
        |part| bytes.extend_from_slice(part),
    )
    .unwrap();
    ScanUnit::new(ScanUnitClaims {
        audience: "reader-a".into(),
        statement: "read".into(),
        epoch: 1,
        partition: 0,
        input: record.inputs()["events"].clone(),
        predicate,
        inventory: sha256(&bytes),
        tasks,
        max_files: tasks,
        target_file_bytes: BYTE_BUDGET as u64,
        start: 0,
        end: tasks,
        expires_at_ms: 1,
    })
    .unwrap()
}

fn binding(fixture: &SignedFixture) -> ReadBinding {
    ReadBinding::new(
        UUID,
        ROOT.into(),
        "site".into(),
        "us-east-1".into(),
        &fixture.endpoint,
        "fixture".into(),
    )
    .unwrap()
}

fn trusted_inventory<'a>(
    binding: &ReadBinding,
    bound: &BoundSnapshotPlan,
    plan: &crate::scan::ScanPlan,
    identity: &'a MetadataIdentity,
) -> TrustedInventory<'a> {
    trusted_inventory_with_facts(
        binding,
        bound,
        plan,
        identity,
        &ScanFacts::from_inventory(6, 2),
    )
}

fn trusted_inventory_with_facts<'a>(
    binding: &ReadBinding,
    bound: &BoundSnapshotPlan,
    plan: &crate::scan::ScanPlan,
    identity: &'a MetadataIdentity,
    expected_facts: &ScanFacts,
) -> TrustedInventory<'a> {
    let (digest, facts) = crate::stats_head::compose(
        plan,
        bound.schema(),
        format!("{ROOT}/metadata.json"),
        binding.table_uuid(),
        format!("{ROOT}/list.avro"),
    )
    .scan
    .unwrap();
    assert_eq!(&facts, expected_facts);
    TrustedInventory {
        table_uuid: plan.table_uuid,
        snapshot_id: plan.snapshot_id,
        schema_id: plan.schema_id.try_into().unwrap(),
        metadata_identity: identity,
        sha256: digest,
        tasks: plan.tasks.len() as u64,
    }
}

#[test]
fn equal_inventories_do_not_replace_the_manifest_list_witness() {
    let objects = fixture_objects(Some(7));
    let mut older = objects.clone();
    // Reorder only the two manifests. The data and delete tasks keep
    // their respective orders, but the list has different bytes.
    let mut manifests = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    manifests.swap(0, 1);
    older.insert("list.avro", build_manifest_list_bytes(&manifests).unwrap());
    assert_ne!(older["list.avro"], objects["list.avro"]);
    let old = hex_digest(sha256(&older["list.avro"]));
    let current = hex_digest(sha256(&objects["list.avro"]));
    assert_ne!(old, current);
    let stale = expected(&older, &old, 2, None);
    let fresh = expected(&objects, &current, 2, None);
    let plan = |fixture: &SignedFixture, witness: &str| {
        let reader = binding(fixture);
        reader
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap()
            .plan_recorded(PIN, 0, Some(witness), None)
            .map(|bound| (reader, bound))
    };

    // A stale witness supplied to the planner must stop at the list.
    let rejected = SignedFixture::new(objects.clone(), ProviderResponse::Available);
    assert!(matches!(
        plan(&rejected, &old),
        Err(error) if error.0 == PgDatalakeReadStatus::ReadChangedBinding
    ));
    assert_eq!(
        requested(&rejected),
        [CATALOG, "metadata.json", "list.avro"]
    );

    let previous = SignedFixture::new(older, ProviderResponse::Available);
    let (previous_binding, before) = plan(&previous, &old).unwrap();
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let (live_binding, bound) = plan(&fixture, &current).unwrap();
    assert_eq!(before.inventory(), bound.inventory());
    let old_identity = MetadataIdentity::ManifestListSha256(old);
    let current_identity = MetadataIdentity::ManifestListSha256(current);
    let original = trusted_inventory(
        &previous_binding,
        &before,
        before.inventory(),
        &old_identity,
    );
    let trusted = trusted_inventory(&live_binding, &bound, bound.inventory(), &current_identity);
    assert_eq!(original.sha256, trusted.sha256);
    stale.check_inventory(&original, [2]).unwrap();

    // Even a matching digest cannot substitute for an independently
    // verified list. Refuse before consulting the first tile boundary.
    let mut ends = [2].into_iter();
    assert_eq!(
        stale.check_inventory(&trusted, &mut ends),
        Err(ScanUnitRefusal::PinMismatch)
    );
    assert_eq!(ends.len(), 1);
    assert_eq!(
        requested(&previous),
        [
            CATALOG,
            "metadata.json",
            "list.avro",
            "deletes.avro",
            "data.avro"
        ]
    );
    fresh.check_inventory(&trusted, ends).unwrap();
    check_ordinary_read(&fixture, bound, &[17]);
}

#[test]
fn plan_matches_the_record_before_loading_deletes() {
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let unit = expected(&objects, &witness, 2, None);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let binding = binding(&fixture);
    let bound = binding
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 0, Some(&witness), None)
        .unwrap();
    let identity = MetadataIdentity::ManifestListSha256(witness);
    let fields: Vec<_> = unit
        .claims()
        .input
        .field_ids
        .iter()
        .copied()
        .map(i64::from)
        .collect();
    crate::published_reader::transport_schema(bound.schema(), &fields).unwrap();
    let check = |plan: &crate::scan::ScanPlan| {
        let trusted = trusted_inventory(&binding, &bound, plan, &identity);
        let limits = ReadTileLimits {
            max_files: usize::try_from(unit.claims().max_files)
                .unwrap()
                .try_into()
                .unwrap(),
            target_file_bytes: unit.claims().target_file_bytes,
        };
        let tile = crate::read_tile::tile_from(&plan.tasks, 0, limits).unwrap();
        assert_eq!(tile.tasks, 0..2);
        unit.check_inventory(&trusted, [tile.tasks.end as u64])?;
        check_dispatch_cuts(plan, &trusted, &unit);
        Ok(())
    };

    // These changes preserve the file and row counts and the metadata pin.
    let mut swapped = bound.inventory().clone();
    swapped.tasks.swap(0, 1);
    let mut changed = bound.inventory().clone();
    changed.delete_tasks[0].sequence_number += 1;
    // An equality delete applies only to strictly older data. Move
    // the first data task to the delete's sequence without moving the delete.
    let mut same_sequence = bound.inventory().clone();
    let delete_sequence = same_sequence.delete_tasks[0].sequence_number;
    assert_eq!(
        (same_sequence.tasks[0].sequence_number, delete_sequence),
        (1, 2)
    );
    same_sequence.tasks[0].sequence_number = delete_sequence;
    for altered in [&swapped, &changed, &same_sequence] {
        assert_eq!(check(altered), Err(ScanUnitRefusal::InventoryMismatch));
    }
    check(bound.inventory()).unwrap();

    check_ordinary_read(&fixture, bound, &fields);
}

fn check_dispatch_cuts(
    plan: &crate::scan::ScanPlan,
    trusted: &TrustedInventory<'_>,
    unit: &ScanUnit,
) {
    let bytes: u64 = plan
        .tasks
        .iter()
        .map(|task| {
            let n = u64::try_from(task.entry.data_file.file_size_in_bytes).unwrap();
            assert!(n > 0);
            n
        })
        .sum();
    // The same two files form one tile at the exact target. Reducing
    // the target by one byte admits a cut between them.
    for target in [bytes, bytes - 1] {
        let pair = [1, 0].map(|start| {
            ScanUnit::new(ScanUnitClaims {
                start,
                end: start + 1,
                partition: start,
                target_file_bytes: target,
                ..unit.claims().clone()
            })
            .unwrap()
        });
        let claims = pair[0].claims();
        let limits = ReadTileLimits {
            max_files: usize::try_from(claims.max_files)
                .unwrap()
                .try_into()
                .unwrap(),
            target_file_bytes: claims.target_file_bytes,
        };
        let ends = crate::read_tile::tiles(&plan.tasks, limits).map(|tile| tile.tasks.end as u64);
        assert_eq!(
            check_tiled_coverage(trusted, &pair, ends),
            if target == bytes {
                Err(ScanUnitRefusal::MisalignedInterval)
            } else {
                Ok(())
            }
        );
    }
}

#[test]
fn a_matching_digest_does_not_bind_a_dropped_delete_key() {
    use crate::published_reader::transport_schema;
    use anvai_io_contracts::predicate::bind_typed_pruning;

    let objects = dropped_key_objects();
    let witness = hex_digest(sha256(&objects["list.avro"]));
    // Use an existing typed hint as synthetic evidence, without defining a wire format.
    let hint = r#"{"and":[{"field":"label","type":"string","op":"is_null","value":null}]}"#;
    let unit = expected(&objects, &witness, 1, Some(sha256(hint.as_bytes())));
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let observed = binding(&fixture)
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap();
    let metadata = observed.metadata();
    let parent = metadata.snapshot(PIN).unwrap().parent_snapshot_id.unwrap();
    let schema_id = metadata.snapshot(parent).unwrap().schema_id.unwrap();
    let earlier = metadata.schema_by_id(schema_id).unwrap();
    transport_schema(earlier, &[17, 11]).unwrap();
    let original = bind_typed_pruning(earlier, hint).unwrap();
    let changed = format!("{hint} ");
    assert_eq!(bind_typed_pruning(earlier, &changed), Some(original));
    assert_eq!(
        unit.check_evidence(Some(sha256(changed.as_bytes()))),
        Err(ScanUnitRefusal::EvidenceMismatch)
    );

    let bound = observed
        .plan_recorded(PIN, 0, Some(&witness), None)
        .unwrap();
    unit.check_evidence(Some(sha256(hint.as_bytes()))).unwrap();
    assert!(bind_typed_pruning(bound.schema(), hint).is_none());
    assert!(matches!(
        transport_schema(bound.schema(), &[17, 11]),
        Err(VisibleReadError::Unsupported(_))
    ));
    transport_schema(bound.schema(), &[17]).unwrap();
    check_ordinary_read(&fixture, bound, &[17]);
}

#[test]
fn a_new_schema_can_reuse_the_pinned_name_without_replacing_the_pin() {
    use crate::published_reader::transport_schema;
    use anvai_io_contracts::predicate::bind_typed_pruning;

    // A metadata-only change: same snapshot, list, files and delete.
    let mut objects = fixture_objects(Some(7));
    let mut md: serde_json::Value = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    let mut latest = md["schemas"][0].clone();
    latest["schema-id"] = json!(1);
    assert_eq!(latest["fields"][2]["id"], 17);
    latest["fields"][2]["name"] = json!("renamed_prefix");
    latest["fields"].as_array_mut().unwrap().push(json!(
        {"id": 19, "name": "prefix", "type": "long", "required": false}
    ));
    md["schemas"].as_array_mut().unwrap().push(latest);
    md["current-schema-id"] = json!(1);
    md["last-column-id"] = json!(19);
    objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());

    let witness = hex_digest(sha256(&objects["list.avro"]));
    let hint = r#"{"and":[{"field":"renamed_prefix","type":"long","op":"eq","value":12}]}"#;
    let unit = expected(&objects, &witness, 2, Some(sha256(hint.as_bytes())));
    let projection = &unit.claims().input.field_ids;
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let observed = binding(&fixture)
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap();
    let current = observed.metadata().current_schema().unwrap();
    let reused = transport_schema(current, &[19]).unwrap();
    assert!(bind_typed_pruning(current, hint).is_some());
    assert_eq!(
        transport_schema(current, projection)
            .unwrap()
            .field(0)
            .name(),
        "renamed_prefix"
    );

    let bound = observed
        .plan_recorded(PIN, 0, Some(&witness), None)
        .unwrap();
    let selected = bound.schema();
    unit.check_evidence(Some(sha256(hint.as_bytes()))).unwrap();
    assert!(bind_typed_pruning(selected, hint).is_none());
    assert!(matches!(
        transport_schema(selected, &[19]),
        Err(VisibleReadError::Unsupported(_))
    ));

    let pinned = transport_schema(selected, projection).unwrap();
    assert_eq!(pinned.field(0).name(), "prefix");
    assert_eq!(pinned.field(0).name(), reused.field(0).name());
    assert_eq!(pinned.field(0).data_type(), reused.field(0).data_type());
    assert_eq!(pinned.field(0).is_nullable(), reused.field(0).is_nullable());
    assert_eq!(pinned.field(0).metadata()[PARQUET_FIELD_ID_META_KEY], "17");
    assert_eq!(reused.field(0).metadata()[PARQUET_FIELD_ID_META_KEY], "19");
    check_ordinary_read(&fixture, bound, &[17]);
}

fn requested(fixture: &SignedFixture) -> Vec<&'static str> {
    fixture
        .requests()
        .iter()
        .map(|request| request.name)
        .collect()
}

fn check_ordinary_read(fixture: &SignedFixture, bound: BoundSnapshotPlan, fields: &[i64]) {
    assert_eq!(
        ordinary_keys(fixture, bound, fields, DELETE),
        [11, 12, 20, 21, 22].map(Some)
    );
}

fn ordinary_keys(
    fixture: &SignedFixture,
    bound: BoundSnapshotPlan,
    fields: &[i64],
    delete: &str,
) -> Vec<Option<i64>> {
    assert_eq!(
        requested(fixture),
        [
            CATALOG,
            "metadata.json",
            "list.avro",
            "data.avro",
            "deletes.avro"
        ]
    );

    // Positive control on the same bound plan, through the ordinary Reader.
    let mut stream = bound
        .into_visible_stream(
            fields,
            1,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(long_column(batch.record_batch(), 0).iter());
    }
    let calls = fixture.requests();
    for name in [delete, FIRST, LATER] {
        assert!(calls
            .iter()
            .any(|r| r.name == name && r.method == Method::Get));
    }
    rows
}
