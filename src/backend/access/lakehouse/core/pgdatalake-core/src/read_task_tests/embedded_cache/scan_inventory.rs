//! 06h F2 compares the v1 record with the host's manifest inventory.
//! The fixture checks the plan boundary. No executor consumes the unit.
use super::*;
use anvai_io_contracts::run_input::MetadataIdentity;
use anvai_io_contracts::scan_evidence::ScanFacts;
use anvai_io_contracts::scan_unit::{
    write_inventory, InventoryDelete, InventoryFile, ScanUnit, ScanUnitClaims, ScanUnitRefusal,
    TrustedInventory,
};

// Derive the expected record from the writer's inputs, independently of
// the manifest decoder, planner and statistics head.
fn expected(objects: &BTreeMap<&str, Vec<u8>>, witness: &str) -> ScanUnit {
    let (_, record) = assignment(1, witness, &[17]);
    let first = format!("{ROOT}/{FIRST}");
    let later = format!("{ROOT}/{LATER}");
    let delete = format!("{ROOT}/{DELETE}");
    let mut bytes = Vec::new();
    write_inventory(
        UUID.parse().unwrap(),
        PIN,
        0,
        [
            InventoryFile {
                path: &first,
                size: Some(objects[FIRST].len() as i64),
                sequence_number: 1,
            },
            InventoryFile {
                path: &later,
                size: Some(objects[LATER].len() as i64),
                sequence_number: 2,
            },
        ],
        [InventoryDelete {
            file: InventoryFile {
                path: &delete,
                size: Some(objects[DELETE].len() as i64),
                sequence_number: 2,
            },
            content_offset: None,
            content_length: None,
        }],
        |part| bytes.extend_from_slice(part),
    )
    .unwrap();
    ScanUnit::new(ScanUnitClaims {
        audience: "reader-a".into(),
        statement: "read".into(),
        epoch: 1,
        partition: 0,
        input: record.inputs()["events"].clone(),
        predicate: None,
        inventory: sha256(&bytes),
        tasks: 2,
        max_files: 2,
        target_file_bytes: BYTE_BUDGET as u64,
        start: 0,
        end: 2,
        expires_at_ms: 1,
    })
    .unwrap()
}

#[test]
fn plan_matches_the_record_before_loading_deletes() {
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let unit = expected(&objects, &witness);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let binding = ReadBinding::new(
        UUID,
        ROOT.into(),
        "site".into(),
        "us-east-1".into(),
        &fixture.endpoint,
        "fixture".into(),
    )
    .unwrap();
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
        let (digest, facts) = crate::stats_head::compose(
            plan,
            bound.schema(),
            format!("{ROOT}/metadata.json"),
            binding.table_uuid(),
            format!("{ROOT}/list.avro"),
        )
        .scan
        .unwrap();
        assert_eq!(facts, ScanFacts::from_inventory(6, 2));
        let trusted = TrustedInventory {
            table_uuid: plan.table_uuid,
            snapshot_id: plan.snapshot_id,
            schema_id: plan.schema_id.try_into().unwrap(),
            metadata_identity: &identity,
            sha256: digest,
            tasks: plan.tasks.len() as u64,
        };
        let limits = ReadTileLimits {
            max_files: usize::try_from(unit.claims().max_files)
                .unwrap()
                .try_into()
                .unwrap(),
            target_file_bytes: unit.claims().target_file_bytes,
        };
        let tile = crate::read_tile::tile_from(&plan.tasks, 0, limits).unwrap();
        assert_eq!(tile.tasks, 0..2);
        unit.check_inventory(&trusted, [tile.tasks.end as u64])
    };

    // These changes preserve the file and row counts and the metadata pin.
    let mut swapped = bound.inventory().clone();
    swapped.tasks.swap(0, 1);
    let mut changed = bound.inventory().clone();
    changed.delete_tasks[0].sequence_number += 1;
    for altered in [&swapped, &changed] {
        assert_eq!(check(altered), Err(ScanUnitRefusal::InventoryMismatch));
    }
    check(bound.inventory()).unwrap();

    let requests = fixture.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request.name)
            .collect::<Vec<_>>(),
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
            &fields,
            1,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
    }
    assert_eq!(rows, [11, 12, 20, 21, 22]);
    let calls = fixture.requests();
    for name in [DELETE, FIRST, LATER] {
        assert!(calls
            .iter()
            .any(|r| r.name == name && r.method == Method::Get));
    }
}
