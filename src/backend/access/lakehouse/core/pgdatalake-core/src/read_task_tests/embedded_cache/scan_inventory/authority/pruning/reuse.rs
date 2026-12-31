//! A field ID in the manifest does not prove which column a name-only file reads.
use super::*;
use crate::published_reader::{
    pruning::Coverage, FilterPruningStats, IntegerComparison, IntegerCondition, IntegerPredicate,
};

#[test]
fn reused_name_keeps_both_tasks_before_open() {
    let (replay, _) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let mut objects = filter_objects(true);
    // Only schema 1 remains. Field 17 took the old name of field 7.
    let mut md: serde_json::Value = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    md["current-schema-id"] = json!(1);
    md["snapshots"][0]["schema-id"] = json!(1);
    let schema = &mut md["schemas"][0];
    schema["schema-id"] = json!(1);
    assert_eq!(schema["fields"][0]["id"], 7);
    assert_eq!(schema["fields"][2]["id"], 17);
    schema["fields"][0]["name"] = json!("former_score");
    schema["fields"][2]["name"] = json!("score");
    objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());

    let hint = r#"{"and":[{"field":"score","type":"long","op":"eq","value":21}]}"#;
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    let mut claims = expected(&objects, &witness, 2, Some(sha256(hint.as_bytes())))
        .claims()
        .clone();
    claims.input.schema_id = Some(1);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let reader = binding(&fixture);
    let bound = reader
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 1, Some(&witness), None)
        .unwrap();
    let predicate = bind_typed_pruning(bound.schema(), hint).unwrap();
    let terms = [IntegerPredicate {
        field_id: 17,
        test: IntegerCondition::Compare(IntegerComparison::Eq, 21),
    }];
    assert_eq!(
        anvai_io_contracts::predicate::bind(bound.schema(), &terms),
        Some(predicate.clone())
    );
    let full = bound.inventory();
    check_equality_delete(full);

    // Raw manifest bounds alone would discard the first file.
    assert!(!full.may_match(0, bound.schema(), &predicate));
    assert!(full.may_match(1, bound.schema(), &predicate));
    let mut narrow = full.clone();
    narrow.tasks.remove(0);
    let stale = trusted_inventory_with_facts(
        &reader,
        &bound,
        &narrow,
        &identity,
        &ScanFacts::from_inventory(3, 1),
    );

    // A separate manifest walk must retain both until each file proves its IDs.
    let manifest = fixture.plan(Some(&predicate));
    let selected = manifest.inventory();
    assert_eq!(selected.tasks, full.tasks);
    assert_eq!(selected.delete_tasks, full.delete_tasks);
    let kept = trusted_inventory(&reader, &manifest, selected, &identity);
    let recorded = trusted_inventory(&reader, &bound, full, &identity);
    assert_eq!(kept.sha256, recorded.sha256);
    let host = HostPlan {
        bound: &bound,
        trusted: recorded,
        fixture: &fixture,
        before: PLANNED_READS.repeat(2),
    };
    let check = |digest, tasks, seen: &mut Vec<u64>| {
        let candidate = ScanUnit::new(ScanUnitClaims {
            inventory: digest,
            tasks,
            end: tasks,
            ..claims.clone()
        })
        .unwrap();
        let (wire, approved) = approve(&candidate);
        let mut checks = 0;
        let unit = authorize(&wire, &approved, current, &mut checks).unwrap();
        assert_eq!(checks, 1);
        let result = host.check_assignment(unit, Some(hint), seen);
        assert_eq!(requested(&fixture), host.before);
        result
    };
    let mut seen = Vec::new();
    assert_eq!(
        check(stale.sha256, 1, &mut seen).map(|_| ()),
        Err(Refusal::InventoryMismatch)
    );
    assert_eq!(seen, [] as [u64; 0]);
    let accepted = check(kept.sha256, 2, &mut seen).unwrap();
    assert_eq!(seen, [2]);
    read_after_reuse(bound, accepted.claims(), &terms);
}

fn read_after_reuse(bound: BoundSnapshotPlan, claims: &ScanUnitClaims, terms: &[IntegerPredicate]) {
    let token = ReadCancellation::default();
    let plan = bound
        .prepare_visible(
            (&claims.input.field_ids, None),
            1,
            BYTE_BUDGET,
            &token,
            crate::read_policy::ReadPreferences::default(),
            Some(Coverage::Filter(terms)),
        )
        .unwrap();
    assert_eq!(
        plan.filter_pruning_stats(),
        Some(FilterPruningStats {
            bound: true,
            files_considered: 2,
            files_selected: 2,
        })
    );
    let mut tiles = plan.tiles(tile_limits(claims));
    let tile = tiles.next().unwrap();
    assert_eq!(tile.coverage().tasks, 0..2);
    assert!(tiles.next().is_none());
    let mut stream = tile.open(token).unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        keys.extend(long_column(batch.record_batch(), 0));
    }
    // Physical IDs select the later file's prefix, not its score. The host
    // still applies the residual to these candidates.
    assert_eq!(keys, [Some(20), Some(21), Some(22)]);
}
