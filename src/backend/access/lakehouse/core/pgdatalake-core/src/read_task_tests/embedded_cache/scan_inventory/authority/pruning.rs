//! Manifest pruning is planning-only. Late pruning starts with an unfiltered plan.
use super::*;
use crate::read_task_tests::integer_filter::filter_objects;

fn check_equality_delete(plan: &crate::scan::ScanPlan) {
    assert_eq!(plan.delete_tasks.len(), 1);
    // The inventory digest alone does not encode the delete kind or key IDs.
    let delete = &plan.delete_tasks[0].entry.data_file;
    assert_eq!(
        delete.content,
        crate::manifest::DataContent::EqualityDeletes
    );
    assert_eq!(delete.equality_ids.as_deref(), Some([11].as_slice()));
}

#[test]
fn pruned_assignment_rejects_the_other_file_before_delete_loading() {
    let (replay, bindings) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let case = bindings
        .cases
        .iter()
        .find(|c| c.id == "matching_evidence")
        .unwrap();
    let evidence = case.evidence.as_deref().unwrap();
    let objects = filter_objects(true);
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    let original = case.predicate.as_deref().unwrap();
    // Keep the evidence, file and row counts and the delete descriptor
    // fixed. Only the data file used for the inventory digest changes.
    let mint = |file| {
        expected_files(
            &objects,
            &witness,
            [file],
            Some(sha256(original.as_bytes())),
        )
    };
    let correct = mint((FIRST, 1));
    let wrong = mint((LATER, 2));
    assert_ne!(correct.claims().inventory, wrong.claims().inventory);

    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let reader = binding(&fixture);
    let pinned = reader
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 0, Some(&witness), None)
        .unwrap();
    let full = trusted_inventory(&reader, &pinned, pinned.inventory(), &identity);
    assert_eq!(requested(&fixture), PLANNED_READS);

    // Only the recorded walk checks the list witness. The second walk
    // uses the same immutable fixture and snapshot with manifest pruning.
    correct
        .check_evidence(Some(sha256(evidence.as_bytes())))
        .unwrap();
    let predicate = bind_typed_pruning(pinned.schema(), evidence).unwrap();
    let bound = fixture.plan(Some(&predicate));
    let plan = bound.inventory();
    assert_eq!(plan.tasks.len(), 1);
    check_equality_delete(plan);
    let trusted = trusted_inventory_with_facts(
        &reader,
        &bound,
        plan,
        &identity,
        &ScanFacts::from_inventory(3, 1),
    );
    assert_eq!(trusted.sha256, correct.claims().inventory);
    assert_ne!(trusted.sha256, full.sha256);
    let host = HostPlan {
        bound: &bound,
        trusted,
        fixture: &fixture,
        before: PLANNED_READS.repeat(2),
    };
    assert_eq!(requested(&fixture), host.before);
    for (candidate, accept) in [(wrong, false), (correct, true)] {
        let (wire, approved) = approve(&candidate);
        let mut checks = 0;
        let unit = authorize(&wire, &approved, current, &mut checks).unwrap();
        assert_eq!(checks, 1);
        let mut seen = Vec::new();
        let result = host.check_assignment(unit, Some(evidence), &mut seen);
        if accept {
            result.unwrap();
            assert_eq!(seen, [1]);
        } else {
            assert!(matches!(result, Err(Refusal::InventoryMismatch)));
            assert_eq!(seen, [] as [u64; 0]);
        }
        assert_eq!(requested(&fixture), host.before);
    }
}

#[test]
fn late_filter_checks_the_assignment_and_reads_from_one_recorded_walk() {
    use crate::published_reader::{IntegerComparison, IntegerCondition, IntegerPredicate};

    let (replay, bindings) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let case = bindings
        .cases
        .iter()
        .find(|c| c.id == "matching_evidence")
        .unwrap();
    let evidence = case.evidence.as_deref().unwrap();
    let digest = sha256(case.predicate.as_deref().unwrap().as_bytes());
    let terms = [IntegerPredicate {
        field_id: 17,
        test: IntegerCondition::Compare(IntegerComparison::Eq, 12),
    }];
    let objects = filter_objects(true);
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    for (file, accept) in [((LATER, 2), false), ((FIRST, 1), true)] {
        let expected = expected_files(&objects, &witness, [file], Some(digest));
        // With room for both files the unpruned inventory has no cut at one.
        let candidate = ScanUnit::new(ScanUnitClaims {
            max_files: 2,
            ..expected.claims().clone()
        })
        .unwrap();
        let (wire, approved) = approve(&candidate);
        let mut checks = 0;
        let unit = authorize(&wire, &approved, current, &mut checks).unwrap();
        assert_eq!(checks, 1);
        unit.check_evidence(Some(sha256(evidence.as_bytes())))
            .unwrap();

        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let reader = binding(&fixture);
        let bound = reader
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap()
            .plan_recorded(PIN, 0, Some(&witness), None)
            .unwrap();
        let claims = unit.claims();
        transport_schema(bound.schema(), &claims.input.field_ids).unwrap();
        let predicate = bind_typed_pruning(bound.schema(), evidence).unwrap();
        assert_eq!(
            anvai_io_contracts::predicate::bind(bound.schema(), &terms),
            Some(predicate.clone())
        );

        // Preview only the metadata used by the digest and tile planner.
        // Visible preparation still receives the entire admitted snapshot.
        let full = bound.inventory();
        let mut preview = full.clone();
        preview.tasks = preview
            .tasks
            .into_iter()
            .enumerate()
            .filter(|(index, _)| full.may_match(*index, bound.schema(), &predicate))
            .map(|(_, task)| task)
            .collect();
        check_equality_delete(&preview);
        let trusted = trusted_inventory_with_facts(
            &reader,
            &bound,
            &preview,
            &identity,
            &ScanFacts::from_inventory(3, 1),
        );
        let limits = tile_limits(claims);
        assert_eq!(
            crate::read_tile::tile_from(&full.tasks, 0, limits)
                .unwrap()
                .tasks,
            0..2
        );
        let mut seen = Vec::new();
        let ends = crate::read_tile::tiles(&preview.tasks, limits)
            .map(|tile| tile.tasks.end as u64)
            .inspect(|end| seen.push(*end));
        let result = unit.check_inventory(&trusted, ends);
        assert_eq!(requested(&fixture), PLANNED_READS);
        if !accept {
            assert_eq!(result, Err(Refusal::InventoryMismatch));
            assert_eq!(seen, [] as [u64; 0]);
            continue;
        }
        assert_eq!(seen, [1]);
        result.unwrap();
        read_late_filter(&fixture, bound, claims, &terms);
    }
}

fn read_late_filter(
    fixture: &SignedFixture,
    bound: BoundSnapshotPlan,
    claims: &ScanUnitClaims,
    terms: &[crate::published_reader::IntegerPredicate],
) {
    use crate::published_reader::{pruning::Coverage, FilterPruningStats};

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
            files_selected: 1,
        })
    );
    assert!(object_requests(fixture, 0, DELETE)
        .iter()
        .any(|r| r.method == Method::Get));
    let mut tiles = plan.tiles(tile_limits(claims));
    let tile = tiles.next().unwrap();
    let tasks = &tile.coverage().tasks;
    assert_eq!(
        tasks.start as u64..tasks.end as u64,
        claims.start..claims.end
    );
    assert!(tiles.next().is_none());
    let mut stream = tile.open(token).unwrap();
    let planned = requested(fixture);
    assert!(planned[PLANNED_READS.len()..]
        .iter()
        .all(|&name| name == DELETE));

    let mut keys: Vec<Option<i64>> = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        keys.extend(long_column(batch.record_batch(), 0));
    }
    // The equality delete removes 10. The host still has to reject 11.
    assert_eq!(keys, [Some(11), Some(12)]);
    let calls = fixture.requests();
    assert!(calls[planned.len()..].iter().all(|r| r.name == FIRST));
    assert!(calls
        .iter()
        .any(|r| r.name == FIRST && r.method == Method::Get));
}
