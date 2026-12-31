//! Manifest pruning is planning-only. Late pruning starts with an unfiltered plan.
use super::*;
use crate::read_task_tests::integer_filter::filter_objects;

mod reuse;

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
    let (_, bindings) = replay_inputs();
    let case = bindings
        .cases
        .iter()
        .find(|c| c.id == "matching_evidence")
        .unwrap();
    check_late_filter(
        12,
        case.predicate.as_deref().unwrap(),
        case.evidence.as_deref().unwrap(),
        Some(0),
    );
}

#[test]
fn late_filter_moves_the_second_file_to_the_first_tile() {
    let evidence = r#"{"and":[{"field":"prefix","type":"long","op":"eq","value":21}]}"#;
    check_late_filter(21, evidence, evidence, Some(1));
}

#[test]
fn late_filter_with_no_matching_file_dispatches_no_units() {
    let evidence = r#"{"and":[{"field":"prefix","type":"long","op":"eq","value":15}]}"#;
    check_late_filter(15, evidence, evidence, None);
}

fn check_late_filter(value: i64, original: &str, evidence: &str, selected: Option<usize>) {
    use crate::published_reader::{IntegerComparison, IntegerCondition, IntegerPredicate};

    let (replay, _) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let digest = sha256(original.as_bytes());
    let terms = [IntegerPredicate {
        field_id: 17,
        test: IntegerCondition::Compare(IntegerComparison::Eq, value),
    }];
    let objects = filter_objects(true);
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    let files = [(FIRST, 1), (LATER, 2)];
    for (index, file) in files.into_iter().enumerate() {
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
        assert_eq!(claims.input.field_ids, [17]);
        let schema = transport_schema(bound.schema(), &claims.input.field_ids).unwrap();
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
        if let Some(ordinal) = selected {
            let (name, sequence) = files[ordinal];
            let task = &full.tasks[ordinal];
            assert_eq!(task.entry.data_file.file_path, format!("{ROOT}/{name}"));
            assert_eq!(task.sequence_number, sequence);
            assert_eq!(preview.tasks.len(), 1);
            assert_eq!(preview.tasks[0].sequence_number, sequence);
            assert_eq!(&preview.tasks[0], task);
        }
        let facts = match selected {
            Some(_) => ScanFacts::from_inventory(3, 1),
            None => ScanFacts::from_inventory(0, 0),
        };
        let trusted = trusted_inventory_with_facts(&reader, &bound, &preview, &identity, &facts);
        let limits = tile_limits(claims);
        assert_eq!(
            crate::read_tile::tile_from(&full.tasks, 0, limits)
                .unwrap()
                .tasks,
            0..2
        );
        let accepted = Some(index) == selected;
        check_late_cut(&unit, &trusted, &preview, accepted);
        assert_eq!(requested(&fixture), PLANNED_READS);
        if accepted {
            read_late_filter(
                &fixture,
                bound,
                claims,
                &terms,
                &schema,
                file.0,
                objects[file.0].len() as u64,
            );
        }
    }
}

fn check_late_cut(
    unit: &ScanUnit,
    trusted: &TrustedInventory<'_>,
    preview: &crate::scan::ScanPlan,
    accepted: bool,
) {
    let mut ends = crate::read_tile::tiles(&preview.tasks, tile_limits(unit.claims()))
        .map(|tile| tile.tasks.end as u64);
    // Observe even an attempt to read from an empty iterator.
    let mut polls = Vec::new();
    let result = unit.check_inventory(
        trusted,
        std::iter::from_fn(|| {
            let end = ends.next();
            polls.push(end);
            end
        }),
    );
    if accepted {
        result.unwrap();
        assert_eq!(polls, [Some(1)]);
        return;
    }
    assert_eq!(result, Err(Refusal::InventoryMismatch));
    assert_eq!(polls, [] as [Option<u64>; 0]);
    if trusted.tasks == 0 {
        // Empty coverage has no unit, even with a delete descriptor.
        check_tiled_coverage(trusted, &[], ends).unwrap();
        assert_eq!(
            check_tiled_coverage(trusted, &[], [1]),
            Err(Refusal::MisalignedInterval)
        );
    }
}

fn read_late_filter(
    fixture: &SignedFixture,
    bound: BoundSnapshotPlan,
    claims: &ScanUnitClaims,
    terms: &[crate::published_reader::IntegerPredicate],
    schema: &arrow::datatypes::SchemaRef,
    name: &str,
    bytes: u64,
) {
    use crate::published_reader::{pruning::Coverage, FilterPruningStats};

    let token = ReadCancellation::default();
    let plan = bound
        .prepare_visible(
            (&claims.input.field_ids, Some(schema)),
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
    assert_eq!(tile.coverage().manifest_file_bytes, Some(bytes));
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
        assert_eq!(batch.record_batch().schema_ref(), schema);
        keys.extend(long_column(batch.record_batch(), 0));
    }
    // The sequence-2 equality delete removes 10 but leaves the same
    // label on 20 intact. The host still has to apply its residual.
    match name {
        FIRST => assert_eq!(keys, [Some(11), Some(12)]),
        LATER => assert_eq!(keys, [Some(20), Some(21), Some(22)]),
        _ => unreachable!(),
    }
    let calls = fixture.requests();
    assert!(calls[planned.len()..].iter().all(|r| r.name == name));
    assert!(calls
        .iter()
        .any(|r| r.name == name && r.method == Method::Get));
}
