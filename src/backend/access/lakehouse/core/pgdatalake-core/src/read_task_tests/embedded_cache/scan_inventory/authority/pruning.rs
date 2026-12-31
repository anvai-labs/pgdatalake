//! Planning only. A filtered plan cannot open a published stream.
use super::*;
use crate::read_task_tests::integer_filter::filter_objects;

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
    assert_eq!(plan.delete_tasks.len(), 1);
    // The inventory digest alone does not encode the delete kind or key IDs.
    let delete = &plan.delete_tasks[0].entry.data_file;
    assert_eq!(
        delete.content,
        crate::manifest::DataContent::EqualityDeletes
    );
    assert_eq!(delete.equality_ids.as_deref(), Some([11].as_slice()));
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
