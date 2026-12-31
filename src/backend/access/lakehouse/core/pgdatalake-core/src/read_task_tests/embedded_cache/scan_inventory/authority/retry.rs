//! One synthetic host retries the same assignment against a fresh recorded plan.
use super::*;

#[test]
fn retry_requires_fresh_approval_and_the_same_inventory() {
    let (replay, _) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let retry = replay.cases.iter().find(|c| c.id == "new_attempt").unwrap();
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    let mint = |attempt: &Case, later_sequence| {
        let whole = expected(&objects, &witness, later_sequence, None);
        let pair = one_file_units(&ScanUnitClaims {
            epoch: attempt.epoch.parse().unwrap(),
            ..whole.claims().clone()
        });
        anvai_io_contracts::scan_unit::check_coverage(2, &pair).unwrap();
        approve(&pair[0])
    };
    let (original, approved) = mint(current, 2);
    let (fresh, renewed) = mint(retry, 2);
    assert_ne!(approved, renewed);
    // Only the sequence of the file outside the assigned interval changes.
    let (wrong, changed) = mint(retry, 1);

    for (wire, message, attempt, expected) in [
        (&original, &approved, current, Ok(())),
        (&fresh, &renewed, retry, Ok(())),
        (&original, &approved, retry, Err(Refusal::StaleEpoch)),
        (&fresh, &approved, retry, Err(Refusal::InvalidTag)),
        (&fresh, &renewed, current, Err(Refusal::StaleEpoch)),
        (&wrong, &changed, retry, Err(Refusal::InventoryMismatch)),
    ] {
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let mut checks = 0;
        let mut ends = Vec::new();
        let result = authorize(wire, message, attempt, &mut checks).and_then(|unit| {
            let reader = binding(&fixture);
            let bound = reader
                .observe(&["ns"], "events", fixture.client(), None)
                .unwrap()
                .plan_recorded(PIN, 0, Some(&witness), None)
                .unwrap();
            let host = HostPlan {
                bound: &bound,
                trusted: trusted_inventory(&reader, &bound, bound.inventory(), &identity),
                fixture: &fixture,
                before: requested(&fixture),
            };
            assert_eq!(host.before, PLANNED_READS);
            let accepted = host.check_assignment(unit, None, &mut ends)?;
            assert_eq!(requested(&fixture), host.before);
            read_assignment(&fixture, bound, accepted.claims(), replay.first_keys);
            Ok(())
        });
        assert_eq!(result, expected, "{}", attempt.id);
        assert_eq!(checks, usize::from(expected != Err(Refusal::InvalidTag)));
        let calls = requested(&fixture);
        match expected {
            Ok(()) => {
                assert_eq!(ends, [1]);
                assert!(calls[PLANNED_READS.len()..]
                    .iter()
                    .all(|&name| matches!(name, DELETE | FIRST)));
            }
            Err(refusal) => {
                assert_eq!(ends, [] as [u64; 0]);
                if refusal == Refusal::InventoryMismatch {
                    assert_eq!(calls, PLANNED_READS);
                } else {
                    assert_eq!(calls, [] as [&str; 0]);
                }
            }
        }
    }
}
