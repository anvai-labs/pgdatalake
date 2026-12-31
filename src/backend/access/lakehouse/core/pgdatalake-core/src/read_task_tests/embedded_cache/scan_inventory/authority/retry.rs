//! One synthetic host retries the same assignment against a fresh recorded plan.
use super::*;
use Refusal::{
    Denied, InvalidTag, InventoryMismatch, MisalignedInterval, ProjectionMismatch, StaleEpoch,
    WrongAudience,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Retry {
    planned_reads: [String; 5],
    payload_order: [String; 2],
    cases: [Trace; 10],
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Trace {
    id: String,
    result: String,
    live_checks: usize,
    ends: Vec<u64>,
    reads: String,
}

impl Retry {
    fn check_reads(&self, fixture: &SignedFixture, trace: &Trace, result: Result<(), Refusal>) {
        let calls = requested(fixture);
        let reads = match result {
            Ok(()) => {
                // This one-file Reader loads equality deletes during preparation,
                // then opens the assigned tile. Multiple ranges per file are fine.
                let mut payload = calls.strip_prefix(&PLANNED_READS).unwrap().to_vec();
                payload.dedup();
                assert_eq!(payload, self.payload_order, "{}", trace.id);
                assert_eq!(payload, [DELETE, FIRST]);
                "tile"
            }
            Err(ProjectionMismatch | InventoryMismatch | MisalignedInterval) => {
                assert_eq!(calls, PLANNED_READS, "{}", trace.id);
                "plan"
            }
            Err(_) => {
                assert!(calls.is_empty(), "{}", trace.id);
                "none"
            }
        };
        assert_eq!(reads, trace.reads, "{}", trace.id);
    }
}

#[test]
fn retry_requires_fresh_approval_and_the_same_inventory() {
    let (replay, _) = replay_inputs();
    let case = |name: &str| replay.cases.iter().find(|c| c.id == name).unwrap();
    let current = case("current");
    let retry = case("new_attempt");
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    let mint = |attempt: &Case, later_sequence, field, max_files| {
        let whole = expected(&objects, &witness, later_sequence, None);
        let pair = one_file_units(&ScanUnitClaims {
            epoch: attempt.epoch.parse().unwrap(),
            ..whole.claims().clone()
        })
        .map(|unit| {
            let mut claims = unit.claims().clone();
            claims.input.field_ids = vec![field];
            claims.max_files = max_files;
            ScanUnit::new(claims).unwrap()
        });
        // Exact coverage alone permits even the deliberately misaligned cut.
        anvai_io_contracts::scan_unit::check_coverage(2, &pair).unwrap();
        approve(&pair[0])
    };
    let (original, approved) = mint(current, 2, 17, 1);
    let (fresh, renewed) = mint(retry, 2, 17, 1);
    assert_ne!(approved, renewed);
    // Only the sequence of the file outside the assigned interval changes.
    let (wrong, changed) = mint(retry, 1, 17, 1);
    let (unbound, extra) = mint(retry, 2, 19, 1);
    let (misaligned, wider) = mint(retry, 2, 17, 2);
    let attempts: [_; 10] = [
        ("original", &original, &approved, current, Ok(())),
        ("renewed", &fresh, &renewed, retry, Ok(())),
        ("old_epoch", &original, &approved, retry, Err(StaleEpoch)),
        ("old_approval", &fresh, &approved, retry, Err(InvalidTag)),
        ("future_epoch", &fresh, &renewed, current, Err(StaleEpoch)),
        (
            "other_enrollment",
            &original,
            &approved,
            case("other_enrollment"),
            Err(WrongAudience),
        ),
        (
            "revoked",
            &original,
            &approved,
            case("revoked"),
            Err(Denied),
        ),
        (
            "unbound_projection",
            &unbound,
            &extra,
            retry,
            Err(ProjectionMismatch),
        ),
        (
            "changed_inventory",
            &wrong,
            &changed,
            retry,
            Err(InventoryMismatch),
        ),
        (
            "invalid_cut",
            &misaligned,
            &wider,
            retry,
            Err(MisalignedInterval),
        ),
    ];
    assert_eq!(replay.retry.planned_reads, PLANNED_READS);
    for ((id, wire, message, attempt, expected), trace) in
        attempts.into_iter().zip(&replay.retry.cases)
    {
        assert_eq!(id, trace.id);
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let mut checks = 0;
        let mut ends = Vec::new();
        let result = authorize(wire, message, attempt, &mut checks).and_then(|unit| {
            check_and_read(
                &fixture,
                unit,
                &witness,
                &identity,
                &mut ends,
                replay.first_keys,
            )
        });
        assert_eq!(result, expected, "{id}");
        assert_eq!(
            result.err().map_or("ok", Refusal::code),
            trace.result,
            "{id}"
        );
        assert_eq!(checks, trace.live_checks, "{id}");
        assert_eq!(ends, trace.ends, "{id}");
        replay.retry.check_reads(&fixture, trace, result);
    }
}

fn check_and_read(
    fixture: &SignedFixture,
    unit: ScanUnit,
    witness: &str,
    identity: &MetadataIdentity,
    ends: &mut Vec<u64>,
    first_keys: [i64; 2],
) -> Result<(), Refusal> {
    let reader = binding(fixture);
    let bound = reader
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 0, Some(witness), None)
        .unwrap();
    let host = HostPlan {
        bound: &bound,
        trusted: trusted_inventory(&reader, &bound, bound.inventory(), identity),
        fixture,
        before: requested(fixture),
    };
    assert_eq!(host.before, PLANNED_READS);
    let accepted = host.check_assignment(unit, None, ends)?;
    assert_eq!(requested(fixture), host.before);
    read_assignment(fixture, bound, accepted.claims(), first_keys);
    Ok(())
}
