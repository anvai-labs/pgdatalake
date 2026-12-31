//! A local test host. The recorded Reader does not accept `ScanUnit` records.
use super::*;
use anvai_io_contracts::scan_unit::{ScanUnitRefusal as Refusal, SealedScanUnit};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Replay {
    version: u8,
    first_keys: [i64; 2],
    cases: Vec<Case>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    audience: String,
    epoch: String,
    now_ms: String,
    grant: String,
    generation: i64,
    result: String,
    live_checks: usize,
}

// One enrolled statement, one live attempt. Only the fixture host knows
// the time, the current generation and the exact message it approved.
fn authorize(
    wire: &SealedScanUnit,
    approved: &[u8],
    case: &Case,
    checks: &mut usize,
) -> Result<ScanUnit, Refusal> {
    let unit = wire.open(&case.audience, |message, tag| {
        if message != approved || tag != [1] {
            return Err(Refusal::InvalidTag);
        }
        Ok(())
    })?;
    *checks += 1;
    let claims = unit.claims();
    let epoch = case.epoch.parse::<u64>().unwrap();
    let now_ms = case.now_ms.parse::<u64>().unwrap();
    if claims.statement != "read" || claims.epoch != epoch {
        return Err(Refusal::StaleEpoch);
    }
    if now_ms > claims.expires_at_ms {
        return Err(Refusal::Expired);
    }
    let generation = match case.grant.as_str() {
        "revoked" => return Err(Refusal::Denied),
        "unavailable" => return Err(Refusal::Unavailable),
        "live" => case.generation,
        other => panic!("unknown test grant {other}"),
    };
    if claims.input.generation != generation {
        return Err(Refusal::ChangedBinding);
    }
    Ok(unit)
}

/// What planning the recorded snapshot reads, in order.
const PLANNED_READS: [&str; 5] = [
    CATALOG,
    "metadata.json",
    "list.avro",
    "data.avro",
    "deletes.avro",
];

/// The cases of the replay fixture, in its order.
const REPLAYED_CASES: [&str; 10] = [
    "widened",
    "changed_projection",
    "changed_tag",
    "other_enrollment",
    "new_attempt",
    "past_expiry",
    "revoked",
    "offline",
    "rotated",
    "current",
];

/// The two units of one file each that together cover `whole`.
fn one_file_units(whole: &ScanUnitClaims) -> [ScanUnit; 2] {
    [0, 1].map(|start| {
        ScanUnit::new(ScanUnitClaims {
            max_files: 1,
            partition: start,
            start,
            end: start + 1,
            ..whole.clone()
        })
        .unwrap()
    })
}

#[test]
fn replay_assignment_before_delete_loading() {
    let replay: Replay = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/scan-unit-host-v1.json"
    ))
    .unwrap();
    assert_eq!(replay.version, 1);
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let whole = expected(&objects, &witness, 2, None);
    let pair = one_file_units(whole.claims());
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    anvai_io_contracts::scan_unit::check_coverage(2, &pair).unwrap();
    let mut approved = Vec::new();
    let wire = pair[0]
        .seal(|message| {
            approved.extend_from_slice(message);
            Ok(vec![1])
        })
        .unwrap();

    for _ in 0..2 {
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let reader = binding(&fixture);
        let bound = reader
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap()
            .plan_recorded(PIN, 0, Some(&witness), None)
            .unwrap();
        let plan = bound.inventory();
        let trusted = trusted_inventory(&reader, &bound, plan, &identity);
        let limits = ReadTileLimits {
            max_files: 1.try_into().unwrap(),
            target_file_bytes: BYTE_BUDGET as u64,
        };
        let ends = || crate::read_tile::tiles(&plan.tasks, limits).map(|t| t.tasks.end as u64);
        check_tiled_coverage(&trusted, &pair, ends()).unwrap();
        let before = requested(&fixture);
        assert_eq!(before, PLANNED_READS);
        let mut seen = Vec::new();
        let mut accepted = None;
        for case in &replay.cases {
            let id = case.id.as_str();
            let edited = match id {
                "widened" | "changed_projection" => {
                    let mut claims = pair[0].claims().clone();
                    if id == "widened" {
                        claims.end = 2;
                    } else {
                        claims.input.field_ids.push(11);
                    }
                    // Control: schema and tile checks alone allow these changes.
                    crate::published_reader::transport_schema(
                        bound.schema(),
                        &claims.input.field_ids,
                    )
                    .unwrap();
                    let candidate = ScanUnit::new(claims).unwrap();
                    candidate.check_inventory(&trusted, ends()).unwrap();
                    Some(candidate.seal(|_| Ok(wire.tag().to_vec())).unwrap())
                }
                "changed_tag" => Some(SealedScanUnit::new(wire.json().to_vec(), vec![2]).unwrap()),
                _ => None,
            };
            let received = edited.as_ref().unwrap_or(&wire);
            let mut checks = 0;
            let result = authorize(received, &approved, case, &mut checks).and_then(|unit| {
                unit.check_evidence(None)?;
                crate::published_reader::transport_schema(
                    bound.schema(),
                    &unit.claims().input.field_ids,
                )
                .map_err(|_| Refusal::ProjectionMismatch)?;
                unit.check_inventory(&trusted, ends())?;
                Ok(unit)
            });
            assert_eq!(checks, case.live_checks, "{id}");
            assert_eq!(
                result.as_ref().err().map_or("ok", |e| e.code()),
                case.result,
                "{id}"
            );
            if let Ok(unit) = result {
                assert_eq!(id, "current");
                accepted = Some(unit);
            }
            assert_eq!(requested(&fixture), before, "{id}");
            seen.push(id);
        }
        assert_eq!(seen, REPLAYED_CASES);
        read_assignment(
            &fixture,
            bound,
            accepted.unwrap().claims(),
            limits,
            replay.first_keys,
        );
    }
}

fn read_assignment(
    fixture: &SignedFixture,
    bound: BoundSnapshotPlan,
    claims: &ScanUnitClaims,
    limits: ReadTileLimits,
    expected_keys: [i64; 2],
) {
    let token = ReadCancellation::default();
    let plan = bound
        .prepare_visible(
            (&claims.input.field_ids, None),
            1,
            BYTE_BUDGET,
            &token,
            crate::read_policy::ReadPreferences::default(),
            None,
        )
        .unwrap();
    let tile = plan
        .tiles(limits)
        .find(|tile| {
            let tasks = &tile.coverage().tasks;
            tasks.start as u64 == claims.start && tasks.end as u64 == claims.end
        })
        .unwrap();
    let mut stream = tile.open(token).unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        keys.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
    }
    assert_eq!(keys, expected_keys);
    let calls = fixture.requests();
    for name in [DELETE, FIRST] {
        assert!(calls
            .iter()
            .any(|r| r.name == name && r.method == Method::Get));
    }
    assert!(!calls.iter().any(|r| r.name == LATER));
}
