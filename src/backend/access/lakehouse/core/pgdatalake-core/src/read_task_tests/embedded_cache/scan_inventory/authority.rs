//! A local test host. The recorded Reader does not accept `ScanUnit` records.
use super::*;
use crate::published_reader::transport_schema;
use anvai_io_contracts::predicate::bind_typed_pruning;
use anvai_io_contracts::scan_unit::{ScanUnitRefusal as Refusal, SealedScanUnit};
use arrow::array::Array;

mod handoff;
mod pruning;
mod retry;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Replay {
    retry: retry::Retry,
    handoff: handoff::Handoff,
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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Bindings {
    version: u8,
    cases: Vec<BindingCase>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingCase {
    id: String,
    field_ids: Vec<i32>,
    max_files: u64,
    later_sequence: i64,
    witness: Option<String>,
    predicate: Option<String>,
    evidence: Option<String>,
    result: String,
    ends: Vec<u64>,
}

fn approve(unit: &ScanUnit) -> (SealedScanUnit, Vec<u8>) {
    let mut approved = Vec::new();
    let wire = unit
        .seal(|message| {
            approved.extend_from_slice(message);
            Ok(vec![1])
        })
        .unwrap();
    (wire, approved)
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

fn tile_limits(claims: &ScanUnitClaims) -> ReadTileLimits {
    ReadTileLimits {
        max_files: usize::try_from(claims.max_files)
            .unwrap()
            .try_into()
            .unwrap(),
        target_file_bytes: claims.target_file_bytes,
    }
}

struct HostPlan<'a> {
    bound: &'a BoundSnapshotPlan,
    trusted: TrustedInventory<'a>,
    fixture: &'a SignedFixture,
    before: Vec<&'static str>,
}

impl HostPlan<'_> {
    fn ends(&self, claims: &ScanUnitClaims) -> impl Iterator<Item = u64> + '_ {
        crate::read_tile::tiles(&self.bound.inventory().tasks, tile_limits(claims))
            .map(|tile| tile.tasks.end as u64)
    }

    fn check_assignment(
        &self,
        unit: ScanUnit,
        evidence: Option<&str>,
        seen: &mut Vec<u64>,
    ) -> Result<ScanUnit, Refusal> {
        unit.check_evidence(evidence.map(|hint| sha256(hint.as_bytes())))?;
        if let Some(hint) = evidence {
            bind_typed_pruning(self.bound.schema(), hint).ok_or(Refusal::ProjectionMismatch)?;
        }
        transport_schema(self.bound.schema(), &unit.claims().input.field_ids)
            .map_err(|_| Refusal::ProjectionMismatch)?;
        let ends = self.ends(unit.claims()).inspect(|end| seen.push(*end));
        unit.check_inventory(&self.trusted, ends)?;
        Ok(unit)
    }

    fn replay_bindings(
        &self,
        bindings: &Bindings,
        current: &Case,
        objects: &BTreeMap<&str, Vec<u8>>,
        witness: &str,
    ) {
        assert_eq!(
            bindings
                .cases
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>(),
            [
                "changed_evidence",
                "unbound_evidence",
                "unbound_projection",
                "changed_witness",
                "changed_inventory",
                "invalid_cut",
                "matching_evidence"
            ]
        );
        // Approve each assignment separately. All must pass the same live
        // check before comparison with the independently planned snapshot.
        for case in &bindings.cases {
            let id = &case.id;
            let source = expected(
                objects,
                case.witness.as_deref().unwrap_or(witness),
                case.later_sequence,
                case.predicate
                    .as_deref()
                    .map(|hint| sha256(hint.as_bytes())),
            );
            let mut claims = source.claims().clone();
            claims.input.field_ids.clone_from(&case.field_ids);
            claims.max_files = case.max_files;
            claims.end = 1;
            let (record, message) = approve(&ScanUnit::new(claims).unwrap());
            let mut checks = 0;
            let unit = authorize(&record, &message, current, &mut checks).unwrap();
            assert_eq!(checks, 1, "{id}");
            let mut consumed = Vec::new();
            let result = self.check_assignment(unit, case.evidence.as_deref(), &mut consumed);
            assert_eq!(
                result.as_ref().err().map_or("ok", |e| e.code()),
                case.result,
                "{id}"
            );
            assert_eq!(result.is_ok(), id == "matching_evidence", "{id}");
            assert_eq!(consumed, case.ends, "{id}");
            assert_eq!(requested(self.fixture), self.before, "{id}");
        }
    }

    fn replay_authority(
        &self,
        replay: &Replay,
        assignment: &ScanUnit,
        wire: &SealedScanUnit,
        approved: &[u8],
    ) -> ScanUnit {
        let mut seen = Vec::new();
        let mut accepted = None;
        for case in &replay.cases {
            let id = case.id.as_str();
            let edited = match id {
                "widened" | "changed_projection" => {
                    let mut claims = assignment.claims().clone();
                    if id == "widened" {
                        claims.end = 2;
                    } else {
                        claims.input.field_ids.push(11);
                    }
                    // Control: schema and tile checks alone allow these changes.
                    transport_schema(self.bound.schema(), &claims.input.field_ids).unwrap();
                    let candidate = ScanUnit::new(claims).unwrap();
                    candidate
                        .check_inventory(&self.trusted, self.ends(candidate.claims()))
                        .unwrap();
                    Some(candidate.seal(|_| Ok(wire.tag().to_vec())).unwrap())
                }
                "changed_tag" => Some(SealedScanUnit::new(wire.json().to_vec(), vec![2]).unwrap()),
                _ => None,
            };
            let received = edited.as_ref().unwrap_or(wire);
            let mut checks = 0;
            let mut consumed = Vec::new();
            let result = authorize(received, approved, case, &mut checks)
                .and_then(|unit| self.check_assignment(unit, None, &mut consumed));
            assert_eq!(
                consumed,
                if id == "current" { vec![1] } else { vec![] },
                "{id}"
            );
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
            assert_eq!(requested(self.fixture), self.before, "{id}");
            seen.push(id);
        }
        assert_eq!(seen, REPLAYED_CASES);
        accepted.unwrap()
    }
}

fn replay_inputs() -> (Replay, Bindings) {
    let replay: Replay = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/scan-unit-host-v1.json"
    ))
    .unwrap();
    assert_eq!(replay.version, 1);
    let bindings: Bindings = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/scan-unit-bindings-v1.json"
    ))
    .unwrap();
    assert_eq!(bindings.version, 1);
    (replay, bindings)
}

#[test]
fn replay_assignment_before_delete_loading() {
    let (replay, bindings) = replay_inputs();
    // Field 19 binds on the latest schema only. Keep the pin at schema 0.
    let mut objects = fixture_objects(Some(7));
    let mut md: serde_json::Value = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    let mut latest = md["schemas"][0].clone();
    latest["schema-id"] = json!(1);
    latest["fields"].as_array_mut().unwrap().push(json!(
        {"id": 19, "name": "extra", "type": "long", "required": false}
    ));
    md["schemas"].as_array_mut().unwrap().push(latest);
    md["current-schema-id"] = json!(1);
    md["last-column-id"] = json!(19);
    objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let whole = expected(&objects, &witness, 2, None);
    let pair = one_file_units(whole.claims());
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());
    anvai_io_contracts::scan_unit::check_coverage(2, &pair).unwrap();
    let (wire, approved) = approve(&pair[0]);

    for _ in 0..2 {
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let reader = binding(&fixture);
        let observed = reader
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap();
        // Control only. Every supplied projection and hint binds on schema 1.
        let latest = observed.metadata().current_schema().unwrap();
        for case in &bindings.cases {
            transport_schema(latest, &case.field_ids).unwrap();
            if let Some(hint) = &case.evidence {
                let predicate = case.predicate.as_deref().unwrap();
                let original = bind_typed_pruning(latest, predicate).unwrap();
                assert_eq!(bind_typed_pruning(latest, hint), Some(original));
            }
        }
        let bound = observed
            .plan_recorded(PIN, 0, Some(&witness), None)
            .unwrap();
        let plan = bound.inventory();
        let trusted = trusted_inventory(&reader, &bound, plan, &identity);
        let before = requested(&fixture);
        assert_eq!(before, PLANNED_READS);
        let host = HostPlan {
            bound: &bound,
            trusted,
            fixture: &fixture,
            before,
        };
        check_tiled_coverage(&trusted, &pair, host.ends(pair[0].claims())).unwrap();
        let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
        host.replay_bindings(&bindings, current, &objects, &witness);
        let accepted = host.replay_authority(&replay, &pair[0], &wire, &approved);
        read_assignment(&fixture, bound, accepted.claims(), replay.first_keys);
    }
}

fn drain(mut stream: VisibleBatchStream) -> Vec<Vec<Option<i64>>> {
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.record_batch();
        for row in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|column| {
                        let values = long_column(batch, column);
                        values.is_valid(row).then(|| values.value(row))
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// The visible rows of one assigned tile, in order, with the unit's projection.
fn assigned_rows(bound: BoundSnapshotPlan, claims: &ScanUnitClaims) -> Vec<Vec<Option<i64>>> {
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
        .tiles(tile_limits(claims))
        .find(|tile| {
            let tasks = &tile.coverage().tasks;
            tasks.start as u64 == claims.start && tasks.end as u64 == claims.end
        })
        .unwrap();
    drain(tile.open(token).unwrap())
}

fn read_assignment(
    fixture: &SignedFixture,
    bound: BoundSnapshotPlan,
    claims: &ScanUnitClaims,
    expected_keys: [i64; 2],
) {
    let rows = assigned_rows(bound, claims);
    let keys: Vec<_> = rows.iter().map(|row| row[0]).collect();
    assert_eq!(keys, expected_keys.map(Some));
    let calls = fixture.requests();
    for name in [DELETE, FIRST] {
        assert!(calls
            .iter()
            .any(|r| r.name == name && r.method == Method::Get));
    }
    assert!(!calls.iter().any(|r| r.name == LATER));
}
