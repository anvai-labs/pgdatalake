use anvai_io_contracts::run_input::{RunInput, SnapshotPin};
use anvai_io_contracts::scan_evidence::{
    Coverage, EvidenceScope, Measure, Origin, Pass, ScanEvidenceV1, ScanFacts,
};
use serde_json::Value;

fn scope() -> EvidenceScope {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/scan-unit-v1.json")).unwrap();
    let unit: Value = serde_json::from_str(fixture["unit"].as_str().unwrap()).unwrap();
    let input: RunInput = serde_json::from_value(unit["input"].clone()).unwrap();
    EvidenceScope {
        input,
        predicate: None,
        inventory: [1; 32],
        visibility: [2; 32],
        conditions: [3; 32],
    }
}

#[test]
fn revision_and_complete_scope_required_for_planning() {
    let s = scope();
    let facts = ScanFacts {
        rows: Measure::Upper(91, Origin::Manifest),
        first: Pass {
            requests: Measure::Exact(0, Origin::Observation),
            ..Pass::default()
        },
        ..ScanFacts::default()
    };
    let record = ScanEvidenceV1::new(s.clone(), Coverage::Complete, facts).unwrap();
    assert_eq!(record.complete(1, &s), Some(&facts));
    assert!(record.complete(2, &s).is_none());
    assert_eq!(record.observed().repeat.requests, Measure::Absent);
    assert_eq!(record.observed().projected_bytes, Measure::Absent);
    assert_eq!(record.observed().lookup, None);
    let partial = ScanEvidenceV1::new(s.clone(), Coverage::Partial, facts).unwrap();
    assert_eq!(
        partial.observed().first.requests,
        Measure::Exact(0, Origin::Observation)
    );
    assert!(partial.complete(1, &s).is_none());
}

#[test]
fn stale_identity_or_changed_work_conditions_decline() {
    let s = scope();
    let record = ScanEvidenceV1::new(s.clone(), Coverage::Complete, ScanFacts::default()).unwrap();
    for change in [
        |s: &mut EvidenceScope| s.input.field_ids.push(72),
        |s: &mut EvidenceScope| s.input.generation += 1,
        |s: &mut EvidenceScope| s.input.snapshot_id = SnapshotPin::Empty,
        |s: &mut EvidenceScope| s.input.schema_id = None,
        |s: &mut EvidenceScope| s.predicate = Some([1; 32]),
        |s: &mut EvidenceScope| s.inventory[0] ^= 1,
        |s: &mut EvidenceScope| s.visibility[0] ^= 1,
        |s: &mut EvidenceScope| s.conditions[0] ^= 1,
    ] {
        let mut changed = s.clone();
        change(&mut changed);
        assert!(record.complete(1, &changed).is_none());
    }
}

#[test]
fn unresolved_inputs_cannot_back_a_record() {
    let mut s = scope();
    s.input.snapshot_id = SnapshotPin::Unspecified;
    assert!(ScanEvidenceV1::new(s, Coverage::Complete, ScanFacts::default()).is_none());
}

#[test]
fn physical_counts_are_upper_bounds_until_visibility_is_proved() {
    let facts = ScanFacts::from_inventory(12, 4);
    assert_eq!(facts.rows, Measure::Upper(12, Origin::Manifest));
    assert_eq!(facts.files, Measure::Exact(4, Origin::Manifest));
    assert_eq!(facts.first.requests, Measure::Absent);
    assert_eq!(facts.repeat.requests, Measure::Absent);
    assert_eq!(facts.rewindable, None);
    assert_eq!(facts.first.decoded_rows, Measure::Absent);
    assert!(ScanEvidenceV1::capabilities().supports(1));
    assert!(!ScanEvidenceV1::capabilities().supports(0));
}

#[test]
fn retain_bounds_and_require_resolved_projection_order() {
    let original = scope();
    for change in [
        |s: &mut EvidenceScope| s.input.metadata_identity = None,
        |s: &mut EvidenceScope| s.input.schema_id = None,
        |s: &mut EvidenceScope| s.input.field_ids.push(-1),
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(ScanEvidenceV1::new(changed, Coverage::Complete, ScanFacts::default()).is_none());
    }
    let facts = ScanFacts {
        first: Pass {
            decoded_rows: Measure::Lower(3, Origin::Observation),
            ..Pass::default()
        },
        rewindable: Some(true),
        lookup: Some(false),
        ..ScanFacts::from_inventory(10, 2)
    };
    let record = ScanEvidenceV1::new(original.clone(), Coverage::Complete, facts).unwrap();
    assert_eq!(record.scope(), &original);
    assert_eq!(record.coverage(), Coverage::Complete);
    let got = record.complete(1, &original).unwrap();
    assert_eq!(
        got.first.decoded_rows,
        Measure::Lower(3, Origin::Observation)
    );
    assert_eq!(got.repeat.requests, Measure::Absent);
    assert_eq!(got.lookup, Some(false));
    let mut reordered = original;
    reordered.input.field_ids.reverse();
    assert!(record.complete(1, &reordered).is_none());
}
