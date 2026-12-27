//! Offline composition test for the PostgreSQL grouped-consumer controls.
//! Synthetic physical-pass observations. No SQL, telemetry or serving hook.

use anvai_io_contracts::run_input::RunInput;
use anvai_io_contracts::scan_evidence::{
    Coverage, EvidenceScope, Measure, Origin, Pass, ScanEvidenceV1, ScanFacts,
};
use anvai_io_plan::grouped_keys::{overlap, FilterPass};
use anvai_io_plan::work::{estimate, Amount, Work};
use serde_json::Value;
use Amount::{Known, Unknown};

// The host supplies a target only after checking authorization, currency
// and attribution to a physical scan. Never pass statement-level counters.
fn physical_work(
    record: &ScanEvidenceV1,
    verified_target: Option<&EvidenceScope>,
    physical_passes: Option<u64>,
) -> Option<Work> {
    fn point(value: Measure) -> Amount {
        match value {
            Measure::Exact(n, Origin::Observation) => Known(n),
            _ => Unknown,
        }
    }
    let pass = |p: Pass| Work {
        requests: point(p.requests),
        fetched_bytes: point(p.fetched_bytes),
        ..Work::default()
    };
    let scan = record.complete(1, verified_target?)?;
    Some(estimate(
        physical_passes,
        pass(scan.first),
        pass(scan.repeat),
    ))
}

fn scope() -> EvidenceScope {
    let record: Value = serde_json::from_str(include_str!("fixtures/run-input-v1.json")).unwrap();
    let input: RunInput = serde_json::from_value(record["inputs"]["orders"].clone()).unwrap();
    EvidenceScope {
        input,
        predicate: Some([1; 32]),
        inventory: [2; 32],
        visibility: [3; 32],
        conditions: [4; 32],
    }
}

fn observed(n: u64) -> Measure {
    Measure::Exact(n, Origin::Observation)
}

fn facts() -> ScanFacts {
    ScanFacts {
        first: Pass {
            requests: observed(7),
            fetched_bytes: observed(300),
            decoded_rows: observed(80),
        },
        repeat: Pass {
            requests: observed(0),
            fetched_bytes: observed(0),
            decoded_rows: observed(80),
        },
        ..ScanFacts::from_inventory(90, 2)
    }
}

#[test]
fn buffered_consumers_do_not_multiply_storage_work() {
    let target = scope();
    let record = ScanEvidenceV1::new(target.clone(), Coverage::Complete, facts()).unwrap();
    for consumers in [2, 6] {
        // The host certifies an independent grouped domain and one storage pass.
        let scans = vec![
            FilterPass {
                passed: 8,
                removed: 2
            };
            consumers
        ];
        let keys = overlap(10, 10, &scans).unwrap();
        assert_eq!(
            keys.possible,
            10_u64.saturating_sub(2 * consumers as u64)..=8
        );
        let work = physical_work(&record, Some(&target), Some(1)).unwrap();
        assert_eq!(
            work,
            Work {
                requests: Known(7),
                fetched_bytes: Known(300),
                ..Work::default()
            }
        );
    }
    let cached = physical_work(&record, Some(&target), Some(3)).unwrap();
    assert_eq!(cached.requests, Known(7));
    assert_eq!(cached.fetched_bytes, Known(300));
    assert_eq!(cached.decoded_bytes, Unknown);
    assert_eq!(cached.rows_inspected, Unknown);
    assert_eq!(cached.rows_emitted, Unknown);
    assert_eq!(record.observed().rows, Measure::Upper(90, Origin::Manifest));
}

#[test]
fn require_independent_host_clearance_and_full_matching_scope() {
    let target = scope();
    let complete = ScanEvidenceV1::new(target.clone(), Coverage::Complete, facts()).unwrap();
    let partial = ScanEvidenceV1::new(target.clone(), Coverage::Partial, facts()).unwrap();
    let mut changed = target.clone();
    changed.conditions[0] ^= 1;
    assert_eq!(physical_work(&complete, None, Some(1)), None);
    assert_eq!(physical_work(&complete, Some(&changed), Some(1)), None);
    assert_eq!(physical_work(&partial, Some(&target), Some(1)), None);
    assert_eq!(
        physical_work(&complete, Some(&target), None),
        Some(Work::default())
    );
}

#[test]
fn bounds_are_not_points_and_unused_repeats_do_not_matter() {
    let target = scope();
    let mut sample = facts();
    sample.repeat.requests = Measure::Upper(3, Origin::Observation);
    sample.repeat.fetched_bytes = Measure::Lower(100, Origin::Observation);
    let record = ScanEvidenceV1::new(target.clone(), Coverage::Complete, sample).unwrap();
    assert_eq!(
        physical_work(&record, Some(&target), Some(1))
            .unwrap()
            .requests,
        Known(7)
    );
    assert_eq!(
        physical_work(&record, Some(&target), Some(2)),
        Some(Work::default())
    );
    assert_eq!(record.observed().repeat, sample.repeat);
    sample.repeat.requests = observed(2);
    sample.repeat.fetched_bytes = Measure::Absent;
    let record = ScanEvidenceV1::new(target.clone(), Coverage::Complete, sample).unwrap();
    let work = physical_work(&record, Some(&target), Some(3)).unwrap();
    assert_eq!(work.requests, Known(11));
    assert_eq!(work.fetched_bytes, Unknown);
}

#[test]
fn inventory_and_capability_flags_cannot_supply_observed_pass_costs() {
    let target = scope();
    let sample = ScanFacts {
        lookup: Some(true),
        rewindable: Some(true),
        projected_bytes: Measure::Exact(900, Origin::Manifest),
        first: Pass {
            requests: Measure::Exact(2, Origin::Manifest),
            ..Pass::default()
        },
        ..ScanFacts::from_inventory(90, 2)
    };
    let record = ScanEvidenceV1::new(target.clone(), Coverage::Complete, sample).unwrap();
    assert_eq!(
        physical_work(&record, Some(&target), Some(1)),
        Some(Work::default())
    );
}
