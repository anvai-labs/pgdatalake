//! Shared F2 test host. The caller supplies recorded or planner-derived tile ends.

use anvai_io_contracts::scan_unit::{
    check_coverage, check_tiled_coverage, ScanUnit, ScanUnitClaims, ScanUnitRefusal,
    SealedScanUnit, TrustedInventory,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tiles {
    #[serde(deserialize_with = "open_seed")]
    pub(super) unit: ScanUnit,
    pub(super) sizes: Vec<Option<i64>>,
    pub(super) ends: Vec<u64>,
}

// The fixture is trusted locally. Tag validation has its own byte vectors.
fn open_seed<'de, D: serde::Deserializer<'de>>(de: D) -> Result<ScanUnit, D::Error> {
    let unit: String = serde::Deserialize::deserialize(de)?;
    SealedScanUnit::new(unit.into_bytes(), vec![1])
        .and_then(|sealed| sealed.open("reader-a", |_, _| Ok(())))
        .map_err(serde::de::Error::custom)
}

pub(super) fn tile_case() -> Tiles {
    #[derive(serde::Deserialize)]
    struct Seed {
        tiles: Tiles,
    }

    serde_json::from_str::<Seed>(include_str!("../fixtures/scan-unit-v1.json"))
        .unwrap()
        .tiles
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    #[serde(deserialize_with = "decimal")]
    partition: u64,
    #[serde(deserialize_with = "decimal")]
    start: u64,
    #[serde(deserialize_with = "decimal")]
    end: u64,
    #[serde(default, deserialize_with = "explicit_epoch")]
    epoch: Option<u64>,
}

impl Assignment {
    fn mint(&self, claims: &ScanUnitClaims) -> ScanUnit {
        ScanUnit::new(ScanUnitClaims {
            partition: self.partition,
            start: self.start,
            end: self.end,
            epoch: self.epoch.unwrap_or(claims.epoch),
            ..claims.clone()
        })
        .unwrap()
    }
}

fn decimal<'de, D: serde::Deserializer<'de>>(de: D) -> Result<u64, D::Error> {
    let raw: String = serde::Deserialize::deserialize(de)?;
    let value: u64 = raw.parse().map_err(serde::de::Error::custom)?;
    if value.to_string() != raw {
        return Err(serde::de::Error::custom(
            "expected a canonical unsigned decimal string",
        ));
    }
    Ok(value)
}

// Only an omitted epoch inherits the seed. An explicit null is invalid.
fn explicit_epoch<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    decimal(de).map(Some)
}

#[test]
fn dispatch_assignments_require_canonical_decimal_strings() {
    for field in ["partition", "start", "end", "epoch"] {
        for invalid in [
            serde_json::json!("01"),
            serde_json::json!("+1"),
            serde_json::json!("18446744073709551616"),
            serde_json::json!(1),
            serde_json::Value::Null,
        ] {
            let mut unit = serde_json::json!({"partition": "0", "start": "0", "end": "4"});
            unit[field] = invalid;
            assert!(
                serde_json::from_value::<Assignment>(unit.clone()).is_err(),
                "{unit}"
            );
        }
    }
}

// Each unit inherits the same locally trusted tiles.unit before minting.
pub(super) fn replay_dispatches(
    claims: &ScanUnitClaims,
    trusted: &TrustedInventory<'_>,
    ends: &[u64],
) {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Case {
        id: String,
        units: Vec<Assignment>,
        coverage: String,
        tiled: String,
        ends_read: usize,
    }

    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../fixtures/scan-unit-dispatch-v1.json")).unwrap();
    let mut replayed = Vec::new();
    for case in cases {
        let units: Vec<_> = case
            .units
            .into_iter()
            .map(|unit| unit.mint(claims))
            .collect();
        let coverage = check_coverage(trusted.tasks, &units);
        assert_eq!(
            coverage.err().map_or("ok", ScanUnitRefusal::code),
            case.coverage,
            "{}",
            case.id
        );
        let mut boundaries = ends.iter().copied();
        let tiled = check_tiled_coverage(trusted, &units, &mut boundaries);
        assert_eq!(
            tiled.err().map_or("ok", ScanUnitRefusal::code),
            case.tiled,
            "{}",
            case.id
        );
        assert_eq!(ends.len() - boundaries.len(), case.ends_read, "{}", case.id);
        replayed.push(case.id);
    }
    assert_eq!(
        replayed,
        [
            "reverse_aligned",
            "interior_gap",
            "missing_suffix",
            "overlap",
            "repeated_interval",
            "duplicate_partition",
            "mixed_epochs",
            "inside_tile",
            "shuffled_aligned",
            "late_duplicate_partition",
            "late_inside_tile",
            "empty_dispatch",
        ]
    );
}

// Synthetic minting host for a self-join. Tile coverage is per scan, but
// partition IDs belong to the statement. No unit may leave during preflight.
fn dispatch_statement(
    scans: [&[ScanUnit]; 2],
    trusted: &TrustedInventory<'_>,
    ends: &[u64],
    mut send: impl FnMut(&ScanUnit),
) -> Result<(), ScanUnitRefusal> {
    let mut partitions = std::collections::BTreeSet::new();
    for units in scans {
        check_tiled_coverage(trusted, units, ends.iter().copied())?;
        for unit in units {
            if !partitions.insert(unit.claims().partition) {
                return Err(ScanUnitRefusal::DuplicatePartition);
            }
        }
    }
    for unit in scans.into_iter().flatten() {
        send(unit);
    }
    Ok(())
}

pub(super) fn replay_statement(
    claims: &ScanUnitClaims,
    trusted: &TrustedInventory<'_>,
    ends: &[u64],
) {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Statement {
        first: [Assignment; 2],
        second: [Assignment; 2],
        #[serde(deserialize_with = "decimal")]
        repaired_partition: u64,
        #[serde(deserialize_with = "decimal")]
        invalid_cut: u64,
    }

    let mut case: Statement =
        serde_json::from_str(include_str!("../fixtures/scan-unit-statement-v1.json")).unwrap();
    // Both projections read the same immutable inventory in the same epoch.
    assert_eq!(claims.input.field_ids, [7, 3]);
    let mut other = claims.clone();
    other.input.field_ids.reverse();
    // The two scans cannot be checked as one concatenated dispatch.
    let mixed = [case.first[0].mint(claims), case.second[0].mint(&other)];
    assert_eq!(
        check_coverage(trusted.tasks, &mixed),
        Err(ScanUnitRefusal::MixedUnits)
    );
    assert_eq!(case.first[0].partition, case.second[1].partition);
    let first = case.first.map(|unit| unit.mint(claims));
    check_tiled_coverage(trusted, &first, ends.iter().copied()).unwrap();

    let replay = |assignments: &[Assignment; 2], expected_scan| {
        let second = assignments.each_ref().map(|unit| unit.mint(&other));
        assert_eq!(
            check_tiled_coverage(trusted, &second, ends.iter().copied()),
            expected_scan
        );
        for unit in first.iter().chain(&second) {
            assert_eq!(unit.claims().epoch, claims.epoch);
        }
        let mut sent = Vec::new();
        let result = dispatch_statement([&first, &second], trusted, ends, |unit| {
            sent.push(unit.claims().partition);
        });
        (result, sent)
    };

    assert_eq!(
        replay(&case.second, Ok(())),
        (Err(ScanUnitRefusal::DuplicatePartition), vec![])
    );
    // Repair only the last ID, preserving both scans' inventories and cuts.
    case.second[1].partition = case.repaired_partition;
    assert_eq!(
        replay(&case.second, Ok(())),
        (Ok(()), vec![u64::MAX, 0, 7, u64::MAX - 1])
    );
    // Even with distinct IDs the first scan must wait for the second.
    case.second[0].end = case.invalid_cut;
    case.second[1].start = case.invalid_cut;
    let invalid = Err(ScanUnitRefusal::MisalignedInterval);
    assert_eq!(replay(&case.second, invalid), (invalid, vec![]));
}
