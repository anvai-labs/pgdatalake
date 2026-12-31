//! 06h F2 record checks over the portable planner's actual tile boundaries.
//! No executor, live authority or object access is involved.
#![forbid(unsafe_code)]

use anvai_io_contracts::run_input::MetadataIdentity;
use anvai_io_contracts::scan_unit::{
    check_coverage, check_tiled_coverage, write_inventory, InventoryDelete, InventoryFile,
    ScanUnit, ScanUnitClaims, ScanUnitRefusal, SealedScanUnit, TrustedInventory,
};
use anvai_io_plan::{tile_from, ReadTileLimits};
use ring::digest::{Context, SHA256};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TileCase {
    unit: String,
    sizes: Vec<Option<i64>>,
    ends: Vec<u64>,
}

const SNAPSHOT: i64 = 9_007_199_254_740_993;

fn assert_splits_are_judged_on_tile_boundaries(
    claims: &ScanUnitClaims,
    trusted: &TrustedInventory<'_>,
    ends: &[u64],
    case_ends: &[u64],
) {
    // Every split covers the same ordinals exactly once, in reverse dispatch
    // order. Coverage alone cannot detect a split inside a tile.
    for cut in 1..trusted.tasks {
        let pair = [(cut, trusted.tasks), (0, cut)].map(|(start, end)| {
            ScanUnit::new(ScanUnitClaims {
                start,
                end,
                partition: start,
                ..claims.clone()
            })
            .unwrap()
        });
        check_coverage(trusted.tasks, &pair).unwrap();
        let expected = if case_ends.contains(&cut) {
            Ok(())
        } else {
            Err(ScanUnitRefusal::MisalignedInterval)
        };
        assert_eq!(
            check_tiled_coverage(trusted, &pair, ends.iter().copied()),
            expected,
            "dispatch cut at {cut}"
        );
        for unit in pair {
            assert_eq!(
                unit.check_inventory(trusted, ends.iter().copied()),
                expected,
                "cut at {cut}"
            );
        }
    }
}

fn tile_ends(files: &[InventoryFile<'_>], limits: ReadTileLimits) -> Vec<u64> {
    let mut ends = vec![];
    let mut next = 0;
    while let Some(tile) = tile_from(files, next, limits, |f| {
        f.size.map(|n| u64::try_from(n).unwrap())
    }) {
        assert_eq!(tile.tasks.start, next);
        assert!(tile.tasks.end > next);
        next = tile.tasks.end;
        ends.push(next as u64);
    }
    ends
}

fn tile_case() -> TileCase {
    let vectors: serde_json::Value = serde_json::from_str(include_str!(
        "../../anvai-io-contracts/tests/fixtures/scan-unit-v1.json"
    ))
    .unwrap();
    serde_json::from_value(
        vectors
            .get("tiles")
            .expect("missing F2 tile vector")
            .clone(),
    )
    .unwrap()
}

#[test]
fn scan_units_must_cover_the_inventory_on_the_planners_boundaries() {
    let case = tile_case();
    // The fixture is trusted locally. Tag validation has its own byte vectors.
    let whole = SealedScanUnit::new(case.unit.into_bytes(), vec![1])
        .unwrap()
        .open("reader-a", |_, _| Ok(()))
        .unwrap();
    let claims = whole.claims();
    let limits = ReadTileLimits {
        max_files: usize::try_from(claims.max_files)
            .unwrap()
            .try_into()
            .unwrap(),
        target_file_bytes: claims.target_file_bytes,
    };
    assert_eq!((limits.max_files.get(), limits.target_file_bytes), (2, 10));
    let paths: Vec<_> = (0..case.sizes.len())
        .map(|i| format!("s3://w/t/{i}.parquet"))
        .collect();
    let files: Vec<_> = paths
        .iter()
        .zip(case.sizes)
        .map(|(path, size)| InventoryFile {
            path,
            size,
            sequence_number: 1,
        })
        .collect();
    let table = "ea230505-d856-4ebe-9f70-09f007f68e4c".parse().unwrap();
    let digest = |files: &[InventoryFile<'_>], offset, length| {
        let delete = InventoryDelete {
            file: InventoryFile {
                path: "s3://w/t/d.puffin",
                size: Some(77),
                sequence_number: 3,
            },
            content_offset: Some(offset),
            content_length: Some(length),
        };
        let mut hash = Context::new(&SHA256);
        write_inventory(
            table,
            SNAPSHOT,
            2,
            files.iter().copied(),
            [delete],
            |part| hash.update(part),
        )
        .unwrap();
        hash.finish().as_ref().try_into().unwrap()
    };
    let trusted = TrustedInventory {
        table_uuid: table,
        snapshot_id: SNAPSHOT,
        schema_id: 2,
        metadata_identity: &MetadataIdentity::Sha256("d2ea".repeat(16)),
        sha256: digest(&files, 4, 40),
        tasks: files.len() as u64,
    };
    let ends = tile_ends(&files, limits);
    assert_eq!(ends, case.ends);
    assert_eq!((files.len(), ends.len()), (14, 11));
    assert_eq!((claims.start, claims.end), (0, trusted.tasks));
    let mut boundaries = ends.iter().copied();
    whole.check_inventory(&trusted, &mut boundaries).unwrap();
    assert_eq!(boundaries.len(), 0);

    // Losing the first boundary joins two valid tiles into one that
    // exceeds the recorded file limit. The digest and final end still match.
    assert!(ends[1] > claims.max_files);
    let mut skipped = ends.iter().copied().skip(1);
    assert_eq!(
        whole.check_inventory(&trusted, &mut skipped),
        Err(ScanUnitRefusal::MisalignedInterval)
    );
    assert_eq!(skipped.len(), ends.len() - 2);

    // Vary one data path, data sequence, delete offset or delete length.
    // Step 5 must reject before step 6 consumes any tile boundaries.
    let mut replaced = files.clone();
    replaced[0].path = "s3://w/t/other.parquet";
    let mut resequenced = files.clone();
    resequenced[0].sequence_number = 2;
    assert_eq!(tile_ends(&resequenced, limits), ends);
    for sha256 in [
        digest(&replaced, 4, 40),
        digest(&resequenced, 4, 40),
        digest(&files, 5, 40),
        digest(&files, 4, 41),
    ] {
        let mut boundaries = ends.iter().copied();
        assert_eq!(
            whole.check_inventory(&TrustedInventory { sha256, ..trusted }, &mut boundaries),
            Err(ScanUnitRefusal::InventoryMismatch)
        );
        assert_eq!(boundaries.len(), ends.len());
    }

    replay_dispatches(claims, &trusted, &ends);
    replay_statement(claims, &trusted, &ends);

    assert_splits_are_judged_on_tile_boundaries(claims, &trusted, &ends, &case.ends);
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
fn replay_dispatches(claims: &ScanUnitClaims, trusted: &TrustedInventory<'_>, ends: &[u64]) {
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
        serde_json::from_str(include_str!("fixtures/scan-unit-dispatch-v1.json")).unwrap();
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

fn replay_statement(claims: &ScanUnitClaims, trusted: &TrustedInventory<'_>, ends: &[u64]) {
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
        serde_json::from_str(include_str!("fixtures/scan-unit-statement-v1.json")).unwrap();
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
