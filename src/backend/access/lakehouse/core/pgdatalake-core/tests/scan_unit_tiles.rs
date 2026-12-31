//! 06h F2 record checks over the portable planner's actual tile boundaries.
//! No executor, live authority or object access is involved.
#![forbid(unsafe_code)]

use anvai_io_contracts::run_input::MetadataIdentity;
use anvai_io_contracts::scan_unit::{
    check_coverage, check_tiled_coverage, write_inventory, InventoryDelete, InventoryFile,
    ScanUnit, ScanUnitClaims, ScanUnitRefusal, TrustedInventory,
};
use anvai_io_plan::{tile_from, ReadTileLimits};
use ring::digest::{Context, SHA256};

#[path = "../../anvai-io-contracts/tests/scan_unit/dispatch.rs"]
mod dispatch;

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

#[test]
fn scan_units_must_cover_the_inventory_on_the_planners_boundaries() {
    let case = dispatch::tile_case();
    let whole = case.unit;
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

    dispatch::replay_dispatches(claims, &trusted, &ends);
    dispatch::replay_statement(claims, &trusted, &ends);

    assert_splits_are_judged_on_tile_boundaries(claims, &trusted, &ends, &case.ends);
}
