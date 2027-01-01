//! Two synthetic hosts read the same approved units and get the same rows.
//! They share no plan, reader, cache or recorder, but run in one process.
//! No production executor accepts a unit. The table and the units come from
//! `scan_unit_table.py`, which uses neither this writer nor this encoder.
use super::*;
use crate::read_task_tests::embedded_cache::portable::portable_table;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Handoff {
    field_ids: Vec<i32>,
    tiles: [Tile; 2],
    /// The order in which each host receives the units, by their start.
    hosts: [[String; 2]; 2],
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Tile {
    start: String,
    end: String,
    payload_order: [String; 2],
    rows: Vec<Vec<Option<i64>>>,
}

#[test]
fn another_host_reads_the_same_rows_from_the_same_units() {
    let (replay, _) = replay_inputs();
    let current = replay.cases.iter().find(|c| c.id == "current").unwrap();
    let Handoff {
        field_ids,
        tiles,
        hosts,
    } = &replay.handoff;
    let (objects, wires) = portable_table();
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let identity = MetadataIdentity::ManifestListSha256(witness.clone());

    let mut claims = expected(&objects, &witness, 2, None).claims().clone();
    claims.input.field_ids.clone_from(field_ids);
    let units = one_file_units(&claims);
    anvai_io_contracts::scan_unit::check_coverage(2, &units).unwrap();
    for (unit, tile) in units.iter().zip(tiles) {
        assert_eq!(unit.claims().start.to_string(), tile.start);
        assert_eq!(unit.claims().end.to_string(), tile.end);
    }
    // Minted once. Every host below receives these exact bytes. Both
    // implementations must write the same unit for the same facts.
    let sealed = units.each_ref().map(approve);
    for ((wire, _), text) in sealed.iter().zip(&wires) {
        assert_eq!(std::str::from_utf8(wire.json()).unwrap(), text);
    }

    assert_ne!(hosts[0], hosts[1]);
    for order in hosts {
        let mut returned = [None, None];
        for start in order {
            let n = tiles.iter().position(|tile| tile.start == *start).unwrap();
            let (wire, approved) = &sealed[n];
            let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
            let mut checks = 0;
            let unit = authorize(wire, approved, current, &mut checks).unwrap();
            assert_eq!(checks, 1);
            assert_eq!(requested(&fixture), [] as [&str; 0]);

            let reader = binding(&fixture);
            let bound = plan(&reader, &fixture, &witness);
            let host = HostPlan {
                bound: &bound,
                trusted: trusted_inventory(&reader, &bound, bound.inventory(), &identity),
                fixture: &fixture,
                before: requested(&fixture),
            };
            assert_eq!(host.before, PLANNED_READS);
            let unit = host.check_assignment(unit, None, &mut Vec::new()).unwrap();
            assert_eq!(requested(&fixture), PLANNED_READS);

            let rows = assigned_rows(bound, unit.claims());
            assert_eq!(rows, tiles[n].rows, "tile {start}");
            let calls = requested(&fixture);
            let mut payload = calls.strip_prefix(&PLANNED_READS).unwrap().to_vec();
            payload.dedup();
            assert_eq!(payload, tiles[n].payload_order, "tile {start}");
            assert!(returned[n].replace(rows).is_none());
        }
        // Control: an ordinary read of the whole pin, without any unit.
        // Both keep the repeated score and the NULL.
        let union = returned.map(Option::unwrap).concat();
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let reader = binding(&fixture);
        let bound = plan(&reader, &fixture, &witness);
        assert_eq!(union, visible_rows(bound, field_ids));
    }
}

fn plan(reader: &ReadBinding, fixture: &SignedFixture, witness: &str) -> BoundSnapshotPlan {
    reader
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 0, Some(witness), None)
        .unwrap()
}

fn visible_rows(bound: BoundSnapshotPlan, field_ids: &[i32]) -> Vec<Vec<Option<i64>>> {
    let fields: Vec<i64> = field_ids.iter().copied().map(i64::from).collect();
    drain(
        bound
            .into_visible_stream(
                &fields,
                1,
                BYTE_BUDGET,
                ReadCancellation::default(),
                ReadWindowGrowth::Off,
            )
            .unwrap(),
    )
}
