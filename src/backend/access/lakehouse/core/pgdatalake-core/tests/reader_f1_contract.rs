//! Check the portable F1 oracle only. No C Stream or second Arrow dependency.
#![forbid(unsafe_code)]

use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

type Step = (String, u8, Vec<usize>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    version: u8,
    crossing: Value,
    table_uuid: String,
    snapshot_id: String,
    schema: Value,
    batches: [Vec<[Option<i64>; 3]>; 2],
    zero_column_batch_rows: [usize; 2],
    trace_columns: [String; 3],
    traces: BTreeMap<String, Vec<Step>>,
}

fn fixture() -> Fixture {
    serde_json::from_str(include_str!("fixtures/reader-f1-v1.json")).unwrap()
}

#[test]
fn projected_rows_match_the_recorded_reader_input() {
    let f = fixture();
    // Illustrative test identities only. Neither major is being qualified here.
    assert_eq!(f.version, 1);
    assert_eq!(
        f.crossing,
        json!({
            "producer": {"crate": "arrow", "major": 60},
            "consumer": {"crate": "arrow", "major": 59},
            "delivery": "arrow_c_stream"
        })
    );
    let recorded: Value = serde_json::from_str(include_str!("fixtures/reader-f6-v1.json")).unwrap();
    assert_eq!(recorded["table_uuid"], f.table_uuid);
    assert_eq!(recorded["snapshot_id"], f.snapshot_id);
    let score = json!({"id": 7, "name": "score", "type": "int64", "nullable": true});
    let prefix = json!({"id": 17, "name": "prefix", "type": "int64", "nullable": true});
    assert_eq!(f.schema, json!([score, prefix, score]));

    // fixture_objects(Some(7)): the first file lost the old "erase" row.
    // Keep both score positions, including the null on the final row.
    let scores = [Some(20), Some(20), Some(99), Some(20), None];
    let keys = recorded["retry_keys"].as_array().unwrap();
    assert_eq!(keys.len(), scores.len());
    let rows: Vec<_> = keys
        .iter()
        .zip(scores)
        .map(|(key, score)| [score, Some(key.as_i64().unwrap()), score])
        .collect();
    assert_eq!(f.zero_column_batch_rows, [2, 3]);
    assert_eq!(f.batches[0], rows[..2]);
    assert_eq!(f.batches[1], rows[2..]);
}

#[test]
fn each_trace_accounts_for_reader_and_batch_slots_independently() {
    let mut f = fixture();
    assert_eq!(
        f.trace_columns,
        ["event", "active_streams", "retained_batches"]
    );
    // Each trace starts at a fresh open. "read" rechecks the imported array
    // against its batch above, even after stream release or terminal failure.
    for (name, actions) in [
        ("stream_first", "schema pull0 close read0 release0"),
        ("array_first", "schema pull0 release0 close"),
        (
            "both_held",
            "schema pull0 pull1 close read0 read1 release1 read0 release0",
        ),
        (
            "drain",
            "schema pull0 release0 pull1 release1 eof eof close",
        ),
        ("empty", "schema eof eof close"),
        (
            "zero_columns",
            "empty_schema pull0 release0 pull1 release1 eof close",
        ),
        (
            "denied",
            "schema pull0 permission_denied permission_denied close read0 release0",
        ),
        (
            "cancel",
            "schema pull0 read_interrupted read_interrupted close read0 release0",
        ),
    ] {
        let steps = f.traces.remove(name).unwrap();
        let mut active = 1;
        let mut retained = Vec::new();
        assert_eq!(steps.len(), actions.split_whitespace().count(), "{name}");
        for ((event, slots, held), expected) in steps.into_iter().zip(actions.split_whitespace()) {
            assert_eq!(event, expected, "{name}");
            match expected {
                "schema" | "empty_schema" => {}
                "pull0" => retained.push(0),
                "pull1" => retained.push(1),
                "close" | "eof" | "permission_denied" | "read_interrupted" => active = 0,
                "read0" => assert!(retained.contains(&0)),
                "read1" => assert!(retained.contains(&1)),
                "release0" => assert_eq!(retained.pop(), Some(0)),
                "release1" => assert_eq!(retained.pop(), Some(1)),
                _ => unreachable!(),
            }
            assert_eq!(slots, active, "{name} {event}");
            assert_eq!(held, retained, "{name} {event}");
        }
        assert_eq!(active, 0);
        assert_eq!(retained, [] as [usize; 0]);
    }
    assert_eq!(f.traces, BTreeMap::new());
}
