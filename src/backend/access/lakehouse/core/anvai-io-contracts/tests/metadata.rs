//! The JSON of the table model. Catalog commits and digests depend on it.
use anvai_io_contracts::metadata::TableMetadata;

/// Every type and every optional member, in the order the model writes them.
const FULL: &str = include_str!("fixtures/metadata-full.json");
const MINIMAL: &str = include_str!("fixtures/metadata-minimal.json");

fn rewrite(json: &str) -> String {
    let table: TableMetadata = serde_json::from_str(json).unwrap();
    let text = serde_json::to_string_pretty(&table).unwrap() + "\n";
    assert_eq!(serde_json::from_str::<TableMetadata>(&text).unwrap(), table);
    text
}

#[test]
fn a_full_document_is_written_unchanged() {
    assert_eq!(rewrite(FULL), FULL);
}

#[test]
fn absent_members_get_the_same_defaults() {
    let bare = r#"{"format-version":2,"table-uuid":"9c12d441-03fe-11ed-8122-d358e75d12eb",
        "location":"s3://w/t","current-schema-id":0,"future":{"ignored":true},
        "default-partition-spec-id":4,
        "schemas":[{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"a","required":true,"type":"long"}]}],
        "snapshots":[{"snapshot-id":7,"timestamp-ms":1,"manifest-list":"m"}],
        "refs":{"main":{"snapshot-id":7,"type":"branch"}}}"#;
    assert_eq!(rewrite(bare), MINIMAL);
}

/// A table on `main` whose snapshots are `(id, sequence number)`.
fn table(head: Option<i64>, snapshots: &[(i64, Option<i64>)]) -> TableMetadata {
    let mut table: TableMetadata = serde_json::from_str(MINIMAL).unwrap();
    let like = table.snapshots.remove(0);
    table.snapshots = snapshots
        .iter()
        .map(|&(snapshot_id, sequence_number)| {
            let mut snapshot = like.clone();
            snapshot.snapshot_id = snapshot_id;
            snapshot.sequence_number = sequence_number;
            snapshot
        })
        .collect();
    table.current_snapshot_id = head;
    match head {
        Some(id) => table.refs.get_mut("main").unwrap().snapshot_id = id,
        None => table.refs.clear(),
    }
    table
}

#[test]
fn only_an_empty_table_can_name_minus_one_as_its_head() {
    assert_eq!(table(None, &[]).scan_head(), None);
    assert_eq!(table(Some(-1), &[]).scan_head(), None);
    assert_eq!(table(Some(-1), &[(7, None)]).scan_head(), Some(-1));
    assert_eq!(table(Some(7), &[(7, None)]).scan_head(), Some(7));
}

#[test]
fn a_write_needs_one_resolved_head() {
    let unresolved = Err("unresolved Iceberg write head");
    assert_eq!(table(None, &[]).write_head(), Ok(None));
    let mut empty = table(None, &[]);
    empty.current_snapshot_id = Some(-1);
    assert_eq!(empty.write_head(), Ok(None));
    assert_eq!(
        table(Some(7), &[(5, None), (7, None)]).write_head(),
        Ok(Some(7))
    );
    assert_eq!(
        table(Some(7), &[(7, None), (7, None)]).write_head(),
        Err("duplicate snapshot ID in write history")
    );
    // History without a head, a head that is absent and one no writer uses.
    assert_eq!(table(None, &[(7, None)]).write_head(), unresolved);
    assert_eq!(table(Some(8), &[(7, None)]).write_head(), unresolved);
    assert_eq!(table(Some(0), &[(0, None)]).write_head(), unresolved);
    // `main` must be a branch at the same snapshot.
    let mut other = table(Some(7), &[(5, None), (7, None)]);
    other.refs.get_mut("main").unwrap().snapshot_id = 5;
    assert_eq!(other.write_head(), unresolved);
    let mut tag = table(Some(7), &[(7, None)]);
    tag.refs.get_mut("main").unwrap().kind = "tag".into();
    assert_eq!(tag.write_head(), unresolved);
    tag.refs.clear();
    assert_eq!(tag.write_head(), Ok(Some(7)));
}

#[test]
fn a_replacement_needs_unique_sequence_numbers() {
    let valid = |last, sequences: &[Option<i64>]| {
        let snapshots: Vec<_> = (1..).zip(sequences.iter().copied()).collect();
        let mut table = table(None, &snapshots);
        table.last_sequence_number = last;
        table.replacement_sequences_valid()
    };
    assert!(valid(Some(2), &[Some(1), Some(2)]));
    // Snapshots from before version 2 share zero.
    assert!(valid(Some(2), &[None, None, Some(0), Some(2)]));
    assert!(!valid(None, &[Some(1)]));
    assert!(!valid(Some(2), &[Some(1), Some(1)]));
    assert!(!valid(Some(2), &[Some(3)]));
    assert!(!valid(Some(2), &[Some(-1)]));
}

/// Catalogs spell "no order" in several ways and list orders in any order.
/// These are one table, so none of them can look like a concurrent change.
#[test]
fn sort_orders_compare_by_meaning_and_never_fail_a_read() {
    let with = |orders: &str| -> TableMetadata {
        let text = MINIMAL.trim_end().strip_suffix('}').unwrap().to_owned() + orders + "}";
        serde_json::from_str(&text).unwrap()
    };
    let plain: TableMetadata = serde_json::from_str(MINIMAL).unwrap();
    assert_eq!(
        with(r#","sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0"#),
        plain
    );
    let key =
        r#"[{"transform":"identity","source-id":1,"direction":"asc","null-order":"nulls-first"}]"#;
    let one = format!(r#"{{"order-id":1,"fields":{key}}}"#);
    let two = format!(r#"{{"order-id":2,"fields":{key}}}"#);
    let forward = with(&format!(
        r#","sort-orders":[{one},{two}],"default-sort-order-id":2"#
    ));
    let backward = with(&format!(
        r#","sort-orders":[{two},{one}],"default-sort-order-id":2"#
    ));
    assert_eq!(forward, backward);
    assert_eq!(forward.default_sort_order_id, Some(2));
    assert_eq!(forward.sort_orders.len(), 2);
    assert_ne!(forward, plain);
    let text = serde_json::to_string(&forward).unwrap();
    assert_eq!(
        serde_json::from_str::<TableMetadata>(&text).unwrap(),
        forward
    );
    // An ID that names two orders names none, even if one has no keys or
    // cannot be read.
    for other in [
        two.clone(),
        r#"{"order-id":2,"fields":[]}"#.to_owned(),
        r#"{"order-id":2,"fields":[{"source-ids":[1,2]}]}"#.to_owned(),
    ] {
        let twice = with(&format!(
            r#","sort-orders":[{one},{two},{other}],"default-sort-order-id":2"#
        ));
        let ids = twice.sort_orders.iter().map(|o| o.order_id);
        assert_eq!(ids.collect::<Vec<_>>(), [1], "{other}");
    }
    // Entries of any other shape are left out too.
    for entry in [
        r#"[4,[["identity",1,"asc","nulls-first"]]]"#,
        "null",
        "7",
        "{}",
    ] {
        let md = with(&format!(
            r#","sort-orders":[{entry}],"default-sort-order-id":4"#
        ));
        assert!(md.sort_orders.is_empty(), "{entry}");
    }
    // So is a list or an ID of any other shape.
    for orders in ["{}", r#""none""#, "7", "null"] {
        for id in ["{}", r#""0""#, "0.0", "null", "18446744073709551615"] {
            let text = format!(r#","sort-orders":{orders},"default-sort-order-id":{id}"#);
            assert_eq!(with(&text), plain, "{text}");
        }
    }
    // An order of a later format is no reason to refuse a scan.
    let odd = with(
        r#","sort-orders":[{"order-id":3,"fields":[{"source-ids":[1,2]}]}],"default-sort-order-id":3"#,
    );
    assert_eq!(
        (odd.default_sort_order_id, odd.sort_orders.len()),
        (Some(3), 0)
    );
}
