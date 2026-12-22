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
