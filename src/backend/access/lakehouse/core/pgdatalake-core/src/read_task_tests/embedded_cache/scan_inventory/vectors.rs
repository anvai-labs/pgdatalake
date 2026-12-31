//! A v3 manifest can name two deletion vectors in the same object.
use super::*;
use apache_avro::{types::Value, Schema, Writer};
use serde_json::Value as Json;

const PUFFIN: &str = "shared.puffin";

#[test]
fn manifest_binds_both_shared_puffin_ranges() {
    let (bytes, ranges) = shared_puffin();
    let path = format!("{ROOT}/{PUFFIN}");
    let deletes = ranges.map(|(offset, length)| InventoryDelete {
        file: InventoryFile {
            path: &path,
            size: Some(i64::try_from(bytes.len()).unwrap()),
            sequence_number: 2,
        },
        content_offset: Some(offset),
        content_length: Some(length),
    });
    let mut objects = fixture_objects(Some(7));
    objects.remove(DELETE);
    objects.insert(PUFFIN, bytes);
    write_snapshot(&mut objects, ranges);
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let mint = |entries: &[_]| expected_with_deletes(&objects, &witness, 2, None, entries);
    let exact = mint(&deletes);

    // Alter just one coordinate in the record. The planner always sees
    // the same valid snapshot, including the same manifest-list witness.
    let mut shifted = deletes;
    shifted[1].content_offset = Some(ranges[1].0 + 1);
    let mut shortened = deletes;
    shortened[0].content_length = Some(ranges[0].1 - 1);
    let stale = [mint(&shifted), mint(&shortened)];

    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let reader = binding(&fixture);
    let bound = reader
        .observe(&["ns"], "events", fixture.client(), None)
        .unwrap()
        .plan_recorded(PIN, 0, Some(&witness), None)
        .unwrap();
    assert_eq!(
        bound.format_version(),
        crate::catalog::metadata::FormatVersion::V3
    );
    let identity = MetadataIdentity::ManifestListSha256(witness);
    let trusted = trusted_inventory(&reader, &bound, bound.inventory(), &identity);
    let mut ends = [2].into_iter();
    for unit in stale {
        assert_eq!(
            unit.check_inventory(&trusted, &mut ends),
            Err(ScanUnitRefusal::InventoryMismatch)
        );
        assert_eq!(ends.len(), 1);
    }
    exact.check_inventory(&trusted, &mut ends).unwrap();
    assert_eq!(ends.len(), 0);

    // The recorder still has only metadata requests. The ordinary Reader
    // then removes physical row 1 in FIRST and rows 0 and 2 in LATER.
    assert_eq!(
        ordinary_keys(&fixture, bound, &[17], PUFFIN),
        [10, 12, 21].map(Some)
    );
}

// Use the vector encoder for each frame. The frames have different lengths
// so copying either descriptor over its sibling cannot preserve the digest.
fn shared_puffin() -> (Vec<u8>, [(i64, i64); 2]) {
    let mut bytes = b"PFA1".to_vec();
    let mut blobs = Vec::new();
    let ranges = [(FIRST, &[1_u64][..]), (LATER, &[0, 2][..])].map(|(name, rows)| {
        let path = format!("{ROOT}/{name}");
        let vector =
            crate::puffin::encode_deletion_vector(&path, 3, &rows.iter().copied().collect())
                .unwrap();
        let start = usize::try_from(vector.content_offset).unwrap();
        let length = usize::try_from(vector.content_size_in_bytes).unwrap();
        let offset = bytes.len();
        bytes.extend_from_slice(&vector.bytes[start..start + length]);
        blobs.push(json!({
            "type":"deletion-vector-v1", "fields":[], "snapshot-id":-1, "sequence-number":-1,
            "offset":offset, "length":length,
            "properties":{"referenced-data-file":path, "cardinality":rows.len().to_string()}
        }));
        (
            i64::try_from(offset).unwrap(),
            i64::try_from(length).unwrap(),
        )
    });
    let footer = serde_json::to_vec(&json!({"blobs":blobs})).unwrap();
    bytes.extend_from_slice(b"PFA1");
    bytes.extend_from_slice(&footer);
    bytes.extend_from_slice(&u32::try_from(footer.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(b"PFA1");
    (bytes, ranges)
}

fn avro(schema: &Json, header: &[(&str, &str)], rows: [Json; 2]) -> Vec<u8> {
    let schema = Schema::parse_str(&schema.to_string()).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    writer
        .add_user_metadata("format-version".into(), b"3")
        .unwrap();
    for &(name, value) in header {
        writer
            .add_user_metadata(name.into(), value.as_bytes())
            .unwrap();
    }
    for row in rows {
        writer
            .append(Value::from(row).resolve(&schema).unwrap())
            .unwrap();
    }
    writer.into_inner().unwrap()
}

// The production encoder writes v2. Use the v3 manifest fields from
// embedded_reader_fixture.py and add row lineage to the list schema.
fn write_snapshot(objects: &mut BTreeMap<&'static str, Vec<u8>>, ranges: [(i64, i64); 2]) {
    use crate::manifest::encode::MANIFEST_LIST_WRITE_SCHEMA_V2;

    let mut md: Json = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    md["format-version"] = json!(3);
    md["last-sequence-number"] = json!(2);
    md["last-updated-ms"] = json!(1);
    md["last-column-id"] = json!(17);
    md["partition-specs"] = json!([{"spec-id":0, "fields":[]}]);
    md["default-spec-id"] = json!(0);
    md["last-partition-id"] = json!(999);
    md["sort-orders"] = json!([{"order-id":0,"fields":[]}]);
    md["default-sort-order-id"] = json!(0);
    md["next-row-id"] = json!(6);
    md["snapshots"][0]["sequence-number"] = json!(2);
    md["snapshots"][0]["first-row-id"] = json!(0);
    md["snapshots"][0]["added-rows"] = json!(6);
    md["snapshots"][0]["summary"] = json!({"operation":"overwrite"});
    objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());

    let entry = json!({"name":"manifest_entry", "type":"record", "fields":[
        {"name":"status", "field-id":0, "type":"int"},
        {"name":"snapshot_id", "field-id":1, "type":["null","long"], "default":null},
        {"name":"sequence_number", "field-id":3, "type":["null","long"], "default":null},
        {"name":"file_sequence_number", "field-id":4, "type":["null","long"], "default":null},
        {"name":"data_file", "field-id":2, "type":{"name":"r2","type":"record","fields":[
            {"name":"content", "field-id":134, "type":"int"},
            {"name":"file_path", "field-id":100, "type":"string"},
            {"name":"file_format", "field-id":101, "type":"string"},
            {"name":"partition", "field-id":102, "type":{"name":"r102","type":"record","fields":[]}},
            {"name":"record_count", "field-id":103, "type":"long"},
            {"name":"file_size_in_bytes", "field-id":104, "type":"long"},
            {"name":"first_row_id", "field-id":142, "type":["null","long"], "default":null},
            {"name":"referenced_data_file", "field-id":143, "type":["null","string"], "default":null},
            {"name":"content_offset", "field-id":144, "type":["null","long"], "default":null},
            {"name":"content_size_in_bytes", "field-id":145, "type":["null","long"], "default":null}
        ]}}
    ]});
    let schema = md["schemas"][0].to_string();
    let manifest = |content, rows| {
        avro(
            &entry,
            &[
                ("schema", &schema),
                ("schema-id", "0"),
                ("partition-spec", "[]"),
                ("partition-spec-id", "0"),
                ("content", content),
            ],
            rows,
        )
    };
    let data = [(FIRST, 1), (LATER, 2)].map(|(name, sequence)| {
        json!({
            "status": 1, "snapshot_id": PIN, "sequence_number": sequence, "file_sequence_number": 2,
            "data_file": {
                "content": 0, "file_path": format!("{ROOT}/{name}"), "file_format": "PARQUET",
                "partition": {}, "record_count": 3, "file_size_in_bytes": objects[name].len()
            }
        })
    });
    let targets = [(FIRST, 1, ranges[0]), (LATER, 2, ranges[1])];
    let deletes = targets.map(|(name, count, (offset, length))| {
        json!({
            "status": 1, "snapshot_id": PIN, "sequence_number": null, "file_sequence_number": null,
            "data_file": {
                "content": 1, "file_path": format!("{ROOT}/{PUFFIN}"), "file_format": "PUFFIN",
                "partition": {}, "record_count": count, "file_size_in_bytes": objects[PUFFIN].len(),
                "referenced_data_file": format!("{ROOT}/{name}"),
                "content_offset": offset, "content_size_in_bytes": length
            }
        })
    });
    objects.insert("data.avro", manifest("data", data));
    objects.insert("deletes.avro", manifest("deletes", deletes));

    let mut list: Json = serde_json::from_str(MANIFEST_LIST_WRITE_SCHEMA_V2).unwrap();
    list["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"first_row_id","field-id":520,"type":["null","long"],"default":null}));
    let manifests = [("data.avro", 0, 6, Some(0)), ("deletes.avro", 1, 3, None)];
    let rows = manifests.map(|(name, content, count, first)| {
        json!({
            "manifest_path": format!("{ROOT}/{name}"), "manifest_length": objects[name].len(),
            "partition_spec_id": 0, "content": content,
            "sequence_number": 2, "min_sequence_number": 1 + content,
            "added_snapshot_id": PIN, "added_files_count": 2,
            "existing_files_count": 0, "deleted_files_count": 0,
            "added_rows_count": count, "existing_rows_count": 0, "deleted_rows_count": 0,
            "partitions": null, "key_metadata": null, "first_row_id": first
        })
    });
    let pin = PIN.to_string();
    let header = [
        ("snapshot-id", pin.as_str()),
        ("parent-snapshot-id", "null"),
        ("sequence-number", "2"),
        ("first-row-id", "0"),
    ];
    objects.insert("list.avro", avro(&list, &header, rows));
}
