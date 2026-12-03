use crate::catalog::metadata::SnapshotSelector;
use crate::manifest::{
    DataContent, DataFile, ManifestEntry, ManifestEntryStatus, ManifestListEntry,
};
use crate::parquet::{BatchKind, CellValue};
use crate::read_binding::{ReadBinding, ReadTaskOptions, TaskOpenError};
use crate::snapshot_write::{build_manifest_bytes_entries, build_manifest_list_bytes};
use crate::storage::StorageError;
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tiny_http::{Header, Method, Response, Server};

const UUID: &str = "2a830328-da37-4b0b-a867-78912e62c620";
const ROOT: &str = "s3://warehouse/ns/events";
const PIN: i64 = 9_007_199_254_740_993;
const FIRST: &str = "first.parquet";
const LATER: &str = "later.parquet";
const DELETE: &str = "equality.parquet";

fn parquet(columns: Vec<(&str, i32, ArrayRef)>) -> Vec<u8> {
    let schema = ArrowSchema::new(
        columns
            .iter()
            .map(|(name, id, array)| {
                Field::new(*name, array.data_type().clone(), true).with_metadata(
                    std::collections::HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_owned(),
                        id.to_string(),
                    )]),
                )
            })
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        columns.into_iter().map(|(_, _, values)| values).collect(),
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn fixture_objects() -> BTreeMap<&'static str, Vec<u8>> {
    let first = parquet(vec![
        (
            "old_prefix",
            17,
            Arc::new(Int64Array::from(vec![10, 11, 12])),
        ),
        (
            "old_label",
            11,
            Arc::new(StringArray::from(vec![Some("erase"), None, Some("keep")])),
        ),
        ("old_score", 7, Arc::new(Int64Array::from(vec![99, 20, 20]))),
    ]);
    let delete = parquet(vec![(
        "older_label",
        11,
        Arc::new(StringArray::from(vec!["erase"])),
    )]);
    let entry = |file, bytes: &[u8], content, sequence, rows, equality_ids| ManifestEntry {
        status: ManifestEntryStatus::Added,
        snapshot_id: PIN,
        sequence_number: Some(sequence),
        file_sequence_number: Some(sequence),
        data_file: DataFile {
            content,
            file_path: format!("{ROOT}/{file}"),
            file_format: "PARQUET".into(),
            partition: None,
            record_count: rows,
            file_size_in_bytes: bytes.len() as i64,
            column_sizes: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
            nan_value_counts: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            key_metadata: None,
            split_offsets: None,
            equality_ids,
            sort_order_id: None,
        },
    };
    let data_manifest = build_manifest_bytes_entries(&[
        entry(FIRST, &first, DataContent::Data, 1, 3, None),
        entry(LATER, &first, DataContent::Data, 2, 3, None),
    ])
    .unwrap();
    let delete_manifest = build_manifest_bytes_entries(&[entry(
        DELETE,
        &delete,
        DataContent::EqualityDeletes,
        2,
        1,
        Some(vec![11]),
    )])
    .unwrap();
    let manifest = |name, bytes: &[u8], content, files, rows| ManifestListEntry {
        manifest_path: format!("{ROOT}/{name}"),
        manifest_length: bytes.len() as i64,
        partition_spec_id: 0,
        content: Some(content),
        added_snapshot_id: PIN,
        added_files_count: Some(files),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(rows),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        sequence_number: Some(2),
        min_sequence_number: Some(1),
    };
    let list = build_manifest_list_bytes(&[
        manifest("data.avro", &data_manifest, 0, 2, 6),
        manifest("deletes.avro", &delete_manifest, 1, 1, 1),
    ])
    .unwrap();
    let metadata = json!({
        "format-version": 2, "table-uuid": UUID, "location": ROOT,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 7, "name": "score", "type": "long", "required": false},
            {"id": 11, "name": "label", "type": "string", "required": false},
            {"id": 17, "name": "prefix", "type": "long", "required": false}
        ]}],
        "current-schema-id": 0, "current-snapshot-id": PIN,
        "snapshots": [{"snapshot-id": PIN, "schema-id": 0, "timestamp-ms": 1,
                       "manifest-list": format!("{ROOT}/list.avro")}]
    });
    BTreeMap::from([
        ("metadata.json", serde_json::to_vec(&metadata).unwrap()),
        ("list.avro", list),
        ("data.avro", data_manifest),
        ("deletes.avro", delete_manifest),
        (DELETE, delete),
        (LATER, first.clone()),
        (FIRST, first),
    ])
}

#[test]
fn prepared_task_reads_renamed_columns_and_deletes_without_opening_later_files() {
    extern "C" fn interrupted() -> bool {
        true
    }

    let objects = fixture_objects();
    let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
    let endpoint = format!("http://{}", server.server_addr().to_ip().unwrap());
    let provider = server.clone();
    let worker = std::thread::spawn(move || {
        let mut catalog_observations = 0;
        let mut objects_opened = Vec::new();
        while let Some(request) = provider.recv_timeout(Duration::from_secs(3)).unwrap() {
            if request.url() == "/v1/site/namespaces/ns/tables/events" {
                assert_eq!(request.method(), &Method::Get);
                catalog_observations += 1;
                request
                    .respond(Response::from_string(
                        json!({
                            "metadata-location": format!("{ROOT}/metadata.json")
                        })
                        .to_string(),
                    ))
                    .unwrap();
                continue;
            }
            assert!(request.headers().iter().any(|header| {
                header.field.equiv("Authorization")
                    && header.value.as_str().contains("Credential=test-key/")
            }));
            let name = request.url().strip_prefix("/warehouse/ns/events/").unwrap();
            objects_opened.push(name.to_owned());
            let bytes = &objects[name];
            let mut response =
                if let Some(header) = request.headers().iter().find(|h| h.field.equiv("Range")) {
                    let (first, last) = header
                        .value
                        .as_str()
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    let first = first.parse::<usize>().unwrap();
                    let last = last.parse::<usize>().unwrap().min(bytes.len() - 1);
                    Response::from_data(bytes[first..=last].to_vec())
                        .with_status_code(206)
                        .with_header(
                            Header::from_bytes(
                                "Content-Range",
                                format!("bytes {first}-{last}/{}", bytes.len()),
                            )
                            .unwrap(),
                        )
                } else {
                    Response::from_data(bytes.clone())
                };
            response.add_header(Header::from_bytes("ETag", r#""fixture""#).unwrap());
            response.add_header(
                Header::from_bytes("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT").unwrap(),
            );
            request.respond(response).unwrap();
        }
        (catalog_observations, objects_opened)
    });

    let binding = ReadBinding::new(
        UUID,
        ROOT.into(),
        "site".into(),
        "us-east-1".into(),
        &endpoint,
        "fixture".into(),
    )
    .unwrap();
    let read = binding
        .scan(
            &["ns"],
            "events",
            crate::session::S3ClientOptions {
                endpoint: Some(endpoint),
                access_key_id: Some("test-key".into()),
                secret_access_key: Some("test-secret".into()),
                ..Default::default()
            },
            None,
            Some(&SnapshotSelector::Id { value: PIN }),
            None,
        )
        .unwrap()
        .prepare()
        .unwrap();
    assert_eq!(read.plan().snapshot_id, PIN);
    assert_eq!(read.plan().tasks.len(), 2);
    assert!(!read.manifest_count_safe());
    let result = read.open_task(
        0,
        &["score"],
        ReadTaskOptions {
            interrupt: Some(interrupted),
            ..Default::default()
        },
    );
    assert!(matches!(
        result,
        Err(TaskOpenError::Storage(StorageError::ReadInterrupted))
    ));
    for projection in [
        &["label", "label", "score"][..],
        &["prefix", "prefix"],
        &["label", "score", "label", "prefix"],
        &["score"],
        &[],
    ] {
        let mut rows = read
            .open_task(0, projection, ReadTaskOptions::default())
            .unwrap();
        assert_eq!(rows.column_names(), projection);
        for row in 1..=2 {
            assert!(rows.next().unwrap());
            for (index, &name) in projection.iter().enumerate() {
                let expected = match name {
                    "score" => CellValue::Int64(20),
                    "label" if row == 1 => CellValue::Null,
                    "label" => CellValue::Str("keep".into()),
                    "prefix" => CellValue::Int64(10 + row),
                    _ => unreachable!(),
                };
                assert_eq!(rows.value(index), expected, "projection {projection:?}");
            }
        }
        assert!(!rows.next().unwrap());

        let mut batches = read
            .open_task(0, projection, ReadTaskOptions::default())
            .unwrap();
        let batch = batches.next_batch().unwrap().unwrap();
        assert_eq!((batch.rows, batch.start_abs), (3, 0));
        assert_eq!(batch.live_idx, [1, 2]);
        assert_eq!(batch.cols.len(), projection.len());
        for (&name, column) in projection.iter().zip(&batch.cols) {
            if name == "label" {
                assert_eq!(column.kind, BatchKind::Text);
                assert_eq!(column.nulls[1..], [1, 0]);
                assert_eq!(column.rendered[1..], ["", "keep"]);
            } else {
                assert_eq!(column.kind, BatchKind::Int64);
                assert_eq!(column.nulls[1..], [0, 0]);
                let values = if name == "score" { [20, 20] } else { [11, 12] };
                assert_eq!(column.i64s[1..], values);
            }
        }
        assert!(batches.next_batch().unwrap().is_none());
    }
    drop(read);
    server.unblock();
    let (observations, opened) = worker.join().unwrap();
    assert_eq!(observations, 1);
    assert!(opened.iter().any(|name| name == FIRST));
    assert_eq!(opened.iter().filter(|name| *name == DELETE).count(), 1);
    assert!(opened.iter().all(|name| name != LATER));
}
