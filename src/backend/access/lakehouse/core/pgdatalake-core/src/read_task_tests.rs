use crate::catalog::metadata::SnapshotSelector;
use crate::manifest::{
    DataContent, DataFile, ManifestEntry, ManifestEntryStatus, ManifestListEntry,
};
use crate::parquet::{BatchKind, CellValue, ReadWindowGrowth};
use crate::published_reader::{
    PublishedTable, PublishedTableConfig, ReadCancellation, ReadTileLimits, StorageCredentials,
    VisibleBatchStream, VisibleReadError, VisibleScanRequest,
};
use crate::read_binding::{
    BoundSnapshotPlan, PgDatalakeReadStatus, PreparedReadPlan, ReadBinding, ReadTaskOptions,
    TaskOpenError,
};
use crate::scan::ScanPredicate;
use crate::session::S3ClientOptions;
use crate::snapshot_write::{build_manifest_bytes_entries, build_manifest_list_bytes};
use crate::storage::{ReadInterruptProbe, StorageError};
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::json;
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{mpsc, Arc, Mutex},
    thread::JoinHandle,
    time::Duration,
};
use tiny_http::{Header, Method, Response, Server};

mod embedded_cache;
mod integer_filter;
mod late_stream;
mod optional_bloom;
mod partitioned_join;
mod row_hints;
pub(crate) mod scan_helpers;

const UUID: &str = "2a830328-da37-4b0b-a867-78912e62c620";
const ROOT: &str = "s3://warehouse/ns/events";
const PIN: i64 = 9_007_199_254_740_993;
const FIRST: &str = "first.parquet";
const LATER: &str = "later.parquet";
const LOOKAHEAD: &str = "lookahead.parquet";
const LAST: &str = "last.parquet";
const DELETE: &str = "equality.parquet";
const POSITION: &str = "position.parquet";
const CATALOG: &str = "/v1/site/namespaces/ns/tables/events";
const BYTE_BUDGET: usize = 1 << 20;

fn parquet(columns: Vec<(&str, Option<i32>, ArrayRef)>) -> Vec<u8> {
    let schema = ArrowSchema::new(
        columns
            .iter()
            .map(|(name, id, array)| {
                let field = Field::new(*name, array.data_type().clone(), true);
                match id {
                    Some(id) => field.with_metadata(std::collections::HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_owned(),
                        id.to_string(),
                    )])),
                    None => field,
                }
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

fn fixture_objects(first_score_id: Option<i32>) -> BTreeMap<&'static str, Vec<u8>> {
    let first = parquet(vec![
        (
            "old_prefix",
            Some(17),
            Arc::new(Int64Array::from(vec![10, 11, 12])),
        ),
        (
            "old_label",
            Some(11),
            Arc::new(StringArray::from(vec![Some("erase"), None, Some("keep")])),
        ),
        (
            "old_score",
            first_score_id,
            Arc::new(Int64Array::from(vec![99, 20, 20])),
        ),
    ]);
    let later = parquet(vec![
        (
            "score",
            Some(7),
            Arc::new(Int64Array::from(vec![Some(99), Some(20), None])),
        ),
        (
            "label",
            Some(11),
            Arc::new(StringArray::from(vec![Some("erase"), None, Some("keep")])),
        ),
        (
            "prefix",
            Some(17),
            Arc::new(Int64Array::from(vec![20, 21, 22])),
        ),
    ]);
    with_label_delete(first, later, "long", "long")
}

fn with_label_delete(
    first: Vec<u8>,
    later: Vec<u8>,
    score_type: &str,
    prefix_type: &str,
) -> BTreeMap<&'static str, Vec<u8>> {
    let delete = parquet(vec![(
        "older_label",
        Some(11),
        Arc::new(StringArray::from(vec!["erase"])),
    )]);
    let entry = |file, bytes: &[u8], content, sequence, rows, equality_ids| ManifestEntry {
        status: ManifestEntryStatus::Added,
        snapshot_id: PIN,
        sequence_number: Some(sequence),
        // The snapshot that added the file, not the age of its rows.
        file_sequence_number: Some(2),
        data_file: DataFile {
            content,
            file_path: format!("{ROOT}/{file}"),
            file_format: "PARQUET".into(),
            partition: None,
            record_count: rows,
            file_size_in_bytes: i64::try_from(bytes.len()).unwrap(),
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
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    };
    let data_manifest = build_manifest_bytes_entries(&[
        entry(FIRST, &first, DataContent::Data, 1, 3, None),
        entry(LATER, &later, DataContent::Data, 2, 3, None),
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
        manifest_length: i64::try_from(bytes.len()).unwrap(),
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
            {"id": 7, "name": "score", "type": score_type, "required": false},
            {"id": 11, "name": "label", "type": "string", "required": false},
            {"id": 17, "name": "prefix", "type": prefix_type, "required": false}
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
        (LATER, later),
        (FIRST, first),
    ])
}

/// An entry the pinned snapshot added, with no statistics.
fn added_entry(
    file: &str,
    bytes: &[u8],
    content: DataContent,
    sequence: i64,
    rows: i64,
    equality_ids: Option<Vec<i32>>,
) -> ManifestEntry {
    ManifestEntry {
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
            file_size_in_bytes: i64::try_from(bytes.len()).unwrap(),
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
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// The fixture with the column its equality delete is keyed on dropped:
/// `label` (ID 11) was added in schema 1 and dropped again, and the catalog
/// recorded the drop by setting the current schema back to schema 0 — so the
/// pinned snapshot, written under schema 0, carries the LOWER schema ID while
/// its parent's snapshot was written under schema 1, whose files carry the
/// column. `later.parquet` is written without the column, from before it
/// existed, at the first sequence: the delete applies to it by sequence and
/// its non-NULL key does not match the missing value.
fn dropped_key_objects() -> BTreeMap<&'static str, Vec<u8>> {
    dropped_key_objects_of(fixture_objects(Some(7)))
}

fn dropped_key_objects_of(
    mut objects: BTreeMap<&'static str, Vec<u8>>,
) -> BTreeMap<&'static str, Vec<u8>> {
    let later = parquet(vec![
        (
            "score",
            Some(7),
            Arc::new(Int64Array::from(vec![Some(99), Some(20), None])),
        ),
        (
            "prefix",
            Some(17),
            Arc::new(Int64Array::from(vec![20, 21, 22])),
        ),
    ]);
    let entry = added_entry;
    let mut first = entry(FIRST, &objects[FIRST], DataContent::Data, 1, 3, None);
    first.data_file.lower_bounds.insert(11, b"erase".to_vec());
    first.data_file.upper_bounds.insert(11, b"keep".to_vec());
    let data_manifest =
        build_manifest_bytes_entries(&[first, entry(LATER, &later, DataContent::Data, 1, 3, None)])
            .unwrap();
    let list = build_manifest_list_bytes(&[
        ManifestListEntry {
            manifest_path: format!("{ROOT}/data.avro"),
            manifest_length: i64::try_from(data_manifest.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: PIN,
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(6),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(2),
            min_sequence_number: Some(1),
        },
        ManifestListEntry {
            manifest_path: format!("{ROOT}/deletes.avro"),
            manifest_length: i64::try_from(objects["deletes.avro"].len()).unwrap(),
            partition_spec_id: 0,
            content: Some(1),
            added_snapshot_id: PIN,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(2),
            min_sequence_number: Some(2),
        },
    ])
    .unwrap();
    objects.insert(LATER, later);
    objects.insert("data.avro", data_manifest);
    objects.insert("list.avro", list);
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["schemas"] = json!([
        {"type": "struct", "schema-id": 0, "fields": [
            {"id": 7, "name": "score", "type": "long", "required": false},
            {"id": 17, "name": "prefix", "type": "long", "required": false}
        ]},
        {"type": "struct", "schema-id": 1, "fields": [
            {"id": 7, "name": "score", "type": "long", "required": false},
            {"id": 11, "name": "label", "type": "string", "required": false},
            {"id": 17, "name": "prefix", "type": "long", "required": false}
        ]}
    ]);
    metadata["current-schema-id"] = json!(0);
    metadata["snapshots"] = json!([
        {"snapshot-id": PIN - 1, "schema-id": 1, "timestamp-ms": 1,
         "manifest-list": format!("{ROOT}/list.avro")},
        {"snapshot-id": PIN, "parent-snapshot-id": PIN - 1, "schema-id": 0, "timestamp-ms": 2,
         "manifest-list": format!("{ROOT}/list.avro")}
    ]);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    objects
}

/// A manifest of `files` (name, sequence, rows, price) written by hand, so
/// its partition tuple can be the decimal, the integer or none.
fn hand_written_manifest(
    objects: &BTreeMap<&'static str, Vec<u8>>,
    (partitioned, integer_part): (bool, bool),
    content: i32,
    files: &[(&str, i64, i64, i32)],
) -> Vec<u8> {
    use apache_avro::{types::Value, Decimal, Schema as AvroSchema, Writer};

    let partition_fields = if partitioned && integer_part {
        json!([{"name":"former_prefix","field-id":1000,"type":"long"}])
    } else if partitioned {
        json!([{"name":"price_part","field-id":1000,"type":{
            "type":"fixed","name":"decimal9","size":4,"logicalType":"decimal","precision":9,"scale":2
        }}])
    } else {
        json!([])
    };
    let schema = AvroSchema::parse(&json!({
        "type":"record", "name":"manifest_entry", "fields":[
            {"name":"status","type":"int"},
            {"name":"snapshot_id","type":"long"},
            {"name":"sequence_number","type":"long"},
            {"name":"data_file","type":{"type":"record","name":"file","fields":[
                {"name":"content","type":"int"},
                {"name":"file_path","type":"string"},
                {"name":"file_format","type":"string"},
                {"name":"record_count","type":"long"},
                {"name":"file_size_in_bytes","type":"long"},
                {"name":"equality_ids","type":["null",{"type":"array","items":"int"}]},
                {"name":"partition","type":{"type":"record","name":"r102","fields":partition_fields}}
            ]}}
        ]
    })).unwrap();
    let mut writer = Writer::new(&schema, Vec::new());
    writer
        .add_user_metadata("format-version".into(), b"2")
        .unwrap();
    for &(name, sequence, rows, price) in files {
        let partition = if partitioned && integer_part {
            vec![("former_prefix".into(), Value::Long(i64::from(price)))]
        } else if partitioned {
            vec![(
                "price_part".into(),
                Value::Decimal(Decimal::from(price.to_be_bytes())),
            )]
        } else {
            vec![]
        };
        let keys = if content == 2 {
            Value::Union(1, Box::new(Value::Array(vec![Value::Int(11)])))
        } else {
            Value::Union(0, Box::new(Value::Null))
        };
        writer
            .append(Value::Record(vec![
                ("status".into(), Value::Int(1)),
                ("snapshot_id".into(), Value::Long(PIN)),
                ("sequence_number".into(), Value::Long(sequence)),
                (
                    "data_file".into(),
                    Value::Record(vec![
                        ("content".into(), Value::Int(content)),
                        ("file_path".into(), Value::String(format!("{ROOT}/{name}"))),
                        ("file_format".into(), Value::String("PARQUET".into())),
                        ("record_count".into(), Value::Long(rows)),
                        (
                            "file_size_in_bytes".into(),
                            Value::Long(i64::try_from(objects[name].len()).unwrap()),
                        ),
                        ("equality_ids".into(), keys),
                        ("partition".into(), Value::Record(partition)),
                    ]),
                ),
            ]))
            .unwrap();
    }
    writer.into_inner().unwrap()
}

fn partitioned_equality_objects(
    partitioned_delete: bool,
    integer_part: bool,
) -> BTreeMap<&'static str, Vec<u8>> {
    use arrow::array::Decimal128Array;

    let mut objects = fixture_objects(Some(7));
    for (name, price, scores, labels) in [
        (
            FIRST,
            1234,
            vec![10, 20, 20],
            vec![Some("keep"), Some("erase"), Some("erase")],
        ),
        (
            LATER,
            2500,
            vec![99, 20, 20],
            vec![Some("erase"), None, Some("keep")],
        ),
    ] {
        objects.insert(
            name,
            parquet(vec![
                (
                    "old_prefix",
                    Some(17),
                    Arc::new(Int64Array::from(vec![i64::try_from(price).unwrap(); 3])),
                ),
                ("old_score", Some(7), Arc::new(Int64Array::from(scores))),
                ("old_label", Some(11), Arc::new(StringArray::from(labels))),
                (
                    "price",
                    Some(23),
                    Arc::new(
                        Decimal128Array::from(vec![price; 3])
                            .with_precision_and_scale(9, 2)
                            .unwrap(),
                    ),
                ),
            ]),
        );
    }
    let manifest = |partitioned: bool, content: i32, files: &[(&str, i64, i64, i32)]| {
        hand_written_manifest(&objects, (partitioned, integer_part), content, files)
    };
    let data_manifest = manifest(true, 0, &[(FIRST, 1, 3, 1234), (LATER, 2, 3, 2500)]);
    let delete_manifest = manifest(partitioned_delete, 2, &[(DELETE, 2, 1, 1234)]);
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].partition_spec_id = 1;
    list[0].manifest_length = i64::try_from(data_manifest.len()).unwrap();
    list[1].partition_spec_id = i32::from(partitioned_delete);
    list[1].manifest_length = i64::try_from(delete_manifest.len()).unwrap();
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects.insert("data.avro", data_manifest);
    objects.insert("deletes.avro", delete_manifest);
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id":23,"name":"price","type":"decimal(9,2)","required":false
        }));
    metadata["partition-specs"] = json!([
        {"spec-id":0,"fields":[]},
        {"spec-id":1,"fields":[{"source-id":23,"field-id":1000,"name":"price_part","transform":"identity"}]}
    ]);
    if integer_part {
        metadata["partition-specs"][1]["fields"] = json!([
            {"source-id":17,"field-id":1000,"name":"current_prefix","transform":"identity"}
        ]);
    }
    metadata["default-spec-id"] = json!(1);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    objects
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SignedRequest {
    name: &'static str,
    method: Method,
    range: Option<(usize, usize)>,
}

enum ProviderResponse {
    Available,
    DenyCatalog,
    DenyRange(&'static str),
    DenyOffset(&'static str, usize),
    /// The store has no such object: 404 to every request for it.
    Absent(&'static str),
    RetryRange(&'static str),
    Held {
        object: &'static str,
        cancellation: ReadCancellation,
        release: Option<mpsc::Receiver<()>>,
    },
}

impl ProviderResponse {
    fn hold(&mut self, name: &str) -> bool {
        let Self::Held {
            object,
            cancellation,
            release,
        } = self
        else {
            return false;
        };
        if name != *object {
            return false;
        }
        let Some(release) = release.take() else {
            return false;
        };
        cancellation.cancel();
        let _ = release.recv_timeout(Duration::from_secs(3));
        true
    }
}

struct SignedFixture {
    endpoint: String,
    server: Arc<Server>,
    requests: Arc<Mutex<Vec<SignedRequest>>>,
    worker: Option<JoinHandle<()>>,
}

/// Answers the catalog's one route, recording the request first.
fn answer_catalog(
    request: tiny_http::Request,
    provider_response: &mut ProviderResponse,
    log: &Mutex<Vec<SignedRequest>>,
) {
    assert_eq!(request.method(), &Method::Get);
    assert!(request.headers().iter().any(|header| {
        header.field.equiv("Authorization") && header.value.as_str() == "Bearer fixture"
    }));
    log.lock().unwrap().push(SignedRequest {
        name: CATALOG,
        method: Method::Get,
        range: None,
    });
    if provider_response.hold(CATALOG) {
        return;
    }
    if matches!(provider_response, ProviderResponse::DenyCatalog) {
        request.respond(Response::empty(403)).unwrap();
        return;
    }
    request
        .respond(Response::from_string(
            json!({
                "metadata-location": format!("{ROOT}/metadata.json")
            })
            .to_string(),
        ))
        .unwrap();
}

/// Answers a signed request for an object, whole or by range, recording it
/// before the provider's scripted refusal, if any, applies.
fn answer_object(
    request: tiny_http::Request,
    objects: &BTreeMap<&'static str, Vec<u8>>,
    provider_response: &mut ProviderResponse,
    log: &Mutex<Vec<SignedRequest>>,
) {
    assert!(request.headers().iter().any(|header| {
        header.field.equiv("Authorization")
            && header.value.as_str().contains("Credential=test-key/")
    }));
    let object = request.url().strip_prefix("/warehouse/ns/events/").unwrap();
    let (&name, bytes) = objects.get_key_value(object).unwrap();
    let range = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("Range"))
        .map(|header| {
            let (first, last) = header
                .value
                .as_str()
                .strip_prefix("bytes=")
                .unwrap()
                .split_once('-')
                .unwrap();
            let first = first.parse::<usize>().unwrap();
            let last = last.parse::<usize>().unwrap().min(bytes.len() - 1);
            (first, last)
        });
    log.lock().unwrap().push(SignedRequest {
        name,
        method: request.method().clone(),
        range,
    });
    if request.method() == &Method::Get && provider_response.hold(name) {
        return;
    }
    if matches!(*provider_response, ProviderResponse::Absent(absent) if name == absent) {
        request.respond(Response::empty(404)).unwrap();
        return;
    }
    if range.is_some()
        && matches!(*provider_response, ProviderResponse::RetryRange(retry) if name == retry)
    {
        *provider_response = ProviderResponse::Available;
        request.respond(Response::empty(503)).unwrap();
        return;
    }
    if range.is_some()
        && (matches!(*provider_response, ProviderResponse::DenyRange(denied) if name == denied)
            || matches!(*provider_response, ProviderResponse::DenyOffset(denied, offset) if name == denied && range.is_some_and(|(start,_)| start == offset)))
    {
        request.respond(Response::empty(403)).unwrap();
        return;
    }
    let mut response = if let Some((first, last)) = range {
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
    response
        .add_header(Header::from_bytes("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT").unwrap());
    // Every answer states its length, also a large one.
    let response = response.with_chunked_threshold(usize::MAX);
    request.respond(response).unwrap();
}

impl SignedFixture {
    fn new(
        objects: BTreeMap<&'static str, Vec<u8>>,
        mut provider_response: ProviderResponse,
    ) -> Self {
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr().to_ip().unwrap());
        let provider = server.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let worker = std::thread::spawn(move || {
            for request in provider.incoming_requests() {
                if request.url() == CATALOG {
                    answer_catalog(request, &mut provider_response, &log);
                    continue;
                }
                answer_object(request, &objects, &mut provider_response, &log);
            }
        });
        Self {
            endpoint,
            server,
            requests,
            worker: Some(worker),
        }
    }

    fn ordinary() -> Self {
        Self::new(fixture_objects(Some(7)), ProviderResponse::Available)
    }

    fn plan(&self, predicate: Option<&ScanPredicate>) -> BoundSnapshotPlan {
        self.plan_with_interrupt(predicate, None)
    }

    fn plan_with_interrupt(
        &self,
        predicate: Option<&ScanPredicate>,
        interrupt: Option<ReadInterruptProbe>,
    ) -> BoundSnapshotPlan {
        ReadBinding::new(
            UUID,
            ROOT.into(),
            "site".into(),
            "us-east-1".into(),
            &self.endpoint,
            "fixture".into(),
        )
        .unwrap()
        .scan(
            &["ns"],
            "events",
            self.client(),
            predicate,
            Some(&SnapshotSelector::Id { value: PIN }),
            interrupt,
        )
        .unwrap()
    }

    fn client(&self) -> S3ClientOptions {
        S3ClientOptions {
            endpoint: Some(self.endpoint.clone()),
            access_key_id: Some("test-key".into()),
            secret_access_key: Some("test-secret".into()),
            ..Default::default()
        }
    }

    fn published_config(&self) -> PublishedTableConfig {
        PublishedTableConfig {
            table_uuid: UUID.into(),
            storage_root: ROOT.into(),
            catalog_prefix: "site".into(),
            signing_region: "us-east-1".into(),
            catalog_endpoint: self.endpoint.clone(),
            storage_endpoint: self.endpoint.clone(),
        }
    }

    fn published_table(&self) -> PublishedTable {
        PublishedTable::new(self.published_config(), "fixture".into()).unwrap()
    }

    fn requests(&self) -> Vec<SignedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn lookahead_objects() -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(Some(7));
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    let later = entries[1].clone();
    for name in [LOOKAHEAD, LAST] {
        let mut entry = later.clone();
        entry.data_file.file_path = format!("{ROOT}/{name}");
        entries.push(entry);
        objects.insert(name, objects[LATER].clone());
    }
    let bytes = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    list[0].added_files_count = Some(4);
    list[0].added_rows_count = Some(12);
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects
}

/// Footer slots are admitted from a pool the whole process shares, eight of
/// them, and a wave takes one per file ahead. Two wave tests running at once
/// can starve each other, and a starved wave reads its footer again. A
/// read-ahead is dropped, by design, when it is slow: past its timeout, or
/// still running shortly after the demanded file's footer. On a machine that
/// shares its time with other tests, that would read as a failed accounting.
/// So the tests that count a wave's requests take turns, and stretch both
/// intervals while they hold the turn, since both are the process's too.
static WAVE_TEST_TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// What a test holds while it counts a wave's requests: the turn, and the
/// stretched intervals for as long as it holds it.
struct WaveTestTurn {
    turn: Option<std::sync::MutexGuard<'static, ()>>,
    windows: Option<crate::read_parallel::LookaheadWindows>,
}

impl Drop for WaveTestTurn {
    fn drop(&mut self) {
        // The intervals go back while the turn is still held. Released
        // first, a waiter could take the turn, find them still stretched,
        // keep that as the value to restore to, and run under the defaults.
        drop(self.windows.take());
        drop(self.turn.take());
    }
}

fn wave_test_turn() -> WaveTestTurn {
    let turn = WAVE_TEST_TURN
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let windows = crate::read_parallel::test_lookahead_timeout(60_000, 1_000);
    WaveTestTurn {
        turn: Some(turn),
        windows: Some(windows),
    }
}

fn lookahead_reader(fixture: &SignedFixture, token: ReadCancellation) -> VisibleBatchStream {
    let plan = fixture
        .published_table()
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[7], 1, BYTE_BUDGET),
        )
        .unwrap()
        .with_file_open_concurrency(3);
    let mut tiles = plan.tiles(ReadTileLimits::default());
    let tile = tiles.next().unwrap();
    assert_eq!(tile.coverage().tasks, 0..4);
    assert!(tiles.next().is_none());
    tile.open(token).unwrap()
}

/// Rows followed by EOF authorize a suffix on the second file under the
/// default policy, even if an equality delete took all of them.
#[test]
fn a_read_file_allows_a_footer_suffix_even_if_deletes_took_its_rows() {
    let _turn = wave_test_turn();
    let _forced = crate::read_parallel::test_skip_file_head(true);
    for (mode, empty_first, suffix) in [
        (ReadWindowGrowth::Budgeted, false, true),
        (ReadWindowGrowth::Budgeted, true, true),
        (ReadWindowGrowth::Bulk, true, true),
        (ReadWindowGrowth::Off, false, false),
    ] {
        let mut objects = lookahead_objects();
        let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
        if empty_first {
            objects.insert(
                FIRST,
                parquet(vec![
                    (
                        "old_label",
                        Some(11),
                        Arc::new(StringArray::from(vec!["erase"; 3])),
                    ),
                    (
                        "old_score",
                        Some(7),
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                    ),
                    (
                        "old_prefix",
                        Some(17),
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                    ),
                ]),
            );
            entries[0].data_file.file_size_in_bytes = i64::try_from(objects[FIRST].len()).unwrap();
        }
        // Unprojected payload makes the second file eligible for a suffix.
        let later = parquet(vec![
            ("score", Some(7), Arc::new(Int64Array::from(vec![1, 2, 3]))),
            (
                "label",
                Some(11),
                Arc::new(StringArray::from(vec![
                    "x".repeat(160 * 1024),
                    "y".into(),
                    "z".into(),
                ])),
            ),
            (
                "prefix",
                Some(17),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ),
        ]);
        let len = later.len();
        entries[1].data_file.file_size_in_bytes = i64::try_from(len).unwrap();
        objects.insert(LATER, later);
        let bytes = build_manifest_bytes_entries(&entries).unwrap();
        let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
        list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
        objects.insert("data.avro", bytes);
        objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let mut request = VisibleScanRequest::new(PIN, &[7], 1, BYTE_BUDGET);
        request.read_window_growth = mode;
        let plan = fixture
            .published_table()
            .prepare(&["ns"], "events", fixture_credentials(), request)
            .unwrap()
            .with_file_open_concurrency(3);
        let mut stream = plan
            .tiles(ReadTileLimits::default())
            .next()
            .unwrap()
            .open(ReadCancellation::default())
            .unwrap();
        if !empty_first {
            assert_eq!(
                stream
                    .next_batch()
                    .unwrap()
                    .unwrap()
                    .record_batch()
                    .num_rows(),
                2
            );
            assert!(fixture.requests().iter().all(|r| r.name != LATER));
        }
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(long_column(batch.record_batch(), 0).values(), &[1, 2, 3]);
        let width = if suffix { 16 * 1024 } else { 8 };
        assert_eq!(
            object_requests(&fixture, 0, LATER)[0].range,
            Some((len - width, len - 1)),
            "{mode:?}, empty={empty_first}"
        );
    }
}

/// One file-open wave over the lookahead fixture. Each file ahead is read
/// with its two footer ranges and, unless the manifest's length is trusted
/// (spec 23 §5), one HEAD before them. The rows are the same either way.
fn check_file_open_wave(skip_file_head: bool) {
    let _turn = wave_test_turn();
    let _forced = crate::read_parallel::test_skip_file_head(skip_file_head);
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    let mut stream = lookahead_reader(&fixture, ReadCancellation::default());
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(long_column(first.record_batch(), 0).values(), &[20, 20]);
    drop(first);
    assert!(fixture
        .requests()
        .iter()
        .all(|request| !matches!(request.name, LATER | LOOKAHEAD | LAST)));

    for _ in 0..3 {
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(
            long_column(batch.record_batch(), 0)
                .iter()
                .collect::<Vec<_>>(),
            [Some(99), Some(20), None]
        );
        if stream.file_open_stats().lookahead_reused == 0 {
            // the demanded file has read its data range by now; the two
            // ahead have only their footer ranges
            let staged = fixture.requests();
            for name in [LATER, LOOKAHEAD, LAST] {
                let requests: Vec<_> = staged.iter().filter(|r| r.name == name).collect();
                assert_eq!(
                    requests.iter().filter(|r| r.method == Method::Head).count(),
                    usize::from(!skip_file_head),
                    "{name}: {} requests",
                    requests.len()
                );
            }
            for name in [LOOKAHEAD, LAST] {
                let requests: Vec<_> = staged.iter().filter(|r| r.name == name).collect();
                assert_eq!(requests.iter().filter(|r| r.range.is_some()).count(), 2);
            }
        }
    }
    assert!(stream.next_batch().unwrap().is_none());
    let stats = stream.file_open_stats();
    assert_eq!(stats.waves, 1);
    assert_eq!(stats.peak_wave_files, 3);
    assert_eq!(stats.lookahead_started, 2);
    assert_eq!(stats.lookahead_reused, 2);
    assert_eq!(stats.lookahead_buffered, 0);
    let heads = fixture
        .requests()
        .iter()
        .filter(|r| r.method == Method::Head)
        .count();
    // four data files, one HEAD each, or none at all
    assert_eq!(heads, if skip_file_head { 0 } else { 4 });
}

/// One wave at a time: footers are admitted from a pool the process shares,
/// so a concurrent wave would starve this one.
#[test]
fn file_open_wave_reuses_only_footers_and_preserves_visible_rows() {
    check_file_open_wave(false);
    // spec 23 §5: a wave that trusts the manifest's lengths opens every
    // file with its two footer ranges and no HEAD, and reuses the footers
    check_file_open_wave(true);
}

#[test]
fn file_open_wave_defers_denial_and_releases_cancelled_lookahead() {
    let _turn = wave_test_turn();
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::DenyRange(LOOKAHEAD));
    let mut stream = lookahead_reader(&fixture, ReadCancellation::default());
    assert!(stream.next_batch().unwrap().is_some());
    assert!(stream.next_batch().unwrap().is_some());
    assert_eq!(stream.file_open_stats().lookahead_deferred, 1);
    assert!(matches!(
        stream.next_batch(),
        Err(VisibleReadError::Storage(StorageError::ReadDenied(_)))
    ));
    assert_eq!(stream.file_open_stats().lookahead_buffered, 0);

    let cancellation = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        lookahead_objects(),
        ProviderResponse::Held {
            object: LOOKAHEAD,
            cancellation: cancellation.clone(),
            release: Some(held),
        },
    );
    let mut stream = lookahead_reader(&fixture, cancellation);
    assert!(stream.next_batch().unwrap().is_some());
    let result = stream.next_batch();
    release.send(()).unwrap();
    assert!(matches!(
        result,
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    assert_eq!(stream.file_open_stats().lookahead_buffered, 0);
    let after = stream.file_open_stats();
    assert!(stream.next_batch().is_err());
    assert_eq!(after, stream.file_open_stats());
}

/// The requests one object received after `from`.
fn object_requests(fixture: &SignedFixture, from: usize, name: &'static str) -> Vec<SignedRequest> {
    fixture.requests()[from..]
        .iter()
        .filter(|request| request.name == name)
        .cloned()
        .collect()
}

/// The two ranges of a Parquet footer at the end of `bytes`: the tail, then
/// the metadata it names.
fn footer_ranges(bytes: &[u8]) -> Vec<(usize, usize)> {
    let metadata_len =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
    let file_len = bytes.len();
    vec![
        (file_len - 8, file_len - 1),
        (file_len - 8 - metadata_len as usize, file_len - 9),
    ]
}

fn scores(rows: &mut crate::parquet::ParquetRows) -> Vec<i64> {
    let mut seen = Vec::new();
    while rows.advance().unwrap() {
        match rows.value(0) {
            crate::parquet::CellValue::Int64(value) => seen.push(value),
            other => panic!("score is {other:?}"),
        }
    }
    seen
}

/// The fixture with the first data file's manifest size changed by `delta`.
fn misdeclared_objects(delta: i64) -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(Some(7));
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    entries[0].data_file.file_size_in_bytes += delta;
    let bytes = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects
}

/// Spec 23 §5: a data file whose length the manifest declares opens with
/// exactly its two footer ranges and no HEAD, and reads the same rows. With
/// the setting off the same open sends the HEAD first.
#[test]
fn declared_length_open_sends_no_head_and_exactly_two_ranges() {
    for skip_file_head in [false, true] {
        let _forced = crate::read_parallel::test_skip_file_head(skip_file_head);
        let objects = fixture_objects(Some(7));
        let expected = footer_ranges(&objects[FIRST]);
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare().unwrap();
        let before = fixture.requests().len();
        let mut rows = prepared
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        let opened = object_requests(&fixture, before, FIRST);
        assert_eq!(
            opened.iter().filter(|r| r.method == Method::Head).count(),
            usize::from(!skip_file_head)
        );
        assert_eq!(
            opened.iter().filter_map(|r| r.range).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(scores(&mut rows), [20, 20]);
        let heads = object_requests(&fixture, before, FIRST)
            .iter()
            .filter(|r| r.method == Method::Head)
            .count();
        assert_eq!(heads, usize::from(!skip_file_head));
    }
}

/// Spec 23 §5: a declared length that differs from the object, shorter or
/// longer, is the manifest error. It is raised by the open, before there is
/// a row reader, after the one range that revealed it, and no HEAD follows.
/// The same manifest reads normally with the setting off, set here because
/// the default is on (spec 23 §9).
#[test]
fn declared_length_that_differs_from_the_object_is_refused_before_rows() {
    for delta in [-1, 1] {
        let objects = misdeclared_objects(delta);
        let file_len = objects[FIRST].len();
        let tail_start = usize::try_from(i64::try_from(file_len).unwrap() + delta - 8).unwrap();

        let _off = crate::read_parallel::test_skip_file_head(false);
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare().unwrap();
        let mut rows = prepared
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        assert_eq!(
            scores(&mut rows),
            [20, 20],
            "the setting off ignores the size"
        );

        let _forced = crate::read_parallel::test_skip_file_head(true);
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare().unwrap();
        let before = fixture.requests().len();
        let result = prepared.open_task(0, &["score"], ReadTaskOptions::default());
        let Err(TaskOpenError::Storage(StorageError::Decode(message))) = &result else {
            panic!("a declared length {delta} bytes off must be refused: {result:?}")
        };
        assert!(
            message.contains(&format!(
                "object size {file_len} differs from the manifest's {}",
                i64::try_from(file_len).unwrap() + delta
            )),
            "{message}"
        );
        let asked = object_requests(&fixture, before, FIRST);
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert_eq!(asked[0].method, Method::Get);
        // clipped to the object when the manifest overstates it
        let signed_len = i64::try_from(file_len).unwrap();
        let tail_end = usize::try_from((signed_len + delta - 1).clamp(0, signed_len - 1)).unwrap();
        assert_eq!(asked[0].range, Some((tail_start, tail_end)));
    }
}

/// The lookahead fixture with the last file's manifest size one byte past
/// the object.
fn overstated_last_objects() -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = lookahead_objects();
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    entries[3].data_file.file_size_in_bytes += 1;
    let bytes = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects
}

/// Spec 23 §5, for a file a wave has read ahead into: the wave keeps no
/// failed footer, and the open that file then gets reads its tail once more
/// and raises the manifest error. The file costs two ranged GETs and no
/// HEAD, no row of it is returned, and the files before it returned theirs.
#[test]
fn a_wave_leaves_a_mismatched_file_to_the_open_that_raises() {
    let _turn = wave_test_turn();
    let _forced = crate::read_parallel::test_skip_file_head(true);
    let fixture = SignedFixture::new(overstated_last_objects(), ProviderResponse::Available);
    let mut stream = lookahead_reader(&fixture, ReadCancellation::default());
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(long_column(first.record_batch(), 0).values(), &[20, 20]);
    drop(first);
    for _ in 0..2 {
        let batch = stream.next_batch().unwrap().unwrap();
        assert_eq!(
            long_column(batch.record_batch(), 0)
                .iter()
                .collect::<Vec<_>>(),
            [Some(99), Some(20), None]
        );
    }
    let result = stream.next_batch();
    assert!(
        matches!(
            &result,
            Err(VisibleReadError::Storage(StorageError::Decode(message)))
                if message.contains("differs from the manifest")
        ),
        "{result:?}"
    );
    let stats = stream.file_open_stats();
    let asked = object_requests(&fixture, 0, LAST);
    // Footer slots are a pool the process shares: when another test holds
    // them the wave cannot read ahead into the last file. It was read ahead
    // when it was started and then deferred with its error.
    let read_ahead = stats.lookahead_started == 2;
    assert_eq!(stats.lookahead_deferred, u64::from(read_ahead), "{stats:?}");
    assert_eq!(asked.len(), 1 + usize::from(read_ahead), "{asked:?}");
    assert!(asked
        .iter()
        .all(|r| r.method == Method::Get && r.range.is_some()));
    // the wave's read and the open's read asked for the same tail
    assert!(asked.windows(2).all(|pair| pair[0].range == pair[1].range));
}

/// Spec 23 §5: the setting is read once, when the scan's plan is prepared.
/// A plan prepared with it on opens its data file without a HEAD after the
/// setting has been turned off; a plan prepared with it off still sends
/// one after the setting has been turned on. The rows are the same.
#[test]
fn a_scan_keeps_the_setting_its_plan_was_prepared_with() {
    let fixture = SignedFixture::ordinary();
    let (prepared_on, prepared_off) = {
        let _on = crate::read_parallel::test_skip_file_head(true);
        let prepared_on = fixture.plan(None).prepare().unwrap();
        let _off = crate::read_parallel::test_skip_file_head(false);
        let prepared_off = fixture.plan(None).prepare().unwrap();
        (prepared_on, prepared_off)
    };
    for (prepared, skip_file_head, heads) in [(prepared_on, true, 0), (prepared_off, false, 1)] {
        // the setting now says the opposite of what the plan was prepared with
        let _flipped = crate::read_parallel::test_skip_file_head(!skip_file_head);
        let before = fixture.requests().len();
        let mut rows = prepared
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        // the open alone: its two footer ranges, and a HEAD or none
        let opened = object_requests(&fixture, before, FIRST);
        assert_eq!(
            opened.iter().filter(|r| r.method == Method::Head).count(),
            heads,
            "prepared with skip_file_head={skip_file_head}: {opened:?}"
        );
        assert_eq!(opened.iter().filter(|r| r.range.is_some()).count(), 2);
        assert_eq!(scores(&mut rows), [20, 20]);
    }
}

/// The core's initial value is the GUC's default, `on` (2026-12-06, spec 23
/// §9). PostgreSQL replaces it at once, since the server runs a setting's
/// assign hook with its boot value when the variable is defined; the crate
/// without a host keeps it. On a thread of its own, where no test forced the
/// setting, a file open sends no HEAD.
#[test]
fn a_thread_that_never_ran_set_opens_without_a_head() {
    let heads = std::thread::spawn(|| {
        let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare().unwrap();
        let mut rows = prepared
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        assert_eq!(scores(&mut rows), [20, 20]);
        fixture
            .requests()
            .iter()
            .filter(|r| r.method == Method::Head)
            .count()
    })
    .join()
    .unwrap();
    assert_eq!(heads, 0, "the initial value must be the GUC's default");
}

fn add_position_delete(objects: &mut BTreeMap<&'static str, Vec<u8>>, row: i64) {
    let position = parquet(vec![
        (
            "file_path",
            Some(2_147_483_546),
            Arc::new(StringArray::from(vec![format!("{ROOT}/{FIRST}")])),
        ),
        (
            "pos",
            Some(2_147_483_545),
            Arc::new(Int64Array::from(vec![row])),
        ),
    ]);
    let length = position.len();
    objects.insert(POSITION, position);
    let mut entries = crate::manifest::parse_manifest(&objects["deletes.avro"]).unwrap();
    let mut delete = entries[0].clone();
    delete.data_file.file_path = format!("{ROOT}/{POSITION}");
    delete.data_file.content = DataContent::PositionDeletes;
    delete.data_file.file_size_in_bytes = i64::try_from(length).unwrap();
    delete.data_file.equality_ids = None;
    entries.push(delete);
    let bytes = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[1].manifest_length = i64::try_from(bytes.len()).unwrap();
    list[1].added_files_count = Some(2);
    objects.insert("deletes.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
}

/// Which opens send a HEAD (spec 23 §5): only data files do. Parquet
/// position-delete and equality-delete files are read whole, one GET each,
/// under either setting; a declared length removes the data file's HEAD.
#[test]
fn parquet_delete_files_are_read_whole_and_never_sent_a_head() {
    for skip_file_head in [false, true] {
        let _forced = crate::read_parallel::test_skip_file_head(skip_file_head);
        let mut objects = fixture_objects(Some(7));
        add_position_delete(&mut objects, 0);

        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare().unwrap();
        let logged = fixture.requests();
        for name in [DELETE, POSITION] {
            let requests: Vec<_> = logged.iter().filter(|r| r.name == name).collect();
            assert_eq!(requests.len(), 1, "{name}: {requests:?}");
            assert_eq!(requests[0].method, Method::Get);
            assert_eq!(requests[0].range, None);
        }
        let mut rows = prepared
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        assert_eq!(scores(&mut rows), [20, 20]);
        let heads = object_requests(&fixture, 0, FIRST)
            .iter()
            .filter(|r| r.method == Method::Head)
            .count();
        assert_eq!(heads, usize::from(!skip_file_head));
    }
}

fn fixture_credentials() -> StorageCredentials {
    StorageCredentials {
        access_key_id: "test-key".into(),
        secret_access_key: "test-secret".into(),
    }
}

impl Drop for SignedFixture {
    fn drop(&mut self) {
        self.server.unblock();
        let result = self.worker.take().unwrap().join();
        if !std::thread::panicking() {
            result.unwrap();
        }
    }
}

/// Give the ABI test an exact retained pin, with two equal-valued data files and
/// a loaded equality delete. Count requests on this fixture's own provider.
pub(crate) fn with_retained_locator_plan(
    check: impl FnOnce(crate::read_binding::PreparedReadPlan),
) {
    let mut objects = fixture_objects(Some(7));
    let mut md: serde_json::Value = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    md["current-snapshot-id"] = json!(PIN + 1);
    md["snapshots"].as_array_mut().unwrap().push(json!({
        "snapshot-id": PIN + 1, "parent-snapshot-id": PIN, "schema-id": 0,
        "timestamp-ms": 2, "manifest-list": format!("{ROOT}/current-list.avro")
    }));
    objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let read = fixture.plan(None).prepare().unwrap();
    let before = fixture.requests().len();
    check(read);
    assert_eq!(fixture.requests().len(), before, "locator contacted origin");
}

#[test]
fn managed_v3_refuses_a_parquet_delete_before_opening_its_payload() {
    let mut objects = fixture_objects(Some(7));
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["format-version"] = json!(3);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let plan = fixture.plan(None);
    let error = plan
        .prepare_managed()
        .err()
        .expect("accepted a Parquet delete");
    assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported);
    assert!(!fixture
        .requests()
        .iter()
        .any(|request| request.name == DELETE));
}

#[test]
fn scoped_prepare_preserves_postgresql_interrupt_probe() {
    use std::cell::Cell;

    thread_local! {
        static INTERRUPTED: Cell<bool> = const { Cell::new(false) };
    }

    extern "C" fn pg_interrupt() -> bool {
        INTERRUPTED.with(Cell::get)
    }

    let fixture = SignedFixture::ordinary();
    let plan = fixture.plan_with_interrupt(None, Some(pg_interrupt));
    let planned = fixture.requests();
    assert!(planned
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER | DELETE)));

    INTERRUPTED.with(|flag| flag.set(true));
    let result = plan.prepare();
    INTERRUPTED.with(|flag| flag.set(false));
    assert_eq!(fixture.requests(), planned);
    let error = result.err().expect("preparation must honor the probe");
    assert_eq!(error.0, PgDatalakeReadStatus::ReadUnavailable);
    assert_eq!(error.1, StorageError::ReadInterrupted.to_string());
}

/// Spec 23 §4, seam: inside a statement that shares, a bound scan's objects
/// are read through clones of the scan's one handle, and every open is still
/// checked against the root's interrupt before it reads. A raised probe stops
/// the preparation before the delete file is requested, as it does with the
/// setting off.
#[test]
fn a_sharing_scans_prepare_honors_the_interrupt_probe_through_its_one_handle() {
    use crate::reuse::scope::{self, ReuseScope};
    use std::cell::Cell;

    thread_local! {
        static INTERRUPTED: Cell<bool> = const { Cell::new(false) };
    }

    extern "C" fn pg_interrupt() -> bool {
        INTERRUPTED.with(Cell::get)
    }

    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let fixture = SignedFixture::ordinary();
    let plan = fixture.plan_with_interrupt(None, Some(pg_interrupt));
    let planned = fixture.requests();
    assert!(planned
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER | DELETE)));

    INTERRUPTED.with(|flag| flag.set(true));
    let result = plan.prepare();
    INTERRUPTED.with(|flag| flag.set(false));
    scope::leave(1);
    scope::set_mode(ReuseScope::Off);
    assert_eq!(fixture.requests(), planned);
    let error = result
        .err()
        .expect("the probe must stop the open through the scan's handle");
    assert_eq!(error.0, PgDatalakeReadStatus::ReadUnavailable);
    assert_eq!(error.1, StorageError::ReadInterrupted.to_string());
}

/// Spec 23 §4, seam: a file the same scan reads again is served from the
/// block cache. With the setting on the scan's one handle read the footer,
/// so the second pass costs the length probe only; with it off every open
/// has a handle of its own and reads the footer again.
#[test]
fn a_rescanned_file_re_reads_only_its_length_probe_through_the_scans_handle() {
    use crate::reuse::scope::{self, ReuseScope};
    use tiny_http::Method;
    // The statement scope is the subject and the counts include the length
    // probe, so the manifest-length open, the default (spec 23 §5), is off.
    let _head = crate::read_parallel::test_skip_file_head(false);

    let passes = |sharing: bool| {
        scope::set_mode(if sharing {
            ReuseScope::Statement
        } else {
            ReuseScope::Off
        });
        scope::enter(1);
        let fixture = SignedFixture::ordinary();
        let read = fixture.plan(None).prepare().unwrap();
        let first = open_and_read(&read);
        let mark = fixture.requests().len();
        let second = open_and_read(&read);
        scope::leave(1);
        scope::set_mode(ReuseScope::Off);
        assert_eq!(second, first, "the rows do not depend on the setting");
        fixture
            .requests()
            .split_off(mark)
            .into_iter()
            .filter(|request| request.name == FIRST)
            .map(|request| (request.method, request.range.is_some()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        passes(false),
        // the length probe, two footer ranges, two data ranges
        vec![
            (Method::Head, false),
            (Method::Get, true),
            (Method::Get, true),
            (Method::Get, true),
            (Method::Get, true)
        ],
        "a handle of its own reads the file again"
    );
    assert_eq!(
        passes(true),
        vec![(Method::Head, false)],
        "the scan's handle still holds the footer: the length probe only"
    );
}

/// Open the first task of a prepared scan and read it to the end.
fn open_and_read(read: &PreparedReadPlan) -> Vec<crate::parquet::CellValue> {
    let mut rows = read
        .open_task(0, &["score"], ReadTaskOptions::default())
        .unwrap();
    let mut values = Vec::new();
    while rows.advance().unwrap() {
        values.push(rows.value(0));
    }
    values
}

#[test]
fn prepared_task_reads_renamed_columns_and_deletes_without_opening_later_files() {
    extern "C" fn interrupted() -> bool {
        true
    }

    let fixture = SignedFixture::ordinary();
    let read = fixture.plan(None).prepare().unwrap();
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
            assert!(rows.advance().unwrap());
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
        assert!(!rows.advance().unwrap());

        let mut batches = read
            .open_task(0, projection, ReadTaskOptions::default())
            .unwrap();
        let batch = batches.next_batch().unwrap().unwrap();
        assert_eq!((batch.rows, batch.start_abs), (3, 0));
        assert_eq!(batch.live_idx, [1, 2]);
        assert_eq!(batch.cols.len(), projection.len());
        for (&name, column) in projection.iter().zip(&batch.cols) {
            if name == "label" {
                assert_eq!(column.kind(), BatchKind::Text);
                assert_eq!(column.nulls[1..], [1, 0]);
                assert_eq!([1, 2].map(|r| crate::ffi::text_at(column, r)), ["", "keep"]);
                assert!(column.rendered().is_empty(), "text needs no copy");
            } else {
                assert_eq!(column.kind(), BatchKind::Int64);
                assert_eq!(column.nulls[1..], [0, 0]);
                let values = if name == "score" { [20, 20] } else { [11, 12] };
                assert_eq!(column.i64s()[1..], values);
            }
        }
        assert!(batches.next_batch().unwrap().is_none());
    }
    drop(read);
    let opened = fixture.requests();
    assert_eq!(
        opened
            .iter()
            .filter(|request| request.name == CATALOG)
            .count(),
        1
    );
    assert!(opened.iter().any(|request| request.name == FIRST));
    assert_eq!(
        opened
            .iter()
            .filter(|request| request.name == DELETE)
            .count(),
        1
    );
    assert!(opened.iter().all(|request| request.name != LATER));
}

#[test]
fn scoped_v2_global_equality_deletes_apply_to_partitioned_files() {
    let fixture = SignedFixture::new(
        partitioned_equality_objects(false, false),
        ProviderResponse::Available,
    );
    let mut stream = open_partitioned_equality_fixture(&fixture, &[7]).unwrap();
    let mut scores = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        scores.extend(long_column(batch.record_batch(), 0).iter());
    }
    scores.sort_unstable();
    assert_eq!(scores, [Some(10), Some(20), Some(20), Some(99)]);

    let mut stream = open_partitioned_equality_fixture(&fixture, &[]).unwrap();
    let mut count = 0;
    while let Some(batch) = stream.next_batch().unwrap() {
        assert_eq!(batch.record_batch().num_columns(), 0);
        count += batch.record_batch().num_rows();
    }
    assert_eq!(count, 4);
}

#[test]
fn ordinary_partitioned_equality_delete_cannot_erase_unpartitioned_history() {
    let mut objects = partitioned_equality_objects(true, false);
    let original = fixture_objects(Some(7));
    // Historical unpartitioned data and a newer partition-local delete.
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0] = crate::manifest::parse_manifest_list(&original["list.avro"])
        .unwrap()
        .remove(0);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    for name in ["data.avro", FIRST, LATER] {
        objects.insert(name, original[name].clone());
    }
    let md = serde_json::from_slice(&objects["metadata.json"]).unwrap();
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let client = fixture.client();
    let s3 = crate::storage::S3Options {
        endpoint: client.endpoint,
        region: Some("us-east-1".into()),
        access_key_id: client.access_key_id,
        secret_access_key: client.secret_access_key,
        path_style: true,
    };
    let err = crate::scan::plan_scan(&md, None, Some(&s3), None).unwrap_err();
    assert!(err
        .to_string()
        .contains("equality deletes require an unpartitioned delete spec"));
    assert_eq!(object_requests(&fixture, 0, DELETE), []);
}

#[test]
fn scoped_v2_refuses_partitioned_equality_deletes_with_opaque_values() {
    let fixture = SignedFixture::new(
        partitioned_equality_objects(true, false),
        ProviderResponse::Available,
    );
    let Err(VisibleReadError::Unavailable(message)) =
        open_partitioned_equality_fixture(&fixture, &[7])
    else {
        panic!("opaque partition values must not turn a partition-scoped equality delete into a global one");
    };
    assert!(message.contains("equality deletes require an unpartitioned delete spec"));
    assert!(fixture
        .requests()
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER | DELETE)));
}

fn open_partitioned_equality_fixture(
    fixture: &SignedFixture,
    field_ids: &[i64],
) -> Result<VisibleBatchStream, VisibleReadError> {
    fixture.published_table().open(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest {
            snapshot_id: PIN,
            field_ids,
            max_outstanding_batches: 2,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: ReadCancellation::default(),
            read_window_growth: ReadWindowGrowth::Auto,
        },
    )
}

#[test]
fn owned_visible_stream_transports_the_exact_bag_and_the_host_rechecks_residuals() {
    let fixture = SignedFixture::ordinary();
    let table = fixture.published_table();
    let mut stream = table
        .open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest {
                snapshot_id: PIN,
                field_ids: &[7, 17, 7],
                max_outstanding_batches: 2,
                max_retained_bytes: BYTE_BUDGET,
                cancellation: ReadCancellation::default(),
                read_window_growth: ReadWindowGrowth::Auto,
            },
        )
        .unwrap();
    let schema = stream.schema().clone();
    assert_eq!(schema.fields().len(), 3);
    for (field, (name, id)) in
        schema
            .fields()
            .iter()
            .zip([("score", "7"), ("prefix", "17"), ("score", "7")])
    {
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), &DataType::Int64);
        assert!(field.is_nullable());
        assert_eq!(field.metadata()[PARQUET_FIELD_ID_META_KEY], id);
    }
    assert!(fixture
        .requests()
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER)));

    let mut all = Vec::new();
    let mut selected = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.record_batch();
        assert_eq!(batch.schema(), schema);
        let scores = long_column(batch, 0);
        let residual_inputs = long_column(batch, 1);
        assert_eq!(scores, long_column(batch, 2));
        for (score, prefix) in scores.iter().zip(residual_inputs.iter()) {
            all.push((score, prefix));
            if prefix.is_some_and(|prefix| prefix >= 12) {
                selected.push(score);
            }
        }
    }
    all.sort_unstable();
    selected.sort_unstable();
    assert_eq!(
        all,
        [
            (None, Some(22)),
            (Some(20), Some(11)),
            (Some(20), Some(12)),
            (Some(20), Some(21)),
            (Some(99), Some(20)),
        ]
    );
    assert_eq!(selected, [None, Some(20), Some(20), Some(99)]);
    let at_eof = fixture.requests();
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(fixture.requests(), at_eof);
    assert_eq!(
        at_eof
            .iter()
            .filter(|request| request.name == CATALOG)
            .count(),
        1
    );
    assert_eq!(
        at_eof
            .iter()
            .filter(|request| request.name == DELETE)
            .count(),
        1
    );
}

fn long_column(batch: &RecordBatch, index: usize) -> &Int64Array {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
}

#[test]
fn historical_deleted_entry_does_not_mask_readded_live_file() {
    use crate::manifest::{parse_manifest, parse_manifest_list};

    let mut objects = fixture_objects(Some(7));
    let mut manifests = parse_manifest_list(&objects["list.avro"]).unwrap();
    let data = parse_manifest(&objects["data.avro"]).unwrap();
    let mut first = data[0].clone();
    first.snapshot_id = PIN - 1;
    let mut historical = data[1].clone();
    historical.status = ManifestEntryStatus::Deleted;
    historical.snapshot_id = PIN - 1;
    historical.sequence_number = Some(0);
    historical.file_sequence_number = Some(0);

    let old_bytes = build_manifest_bytes_entries(&[first, historical]).unwrap();
    let new_bytes = build_manifest_bytes_entries(&data[1..]).unwrap();
    let mut old_manifest = manifests[0].clone();
    old_manifest.manifest_path = format!("{ROOT}/history.avro");
    old_manifest.manifest_length = i64::try_from(old_bytes.len()).unwrap();
    old_manifest.added_snapshot_id = PIN - 1;
    old_manifest.sequence_number = Some(1);
    old_manifest.added_files_count = Some(1);
    old_manifest.added_rows_count = Some(3);
    old_manifest.deleted_files_count = Some(1);
    old_manifest.deleted_rows_count = Some(3);
    manifests[0].manifest_length = i64::try_from(new_bytes.len()).unwrap();
    manifests[0].min_sequence_number = Some(2);
    manifests[0].added_files_count = Some(1);
    manifests[0].added_rows_count = Some(3);
    manifests.push(old_manifest);
    objects.insert("list.avro", build_manifest_list_bytes(&manifests).unwrap());
    objects.insert("data.avro", new_bytes);
    objects.insert("history.avro", old_bytes);

    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let mut stream = fixture
        .published_table()
        .open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[7], 1, BYTE_BUDGET),
        )
        .unwrap();
    let mut scores = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        scores.extend(long_column(batch.record_batch(), 0).iter());
    }
    scores.sort_unstable();
    assert_eq!(scores, [None, Some(20), Some(20), Some(20), Some(99)]);
}

#[test]
fn legacy_format_admission_precedes_delete_io_and_manifest_count() {
    use crate::reuse::authority::ReadAuthority;
    use crate::storage::S3Options;

    let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::Available);
    let read = fixture.plan(None).prepare().unwrap();
    let before = fixture.requests();
    // The objects are valid Parquet with .parquet names. The declaration on
    // a later task must govern even a zero-column or early-stop consumer.
    for (data, with_deletes) in [(true, true), (true, false), (false, true)] {
        let mut plan = read.plan().clone();
        if !with_deletes {
            plan.delete_tasks.clear();
        }
        let tasks = if data {
            &mut plan.tasks
        } else {
            &mut plan.delete_tasks
        };
        tasks.last_mut().unwrap().entry.data_file.file_format = "ORC".into();
        let result = PreparedReadPlan::legacy_under(
            plan,
            read.schema().clone(),
            S3Options {
                endpoint: Some(fixture.endpoint.clone()),
                region: Some("us-east-1".into()),
                access_key_id: Some("test-key".into()),
                secret_access_key: Some("test-secret".into()),
                path_style: true,
            },
            None,
            ReadAuthority::PerOpen,
        );
        let error = result.err().expect("admitted an unsupported row codec");
        assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported);
        assert!(error.1.contains("ORC"));
        assert_eq!(fixture.requests(), before);
    }
}

#[test]
fn worker_format_admission_uses_the_exported_inventory() {
    let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::Available);
    let read = fixture.plan(None).prepare().unwrap();
    let before = fixture.requests();
    let export = serde_json::to_value(read.to_export()).unwrap();
    for (tasks, field, value) in [
        ("tasks", "file_format", "AVRO"),
        ("delete_tasks", "file_format", "PUFFIN"),
        ("tasks", "content", "PositionDeletes"),
        ("delete_tasks", "content", "Data"),
    ] {
        let mut changed = export.clone();
        changed["plan"][tasks][0]["entry"]["data_file"][field] = json!(value);
        let result = PreparedReadPlan::from_export(serde_json::from_value(changed).unwrap());
        assert!(
            result.is_err(),
            "worker accepted {field}={value} for {tasks}"
        );
    }
    let mut admitted = export;
    admitted["plan"]["tasks"][0]["entry"]["data_file"]["file_format"] = json!("pArQuEt");
    assert!(PreparedReadPlan::from_export(serde_json::from_value(admitted).unwrap()).is_ok());
    assert_eq!(fixture.requests(), before);
}

#[test]
fn scoped_parquet_profile_rejects_unsupported_live_content_before_file_reads() {
    for (manifest, format) in [("data.avro", "ORC"), ("deletes.avro", "PUFFIN")] {
        let mut objects = fixture_objects(Some(7));
        let mut entries = crate::manifest::parse_manifest(&objects[manifest]).unwrap();
        entries[0].data_file.file_format = format.into();
        let bytes = build_manifest_bytes_entries(&entries).unwrap();
        let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
        list.iter_mut()
            .find(|m| m.manifest_path == format!("{ROOT}/{manifest}"))
            .unwrap()
            .manifest_length = i64::try_from(bytes.len()).unwrap();
        objects.insert(manifest, bytes);
        objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let result = fixture.published_table().open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[], 1, 0),
        );
        assert!(
            matches!(result, Err(VisibleReadError::Unsupported(ref message))
            if message.contains(format))
        );
        assert!(fixture
            .requests()
            .iter()
            .all(|r| !matches!(r.name, FIRST | LATER | DELETE)));
    }
}

#[test]
fn owned_visible_stream_retains_projected_date_decimal_after_deletes() {
    use arrow::array::{Date32Array, Decimal128Array};
    let sales = parquet(vec![
        (
            "sold",
            Some(17),
            Arc::new(Date32Array::from(vec![Some(1), Some(-1), None])),
        ),
        (
            "old_label",
            Some(11),
            Arc::new(StringArray::from(vec!["erase", "keep", "keep"])),
        ),
        (
            "price",
            Some(7),
            Arc::new(
                Decimal128Array::from(vec![Some(888), None, Some(-9_007_199_254_740_993)])
                    .with_precision_and_scale(20, 2)
                    .unwrap(),
            ),
        ),
    ]);
    let fixture = SignedFixture::new(
        with_label_delete(sales.clone(), sales, "decimal(20,2)", "date"),
        ProviderResponse::Available,
    );
    let open = |bytes| {
        fixture
            .plan(None)
            .into_visible_stream(
                &[7, 17, 7],
                1,
                bytes,
                ReadCancellation::default(),
                ReadWindowGrowth::Off,
            )
            .unwrap()
    };
    let mut stream = open(BYTE_BUDGET);
    let first = stream.next_batch().unwrap().unwrap();
    let view = first.record_batch();
    assert_eq!(view.num_rows(), 2);
    let price = view.column(0).clone();
    assert!(Arc::ptr_eq(&price, view.column(2)));
    let day = view.column(1).clone();
    let cost = stream.stats().retained_bytes;
    assert!(cost >= 2 * (16 + 4));
    drop(first);
    assert_eq!(stream.stats().retained_batches, 1);
    drop(price);
    assert_eq!(stream.stats().retained_bytes, cost);
    let days = day.as_any().downcast_ref::<Date32Array>().unwrap();
    assert_eq!(days.iter().collect::<Vec<_>>(), [Some(-1), None]);
    drop(day);
    assert_eq!(stream.stats().retained_bytes, 0);
    let next = stream.next_batch().unwrap().unwrap();
    let price = next.record_batch().column(0).clone();
    drop(next);
    drop(stream);
    let amounts = price.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(
        amounts.iter().collect::<Vec<_>>(),
        [Some(888), None, Some(-9_007_199_254_740_993)]
    );
    let mut too_small = open(cost - 1);
    assert!(too_small.next_batch().is_err());
    assert_eq!(too_small.stats().retained_batches, 0);
}

#[test]
fn owned_visible_stream_retains_array_after_advancing_and_closing() {
    let fixture = SignedFixture::ordinary();
    let mut stream = fixture
        .plan(None)
        .into_visible_stream(
            &[11, 7],
            2,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    let label = first.record_batch().column(0).clone();
    let labels = label.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(labels.iter().collect::<Vec<_>>(), [None, Some("keep")]);
    assert_eq!(long_column(first.record_batch(), 1).values(), &[20, 20]);

    let later = stream.next_batch().unwrap().unwrap();
    assert_eq!(
        long_column(later.record_batch(), 1)
            .iter()
            .collect::<Vec<_>>(),
        [Some(99), Some(20), None]
    );
    drop(later);
    drop(stream);
    assert_eq!(first.record_batch().num_rows(), 2);
    drop(first);
    assert_eq!(labels.iter().collect::<Vec<_>>(), [None, Some("keep")]);
}

#[test]
fn owned_visible_stream_close_after_first_batch_leaves_later_file_unopened() {
    let fixture = SignedFixture::ordinary();
    let mut stream = fixture
        .plan(None)
        .into_visible_stream(
            &[7],
            2,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    assert_eq!(long_column(first.record_batch(), 0).values(), &[20, 20]);
    drop(stream);
    let opened = fixture.requests();
    assert!(opened.iter().any(|request| request.name == FIRST));
    assert!(opened.iter().all(|request| request.name != LATER));
}

#[test]
fn tiled_published_scan_shares_admission_deletes_and_visible_batch_budget() {
    let fixture = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::RetryRange(FIRST),
    );
    let admission = ReadCancellation::default();
    let meter = crate::storage::S3RequestMeter::default();
    let plan = fixture
        .published_table()
        .with_request_meter(meter.clone())
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest {
                cancellation: admission.clone(),
                ..VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET)
            },
        )
        .unwrap();
    assert!(meter.snapshot().range_get.http_2xx > 0);
    assert_eq!(plan.snapshot_id(), PIN);
    assert_eq!(plan.schema().field(0).name(), "score");
    let limits = ReadTileLimits {
        max_files: NonZeroUsize::MIN,
        ..ReadTileLimits::default()
    };
    let mut tiles = plan.tiles(limits);
    let first = tiles.next().unwrap();
    let later = tiles.next().unwrap();
    assert_eq!(first.coverage().tasks, 0..1);
    assert_eq!(later.coverage().tasks, 1..2);
    assert!(tiles.next().is_none());
    drop(tiles);
    drop(plan);
    assert!(fixture
        .requests()
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER)));
    admission.cancel();

    let first_batch = std::thread::spawn(move || {
        let mut stream = first.open(ReadCancellation::default()).unwrap();
        let batch = stream.next_batch().unwrap().unwrap();
        assert!(stream.next_batch().unwrap().is_none());
        batch
    })
    .join()
    .unwrap();
    assert_eq!(
        long_column(first_batch.record_batch(), 0).values(),
        &[20, 20]
    );
    let before_later = fixture.requests();
    assert!(before_later.iter().all(|request| request.name != LATER));

    let mut stream = later.open(ReadCancellation::default()).unwrap();
    assert_eq!(stream.stats().retained_batches, 1);
    let batch = stream.next_batch().unwrap().unwrap();
    assert_eq!(stream.stats().retained_batches, 2);
    assert_eq!(
        long_column(batch.record_batch(), 0)
            .iter()
            .collect::<Vec<_>>(),
        [Some(99), Some(20), None]
    );
    drop(first_batch);
    drop(batch);
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(stream.stats().retained_batches, 0);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| matches!(request.name, CATALOG | DELETE))
            .count(),
        before_later
            .iter()
            .filter(|request| matches!(request.name, CATALOG | DELETE))
            .count()
    );
    let wire = fixture.requests();
    let count = |method, ranged| {
        u64::try_from(
            wire.iter()
                .filter(|r| r.name != CATALOG && r.method == method && r.range.is_some() == ranged)
                .count(),
        )
        .unwrap()
    };
    let requests = meter.snapshot();
    assert_eq!(requests.range_get.http_5xx, 1);
    assert_eq!(requests.range_get.unknown, 0);
    assert_eq!(requests.range_get.in_flight, 0);
    assert_eq!(requests.range_get.attempts(), count(Method::Get, true));
    assert_eq!(requests.whole_get.http_2xx, count(Method::Get, false));
    assert_eq!(requests.head.http_2xx, count(Method::Head, false));
    assert_eq!(requests.list.attempts(), 0);
}

#[test]
fn tiled_read_cancels_held_data_without_cancelling_sibling() {
    let cancellation = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::Held {
            object: LATER,
            cancellation: cancellation.clone(),
            release: Some(held),
        },
    );
    let meter = crate::storage::S3RequestMeter::default();
    let plan = fixture
        .published_table()
        .with_request_meter(meter.clone())
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[], 1, 0),
        )
        .unwrap();
    let mut tiles = plan.tiles(ReadTileLimits {
        max_files: NonZeroUsize::MIN,
        ..ReadTileLimits::default()
    });
    let mut first = tiles
        .next()
        .unwrap()
        .open(ReadCancellation::default())
        .unwrap();
    let mut later = tiles.next().unwrap().open(cancellation).unwrap();
    assert!(matches!(
        later.next_batch(),
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    assert_eq!(meter.snapshot().range_get.unknown, 1);
    assert_eq!(meter.snapshot().range_get.in_flight, 0);
    release.send(()).unwrap();
    assert!(matches!(
        later.next_batch(),
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    let first = first.next_batch().unwrap().unwrap();
    assert_eq!(first.record_batch().num_rows(), 2);
    assert_eq!(first.record_batch().num_columns(), 0);
}

/// Spec 23 §4, seam: a bound scan inside a statement that shares reads every
/// object it opens through clones of one handle. With the setting off every
/// object has a handle of its own, as before. The requests and the rows do
/// not depend on the setting (R1): a key or range not yet read through the
/// shared handle is a miss, so the first read of each file reaches the
/// provider. The observation that admits the scan keeps its own handle.
#[test]
fn scoped_scan_opens_one_handle_for_all_its_files_in_a_sharing_statement() {
    struct Run {
        /// Remote handles opened on this thread after the observation, the
        /// preparation and each data file.
        handles: Vec<u64>,
        /// The provider's record after the preparation and after each file.
        requests: Vec<Vec<SignedRequest>>,
        scores: Vec<Vec<CellValue>>,
    }
    use crate::reuse::scope::{self, ReuseScope};
    // The statement scope is the subject and the counts include the length
    // probe, so the manifest-length open, the default (spec 23 §5), is off.
    let _head = crate::read_parallel::test_skip_file_head(false);

    let run = |mode: ReuseScope| {
        scope::set_mode(mode);
        scope::enter(1);
        let fixture = SignedFixture::ordinary();
        let before = crate::storage::test_remote_opens();
        let binding = ReadBinding::new(
            UUID,
            ROOT.into(),
            "site".into(),
            "us-east-1".into(),
            &fixture.endpoint,
            "fixture".into(),
        )
        .unwrap();
        let observed = binding
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap();
        let mut handles = vec![crate::storage::test_remote_opens() - before];
        let read = observed
            .plan_snapshot(PIN, None)
            .unwrap()
            .prepare()
            .unwrap();
        handles.push(crate::storage::test_remote_opens() - before);
        let mut requests = vec![fixture.requests()];
        let mut scores = Vec::new();
        for task in 0..2 {
            let mut rows = read
                .open_task(task, &["score"], ReadTaskOptions::default())
                .unwrap();
            let mut file = Vec::new();
            while rows.advance().unwrap() {
                file.push(rows.value(0));
            }
            scores.push(file);
            handles.push(crate::storage::test_remote_opens() - before);
            requests.push(fixture.requests());
        }
        scope::leave(1);
        Run {
            handles,
            requests,
            scores,
        }
    };
    let off = run(ReuseScope::Off);
    let on = run(ReuseScope::Statement);

    // Off: the observation; then one handle each for the manifest list, the
    // two manifests and the delete file; then one per data file.
    assert_eq!(off.handles, [1, 5, 6, 7]);
    // On: the observation's handle, then one for the whole scan.
    assert_eq!(on.handles, [1, 2, 2, 2]);
    assert_eq!(
        on.requests, off.requests,
        "the same requests reach the provider"
    );
    assert_eq!(on.scores, off.scores);
    assert_eq!(on.scores[0], [CellValue::Int64(20), CellValue::Int64(20)]);
    assert_eq!(
        on.scores[1],
        [CellValue::Int64(99), CellValue::Int64(20), CellValue::Null]
    );

    // R1: the later file was first read through the handle after the first
    // file had filled the cache under the same scope. Its length probe, both
    // footer ranges and its data ranges all reached the provider.
    // (The snapshots are taken after the preparation and after each file.)
    let after_first = on.requests[1].len();
    let later: Vec<_> = on.requests[2][after_first..].iter().collect();
    assert!(later.iter().all(|request| request.name == LATER));
    let later_len = fixture_objects(Some(7))[LATER].len();
    assert_eq!(later[0].method, Method::Head);
    assert_eq!(
        (later[1].method.clone(), later[1].range),
        (Method::Get, Some((later_len - 8, later_len - 1))),
        "the footer tail"
    );
    assert_eq!(later[2].method, Method::Get);
    assert_eq!(
        later[2].range.map(|(_, last)| last + 1),
        Some(later_len - 8),
        "the footer metadata ends where the tail starts"
    );
}

/// Spec 23 §4, seam: under the statement scope the tiles of one plan read
/// through clones of one handle, and the token a tile attaches to its opens
/// stays with that tile. A held read of the later tile cancels that tile's
/// token and only that token: the first tile reads its file to the end
/// through the same handle. The handle carries the root's request meter, so
/// the meter still sees every object request.
#[test]
fn shared_scan_handle_keeps_each_opens_cancellation_to_its_own_open() {
    use crate::reuse::scope::{self, ReuseScope};

    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let cancellation = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::Held {
            object: LATER,
            cancellation: cancellation.clone(),
            release: Some(held),
        },
    );
    let meter = crate::storage::S3RequestMeter::default();
    let before = crate::storage::test_remote_opens();
    let plan = fixture
        .published_table()
        .with_request_meter(meter.clone())
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[], 1, 0),
        )
        .unwrap();
    let mut tiles = plan.tiles(ReadTileLimits {
        max_files: NonZeroUsize::MIN,
        ..ReadTileLimits::default()
    });
    let mut first = tiles
        .next()
        .unwrap()
        .open(ReadCancellation::default())
        .unwrap();
    let mut later = tiles.next().unwrap().open(cancellation).unwrap();
    scope::leave(1);
    assert!(matches!(
        later.next_batch(),
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    assert_eq!(meter.snapshot().range_get.unknown, 1);
    assert_eq!(meter.snapshot().range_get.in_flight, 0);
    release.send(()).unwrap();
    assert!(matches!(
        later.next_batch(),
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    let first_batch = first.next_batch().unwrap().unwrap();
    assert_eq!(first_batch.record_batch().num_rows(), 2);
    assert_eq!(first_batch.record_batch().num_columns(), 0);
    assert_eq!(
        crate::storage::test_remote_opens() - before,
        2,
        "the observation's handle and the scan's, for both tiles"
    );

    let wire = fixture.requests();
    let count = |method, ranged| {
        u64::try_from(
            wire.iter()
                .filter(|r| r.name != CATALOG && r.method == method && r.range.is_some() == ranged)
                .count(),
        )
        .unwrap()
    };
    let requests = meter.snapshot();
    assert_eq!(requests.range_get.attempts(), count(Method::Get, true));
    assert_eq!(requests.whole_get.http_2xx, count(Method::Get, false));
    assert_eq!(requests.head.http_2xx, count(Method::Head, false));
    scope::set_mode(ReuseScope::Off);
}

/// Spec 23 §4, seam: a scan takes the setting when it is prepared, not when
/// a file opens. A scan prepared in a sharing statement keeps its one handle
/// after the statement ends, where a published reader opens its files; a
/// scan prepared with the setting off opens a handle per file even if the
/// setting is on by then. The rows are the same either way.
#[test]
fn scoped_scan_decides_its_handle_when_prepared_not_when_a_file_opens() {
    use crate::reuse::scope::{self, ReuseScope};

    let open_all = |read: &PreparedReadPlan| {
        let before = crate::storage::test_remote_opens();
        let mut scores = Vec::new();
        for task in 0..2 {
            let mut rows = read
                .open_task(task, &["score"], ReadTaskOptions::default())
                .unwrap();
            let mut file = Vec::new();
            while rows.advance().unwrap() {
                file.push(rows.value(0));
            }
            scores.push(file);
        }
        (crate::storage::test_remote_opens() - before, scores)
    };

    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let shared_fixture = SignedFixture::ordinary();
    let shared = shared_fixture.plan(None).prepare().unwrap();
    scope::leave(1);
    scope::set_mode(ReuseScope::Off);
    let (handles, shared_scores) = open_all(&shared);
    assert_eq!(
        handles, 0,
        "the prepared scan opens its files through its one handle"
    );

    scope::enter(2);
    let alone_fixture = SignedFixture::ordinary();
    let alone = alone_fixture.plan(None).prepare().unwrap();
    scope::leave(2);
    scope::set_mode(ReuseScope::Statement);
    let (handles, alone_scores) = open_all(&alone);
    assert_eq!(
        handles, 2,
        "a scan prepared with the setting off opens one handle per file"
    );
    assert_eq!(shared_scores, alone_scores);
    scope::set_mode(ReuseScope::Off);
}

/// Spec 23 §4 (R2, seam): a bound scan prepared while a paused cursor's scope
/// is on top is not the cursor's and takes no decision from it. The cursor
/// started with sharing on; with the setting off by now the scan opens a
/// handle per object, and with it on again, no statement running, it shares
/// within itself only. Either way the cursor's scope is left as it was: the
/// one live paused scope, which goes on running and ends alone.
#[test]
fn a_bound_scan_prepared_under_a_paused_cursor_shares_within_itself_only() {
    use crate::reuse::scope::{self, ReuseScope};

    let fixture = SignedFixture::ordinary();
    let prepare = || {
        let before = crate::storage::test_remote_opens();
        let read = fixture.plan(None).prepare().unwrap();
        (crate::storage::test_remote_opens() - before, read)
    };
    let open_all = |read: &PreparedReadPlan| {
        let before = crate::storage::test_remote_opens();
        let mut scores = Vec::new();
        for task in 0..2 {
            let mut rows = read
                .open_task(task, &["score"], ReadTaskOptions::default())
                .unwrap();
            let mut file = Vec::new();
            while rows.advance().unwrap() {
                file.push(rows.value(0));
            }
            scores.push(file);
        }
        (crate::storage::test_remote_opens() - before, scores)
    };

    // The cursor's statement started with sharing on. Between its fetches it
    // is on top of the stack and not running.
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    scope::set_running(1, false);
    assert_eq!(scope::paused(), 1);

    // The setting is off by now: the scan follows it, not the paused cursor.
    scope::set_mode(ReuseScope::Off);
    let (prepared, alone) = prepare();
    let (opened, alone_scores) = open_all(&alone);
    // the observation, then one handle each for the manifest list, the two
    // manifests and the delete file; then one per data file
    assert_eq!(
        (prepared, opened),
        (5, 2),
        "the scan follows the setting, not the paused cursor"
    );

    // The setting is on again and no statement runs: the scan shares within
    // itself only.
    scope::set_mode(ReuseScope::Statement);
    let (prepared, shared) = prepare();
    let (opened, shared_scores) = open_all(&shared);
    assert_eq!(
        (prepared, opened),
        (2, 0),
        "one handle for the scan, and none per file"
    );
    assert_eq!(shared_scores, alone_scores);

    // The cursor's scope is as it was: the one live paused scope.
    assert_eq!(scope::paused(), 1);
    scope::set_running(1, true);
    assert_eq!(scope::paused(), 0);
    scope::leave(1);
    scope::set_mode(ReuseScope::Off);
}

/// Spec 23 §4 (R2, running order): a cursor fetched for the first time from
/// inside a later statement is the statement running then. Its scan takes
/// the decision of the cursor's own start, not the later statement's, and
/// the later statement shares again when the fetch has returned.
#[test]
fn a_bound_scan_follows_the_statement_taken_up_last() {
    use crate::reuse::scope::{self, ReuseScope};

    let fixture = SignedFixture::ordinary();
    let handles = || {
        let before = crate::storage::test_remote_opens();
        let read = fixture.plan(None).prepare().unwrap();
        let mut rows_seen = 0;
        for task in 0..2 {
            let mut rows = read
                .open_task(task, &["score"], ReadTaskOptions::default())
                .unwrap();
            while rows.advance().unwrap() {
                rows_seen += 1;
            }
        }
        (crate::storage::test_remote_opens() - before, rows_seen)
    };

    // A cursor that started with sharing off, declared and not running.
    scope::set_mode(ReuseScope::Off);
    scope::enter(1);
    scope::set_running(1, false);
    // A later statement, started with sharing on, is running.
    scope::set_mode(ReuseScope::Statement);
    scope::enter(2);
    let sharing = handles();
    assert_eq!(sharing.0, 2, "the later statement's scan shares");

    // The cursor is fetched from inside the later statement.
    scope::set_running(1, true);
    assert_eq!(
        handles(),
        (7, sharing.1),
        "the cursor's scan follows the cursor's start, not the later statement's"
    );
    scope::set_running(1, false);
    // The later statement shares again, and more: its second scan of the
    // pinned table takes the handle its first one opened (2026-12-12), so
    // only the observation is fetched.
    assert_eq!(
        handles(),
        (1, sharing.1),
        "the later statement shares again"
    );

    scope::leave(2);
    scope::leave(1);
}

/// Spec 23 §4 and module 06b (2026-12-12): two bound scans of one pinned
/// table inside one statement share the statement's storage handle. The first
/// opens it; the second reads through a clone and costs the observation only.
/// A later statement and a statement with the setting off open one each.
#[test]
fn two_bound_scans_of_one_pinned_table_share_the_statement_handle() {
    use crate::reuse::scope::{self, ReuseScope};

    let fixture = SignedFixture::ordinary();
    let handles = || {
        let before = crate::storage::test_remote_opens();
        let read = fixture.plan(None).prepare().unwrap();
        let mut rows_seen = 0;
        for task in 0..2 {
            let mut rows = read
                .open_task(task, &["score"], ReadTaskOptions::default())
                .unwrap();
            while rows.advance().unwrap() {
                rows_seen += 1;
            }
        }
        (crate::storage::test_remote_opens() - before, rows_seen)
    };

    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let first = handles();
    assert_eq!(first.0, 2, "the observation, then the scan's one handle");
    assert_eq!(
        handles(),
        (1, first.1),
        "the statement's second scan of the table reads through its first one's handle"
    );
    scope::leave(1);

    // Nothing survives the statement (R2).
    scope::enter(2);
    assert_eq!(
        handles().0,
        2,
        "a later statement opens its own handle for the table"
    );
    scope::leave(2);

    // With the setting off nothing is shared: the observation, then a handle
    // for each metadata object and each data file, in both scans.
    scope::set_mode(ReuseScope::Off);
    scope::enter(3);
    assert_eq!(handles().0, 7);
    assert_eq!(handles().0, 7);
    scope::leave(3);
    scope::set_mode(ReuseScope::Statement);
}

/// Spec 23 §4, seam: a published reader's footer lookahead opens its wave of
/// files through clones of the scan's one handle. Each file still costs its
/// length probe and two footer ranges at the provider before its data, the
/// wave reuses the footers exactly as with the setting off, and the rows are
/// the same.
#[test]
fn shared_scan_handle_serves_the_footer_lookahead_wave() {
    use crate::reuse::scope::{self, ReuseScope};
    let _turn = wave_test_turn();
    // The statement scope is the subject and the counts include the length
    // probe, so the manifest-length open, the default (spec 23 §5), is off.
    let _head = crate::read_parallel::test_skip_file_head(false);

    let run = |mode: ReuseScope| {
        scope::set_mode(mode);
        scope::enter(1);
        let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
        let before = crate::storage::test_remote_opens();
        let mut stream = lookahead_reader(&fixture, ReadCancellation::default());
        scope::leave(1);
        let mut scores = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            scores.extend(long_column(batch.record_batch(), 0).iter());
        }
        let requests = fixture.requests();
        let per_file = [FIRST, LATER, LOOKAHEAD, LAST].map(|name| {
            (
                requests
                    .iter()
                    .filter(|r| r.name == name && r.method == Method::Head)
                    .count(),
                requests
                    .iter()
                    .filter(|r| r.name == name && r.method == Method::Get && r.range.is_some())
                    .count(),
            )
        });
        (
            crate::storage::test_remote_opens() - before,
            stream.file_open_stats(),
            per_file,
            scores,
        )
    };
    scope::set_mode(ReuseScope::Off);
    let off = run(ReuseScope::Off);
    let on = run(ReuseScope::Statement);

    // Off: the observation, the manifest list, two manifests and the delete
    // file, then one handle per data file. On: the observation's and the scan's.
    assert_eq!((off.0, on.0), (9, 2));
    assert_eq!(on.1, off.1);
    assert_eq!(
        (
            on.1.waves,
            on.1.peak_wave_files,
            on.1.lookahead_started,
            on.1.lookahead_reused
        ),
        (1, 3, 2, 2)
    );
    assert_eq!(on.2, off.2);
    for (heads, ranged) in on.2 {
        assert_eq!(heads, 1, "one length probe per file");
        assert!(
            ranged >= 2,
            "both footer ranges reach the provider: {ranged}"
        );
    }
    assert_eq!(
        on.3,
        [
            Some(20),
            Some(20),
            Some(99),
            Some(20),
            None,
            Some(99),
            Some(20),
            None,
            Some(99),
            Some(20),
            None,
        ]
    );
    assert_eq!(on.3, off.3);
}

#[test]
fn owned_visible_stream_counts_zero_columns_and_exports_schema_for_empty_pin() {
    let fixture = SignedFixture::ordinary();
    let mut stream = fixture
        .plan(None)
        .into_visible_stream(
            &[],
            2,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let schema = stream.schema().clone();
    assert!(schema.fields().is_empty());
    let mut batch_counts = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.record_batch();
        assert_eq!(batch.schema(), schema);
        assert_eq!(batch.num_columns(), 0);
        batch_counts.push(batch.num_rows());
    }
    assert_eq!(batch_counts, [2, 3]);

    let mut empty_objects = fixture_objects(Some(7));
    empty_objects.insert("list.avro", build_manifest_list_bytes(&[]).unwrap());
    let empty = SignedFixture::new(empty_objects, ProviderResponse::Available);
    let mut stream = empty
        .plan(None)
        .into_visible_stream(
            &[11, 7],
            2,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        )
        .unwrap();
    let schema = stream.schema().clone();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "label");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).name(), "score");
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert!(stream.next_batch().unwrap().is_none());
    assert!(stream.next_batch().unwrap().is_none());
    assert_eq!(stream.schema().as_ref(), schema.as_ref());
    assert!(empty
        .requests()
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER | DELETE)));
}

#[test]
fn owned_visible_stream_repeats_denial_and_cancellation_without_new_requests() {
    for cancel in [false, true] {
        let cancellation = ReadCancellation::default();
        let (release, held) = mpsc::channel();
        let later = if cancel {
            ProviderResponse::Held {
                object: LATER,
                cancellation: cancellation.clone(),
                release: Some(held),
            }
        } else {
            ProviderResponse::DenyRange(LATER)
        };
        let fixture = SignedFixture::new(fixture_objects(Some(7)), later);
        let mut stream = fixture
            .plan(None)
            .into_visible_stream(&[7], 2, BYTE_BUDGET, cancellation, ReadWindowGrowth::Auto)
            .unwrap();
        let prefix = stream.next_batch().unwrap().unwrap();
        assert_eq!(long_column(prefix.record_batch(), 0).values(), &[20, 20]);
        assert!(fixture
            .requests()
            .iter()
            .all(|request| request.name != LATER));

        let result = stream.next_batch();
        let assert_failure = |result| {
            let Some(error) = Result::err(result) else {
                panic!("expected terminal error after the prefix");
            };
            if cancel {
                assert!(
                    matches!(
                        error,
                        VisibleReadError::Storage(StorageError::ReadInterrupted)
                    ),
                    "{error:?}"
                );
            } else {
                assert!(
                    matches!(
                        error,
                        VisibleReadError::Storage(StorageError::ReadDenied(_))
                    ),
                    "{error:?}"
                );
            }
        };
        assert_failure(result);
        let failed_requests = fixture.requests();
        assert_eq!(
            failed_requests
                .iter()
                .filter(|request| request.name == LATER && request.range.is_some())
                .count(),
            1
        );
        if cancel {
            release.send(()).unwrap();
        }
        assert_failure(stream.next_batch());
        assert_failure(stream.next_batch());
        assert_eq!(fixture.requests(), failed_requests);
        assert_eq!(long_column(prefix.record_batch(), 0).values(), &[20, 20]);
    }
}

#[test]
fn owned_visible_stream_cancels_a_held_admission_request() {
    for object in [CATALOG, "metadata.json", "list.avro", DELETE] {
        let cancellation = ReadCancellation::default();
        let (release, held) = mpsc::channel();
        let fixture = SignedFixture::new(
            fixture_objects(Some(7)),
            ProviderResponse::Held {
                object,
                cancellation: cancellation.clone(),
                release: Some(held),
            },
        );
        let result = fixture.published_table().open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest {
                snapshot_id: PIN,
                field_ids: &[7],
                max_outstanding_batches: 2,
                max_retained_bytes: BYTE_BUDGET,
                cancellation,
                read_window_growth: ReadWindowGrowth::Auto,
            },
        );
        release
            .send(())
            .expect("open must return before releasing the provider request");
        assert!(
            matches!(
                result,
                Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
            ),
            "cancellation at {object}"
        );
        let opened = fixture.requests();
        assert_eq!(opened.last().unwrap().name, object);
        assert!(opened
            .iter()
            .all(|request| !matches!(request.name, FIRST | LATER)));
    }
}

#[test]
fn owned_visible_stream_rejects_invalid_enrolled_storage_endpoint_before_network() {
    let fixture = SignedFixture::ordinary();
    let mut config = fixture.published_config();
    config.storage_endpoint.push_str("/not-an-origin");
    let result = PublishedTable::new(config, "fixture".into());
    assert!(matches!(result, Err(VisibleReadError::Unsupported(_))));
    assert_eq!(fixture.requests(), Vec::<SignedRequest>::new());
}

#[test]
fn owned_visible_stream_preserves_typed_public_admission_failures() {
    let denied = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::DenyCatalog);
    let result = denied.published_table().open(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
    );
    assert!(matches!(result, Err(VisibleReadError::PermissionDenied(_))));
    assert_eq!(
        denied
            .requests()
            .iter()
            .map(|request| request.name)
            .collect::<Vec<_>>(),
        [CATALOG]
    );

    let missing = SignedFixture::ordinary();
    let result = missing.published_table().open(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN + 1, &[7], 2, BYTE_BUDGET),
    );
    assert!(matches!(result, Err(VisibleReadError::PinUnavailable(_))));
    assert_eq!(
        missing
            .requests()
            .iter()
            .map(|request| request.name)
            .collect::<Vec<_>>(),
        [CATALOG, "metadata.json"]
    );
}

#[test]
fn completed_integer_build_prunes_the_pinned_inventory_and_keeps_exact_rechecks() {
    // Field 17 was renamed and reordered in the first physical file.
    for with_file_metrics in [false, true] {
        let mut objects = fixture_objects(Some(7));
        if with_file_metrics {
            let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
            for (entry, (lo, hi)) in entries.iter_mut().zip([(10_i64, 12_i64), (20, 22)]) {
                entry
                    .data_file
                    .lower_bounds
                    .insert(17, lo.to_le_bytes().to_vec());
                entry
                    .data_file
                    .upper_bounds
                    .insert(17, hi.to_le_bytes().to_vec());
            }
            objects.insert("data.avro", build_manifest_bytes_entries(&entries).unwrap());
        }
        for (keys, expected) in [
            (vec![Some(21), None, Some(21)], vec![21]),
            // Key 9 puts the first file inside the envelope but outside the set.
            (vec![Some(21), None, Some(9), Some(21)], vec![21]),
            (vec![Some(11), Some(21)], vec![11, 21]),
            (vec![None], vec![]),
        ] {
            let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
            let table = fixture.published_table();
            let batches = keys.iter().map(|k| Ok(Int64Array::from(vec![*k])));
            let plan = table
                .prepare_integer_join(
                    &["ns"],
                    "events",
                    fixture_credentials(),
                    VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
                    17,
                    batches,
                )
                .unwrap();
            let stats = plan.join_pruning_stats().unwrap();
            let selective = expected == [21];
            let file_pruned = selective && with_file_metrics;
            assert_eq!(stats.files_considered, 2);
            assert_eq!(stats.files_selected, if file_pruned { 1 } else { 2 });
            assert_eq!(
                stats.build_non_null_keys,
                keys.iter().flatten().count() as u64
            );
            assert!(fixture
                .requests()
                .iter()
                .all(|r| r.name != FIRST && r.name != LATER));
            let mut stream = plan.open_all(ReadCancellation::default()).unwrap();
            let mut values = Vec::new();
            while let Some(batch) = stream.next_batch().unwrap() {
                values.extend(
                    long_column(batch.record_batch(), 0)
                        .into_iter()
                        .flatten()
                        .filter(|v| keys.contains(&Some(*v))),
                );
            }
            assert_eq!(values, expected);
            let groups = stream.row_group_stats();
            assert_eq!(groups.considered, if file_pruned { 1 } else { 2 });
            assert_eq!(groups.pruned, u64::from(selective && !with_file_metrics));
            if file_pruned {
                assert!(fixture.requests().iter().all(|r| r.name != FIRST));
            }
        }
    }
}

#[test]
fn failed_integer_build_cannot_schedule_a_probe() {
    let fixture = SignedFixture::ordinary();
    let table = fixture.published_table();
    let result = table.prepare_integer_join(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
        17,
        [
            Ok(Int64Array::from(vec![11])),
            Err(VisibleReadError::Unavailable(
                "late partition failed".into(),
            )),
        ],
    );
    assert!(matches!(result, Err(VisibleReadError::Unavailable(_))));
    assert!(fixture
        .requests()
        .iter()
        .all(|r| r.name != FIRST && r.name != LATER));
}

#[test]
fn published_metadata_location_must_match_even_when_the_uuid_matches() {
    let mut objects = fixture_objects(Some(7));
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["location"] = json!(format!("{ROOT}/other"));
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let result = fixture.published_table().open(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
    );
    assert!(matches!(result, Err(VisibleReadError::BindingChanged(_))));
    assert_eq!(
        fixture
            .requests()
            .iter()
            .map(|request| request.name)
            .collect::<Vec<_>>(),
        [CATALOG, "metadata.json"]
    );
}

#[test]
fn published_metadata_format_version_reaches_the_visible_stream() {
    for format in [2, 3] {
        let fixture = SignedFixture::new(
            file_delete_input(format, false),
            ProviderResponse::Available,
        );
        let stream = fixture
            .published_table()
            .open(
                &["ns"],
                "events",
                fixture_credentials(),
                VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
            )
            .unwrap();
        assert_eq!(stream.format_version(), format);
    }
}

#[test]
fn owned_visible_stream_refuses_format_v4_before_loading_a_root_manifest() {
    let fixture = SignedFixture::new(
        BTreeMap::from([(
            "metadata.json",
            serde_json::to_vec(&json!({
                "format-version": 4, "table-uuid": UUID, "location": ROOT,
                "current-snapshot-id": PIN,
                "snapshots": [{"snapshot-id": PIN, "root-manifest": format!("{ROOT}/root.avro")}],
            }))
            .unwrap(),
        )]),
        ProviderResponse::Available,
    );
    let result = fixture.published_table().open(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
    );
    assert!(
        matches!(result, Err(VisibleReadError::Unsupported(detail)) if detail.contains("version 4"))
    );
    assert_eq!(
        fixture
            .requests()
            .iter()
            .map(|request| request.name)
            .collect::<Vec<_>>(),
        [CATALOG, "metadata.json"]
    );
}

#[test]
fn owned_visible_stream_rejects_unknown_transport_ids_and_pruned_plans_before_data() {
    let fixture = SignedFixture::ordinary();
    for fields in [[7, 0], [7, 999]] {
        let plan = fixture.plan(None);
        let planned_requests = fixture.requests();
        let result = plan.into_visible_stream(
            &fields,
            2,
            BYTE_BUDGET,
            ReadCancellation::default(),
            ReadWindowGrowth::Off,
        );
        assert!(
            matches!(result, Err(VisibleReadError::Unsupported(_))),
            "accepted transport IDs {fields:?}"
        );
        assert_eq!(fixture.requests(), planned_requests);
    }
    let plan = fixture.plan(Some(&ScanPredicate::Eq {
        field: "prefix".into(),
        value: json!(11),
    }));
    let planned_requests = fixture.requests();
    let result = plan.into_visible_stream(
        &[7, 17],
        2,
        BYTE_BUDGET,
        ReadCancellation::default(),
        ReadWindowGrowth::Off,
    );
    assert!(matches!(result, Err(VisibleReadError::Unsupported(_))));
    assert_eq!(fixture.requests(), planned_requests);
    assert!(planned_requests
        .iter()
        .all(|request| !matches!(request.name, FIRST | LATER | DELETE)));
}

#[test]
fn scoped_name_mapping_requires_physical_ids_for_data_and_equality_keys() {
    // The mock's manifest declares a placeholder file size, which the HEAD
    // used to correct. The manifest-length open, the default (spec 23 §5),
    // refuses it, so the scans here send the HEAD.
    let _head = crate::read_parallel::test_skip_file_head(false);

    for untagged in [Some(FIRST), Some(DELETE), None] {
        let mut objects = fixture_objects(Some(7));
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&objects["metadata.json"]).unwrap();
        metadata["properties"] = json!({"schema.name-mapping.default": json!([
            {"field-id": 7, "names": ["prefix"]},
            {"field-id": 17, "names": ["score"]},
            {"field-id": 11, "names": ["legacy_label"]}
        ]).to_string()});
        objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
        if untagged == Some(FIRST) {
            objects.insert(
                FIRST,
                parquet(vec![
                    ("score", None, Arc::new(Int64Array::from(vec![10, 11, 12]))),
                    ("prefix", None, Arc::new(Int64Array::from(vec![99, 20, 20]))),
                    (
                        "label",
                        None,
                        Arc::new(StringArray::from(vec!["erase", "keep", "keep"])),
                    ),
                ]),
            );
        } else if untagged == Some(DELETE) {
            objects.insert(
                DELETE,
                parquet(vec![(
                    "label",
                    None,
                    Arc::new(StringArray::from(vec!["erase"])),
                )]),
            );
        }
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let prepared = fixture.plan(None).prepare();
        let stream = fixture.published_table().open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
        );
        if untagged == Some(DELETE) {
            assert!(matches!(prepared, Err(error) if error.1.contains("name mapping")));
            assert!(
                matches!(stream, Err(VisibleReadError::Storage(StorageError::Decode(detail))) if detail.contains("name mapping"))
            );
            assert!(fixture
                .requests()
                .iter()
                .all(|r| r.name != FIRST && r.name != LATER));
            continue;
        }
        let task = prepared
            .unwrap()
            .open_task(0, &["score"], ReadTaskOptions::default());
        let batch = stream.unwrap().next_batch();
        if untagged == Some(FIRST) {
            assert!(
                matches!(task, Err(TaskOpenError::Storage(StorageError::Decode(detail))) if detail.contains("name mapping"))
            );
            assert!(
                matches!(batch, Err(VisibleReadError::Storage(StorageError::Decode(detail))) if detail.contains("name mapping"))
            );
        } else {
            let mut file = task.unwrap();
            assert!(file.advance().unwrap());
            assert_eq!(file.value(0), CellValue::Int64(20));
            assert_eq!(
                long_column(batch.unwrap().unwrap().record_batch(), 0).values(),
                &[20, 20]
            );
        }
    }
}

#[test]
fn owned_visible_stream_rejects_absent_physical_ids_before_column_reads() {
    for id in [None, Some(999)] {
        let mut objects = fixture_objects(id);
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&objects["metadata.json"]).unwrap();
        metadata["schemas"].as_array_mut().unwrap().push(json!({
            "type": "struct", "schema-id": 1, "fields": [
                {"id": 17, "name": "old_prefix", "type": "long", "required": false},
                {"id": 11, "name": "old_label", "type": "string", "required": false},
                {"id": 7, "name": "old_score", "type": "long", "required": false}
            ]
        }));
        objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
        let bytes = &objects[FIRST];
        let footer_length =
            u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
                as usize;
        let footer_start = bytes.len() - footer_length - 8;
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let mut stream = fixture
            .plan(None)
            .into_visible_stream(
                &[7],
                2,
                BYTE_BUDGET,
                ReadCancellation::default(),
                ReadWindowGrowth::Off,
            )
            .unwrap();
        let Err(VisibleReadError::Storage(StorageError::Decode(error))) = stream.next_batch()
        else {
            panic!("expected field ID validation before returning rows for {id:?}");
        };
        assert!(error.contains("field ID"), "{error}");
        let rejected_requests = fixture.requests();
        assert!(rejected_requests
            .iter()
            .any(|request| request.name == FIRST && request.range.is_some()));
        assert!(rejected_requests
            .iter()
            .all(|request| request.name != LATER));
        assert!(rejected_requests
            .iter()
            .filter(|request| request.name == FIRST && request.method == Method::Get)
            .all(|request| request
                .range
                .is_some_and(|(start, _)| start >= footer_start)));
        assert!(
            matches!(stream.next_batch(), Err(VisibleReadError::Storage(StorageError::Decode(message))) if message == error)
        );
        assert_eq!(fixture.requests(), rejected_requests);
    }
}

#[test]
fn scoped_read_rejects_hidden_floating_point_equality_ids_before_object_reads() {
    use arrow::array::{Float32Array, Float64Array};

    for (iceberg_type, keys) in [
        (
            "float",
            Arc::new(Float32Array::from(vec![Some(f32::NAN), None, Some(1.0)])) as ArrayRef,
        ),
        (
            "double",
            Arc::new(Float64Array::from(vec![Some(f64::NAN), None, Some(1.0)])) as ArrayRef,
        ),
    ] {
        let mut objects = fixture_objects(Some(7));
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&objects["metadata.json"]).unwrap();
        metadata["schemas"][0]["fields"][1]["type"] = json!(iceberg_type);
        objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
        objects.insert(
            DELETE,
            parquet(vec![("older_label", Some(11), keys.slice(0, 1))]),
        );
        let data = parquet(vec![
            (
                "score",
                Some(7),
                Arc::new(Int64Array::from(vec![99, 20, 20])),
            ),
            ("label", Some(11), keys),
            (
                "prefix",
                Some(17),
                Arc::new(Int64Array::from(vec![10, 11, 12])),
            ),
        ]);
        objects.insert(FIRST, data.clone());
        objects.insert(LATER, data);
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);

        let result = fixture.plan(None).prepare();
        assert!(
            matches!(result, Err(error) if error.1.contains("equality_id 11") && error.1.contains("floating-point")),
            "scoped FDW preparation accepted a {iceberg_type} equality key"
        );
        let result = fixture.published_table().open(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[7], 2, BYTE_BUDGET),
        );
        assert!(
            matches!(result, Err(VisibleReadError::Storage(StorageError::Decode(detail))) if detail.contains("equality_id 11") && detail.contains("floating-point")),
            "native open accepted an unprojected {iceberg_type} equality key"
        );
        let requests = fixture.requests();
        assert!(requests
            .iter()
            .any(|request| request.name == "deletes.avro"));
        assert!(
            requests
                .iter()
                .all(|request| !matches!(request.name, FIRST | LATER | DELETE)),
            "{requests:?}"
        );
    }
}

fn file_delete_request<'a>(
    data_file: &'a str,
    positions: &'a [u64],
) -> crate::managed_delete::CapturedFilePositions<'a> {
    crate::managed_delete::CapturedFilePositions {
        table_uuid: UUID.parse().unwrap(),
        parent_snapshot_id: PIN,
        data_file,
        data_sequence_number: 1,
        positions,
    }
}

fn file_delete_input(format: u32, include_equality: bool) -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(Some(7));
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["format-version"] = json!(format);
    metadata["partition-specs"] = json!([{"spec-id": 0, "fields": []}]);
    metadata["default-spec-id"] = json!(0);
    metadata["snapshots"][0]["sequence-number"] = json!(2);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    if !include_equality {
        let mut entries = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
        entries.retain(|entry| entry.content == Some(0));
        objects.insert("list.avro", build_manifest_list_bytes(&entries).unwrap());
    }
    objects
}

#[test]
fn managed_file_delete_material_validates_current_parent_and_physical_target() {
    use crate::managed_delete::prepare_file_deletion;
    let data = format!("{ROOT}/{FIRST}");
    for (pin, seq, file, pos, ok) in [
        (PIN, 1, data.as_str(), &[1][..], true),
        (PIN - 1, 1, data.as_str(), &[1], false),
        (PIN, 2, data.as_str(), &[1], false),
        (PIN, 1, "s3://warehouse/sibling/f.parquet", &[1], false),
        (PIN, 1, data.as_str(), &[3], false),
        (PIN, 1, data.as_str(), &[1, 1], false),
        (PIN, 1, data.as_str(), &[], false),
    ] {
        let fixture = SignedFixture::new(file_delete_input(3, false), ProviderResponse::Available);
        let mut req = file_delete_request(file, pos);
        req.parent_snapshot_id = pin;
        req.data_sequence_number = seq;
        let result = prepare_file_deletion(
            &fixture.published_table(),
            &["ns"],
            "events",
            fixture_credentials(),
            &req,
            &ReadCancellation::default(),
        );
        if ok {
            let packet = result.unwrap();
            assert_eq!(packet.vector.cardinality, 1);
            assert_eq!(packet.data_file, data);
            assert!(packet.superseded.is_none());
        } else {
            assert!(result.is_err(), "{file} {pos:?} {pin} {seq}");
        }
        assert!(fixture
            .requests()
            .iter()
            .all(|r| !matches!(r.name, FIRST | LATER | DELETE)));
        if pin != PIN {
            assert!(fixture.requests().iter().all(|r| r.name != "list.avro"));
        }
    }
}

#[test]
fn managed_file_delete_material_declines_other_delete_formats_before_payload_io() {
    for format in [2, 3] {
        let fixture =
            SignedFixture::new(file_delete_input(format, true), ProviderResponse::Available);
        let data = format!("{ROOT}/{FIRST}");
        let result = crate::managed_delete::prepare_file_deletion(
            &fixture.published_table(),
            &["ns"],
            "events",
            fixture_credentials(),
            &file_delete_request(&data, &[1]),
            &ReadCancellation::default(),
        );
        assert!(matches!(result, Err(VisibleReadError::Unsupported(_))));
        assert!(fixture
            .requests()
            .iter()
            .all(|r| !matches!(r.name, FIRST | LATER | DELETE)));
        if format == 2 {
            assert!(fixture.requests().iter().all(|r| r.name != "list.avro"));
        }
    }
}

#[test]
fn managed_file_delete_material_refuses_replaced_enrollment_or_ambiguous_main() {
    let data = format!("{ROOT}/{FIRST}");
    for case in [
        "uuid",
        "wrong-main",
        "tag-main",
        "changed-schema",
        "undeclared-specs",
        "missing-default",
        "unknown-default",
        "cancelled",
    ] {
        let mut objects = file_delete_input(3, false);
        let mut md: serde_json::Value = serde_json::from_slice(&objects["metadata.json"]).unwrap();
        let mut request = file_delete_request(&data, &[2]);
        let cancellation = ReadCancellation::default();
        match case {
            "uuid" => request.table_uuid = uuid::Uuid::from_u128(1),
            "wrong-main" => md["refs"] = json!({"main": {"type":"branch","snapshot-id":PIN-1}}),
            "tag-main" => md["refs"] = json!({"main": {"type":"tag","snapshot-id":PIN}}),
            "undeclared-specs" => md["partition-specs"] = json!([]),
            "missing-default" => {
                md.as_object_mut().unwrap().remove("default-spec-id");
            }
            "unknown-default" => md["default-spec-id"] = json!(39),
            "changed-schema" => {
                let mut changed = md["schemas"][0].clone();
                changed["schema-id"] = json!(1);
                md["schemas"].as_array_mut().unwrap().push(changed);
                md["current-schema-id"] = json!(1);
            }
            "cancelled" => cancellation.cancel(),
            _ => unreachable!(),
        }
        objects.insert("metadata.json", serde_json::to_vec(&md).unwrap());
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let result = crate::managed_delete::prepare_file_deletion(
            &fixture.published_table(),
            &["ns"],
            "events",
            fixture_credentials(),
            &request,
            &cancellation,
        );
        if case == "cancelled" {
            assert!(matches!(
                result,
                Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
            ));
            assert_eq!(fixture.requests().len(), 0);
        } else {
            assert!(
                matches!(
                    result,
                    Err(VisibleReadError::Storage(StorageError::Conflict(_)))
                ),
                "{case}"
            );
            assert!(fixture
                .requests()
                .iter()
                .all(|r| r.name == CATALOG || r.name == "metadata.json"));
        }
    }
}

#[test]
fn managed_file_delete_material_cancels_during_manifest_planning() {
    for object in ["list.avro", "data.avro"] {
        let token = ReadCancellation::default();
        let (release, held) = mpsc::channel();
        let fixture = SignedFixture::new(
            file_delete_input(3, false),
            ProviderResponse::Held {
                object,
                cancellation: token.clone(),
                release: Some(held),
            },
        );
        let target = format!("{ROOT}/{FIRST}");
        let result = crate::managed_delete::prepare_file_deletion(
            &fixture.published_table(),
            &["ns"],
            "events",
            fixture_credentials(),
            &file_delete_request(&target, &[1]),
            &token,
        );
        release.send(()).unwrap();
        assert!(
            matches!(
                result,
                Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
            ),
            "{object}: {:?}",
            result.err()
        );
        assert_eq!(fixture.requests().last().unwrap().name, object);
    }
}

/// Spec 23 §4, seam: the managed cut plans through the same funnel. Under the
/// statement scope its manifest list and manifest are read through clones of
/// one handle. The catalog load and the metadata observation that admit it
/// are untouched, and so are its requests and its result.
#[test]
fn managed_cut_reads_its_manifests_through_the_scans_one_handle() {
    use crate::managed_delete::prepare_file_deletion;
    use crate::reuse::scope::{self, ReuseScope};

    let run = |mode: ReuseScope| {
        scope::set_mode(mode);
        scope::enter(1);
        let fixture = SignedFixture::new(file_delete_input(3, false), ProviderResponse::Available);
        let before = crate::storage::test_remote_opens();
        let target = format!("{ROOT}/{FIRST}");
        let packet = prepare_file_deletion(
            &fixture.published_table(),
            &["ns"],
            "events",
            fixture_credentials(),
            &file_delete_request(&target, &[1]),
            &ReadCancellation::default(),
        )
        .unwrap();
        scope::leave(1);
        (
            crate::storage::test_remote_opens() - before,
            fixture.requests(),
            packet.vector.cardinality,
        )
    };
    let off = run(ReuseScope::Off);
    let on = run(ReuseScope::Statement);
    assert_eq!(
        off.0, 3,
        "with the setting off: the metadata, the manifest list and the manifest"
    );
    assert_eq!(
        on.0, 2,
        "with it on: the observation's handle and the scan's"
    );
    assert_eq!(on.1, off.1);
    assert_eq!((on.2, off.2), (1, 1));
}

/// Module 06b, end to end through the admission, the catalog fetch, the
/// manifest, the delete file and the reader: the pinned snapshot's schema
/// dropped the column its equality delete is keyed on, and the catalog
/// recorded the drop by setting the current schema back — so the dropped
/// column's schema carries the HIGHER ID, and only the snapshot's lineage
/// says its files carry the column. The read is admitted; the delete
/// applies by sequence to both files. Its non-NULL key matches only
/// rows of the file that carries the field.
#[test]
fn a_bound_read_deletes_by_a_column_the_pinned_schema_dropped() {
    let fixture = SignedFixture::new(dropped_key_objects(), ProviderResponse::Available);
    let read = fixture.plan(None).prepare().unwrap();
    assert_eq!(read.plan().tasks.len(), 2);
    for (task, expected) in [
        (0, vec![CellValue::Int64(20), CellValue::Int64(20)]),
        (
            1,
            vec![CellValue::Int64(99), CellValue::Int64(20), CellValue::Null],
        ),
    ] {
        let mut rows = read
            .open_task(task, &["score"], ReadTaskOptions::default())
            .unwrap();
        let mut values = Vec::new();
        while rows.advance().unwrap() {
            values.push(rows.value(0));
        }
        assert_eq!(values, expected, "task {task}");
    }
    assert!(
        read.open_task(0, &["label"], ReadTaskOptions::default())
            .is_err(),
        "an internal delete key must never be projected"
    );
    drop(read);
    assert_eq!(
        fixture
            .requests()
            .iter()
            .filter(|request| request.name == DELETE)
            .count(),
        1,
        "the delete file was read once"
    );
}

/// The file as it was, with its text stored as bytes that say nothing of it.
fn without_marks(file: Vec<u8>) -> Vec<u8> {
    use arrow::datatypes::{DataType, Schema};
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(file),
    )
    .unwrap();
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let schema = batch.schema();
    let fields = schema.fields().iter().map(|field| match field.data_type() {
        DataType::Utf8 => field.as_ref().clone().with_data_type(DataType::Binary),
        _ => field.as_ref().clone(),
    });
    let schema = std::sync::Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let columns = batch.columns().iter().zip(schema.fields());
    let columns = columns.map(|(column, field)| arrow::compute::cast(column, field.data_type()));
    let columns = columns.collect::<Result<_, _>>().unwrap();
    let batch = arrow::record_batch::RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// A string is text for every table, whether or not its file says so: as a
/// column of the read, and as a dropped one that an equality delete needs.
#[test]
fn a_bound_read_takes_a_string_for_text_by_the_schema() {
    for (data, delete) in [(true, false), (false, true), (true, true)] {
        let mut objects = fixture_objects(Some(7));
        let first = objects[FIRST].clone();
        if data {
            objects.insert(FIRST, without_marks(first));
        }
        let mut objects = dropped_key_objects_of(objects);
        if delete {
            let file = without_marks(objects[DELETE].clone());
            let entry = added_entry(
                DELETE,
                &file,
                DataContent::EqualityDeletes,
                2,
                1,
                Some(vec![11]),
            );
            let manifest = build_manifest_bytes_entries(&[entry]).unwrap();
            let length = |objects: &BTreeMap<&str, Vec<u8>>, name| {
                i64::try_from(objects[name].len()).unwrap()
            };
            objects.insert(DELETE, file);
            objects.insert("deletes.avro", manifest);
            let list = [("data.avro", 0, 2, 6), ("deletes.avro", 1, 1, 1)].map(
                |(name, content, files, rows)| ManifestListEntry {
                    manifest_path: format!("{ROOT}/{name}"),
                    manifest_length: length(&objects, name),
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
                },
            );
            objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
        }

        // The dropped column is no part of the read.
        let fixture = SignedFixture::new(objects.clone(), ProviderResponse::Available);
        let read = fixture.plan(None).prepare().unwrap();
        let mut rows = read
            .open_task(0, &["score"], ReadTaskOptions::default())
            .unwrap();
        let mut scores = Vec::new();
        while rows.advance().unwrap() {
            scores.push(rows.value(0));
        }
        assert_eq!(scores, [CellValue::Int64(20), CellValue::Int64(20)]);

        // The same files under the schema that still has it.
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&objects["metadata.json"]).unwrap();
        metadata["current-schema-id"] = json!(1);
        metadata["snapshots"][1]["schema-id"] = json!(1);
        objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
        let fixture = SignedFixture::new(objects, ProviderResponse::Available);
        let read = fixture.plan(None).prepare().unwrap();
        let mut rows = read
            .open_task(0, &["label"], ReadTaskOptions::default())
            .unwrap();
        let mut labels = Vec::new();
        while rows.advance().unwrap() {
            labels.push(rows.value(0));
        }
        assert_eq!(labels, [CellValue::Null, CellValue::Str("keep".into())]);

        // A host that wants the bytes is refused, as a bound read was before.
        let as_stored = ["label".to_owned()];
        let options = ReadTaskOptions {
            as_stored: &as_stored,
            ..ReadTaskOptions::default()
        };
        let opened = read.open_task(0, &["label"], options).map(|_| ());
        assert_eq!(opened.is_err(), data, "{opened:?}");
    }
}

/// Historical fields can be read to evaluate deletes, but supply no
/// evidence for independent predicates on the selected snapshot.
#[test]
fn dropped_key_predicates_keep_files_and_row_groups() {
    let fixture = SignedFixture::new(dropped_key_objects(), ProviderResponse::Available);
    let hidden = ScanPredicate::Eq {
        field: "label".into(),
        value: json!("zzz"),
    };
    let visible = ScanPredicate::Eq {
        field: "score".into(),
        value: json!(20),
    };
    let nested = Arc::new(ScanPredicate::And(vec![
        visible,
        ScanPredicate::PruningOnly(Box::new(hidden.clone())),
    ]));
    // Suppressed columns use an empty name internally. It must not
    // become a way to match an unprojected field's statistics.
    let unnamed = ScanPredicate::Eq {
        field: String::new(),
        value: json!(999),
    };
    for (base, join) in [
        (Some(&unnamed), None),
        (Some(&hidden), None),
        (Some(nested.as_ref()), None),
        (None, Some(&nested)),
    ] {
        let read = fixture.plan(base).prepare().unwrap();
        let tasks = &read.plan().tasks;
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].entry.data_file.upper_bounds[&11], b"keep");
        let options = ReadTaskOptions {
            join_predicate: join,
            ..Default::default()
        };
        let mut rows = read.open_task(0, &["score"], options).unwrap();
        assert_eq!(scores(&mut rows), [20, 20], "{base:?}, {join:?}");
        let exported = serde_json::to_vec(&read.to_export()).unwrap();
        let mut worker =
            PreparedReadPlan::from_export(serde_json::from_slice(&exported).unwrap()).unwrap();
        worker.set_s3_credentials(Some("test-key".into()), Some("test-secret".into()));
        let mut worker_rows = worker.open_task(0, &["score"], options).unwrap();
        assert_eq!(scores(&mut worker_rows), [20, 20]);
    }
}

/// The higher schema ID alone cannot prove that a file in this pin
/// carried the delete key if the parent that recorded it has expired.
#[test]
fn dropped_key_without_history_is_unsupported_before_delete_io() {
    let mut objects = dropped_key_objects();
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&objects["metadata.json"]).unwrap();
    metadata["snapshots"].as_array_mut().unwrap().remove(0);
    objects.insert("metadata.json", serde_json::to_vec(&metadata).unwrap());
    // Put a valid delete ahead of the unresolved ID. Loading delete
    // payloads as each key resolves would already read this file.
    let mut entries = crate::manifest::parse_manifest(&objects["deletes.avro"]).unwrap();
    let mut first = entries[0].clone();
    let data = parquet(vec![(
        "score",
        Some(7),
        Arc::new(Int64Array::from(vec![20])),
    )]);
    first.data_file.equality_ids = Some(vec![7]);
    first.data_file.file_path = format!("{ROOT}/score-delete.parquet");
    first.data_file.file_size_in_bytes = i64::try_from(data.len()).unwrap();
    objects.insert("score-delete.parquet", data);
    entries.insert(0, first);
    let manifest = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[1].manifest_length = i64::try_from(manifest.len()).unwrap();
    list[1].added_files_count = Some(2);
    list[1].added_rows_count = Some(2);
    objects.insert("deletes.avro", manifest);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let result = ReadBinding::new(
        UUID,
        ROOT.into(),
        "site".into(),
        "us-east-1".into(),
        &fixture.endpoint,
        "fixture".into(),
    )
    .unwrap()
    .scan(
        &["ns"],
        "events",
        fixture.client(),
        None,
        Some(&SnapshotSelector::Id { value: PIN }),
        None,
    );
    let err = result
        .and_then(BoundSnapshotPlan::prepare)
        .err()
        .expect("unresolved dropped key admitted");
    let requests = fixture.requests();
    assert!(requests
        .iter()
        .any(|request| request.name == "deletes.avro"));
    assert!(
        requests
            .iter()
            .all(|request| !request.name.ends_with(".parquet")),
        "a delete payload opened before key admission"
    );
    assert_eq!(err.0, PgDatalakeReadStatus::ReadUnsupported);
    assert!(err.1.contains("11"), "{err:?}");
}

#[test]
fn vector_open_requires_an_admitted_puffin_task_before_io() {
    let fixture = SignedFixture::ordinary();
    let plan = fixture.plan(None);
    let before = fixture.requests().len();
    assert_ne!(plan.inventory().delete_tasks.len(), 0);
    assert!(plan.open_delete_vector(0).is_err());
    assert!(plan.open_delete_vector(usize::MAX).is_err());
    assert_eq!(fixture.requests().len(), before);
}

#[test]
fn read_policy_matches_across_direct_and_recorded_builders() {
    use crate::published_reader::run::{RunReadLimits, RunReadOptions};
    use crate::published_reader::{DecodeBatchRows, ReadPreferences};

    let fixture = SignedFixture::ordinary();
    let direct = fixture
        .published_table()
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[7], 1, BYTE_BUDGET),
        )
        .unwrap();
    let recorded = RunReadOptions::from(RunReadLimits {
        max_outstanding_batches: 1,
        max_retained_bytes: BYTE_BUDGET,
        cancellation: ReadCancellation::default(),
    });
    let prefs = ReadPreferences {
        window_growth: Some(ReadWindowGrowth::Bulk),
        range_prefetch_concurrency: Some(99),
        group_gap_bytes: Some(4096),
        whole_group_threshold_bps: Some(3000),
        ..Default::default()
    };
    let rows = DecodeBatchRows::new(8192).unwrap();
    let plan = direct
        .clone()
        .with_read_preferences(prefs)
        .with_group_reads(0, 3000)
        .with_decode_batch_rows(rows);
    let run = recorded
        .with_read_preferences(prefs)
        .with_decode_batch_rows(rows)
        .with_read_preferences(ReadPreferences {
            group_gap_bytes: Some(0),
            ..Default::default()
        });
    let policy = plan.read_policy();
    assert_eq!(run.read_policy(), policy);
    assert_eq!(policy.group_gap_bytes(), 0);
    assert_eq!(policy.decode_batch_rows, rows);
    assert_eq!(policy.range_prefetch_concurrency, 16);
    assert!(policy.coalescing);
    assert!(!direct.read_policy().coalescing);
    assert_eq!(direct.read_policy().range_prefetch_concurrency, 1);
}

#[test]
fn read_task_default_keeps_speculative_io_off() {
    let options = ReadTaskOptions::default();
    let policy = options.preferences.resolve(true);
    assert_eq!(policy.window_growth, ReadWindowGrowth::Off);
    assert_eq!(
        policy.decode_batch_rows,
        crate::parquet::DecodeBatchRows::default()
    );
}

#[test]
fn range_parent_follows_file_tiles_and_rejects_oversize_before_dispatch() {
    use crate::published_reader::RangeAdmission;
    for (slots, bytes) in [(0, 1), (1, 0), (usize::MAX, 1), (1, usize::MAX)] {
        assert!(RangeAdmission::new(slots, bytes).is_none());
    }
    let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::Available);
    let plan = fixture
        .published_table()
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            // The tiles share this batch limit and are read in parallel. It
            // leaves room for all of them, since only range admission is tested.
            VisibleScanRequest::new(PIN, &[7], 16, BYTE_BUDGET),
        )
        .unwrap();
    let limits = ReadTileLimits {
        max_files: NonZeroUsize::MIN,
        ..ReadTileLimits::default()
    };
    let tiny = RangeAdmission::new(1, 1).unwrap();
    let before = fixture.requests().len();
    for tile in plan.clone().with_range_admission(&tiny).tiles(limits) {
        let mut stream = tile.open(ReadCancellation::default()).unwrap();
        assert!(stream.next_batch().is_err());
    }
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(tiny.stats().admitted, 0);
    let parent = RangeAdmission::new(1, 1 << 20).unwrap();
    let plan = plan.with_range_admission(&parent);
    let mut workers = vec![];
    for tile in plan.tiles(limits) {
        workers.push(std::thread::spawn(move || {
            let mut stream = tile.open(ReadCancellation::default()).unwrap();
            let result = stream.next_batch().unwrap().unwrap();
            assert!(stream.next_batch().unwrap().is_none());
            long_column(result.record_batch(), 0)
                .iter()
                .collect::<Vec<_>>()
        }));
    }
    let values: Vec<_> = workers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    assert_eq!(values, [Some(20), Some(20), Some(99), Some(20), None]);
    let s = parent.stats();
    assert_eq!(s.active_requests, 0);
    assert_eq!(s.active_bytes, 0);
    assert_eq!(s.peak_requests, 1);
    assert!(s.peak_bytes > 0 && s.peak_bytes <= 1 << 20);
    assert_eq!(
        s.admitted,
        fixture.requests()[before..]
            .iter()
            .filter(|r| r.range.is_some())
            .count() as u64
    );
}
