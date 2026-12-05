//! A loopback origin for reuse tests: the REST catalog and the object
//! store in one server, recording every request it serves.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tiny_http::{Header, Method, Response, Server};

use crate::catalog::metadata::SnapshotSelector;
use crate::reuse::meter::RequestCounters;
use crate::session::{CatalogClient, S3ClientOptions};

pub(crate) const TABLE: &str = "s3://fixture/table";
pub(crate) const METADATA: &str = "s3://fixture/table/metadata/00000-x.metadata.json";
/// The version another engine commits during a test: current snapshot 43.
pub(crate) const METADATA_V2: &str = "s3://fixture/table/metadata/00001-y.metadata.json";
pub(crate) const DATA: &str = "/fixture/table/data/a.parquet";

pub(crate) type Request = (Method, String, Option<(u64, Option<u64>)>, String);

/// The table route of the single-warehouse origin.
pub(crate) const DEFAULT_ROUTE: &str = "/v1/namespaces/analytics/tables/events";
pub(crate) const DEFAULT_WAREHOUSE: &str = "smoke";
pub(crate) const DEFAULT_KEY: &str = "fixture";

/// config, loadTable, metadata.json, manifest list, manifest.
pub(crate) const WALK: usize = 5;

/// The REST catalog and the object store in one loopback server. Several
/// warehouses can sit behind one endpoint, each with the table-route prefix
/// its config response names. Every request is recorded with the access key
/// that signed it.
pub(crate) struct Origin {
    pub(crate) endpoint: String,
    /// What the catalog's loadTable answers, by table route.
    routes: Arc<Mutex<BTreeMap<String, String>>>,
    /// Each warehouse's table-route prefix.
    prefixes: Arc<BTreeMap<String, String>>,
    pub(crate) objects: Arc<BTreeMap<String, Vec<u8>>>,
    pub(crate) requests: Arc<Mutex<Vec<Request>>>,
}

impl Origin {
    pub(crate) fn start(objects: BTreeMap<String, Vec<u8>>, pointer: &str) -> Self {
        Self::with_warehouses(
            objects,
            BTreeMap::from([(DEFAULT_ROUTE.to_string(), pointer.to_string())]),
            BTreeMap::new(),
        )
    }

    pub(crate) fn with_warehouses(
        objects: BTreeMap<String, Vec<u8>>,
        routes: BTreeMap<String, String>,
        prefixes: BTreeMap<String, String>,
    ) -> Self {
        let server = Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let origin = Self {
            endpoint,
            routes: Arc::new(Mutex::new(routes)),
            prefixes: Arc::new(prefixes),
            objects: Arc::new(objects),
            requests: Arc::new(Mutex::new(Vec::new())),
        };
        let (routes, prefixes, objects, requests) = (
            Arc::clone(&origin.routes),
            Arc::clone(&origin.prefixes),
            Arc::clone(&origin.objects),
            Arc::clone(&origin.requests),
        );
        std::thread::spawn(move || {
            for request in server.incoming_requests() {
                let url = request.url();
                let (path, query) = url.split_once('?').unwrap_or((url, ""));
                let path = path.to_string();
                let byte_range = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Range"))
                    .and_then(|header| {
                        let (start, end) = header
                            .value
                            .as_str()
                            .trim_start_matches("bytes=")
                            .split_once('-')?;
                        Some((start.parse().ok()?, end.parse().ok()))
                    });
                let access_key = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Authorization"))
                    .and_then(|header| {
                        header
                            .value
                            .as_str()
                            .split("Credential=")
                            .nth(1)
                            .and_then(|rest| rest.split('/').next())
                            .map(str::to_string)
                    })
                    .unwrap_or_default();
                requests.lock().unwrap().push((
                    request.method().clone(),
                    path.clone(),
                    byte_range,
                    access_key,
                ));
                let (status, body, content_range): (u16, Vec<u8>, Option<String>) =
                    if path == "/v1/config" {
                        let warehouse = query
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("warehouse="))
                            .unwrap_or_default();
                        let body = match prefixes.get(warehouse) {
                            Some(prefix) => format!(
                                r#"{{"defaults": {{}}, "overrides": {{"prefix": "{prefix}"}}}}"#
                            ),
                            None => r#"{"defaults": {}, "overrides": {}}"#.to_string(),
                        };
                        (200, body.into_bytes(), None)
                    } else if let Some(pointer) = routes.lock().unwrap().get(&path).cloned() {
                        (
                            200,
                            format!(r#"{{"metadata-location": "{pointer}", "config": {{}}}}"#)
                                .into_bytes(),
                            None,
                        )
                    } else if let Some(object) = objects.get(&path) {
                        match byte_range {
                            Some((start, end)) => {
                                let end = end
                                    .unwrap_or(object.len() as u64 - 1)
                                    .min(object.len() as u64 - 1);
                                (
                                    206,
                                    object[start as usize..=end as usize].to_vec(),
                                    Some(format!("bytes {start}-{end}/{}", object.len())),
                                )
                            }
                            None => (200, object.clone(), None),
                        }
                    } else {
                        (404, Vec::new(), None)
                    };
                let mut response = Response::from_data(body).with_status_code(status);
                if let Some(content_range) = content_range {
                    response
                        .add_header(Header::from_bytes("Content-Range", content_range).unwrap());
                }
                let _ = request.respond(response);
            }
        });
        origin
    }

    /// Make the catalog answer a table route with another version: another
    /// engine's commit.
    pub(crate) fn point(&self, route: &str, pointer: &str) {
        self.routes
            .lock()
            .unwrap()
            .insert(route.to_string(), pointer.to_string());
    }

    fn client_in(
        &self,
        warehouse: &str,
        access_key: &str,
        token: &str,
        secret: &str,
    ) -> CatalogClient {
        CatalogClient::new(
            &self.endpoint,
            warehouse,
            token,
            &S3ClientOptions {
                endpoint: Some(self.endpoint.clone()),
                region: Some("us-east-1".into()),
                access_key_id: Some(access_key.into()),
                secret_access_key: Some(secret.into()),
                path_style: true,
            },
        )
        .unwrap()
    }

    /// One scan of `analytics.events` in `warehouse`, through a client of
    /// its own: the snapshot it planned, its tasks and the catalog requests
    /// it issued.
    pub(crate) fn scan_in(
        &self,
        warehouse: &str,
        access_key: &str,
        token: &str,
        secret: &str,
        selector: Option<&SnapshotSelector>,
    ) -> (i64, usize, RequestCounters) {
        crate::reuse::meter::begin_capture();
        let plan = self
            .client_in(warehouse, access_key, token, secret)
            .scan_table(&["analytics"], "events", None, selector)
            .unwrap()
            .0;
        (
            plan.snapshot_id,
            plan.tasks.len(),
            crate::reuse::meter::end_capture(),
        )
    }

    pub(crate) fn scan(
        &self,
        token: &str,
        secret: &str,
        selector: Option<&SnapshotSelector>,
    ) -> (i64, usize, RequestCounters) {
        self.scan_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, token, secret, selector)
    }

    pub(crate) fn mark(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    pub(crate) fn since(&self, mark: usize) -> Vec<Request> {
        self.requests.lock().unwrap()[mark..].to_vec()
    }
}

pub(crate) fn counted(requests: &[Request], path: &str) -> usize {
    requests
        .iter()
        .filter(|(method, seen, _, _)| *method == Method::Get && seen == path)
        .count()
}

pub(crate) fn object_path(uri: &str) -> String {
    format!("/{}", uri.trim_start_matches("s3://"))
}

/// A one-file table at snapshot 42 with an older, empty snapshot 41, and a
/// second metadata version (not pointed at) whose current snapshot is 43.
pub(crate) fn table_objects() -> BTreeMap<String, Vec<u8>> {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;

    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        true,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let mut data = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut data, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let manifest = crate::snapshot_write::build_manifest_bytes(
        &[crate::snapshot_write::NewDataFile {
            file_path: format!("{TABLE}/data/a.parquet"),
            record_count: 3,
            file_size_in_bytes: data.len() as i64,
            ..Default::default()
        }],
        &[],
        42,
        1,
    )
    .unwrap();
    let list =
        crate::snapshot_write::build_manifest_list_bytes(&[crate::manifest::ManifestListEntry {
            manifest_path: format!("{TABLE}/metadata/mn1.avro"),
            manifest_length: manifest.len() as i64,
            partition_spec_id: 0,
            added_snapshot_id: 42,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(3),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            content: Some(0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        }])
        .unwrap();
    let empty = crate::snapshot_write::build_manifest_list_bytes(&[]).unwrap();
    let snapshot = |id: i64, parent: Option<i64>, list: &str| {
        let mut snapshot = serde_json::json!({
            "snapshot-id": id, "timestamp-ms": id,
            "manifest-list": format!("{TABLE}/metadata/{list}"),
            "summary": {"operation": "append"}
        });
        if let Some(parent) = parent {
            snapshot["parent-snapshot-id"] = serde_json::json!(parent);
        }
        snapshot
    };
    let metadata = |current: i64, snapshots: Vec<serde_json::Value>| {
        serde_json::to_vec(&serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": TABLE,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "current-schema-id": 0,
            "snapshots": snapshots,
            "current-snapshot-id": current,
        }))
        .unwrap()
    };
    BTreeMap::from([
        (
            object_path(METADATA),
            metadata(
                42,
                vec![
                    snapshot(41, None, "empty-list.avro"),
                    snapshot(42, Some(41), "mn-list.avro"),
                ],
            ),
        ),
        (
            object_path(METADATA_V2),
            metadata(
                43,
                vec![
                    snapshot(41, None, "empty-list.avro"),
                    snapshot(42, Some(41), "mn-list.avro"),
                    snapshot(43, Some(42), "empty-list.avro"),
                ],
            ),
        ),
        (
            format!("{}/metadata/mn-list.avro", object_path(TABLE)),
            list,
        ),
        (
            format!("{}/metadata/mn1.avro", object_path(TABLE)),
            manifest,
        ),
        (
            format!("{}/metadata/empty-list.avro", object_path(TABLE)),
            empty,
        ),
        (DATA.to_string(), data),
    ])
}
