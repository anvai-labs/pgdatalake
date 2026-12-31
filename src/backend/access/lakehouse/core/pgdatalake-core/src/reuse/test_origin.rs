//! A loopback origin for reuse tests: the REST catalog and the object
//! store in one server, recording every request it serves.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use std::fmt::Write as _;

use tiny_http::{Header, Method, Request, Response, Server};

use crate::catalog::metadata::SnapshotSelector;
use crate::reuse::meter::RequestCounters;
use crate::session::{CatalogClient, S3ClientOptions};
use crate::table_reader::TableReader;

pub(crate) const TABLE: &str = "s3://fixture/table";
pub(crate) const METADATA: &str = "s3://fixture/table/metadata/00000-x.metadata.json";
/// The version another engine commits during a test: current snapshot 43.
pub(crate) const METADATA_V2: &str = "s3://fixture/table/metadata/00001-y.metadata.json";
/// The first data file of the table's manifest.
pub(crate) const DATA: &str = "/fixture/table/data/a1.parquet";
/// The manifest list and the first manifest of snapshot 42.
pub(crate) const LIST: &str = "s3://fixture/table/metadata/mn-list.avro";
pub(crate) const MANIFEST: &str = "s3://fixture/table/metadata/mn1.avro";

/// The table route of the single-warehouse origin.
pub(crate) const DEFAULT_ROUTE: &str = "/v1/namespaces/analytics/tables/events";
pub(crate) const DEFAULT_WAREHOUSE: &str = "smoke";
pub(crate) const DEFAULT_KEY: &str = "fixture";

/// config, loadTable, metadata.json, manifest list, manifest.
pub(crate) const WALK: usize = 5;

/// One request the origin served.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Served {
    pub(crate) method: Method,
    pub(crate) path: String,
    /// The `Range` header: (start, end or None).
    pub(crate) byte_range: Option<(u64, Option<u64>)>,
    /// The access key that signed the request.
    pub(crate) access_key: String,
    pub(crate) if_none_match: Option<String>,
    pub(crate) if_match: Option<String>,
    pub(crate) status: u16,
    /// The `ETag` the answer carried.
    pub(crate) e_tag: Option<String>,
}

impl Served {
    /// Whether this was the validator's one-byte conditional GET.
    pub(crate) fn is_probe(&self) -> bool {
        self.method == Method::Get
            && self.byte_range == Some((0, Some(0)))
            && self.if_none_match.is_some()
            && self.if_match.is_none()
    }

    /// A plain whole-object GET of the store: no range, no condition.
    pub(crate) fn is_whole_get(&self) -> bool {
        self.method == Method::Get
            && !self.path.starts_with("/v1/")
            && self.byte_range.is_none()
            && self.if_none_match.is_none()
            && self.if_match.is_none()
    }
}

/// A scripted answer to an object's next request; the origin otherwise
/// answers as an S3 provider that honors `Range`, `If-None-Match` and
/// `If-Match`.
#[derive(Clone, Debug)]
pub(crate) enum Answer {
    /// As the origin would answer: a placeholder that skips this request.
    Natural,
    /// Hold this response while the server accepts independent requests.
    Hold(std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>),
    /// Pause a specific error response while a second load starts.
    HoldStatus(u16, std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>),
    /// `Hold`, but for up to this time instead of ten seconds.
    HoldFor(
        std::time::Duration,
        std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>,
    ),
    /// Return a normal response plus another header with the same name.
    Additional(&'static str, &'static str),
    /// This status and no body, with the object's `ETag`.
    Status(u16),
    /// 200 with the whole object, whatever the `Range`: a provider that
    /// does not answer a ranged conditional GET as a validator does.
    FullBody,
    /// As the origin would answer, but with this `ETag` (`None`: none).
    Tag(Option<&'static str>),
    /// 200 with this body and the object's `ETag`, whatever the `Range`.
    Body(Vec<u8>),
    /// 206 with this `Content-Range` and body, and the object's `ETag`.
    Partial(&'static str, Vec<u8>),
    /// Correct status, tag, length and range with an altered final byte.
    DamagedRange,
    /// Numerically correct span, encoded with signs forbidden by HTTP.
    SignedRange,
    /// Reply with a valid prefix of an object to an unbounded GET.
    PartialWhole(usize),
}

/// The REST catalog and the object store in one loopback server. Several
/// warehouses can sit behind one endpoint, each with the table-route prefix
/// its config response names. Every request is recorded with the access key
/// that signed it. Objects answer with an `ETag` derived from their content.
pub(crate) struct Origin {
    pub(crate) endpoint: String,
    /// What the catalog's loadTable answers, by table route.
    routes: Arc<Mutex<BTreeMap<String, String>>>,
    /// Each warehouse's table-route prefix.
    prefixes: Arc<Mutex<BTreeMap<String, String>>>,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    scripts: Arc<Mutex<BTreeMap<String, VecDeque<Answer>>>>,
    revoked: Arc<AtomicBool>,
    /// Warehouses whose config response carries storage keys with the
    /// prefix: a catalog that vends credentials.
    vend: Arc<Mutex<BTreeSet<String>>>,
    /// Table routes the catalog answers with an error status: 403 for a
    /// refused grant, 5xx for a catalog in trouble.
    refused: Arc<Mutex<BTreeMap<String, u16>>>,
    pub(crate) requests: Arc<Mutex<Vec<Served>>>,
}

/// The `ETag` of an object's content: strong, and never another content's.
pub(crate) fn etag(bytes: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut hex = String::with_capacity(32);
    for byte in &digest.as_ref()[..16] {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    format!("\"{hex}\"")
}

fn header<'a>(request: &'a Request, name: &'static str) -> Option<&'a str> {
    request
        .headers()
        .iter()
        .find(|header| header.field.equiv(name))
        .map(|header| header.value.as_str())
}

/// The access key that signed a request, or none.
fn signing_key(request: &Request) -> String {
    header(request, "Authorization")
        .and_then(|authorization| {
            authorization
                .split("Credential=")
                .nth(1)
                .and_then(|rest| rest.split('/').next())
                .map(str::to_string)
        })
        .unwrap_or_default()
}

/// How long a scripted answer holds its response, and whom it tells.
fn hold_of(
    answer: Option<&Answer>,
) -> Option<(
    std::time::Duration,
    std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>,
)> {
    match answer {
        Some(Answer::Hold(sender) | Answer::HoldStatus(_, sender)) => {
            Some((std::time::Duration::from_secs(10), sender.clone()))
        }
        Some(Answer::HoldFor(time, sender)) => Some((*time, sender.clone())),
        _ => None,
    }
}

/// The header a scripted answer adds a second time.
fn extra_header(answer: Option<&Answer>) -> Option<(&'static str, &'static str)> {
    match answer {
        Some(Answer::Additional(name, value)) => Some((*name, *value)),
        _ => None,
    }
}

/// The config response of a warehouse: its prefix, and storage keys when
/// the catalog vends them.
fn config_answer(vends: bool, prefix: Option<String>) -> String {
    match (vends, prefix) {
        // storage keys travel with the config: their life is
        // the server's to end, and no client can tell when
        (true, Some(prefix)) => format!(
            r#"{{"defaults": {{}}, "overrides": {{ "prefix": "{prefix}", "s3.access-key-id": "vended", "s3.secret-access-key": "vended" }}}}"#
        ),
        (true, None) => r#"{"defaults": {}, "overrides": { "s3.access-key-id": "vended", "s3.secret-access-key": "vended" }}"#
            .to_string(),
        (false, Some(prefix)) => {
            format!(
                r#"{{"defaults": {{}}, "overrides": {{"prefix": "{prefix}"}}}}"#
            )
        }
        (false, None) => r#"{"defaults": {}, "overrides": {}}"#.to_string(),
    }
}

/// Answers a request with a status, body, `Content-Range` and `ETag`, at
/// once or when its hold is released.
fn respond(
    request: Request,
    (status, body, content_range, e_tag): (u16, Vec<u8>, Option<String>, Option<String>),
    extra: Option<(&'static str, &'static str)>,
    hold: Option<(
        std::time::Duration,
        std::sync::mpsc::Sender<std::sync::mpsc::Sender<()>>,
    )>,
) {
    let mut response = Response::from_data(body).with_status_code(status);
    if let Some(content_range) = content_range {
        response.add_header(Header::from_bytes("Content-Range", content_range).unwrap());
    }
    if let Some(e_tag) = e_tag {
        response.add_header(Header::from_bytes("ETag", e_tag).unwrap());
    }
    if let Some((name, value)) = extra {
        response.add_header(Header::from_bytes(name, value).unwrap());
    }
    if let Some((time, sender)) = hold {
        std::thread::spawn(move || {
            let (release, wait) = std::sync::mpsc::channel();
            let _ = sender.send(release);
            let _ = wait.recv_timeout(time);
            let _ = request.respond(response);
        });
    } else {
        let _ = request.respond(response);
    }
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
            prefixes: Arc::new(Mutex::new(prefixes)),
            objects: Arc::new(Mutex::new(objects)),
            scripts: Arc::new(Mutex::new(BTreeMap::new())),
            revoked: Arc::new(AtomicBool::new(false)),
            vend: Arc::new(Mutex::new(BTreeSet::new())),
            refused: Arc::new(Mutex::new(BTreeMap::new())),
            requests: Arc::new(Mutex::new(Vec::new())),
        };
        let (routes, prefixes, objects, scripts, revoked, vend, refused, requests) = (
            Arc::clone(&origin.routes),
            Arc::clone(&origin.prefixes),
            Arc::clone(&origin.objects),
            Arc::clone(&origin.scripts),
            Arc::clone(&origin.revoked),
            Arc::clone(&origin.vend),
            Arc::clone(&origin.refused),
            Arc::clone(&origin.requests),
        );
        std::thread::spawn(move || {
            for request in server.incoming_requests() {
                let url = request.url();
                let (path, query) = url.split_once('?').unwrap_or((url, ""));
                let path = path.to_string();
                let byte_range = header(&request, "Range").and_then(|value| {
                    let (start, end) = value.trim_start_matches("bytes=").split_once('-')?;
                    Some((start.parse().ok()?, end.parse().ok()))
                });
                let access_key = signing_key(&request);
                let if_none_match = header(&request, "If-None-Match").map(str::to_string);
                let if_match = header(&request, "If-Match").map(str::to_string);
                let answer = scripts
                    .lock()
                    .unwrap()
                    .get_mut(&path)
                    .and_then(VecDeque::pop_front);
                let hold = hold_of(answer.as_ref());
                let extra = extra_header(answer.as_ref());
                let (status, body, content_range, e_tag): (
                    u16,
                    Vec<u8>,
                    Option<String>,
                    Option<String>,
                ) = if let (true, Some(Answer::Status(status))) =
                    (path.starts_with("/v1/"), &answer)
                {
                    // a scripted catalog failure
                    (*status, Vec::new(), None, None)
                } else if let (true, Some(Answer::Body(body))) = (path.starts_with("/v1/"), &answer)
                {
                    // a scripted catalog answer
                    (200, body.clone(), None, None)
                } else if path == "/v1/config" {
                    let warehouse = query
                        .split('&')
                        .find_map(|pair| pair.strip_prefix("warehouse="))
                        .unwrap_or_default();
                    let prefix = prefixes.lock().unwrap().get(warehouse).cloned();
                    let body = config_answer(vend.lock().unwrap().contains(warehouse), prefix);
                    (200, body.into_bytes(), None, None)
                } else if let Some(status) = refused.lock().unwrap().get(&path).copied() {
                    (status, Vec::new(), None, None)
                } else if let Some(pointer) = routes.lock().unwrap().get(&path).cloned() {
                    (
                        200,
                        format!(r#"{{"metadata-location": "{pointer}", "config": {{}}}}"#)
                            .into_bytes(),
                        None,
                        None,
                    )
                } else if let Some(object) = objects.lock().unwrap().get(&path).cloned() {
                    serve_object(
                        &object,
                        byte_range,
                        if_none_match.as_deref(),
                        if_match.as_deref(),
                        revoked.load(Ordering::SeqCst),
                        answer,
                    )
                } else {
                    (404, Vec::new(), None, None)
                };
                requests.lock().unwrap().push(Served {
                    method: request.method().clone(),
                    path,
                    byte_range,
                    access_key,
                    if_none_match,
                    if_match,
                    status,
                    e_tag: e_tag.clone(),
                });
                respond(request, (status, body, content_range, e_tag), extra, hold);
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

    /// The catalog answers `warehouse`'s config with storage keys: a
    /// catalog that vends credentials.
    pub(crate) fn vend(&self, warehouse: &str) {
        self.vend.lock().unwrap().insert(warehouse.to_string());
    }

    /// The catalog refuses the table route with 403, as a revoked grant.
    pub(crate) fn refuse(&self, route: &str) {
        self.fail(route, 403);
    }

    /// The catalog answers the table route with `status`.
    pub(crate) fn fail(&self, route: &str, status: u16) {
        self.refused
            .lock()
            .unwrap()
            .insert(route.to_string(), status);
    }

    /// The catalog answers the table route again.
    pub(crate) fn admit(&self, route: &str) {
        self.refused.lock().unwrap().remove(route);
    }

    /// Make the catalog name another table-route prefix for `warehouse`, or
    /// none: a warehouse recreated or renamed behind one endpoint.
    pub(crate) fn set_prefix(&self, warehouse: &str, prefix: Option<&str>) {
        let mut prefixes = self.prefixes.lock().unwrap();
        match prefix {
            Some(prefix) => prefixes.insert(warehouse.to_string(), prefix.to_string()),
            None => prefixes.remove(warehouse),
        };
    }

    /// The catalog stops answering a table route: the table is gone (404).
    pub(crate) fn drop_route(&self, route: &str) {
        self.routes.lock().unwrap().remove(route);
    }

    /// One statistics-head walk of `analytics.<table>`, as a planner makes
    /// it (module 06d), through a client of its own, with the catalog
    /// requests it issued; `None` when the walk fails. It may store in the
    /// process-wide statistics memo, so it waits for the tests that count
    /// what the memo holds.
    pub(crate) fn stats_named(
        &self,
        token: &str,
        secret: &str,
        table: &str,
    ) -> Option<RequestCounters> {
        let _serial = crate::stats_head::test_serial();
        crate::reuse::meter::begin_capture();
        let walked = self
            .host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, token, secret)
            .stats_head(&["analytics"], table, None, [7; 32]);
        let counters = crate::reuse::meter::end_capture();
        walked.ok().map(|_| counters)
    }

    /// One scan of `analytics.<table>`, through a client of its own, with
    /// the catalog requests it issued; `None` when the walk fails.
    pub(crate) fn scan_named(
        &self,
        token: &str,
        secret: &str,
        table: &str,
    ) -> Option<(i64, usize, RequestCounters)> {
        crate::reuse::meter::begin_capture();
        let walked = self
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, token, secret)
            .scan_table(&["analytics"], table, None, None)
            .map(|(plan, _, _)| (plan.snapshot_id, plan.tasks.len()));
        let counters = crate::reuse::meter::end_capture();
        walked
            .ok()
            .map(|(snapshot, tasks)| (snapshot, tasks, counters))
    }

    /// Replace an object in place, under the name it had: what Iceberg
    /// forbids and a provider does not.
    pub(crate) fn replace(&self, path: &str, bytes: Vec<u8>) {
        self.objects.lock().unwrap().insert(path.to_string(), bytes);
    }

    /// Remove an object.
    pub(crate) fn remove(&self, path: &str) {
        self.objects.lock().unwrap().remove(path);
    }

    pub(crate) fn object(&self, path: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(path).cloned()
    }

    /// Answer the next request for `path` with `answer`, then as usual.
    pub(crate) fn script(&self, path: &str, answer: Answer) {
        self.scripts
            .lock()
            .unwrap()
            .entry(path.to_string())
            .or_default()
            .push_back(answer);
    }

    /// Whether the provider refuses every object read, credentials
    /// unchanged: revoked access.
    pub(crate) fn revoke(&self, revoked: bool) {
        self.revoked.store(revoked, Ordering::SeqCst);
    }

    /// The storage options a client of this origin is made with.
    fn options(&self, access_key: &str, secret: &str) -> S3ClientOptions {
        S3ClientOptions {
            endpoint: Some(self.endpoint.clone()),
            region: Some("us-east-1".into()),
            access_key_id: Some(access_key.into()),
            secret_access_key: Some(secret.into()),
            path_style: true,
        }
    }

    pub(crate) fn client_in(
        &self,
        warehouse: &str,
        access_key: &str,
        token: &str,
        secret: &str,
    ) -> TableReader {
        let s3 = self.options(access_key, secret);
        TableReader::new(&self.endpoint, warehouse, token, &s3).unwrap()
    }

    /// The host's client, for its writes and its statistics.
    pub(crate) fn host_client_in(
        &self,
        warehouse: &str,
        access_key: &str,
        token: &str,
        secret: &str,
    ) -> CatalogClient {
        let s3 = self.options(access_key, secret);
        CatalogClient::new(&self.endpoint, warehouse, token, &s3).unwrap()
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

    /// One scan as `scan_in`, keeping the error when the walk fails.
    pub(crate) fn try_scan_in(
        &self,
        access_key: &str,
        secret: &str,
    ) -> Result<(i64, usize), crate::storage::StorageError> {
        self.client_in(DEFAULT_WAREHOUSE, access_key, "", secret)
            .scan_table(&["analytics"], "events", None, None)
            .map(|(plan, _, _)| (plan.snapshot_id, plan.tasks.len()))
    }

    pub(crate) fn mark(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    pub(crate) fn since(&self, mark: usize) -> Vec<Served> {
        self.requests.lock().unwrap()[mark..].to_vec()
    }
}

/// How an S3 provider that is a validator answers one object request.
fn serve_object(
    object: &[u8],
    byte_range: Option<(u64, Option<u64>)>,
    if_none_match: Option<&str>,
    if_match: Option<&str>,
    revoked: bool,
    answer: Option<Answer>,
) -> (u16, Vec<u8>, Option<String>, Option<String>) {
    let e_tag = etag(object);
    if let Some(answer) = answer {
        return match answer {
            // held or not, a condition that holds is answered as such
            Answer::Natural | Answer::Hold(_) | Answer::HoldFor(..)
                if !revoked && if_none_match.is_some_and(|tag| tag == e_tag) =>
            {
                (304, Vec::new(), None, Some(e_tag))
            }
            Answer::Natural | Answer::Hold(_) | Answer::HoldFor(..) | Answer::Additional(..) => {
                ranged(object, byte_range, Some(e_tag))
            }
            Answer::Status(status) | Answer::HoldStatus(status, _) => {
                (status, Vec::new(), None, Some(e_tag))
            }
            Answer::FullBody => (200, object.to_vec(), None, Some(e_tag)),
            Answer::Tag(None) => ranged(object, byte_range, None),
            Answer::Tag(Some(tag)) => ranged(object, byte_range, Some(tag.to_string())),
            Answer::Body(body) => (200, body, None, Some(e_tag)),
            Answer::PartialWhole(take) => {
                ranged(object, Some((0, Some(take as u64 - 1))), Some(e_tag))
            }
            Answer::DamagedRange => {
                let mut response = ranged(object, byte_range, Some(e_tag));
                *response.1.last_mut().expect("expected a nonempty range") ^= 1;
                response
            }
            Answer::SignedRange => {
                let mut response = ranged(object, byte_range, Some(e_tag));
                let (start, Some(end)) = byte_range.unwrap() else {
                    unreachable!()
                };
                response.2 = Some(format!("bytes +{start}-+{end}/+{}", object.len()));
                response
            }
            Answer::Partial(content_range, body) => {
                (206, body, Some(content_range.to_string()), Some(e_tag))
            }
        };
    }
    if revoked {
        return (403, Vec::new(), None, Some(e_tag));
    }
    if if_match.is_some_and(|tag| tag != e_tag) {
        return (412, Vec::new(), None, Some(e_tag));
    }
    // HTTP evaluates the precondition before the range: a matching
    // `If-None-Match` is 304 for the object, ranged or not.
    if if_none_match.is_some_and(|tag| tag == e_tag) {
        return (304, Vec::new(), None, Some(e_tag));
    }
    ranged(object, byte_range, Some(e_tag))
}

fn ranged(
    object: &[u8],
    byte_range: Option<(u64, Option<u64>)>,
    e_tag: Option<String>,
) -> (u16, Vec<u8>, Option<String>, Option<String>) {
    match byte_range {
        Some((start, end)) => {
            let last = object.len() as u64 - 1;
            if start > last {
                return (416, Vec::new(), None, e_tag);
            }
            let end = end.unwrap_or(last).min(last);
            (
                206,
                object[usize::try_from(start).unwrap()..=usize::try_from(end).unwrap()].to_vec(),
                Some(format!("bytes {start}-{end}/{}", object.len())),
                e_tag,
            )
        }
        None => (200, object.to_vec(), None, e_tag),
    }
}

pub(crate) fn counted(requests: &[Served], path: &str) -> usize {
    requests
        .iter()
        .filter(|served| served.method == Method::Get && served.path == path)
        .count()
}

pub(crate) fn object_path(uri: &str) -> String {
    format!("/{}", uri.trim_start_matches("s3://"))
}

/// A one-file table at snapshot 42 with an older, empty snapshot 41, and a
/// second metadata version (not pointed at) whose current snapshot is 43.
pub(crate) fn table_objects() -> BTreeMap<String, Vec<u8>> {
    table_objects_with(1)
}

/// A Parquet file of one `id` column holding 1, 2 and 3.
fn three_row_file() -> Vec<u8> {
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
    data
}

/// One snapshot of the fixture table, with the manifest list it names.
fn snapshot(id: i64, parent: Option<i64>, list: &str) -> serde_json::Value {
    let mut snapshot = serde_json::json!({
        "snapshot-id": id, "timestamp-ms": id,
        "manifest-list": format!("{TABLE}/metadata/{list}"),
        "summary": {"operation": "append"}
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = serde_json::json!(parent);
    }
    snapshot
}

/// A metadata version of the fixture table.
fn metadata(current: i64, snapshots: &[serde_json::Value]) -> Vec<u8> {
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
}

/// `table_objects`, with `manifests` manifests at snapshot 42, each naming
/// one data file of three rows.
pub(crate) fn table_objects_with(manifests: usize) -> BTreeMap<String, Vec<u8>> {
    let data = three_row_file();

    let mut objects = BTreeMap::new();
    let mut entries = Vec::new();
    for number in 1..=manifests {
        let manifest = crate::manifest::encode::build_manifest_bytes(
            &[crate::manifest::encode::NewDataFile {
                file_path: format!("{TABLE}/data/a{number}.parquet"),
                record_count: 3,
                file_size_in_bytes: i64::try_from(data.len()).unwrap(),
                ..Default::default()
            }],
            &[],
            42,
            i64::try_from(number).unwrap(),
        )
        .unwrap();
        entries.push(crate::manifest::ManifestListEntry {
            manifest_path: format!("{TABLE}/metadata/mn{number}.avro"),
            manifest_length: i64::try_from(manifest.len()).unwrap(),
            partition_spec_id: 0,
            added_snapshot_id: 42,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(3),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            content: Some(0),
            sequence_number: Some(i64::try_from(number).unwrap()),
            min_sequence_number: Some(i64::try_from(number).unwrap()),
        });
        objects.insert(
            format!("{}/metadata/mn{number}.avro", object_path(TABLE)),
            manifest,
        );
        objects.insert(
            format!("{TABLE}/data/a{number}.parquet").replace("s3://", "/"),
            data.clone(),
        );
    }
    let list = crate::manifest::encode::build_manifest_list_bytes(&entries).unwrap();
    let empty = crate::manifest::encode::build_manifest_list_bytes(&[]).unwrap();
    objects.insert(
        object_path(METADATA),
        metadata(
            42,
            &[
                snapshot(41, None, "empty-list.avro"),
                snapshot(42, Some(41), "mn-list.avro"),
            ],
        ),
    );
    objects.insert(
        object_path(METADATA_V2),
        metadata(
            43,
            &[
                snapshot(41, None, "empty-list.avro"),
                snapshot(42, Some(41), "mn-list.avro"),
                snapshot(43, Some(42), "empty-list.avro"),
            ],
        ),
    );
    objects.insert(object_path(LIST), list);
    objects.insert(
        format!("{}/metadata/empty-list.avro", object_path(TABLE)),
        empty,
    );
    objects
}
