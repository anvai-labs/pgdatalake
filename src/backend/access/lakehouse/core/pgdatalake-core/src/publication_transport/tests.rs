use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use serde_json::{json, Value};
use tiny_http::{Header, Method, Response, Server};

use super::*;
use crate::catalog::publication::{sha256, PublicationIdentity};
use crate::ffi::{MAX_CHAIN_ENTRIES, MAX_JOB_BYTES};
use crate::publication_worker::{
    prepare_publication_send, CarrierAhead, ClaimState, NativeSendAuthorization,
    PreparedManagedSend, PublicationChain, PublicationDispatchHint, PublicationDispatchMode,
    RetainedAttempt,
};

/// The proposal of a preparation that must not have found a carrier.
fn proposal(prepared: PreparedManagedSend) -> PreparedManagedSend {
    assert!(
        !prepared.carried(),
        "the fixture's carrier is not this claim's"
    );
    prepared
}

/// The request of a preparation that must not have found a carrier.
fn ready(preparation: SendPreparation) -> crate::catalog::commit::PreparedPublication {
    match preparation {
        SendPreparation::Ready(preparation) => preparation,
        SendPreparation::Carried(_)
        | SendPreparation::Refused { .. }
        | SendPreparation::Adopted { .. }
        | SendPreparation::Unwritable { .. } => {
            panic!("the fixture's head is not a carrier of this claim")
        }
    }
}

const ROUTE: &str = "/catalog/v1/enrolled/namespaces/nested%1Forders/tables/events";
const ROOT: &str = "s3://fixture/warehouse/events";
const OBJECT_PATH: &str = "/fixture/warehouse/events/";
const PARENT_PATH: &str = "/fixture/warehouse/events/metadata/parent.avro";

fn target(endpoint: &str) -> PublicationTarget {
    PublicationTarget {
        binding: PublicationBindingIdentity {
            authority_id: Uuid::from_u128(1),
            binding_id: Uuid::from_u128(2),
            incarnation_id: Uuid::from_u128(3),
            binding_generation: 4,
        },
        table_uuid: Uuid::from_u128(5),
        table_root: ROOT.into(),
        schema_id: 7,
        spec_id: 0,
        ref_name: "main".into(),
        catalog_endpoint: format!("{endpoint}/catalog"),
        catalog_prefix: "enrolled".into(),
        namespace: vec!["nested".into(), "orders".into()],
        table_name: "events".into(),
        object_endpoint: endpoint.into(),
        s3_region: "us-east-1".into(),
    }
}

fn publisher(target: PublicationTarget) -> Result<ScopedPublisher, StorageError> {
    publisher_for(target, PublicationPurpose::Send)
}

fn publisher_for(
    target: PublicationTarget,
    purpose: PublicationPurpose,
) -> Result<ScopedPublisher, StorageError> {
    let (bearer, key, token) = match purpose {
        PublicationPurpose::Send => ("catalog-token", "enrolled-key", "send-session"),
        PublicationPurpose::Lookup => ("lookup-token", "lookup-key", "lookup-session"),
    };
    let credentials = PublicationCredentials {
        target: target.clone(),
        purpose,
        expires_at: SystemTime::now() + Duration::from_secs(60),
        catalog_bearer: bearer.into(),
        objects: AwsCredential {
            key_id: key.into(),
            secret_key: "fixture-secret".into(),
            token: Some(token.into()),
        },
    };
    publisher_with_credentials(target, purpose, credentials)
}

fn publisher_with_credentials(
    target: PublicationTarget,
    purpose: PublicationPurpose,
    credentials: PublicationCredentials,
) -> Result<ScopedPublisher, StorageError> {
    ScopedPublisher::new(
        target,
        purpose,
        credentials,
        vec![("id".into(), IcebergType::Long)],
        PublicationLimits {
            captured_bytes: 1024,
            captured_rows: 8,
            manifest_bytes: 64 * 1024,
            manifest_timeout: Duration::from_secs(3),
        },
    )
}

#[test]
fn credential_admission_blocks_wrong_scope_purpose_and_expiry_without_io() {
    let remote = FakeProviders::start();
    let expected = target(&remote.endpoint());
    let credentials = |scope, purpose, expires_at| PublicationCredentials {
        target: scope,
        purpose,
        expires_at,
        catalog_bearer: "fixture-bearer".into(),
        objects: object_store::aws::AwsCredential {
            key_id: "fixture-key".into(),
            secret_key: "fixture-secret".into(),
            token: Some("fixture-session".into()),
        },
    };
    let now = SystemTime::now();
    let future = now + Duration::from_secs(30);
    let mut sibling = target(&remote.endpoint());
    sibling.table_root.push_str("-old");
    for supplied in [
        credentials(sibling, PublicationPurpose::Send, future),
        credentials(
            target(&remote.endpoint()),
            PublicationPurpose::Lookup,
            future,
        ),
        credentials(target(&remote.endpoint()), PublicationPurpose::Send, now),
    ] {
        let result =
            publisher_with_credentials(expected.clone(), PublicationPurpose::Send, supplied);
        assert!(matches!(result, Err(StorageError::ReadDenied(_))));
    }
    let lookup = publisher_with_credentials(
        expected,
        PublicationPurpose::Lookup,
        credentials(
            target(&remote.endpoint()),
            PublicationPurpose::Lookup,
            future,
        ),
    )
    .unwrap();
    assert!(matches!(
        lookup.prepare(&claim(), &[member()]),
        Err(StorageError::ReadDenied(_))
    ));
    let state = remote.state.lock().unwrap();
    assert!(
        state.reads.is_empty()
            && state.posts.is_empty()
            && state.object_reads.is_empty()
            && state.object_writes.is_empty()
    );
}

#[test]
fn expired_credentials_are_refused_at_request_signing() {
    let catalog = PublicationBearer {
        value: "fixture-bearer".into(),
        expires_at: UNIX_EPOCH,
    };
    assert!(catalog.token().is_err());

    let storage = PublicationS3Credentials {
        credential: Arc::new(AwsCredential {
            key_id: "fixture-key".into(),
            secret_key: "fixture-secret".into(),
            token: Some("fixture-token".into()),
        }),
        expires_at: UNIX_EPOCH,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    assert!(runtime
        .block_on(object_store::CredentialProvider::get_credential(&storage))
        .is_err());
    assert_eq!(format!("{storage:?}"), "PublicationS3Credentials");
}

fn claim() -> PublicationClaim {
    let target = target("http://127.0.0.1:1");
    PublicationClaim {
        identity: PublicationIdentity {
            operation_id: Uuid::from_u128(6),
            table_uuid: target.table_uuid,
            input_digest: [3; 32],
        },
        binding: Some(target.binding),
        generation: 9,
        state: ClaimState::Unsent,
        chain: None,
        ledger_id: None,
    }
}

fn member() -> CapturedMember {
    CapturedMember {
        segment_id: 11,
        row_count: 1,
        payload: b"[[20]]".to_vec(),
    }
}

fn acquired_send() -> (PublicationDispatchHint, PublicationClaim) {
    let mut claim = claim();
    // PostgreSQL member digest for segment 11, one row, and payload [[20]].
    claim.identity.input_digest = [
        0xc2, 0x80, 0x8a, 0xc4, 0xad, 0x23, 0x61, 0x15, 0xd6, 0x2c, 0x85, 0xff, 0xd4, 0x83, 0x32,
        0x63, 0xd2, 0x02, 0x0e, 0x97, 0xcf, 0xec, 0x41, 0x77, 0x5b, 0xe6, 0x1b, 0x3e, 0xa6, 0x85,
        0x67, 0xcc,
    ];
    (
        PublicationDispatchHint {
            operation_id: claim.identity.operation_id,
            binding_id: claim.binding.unwrap().binding_id,
            owner_generation: claim.generation,
            mode: PublicationDispatchMode::Send,
        },
        claim,
    )
}

fn loaded() -> Value {
    json!({
        "metadata-location": format!("{ROOT}/metadata/v1.json"),
        "config": {
            "prefix": "untrusted-route",
            "s3.endpoint": "http://169.254.169.254",
            "s3.access-key-id": "untrusted-key",
            "s3.secret-access-key": "untrusted-secret",
        },
        "metadata": {
            "format-version": 2,
            "table-uuid": Uuid::from_u128(5),
            "location": ROOT,
            "last-sequence-number": 1,
            "schemas": [{"type": "struct", "schema-id": 7,
                         "fields": [{"id": 11, "name": "id", "required": true, "type": "long"}]}],
            "current-schema-id": 7,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "current-snapshot-id": 100,
            "refs": {"main": {"type": "branch", "snapshot-id": 100}},
            "snapshots": [{
                "snapshot-id": 100, "sequence-number": 1, "timestamp-ms": 1,
                "manifest-list": format!("{ROOT}/metadata/parent.avro"),
                "schema-id": 7
            }]
        }
    })
}

#[derive(Default)]
struct RemoteState {
    catalog: Value,
    reads: Vec<String>,
    posts: Vec<Value>,
    objects: BTreeMap<String, Vec<u8>>,
    object_reads: Vec<String>,
    object_writes: Vec<String>,
    catalog_redirect: bool,
    object_redirect: bool,
    post_redirect: bool,
    cancel_after_three_puts: Option<Arc<AtomicBool>>,
}

struct FakeProviders {
    server: Arc<Server>,
    state: Arc<Mutex<RemoteState>>,
    worker: Option<std::thread::JoinHandle<()>>,
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name, value).unwrap()
}

type Answer = Response<std::io::Cursor<Vec<u8>>>;

fn redirect() -> Answer {
    Response::from_data(Vec::new())
        .with_status_code(307)
        .with_header(header("Location", "/unexpected-route"))
}

fn empty() -> Answer {
    Response::from_data(Vec::new())
}

/// The catalog takes a commit and loses its reply, unless it redirects.
fn accept_post(state: &mut RemoteState, req: &mut tiny_http::Request) -> Answer {
    let body: Value = serde_json::from_reader(req.as_reader()).unwrap();
    if state.post_redirect {
        state.posts.push(body);
        redirect()
    } else {
        let proposed = body["updates"][0]["snapshot"].clone();
        let snapshot = proposed["snapshot-id"].clone();
        let md = &mut state.catalog["metadata"];
        md["snapshots"].as_array_mut().unwrap().push(proposed);
        md["current-snapshot-id"] = snapshot.clone();
        md["refs"]["main"]["snapshot-id"] = snapshot;
        state.posts.push(body);
        empty().with_status_code(504)
    }
}

/// The store creates an object for the send session, once.
fn store_object(state: &mut RemoteState, req: &mut tiny_http::Request, path: String) -> Answer {
    assert!(req
        .headers()
        .iter()
        .any(|h| h.field.equiv("x-amz-security-token") && h.value.as_str() == "send-session"));
    assert!(req
        .headers()
        .iter()
        .any(|h| h.field.equiv("If-None-Match") && h.value.as_str() == "*"));
    let mut body = Vec::new();
    req.as_reader().read_to_end(&mut body).unwrap();
    assert!(state.objects.insert(path.clone(), body).is_none());
    state.object_writes.push(path);
    if let Some(cancelled) = &state.cancel_after_three_puts {
        if state.object_writes.len() == 3 {
            cancelled.store(true, Ordering::Relaxed);
        }
    }
    empty().with_header(header("ETag", "\"created\""))
}

/// The store serves a range of an object to the session its path belongs to.
fn serve_object(
    state: &mut RemoteState,
    req: &tiny_http::Request,
    path: &str,
    auth: &str,
) -> Answer {
    let (key, token) = if path == PARENT_PATH {
        ("Credential=enrolled-key/", "send-session")
    } else {
        ("Credential=lookup-key/", "lookup-session")
    };
    assert!(auth.contains(key));
    assert!(req
        .headers()
        .iter()
        .any(|h| h.field.equiv("x-amz-security-token") && h.value.as_str() == token));
    state.object_reads.push(path.to_string());
    if state.object_redirect {
        redirect()
    } else {
        assert!(req.headers().iter().any(|h| h.field.equiv("Range")));
        let body = state.objects[path].clone();
        let len = body.len();
        Response::from_data(body)
            .with_status_code(206)
            .with_header(header(
                "Content-Range",
                &format!("bytes 0-{}/{len}", len - 1),
            ))
            .with_header(header("ETag", "\"stored\""))
            .with_header(header("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"))
    }
}

impl FakeProviders {
    fn start() -> Self {
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let state = Arc::new(Mutex::new(RemoteState {
            catalog: loaded(),
            objects: BTreeMap::from([(
                PARENT_PATH.into(),
                crate::snapshot_write::build_manifest_list_bytes(&[]).unwrap(),
            )]),
            ..RemoteState::default()
        }));

        let listener = server.clone();
        let remote = state.clone();
        let worker = std::thread::spawn(move || {
            for mut req in listener.incoming_requests() {
                let mut state = remote.lock().unwrap();
                let path = req.url().to_string();
                let auth = req
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv("Authorization"))
                    .map_or_default(|h| h.value.as_str());
                let response = match (req.method(), path.as_str()) {
                    (&Method::Get, ROUTE) => {
                        assert!(matches!(
                            auth,
                            "Bearer catalog-token" | "Bearer lookup-token"
                        ));
                        state.reads.push(path);
                        if state.catalog_redirect {
                            redirect()
                        } else {
                            Response::from_data(serde_json::to_vec(&state.catalog).unwrap())
                        }
                    }
                    (&Method::Post, ROUTE) => {
                        assert_eq!(auth, "Bearer catalog-token");
                        accept_post(&mut state, &mut req)
                    }
                    (&Method::Put, _) if path.starts_with(OBJECT_PATH) => {
                        assert!(auth.contains("Credential=enrolled-key/"));
                        store_object(&mut state, &mut req, path)
                    }
                    (&Method::Get, _) if path.starts_with(OBJECT_PATH) => {
                        serve_object(&mut state, &req, &path, auth)
                    }
                    _ => {
                        state.reads.push(path);
                        empty().with_status_code(400)
                    }
                };
                req.respond(response).unwrap();
            }
        });
        Self {
            server,
            state,
            worker: Some(worker),
        }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.server.server_addr())
    }
}

impl Drop for FakeProviders {
    fn drop(&mut self) {
        self.server.unblock();
        self.worker.take().unwrap().join().unwrap();
    }
}

#[test]
fn refuses_wrong_claim_and_provider_identity_before_object_io() {
    let remote = FakeProviders::start();
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let mut stale_claim = claim();
    stale_claim.binding.as_mut().unwrap().binding_generation -= 1;
    assert!(matches!(
        publisher.prepare(&stale_claim, &[member()]),
        Err(StorageError::Conflict(_))
    ));
    let mut stale_authority = claim();
    stale_authority.binding.as_mut().unwrap().authority_id = Uuid::from_u128(99);
    assert!(matches!(
        publisher.prepare(&stale_authority, &[member()]),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(remote.state.lock().unwrap().reads.len(), 0);

    let refused = [
        (
            "/metadata-location",
            json!("s3://fixture/warehouse/events-old/metadata/a.json"),
        ),
        (
            "/metadata/location",
            json!("s3://fixture/warehouse/events-old"),
        ),
        ("/metadata/table-uuid", json!(Uuid::from_u128(99))),
        ("/metadata/current-schema-id", json!(99)),
        ("/metadata/default-spec-id", json!(9)),
        ("/metadata/refs/main/snapshot-id", json!(101)),
        (
            "/metadata/snapshots/0/manifest-list",
            json!("s3://fixture/warehouse/events/metadata/../secret"),
        ),
    ];
    for (field, value) in refused {
        {
            let mut state = remote.state.lock().unwrap();
            state.catalog = loaded();
            *state.catalog.pointer_mut(field).unwrap() = value;
        }
        assert!(publisher.prepare(&claim(), &[member()]).is_err(), "{field}");
    }
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, vec![ROUTE; 7]);
    assert!(
        state.posts.is_empty() && state.object_reads.is_empty() && state.object_writes.is_empty()
    );
}

#[test]
fn refuses_reserved_and_invalid_owner_at_prepare() {
    let remote = FakeProviders::start();
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let mut invalid = claim();
    invalid.generation = 0;
    assert!(matches!(
        publisher.prepare(&invalid, &[member()]),
        Err(StorageError::Conflict(_))
    ));

    let mut reserved = claim();
    reserved.state = ClaimState::Reserved(RetainedAttempt {
        expected_parent: Some(100),
        snapshot_id: 101,
        request_digest: [0; 32],
        request_body: None,
    });
    assert!(matches!(
        publisher.prepare(&reserved, &[member()]),
        Err(StorageError::Conflict(_))
    ));
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [] as [String; 0]);
    assert_eq!(state.object_reads, [] as [String; 0]);
    assert_eq!(state.object_writes, [] as [String; 0]);
    assert_eq!(state.posts, [] as [Value; 0]);
}

#[test]
fn preparation_refuses_stale_owner_wrong_scope_oversize_expiry_and_cancellation() {
    let remote = FakeProviders::start();
    let approved_target = target(&remote.endpoint());
    let mut publisher = publisher(approved_target.clone()).unwrap();
    let lookup = publisher_for(approved_target, PublicationPurpose::Lookup).unwrap();
    let cancelled = AtomicBool::new(false);
    let (hint, mut claim) = acquired_send();
    let stale_hint = PublicationDispatchHint {
        owner_generation: hint.owner_generation - 1,
        ..hint
    };
    assert!(
        prepare_publication_send(&publisher, stale_hint, &claim, &[member()], &cancelled).is_err()
    );
    assert!(prepare_publication_send(&lookup, hint, &claim, &[member()], &cancelled).is_err());

    claim.binding.as_mut().unwrap().binding_generation += 1;
    assert!(prepare_publication_send(&publisher, hint, &claim, &[member()], &cancelled).is_err());
    claim.binding.as_mut().unwrap().binding_generation -= 1;

    let mut changed_member = member();
    changed_member.payload = b"[[99]]".to_vec();
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, &[changed_member], &cancelled),
        Err(error) if error.stage == "load_members"
    ));
    let mut over_budget = member();
    over_budget.payload.resize(1025, b' ');
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, &[over_budget], &cancelled),
        Err(error) if error.stage == "load_members" && error.to_string().contains("batch limits")
    ));
    let too_many_members: Vec<_> = (0..=MAX_PUBLICATION_MEMBERS)
        .map(|_| {
            let mut invalid_member = member();
            invalid_member.row_count = 0;
            invalid_member
        })
        .collect();
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, &too_many_members, &cancelled),
        Err(error) if error.stage == "load_members" && error.to_string().contains("batch limits")
    ));
    let member = member();
    cancelled.store(true, Ordering::Relaxed);
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, std::slice::from_ref(&member), &cancelled),
        Err(error) if error.to_string().contains("cancelled")
    ));
    cancelled.store(false, Ordering::Relaxed);
    publisher.expires_at = UNIX_EPOCH;
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, &[member], &cancelled),
        Err(error) if error.to_string().contains("current send credentials")
    ));

    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [] as [String; 0]);
    assert_eq!(state.object_reads, [] as [String; 0]);
    assert_eq!(state.object_writes, [] as [String; 0]);
    assert_eq!(state.posts, [] as [Value; 0]);
}

#[test]
fn the_sent_file_follows_the_write_policy() {
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    // Options, table properties, codec, rows of each group, filter.
    let cases = [
        (
            "{}",
            json!({}),
            Compression::ZSTD(ZstdLevel::default()),
            vec![6000],
            false,
        ),
        (
            "{}",
            json!({"write.parquet.compression-codec": "snappy",
                   "write.parquet.bloom-filter-enabled.column.id": "true"}),
            Compression::SNAPPY,
            vec![6000],
            true,
        ),
        (
            r#"{"parquet_compression":"uncompressed","parquet_row_group_rows":3000,"parquet_bloom_columns":["id"]}"#,
            json!({"write.parquet.compression-codec": "snappy"}),
            Compression::UNCOMPRESSED,
            vec![3000, 3000],
            true,
        ),
    ];
    for (options, properties, codec, groups, filter) in cases {
        let remote = FakeProviders::start();
        remote.state.lock().unwrap().catalog["metadata"]["properties"] = properties;
        let mut publisher = publisher(target(&remote.endpoint()))
            .unwrap()
            .with_write_options(Some(options));
        publisher.limits.captured_rows = 6000;
        publisher.limits.captured_bytes = 1 << 20;
        // Enough distinct, scattered values for a filter to be worth its size.
        let rows: Vec<_> = (1..=6000_i64)
            .map(|i| [i.wrapping_mul(0x5DEE_CE66_D1CE_4E5B)])
            .collect();
        let rows = CapturedMember {
            segment_id: 11,
            row_count: 6000,
            payload: serde_json::to_vec(&rows).unwrap(),
        };
        ready(publisher.prepare(&claim(), &[rows]).unwrap());
        let state = remote.state.lock().unwrap();
        assert_eq!(state.object_writes.len(), 3);
        let file = state
            .object_writes
            .iter()
            .find(|path| path.ends_with(".parquet"))
            .unwrap();
        let file = SerializedFileReader::new(bytes::Bytes::from(state.objects[file].clone()));
        let file = file.unwrap();
        let meta = file.metadata();
        // Our reader takes the filters of files that name our writer.
        assert_eq!(
            meta.file_metadata()
                .created_by()
                .is_some_and(|name| name.starts_with("anvai-io-writer")),
            filter
        );
        // A required Iceberg field is required in the file.
        let field = &meta
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields()[0];
        assert!(!field.is_optional());
        let rows: Vec<_> = meta
            .row_groups()
            .iter()
            .map(RowGroupMetaData::num_rows)
            .collect();
        assert_eq!(rows, groups, "{options}");
        for group in meta.row_groups() {
            let column = group.column(0);
            assert_eq!(
                std::mem::discriminant(&column.compression()),
                std::mem::discriminant(&codec),
                "{options}"
            );
            assert_eq!(column.bloom_filter_offset().is_some(), filter, "{options}");
        }
    }
}

/// Rows in files that no manifest names, or in none, would be marked as
/// published and lost.
#[test]
fn every_captured_row_reaches_a_file_the_snapshot_names() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;

    let remote = FakeProviders::start();
    let columns: Vec<_> = (0..10).map(|i| format!("c{i}")).collect();
    {
        let mut state = remote.state.lock().unwrap();
        let fields: Vec<_> = (0..10)
            .map(|i| json!({"id": i + 1, "name": columns[i], "required": false, "type": "long"}))
            .collect();
        state.catalog["metadata"]["schemas"][0]["fields"] = json!(fields);
    }
    // One row in each group fills the footer, which closes a file early.
    let mut publisher = publisher(target(&remote.endpoint()))
        .unwrap()
        .with_write_options(Some(r#"{"parquet_row_group_rows":1}"#));
    publisher.columns = columns
        .into_iter()
        .map(|name| (name, IcebergType::Long))
        .collect();
    publisher.limits.captured_rows = 8000;
    publisher.limits.captured_bytes = 1 << 20;
    let members: Vec<_> = [0..4000_i64, 4000..8000]
        .into_iter()
        .zip(11..)
        .map(|(ids, segment_id)| CapturedMember {
            segment_id,
            row_count: 4000,
            payload: serde_json::to_vec(&ids.map(|id| vec![id; 10]).collect::<Vec<_>>()).unwrap(),
        })
        .collect();
    ready(publisher.prepare(&claim(), &members).unwrap());

    let state = remote.state.lock().unwrap();
    let object = |path: &str| state.objects[&path.replacen("s3:/", "", 1)].clone();
    let list = state
        .object_writes
        .iter()
        .find_map(|path| crate::manifest::parse_manifest_list(&state.objects[path]).ok())
        .unwrap();
    let mut rows = Vec::new();
    let mut named = 0;
    for manifest in list {
        for entry in crate::manifest::parse_manifest(&object(&manifest.manifest_path)).unwrap() {
            named += 1;
            let bytes = object(&entry.data_file.file_path);
            assert_eq!(
                entry.data_file.file_size_in_bytes,
                i64::try_from(bytes.len()).unwrap()
            );
            let file = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
            let before = rows.len();
            for row in file.get_row_iter(None).unwrap() {
                let row = row.unwrap();
                assert_eq!(row.get_long(0).unwrap(), row.get_long(9).unwrap());
                rows.push(row.get_long(0).unwrap());
            }
            assert_eq!(
                entry.data_file.record_count,
                i64::try_from(rows.len() - before).unwrap()
            );
        }
    }
    assert!(named > 2, "only {named} files: this must split");
    let stored = state
        .object_writes
        .iter()
        .filter(|path| path.ends_with(".parquet"));
    assert_eq!(stored.count(), named);
    rows.sort_unstable();
    assert_eq!(rows, (0..8000).collect::<Vec<_>>());
}

/// The base's manifest list and every manifest it carries must lie in the
/// enrolled table; a base that names another table's is refused before any
/// object is written.
#[test]
fn a_base_naming_manifests_outside_the_enrolled_table_stores_nothing() {
    let refusal = |remote: &FakeProviders| {
        let publisher = publisher(target(&remote.endpoint())).unwrap();
        let refused = match publisher.prepare(&claim(), &[member()]) {
            Err(StorageError::ReadDenied(message)) => message,
            Err(other) => panic!("expected a denied read, got {other:?}"),
            Ok(_) => panic!("a foreign manifest was carried"),
        };
        let state = remote.state.lock().unwrap();
        assert!(state.object_writes.is_empty(), "{:?}", state.object_writes);
        assert_eq!(state.posts, Vec::<Value>::new());
        refused
    };

    let remote = FakeProviders::start();
    remote.state.lock().unwrap().catalog["metadata"]["snapshots"][0]["manifest-list"] =
        json!("s3://another/warehouse/events/metadata/parent.avro");
    assert_eq!(
        refusal(&remote),
        "base manifest list is outside the enrolled table"
    );
    assert_eq!(
        remote.state.lock().unwrap().object_reads,
        Vec::<String>::new()
    );

    let remote = FakeProviders::start();
    let foreign = crate::manifest::ManifestListEntry {
        manifest_path: "s3://another/warehouse/events/metadata/m0.avro".into(),
        manifest_length: 1,
        partition_spec_id: 0,
        added_snapshot_id: 100,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        content: Some(0),
        sequence_number: Some(1),
        min_sequence_number: Some(1),
    };
    remote.state.lock().unwrap().objects.insert(
        PARENT_PATH.into(),
        crate::snapshot_write::build_manifest_list_bytes(&[foreign]).unwrap(),
    );
    assert_eq!(
        refusal(&remote),
        "carried manifest is outside the enrolled table"
    );
    assert_eq!(remote.state.lock().unwrap().object_reads, [PARENT_PATH]);
}

#[test]
fn a_write_policy_that_cannot_be_followed_stores_nothing() {
    let codec = "write.parquet.compression-codec";
    let cases = [
        (None, json!({}), "writer options"),
        (Some(r#"{"parquet_compression":"lzo"}"#), json!({}), codec),
        (Some("{"), json!({}), "invalid writer options"),
        (Some("{}"), json!({codec: "gzip"}), codec),
        (
            Some("{}"),
            json!({"write.parquet.row-group-size-bytes": "many"}),
            "write.parquet.row-group-size-bytes",
        ),
        (
            Some("{}"),
            json!({"encryption.key-id": "key"}),
            "encryption.key-id",
        ),
    ];
    for (options, properties, named) in cases {
        let remote = FakeProviders::start();
        remote.state.lock().unwrap().catalog["metadata"]["properties"] = properties;
        let publisher = publisher(target(&remote.endpoint()))
            .unwrap()
            .with_write_options(options);
        let (hint, claim) = acquired_send();
        let error = prepare_publication_send(
            &publisher,
            hint,
            &claim,
            &[member()],
            &AtomicBool::new(false),
        )
        .err()
        .unwrap();
        assert_eq!(error.stage, "write_policy", "{options:?}");
        assert!(error.to_string().contains(named), "{error}");
        let state = remote.state.lock().unwrap();
        assert!(state.object_writes.is_empty() && state.posts.is_empty());
    }

    // SQL checks the list first; the writer refuses it too.
    let remote = FakeProviders::start();
    let publisher = publisher(target(&remote.endpoint()))
        .unwrap()
        .with_write_options(Some(r#"{"parquet_bloom_columns":["gone"]}"#));
    assert!(publisher.prepare(&claim(), &[member()]).is_err());
    let state = remote.state.lock().unwrap();
    assert_eq!(state.object_writes, [] as [String; 0]);
}

#[test]
fn dropping_owned_preparation_keeps_only_create_only_objects() {
    let remote = FakeProviders::start();
    let (hint, claim) = acquired_send();
    let prepared = {
        let publisher = publisher(target(&remote.endpoint())).unwrap();
        proposal(
            prepare_publication_send(
                &publisher,
                hint,
                &claim,
                &[member()],
                &AtomicBool::new(false),
            )
            .unwrap(),
        )
    };
    // The proposal outlives the transport, and its view is read-only.
    let request = prepared.request();
    let exact = AuthorizedPublication {
        identity: prepared.identity(),
        expected_parent: request.expected_parent(),
        snapshot_id: request.snapshot_id(),
        request_digest: request.request_digest(),
        request_body: request.request_body(),
    };
    assert_eq!(prepared.owner_generation(), hint.owner_generation);
    assert_eq!(prepared.binding(), claim.binding);
    assert_eq!(exact.expected_parent, Some(100));
    assert!(exact.snapshot_id > 0 && exact.snapshot_id != 100);
    assert!((1..=64 * 1024).contains(&exact.request_body.len()));
    assert!(exact.matches_retained_request());
    drop(prepared);

    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [ROUTE]);
    assert_eq!(state.object_reads, [PARENT_PATH]);
    assert_eq!(state.object_writes.len(), 3);
    assert_eq!(state.posts, [] as [Value; 0]);
    assert_eq!(state.catalog["metadata"]["current-snapshot-id"], 100);
}

use crate::ffi::{
    pg_datalake_drop_managed_send, pg_datalake_prepare_managed_send,
    pg_datalake_submit_managed_send, PgDatalakeCredentialBytes, PgDatalakeNativeSendAuthorization,
    PgDatalakeNativeSendCredentials, PgDatalakeNativeSendInputs, PgDatalakeNativeSendMember,
    PgDatalakeNativeSendProposal, PgDatalakeNativeSendStatus,
    PgDatalakePublicationCredentialMaterial,
};

fn credential_span(bytes: &[u8]) -> PgDatalakeCredentialBytes {
    PgDatalakeCredentialBytes {
        data: bytes.as_ptr(),
        len: bytes.len(),
    }
}

/// The job of one native send and the bytes the host passes for it. What
/// the interface's structures point at lives here, on the heap.
struct NativeJob {
    hint: PublicationDispatchHint,
    claim: PublicationClaim,
    target: Value,
    target_bytes: Vec<u8>,
    request: Value,
    request_bytes: Vec<u8>,
    expiry: u64,
}

impl NativeJob {
    fn new(enrolled: &PublicationTarget) -> Self {
        use std::fmt::Write;

        let target = json!({
            "binding": {
                "authority_id": enrolled.binding.authority_id,
                "binding_id": enrolled.binding.binding_id,
                "incarnation_id": enrolled.binding.incarnation_id,
                "binding_generation": enrolled.binding.binding_generation,
            },
            "table_uuid": enrolled.table_uuid,
            "table_root": enrolled.table_root,
            "schema_id": enrolled.schema_id,
            "spec_id": enrolled.spec_id,
            "ref_name": enrolled.ref_name,
            "catalog_endpoint": enrolled.catalog_endpoint,
            "catalog_prefix": enrolled.catalog_prefix,
            "namespace": enrolled.namespace,
            "table_name": enrolled.table_name,
            "object_endpoint": enrolled.object_endpoint,
            "s3_region": enrolled.s3_region,
        });
        let (hint, claim) = acquired_send();
        let mut input_digest = String::with_capacity(64);
        for byte in claim.identity.input_digest {
            write!(input_digest, "{byte:02x}").unwrap();
        }
        let request = json!({
            "target": &target,
            "operation_id": claim.identity.operation_id,
            "owner_generation": claim.generation,
            "input_digest": input_digest,
            "ledger_id": "77",
            "observation": {
                "mode": "send", "operation_id": hint.operation_id, "binding_id": hint.binding_id,
                "owner_generation": hint.owner_generation,
            },
        });
        let request_bytes = serde_json::to_vec(&request).unwrap();
        let target_bytes = serde_json::to_vec(&target).unwrap();
        let expiry = (SystemTime::now() + Duration::from_secs(60))
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        Self {
            hint,
            claim,
            target,
            target_bytes,
            request,
            request_bytes,
            expiry,
        }
    }

    /// Credentials of the enrolled target that outlive the test.
    fn credentials(&self) -> PgDatalakeNativeSendCredentials {
        PgDatalakeNativeSendCredentials {
            target: self.target_bytes.as_ptr(),
            target_len: self.target_bytes.len(),
            material: PgDatalakePublicationCredentialMaterial {
                catalog_token: credential_span(b"catalog-token"),
                access_key: credential_span(b"enrolled-key"),
                secret_key: credential_span(b"fixture-secret"),
                session_token: credential_span(b"send-session"),
                expires_unix_seconds: self.expiry,
            },
        }
    }

    /// The authorization of this job's claim for `snapshot`, with a digest
    /// no proposal has.
    fn authorization(&self, snapshot: i64) -> PgDatalakeNativeSendAuthorization {
        PgDatalakeNativeSendAuthorization {
            operation_id: *self.claim.identity.operation_id.as_bytes(),
            owner_generation: self.claim.generation,
            input_digest: self.claim.identity.input_digest,
            intent_xid: 42,
            parent_is_null: false,
            parent: 100,
            snapshot,
            proposal_digest: [0; 32],
        }
    }
}

/// A job whose credentials, observation, options, members, token, ledger or
/// chain cannot be admitted prepares nothing and reaches no provider. Each
/// change is undone before the next.
fn assert_a_job_that_cannot_be_admitted_does_no_io<H>(
    remote: &FakeProviders,
    job: &NativeJob,
    input: &mut PgDatalakeNativeSendInputs,
    credentials: &mut PgDatalakeNativeSendCredentials,
    prepare: impl Fn(
        &PgDatalakeNativeSendInputs,
        &PgDatalakeNativeSendCredentials,
    ) -> (*mut H, PgDatalakeNativeSendProposal),
) {
    let mut wrong_scope = job.target.clone();
    wrong_scope["table_root"] = json!(format!("{ROOT}-other"));
    let wrong_target = serde_json::to_vec(&wrong_scope).unwrap();
    credentials.target = wrong_target.as_ptr();
    credentials.target_len = wrong_target.len();
    let (handle, view) = prepare(input, credentials);
    assert!(handle.is_null() && view.body.is_null() && view.body_len == 0);
    credentials.target = job.target_bytes.as_ptr();
    credentials.target_len = job.target_bytes.len();

    let mut stale_request = job.request.clone();
    stale_request["observation"]["owner_generation"] = json!(job.hint.owner_generation - 1);
    let stale_request = serde_json::to_vec(&stale_request).unwrap();
    input.request = stale_request.as_ptr();
    input.request_len = stale_request.len();
    assert!(prepare(input, credentials).0.is_null());
    input.request = job.request_bytes.as_ptr();
    input.request_len = job.request_bytes.len();

    let write_options_len = input.write_options_len;
    input.write_options_len = 0;
    assert!(prepare(input, credentials).0.is_null());
    input.write_options_len = write_options_len;

    credentials.material.expires_unix_seconds = 0;
    assert!(prepare(input, credentials).0.is_null());
    credentials.material.expires_unix_seconds = job.expiry;
    let member_count = input.member_count;
    input.member_count = MAX_PUBLICATION_MEMBERS + 1;
    assert!(prepare(input, credentials).0.is_null());
    input.member_count = member_count;
    let oversized_token = [b'x'; 4097];
    let approved_token = credentials.material.catalog_token;
    credentials.material.catalog_token = credential_span(&oversized_token);
    assert!(prepare(input, credentials).0.is_null());
    credentials.material.catalog_token = approved_token;
    for ledger in ["", "0", "042", "-7", "18446744073709551615", "4 2"] {
        let mut malformed = job.request.clone();
        malformed["ledger_id"] = json!(ledger);
        let malformed = serde_json::to_vec(&malformed).unwrap();
        input.request = malformed.as_ptr();
        input.request_len = malformed.len();
        assert!(prepare(input, credentials).0.is_null(), "{ledger:?}");
    }
    input.request = job.request_bytes.as_ptr();
    input.request_len = job.request_bytes.len();
    // The ledger names at most the 512 most recent snapshots its lineage
    // verified; a job naming more is refused. The widest 513 still fit the
    // job's byte bound, so the count is what refuses.
    let mut oversized_chain = job.request.clone();
    oversized_chain["chain"] = json!({
        "verified": vec![i64::MIN; MAX_CHAIN_ENTRIES + 1],
    });
    let oversized_chain = serde_json::to_vec(&oversized_chain).unwrap();
    assert!(oversized_chain.len() <= MAX_JOB_BYTES);
    input.request = oversized_chain.as_ptr();
    input.request_len = oversized_chain.len();
    assert!(prepare(input, credentials).0.is_null());
    input.request = job.request_bytes.as_ptr();
    input.request_len = job.request_bytes.len();
    let state = remote.state.lock().unwrap();
    assert!(state.reads.is_empty() && state.object_reads.is_empty());
    assert!(state.object_writes.is_empty() && state.posts.is_empty());
}

fn assert_nothing_stored_and_forget_the_reads(remote: &FakeProviders) {
    let mut state = remote.state.lock().unwrap();
    assert!(state.object_writes.is_empty() && state.posts.is_empty());
    state.reads.clear();
    state.object_reads.clear();
}

fn assert_the_proposal_is_retained_and_stamped(
    job: &NativeJob,
    view: &PgDatalakeNativeSendProposal,
    exact_body: &[u8],
) {
    let exact = AuthorizedPublication {
        identity: job.claim.identity,
        expected_parent: Some(view.parent),
        snapshot_id: view.snapshot,
        request_digest: view.digest,
        request_body: exact_body,
    };
    assert!(exact.matches_retained_request());
    // The job names its ledger (0.3), so the proposal carries the stamps.
    let body: Value = serde_json::from_slice(exact_body).unwrap();
    let summary = &body["updates"][0]["snapshot"]["summary"];
    assert_eq!(summary["pgdatalake.send-ledger-id"], "77");
    assert_eq!(summary["pgdatalake.send-segment-ids"], "11");
}

/// One preparation read the route and the parent list once, stored a data
/// file, a manifest and a list, and sent nothing.
fn assert_one_uncompressed_file_and_no_post(remote: &FakeProviders) {
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [ROUTE]);
    assert_eq!(state.object_reads, [PARENT_PATH]);
    assert_eq!(state.object_writes.len(), 3);
    let file = state
        .object_writes
        .iter()
        .find(|path| path.ends_with(".parquet"))
        .unwrap();
    let file = parquet::file::reader::SerializedFileReader::new(bytes::Bytes::from(
        state.objects[file].clone(),
    ))
    .unwrap();
    // The options crossed the C interface: zstd is the default.
    assert_eq!(
        parquet::file::reader::FileReader::metadata(&file)
            .row_group(0)
            .column(0)
            .compression(),
        parquet::basic::Compression::UNCOMPRESSED
    );
    assert_eq!(state.posts, [] as [Value; 0]);
    assert_eq!(state.catalog["metadata"]["current-snapshot-id"], 100);
}

fn assert_one_post_moved_main_to(remote: &FakeProviders, snapshot: i64) {
    let state = remote.state.lock().unwrap();
    assert_eq!(state.posts.len(), 1);
    assert_eq!(state.catalog["metadata"]["current-snapshot-id"], snapshot);
}

#[test]
#[allow(unsafe_code)]
fn native_prepare_owner_requires_exact_authorization_and_submits_once() {
    use std::mem::MaybeUninit;

    let remote = FakeProviders::start();
    let job = NativeJob::new(&target(&remote.endpoint()));
    let schema = br#"[{"name":"id","type":"long"}]"#;
    let write_options = br#"{"parquet_compression":"uncompressed"}"#;
    let member = member();
    let ffi_members = [PgDatalakeNativeSendMember {
        segment_id: member.segment_id,
        row_count: member.row_count,
        payload: member.payload.as_ptr(),
        payload_len: member.payload.len(),
    }];
    let mut credentials = job.credentials();
    let mut input = PgDatalakeNativeSendInputs {
        request: job.request_bytes.as_ptr(),
        request_len: job.request_bytes.len(),
        schema: schema.as_ptr(),
        schema_len: schema.len(),
        write_options: write_options.as_ptr(),
        write_options_len: write_options.len(),
        members: ffi_members.as_ptr(),
        member_count: ffi_members.len(),
        credentials: std::ptr::null(),
    };
    let prepare = |input: &PgDatalakeNativeSendInputs,
                   credentials: &PgDatalakeNativeSendCredentials| {
        let input = PgDatalakeNativeSendInputs {
            credentials,
            ..*input
        };
        let mut view = MaybeUninit::<PgDatalakeNativeSendProposal>::uninit();
        let handle =
            unsafe { pg_datalake_prepare_managed_send(&raw const input, view.as_mut_ptr()) };
        (handle, unsafe { view.assume_init() })
    };

    assert_a_job_that_cannot_be_admitted_does_no_io(
        &remote,
        &job,
        &mut input,
        &mut credentials,
        prepare,
    );

    // Options the caller could not build stop a send that needs a file, by name.
    input.write_options = std::ptr::null();
    let (handle, view) = prepare(&input, &credentials);
    input.write_options = write_options.as_ptr();
    assert!(handle.is_null() && view.unwritable && !view.refused && !view.adopted);
    let reason = unsafe { std::ffi::CStr::from_ptr(view.reason.as_ptr()) };
    assert!(reason.to_str().unwrap().contains("writer options"));
    assert_nothing_stored_and_forget_the_reads(&remote);

    let (mut handle, view) = prepare(&input, &credentials);
    assert!(!handle.is_null());
    assert!(!view.parent_is_null && view.parent == 100);
    assert!((1..=64 * 1024).contains(&view.body_len));
    let exact_body = unsafe { std::slice::from_raw_parts(view.body, view.body_len) }.to_vec();
    assert_the_proposal_is_retained_and_stamped(&job, &view, &exact_body);
    unsafe {
        pg_datalake_drop_managed_send(&raw mut handle);
        pg_datalake_drop_managed_send(&raw mut handle);
    }
    assert!(handle.is_null());

    assert_one_uncompressed_file_and_no_post(&remote);

    let (mut mismatched, proposal) = prepare(&input, &credentials);
    assert!(!mismatched.is_null());
    let mut authorization = job.authorization(proposal.snapshot);
    let refused =
        unsafe { pg_datalake_submit_managed_send(&raw mut mismatched, &raw const authorization) };
    assert_eq!(refused, PgDatalakeNativeSendStatus::ManagedSendRefused);
    assert!(mismatched.is_null());
    assert_eq!(remote.state.lock().unwrap().posts, [] as [Value; 0]);

    // Control for the chain bound: the same job with 512 prepares, because
    // none of those snapshots is on main and nothing the ledger verified or
    // its anchor stops the walk.
    let mut bounded_chain = job.request.clone();
    bounded_chain["chain"] = json!({
        "verified": vec![i64::MIN; MAX_CHAIN_ENTRIES],
    });
    let bounded_chain = serde_json::to_vec(&bounded_chain).unwrap();
    input.request = bounded_chain.as_ptr();
    input.request_len = bounded_chain.len();
    let (mut control, _) = prepare(&input, &credentials);
    assert!(!control.is_null());
    unsafe { pg_datalake_drop_managed_send(&raw mut control) };
    input.request = job.request_bytes.as_ptr();
    input.request_len = job.request_bytes.len();

    let (mut owner, exact) = prepare(&input, &credentials);
    assert!(!owner.is_null());
    authorization.snapshot = exact.snapshot;
    authorization.proposal_digest = exact.digest;
    let (sent, replay) = unsafe {
        (
            pg_datalake_submit_managed_send(&raw mut owner, &raw const authorization),
            pg_datalake_submit_managed_send(&raw mut owner, &raw const authorization),
        )
    };
    assert!(owner.is_null());
    assert_eq!(sent, PgDatalakeNativeSendStatus::ManagedSendUnknown);
    assert_eq!(replay, PgDatalakeNativeSendStatus::ManagedSendRefused);
    assert_one_post_moved_main_to(&remote, exact.snapshot);
}

#[test]
fn cancellation_during_last_prepare_put_yields_no_proposal_or_post() {
    let remote = FakeProviders::start();
    let cancelled = Arc::new(AtomicBool::new(false));
    remote.state.lock().unwrap().cancel_after_three_puts = Some(cancelled.clone());
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let (hint, claim) = acquired_send();
    assert!(matches!(
        prepare_publication_send(&publisher, hint, &claim, &[member()], &cancelled),
        Err(error) if error.to_string().contains("cancelled")
    ));
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [ROUTE]);
    assert_eq!(state.object_reads, [PARENT_PATH]);
    assert_eq!(state.object_writes.len(), 3);
    assert_eq!(state.posts, [] as [Value; 0]);
    assert_eq!(state.catalog["metadata"]["current-snapshot-id"], 100);
}

#[test]
fn refuses_route_changes_and_redirects() {
    let remote = FakeProviders::start();
    let mut unsafe_target = target(&remote.endpoint());
    unsafe_target.catalog_prefix = "../different-route".into();
    assert!(publisher(unsafe_target).is_err());
    let mut unsafe_target = target(&remote.endpoint());
    unsafe_target.catalog_endpoint = format!("{}/test/../different-route", remote.endpoint());
    assert!(publisher(unsafe_target).is_err());
    let publisher = publisher(target(&remote.endpoint())).unwrap();

    remote.state.lock().unwrap().catalog_redirect = true;
    assert!(publisher.prepare(&claim(), &[member()]).is_err());
    {
        let mut state = remote.state.lock().unwrap();
        state.catalog_redirect = false;
        state.object_redirect = true;
    }
    assert!(publisher.prepare(&claim(), &[member()]).is_err());
    {
        let mut state = remote.state.lock().unwrap();
        state.object_redirect = false;
        state.post_redirect = true;
        assert_eq!(state.object_writes.len(), 0);
    }
    let prepared = ready(publisher.prepare(&claim(), &[member()]).unwrap());
    assert!(matches!(
        prepared.submit(),
        Err(RestError::CommitStateUnknown(_))
    ));
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, vec![ROUTE; 3]);
    assert_eq!(state.object_reads, vec![PARENT_PATH; 2]);
    assert_eq!(state.posts.len(), 1);
}

#[test]
fn one_pinned_post_and_read_only_exact_recovery() {
    let remote = FakeProviders::start();
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let verifier = publisher_for(target(&remote.endpoint()), PublicationPurpose::Lookup).unwrap();
    let mut claim = claim();
    let prepared = ready(publisher.prepare(&claim, &[member()]).unwrap());
    let body = prepared.request_body().to_vec();
    let snapshot = prepared.snapshot_id();
    assert_eq!(prepared.expected_parent(), Some(100));
    let intent = AuthorizedPublication {
        identity: claim.identity,
        expected_parent: Some(100),
        snapshot_id: snapshot,
        request_digest: sha256(&body),
        request_body: &body,
    };
    claim.state = ClaimState::Reserved(RetainedAttempt {
        expected_parent: intent.expected_parent,
        snapshot_id: intent.snapshot_id,
        request_digest: intent.request_digest,
        request_body: Some(body.clone()),
    });
    assert!(publisher.lookup(&claim, intent).is_err());
    assert_eq!(
        verifier.lookup(&claim, intent).unwrap(),
        PublicationLookup::Unresolved
    );
    assert!(matches!(
        prepared.submit(),
        Err(RestError::CommitStateUnknown(_))
    ));
    {
        let mut state = remote.state.lock().unwrap();
        let md = &mut state.catalog["metadata"];
        let later_snapshot = if snapshot == 102 { 103 } else { 102 };
        md["snapshots"].as_array_mut().unwrap().push(json!({
            "snapshot-id": later_snapshot, "parent-snapshot-id": snapshot,
            "sequence-number": 3, "timestamp-ms": 3, "schema-id": 8,
            "manifest-list": format!("{ROOT}/metadata/later.avro"),
        }));
        let mut later_schema = md["schemas"][0].clone();
        later_schema["schema-id"] = json!(8);
        later_schema["fields"].as_array_mut().unwrap().push(json!({
            "id": 12, "name": "note", "required": false, "type": "string"
        }));
        md["schemas"].as_array_mut().unwrap().push(later_schema);
        md["current-schema-id"] = json!(8);
        md["current-snapshot-id"] = json!(later_snapshot);
        md["refs"]["main"]["snapshot-id"] = json!(later_snapshot);
    }
    assert_eq!(
        verifier.lookup(&claim, intent).unwrap(),
        PublicationLookup::Accepted {
            snapshot_id: snapshot
        }
    );

    let mut stale_claim = claim;
    stale_claim.binding.as_mut().unwrap().binding_generation += 1;
    assert!(verifier.lookup(&stale_claim, intent).is_err());

    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, vec![ROUTE; 3]);
    assert_eq!(state.posts.len(), 1);
    assert_eq!(
        state.posts[0],
        serde_json::from_slice::<Value>(&body).unwrap()
    );
    assert_eq!(state.posts[0]["requirements"][1]["snapshot-id"], 100);
    assert_eq!(state.posts[0]["requirements"][2]["current-schema-id"], 7);
    assert_eq!(state.posts[0]["requirements"][3]["default-spec-id"], 0);
    assert_eq!(state.object_writes.len(), 3);
    let parquet = &state.objects[&state.object_writes[0]];
    assert_eq!(&parquet[..4], b"PAR1");
    assert_eq!(state.object_reads.len(), 2);
    assert_eq!(state.object_reads[0], PARENT_PATH);
    let manifest = state.posts[0]["updates"][0]["snapshot"]["manifest-list"]
        .as_str()
        .unwrap();
    assert_eq!(
        state.object_reads[1],
        format!("/{}", manifest.strip_prefix("s3://").unwrap())
    );
}

/// 04b stage 2: a job that names its ledger stamps every member onto the
/// proposal, with the digests the claim's own inputs give; a job that does
/// not (below 0.3) proposes exactly what it did before.
#[test]
fn a_claim_naming_its_ledger_stamps_each_member_on_the_proposal() {
    use crate::catalog::publication::{
        BoundMemberStamps, LEDGER_ID_KEY, SEND_LEDGER_ID_KEY, SEND_SEGMENT_DIGESTS_KEY,
        SEND_SEGMENT_IDS_KEY,
    };
    let remote = FakeProviders::start();
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let second = CapturedMember {
        segment_id: 12,
        row_count: 2,
        payload: b"[[21],[22]]".to_vec(),
    };
    let members = [member(), second];
    let summary = |claim: &PublicationClaim| -> BTreeMap<String, String> {
        let prepared = ready(publisher.prepare(claim, &members).unwrap());
        let body: Value = serde_json::from_slice(prepared.request_body()).unwrap();
        serde_json::from_value(body["updates"][0]["snapshot"]["summary"].clone()).unwrap()
    };

    let mut stamped = claim();
    stamped.ledger_id = Some("4611686018427387903".into());
    let with = summary(&stamped);
    assert_eq!(with[SEND_LEDGER_ID_KEY], "4611686018427387903");
    assert_eq!(with[SEND_SEGMENT_IDS_KEY], "11,12");
    assert_eq!(
        with[SEND_SEGMENT_DIGESTS_KEY],
        format!(
            "{},{}",
            BoundMemberStamps::member_digest(11, 1, &sha256(b"[[20]]")),
            BoundMemberStamps::member_digest(12, 2, &sha256(b"[[21],[22]]"))
        )
    );
    assert!(!with.contains_key(LEDGER_ID_KEY));

    let without = summary(&claim());
    for key in [
        SEND_LEDGER_ID_KEY,
        SEND_SEGMENT_IDS_KEY,
        SEND_SEGMENT_DIGESTS_KEY,
    ] {
        assert!(!without.contains_key(key), "{key}");
    }
    let mut stripped = with.clone();
    for key in [
        SEND_LEDGER_ID_KEY,
        SEND_SEGMENT_IDS_KEY,
        SEND_SEGMENT_DIGESTS_KEY,
    ] {
        stripped.remove(key);
    }
    assert_eq!(
        stripped.keys().collect::<Vec<_>>(),
        without.keys().collect::<Vec<_>>()
    );
}

/// A stamped claim holds 1 to 256 ascending members; anything else is
/// refused before the catalog is read or an object written.
#[test]
fn a_stamped_claim_beyond_256_members_is_refused_before_any_io() {
    let remote = FakeProviders::start();
    let mut publisher = publisher(target(&remote.endpoint())).unwrap();
    // Room for 257 one-row members, so only the stamp cap can refuse.
    publisher.limits.captured_rows = 4096;
    publisher.limits.captured_bytes = 64 * 1024;
    let mut claim = claim();
    claim.ledger_id = Some("42".into());
    let members = |count: i64| -> Vec<CapturedMember> {
        (1..=count)
            .map(|segment_id| CapturedMember {
                segment_id,
                row_count: 1,
                payload: b"[[1]]".to_vec(),
            })
            .collect()
    };
    let over = members(257);
    assert!(matches!(
        publisher.prepare(&claim, &over),
        Err(StorageError::Conflict(message)) if message.contains("1 to 256")
    ));
    let mut unordered = members(2);
    unordered.reverse();
    assert!(matches!(
        publisher.prepare(&claim, &unordered),
        Err(StorageError::Conflict(message)) if message.contains("1 to 256")
    ));
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [] as [String; 0]);
    assert_eq!(state.object_writes, [] as [String; 0]);
    assert_eq!(state.posts, [] as [Value; 0]);
}

/// Stamp the fixture's head, snapshot 100, as a bound carrier of operation
/// 77, with the true digest of its manifest list.
fn stamp_head(remote: &FakeProviders, digest: &str) {
    let mut state = remote.state.lock().unwrap();
    let manifest_list = hex_digest(sha256(&state.objects[PARENT_PATH]));
    state.catalog["metadata"]["snapshots"][0]["summary"] = json!({
        "operation": "append",
        "pgdatalake.operation-id": Uuid::from_u128(77).to_string(),
        "pgdatalake.input-sha256": digest,
        "pgdatalake.manifest-list-sha256": manifest_list,
    });
}

/// As `stamp_head`, with the carrier's manifest list a copy of the parent's
/// under its own name, which the fake serves to the lookup role.
fn stamp_head_for_lookup(remote: &FakeProviders, digest: &str) {
    let mut state = remote.state.lock().unwrap();
    let list = state.objects[PARENT_PATH].clone();
    let manifest_list = hex_digest(sha256(&list));
    state.objects.insert(CARRIER_PATH.into(), list);
    let head = &mut state.catalog["metadata"]["snapshots"][0];
    head["manifest-list"] = json!(format!("{ROOT}/metadata/carrier.avro"));
    head["summary"] = json!({
        "operation": "append",
        "pgdatalake.operation-id": Uuid::from_u128(77).to_string(),
        "pgdatalake.input-sha256": digest,
        "pgdatalake.manifest-list-sha256": manifest_list,
    });
}

const CARRIER_PATH: &str = "/fixture/warehouse/events/metadata/carrier.avro";

/// 04b, "A lost tail on a bound table": a carrier on main whose input digest
/// is the claim's already holds these members, here under another operation
/// (the tail took the claim). Preparation rebuilds the proposal from it after
/// the one load, writes no object, and makes no POST. The proposal cannot be
/// submitted. The lookup role then confirms it against the catalog and the
/// carrier's manifest list, as it confirms an attempt whose reply was lost.
#[test]
fn a_carrier_holding_the_members_is_recorded_and_confirmed_by_lookup() {
    let remote = FakeProviders::start();
    let (hint, mut claim) = acquired_send();
    stamp_head_for_lookup(&remote, &hex_digest(claim.identity.input_digest));
    claim.chain = Some(PublicationChain::default());
    let publisher = publisher(target(&remote.endpoint()))
        .unwrap()
        // It writes no file, so it needs no writer options.
        .with_write_options(None);
    let carried = prepare_publication_send(
        &publisher,
        hint,
        &claim,
        &[member()],
        &AtomicBool::new(false),
    )
    .unwrap();
    assert!(carried.carried());
    let request = carried.request();
    assert_eq!(
        (request.expected_parent(), request.snapshot_id()),
        (None, 100)
    );
    let intent = AuthorizedPublication {
        identity: carried.identity(),
        expected_parent: request.expected_parent(),
        snapshot_id: request.snapshot_id(),
        request_digest: request.request_digest(),
        request_body: request.request_body(),
    };
    assert!(intent.matches_retained_request());
    {
        let state = remote.state.lock().unwrap();
        assert_eq!(state.reads, [ROUTE]);
        assert_eq!(state.object_reads, [] as [String; 0]);
        assert_eq!(state.object_writes, [] as [String; 0]);
    }

    // The lookup role, with its own credentials, confirms the carrier.
    let verifier = publisher_for(target(&remote.endpoint()), PublicationPurpose::Lookup).unwrap();
    let body = request.request_body().to_vec();
    let digest = request.request_digest();
    let mut reserved = claim;
    reserved.state = ClaimState::Reserved(RetainedAttempt {
        expected_parent: None,
        snapshot_id: 100,
        request_digest: digest,
        request_body: Some(body.clone()),
    });
    let confirmed = verifier
        .lookup(
            &reserved,
            AuthorizedPublication {
                request_body: &body,
                ..intent
            },
        )
        .unwrap();
    assert_eq!(confirmed, PublicationLookup::Accepted { snapshot_id: 100 });

    // It is never submitted.
    let authorization = NativeSendAuthorization {
        operation_id: intent.identity.operation_id,
        owner_generation: carried.owner_generation(),
        input_digest: intent.identity.input_digest,
        parent: None,
        snapshot: 100,
        proposal_digest: digest,
    };
    assert!(carried.into_authorized_request(&authorization).is_none());
    let state = remote.state.lock().unwrap();
    assert_eq!(state.object_reads, [CARRIER_PATH]);
    assert_eq!(state.posts, [] as [Value; 0]);
}

/// A carrier this ledger can neither verify nor attribute refuses the send
/// before any object is written, and the refusal names it.
#[test]
fn a_carrier_this_ledger_cannot_attribute_refuses_before_any_write() {
    let remote = FakeProviders::start();
    let (hint, mut claim) = acquired_send();
    stamp_head(&remote, &"11".repeat(32));
    claim.chain = Some(PublicationChain::default());
    let publisher = publisher(target(&remote.endpoint())).unwrap();
    let failure = prepare_publication_send(
        &publisher,
        hint,
        &claim,
        &[member()],
        &AtomicBool::new(false),
    )
    .expect_err("nothing is known, so the head is judged and refused");
    assert_eq!(failure.stage, "carrier_ahead");
    let ahead = failure
        .source
        .downcast_ref::<CarrierAhead>()
        .expect("the refusal names the carrier");
    assert_eq!(ahead.snapshot, 100);
    let state = remote.state.lock().unwrap();
    assert_eq!(state.reads, [ROUTE]);
    assert_eq!(state.object_reads, [] as [String; 0]);
    assert_eq!(state.object_writes, [] as [String; 0]);
    assert_eq!(state.posts, [] as [Value; 0]);
}

/// In ordinary operation the head is this ledger's own last publication, the
/// anchor of a fresh enrollment, or a carrier another writer left. None
/// refuses: the proposal is prepared exactly as without the walk.
#[test]
fn a_verified_head_the_anchor_or_another_writers_carrier_never_refuses() {
    for (chain, stamped) in [
        (
            PublicationChain {
                anchor: None,
                verified: vec![100],
            },
            true,
        ),
        (
            PublicationChain {
                anchor: Some(100),
                verified: Vec::new(),
            },
            true,
        ),
        (PublicationChain::default(), false),
    ] {
        let remote = FakeProviders::start();
        let (hint, mut claim) = acquired_send();
        if stamped {
            stamp_head(&remote, &"11".repeat(32));
        }
        claim.chain = Some(chain.clone());
        let publisher = publisher(target(&remote.endpoint())).unwrap();
        let prepared = proposal(
            prepare_publication_send(
                &publisher,
                hint,
                &claim,
                &[member()],
                &AtomicBool::new(false),
            )
            .unwrap(),
        );
        assert_eq!(prepared.request().expected_parent(), Some(100));
        let state = remote.state.lock().unwrap();
        assert_eq!(state.reads, [ROUTE]);
        assert_eq!(state.object_writes.len(), 3);
        assert_eq!(state.posts, [] as [Value; 0]);
    }
}

/// main holds 44, whose parent is 43, whose parent is 42. Each snapshot's
/// summary is given per test.
fn chained(summaries: &[Option<Value>; 3]) -> TableMetadata {
    serde_json::from_value(json!({
        "format-version": 2, "table-uuid": Uuid::from_u128(1),
        "location": "s3://w/t", "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "last-sequence-number": 3, "current-snapshot-id": 44,
        "snapshots": (0..3).map(|index| {
            let mut snapshot = json!({
                "snapshot-id": 44 - i64::try_from(index).unwrap(), "timestamp-ms": index, "sequence-number": 3 - index,
                "manifest-list": format!("s3://w/t/metadata/snap-{}.avro", 44 - i64::try_from(index).unwrap()),
            });
            if index < 2 {
                snapshot["parent-snapshot-id"] = json!(43 - i64::try_from(index).unwrap());
            }
            if let Some(summary) = &summaries[index] {
                snapshot["summary"] = summary.clone();
            }
            snapshot
        }).collect::<Vec<_>>()
    }))
    .unwrap()
}

fn bound_carrier(operation: u128, digest: [u8; 32]) -> Value {
    json!({"operation": "append", "pgdatalake.operation-id": Uuid::from_u128(operation).to_string(),
           "pgdatalake.input-sha256": hex_digest(digest), "pgdatalake.manifest-list-sha256": "00"})
}

/// The carrier a walk found, as its snapshot id and parent.
fn carried_at(outcome: CarrierOnMain) -> Option<(i64, Option<i64>)> {
    match outcome {
        CarrierOnMain::Carried(snapshot) => {
            Some((snapshot.snapshot_id, snapshot.parent_snapshot_id))
        }
        _ => None,
    }
}

/// The claim both walks judge carriers for.
fn claimed_identity() -> PublicationIdentity {
    PublicationIdentity {
        operation_id: Uuid::from_u128(6),
        table_uuid: Uuid::from_u128(5),
        input_digest: [3; 32],
    }
}

/// What a ledger knows of its lineage.
fn lineage(anchor: Option<i64>, verified: &[i64]) -> PublicationChain {
    PublicationChain {
        anchor,
        verified: verified.to_vec(),
    }
}

fn assert_another_writers_snapshot_is_passed_over(identity: &PublicationIdentity) {
    // Neither is a snapshot another writer left, even above a lost carrier
    // of this ledger: the walk passes it over and finds the carrier below.
    for other in [json!({"operation": "append"}), json!({})] {
        let unstamped: TableMetadata = serde_json::from_value(json!({
            "format-version": 2, "table-uuid": Uuid::from_u128(1),
            "location": "s3://w/t", "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "last-sequence-number": 3, "current-snapshot-id": 44,
            "snapshots": [
                {"snapshot-id": 44, "timestamp-ms": 0, "sequence-number": 3,
                 "manifest-list": "s3://w/t/metadata/snap-44.avro",
                 "parent-snapshot-id": 43, "summary": other},
                {"snapshot-id": 43, "timestamp-ms": 1, "sequence-number": 2,
                 "manifest-list": "s3://w/t/metadata/snap-43.avro",
                 "parent-snapshot-id": 42, "summary": bound_carrier(6, [3; 32])},
                {"snapshot-id": 42, "timestamp-ms": 2, "sequence-number": 1,
                 "manifest-list": "s3://w/t/metadata/snap-42.avro"}
            ]
        }))
        .unwrap();
        assert_eq!(
            carried_at(carrier_on_main(
                identity,
                &unstamped,
                &lineage(None, &[]),
                None
            )),
            Some((43, Some(42)))
        );
        assert_eq!(
            carrier_on_main(identity, &unstamped, &lineage(None, &[43]), None),
            CarrierOnMain::Clear,
            "a lost carrier this lineage verified ends the walk"
        );
    }
}

fn assert_an_empty_table_is_clear(identity: &PublicationIdentity) {
    // An empty table has nothing to judge.
    let empty: TableMetadata = serde_json::from_value(json!({
        "format-version": 2, "table-uuid": Uuid::from_u128(1),
        "location": "s3://w/t", "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
        "last-sequence-number": 0, "current-snapshot-id": null, "snapshots": []
    }))
    .unwrap();
    assert_eq!(
        carrier_on_main(identity, &empty, &lineage(None, &[]), None),
        CarrierOnMain::Clear
    );
}

/// 04b, "A lost tail on a bound table": the dispatcher's walk starts at the
/// head and stops at the first snapshot verified in this lineage or at the
/// anchor, whichever it meets first. Only a carrier the bound transport
/// stamped is judged; another writer's is passed over.
#[test]
fn the_walk_starts_at_the_head_and_stops_at_what_the_ledger_knows() {
    let identity = claimed_identity();
    let foreign = || bound_carrier(77, [7; 32]);
    let mine = || bound_carrier(6, [3; 32]);
    let chain = lineage;
    let clear = CarrierOnMain::Clear;

    // Nothing is known: a bound carrier at the head is judged.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(foreign()), None, None]),
            &chain(None, &[]),
            None,
        ),
        CarrierOnMain::Refused { snapshot: 44 }
    );
    // The head is this ledger's: clear, whatever lies below it.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(foreign()), Some(foreign()), Some(foreign())]),
            &chain(None, &[44]),
            None,
        ),
        clear
    );
    // So is the anchor of a fresh enrollment.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(foreign()), None, None]),
            &chain(Some(44), &[]),
            None,
        ),
        clear
    );
    // A verified snapshot below a foreign head does not save the head.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(foreign()), None, Some(foreign())]),
            &chain(None, &[42]),
            None,
        ),
        CarrierOnMain::Refused { snapshot: 44 }
    );
    // The lost carrier is the head: adopted, also under a new anchor below it.
    for chain in [chain(None, &[]), chain(Some(43), &[42])] {
        assert_eq!(
            carried_at(carrier_on_main(
                &identity,
                &chained(&[Some(mine()), None, None]),
                &chain,
                None,
            )),
            Some((44, Some(43)))
        );
    }
    // The tail took the claim as well: the carrier names another operation.
    assert_eq!(
        carried_at(carrier_on_main(
            &identity,
            &chained(&[Some(bound_carrier(99, [3; 32])), None, None]),
            &chain(None, &[]),
            None,
        )),
        Some((44, Some(43)))
    );
    // Naming the operation is not evidence: the digest must match.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(bound_carrier(6, [9; 32])), None, None]),
            &chain(None, &[]),
            None,
        ),
        CarrierOnMain::Refused { snapshot: 44 }
    );
    // A legacy carrier is not the bound transport's: passed over, as the
    // send builds on it today.
    let mut legacy = bound_carrier(77, [3; 32]);
    legacy["pgdatalake.ledger-id"] = json!("L");
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(legacy), None, None]),
            &chain(None, &[]),
            None,
        ),
        clear
    );
    assert_another_writers_snapshot_is_passed_over(&identity);
    assert_an_empty_table_is_clear(&identity);
}

fn assert_what_the_ledger_knows_stops_the_walk(
    identity: &PublicationIdentity,
    stamps: &crate::catalog::publication::BoundMemberStamps,
    head: &Value,
) {
    // What the ledger already verified, and its anchor, still stop the walk
    // before any carrier is judged.
    for known in [
        PublicationChain {
            anchor: None,
            verified: vec![44],
        },
        PublicationChain {
            anchor: Some(44),
            verified: vec![],
        },
    ] {
        assert_eq!(
            carrier_on_main(
                identity,
                &chained(&[Some(head.clone()), None, None]),
                &known,
                Some(stamps)
            ),
            CarrierOnMain::Clear
        );
    }
}

/// 04b, "A lost tail on a bound table", stage 3: a carrier this ledger
/// stamped is judged member by member. A member it lists with that member's
/// own digest is already in the lake and is adopted there; one it does not
/// list still has to be sent. A carrier without this ledger's well-formed
/// stamps is refused, as before, because there is nothing to judge it by.
#[test]
fn a_carrier_of_this_ledger_is_judged_member_by_member() {
    use crate::catalog::publication::{
        sha256, BoundMemberStamps, SEND_LEDGER_ID_KEY, SEND_SEGMENT_DIGESTS_KEY,
        SEND_SEGMENT_IDS_KEY,
    };

    let identity = claimed_identity();
    let chain = PublicationChain {
        anchor: None,
        verified: vec![],
    };
    let first = sha256(b"[[20]]");
    let second = sha256(b"[[21],[22]]");
    let stamps = BoundMemberStamps::from_members("42", &[(11, 1, first), (12, 2, second)]).unwrap();
    let d11 = BoundMemberStamps::member_digest(11, 1, &first);
    let d12 = BoundMemberStamps::member_digest(12, 2, &second);
    let zeros = "0".repeat(16);

    // A carrier summary of this ledger, listing the given ids and digests.
    let carrier = |ledger: &str, ids: &str, digests: String| {
        let mut summary = bound_carrier(77, [7; 32]);
        summary[SEND_LEDGER_ID_KEY] = json!(ledger);
        summary[SEND_SEGMENT_IDS_KEY] = json!(ids);
        summary[SEND_SEGMENT_DIGESTS_KEY] = json!(digests);
        summary
    };
    let judge = |head: Value, below: Option<Value>| {
        carrier_on_main(
            &identity,
            &chained(&[Some(head), below, None]),
            &chain,
            Some(&stamps),
        )
    };

    // One of the two members is already in the lake, beside a segment this
    // claim does not name: that member is adopted, the other still goes.
    assert_eq!(
        judge(carrier("42", "11,99", format!("{d11},{zeros}")), None),
        CarrierOnMain::Adopted {
            snapshot: 44,
            carried: vec![11]
        }
    );
    // Both members, under a whole-list digest that is not this claim's: the
    // cut took a member's row, so the claim is smaller than the carrier.
    assert_eq!(
        judge(carrier("42", "11,12", format!("{d11},{d12}")), None),
        CarrierOnMain::Adopted {
            snapshot: 44,
            carried: vec![11, 12]
        }
    );
    // None of this claim's members: the carrier is passed over, and with
    // nothing below it the send proceeds.
    assert_eq!(
        judge(carrier("42", "99,100", format!("{zeros},{zeros}")), None),
        CarrierOnMain::Clear
    );
    // Passing over is not stopping: a carrier below it is still judged.
    assert_eq!(
        judge(
            carrier("42", "99,100", format!("{zeros},{zeros}")),
            Some(carrier("42", "12", d12.clone()))
        ),
        CarrierOnMain::Adopted {
            snapshot: 43,
            carried: vec![12]
        }
    );
    // The right id with the wrong digest is not this member's row.
    assert_eq!(
        judge(carrier("42", "11", zeros.clone()), None),
        CarrierOnMain::Clear
    );
    // Another ledger's carrier, an unstamped one, and malformed lists are
    // refused: none of them can be judged member by member.
    for head in [
        carrier("43", "11", d11.clone()),
        bound_carrier(77, [7; 32]),
        carrier("42", "11,11", format!("{d11},{d11}")),
        carrier("42", "12,11", format!("{d12},{d11}")),
        carrier("42", "11", d11.to_uppercase()),
        carrier("42", "11,12", d11.clone()),
        carrier("42", "011", d11.clone()),
        carrier("0", "11", d11.clone()),
    ] {
        assert_eq!(
            judge(head, None),
            CarrierOnMain::Refused { snapshot: 44 },
            "a carrier that cannot be judged member by member is refused"
        );
    }
    // A job that names no ledger is not judged member by member at all.
    assert_eq!(
        carrier_on_main(
            &identity,
            &chained(&[Some(carrier("42", "11", d11.clone())), None, None]),
            &chain,
            None
        ),
        CarrierOnMain::Refused { snapshot: 44 }
    );
    assert_what_the_ledger_knows_stops_the_walk(&identity, &stamps, &carrier("43", "11", d11));
}
