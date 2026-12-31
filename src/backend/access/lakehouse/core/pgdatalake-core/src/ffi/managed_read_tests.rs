use super::*;
use serde_json::json;
use std::time::Duration;
use tiny_http::{Header, Response, Server};

const UUID: &CStr = c"2a830328-da37-4b0b-a867-78912e62c620";
const ROOT: &CStr = c"s3://warehouse/ns/events";
const ANCHOR: i64 = 9_007_199_254_740_993;
const HEAD: i64 = ANCHOR + 1;
const SIBLING: i64 = ANCHOR + 2;

#[derive(Clone, Copy)]
enum Case {
    Good,
    StableV2,
    MappedV2,
    MissingSchema,
    ChangedSchema,
    ChangedCurrentSchema,
    EvolvedSchema,
    MissingSchemaDefinition,
    MissingSchemaId,
    MissingSpecFields,
    DuplicateSchema,
    SiblingPin,
    Partitioned,
    EvolvedSpec,
    DuplicateSpec,
    AbsentDefaultSpec,
    UnknownPartitionSource,
    UnqualifiedTransform,
    WrongSpec,
    MissingSpec,
    Advanced,
    Drop,
}

/// The metadata behind the fixture's pointer: three snapshots, with the
/// schemas and the schema ids the case asks for.
fn pinned_metadata(case: Case, root: &str) -> serde_json::Value {
    let selected_schema = match case {
        Case::MissingSchema => None,
        Case::ChangedSchema => Some(2),
        _ => Some(3),
    };
    let mut schemas = vec![json!({"type": "struct", "schema-id": 3, "fields": [
        {"id": 1, "name": "id", "required": true, "type": "long"}
    ]})];
    if matches!(
        case,
        Case::ChangedSchema | Case::ChangedCurrentSchema | Case::EvolvedSchema
    ) {
        schemas.push(json!({"type": "struct", "schema-id": 2, "fields": [
            {"id": 1, "name": "old_id", "required": true, "type": "long"}
        ]}));
    }
    if matches!(case, Case::DuplicateSchema) {
        schemas.push(json!({"type": "struct", "schema-id": 3, "fields": []}));
    }
    if matches!(case, Case::MissingSchemaDefinition) {
        schemas.remove(0);
    }
    let current_schema = if matches!(case, Case::ChangedCurrentSchema) {
        2
    } else {
        3
    };
    json!({
        "format-version": 2,
        "table-uuid": UUID.to_str().unwrap(),
        "location": root,
        "schemas": schemas,
        "current-schema-id": current_schema,
        "current-snapshot-id": HEAD,
        "refs": {"main": {"type": "branch", "snapshot-id": HEAD}},
        "snapshots": [
            {"snapshot-id": ANCHOR, "schema-id": selected_schema, "timestamp-ms": 1,
             "sequence-number": 1, "manifest-list": format!("{root}/metadata/retained.avro")},
            {"snapshot-id": HEAD, "schema-id": 3, "timestamp-ms": 2,
             "sequence-number": 2, "manifest-list": format!("{root}/metadata/current.avro"),
             "parent-snapshot-id": ANCHOR, "summary": {"operation":"append"}},
            {"snapshot-id": SIBLING, "schema-id": 3, "timestamp-ms": 3,
             "sequence-number": 2, "manifest-list": format!("{root}/metadata/sibling.avro")}
        ]
    })
}

/// Give the metadata the default partition spec of the case and format.
fn set_partition_specs(metadata: &mut serde_json::Value, case: Case, v3: bool) {
    if matches!(case, Case::StableV2 | Case::MappedV2) {
        metadata["default-spec-id"] = json!(7);
        metadata["partition-specs"] = json!([{"spec-id":7, "fields":[]}]);
        if matches!(case, Case::MappedV2) {
            metadata["properties"] = json!({"schema.name-mapping.default":"[]"});
        }
    }
    if v3 {
        metadata["format-version"] = json!(3);
        if !matches!(case, Case::Advanced) {
            metadata["current-snapshot-id"] = json!(ANCHOR);
            metadata["refs"]["main"]["snapshot-id"] = json!(ANCHOR);
        }
        let fields = if matches!(
            case,
            Case::Partitioned
                | Case::EvolvedSpec
                | Case::UnknownPartitionSource
                | Case::UnqualifiedTransform
        ) {
            json!([{"field-id": 1000, "source-id": 1, "name": "id", "transform": "identity"}])
        } else {
            json!([])
        };
        if !matches!(case, Case::MissingSpec) {
            let spec = if matches!(case, Case::WrongSpec) {
                8
            } else {
                7
            };
            metadata["default-spec-id"] = json!(spec);
            metadata["partition-specs"] = json!([{"spec-id": spec, "fields": fields}]);
        }
    }
}

/// Change the metadata in the one way the case names, if it names one.
fn apply_case_to_metadata(metadata: &mut serde_json::Value, case: Case) {
    match case {
        Case::EvolvedSpec | Case::DuplicateSpec => {
            let historical = if matches!(case, Case::DuplicateSpec) {
                7
            } else {
                0
            };
            metadata["partition-specs"]
                .as_array_mut()
                .unwrap()
                .push(json!({"spec-id": historical, "fields": []}));
        }
        Case::AbsentDefaultSpec => metadata["partition-specs"][0]["spec-id"] = json!(0),
        Case::UnknownPartitionSource => {
            metadata["partition-specs"][0]["fields"][0]["source-id"] = json!(99);
        }
        Case::UnqualifiedTransform => {
            metadata["partition-specs"][0]["fields"][0]["transform"] = json!("bucket[16]");
        }
        Case::MissingSchemaId => {
            metadata["schemas"][0]
                .as_object_mut()
                .unwrap()
                .remove("schema-id");
            metadata["current-schema-id"] = json!(0);
            metadata["snapshots"][0]["schema-id"] = json!(0);
        }
        Case::MissingSpecFields => {
            metadata["partition-specs"][0]
                .as_object_mut()
                .unwrap()
                .remove("fields");
        }
        _ => {}
    }
}

fn provider(case: Case, v3: bool) -> (CString, std::thread::JoinHandle<()>) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint =
        CString::new(format!("http://{}", server.server_addr().to_ip().unwrap())).unwrap();
    let worker = std::thread::spawn(move || {
        let recv = || {
            server
                .recv_timeout(Duration::from_secs(3))
                .unwrap()
                .unwrap()
        };
        let header = |name: &str, value: &str| Header::from_bytes(name, value).unwrap();
        let catalog = recv();
        assert_eq!(catalog.url(), "/v1/enrolled/namespaces/ns/tables/events");
        let root = ROOT.to_str().unwrap();
        catalog
            .respond(Response::from_string(
                json!({"metadata-location": format!("{root}/metadata/pin.json")}).to_string(),
            ))
            .unwrap();

        let object = recv();
        assert_eq!(object.url(), "/warehouse/ns/events/metadata/pin.json");
        assert!(object
            .headers()
            .iter()
            .any(|field| field.field.equiv("Range")));
        let mut metadata = pinned_metadata(case, root);
        set_partition_specs(&mut metadata, case, v3);
        apply_case_to_metadata(&mut metadata, case);
        let metadata = metadata.to_string();
        let range = format!("bytes 0-{}/{}", metadata.len() - 1, metadata.len());
        let etag = header("ETag", r#""managed-fixture""#);
        let modified = header("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
        object
            .respond(
                Response::from_string(metadata)
                    .with_status_code(206)
                    .with_header(header("Content-Range", &range))
                    .with_header(etag.clone())
                    .with_header(modified.clone()),
            )
            .unwrap();

        if matches!(case, Case::Good | Case::StableV2 | Case::MappedV2) {
            let manifest = recv();
            assert_eq!(
                manifest.url(),
                "/warehouse/ns/events/metadata/retained.avro"
            );
            manifest
                .respond(
                    Response::from_data(
                        crate::snapshot_write::build_manifest_list_bytes(&[]).unwrap(),
                    )
                    .with_header(etag)
                    .with_header(modified),
                )
                .unwrap();
        }
        assert!(server
            .recv_timeout(Duration::from_millis(100))
            .unwrap()
            .is_none());
    });
    (endpoint, worker)
}

fn request(endpoint: &CStr) -> PgDatalakeManagedReadRequest {
    PgDatalakeManagedReadRequest {
        binding: PgDatalakeReadBinding {
            expected_table_uuid: UUID.as_ptr(),
            storage_root: ROOT.as_ptr(),
            catalog_prefix: c"enrolled".as_ptr(),
            s3_region: c"us-east-1".as_ptr(),
        },
        catalog_endpoint: endpoint.as_ptr(),
        catalog_token: c"fixture".as_ptr(),
        namespace: c"ns".as_ptr(),
        table: c"events".as_ptr(),
        s3_endpoint: endpoint.as_ptr(),
        s3_access_key: c"test-access".as_ptr(),
        s3_secret_key: c"test-secret".as_ptr(),
        authority_id: [1; 16],
        incarnation_id: [2; 16],
        anchor_snapshot_id: ANCHOR,
        enrolled_schema_id: 3,
        enrolled_spec_id: 7,
    }
}

#[test]
fn short_overlay_buffer_cannot_publish_a_partial_cut() {
    let (endpoint, worker) = provider(Case::StableV2, false);
    let request = request(&endpoint);
    let mut status = PgDatalakeReadStatus::ReadUnavailable;
    let mut owner = unsafe {
        pg_datalake_managed_read_observe(
            &raw const request,
            &raw mut status,
            std::ptr::null_mut(),
            0,
        )
    };
    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
    let candidate = PgDatalakeManagedCutCandidate {
        pin: ANCHOR,
        membership: 1,
        members: std::ptr::null(),
        member_count: 0,
    };
    for cap in [2, 1, 0] {
        let mut pin = -1;
        let mut ids = [-1; 2];
        let count = unsafe {
            pg_datalake_managed_read_select_cut(
                owner,
                &raw const candidate,
                1,
                [3, 7].as_ptr(),
                [1, 1].as_ptr(),
                2,
                &raw mut pin,
                ids.as_mut_ptr(),
                cap,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        if cap == 2 {
            assert_eq!(status, PgDatalakeReadStatus::ReadOk);
            assert_eq!((count, pin, ids), (2, ANCHOR, [3, 7]));
        } else {
            assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
            assert_eq!((count, pin, ids), (0, -1, [-1; 2]));
        }
    }
    // The failed re-selection must also invalidate the previous proof.
    let mut applied = true;
    let session = unsafe {
        pg_datalake_managed_read_plan_cut(
            &raw mut owner,
            ANCHOR,
            cr#"{"and":[{"op":"eq","field":"id","type":"long","value":42}]}"#.as_ptr(),
            cr#"[{"name":"id","type":"long"}]"#.as_ptr(),
            &raw mut applied,
            &raw mut status,
            std::ptr::null_mut(),
            0,
        )
    };
    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
    unsafe { pg_datalake_scan_free(session) };
    assert!(!applied);
    worker.join().unwrap();
}

#[test]
fn v2_pruning_requires_the_selected_pin_and_matching_full_descriptor() {
    check_v2_pruning(false);
    check_v2_pruning(true);
}

fn check_v2_pruning(groups_only: bool) {
    let plan = if groups_only {
        pg_datalake_managed_read_plan_guarded
    } else {
        pg_datalake_managed_read_plan_cut
    };
    let schema = c"[{\"name\":\"id\",\"type\":\"long\"}]";
    let wrong = c"[{\"name\":\"id\",\"type\":\"int\"}]";
    let hint = c"{\"and\":[{\"op\":\"eq\",\"field\":\"id\",\"type\":\"long\",\"value\":42}]}";
    for (case, selected, descriptor, expect) in [
        (Case::StableV2, Some(ANCHOR), schema, true),
        (Case::StableV2, None, schema, false),
        (Case::StableV2, Some(HEAD), schema, false),
        (Case::StableV2, Some(ANCHOR), wrong, false),
        (Case::StableV2, Some(ANCHOR), c"{", false),
        (Case::StableV2, Some(ANCHOR), c"", false),
        (Case::MappedV2, Some(ANCHOR), schema, false),
        (Case::Good, Some(ANCHOR), schema, false), // no enrolled partition spec
    ] {
        let (endpoint, worker) = provider(case, false);
        let request = request(&endpoint);
        let mut status = PgDatalakeReadStatus::ReadUnavailable;
        let mut owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const request,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(status, PgDatalakeReadStatus::ReadOk);
        if let Some(pin) = selected {
            let candidate = PgDatalakeManagedCutCandidate {
                pin,
                membership: 1,
                members: std::ptr::null(),
                member_count: 0,
            };
            let mut chosen = 0;
            let count = unsafe {
                pg_datalake_managed_read_select_cut(
                    owner,
                    &raw const candidate,
                    1,
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    &raw mut chosen,
                    std::ptr::null_mut(),
                    0,
                    &raw mut status,
                    std::ptr::null_mut(),
                    0,
                )
            };
            assert_eq!(
                (count, chosen, status),
                (0, pin, PgDatalakeReadStatus::ReadOk)
            );
        }
        let mut applied = !expect;
        let session = unsafe {
            plan(
                &raw mut owner,
                ANCHOR,
                hint.as_ptr(),
                descriptor.as_ptr(),
                &raw mut applied,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert!(owner.is_null());
        assert_eq!(status, PgDatalakeReadStatus::ReadOk);
        assert!(!session.is_null());
        unsafe { pg_datalake_scan_free(session) };
        assert_eq!(applied, expect);
        worker.join().unwrap();
    }
}

#[test]
fn native_observation_abi_uses_one_load_and_refuses_unproved_pins_before_manifests() {
    for case in [
        Case::Good,
        Case::MissingSchema,
        Case::ChangedSchema,
        Case::ChangedCurrentSchema,
        Case::EvolvedSchema,
        Case::MissingSchemaDefinition,
        Case::DuplicateSchema,
        Case::SiblingPin,
        Case::Drop,
    ] {
        let (endpoint, worker) = provider(case, false);
        let request = request(&endpoint);
        let mut status = PgDatalakeReadStatus::ReadUnavailable;
        let mut owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const request,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert!(!owner.is_null());
        assert_eq!(status, PgDatalakeReadStatus::ReadOk);
        assert!(!unsafe { pg_datalake_managed_read_is_v3_anchor(owner) });
        assert_eq!(unsafe { pg_datalake_managed_read_pin_count(owner) }, 2);
        assert_eq!(unsafe { pg_datalake_managed_read_pin_at(owner, 0) }, HEAD);
        assert_eq!(unsafe { pg_datalake_managed_read_pin_at(owner, 1) }, ANCHOR);
        assert_eq!(unsafe { pg_datalake_managed_read_pin_at(owner, 2) }, 0);

        if !matches!(case, Case::Drop) {
            let pin = if matches!(case, Case::SiblingPin) {
                SIBLING
            } else {
                ANCHOR
            };
            let session = unsafe {
                pg_datalake_managed_read_plan_cut(
                    &raw mut owner,
                    pin,
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null_mut(),
                    &raw mut status,
                    std::ptr::null_mut(),
                    0,
                )
            };
            assert!(owner.is_null());
            match case {
                Case::Good => {
                    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
                    assert_eq!(
                        unsafe { session.as_ref() }.unwrap().read.plan().snapshot_id,
                        ANCHOR
                    );
                    unsafe { pg_datalake_scan_free(session) };
                }
                Case::SiblingPin => {
                    assert!(session.is_null());
                    assert_eq!(status, PgDatalakeReadStatus::ReadPinUnavailable);
                }
                _ => {
                    assert!(session.is_null());
                    assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
                }
            }
            let retry = unsafe {
                pg_datalake_managed_read_plan_cut(
                    &raw mut owner,
                    ANCHOR,
                    std::ptr::null(),
                    std::ptr::null(),
                    std::ptr::null_mut(),
                    &raw mut status,
                    std::ptr::null_mut(),
                    0,
                )
            };
            assert!(retry.is_null());
        }
        unsafe {
            pg_datalake_managed_read_observation_drop(&raw mut owner);
            pg_datalake_managed_read_observation_drop(&raw mut owner);
        }
        assert!(owner.is_null());
        worker.join().unwrap();
    }
}

#[test]
fn v3_anchor_requires_exact_main_stable_schema_and_unambiguous_enrolled_specs() {
    for case in [
        Case::Advanced,
        Case::DuplicateSpec,
        Case::AbsentDefaultSpec,
        Case::UnknownPartitionSource,
        Case::UnqualifiedTransform,
        Case::WrongSpec,
        Case::MissingSpec,
        Case::MissingSchema,
        Case::ChangedCurrentSchema,
        Case::DuplicateSchema,
    ] {
        let (endpoint, worker) = provider(case, true);
        let req = request(&endpoint);
        let mut status = PgDatalakeReadStatus::ReadOk;
        let owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const req,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert!(owner.is_null());
        assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
        worker.join().unwrap();
    }
}

#[test]
fn identity_partition_anchors_admit_reads_without_granting_local_deletes() {
    for case in [Case::Drop, Case::Partitioned, Case::EvolvedSpec] {
        let (endpoint, worker) = provider(case, true);
        let req = request(&endpoint);
        let mut status = PgDatalakeReadStatus::ReadUnavailable;
        let mut owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const req,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(status, PgDatalakeReadStatus::ReadOk);
        assert!(unsafe { pg_datalake_managed_read_is_v3_anchor(owner) });
        assert_eq!(
            unsafe { pg_datalake_managed_read_allows_local_v3_delete(owner) },
            matches!(case, Case::Drop)
        );
        unsafe { pg_datalake_managed_read_observation_drop(&raw mut owner) };
        worker.join().unwrap();
    }
}

#[test]
fn missing_schema_id_or_partition_fields_cannot_certify_a_v3_anchor() {
    let mut observations = Vec::new();
    for case in [Case::MissingSchemaId, Case::MissingSpecFields] {
        let (endpoint, worker) = provider(case, true);
        let mut req = request(&endpoint);
        if matches!(case, Case::MissingSchemaId) {
            req.enrolled_schema_id = 0;
        }
        let mut status = PgDatalakeReadStatus::ReadOk;
        let mut owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const req,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        observations.push((owner.is_null(), status));
        unsafe { pg_datalake_managed_read_observation_drop(&raw mut owner) };
        worker.join().unwrap();
    }
    assert_eq!(
        observations,
        [(true, PgDatalakeReadStatus::ReadUnavailable); 2]
    );
}

#[test]
fn v2_pending_proof_accepts_an_empty_parent_prefix() {
    let (endpoint, worker) = provider(Case::Drop, false);
    let req = request(&endpoint);
    let mut status = PgDatalakeReadStatus::ReadUnavailable;
    let mut owner = unsafe {
        pg_datalake_managed_read_observe(&raw const req, &raw mut status, std::ptr::null_mut(), 0)
    };
    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
    assert_eq!(unsafe { pg_datalake_managed_read_pin_at(owner, 1) }, ANCHOR);
    // At enrollment the certified parent has no segments. PostgreSQL
    // supplies NULL,0. An unproved proposal must leave the child unknown.
    let member = PgDatalakeManagedPendingMember {
        segment_id: 42,
        row_count: 1,
        payload_digest: [1; 32],
    };
    let proof = PgDatalakeManagedPendingProof {
        parent_pin: ANCHOR,
        parent_members: std::ptr::null(),
        parent_member_count: 0,
        schema_id: 3,
        spec_id: 7,
        operation_id: [2; 16],
        input_digest: [3; 32],
        expected_parent: ANCHOR,
        snapshot_id: HEAD,
        request_digest: [4; 32],
        request_body: b"{}".as_ptr(),
        request_body_len: 2,
        members: &raw const member,
        member_count: 1,
        s3_endpoint: req.s3_endpoint,
        s3_access_key: req.s3_access_key,
        s3_secret_key: req.s3_secret_key,
        s3_region: req.binding.s3_region,
    };
    let mut output = -1;
    status = PgDatalakeReadStatus::ReadUnavailable;
    let count = unsafe {
        pg_datalake_managed_read_prove_pending(
            owner,
            &raw const proof,
            &raw mut output,
            1,
            &raw mut status,
            std::ptr::null_mut(),
            0,
        )
    };
    unsafe { pg_datalake_managed_read_observation_drop(&raw mut owner) };
    worker.join().unwrap();
    assert_eq!(status, PgDatalakeReadStatus::ReadOk);
    assert_eq!((count, output), (0, -1));
}

/// Of the cut candidates for a v3 anchor, only the anchor with one complete,
/// empty membership and nothing visible is selected.
fn assert_only_the_complete_empty_membership_is_selected(
    owner: *mut ManagedReadObservation,
    status: &mut PgDatalakeReadStatus,
) {
    let member = 42_i64;
    let retained = 1_u8;
    for (pin, membership, members, visible, ok) in [
        (SIBLING, 1, 0, 0, false),
        (ANCHOR, 0, 0, 0, false),
        (ANCHOR, 1, 1, 0, false),
        (ANCHOR, 1, 1, 1, false),
        (ANCHOR, 1, 0, 1, false),
        (ANCHOR, 1, 0, 0, true),
    ] {
        let candidate = PgDatalakeManagedCutCandidate {
            pin,
            membership,
            members: if members == 0 {
                std::ptr::null()
            } else {
                &raw const member
            },
            member_count: members,
        };
        let mut selected = 0;
        let mut overlay = 0;
        let count = unsafe {
            pg_datalake_managed_read_select_cut(
                owner,
                &raw const candidate,
                1,
                if visible == 0 {
                    std::ptr::null()
                } else {
                    &raw const member
                },
                if visible == 0 {
                    std::ptr::null()
                } else {
                    &raw const retained
                },
                visible,
                &raw mut selected,
                &raw mut overlay,
                1,
                &raw mut *status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(*status == PgDatalakeReadStatus::ReadOk, ok);
        assert_eq!(selected, if ok { ANCHOR } else { 0 });
        assert_eq!(count, 0);
    }
}

#[test]
fn v3_anchor_requires_one_complete_empty_membership_before_planning() {
    for plan_selected in [true, false] {
        let case = if plan_selected {
            Case::Good
        } else {
            Case::Drop
        };
        let (endpoint, worker) = provider(case, true);
        let req = request(&endpoint);
        let mut status = PgDatalakeReadStatus::ReadUnavailable;
        let mut owner = unsafe {
            pg_datalake_managed_read_observe(
                &raw const req,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(status, PgDatalakeReadStatus::ReadOk);
        assert!(unsafe { pg_datalake_managed_read_is_v3_anchor(owner) });
        assert_eq!(unsafe { pg_datalake_managed_read_pin_count(owner) }, 1);
        assert_eq!(unsafe { pg_datalake_managed_read_pin_at(owner, 0) }, ANCHOR);
        // No pending append proof is applicable to a single enrolled v3 head.
        let proof: PgDatalakeManagedPendingProof = unsafe { std::mem::zeroed() };
        let included = unsafe {
            pg_datalake_managed_read_prove_pending(
                owner,
                &raw const proof,
                std::ptr::null_mut(),
                0,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert_eq!(included, 0);
        assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
        if plan_selected {
            assert_only_the_complete_empty_membership_is_selected(owner, &mut status);
        }
        // Single unpartitioned enrollments need every task for tombstone lookup.
        let hint = c"{\"and\":[{\"op\":\"eq\",\"field\":\"id\",\"type\":\"long\",\"value\":42}]}";
        let mut applied = true;
        let session = unsafe {
            pg_datalake_managed_read_plan_cut(
                &raw mut owner,
                ANCHOR,
                hint.as_ptr(),
                std::ptr::null(),
                &raw mut applied,
                &raw mut status,
                std::ptr::null_mut(),
                0,
            )
        };
        assert!(owner.is_null());
        assert!(!applied);
        if plan_selected {
            assert_eq!(status, PgDatalakeReadStatus::ReadOk);
            assert_eq!(
                unsafe { session.as_ref() }.unwrap().read.plan().snapshot_id,
                ANCHOR
            );
            for (descriptor, matches) in [
                (cr#"[{"name":"id","type":"long"}]"#, true),
                (cr#"[{"name":"id","type":"int"}]"#, false),
                (cr#"[{"name":"other","type":"long"}]"#, false),
                (c"[]", false),
                (c"invalid", false),
            ] {
                assert_eq!(
                    unsafe {
                        pg_datalake_managed_read_enable_projection(session, descriptor.as_ptr())
                    },
                    matches
                );
            }
            unsafe { pg_datalake_scan_free(session) };
        } else {
            assert_eq!(status, PgDatalakeReadStatus::ReadUnsupported);
            assert!(session.is_null());
        }
        worker.join().unwrap();
    }
}
