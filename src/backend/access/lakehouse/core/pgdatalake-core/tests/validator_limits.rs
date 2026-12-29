//! Exercise the public admission API without a Writer, backend or provider.
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        run::{
            RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions,
            S3DataValidatorLimits, S3DataValidators,
        },
        s3_run::S3PublishedTable,
        ReadCancellation, ReaderAdmission, StorageCredentials, VisibleReadError,
    },
};
use serde_json::json;

const ENDPOINT: &str = "https://storage.example.org";

fn evidence() -> S3DataValidators {
    S3DataValidators {
        installation: "site".into(),
        authority: "catalog".into(),
        profile: "direct".into(),
        binding_id: "orders".into(),
        generation: 1,
        storage_endpoint: ENDPOINT.into(),
        signing_region: "region".into(),
        table_uuid: uuid::Uuid::from_u128(1),
        snapshot_id: 1,
        schema_id: 1,
        manifest_list_sha256: "a".repeat(64),
        files: std::collections::BTreeMap::new(),
    }
}

fn admit(options: RunReadOptions, identified: bool) -> VisibleReadError {
    let e = evidence();
    let mut input = json!({
        "resolved_by": "catalog", "authority": e.authority, "profile": e.profile,
        "binding_id": e.binding_id, "generation": e.generation, "table_uuid": e.table_uuid,
        "ref": "main", "snapshot_id": e.snapshot_id.to_string(), "field_ids": [7]
    });
    let request = RunRequest::decode(
        &serde_json::to_vec(
            &json!({"version":1,"selection":{"kind":"exact"},"inputs":{"orders":input}}),
        )
        .unwrap(),
    )
    .unwrap();
    input["schema_id"] = json!(1);
    input["metadata_identity"] =
        json!({"kind":"manifest_list_sha256","value":e.manifest_list_sha256});
    let committed = json!({
        "version": 1, "installation": e.installation, "run_id": "attempt",
        "intent_sha256": request.intent_sha256(), "selection": {"kind": "exact"},
        "inputs": {"orders": input}
    });
    let record = RunRecord::decode(&serde_json::to_vec(&committed).unwrap()).unwrap();
    let enrollment = RunEnrollment {
        installation: &e.installation,
        authority: &e.authority,
        profile: &e.profile,
        binding_id: &e.binding_id,
        generation: 1,
        reference: "main",
        table_uuid: e.table_uuid,
    };
    let mut table =
        S3PublishedTable::new("s3://warehouse/orders".into(), ENDPOINT, e.signing_region).unwrap();
    if identified {
        table = table.with_catalog_identity(&["orders"]);
    }
    let mut resolutions = 0;
    let error = table
        .open(
            &enrollment,
            RecordedRun {
                request: &request,
                record: &record,
                alias: "orders",
                run_id: "attempt",
            },
            StorageCredentials {
                access_key_id: String::new(),
                secret_access_key: String::new(),
            },
            options,
            || Ok(RunAccess::Direct { generation: 1 }),
            || {
                resolutions += 1;
                Err(VisibleReadError::CatalogNotFound("resolver reached".into()))
            },
        )
        .err()
        .expect("the resolver never returns a pointer");
    assert_eq!(
        resolutions,
        usize::from(matches!(error, VisibleReadError::CatalogNotFound(_)))
    );
    error
}

fn options() -> RunReadOptions {
    RunReadOptions::from(RunReadLimits {
        max_outstanding_batches: 1,
        max_retained_bytes: 1,
        cancellation: ReadCancellation::default(),
    })
}

#[test]
fn supplied_validators_need_an_identified_route_before_resolution() {
    let verified = || options().with_data_validators(evidence());
    assert!(matches!(
        admit(verified(), true),
        VisibleReadError::CatalogNotFound(_)
    ));
    assert!(matches!(
        admit(options(), false),
        VisibleReadError::CatalogNotFound(_)
    ));
    // Saturation cannot mask an unsupported route.
    let busy = ReaderAdmission::new(0, 1, 1);
    assert!(matches!(
        admit(verified().with_admission(&busy), true),
        VisibleReadError::Unavailable(_)
    ));
    assert!(matches!(
        admit(verified().with_admission(&busy), false),
        VisibleReadError::Unsupported(_)
    ));
    let error = admit(verified(), false);
    assert!(
        matches!(error, VisibleReadError::Unsupported(_)),
        "{error:?}"
    );
}

#[test]
fn validator_limits_charge_owned_buffers_before_resolution() {
    for count in [0, 1] {
        let proof = || {
            let mut e = evidence();
            if count == 1 {
                let mut uri = String::with_capacity(128);
                uri.push_str("s3://warehouse/orders/a.parquet");
                e.files.insert(uri, format!("\"{}\"", "a".repeat(32)));
            }
            e
        };
        let e = proof();
        let mut limits = S3DataValidatorLimits {
            max_files: count,
            max_string_bytes: e.installation.capacity()
                + e.authority.capacity()
                + e.profile.capacity()
                + e.binding_id.capacity()
                + e.storage_endpoint.capacity()
                + e.signing_region.capacity()
                + e.manifest_list_sha256.capacity()
                + e.files
                    .iter()
                    .map(|(uri, tag)| uri.capacity() + tag.capacity())
                    .sum::<usize>(),
        };
        let required = |cap| {
            options()
                .with_data_validators(proof())
                .require_data_validators(cap)
        };
        assert!(matches!(
            admit(required(limits), true),
            VisibleReadError::CatalogNotFound(_)
        ));
        assert!(matches!(
            admit(required(limits), false),
            VisibleReadError::Unsupported(_)
        ));
        assert!(matches!(
            admit(options().require_data_validators(limits), true),
            VisibleReadError::BindingChanged(_)
        ));
        limits.max_string_bytes -= 1;
        assert!(matches!(
            admit(required(limits), true),
            VisibleReadError::Unsupported(_)
        ));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn local_replay_rejects_s3_evidence_after_grant_before_directory() {
    use pgdatalake_core::{
        catalog::run_input::MetadataIdentity, published_reader::local_run::LocalRunBinding,
    };

    let request = RunRequest::decode(include_bytes!("fixtures/run-request-v1.json")).unwrap();
    let record = RunRecord::decode(include_bytes!("fixtures/run-input-v1.json")).unwrap();
    let input = &record.inputs()["orders"];
    let Some(MetadataIdentity::Sha256(hash)) = &input.metadata_identity else {
        panic!("expected a static assignment");
    };
    let enrollment = RunEnrollment {
        installation: "tenant-a",
        authority: &input.authority,
        profile: &input.profile,
        binding_id: &input.binding_id,
        generation: input.generation,
        reference: &input.reference,
        table_uuid: input.table_uuid,
    };
    let open = |allowed: bool, supplied: bool| {
        let mut options = options();
        if supplied {
            options = options.with_data_validators(evidence());
        }
        let mut grants = 0;
        let mut directories = 0;
        let error = LocalRunBinding::open_with_table(
            &enrollment,
            RecordedRun {
                request: &request,
                record: &record,
                run_id: "nightly-17",
                alias: "orders",
            },
            "file:///orders/metadata/v1.json",
            hash,
            options,
            || {
                grants += 1;
                if !allowed {
                    return Err(VisibleReadError::PermissionDenied("revoked".into()));
                }
                Ok(RunAccess::Direct {
                    generation: input.generation,
                })
            },
            || {
                directories += 1;
                Err(VisibleReadError::Unavailable("directory reached".into()))
            },
        )
        .err()
        .expect("the directory callback never returns a handle");
        assert_eq!(grants, 1);
        (error, directories)
    };
    assert!(matches!(
        open(true, false),
        (VisibleReadError::Unavailable(_), 1)
    ));
    assert!(matches!(
        open(false, true),
        (VisibleReadError::PermissionDenied(_), 0)
    ));
    assert!(matches!(
        open(true, true),
        (VisibleReadError::Unsupported(_), 0)
    ));
}
