//! Exercise the public admission API without a Writer, backend or provider.
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        run::{
            RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions,
            S3DataValidatorLimits, S3DataValidators,
        },
        s3_run::S3PublishedTable,
        ReadCancellation, StorageCredentials, VisibleReadError,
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
    table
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
            || Err(VisibleReadError::CatalogNotFound("resolver reached".into())),
        )
        .err()
        .expect("the resolver never returns a pointer")
}

#[test]
fn validator_limits_charge_owned_buffers_before_resolution() {
    let options = || {
        RunReadOptions::from(RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: 1,
            cancellation: ReadCancellation::default(),
        })
    };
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
