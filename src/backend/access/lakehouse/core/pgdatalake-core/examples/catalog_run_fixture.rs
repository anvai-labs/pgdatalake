//! Direct-grant host for the Lakekeeper run-replay qualification fixture.
use arrow::array::{Array, Int64Array};
use pgdatalake_core::catalog::run_input::{RunRecord, RunRequest};
use pgdatalake_core::published_reader::{
    catalog_run::{CatalogRunAccess, CatalogRunBinding, RecordedRun, RunReadLimits},
    PublishedTable, PublishedTableConfig, ReadCancellation, StorageCredentials, VisibleReadError,
};
use serde::Deserialize;
use serde_json::json;
use std::{cell::Cell, io};

#[derive(Deserialize)]
struct Fixture {
    request: String,
    record: String,
    namespace: String,
    table_uuid: String,
    root: String,
    prefix: String,
    catalog: String,
    storage: String,
    generation: i64,
    deny_check: Option<u32>,
    rotate_check: Option<u32>,
    governed: Option<bool>,
}

fn run(f: Fixture) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let request = RunRequest::decode(f.request.as_bytes())?;
    let record = RunRecord::decode(f.record.as_bytes())?;
    let table = PublishedTable::new(
        PublishedTableConfig {
            table_uuid: f.table_uuid,
            storage_root: f.root,
            catalog_prefix: f.prefix,
            signing_region: "us-east-1".into(),
            catalog_endpoint: f.catalog,
            storage_endpoint: f.storage,
        },
        String::new(),
    )?;
    let binding = CatalogRunBinding {
        table: &table,
        namespace: &[&f.namespace],
        table_name: "events",
        installation: "trial",
        authority: "smoke",
        profile: "direct-rest-s3",
        binding_id: "orders",
        generation: f.generation,
        reference: "main",
    };
    let checks = Cell::new(0);
    let authorize = |_: &CatalogRunBinding<'_>| {
        checks.set(checks.get() + 1);
        if Some(checks.get()) == f.deny_check {
            return Err(VisibleReadError::PermissionDenied(
                "fixture grant revoked".into(),
            ));
        }
        if f.governed == Some(true) {
            return Ok(CatalogRunAccess::Governed);
        }
        Ok(CatalogRunAccess::Direct {
            generation: if Some(checks.get()) == f.rotate_check {
                2
            } else {
                1
            },
        })
    };
    let mut rows = Vec::new();
    let result = (|| {
        let mut stream = binding.open(
            RecordedRun {
                request: &request,
                record: &record,
                run_id: "job",
                alias: "orders",
            },
            StorageCredentials {
                access_key_id: "lakehouse-test".into(),
                secret_access_key: "lakehouse-test-password".into(),
            },
            RunReadLimits {
                max_outstanding_batches: 1,
                max_retained_bytes: 1024 * 1024,
                cancellation: ReadCancellation::default(),
            },
            authorize,
        )?;
        loop {
            match stream.next_batch() {
                Ok(Some(batch)) => {
                    let scores = batch
                        .record_batch()
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| {
                            VisibleReadError::Unsupported("expected a bigint column".into())
                        })?;
                    rows.extend(scores.iter());
                }
                Ok(None) => return Ok(()),
                Err(e) => {
                    assert!(stream.next_batch().is_err(), "failed stream resumed");
                    return Err(e);
                }
            }
        }
    })();
    let status = match result {
        Ok(()) => "ok",
        Err(VisibleReadError::PermissionDenied(_)) => "denied",
        Err(VisibleReadError::BindingChanged(_)) => "changed_binding",
        Err(VisibleReadError::PinUnavailable(_)) => "pin_unavailable",
        Err(VisibleReadError::Unsupported(_)) => "unsupported",
        Err(VisibleReadError::Unavailable(_)) => "unavailable",
        Err(VisibleReadError::CatalogNotFound(_)) => "not_found",
        Err(e) => return Err(Box::new(e)),
    };
    Ok(json!({"status":status, "rows":rows, "grant_checks":checks.get()}))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let result = run(serde_json::from_reader(io::stdin().lock())?)?;
    serde_json::to_writer(io::stdout().lock(), &result)?;
    Ok(())
}
