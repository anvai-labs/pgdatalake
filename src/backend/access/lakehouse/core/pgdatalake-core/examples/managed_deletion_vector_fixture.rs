//! Prepare one replacement Puffin for the disposable cross-engine fixture.
//! The Python fixture owns the manifest and catalog changes.

use std::{error::Error, fs, io, path::PathBuf};

use pgdatalake_core::managed_delete::{prepare_file_deletion, CapturedFilePositions};
use pgdatalake_core::published_reader::{
    PublishedTable, PublishedTableConfig, ReadCancellation, StorageCredentials,
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

#[derive(Deserialize)]
struct Request {
    table_uuid: Uuid,
    storage_root: String,
    catalog_endpoint: String,
    catalog_prefix: String,
    object_endpoint: String,
    namespace: String,
    parent_snapshot_id: i64,
    data_file: String,
    data_sequence_number: i64,
    positions: Vec<u64>,
    output: PathBuf,
}

fn main() -> Result<(), Box<dyn Error>> {
    let request: Request = serde_json::from_reader(io::stdin().lock())?;
    let binding = PublishedTable::new(
        PublishedTableConfig {
            table_uuid: request.table_uuid.to_string(),
            storage_root: request.storage_root,
            catalog_prefix: request.catalog_prefix,
            signing_region: "us-east-1".into(),
            catalog_endpoint: request.catalog_endpoint,
            storage_endpoint: request.object_endpoint,
        },
        String::new(),
    )?;
    let result = prepare_file_deletion(
        &binding,
        &[&request.namespace],
        "events",
        StorageCredentials {
            access_key_id: "lakehouse-test".into(),
            secret_access_key: "lakehouse-test-password".into(),
        },
        &CapturedFilePositions {
            table_uuid: request.table_uuid,
            parent_snapshot_id: request.parent_snapshot_id,
            data_file: &request.data_file,
            data_sequence_number: request.data_sequence_number,
            positions: &request.positions,
        },
        &ReadCancellation::default(),
    )?;
    fs::write(request.output, result.vector.bytes)?;
    serde_json::to_writer(
        io::stdout().lock(),
        &json!({
            "table_uuid": result.table_uuid,
            "parent_snapshot_id": result.parent_snapshot_id,
            "schema_id": result.schema_id,
            "default_spec_id": result.default_spec_id,
            "data_file": result.data_file,
            "data_sequence_number": result.data_sequence_number,
            "partition_spec_id": result.partition_spec_id,
            "content_offset": result.vector.content_offset,
            "content_size_in_bytes": result.vector.content_size_in_bytes,
            "cardinality": result.vector.cardinality,
            "superseded": result.superseded.map(|dv| json!({
                "puffin_file": dv.puffin_file,
                "content_offset": dv.content_offset,
                "content_size_in_bytes": dv.content_size_in_bytes,
            })),
        }),
    )?;
    Ok(())
}
