//! Detached Rust side of direct-parquet-check.py.
#![forbid(unsafe_code)]
use anvai_io_writer::{emit_parquet_set, DirectLimits, WritePolicy};
use pgdatalake_core::parquet::{DirectFilePin, DirectParquet, DirectSetReader};
use std::fs::{read, File};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pin = DirectFilePin {
        length: std::env::args().nth(1).ok_or("missing length")?.parse()?,
        sha256: read("pin")?.try_into().map_err(|_| "invalid fixture pin")?,
    };
    let input = DirectParquet::open(
        read("input.parquet")?,
        pin,
        &["amount", "label", "id"],
        Default::default(),
        Default::default(),
    )
    .map_err(|e| e.to_string())?;
    let policy = WritePolicy::resolve(r#"{"parquet_row_group_rows":2048}"#, &Default::default())?;
    // This fixture fits one file. A second file must fail instead of replacing it.
    let schema = input.schema().clone();
    let inventory = emit_parquet_set(
        schema.clone(),
        policy,
        input.map(|batch| batch.map_err(|e| e.to_string())),
        DirectLimits {
            max_files: 1,
            max_file_bytes: 8 << 20,
        },
        |_, length, src| {
            let mut out = File::create_new("output.parquet").map_err(|e| e.to_string())?;
            let copied = std::io::copy(src, &mut out).map_err(|e| e.to_string())?;
            if copied != length {
                return Err("short spool".into());
            }
            Ok("output.parquet".into())
        },
    )?;
    let mut reader = DirectSetReader::open(
        &inventory,
        &schema,
        &[],
        Default::default(),
        Default::default(),
        |part| {
            read(&part.object)
                .map_err(|e| pgdatalake_core::storage::StorageError::Config(e.to_string()))
        },
    )
    .map_err(|e| e.to_string())?;
    let count = reader
        .try_fold(0u64, |n, b| b.map(|batch| n + batch.num_rows() as u64))
        .map_err(|e| e.to_string())?;
    if count != inventory.rows() {
        return Err("wrong readback count".into());
    }
    Ok(())
}
