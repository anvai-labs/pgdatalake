//! Detached Rust side of direct-parquet-check.py.
#![forbid(unsafe_code)]
use anvai_io_writer::{emit_parquet, emit_parquet_set, DirectLimits, WritePolicy};
use pgdatalake_core::parquet::{DirectFilePin, DirectParquet, DirectSetReader};
use pgdatalake_core::storage::StorageError;
use std::fs::{read, File};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pin = DirectFilePin {
        length: std::env::args().nth(1).ok_or("missing length")?.parse()?,
        sha256: read("pin")?.try_into().map_err(|_| "invalid fixture pin")?,
    };
    let input = DirectParquet::open(
        read("input.parquet")?,
        pin,
        &["amount", "label", "id", "channel", "device"],
        Default::default(),
        Default::default(),
    )
    .map_err(|e| e.to_string())?;
    let policy = WritePolicy::resolve(r#"{"parquet_row_group_rows":2048}"#, &Default::default())?;
    // This fixture fits one file. A second file must fail instead of replacing it.
    let schema = input.schema().clone();
    let inventory = emit_parquet_set(
        schema.clone(),
        policy.clone(),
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
    // The host binds generation metadata separately from physical fields.
    // A relay freezes the advertised projection before pulling any batches.
    let schema = std::sync::Arc::new(schema.as_ref().clone().with_metadata(
        std::collections::HashMap::from([("source".into(), "table".into())]),
    ));
    let projection = ["id", "label", "device", "channel"];
    let reader = DirectSetReader::open(
        &inventory,
        &schema,
        &projection,
        Default::default(),
        Default::default(),
        |part| read(&part.object).map_err(|e| StorageError::Config(e.to_string())),
    )
    .map_err(|e| e.to_string())?;
    if reader.schema().metadata() != schema.metadata() {
        return Err("lost generation metadata".into());
    }
    let count = emit_parquet(
        reader.schema().clone(),
        policy,
        reader.map(|b| b.map_err(|e| e.to_string())),
        |mut file| {
            let mut out = File::create_new("readback.parquet").map_err(|e| e.to_string())?;
            std::io::copy(&mut file.spool, &mut out).map_err(|e| e.to_string())?;
            Ok(())
        },
    )?;
    if count != inventory.rows() {
        return Err("wrong readback count".into());
    }
    // A second consumer needs the same content. Neither a missing
    // object nor a same-length replacement may produce a batch.
    for missing in [true, false] {
        let mut rejected = DirectSetReader::open(
            &inventory,
            &schema,
            &projection,
            Default::default(),
            Default::default(),
            |part| {
                let path = if missing {
                    "absent.parquet"
                } else {
                    &part.object
                };
                let mut bytes = read(path).map_err(|e| StorageError::Config(e.to_string()))?;
                bytes[0] ^= 1;
                Ok(bytes)
            },
        )
        .map_err(|e| e.to_string())?;
        match (missing, rejected.next()) {
            (true, Some(Err(StorageError::Config(_))))
            | (false, Some(Err(StorageError::Precondition(_)))) => {}
            _ => return Err("expected missing or replaced object refusal".into()),
        }
        if rejected.next().is_some() {
            return Err("resumed after member refusal".into());
        }
    }
    Ok(())
}
