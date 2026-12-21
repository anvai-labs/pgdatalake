//! Detached Rust side of direct-parquet-check.py.
#![forbid(unsafe_code)]
use anvai_io_writer::{emit_parquet, WritePolicy};
use pgdatalake_core::parquet::{DirectFilePin, DirectParquet};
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
    emit_parquet(
        input.schema().clone(),
        policy,
        input.map(|batch| batch.map_err(|e| e.to_string())),
        |mut file| {
            let mut out = File::create_new("output.parquet").map_err(|e| e.to_string())?;
            let copied = std::io::copy(&mut file.spool, &mut out).map_err(|e| e.to_string())?;
            if copied != file.bytes as u64 {
                return Err("short spool".into());
            }
            Ok(())
        },
    )?;
    Ok(())
}
