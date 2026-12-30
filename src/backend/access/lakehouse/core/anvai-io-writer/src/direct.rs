//! Produce membership evidence during upload, without rereading each spool.
use super::{emit_parquet, DirectFilePin, DirectInventory, DirectLimits, DirectPart, WritePolicy};
use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use ring::digest;
use std::io::Read;

struct Upload {
    input: std::io::Take<std::fs::File>,
    digest: digest::Context,
}

impl Read for Upload {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.input.read(buf)?;
        self.digest.update(&buf[..n]);
        Ok(n)
    }
}

/// Store each provisional part in order. The host must create a fresh object,
/// consume the complete reader, then acknowledge its canonical identity.
/// Publish only after success. On any error abandon all objects of this attempt.
///
/// # Errors
///
/// Returns every error of [`emit_parquet_spools`], the error of `store`
/// unchanged, and a message when `store` returns before it has read the whole
/// part.
pub fn emit_parquet_set(
    schema: SchemaRef,
    policy: WritePolicy,
    input: impl IntoIterator<Item = Result<RecordBatch, String>>,
    limits: DirectLimits,
    mut store: impl FnMut(usize, u64, &mut dyn Read) -> Result<String, String>,
) -> Result<DirectInventory, String> {
    emit_parquet_spools(schema, policy, input, limits, |index, file| {
        let length = file.bytes as u64;
        let mut upload = Upload {
            input: file.spool.take(length),
            digest: digest::Context::new(&digest::SHA256),
        };
        let object = store(index, length, &mut upload)?;
        if upload.input.limit() != 0 {
            return Err("incomplete direct upload".into());
        }
        let mut sha256 = [0; 32];
        sha256.copy_from_slice(upload.digest.finish().as_ref());
        Ok((object, sha256))
    })
}

/// Native immutable storage sinks may take the spool and return the digest
/// they already compute when signing the complete payload. An acknowledgment
/// must bind the exact file supplied. Never derive this pin from a later GET.
///
/// # Errors
///
/// Returns every error of [`emit_parquet`] and the error of `store` unchanged.
/// Returns a message when a file would be one more than `limits.max_files` or
/// is longer than `limits.max_file_bytes`, when [`DirectInventory::new`]
/// refuses the acknowledged parts (an empty or repeated object identity, an
/// empty part), or when the parts do not total the rows that were encoded.
pub fn emit_parquet_spools(
    schema: SchemaRef,
    policy: WritePolicy,
    input: impl IntoIterator<Item = Result<RecordBatch, String>>,
    limits: DirectLimits,
    mut store: impl FnMut(usize, super::ParquetFile) -> Result<(String, [u8; 32]), String>,
) -> Result<DirectInventory, String> {
    let mut parts = Vec::new();
    let rows = emit_parquet(schema, policy, input, |file| {
        let length = file.bytes as u64;
        if parts.len() >= limits.max_files || length > limits.max_file_bytes {
            return Err("direct output exceeds inventory limits".into());
        }
        let count = file.rows as u64;
        let (object, sha256) = store(parts.len(), file)?;
        parts.push(DirectPart {
            object,
            pin: DirectFilePin { length, sha256 },
            rows: count,
        });
        Ok(())
    })?;
    let inventory = DirectInventory::new(parts, limits)?;
    if rows != inventory.rows() {
        return Err("direct output row count mismatch".into());
    }
    Ok(inventory)
}
