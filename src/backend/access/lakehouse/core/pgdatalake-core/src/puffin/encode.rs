use std::io::{self, Write};

use roaring::RoaringTreemap;

use super::{
    crc32, StorageError, DV_MAGIC, MAGIC, MAX_DV_BLOB_BYTES, MAX_FOOTER_PAYLOAD_BYTES,
    MIN_DV_BLOB_BYTES,
};

/// A complete single-blob Puffin file with the coordinates for its v3 delete-file entry.
#[derive(Debug)]
pub struct EncodedDeletionVector {
    pub bytes: Vec<u8>,
    pub content_offset: u64,
    pub content_size_in_bytes: u64,
    pub cardinality: u64,
}

/// Encode the complete deleted position set for one data file. The caller must
/// establish the file's membership and include any deletes that continue to apply.
/// Positions are zero-based physical row ordinals in that file.
///
/// # Errors
///
/// Returns `StorageError::Config` when `referenced_data_file` is empty or
/// longer than the footer limit, when `data_record_count` exceeds an Iceberg
/// long, when `positions` is empty or holds a position at or beyond the record
/// count, when the blob exceeds its byte limit, or when the bitmaps or the
/// footer cannot be written.
pub fn encode_deletion_vector(
    referenced_data_file: &str,
    data_record_count: u64,
    positions: &RoaringTreemap,
) -> Result<EncodedDeletionVector, StorageError> {
    if referenced_data_file.is_empty() {
        return Err(StorageError::Config(
            "dv: missing referenced data file".into(),
        ));
    }
    if referenced_data_file.len() as u64 > MAX_FOOTER_PAYLOAD_BYTES {
        return Err(StorageError::Config(
            "puffin: footer exceeds the byte limit".into(),
        ));
    }
    if data_record_count > i64::MAX as u64 {
        return Err(StorageError::Config(
            "dv: record count exceeds an Iceberg long".into(),
        ));
    }
    let max = positions
        .max()
        .ok_or_else(|| StorageError::Config("dv: empty position set".into()))?;
    if max >= data_record_count {
        return Err(StorageError::Config(
            "dv: position outside the referenced data file".into(),
        ));
    }

    // A treemap constructed from bitmaps may contain empty partitions. Emit
    // only keys present in the position set, keeping each portable bitmap intact.
    let bitmaps = || positions.bitmaps().filter(|(_, bitmap)| !bitmap.is_empty());
    let mut bitmap_count = 0u64;
    let mut content_size_in_bytes = MIN_DV_BLOB_BYTES;
    let mut cardinality = 0u64;
    for (_, bitmap) in bitmaps() {
        content_size_in_bytes += 4 + bitmap.serialized_size() as u64;
        if content_size_in_bytes > MAX_DV_BLOB_BYTES {
            return Err(StorageError::Config(
                "dv: blob exceeds the byte limit".into(),
            ));
        }
        bitmap_count += 1;
        cardinality += bitmap.len();
    }
    let content_offset = MAGIC.len() as u64;
    let metadata = serde_json::json!({"blobs": [{
        "type": "deletion-vector-v1",
        "fields": [],
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": content_offset,
        "length": content_size_in_bytes,
        "properties": {"cardinality": cardinality.to_string(), "referenced-data-file": referenced_data_file},
    }]});
    let mut footer = BoundedFooter(Vec::new());
    serde_json::to_writer(&mut footer, &metadata)
        .map_err(|error| StorageError::Config(format!("puffin: writing footer: {error}")))?;
    let footer = footer.0;

    // Both are within their byte limits, checked above and by `BoundedFooter`.
    let content = crate::num::addressable(content_size_in_bytes, "dv blob size")?;
    let framed = u32::try_from(content_size_in_bytes - 8)
        .map_err(|_| StorageError::Config("dv: blob exceeds the byte limit".into()))?;
    let footer_length = u32::try_from(footer.len())
        .map_err(|_| StorageError::Config("puffin: footer exceeds the byte limit".into()))?;
    let mut bytes = Vec::with_capacity(3 * MAGIC.len() + content + footer.len() + 8);
    bytes.extend_from_slice(MAGIC);
    // The big-endian length and CRC cover the DV magic plus portable vector.
    bytes.extend_from_slice(&framed.to_be_bytes());
    let crc_start = bytes.len();
    bytes.extend_from_slice(&DV_MAGIC);
    bytes.extend_from_slice(&bitmap_count.to_le_bytes());
    for (key, bitmap) in bitmaps() {
        bytes.extend_from_slice(&key.to_le_bytes());
        bitmap
            .serialize_into(&mut bytes)
            .map_err(|error| StorageError::Config(format!("dv: writing bitmap: {error}")))?;
    }
    bytes.extend_from_slice(&crc32(&bytes[crc_start..]).to_be_bytes());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&footer);
    bytes.extend_from_slice(&footer_length.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.extend_from_slice(MAGIC);
    Ok(EncodedDeletionVector {
        bytes,
        content_offset,
        content_size_in_bytes,
        cardinality,
    })
}

// Escaping the path can make the JSON larger than the original string.
struct BoundedFooter(Vec<u8>);

impl Write for BoundedFooter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > MAX_FOOTER_PAYLOAD_BYTES - self.0.len() as u64 {
            return Err(io::Error::other("footer exceeds the byte limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
