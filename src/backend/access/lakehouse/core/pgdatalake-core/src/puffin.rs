//! Iceberg v3 deletion vectors: Puffin container parsing + the
//! `deletion-vector-v1` blob format (Roaring position sets referenced to
//! data files via the blob's `referenced-data-file` property). Slice V1
//! of the v3 conformance plan (specs/lakehouse/14-v3-conformance.md).
//!
//! The legacy decoder supports the hand-built `tests/fixtures/v3_dv_table/`.
//! The encoder and scoped reader use standard Iceberg and Puffin framing.
//! A live fixture compares the same pinned rows with Trino.

#[cfg(feature = "host-integration")]
mod encode;
mod selected;

#[cfg(feature = "host-integration")]
pub use encode::{encode_deletion_vector, EncodedDeletionVector};
pub(crate) use selected::PuffinDvReader;

use crate::storage::StorageError;
use roaring::RoaringTreemap;
use serde::Deserialize;

/// Puffin magic: "Puffin Fratercula arctica", version 1.
const MAGIC: &[u8; 4] = b"PFA1";
const DV_MAGIC: [u8; 4] = [0xd1, 0xd3, 0x39, 0x64];
const MAX_FOOTER_PAYLOAD_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const MAX_DV_BLOB_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const MIN_DV_BLOB_BYTES: u64 = 20; // length, magic, bitmap count, CRC

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = flate2::Crc::new();
    crc.update(bytes);
    crc.sum()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct FooterJson {
    blobs: Vec<BlobJson>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct BlobJson {
    #[serde(rename = "type")]
    blob_type: String,
    offset: u64,
    length: u64,
    #[serde(default)]
    compression_codec: Option<String>,
    #[serde(default)]
    properties: std::collections::BTreeMap<String, String>,
}

/// One decoded deletion vector: the positions to suppress in
/// `referenced_data_file`.
#[derive(Debug)]
pub struct DeletionVector {
    pub referenced_data_file: String,
    pub positions: RoaringTreemap,
}

/// A parsed Puffin container: blob metadata from the JSON footer plus the
/// raw bytes needed to slice payloads.
pub struct PuffinFile<'a> {
    bytes: &'a [u8],
    blobs: Vec<BlobJson>,
}

impl<'a> PuffinFile<'a> {
    /// Parse the container: magic bytes, footer location (trailing
    /// [payload][size: int32 LE][flags: int32 LE][magic]), JSON footer.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Decode` when `bytes` are shorter than 12 bytes or
    /// lack the magic at either end, when the footer is compressed or its size
    /// overruns the file, or when the footer is not the expected JSON.
    ///
    /// # Panics
    ///
    /// Does not panic on a 64-bit target: the `unwrap` is on the first four
    /// bytes of a slice of exactly four. Where `usize` has 32 bits, a footer
    /// size near `u32::MAX` overflows the sum that locates the footer.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, StorageError> {
        if bytes.len() < 12 || &bytes[..4] != MAGIC || &bytes[bytes.len() - 4..] != MAGIC {
            return Err(StorageError::Decode("puffin: bad magic bytes".into()));
        }
        // flags byte 0 bit 0 = compressed footer; others reserved
        if bytes[bytes.len() - 8..bytes.len() - 4] != [0; 4] {
            return Err(StorageError::Decode(
                "puffin: compressed footers are not supported".into(),
            ));
        }
        let size = u32::from_le_bytes(
            *bytes[bytes.len() - 12..bytes.len() - 8]
                .first_chunk::<4>()
                .unwrap(),
        ) as usize;
        let payload_start = bytes
            .len()
            .checked_sub(size + 12)
            .ok_or_else(|| StorageError::Decode("puffin: footer size overruns file".into()))?;
        let footer: FooterJson =
            serde_json::from_slice(&bytes[payload_start..payload_start + size])
                .map_err(|e| StorageError::Decode(format!("puffin footer: {e}")))?;
        Ok(PuffinFile {
            bytes,
            blobs: footer.blobs,
        })
    }

    #[must_use]
    pub fn blobs(&self) -> &[BlobJson] {
        &self.blobs
    }

    #[must_use]
    pub fn blob_properties(&self, idx: usize) -> &std::collections::BTreeMap<String, String> {
        &self.blobs[idx].properties
    }

    #[must_use]
    pub fn blob_type(&self, idx: usize) -> &str {
        &self.blobs[idx].blob_type
    }

    /// Raw payload of blob `idx` (still compressed if `compression_codec`
    /// says so — deletion-vector-v1 blobs are written uncompressed).
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Decode` when the blob is compressed or its offset
    /// and length do not lie inside the file.
    ///
    /// # Panics
    ///
    /// Panics when `idx` is not below the number of blobs.
    pub fn blob_payload(&self, idx: usize) -> Result<&'a [u8], StorageError> {
        let b = &self.blobs[idx];
        if b.compression_codec.is_some() {
            return Err(StorageError::Decode(format!(
                "puffin: unsupported blob compression {:?}",
                b.compression_codec
            )));
        }
        let start = crate::num::addressable(b.offset, "puffin blob offset")?;
        let end = start
            .checked_add(crate::num::addressable(b.length, "puffin blob length")?)
            .ok_or_else(|| StorageError::Decode("puffin: blob length overruns".into()))?;
        self.bytes
            .get(start..end)
            .ok_or_else(|| StorageError::Decode("puffin: blob range out of file".into()))
    }
}

/// Ordinary descriptor-free reads can encounter either standard framing
/// or the historical DV1 fixture. Both require an exact length and CRC.
///
/// # Errors
///
/// Returns `StorageError::Decode` when `payload` exceeds the supported size, is
/// too short, declares another length than it has, has neither magic, fails its
/// CRC, or holds bitmaps that are truncated, unordered or not portable Roaring
/// bitmaps.
pub fn decode_dv_payload(payload: &[u8]) -> Result<RoaringTreemap, StorageError> {
    if payload.len() as u64 > MAX_DV_BLOB_BYTES {
        return Err(StorageError::Decode(
            "dv: payload exceeds supported size".into(),
        ));
    }
    selected::decode_frame(payload, None, true)
}

/// Decode every `deletion-vector-v1` blob in the container.
///
/// # Errors
///
/// Fails as [`PuffinFile::parse`], [`PuffinFile::blob_payload`] and
/// [`decode_dv_payload`] do, and returns `StorageError::Decode` when a vector
/// names no data file or its cardinality property differs from the positions
/// decoded.
pub fn decode_dv_container(bytes: &[u8]) -> Result<Vec<DeletionVector>, StorageError> {
    let pf = PuffinFile::parse(bytes)?;
    let mut out = Vec::new();
    for i in 0..pf.blobs().len() {
        if pf.blob_type(i) != "deletion-vector-v1" {
            continue;
        }
        let referenced = pf
            .blob_properties(i)
            .get("referenced-data-file")
            .cloned()
            .ok_or_else(|| {
                StorageError::Decode("dv: blob has no referenced-data-file property".into())
            })?;
        let payload = pf.blob_payload(i)?;
        let positions = decode_dv_payload(payload)?;
        let cardinality = pf.blob_properties(i).get("cardinality");
        if (payload[4..8] == DV_MAGIC || cardinality.is_some())
            && cardinality.and_then(|s| s.parse::<u64>().ok()) != Some(positions.len())
        {
            return Err(StorageError::Decode(
                "dv: footer cardinality differs from decoded positions".into(),
            ));
        }
        out.push(DeletionVector {
            referenced_data_file: referenced,
            positions,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_puffin_bytes() -> Vec<u8> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        std::fs::read(
            dir.join("tests/fixtures/v3_dv_table/data")
                .read_dir()
                .expect("fixture data dir")
                .filter_map(std::result::Result::ok)
                .map(|e| e.path())
                .find(|p| p.extension().is_some_and(|x| x == "puffin"))
                .expect("fixture puffin file"),
        )
        .expect("read fixture puffin")
    }

    fn fixture_data_file_name() -> String {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        std::fs::read_dir(dir.join("tests/fixtures/v3_dv_table/data"))
            .expect("fixture data dir")
            .filter_map(std::result::Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|n| n.ends_with(".parquet"))
            .expect("fixture parquet name")
    }

    /// The hand-built legacy container selects positions 2 and 4 in one file.
    #[test]
    fn decodes_legacy_fixture_deletion_vector() {
        let referenced = fixture_data_file_name();
        let bytes = fixture_puffin_bytes();
        let dvs = decode_dv_container(&bytes).expect("decode container");
        assert_eq!(dvs.len(), 1, "one DV blob");
        assert!(
            dvs[0].referenced_data_file.ends_with(&referenced),
            "references the data file: {}",
            dvs[0].referenced_data_file
        );
        let expected: RoaringTreemap = [2u64, 4u64].into();
        assert_eq!(dvs[0].positions, expected);
    }

    #[test]
    #[cfg(feature = "host-integration")]
    fn descriptor_free_dv_checks_each_framing_before_bitmap_decode() {
        let fixture = fixture_puffin_bytes();
        let generated =
            encode_deletion_vector("target", 6, &[2_u64, 4].into_iter().collect()).unwrap();
        for bytes in [fixture.as_slice(), generated.bytes.as_slice()] {
            let file = PuffinFile::parse(bytes).unwrap();
            let payload = file.blob_payload(0).unwrap();
            assert_eq!(decode_dv_payload(payload).unwrap().len(), 2);
            for index in [4, payload.len() - 6, payload.len() - 1] {
                let mut changed = payload.to_vec();
                changed[index] ^= 1;
                assert!(decode_dv_payload(&changed).is_err(), "changed byte {index}");
            }
            assert!(decode_dv_payload(&payload[..payload.len() - 1]).is_err());
            let mut extended = payload.to_vec();
            extended.push(0);
            assert!(decode_dv_payload(&extended).is_err());
        }
    }

    /// The framed-payload contract: bad magic/lengths fail loudly, never
    /// silently yield an empty bitmap (a silent empty set would resurrect
    /// deleted rows).
    #[test]
    fn truncated_payload_is_a_loud_error() {
        let bytes = fixture_puffin_bytes();
        let pf = PuffinFile::parse(&bytes).expect("parse");
        let payload = pf.blob_payload(0).expect("payload");
        let short = &payload[..payload.len() - 8.min(payload.len())];
        assert!(decode_dv_payload(short).is_err(), "truncated must error");
    }
}
