use crate::scan::DeletionVectorDescriptor;
use crate::storage::{ReadInterrupt, StorageError, StorageIo};
use roaring::{RoaringBitmap, RoaringTreemap};

use super::{
    crc32, BlobJson, FooterJson, DV_MAGIC, MAGIC, MAX_DV_BLOB_BYTES, MAX_FOOTER_PAYLOAD_BYTES,
    MIN_DV_BLOB_BYTES,
};

const FOOTER_TRAILER_BYTES: u64 = 12;
const MAGIC_BYTES: u64 = MAGIC.len() as u64;

/// Directory of one enrolled Puffin object, retained for the current scan
/// admission so several selected deletion vectors can share its footer.
pub(crate) struct PuffinDvReader {
    io: StorageIo,
    key: String,
    blobs: Vec<BlobJson>,
}

impl PuffinDvReader {
    /// `skip_file_head`: open at the declared length without a HEAD (spec 23
    /// §5). The trailer's own range response names the object's length, which
    /// must be the declared one; a HEAD answers the same question otherwise.
    pub(crate) fn open(
        io: StorageIo,
        key: String,
        declared_file_size: u64,
        skip_file_head: bool,
    ) -> Result<Self, StorageError> {
        let too_short = || decode_error("puffin: object is too short");
        let differs = || decode_error("puffin: object size differs from the manifest");
        let (file_size, trailer) = if skip_file_head {
            if declared_file_size < 2 * MAGIC_BYTES + FOOTER_TRAILER_BYTES {
                return Err(too_short());
            }
            let trailer_start = declared_file_size - FOOTER_TRAILER_BYTES;
            let (trailer, meta) =
                io.get_range_with_meta(&key, trailer_start, FOOTER_TRAILER_BYTES)?;
            if meta.size != declared_file_size {
                return Err(differs());
            }
            (meta.size, trailer)
        } else {
            let file_size = io.stat_len(&key)?;
            if file_size != declared_file_size {
                return Err(differs());
            }
            if file_size < 2 * MAGIC_BYTES + FOOTER_TRAILER_BYTES {
                return Err(too_short());
            }
            let trailer_start = file_size - FOOTER_TRAILER_BYTES;
            (
                file_size,
                read_exact_range(&io, &key, trailer_start, FOOTER_TRAILER_BYTES)?,
            )
        };
        if trailer.len() as u64 != FOOTER_TRAILER_BYTES {
            return Err(decode_error("puffin: short object range"));
        }
        let trailer_start = file_size - FOOTER_TRAILER_BYTES;
        if &trailer[8..] != MAGIC {
            return Err(decode_error("puffin: invalid trailer magic"));
        }
        if trailer[4..8] != [0; 4] {
            return Err(decode_error("puffin: unsupported footer flags"));
        }
        let payload_size = u64::from(u32::from_le_bytes(trailer[..4].try_into().unwrap()));
        if payload_size > MAX_FOOTER_PAYLOAD_BYTES {
            return Err(decode_error("puffin: footer exceeds the byte limit"));
        }
        let footer_size = MAGIC_BYTES + payload_size;
        let footer_start = trailer_start
            .checked_sub(footer_size)
            .filter(|start| *start >= MAGIC_BYTES)
            .ok_or_else(|| decode_error("puffin: footer overruns object"))?;
        if read_exact_range(&io, &key, 0, MAGIC_BYTES)? != MAGIC {
            return Err(decode_error("puffin: invalid header magic"));
        }
        let footer = read_exact_range(&io, &key, footer_start, footer_size)?;
        if &footer[..MAGIC.len()] != MAGIC {
            return Err(decode_error("puffin: invalid footer magic"));
        }
        let FooterJson { mut blobs } = serde_json::from_slice(&footer[MAGIC.len()..])
            .map_err(|_| decode_error("puffin: invalid JSON footer"))?;
        // Sort by physical range to rule out overlaps and enable exact lookup
        // of the manifest-selected blobs without walking the entire directory.
        blobs.sort_unstable_by_key(|blob| (blob.offset, blob.length));
        let mut previous_end = MAGIC_BYTES;
        for blob in &blobs {
            previous_end = blob
                .offset
                .checked_add(blob.length)
                .filter(|end| blob.offset >= previous_end && *end <= footer_start)
                .ok_or_else(|| decode_error("puffin: invalid or overlapping blob ranges"))?;
        }
        Ok(Self { io, key, blobs })
    }

    // Only selected, adjacent vectors can share a read. Keep unrelated
    // bytes out of the request and cap a run at the single-blob ceiling.
    // The caller carries its own per-target state through the physical sort.
    pub(crate) fn read_selected<T>(
        &self,
        entries: &mut [(DeletionVectorDescriptor<'_>, T)],
        mut accept: impl FnMut(&str, &T, RoaringTreemap) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        for (dv, _) in entries.iter() {
            self.validate(dv.target, dv.offset, dv.length, dv.cardinality)?;
        }
        entries.sort_unstable_by_key(|(dv, _)| dv.offset);
        let mut remaining = &*entries;
        while let Some((first, _)) = remaining.first() {
            let mut length = first.length;
            let mut count = 1;
            for (dv, _) in &remaining[1..] {
                if first.offset.checked_add(length) != Some(dv.offset)
                    || dv.length > MAX_DV_BLOB_BYTES - length
                {
                    break;
                }
                length += dv.length;
                count += 1;
            }
            let bytes = read_exact_range(&self.io, &self.key, first.offset, length)?;
            let mut rest = bytes.as_slice();
            for (dv, state) in &remaining[..count] {
                let frame = usize::try_from(dv.length)
                    .ok()
                    .and_then(|length| take(&mut rest, length))
                    .ok_or_else(|| decode_error("puffin: short vector range"))?;
                let positions = self.decode(frame, dv.cardinality)?;
                accept(dv.target, state, positions)?;
            }
            remaining = &remaining[count..];
        }
        Ok(())
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn read_dv(
        &self,
        referenced_data_file: &str,
        offset: u64,
        length: u64,
        cardinality: u64,
    ) -> Result<RoaringTreemap, StorageError> {
        self.validate(referenced_data_file, offset, length, cardinality)?;
        let bytes = read_exact_range(&self.io, &self.key, offset, length)?;
        self.decode(&bytes, cardinality)
    }

    fn validate(
        &self,
        referenced_data_file: &str,
        offset: u64,
        length: u64,
        cardinality: u64,
    ) -> Result<(), StorageError> {
        if !(MIN_DV_BLOB_BYTES..=MAX_DV_BLOB_BYTES).contains(&length) {
            return Err(decode_error(
                "dv: blob size is outside the supported bounds",
            ));
        }
        let index = self
            .blobs
            .binary_search_by_key(&(offset, length), |blob| (blob.offset, blob.length))
            .map_err(|_| {
                decode_error("dv: manifest blob range is absent from the Puffin footer")
            })?;
        let blob = &self.blobs[index];
        if blob.blob_type != "deletion-vector-v1"
            || blob
                .properties
                .get("referenced-data-file")
                .map(String::as_str)
                != Some(referenced_data_file)
        {
            return Err(decode_error(
                "dv: Puffin footer type or data file differs from the manifest",
            ));
        }
        if blob.compression_codec.is_some() {
            return Err(decode_error("dv: unsupported blob compression"));
        }
        let footer_cardinality = blob
            .properties
            .get("cardinality")
            .and_then(|value| value.parse::<u64>().ok());
        if footer_cardinality != Some(cardinality) {
            return Err(decode_error(
                "dv: Puffin footer cardinality differs from the manifest",
            ));
        }
        Ok(())
    }

    fn decode(&self, bytes: &[u8], cardinality: u64) -> Result<RoaringTreemap, StorageError> {
        let positions = decode_checked_dv(bytes, self.io.read_interrupt())?;
        if positions.len() != cardinality {
            return Err(decode_error(
                "dv: decoded cardinality differs from the manifest",
            ));
        }
        Ok(positions)
    }
}

fn read_exact_range(
    io: &StorageIo,
    key: &str,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, StorageError> {
    let bytes = io.get_range(key, offset, length)?;
    if bytes.len() as u64 != length {
        return Err(decode_error("puffin: short object range"));
    }
    Ok(bytes)
}

fn decode_error(message: impl Into<String>) -> StorageError {
    StorageError::Decode(message.into())
}

fn decode_checked_dv(
    payload: &[u8],
    interrupt: Option<&ReadInterrupt>,
) -> Result<RoaringTreemap, StorageError> {
    decode_frame(payload, interrupt, false)
}

pub(super) fn decode_frame(
    payload: &[u8],
    interrupt: Option<&ReadInterrupt>,
    allow_historical: bool,
) -> Result<RoaringTreemap, StorageError> {
    interrupt.map_or(Ok(()), ReadInterrupt::check)?;
    if (payload.len() as u64) < MIN_DV_BLOB_BYTES {
        return Err(decode_error("dv: payload is too short"));
    }
    let (body, crc) = payload.split_at(payload.len() - 4);
    let length = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
    if length != body.len() - 4 {
        return Err(decode_error("dv: invalid payload length"));
    }
    let covered = if body[4..8] == DV_MAGIC {
        &body[4..]
    } else if allow_historical && &body[4..8] == b"DV1\n" {
        // The hand-built fixture checksummed only the bitmap data.
        &body[8..]
    } else {
        return Err(decode_error("dv: invalid magic"));
    };
    if crc32(covered) != u32::from_be_bytes(crc.try_into().unwrap()) {
        return Err(decode_error("dv: CRC mismatch"));
    }
    let bitmap_count = u64::from_le_bytes(body[8..16].try_into().unwrap());
    let mut vector = &body[16..];
    // An empty portable bitmap occupies eight bytes, in addition to its
    // four-byte high key. Bound the loop by bytes present in the blob.
    if bitmap_count > (vector.len() / 12) as u64 {
        return Err(decode_error("dv: bitmap count exceeds payload"));
    }
    let mut previous_key = None;
    let mut bitmaps = Vec::new();
    for _ in 0..bitmap_count {
        interrupt.map_or(Ok(()), ReadInterrupt::check)?;
        let key = read_u32(&mut vector).ok_or_else(|| decode_error("dv: truncated bitmap key"))?;
        if key > i32::MAX as u32 || previous_key.is_some_and(|previous| previous >= key) {
            return Err(decode_error("dv: invalid or unordered bitmap key"));
        }
        let bitmap_bytes = portable_bitmap_bytes(vector)
            .ok_or_else(|| decode_error("dv: invalid portable bitmap layout"))?;
        let bitmap = RoaringBitmap::deserialize_from(&vector[..bitmap_bytes])
            .map_err(|error| decode_error(format!("dv: roaring decode: {error}")))?;
        if !bitmap.is_empty() {
            bitmaps.push((key, bitmap));
        }
        vector = &vector[bitmap_bytes..];
        previous_key = Some(key);
    }
    if !vector.is_empty() {
        return Err(decode_error("dv: trailing bytes after the position vector"));
    }
    interrupt.map_or(Ok(()), ReadInterrupt::check)?;
    Ok(RoaringTreemap::from_bitmaps(bitmaps))
}

/// Validate a portable Roaring bitmap's consumed extent, container offsets
/// and declared run cardinalities. Roaring's checked deserializer verifies
/// the stored sets themselves but skips offsets and run cardinality fields.
/// Checking the layout first ties its allocation counts to bytes present in
/// the bounded payload. Each retained run stores its two endpoints.
fn portable_bitmap_bytes(bytes: &[u8]) -> Option<usize> {
    const COOKIE_NO_RUN: u32 = 12346;
    const COOKIE_RUN: u16 = 12347;
    const RUN_OFFSET_THRESHOLD: usize = 4;
    const MAX_ARRAY_CARDINALITY: usize = 4096;
    const BITMAP_CONTAINER_BYTES: usize = 8192;

    let mut remaining = bytes;
    let cookie = read_u32(&mut remaining)?;
    let (containers, run_flags) = if cookie == COOKIE_NO_RUN {
        let containers = read_u32(&mut remaining)? as usize;
        if containers > usize::from(u16::MAX) + 1 {
            return None;
        }
        (containers, &[][..])
    } else if cookie & 0xffff == u32::from(COOKIE_RUN) {
        let containers = 1 + (cookie >> 16) as usize;
        (containers, take(&mut remaining, containers.div_ceil(8))?)
    } else {
        return None;
    };
    let descriptions = take(&mut remaining, containers * 4)?;
    let offsets = if run_flags.is_empty() || containers >= RUN_OFFSET_THRESHOLD {
        take(&mut remaining, containers * 4)?
    } else {
        &[]
    };
    let (descriptions, _) = descriptions.as_chunks::<4>();
    let (offsets, _) = offsets.as_chunks::<4>();
    for (index, entry) in descriptions.iter().enumerate() {
        if offsets.get(index).is_some_and(|offset| {
            u32::from_le_bytes(*offset) as usize != bytes.len() - remaining.len()
        }) {
            return None;
        }
        let cardinality = 1 + usize::from(u16::from_le_bytes([entry[2], entry[3]]));
        if !run_flags.is_empty() && run_flags[index / 8] & (1 << (index % 8)) != 0 {
            let runs = usize::from(u16::from_le_bytes(
                take(&mut remaining, 2)?.try_into().unwrap(),
            ));
            let (run_data, _) = take(&mut remaining, runs * 4)?.as_chunks::<4>();
            let count = run_data
                .iter()
                .map(|run| 1 + usize::from(u16::from_le_bytes([run[2], run[3]])))
                .sum::<usize>();
            if count != cardinality {
                return None;
            }
        } else {
            let length = if cardinality <= MAX_ARRAY_CARDINALITY {
                cardinality * 2
            } else {
                BITMAP_CONTAINER_BYTES
            };
            take(&mut remaining, length)?;
        }
    }
    Some(bytes.len() - remaining.len())
}

fn take<'a>(bytes: &mut &'a [u8], length: usize) -> Option<&'a [u8]> {
    let (prefix, rest) = bytes.split_at_checked(length)?;
    *bytes = rest;
    Some(prefix)
}

fn read_u32(bytes: &mut &[u8]) -> Option<u32> {
    Some(u32::from_le_bytes(take(bytes, 4)?.try_into().unwrap()))
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use crate::storage::ReadCancellation;

    use super::*;

    const TRINO: &[u8] = include_bytes!(
        "../../tests/fixtures/v3_dv_trino/data/dv-20261120_214858_00026_ex4ny-9c4239f4-3360-4a90-8410-10f9ee652cde.puffin"
    );

    fn frame_dv(vector: &[u8]) -> Vec<u8> {
        let length = u32::try_from(4 + vector.len()).unwrap();
        let mut payload = length.to_be_bytes().to_vec();
        payload.extend_from_slice(&[0xd1, 0xd3, 0x39, 0x64]);
        payload.extend_from_slice(vector);
        payload.extend_from_slice(&crc32(&payload[4..]).to_be_bytes());
        payload
    }

    #[test]
    fn checked_payload_rejects_invalid_framing_and_bitmap_metadata() {
        let payload = &TRINO[4..48];
        assert_eq!(decode_checked_dv(payload, None).unwrap(), [2, 4].into());

        let mut bad_crc = payload.to_vec();
        bad_crc[43] ^= 0x01;
        let mut bad_magic = payload.to_vec();
        bad_magic[4] ^= 0x01;
        let recomputed_crc = crc32(&bad_magic[4..40]);
        bad_magic[40..44].copy_from_slice(&recomputed_crc.to_be_bytes());
        let mut bad_bitmap_offset = payload[8..40].to_vec();
        bad_bitmap_offset[24] ^= 0x01;
        let mut signed_key = payload[8..40].to_vec();
        signed_key[11] = 0x80;
        let mut extra_byte = payload[8..40].to_vec();
        extra_byte.push(0);
        for invalid in [
            bad_crc,
            bad_magic,
            frame_dv(&bad_bitmap_offset),
            frame_dv(&signed_key),
            frame_dv(&extra_byte),
            payload[..43].to_vec(),
        ] {
            assert!(
                matches!(
                    decode_checked_dv(&invalid, None),
                    Err(StorageError::Decode(_))
                ),
                "accepted invalid payload {invalid:02x?}"
            );
        }
    }

    #[test]
    fn checked_payload_keeps_dense_roaring_runs_and_sparse_high_keys() {
        const CONTAINERS: u32 = 4096;
        const RUNS_PER_CONTAINER: u32 = 4;
        const RUN_LENGTH: u32 = 16_000;
        let mut dense = RoaringBitmap::new();
        for container in 0..CONTAINERS {
            for run in 0..RUNS_PER_CONTAINER {
                let start = (container << 16) + (run << 14);
                dense.insert_range(start..start + RUN_LENGTH);
            }
        }
        dense.optimize();
        let source = RoaringTreemap::from_bitmaps([
            (0, RoaringBitmap::new()),
            (2, dense.clone()),
            (7, dense.clone()),
            (120, dense),
        ]);
        let mut vector = Vec::new();
        source.serialize_into(&mut vector).unwrap();
        let decoded = decode_checked_dv(&frame_dv(&vector), None).unwrap();
        let positions_per_key = u64::from(CONTAINERS * RUNS_PER_CONTAINER * RUN_LENGTH);
        let last_position_in_key = (CONTAINERS << 16) - (1 << 14) + RUN_LENGTH - 1;
        assert_eq!(decoded.len(), 3 * positions_per_key);
        assert_eq!(
            decoded.max(),
            Some((120 << 32) + u64::from(last_position_in_key))
        );
        assert!(decoded.contains(2 << 32));
        assert!(!decoded.contains(1 << 32));
        assert!(decoded.serialized_size() < 320 * 1024);
        assert_eq!(decoded.bitmaps().count(), 3);
        for (_, bitmap) in decoded.bitmaps() {
            let statistics = bitmap.statistics();
            assert_eq!(statistics.n_run_containers, CONTAINERS);
            assert_eq!(statistics.n_values_run_containers, positions_per_key);
        }
    }

    #[test]
    fn checked_payload_rejects_mismatched_run_cardinality() {
        // The library verifies the runs themselves but ignores their declared
        // cardinality in the descriptor. Alter it while keeping the run.
        let mut bad_run_cardinality = 1u64.to_le_bytes().to_vec();
        bad_run_cardinality.extend_from_slice(&0u32.to_le_bytes());
        bad_run_cardinality.extend_from_slice(&[0x3b, 0x30, 0, 0, 1]);
        bad_run_cardinality.extend_from_slice(&[0, 0, 2, 0]); // key 0, three values
        bad_run_cardinality.extend_from_slice(&[1, 0, 0, 0, 3, 0]); // run of four
        assert!(matches!(
            decode_checked_dv(&frame_dv(&bad_run_cardinality), None),
            Err(StorageError::Decode(_))
        ));
    }

    #[test]
    fn probe_interrupts_before_decoding_the_next_bitmap() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static CHECKS: AtomicUsize = AtomicUsize::new(0);
        extern "C" fn interrupt_after_first_bitmap() -> bool {
            // The checks before framing and before the first bitmap succeed.
            CHECKS.fetch_add(1, Ordering::Relaxed) >= 2
        }

        let mut vector = TRINO[12..44].to_vec();
        vector[..8].copy_from_slice(&2u64.to_le_bytes());
        vector.extend_from_slice(&u32::MAX.to_le_bytes());
        vector.extend_from_slice(&[0; 8]);
        let payload = frame_dv(&vector);
        assert!(matches!(
            decode_checked_dv(&payload, None),
            Err(StorageError::Decode(reason)) if reason == "dv: invalid or unordered bitmap key"
        ));
        let interrupt = ReadInterrupt::Probe(interrupt_after_first_bitmap);
        let result = decode_checked_dv(&payload, Some(&interrupt));
        assert_eq!(CHECKS.load(Ordering::Relaxed), 3, "{result:?}");
        assert!(
            matches!(result, Err(StorageError::ReadInterrupted)),
            "{result:?}"
        );
    }

    const TRINO_TARGET: &str = "s3://warehouse/trino_v3-cdb345082a0747418ac2e79892c813dd/data/20261120_214856_00025_ex4ny-07990454-7cad-4bd2-92a7-081369ce0042.parquet";
    const OTHER_TARGET: &str = "s3://bucket/table/other.parquet";
    const KEY: &str = "table/delete.puffin";

    fn local_fixture() -> (tempfile::TempDir, StorageIo) {
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = crate::storage::Location::Local {
            root: dir.path().display().to_string(),
        };
        let io = StorageIo::open(&location, None).unwrap();
        (dir, io)
    }

    #[test]
    fn encoded_dv_matches_trino_payload_and_required_footer_fields() {
        let encoded =
            crate::puffin::encode_deletion_vector(TRINO_TARGET, 5, &[2, 4].into()).unwrap();
        assert_eq!(
            (
                encoded.content_offset,
                encoded.content_size_in_bytes,
                encoded.cardinality
            ),
            (4, 44, 2)
        );
        assert_eq!(&encoded.bytes[..48], &TRINO[..48]);
        assert_eq!(&encoded.bytes[48..52], MAGIC);
        let trailer = encoded.bytes.len() - 12;
        assert_eq!(
            u32::from_le_bytes(encoded.bytes[trailer..trailer + 4].try_into().unwrap()) as usize,
            trailer - 52
        );
        assert_eq!(&encoded.bytes[trailer + 4..], b"\0\0\0\0PFA1");
        let footer: serde_json::Value =
            serde_json::from_slice(&encoded.bytes[52..trailer]).unwrap();
        assert_eq!(
            footer["blobs"],
            serde_json::json!([blob(TRINO_TARGET, 4, 44, "2")])
        );
    }

    #[test]
    fn encoded_dv_reads_dense_runs_and_sparse_high_keys() {
        let target = "s3://bucket/table/a\"b.parquet";
        let mut dense = RoaringBitmap::new();
        dense.insert_range(0..1_000_000);
        dense.optimize();
        let positions = RoaringTreemap::from_bitmaps([
            (0, dense),
            (i32::MAX as u32, [u32::MAX - 1].into()),
            (u32::MAX, RoaringBitmap::new()),
        ]);
        let encoded =
            crate::puffin::encode_deletion_vector(target, i64::MAX as u64, &positions).unwrap();
        assert!(encoded.content_size_in_bytes < 1024);
        assert_eq!(encoded.cardinality, 1_000_001);
        let (_dir, io) = local_fixture();
        let file_size = encoded.bytes.len() as u64;
        io.put_bytes(KEY, encoded.bytes).unwrap();
        let reader = PuffinDvReader::open(io, KEY.into(), file_size, false).unwrap();
        let decoded = reader
            .read_dv(
                target,
                encoded.content_offset,
                encoded.content_size_in_bytes,
                encoded.cardinality,
            )
            .unwrap();
        assert_eq!(decoded.len(), positions.len());
        assert_eq!(decoded.max(), positions.max());
        assert_eq!(decoded.bitmaps().count(), 2);
        for (key, bitmap) in decoded.bitmaps() {
            assert_eq!(
                Some((key, bitmap)),
                positions.bitmaps().find(|(k, _)| *k == key)
            );
        }
    }

    #[test]
    fn encoded_dv_rejects_invalid_inputs_and_resource_overruns() {
        use crate::puffin::encode_deletion_vector;
        for (target, row_count, positions) in [
            ("", 1, [0].into()),
            (TRINO_TARGET, 1, RoaringTreemap::new()),
            (TRINO_TARGET, 0, [0].into()),
            (TRINO_TARGET, 5, [0, 5].into()),
            (TRINO_TARGET, 1u64 << 63, [0].into()),
            (TRINO_TARGET, u64::MAX, [1u64 << 63].into()),
        ] {
            assert!(encode_deletion_vector(target, row_count, &positions).is_err());
        }
        // JSON escaping alone puts this location over the footer limit.
        let escaped = "\"".repeat(usize::try_from(MAX_FOOTER_PAYLOAD_BYTES).unwrap() / 2);
        assert!(encode_deletion_vector(&escaped, 1, &[0].into()).is_err());
        let bitmap: RoaringBitmap = (0..8194).step_by(2).collect();
        let positions = RoaringTreemap::from_bitmaps((0..2048).map(|key| (key, bitmap.clone())));
        assert!(positions.serialized_size() > usize::try_from(MAX_DV_BLOB_BYTES).unwrap());
        assert!(encode_deletion_vector(TRINO_TARGET, i64::MAX as u64, &positions).is_err());
    }

    #[test]
    fn selects_trino_blob_by_exact_manifest_coordinates() {
        let (_dir, io) = local_fixture();
        let size = TRINO.len() as u64;
        io.put_bytes(KEY, TRINO.to_vec()).unwrap();
        assert!(matches!(
            PuffinDvReader::open(io.clone(), KEY.into(), size + 1, false),
            Err(StorageError::Decode(_))
        ));
        let token = ReadCancellation::default();
        let io = io.with_cancellation(token.clone());
        let reader = PuffinDvReader::open(io.clone(), KEY.into(), size, false).unwrap();
        assert_eq!(
            reader.read_dv(TRINO_TARGET, 4, 44, 2).unwrap(),
            [2, 4].into()
        );
        for (target, offset, length, cardinality) in [
            (OTHER_TARGET, 4, 44, 2),
            (TRINO_TARGET, 5, 44, 2),
            (TRINO_TARGET, 4, 43, 2),
            (TRINO_TARGET, 4, 44, 3),
            (TRINO_TARGET, 4, MAX_DV_BLOB_BYTES + 1, 2),
        ] {
            assert!(matches!(
                reader.read_dv(target, offset, length, cardinality),
                Err(StorageError::Decode(_))
            ));
        }
        token.cancel();
        assert!(matches!(
            reader.read_dv(TRINO_TARGET, 4, 44, 2),
            Err(StorageError::ReadInterrupted)
        ));
        assert!(matches!(
            PuffinDvReader::open(io, KEY.into(), size, false),
            Err(StorageError::ReadInterrupted)
        ));
    }

    fn blob(target: &str, offset: u64, length: u64, cardinality: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "deletion-vector-v1",
            "fields": [],
            "snapshot-id": -1,
            "sequence-number": -1,
            "offset": offset,
            "length": length,
            "properties": {"referenced-data-file": target, "cardinality": cardinality}
        })
    }

    fn append_footer(bytes: &mut Vec<u8>, blobs: &[serde_json::Value]) {
        let footer = serde_json::to_vec(&serde_json::json!({"blobs": blobs})).unwrap();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&footer);
        bytes.extend_from_slice(&u32::try_from(footer.len()).unwrap().to_le_bytes());
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(MAGIC);
    }

    #[test]
    fn rejects_malformed_footer_ranges_flags_and_selected_blob() {
        let (_dir, io) = local_fixture();
        let trailer = TRINO.len() - usize::try_from(FOOTER_TRAILER_BYTES).unwrap();
        let footer = 48;
        for index in [0, footer, trailer + 4, trailer + 6, TRINO.len() - 1] {
            let mut malformed = TRINO.to_vec();
            malformed[index] ^= 1;
            let size = malformed.len() as u64;
            io.put_bytes(KEY, malformed).unwrap();
            assert!(matches!(
                PuffinDvReader::open(io.clone(), KEY.into(), size, false),
                Err(StorageError::Decode(_))
            ));
        }
        let mut oversized = TRINO.to_vec();
        oversized[trailer..trailer + 4].copy_from_slice(
            &u32::try_from(MAX_FOOTER_PAYLOAD_BYTES + 1)
                .unwrap()
                .to_le_bytes(),
        );
        io.put_bytes(KEY, oversized).unwrap();
        assert!(matches!(
            PuffinDvReader::open(io.clone(), KEY.into(), TRINO.len() as u64, false),
            Err(StorageError::Decode(_))
        ));

        for malformed in [
            blob(TRINO_TARGET, 4, 45, "2"),
            blob(TRINO_TARGET, u64::MAX, 44, "2"),
        ] {
            let mut bytes = TRINO[..footer].to_vec();
            append_footer(&mut bytes, &[malformed]);
            let size = bytes.len() as u64;
            io.put_bytes(KEY, bytes).unwrap();
            assert!(matches!(
                PuffinDvReader::open(io.clone(), KEY.into(), size, false),
                Err(StorageError::Decode(_))
            ));
        }
        let mut duplicate = TRINO[..footer].to_vec();
        let valid_blob = blob(TRINO_TARGET, 4, 44, "2");
        append_footer(&mut duplicate, &[valid_blob.clone(), valid_blob]);
        let size = duplicate.len() as u64;
        io.put_bytes(KEY, duplicate).unwrap();
        assert!(matches!(
            PuffinDvReader::open(io.clone(), KEY.into(), size, false),
            Err(StorageError::Decode(_))
        ));

        let mut bad_codec = blob(TRINO_TARGET, 4, 44, "2");
        bad_codec["compression-codec"] = serde_json::json!("zstd");
        let mut missing_cardinality = blob(TRINO_TARGET, 4, 44, "2");
        missing_cardinality["properties"]
            .as_object_mut()
            .unwrap()
            .remove("cardinality");
        for (blob, declared_cardinality) in [
            (bad_codec, 2),
            (missing_cardinality, 2),
            (blob(TRINO_TARGET, 4, 44, "3"), 3),
        ] {
            let mut bytes = TRINO[..footer].to_vec();
            append_footer(&mut bytes, &[blob]);
            let size = bytes.len() as u64;
            io.put_bytes(KEY, bytes).unwrap();
            let reader = PuffinDvReader::open(io.clone(), KEY.into(), size, false).unwrap();
            assert!(matches!(
                reader.read_dv(TRINO_TARGET, 4, 44, declared_cardinality),
                Err(StorageError::Decode(_))
            ));
        }
    }

    /// The object and its origin for the wire tests: a Puffin file with two
    /// selectable vectors, served range by range on loopback.
    struct EnrolledFixture {
        server: std::sync::Arc<tiny_http::Server>,
        io: StorageIo,
        bytes: Vec<u8>,
        footer_start: usize,
    }

    impl EnrolledFixture {
        fn new() -> Self {
            use crate::storage::{Location, S3Options};
            use tiny_http::Server;

            let mut bytes = MAGIC.to_vec();
            bytes.extend_from_slice(&[0; 44]); // unrelated deletion vector with invalid bytes
            bytes.extend_from_slice(&TRINO[4..48]);
            bytes.extend_from_slice(&TRINO[4..48]);
            let footer_start = bytes.len();
            append_footer(
                &mut bytes,
                &[
                    blob("s3://bucket/table/unselected.parquet", 4, 44, "2"),
                    blob(TRINO_TARGET, 48, 44, "2"),
                    blob(OTHER_TARGET, 92, 44, "2"),
                ],
            );
            let server = std::sync::Arc::new(Server::http("127.0.0.1:0").unwrap());
            let io = StorageIo::open_bound_s3(
                &Location::S3 {
                    bucket: "bucket".into(),
                    key: KEY.into(),
                },
                &S3Options {
                    endpoint: Some(format!("http://{}", server.server_addr())),
                    region: Some("us-east-1".into()),
                    access_key_id: Some("test-key".into()),
                    secret_access_key: Some("test-secret".into()),
                    path_style: true,
                },
            )
            .unwrap();
            Self {
                server,
                io,
                bytes,
                footer_start,
            }
        }

        fn size(&self) -> usize {
            self.bytes.len()
        }

        fn trailer_start(&self) -> usize {
            self.size() - usize::try_from(FOOTER_TRAILER_BYTES).unwrap()
        }

        /// Answer `expected`: a HEAD (None) or the range `bytes=start-end`
        /// the request asked for. A range past the object is clipped, as a
        /// store clips it. Every reply names the object's true length.
        fn respond(
            request: tiny_http::Request,
            expected: Option<std::ops::Range<usize>>,
            object: &[u8],
        ) {
            use tiny_http::{Header, Method, Response};

            let url = request.url();
            assert_eq!(url, "/bucket/table/delete.puffin");
            let range = request
                .headers()
                .iter()
                .find(|header| header.field.equiv("Range"));
            let reply = if let Some(expected) = expected {
                assert_eq!(request.method(), &Method::Get);
                let (start, end) = (expected.start, expected.end - 1);
                assert_eq!(
                    range.unwrap().value.as_str(),
                    format!("bytes={start}-{end}")
                );
                let clipped = expected.end.min(object.len());
                Response::from_data(object[expected.start..clipped].to_vec())
                    .with_status_code(206)
                    .with_header(
                        Header::from_bytes(
                            "Content-Range",
                            format!("bytes {start}-{}/{}", clipped - 1, object.len()),
                        )
                        .unwrap(),
                    )
            } else {
                assert_eq!(request.method(), &Method::Head);
                assert!(range.is_none());
                Response::from_data(object.to_vec())
            };
            request
                .respond(
                    reply
                        .with_header(Header::from_bytes("ETag", "\"fixture\"").unwrap())
                        .with_header(
                            Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT")
                                .unwrap(),
                        ),
                )
                .unwrap();
        }
    }

    /// With a HEAD the sequence is HEAD, trailer, magic, footer, two vectors.
    /// Without one (spec 23 §5) it is the same minus the HEAD: the trailer's
    /// range stands in for it.
    #[test]
    fn enrolled_reader_fetches_only_selected_puffin_ranges() {
        use std::time::Duration;

        for skip_file_head in [false, true] {
            let fixture = EnrolledFixture::new();
            let (size, footer_start, trailer_start) = (
                fixture.size(),
                fixture.footer_start,
                fixture.trailer_start(),
            );
            let server = fixture.server.clone();
            let bytes = fixture.bytes.clone();
            let responder = std::thread::spawn(move || {
                let mut expected = vec![
                    Some(trailer_start..size),
                    Some(0..4),
                    Some(footer_start..trailer_start),
                    Some(48..136),
                ];
                if !skip_file_head {
                    expected.insert(0, None);
                }
                for expected in expected {
                    let request = server
                        .recv_timeout(Duration::from_secs(4))
                        .unwrap()
                        .unwrap();
                    if expected == Some(48..136) {
                        let range = request
                            .headers()
                            .iter()
                            .find(|h| h.field.equiv("Range"))
                            .unwrap()
                            .value
                            .as_str()
                            .to_owned();
                        if range != "bytes=48-135" {
                            request.respond(tiny_http::Response::empty(403)).unwrap();
                            panic!("expected one selected range, received {range}");
                        }
                    }
                    EnrolledFixture::respond(request, expected, &bytes);
                }
                assert!(server
                    .recv_timeout(Duration::from_millis(100))
                    .unwrap()
                    .is_none());
            });
            let reader =
                PuffinDvReader::open(fixture.io.clone(), KEY.into(), size as u64, skip_file_head)
                    .unwrap();
            let mut selected = [(OTHER_TARGET, 92), (TRINO_TARGET, 48)].map(|(target, offset)| {
                (
                    DeletionVectorDescriptor {
                        target,
                        offset,
                        file_size: size as u64,
                        length: 44,
                        cardinality: 2,
                    },
                    target,
                )
            });
            let mut seen = 0;
            reader
                .read_selected(&mut selected, |target, expected, positions| {
                    assert_eq!(target, *expected);
                    assert_eq!(positions, [2, 4].into());
                    seen += 1;
                    Ok(())
                })
                .unwrap();
            assert_eq!(seen, 2);
            responder.join().unwrap();
        }
    }

    /// Without a HEAD the declared size is checked against the length the
    /// trailer's own response names. A different length is the manifest
    /// error, after that one request and before any other.
    #[test]
    fn trailer_range_supplies_the_declared_size_check_without_a_head() {
        use std::time::Duration;

        let fixture = EnrolledFixture::new();
        let size = fixture.size();
        let server = fixture.server.clone();
        let bytes = fixture.bytes.clone();
        let responder = std::thread::spawn(move || {
            let request = server
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .unwrap();
            // the trailer where the manifest misplaces it: past the object
            let misplaced = size + 1 - usize::try_from(FOOTER_TRAILER_BYTES).unwrap();
            EnrolledFixture::respond(request, Some(misplaced..size + 1), &bytes);
            assert!(server
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .is_none());
        });
        let error = PuffinDvReader::open(fixture.io.clone(), KEY.into(), size as u64 + 1, true)
            .err()
            .expect("a declared size that differs from the object is refused");
        assert!(
            matches!(&error, StorageError::Decode(message) if message.contains("differs from the manifest")),
            "{error}"
        );
        responder.join().unwrap();
    }
}
