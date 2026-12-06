//! Bounded first-batch reads for explicitly demanded Parquet ranges.

use std::ops::Range;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::ParquetMetaData;
use parquet::DecodeResult;

use super::RangedReader;
use crate::storage::StorageError;

const BATCH_ROWS: i64 = 1024;
const MAX_COMPRESSED_BYTES: u64 = 64 * 1024;
const MAX_PARALLEL_RANGES: usize = 4;

pub(super) struct CoalescedRead {
    decoder: ParquetPushDecoder,
    ranges: Vec<Range<u64>>,
    windows: Vec<Range<u64>>,
    rows: usize,
}

impl CoalescedRead {
    pub(super) fn prepare(
        reader: &RangedReader,
        metadata: &Arc<ParquetMetaData>,
        projection: ProjectionMask,
        skip_arrow_metadata: bool,
        parallel_small_ranges: bool,
        group_index: usize,
    ) -> Option<Self> {
        // The existing reader decodes this entire group in its first batch.
        // Other layouts may read only some pages before LIMIT or cancellation.
        let group = metadata.row_groups().get(group_index)?;
        let rows = group.num_rows();
        if !(1..=BATCH_ROWS).contains(&rows)
            || (metadata.num_row_groups() == 1 && metadata.file_metadata().num_rows() != rows)
        {
            return None;
        }

        // The ordinary page reader can skip legacy index-page bytes. The
        // push decoder's chunk demand alone cannot establish byte parity.
        if group
            .columns()
            .iter()
            .any(|column| column.index_page_offset().is_some())
        {
            return None;
        }

        // Task handles are fresh. A footer stream can still have populated
        // its read-ahead window, in which case keep its existing ownership.
        // The footer-wide index validates signed offsets, overlap and object
        // boundaries. The selected group retains its original file index.
        let validated = reader.ahead.projected_chunks.get()?;
        let footer_start = *reader.ahead.footer_start.get()?;
        let mut ranges = Vec::new();
        for (leaf, column) in group.columns().iter().enumerate() {
            if projection.leaf_included(leaf) {
                // Invalid extents invalidate the file-wide index.
                if validated.is_empty() {
                    return None;
                }
                let (start, size) = column.byte_range();
                let range = start..start.checked_add(size)?;
                if range.start < 4 || range.end > footer_start {
                    return None;
                }
                let index = validated
                    .binary_search_by_key(&start, |entry| entry.start)
                    .ok()?;
                if validated[index] != range {
                    return None;
                }
                ranges.push(range);
            }
        }
        ranges.sort_unstable_by_key(|range| range.start);
        if ranges.len() < 2 || !reader.ahead.windows.lock().unwrap().is_empty() {
            return None;
        }

        let mut windows: Vec<Range<u64>> = Vec::new();
        let mut bytes = 0;
        for range in &ranges {
            bytes += range.end - range.start;
            if bytes > MAX_COMPRESSED_BYTES {
                return None;
            }
            if let Some(last) = windows.last_mut().filter(|last| last.end == range.start) {
                last.end = range.end;
            } else if windows.is_empty()
                || (parallel_small_ranges && windows.len() < MAX_PARALLEL_RANGES)
            {
                windows.push(range.clone());
            } else {
                return None;
            }
        }

        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(skip_arrow_metadata);
        let mut decoder =
            ParquetPushDecoderBuilder::try_new_decoder_with_options(metadata.clone(), options)
                .ok()?
                .with_row_groups(vec![group_index])
                .with_projection(projection)
                .build()
                .ok()?;
        let DecodeResult::NeedsData(due) = decoder.try_decode().ok()? else {
            return None;
        };
        // The decoder must request the whole proved union now. Its metadata
        // extent alone is insufficient to authorize a larger physical read.
        if due != ranges {
            return None;
        }
        Some(Self {
            decoder,
            ranges: due,
            windows,
            rows: usize::try_from(rows).ok()?,
        })
    }

    pub(super) fn read(mut self, reader: &RangedReader) -> Result<RecordBatch, StorageError> {
        // The chosen union costs at most 64 KiB per active reader. Every
        // column slice borrows the same allocation until the decoder drops it.
        let data = match self.windows.as_slice() {
            [window] => vec![Bytes::from(
                reader.fetch(window.clone(), super::ParquetRangePath::Coalesced)?,
            )],
            windows => reader.fetch_small_ranges(windows)?,
        };
        let mut parts = Vec::with_capacity(self.ranges.len());
        let mut ranges = self.ranges.iter().peekable();
        for (window, bytes) in self.windows.iter().zip(data) {
            while let Some(range) = ranges.next_if(|range| range.end <= window.end) {
                let start = (range.start - window.start) as usize;
                let end = (range.end - window.start) as usize;
                parts.push(bytes.slice(start..end));
            }
        }
        self.decoder
            .push_ranges(self.ranges, parts)
            .map_err(|e| StorageError::Decode(e.to_string()))?;
        match self.decoder.try_decode() {
            Ok(DecodeResult::Data(batch)) if batch.num_rows() == self.rows => Ok(batch),
            Ok(_) => Err(StorageError::Decode(
                "coalesced parquet read did not produce the exact admitted batch".into(),
            )),
            Err(e) => Err(StorageError::Decode(e.to_string())),
        }
    }
}
