//! Bounded first-batch reads for an explicitly demanded Parquet byte union.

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

pub(super) struct CoalescedRead {
    decoder: ParquetPushDecoder,
    ranges: Vec<Range<u64>>,
    union: Range<u64>,
    rows: usize,
}

impl CoalescedRead {
    pub(super) fn prepare(
        reader: &RangedReader,
        metadata: &Arc<ParquetMetaData>,
        projection: ProjectionMask,
        skip_arrow_metadata: bool,
    ) -> Option<Self> {
        // The existing reader decodes this entire group in its first batch.
        // Other layouts may read only some pages before LIMIT or cancellation.
        let [group] = metadata.row_groups() else {
            return None;
        };
        let rows = group.num_rows();
        if !(1..=BATCH_ROWS).contains(&rows) || metadata.file_metadata().num_rows() != rows {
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
        let ranges = reader.ahead.projected_chunks.get()?;
        let [first, _, ..] = ranges.as_slice() else {
            return None;
        };
        if !reader.ahead.windows.lock().unwrap().is_empty()
            || !ranges.windows(2).all(|pair| pair[0].end == pair[1].start)
        {
            return None;
        }
        let union = first.start..ranges.last()?.end;
        if union.end - union.start > MAX_COMPRESSED_BYTES {
            return None;
        }

        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(skip_arrow_metadata);
        let mut decoder =
            ParquetPushDecoderBuilder::try_new_decoder_with_options(metadata.clone(), options)
                .ok()?
                .with_projection(projection)
                .build()
                .ok()?;
        let DecodeResult::NeedsData(due) = decoder.try_decode().ok()? else {
            return None;
        };
        // The decoder must request the whole proved union now. Its metadata
        // extent alone is insufficient to authorize a larger physical read.
        if due != *ranges {
            return None;
        }
        Some(Self {
            decoder,
            ranges: due,
            union,
            rows: usize::try_from(rows).ok()?,
        })
    }

    pub(super) fn read(mut self, reader: &RangedReader) -> Result<RecordBatch, StorageError> {
        // The chosen union costs at most 64 KiB per active reader. Every
        // column slice borrows the same allocation until the decoder drops it.
        let start = self.union.start;
        let data = Bytes::from(
            reader
                .fetch(self.union, super::ParquetRangePath::Coalesced)
                .map_err(|e| StorageError::Http(e.to_string()))?,
        );
        let parts = self
            .ranges
            .iter()
            .map(|range| {
                let first = usize::try_from(range.start - start)
                    .expect("admitted ranges fit the bounded union");
                let last = usize::try_from(range.end - start)
                    .expect("admitted ranges fit the bounded union");
                data.slice(first..last)
            })
            .collect();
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
