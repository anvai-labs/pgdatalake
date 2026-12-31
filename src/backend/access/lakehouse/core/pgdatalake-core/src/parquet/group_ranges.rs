//! Demand-checked ranges for a continued multi-group file scan.

use std::ops::Range;

use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, DEFAULT_BATCH_SIZE,
};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::ParquetMetaData;
use parquet::DecodeResult;

use super::{BatchReader, RangeBatch, RangedReader, StorageError};
use crate::num::addressable;
use crate::read_profile::ParquetRangePath;

pub(crate) use anvai_io_plan::parquet::groups::GroupPolicy as GroupReadPolicy;
use anvai_io_plan::parquet::groups::{MAX_GAP, OFF};

// Literal constants keep cbindgen's public C header stable.
pub const PG_DATALAKE_GROUP_GAP_MAX: i32 = 64 * 1024;
pub const PG_DATALAKE_GROUP_PREFETCH_OFF: i32 = 10_000;
const _: () = {
    assert!(PG_DATALAKE_GROUP_GAP_MAX as u64 == MAX_GAP);
    assert!(PG_DATALAKE_GROUP_PREFETCH_OFF as u64 == OFF);
};

struct GroupRead {
    required: Vec<Range<u64>>,
    windows: Vec<Range<u64>>,
}

fn group_plan(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    footer_start: u64,
    policy: GroupReadPolicy,
    zero_gap: bool,
    kept: &[usize],
) -> Option<Vec<Option<GroupRead>>> {
    // The ordinary reader can cross row groups to fill its first batch.
    // Retain that first-pull behavior when it cannot fit in the first group.
    let first = *kept.first()?;
    let first_rows = usize::try_from(metadata.row_groups().get(first)?.num_rows()).ok()?;
    if kept.len() < 2 || metadata.page_index().is_some() || first_rows < DEFAULT_BATCH_SIZE {
        return None;
    }
    let mut previous_end = 4;
    let mut plans = Vec::with_capacity(metadata.num_row_groups());
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let mut columns = Vec::with_capacity(group.num_columns());
        for (leaf, column) in group.columns().iter().enumerate() {
            if column.file_path().is_some() || column.index_page_offset().is_some() {
                return None;
            }
            let offset = column
                .dictionary_page_offset()
                .unwrap_or_else(|| column.data_page_offset());
            let start = u64::try_from(offset).ok()?;
            let size = u64::try_from(column.compressed_size()).ok()?;
            let end = start.checked_add(size)?;
            if start >= end || end > footer_start {
                return None;
            }
            columns.push((start..end, projection.leaf_included(leaf)));
        }
        columns.sort_unstable_by_key(|(range, _)| range.start);
        let start = columns.first()?.0.start;
        let end = columns.last()?.0.end;
        for (range, _) in &columns {
            if range.start < previous_end {
                return None;
            }
            previous_end = range.end;
        }
        let required: Vec<_> = columns
            .into_iter()
            .filter_map(|(range, keep)| keep.then_some(range))
            .collect();
        if index == first || kept.binary_search(&index).is_err() {
            plans.push(None);
            continue;
        }
        plans.push(
            policy
                .plan(&required, start..end, footer_start, zero_gap)
                .filter(|plan| plan.windows.len() < plan.demand.ranges)
                .map(|plan| GroupRead {
                    required,
                    windows: plan.windows,
                }),
        );
    }
    plans.iter().any(Option::is_some).then_some(plans)
}

/// Groups after the first whose ranges are planned together.
pub(super) struct ContinuedGroups {
    plans: Vec<Option<GroupRead>>,
    reader: RangedReader,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    kept: Vec<usize>,
}

/// `kept` lists the groups to read, in the order of the file.
pub(super) fn continued_groups(
    reader: &RangedReader,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    kept: Vec<usize>,
) -> Option<ContinuedGroups> {
    let policy = reader
        .io
        .group_read_policy
        .bounded_by(reader.io.range_ceiling());
    // Never split the first pull just to enter the continued-group path.
    let first = metadata.metadata().row_groups().get(*kept.first()?)?;
    if usize::try_from(first.num_rows()).ok()? < reader.io.decode_batch_rows.get() {
        return None;
    }
    let plans = group_plan(
        metadata.metadata(),
        &projection,
        *reader.ahead.footer_start.get()?,
        policy,
        reader.io.read_coalescing,
        &kept,
    )?;
    Some(ContinuedGroups {
        plans,
        reader: reader.clone(),
        metadata,
        projection,
        kept,
    })
}

impl ContinuedGroups {
    pub(super) fn read(mut self) -> BatchReader {
        let kept = std::mem::take(&mut self.kept);
        Box::new(kept.into_iter().flat_map(move |index| self.group(index)))
    }

    pub(super) fn planned(&self, index: usize) -> bool {
        self.plans.get(index).is_some_and(Option::is_some)
    }

    pub(super) fn group(&mut self, index: usize) -> BatchReader {
        let (reader, metadata) = (&self.reader, &self.metadata);
        let projection = &self.projection;
        if let Some(plan) = self.plans[index].take() {
            match start_group(reader, metadata.clone(), projection.clone(), index, plan) {
                Ok(Some(batches)) => return batches,
                Ok(None) => {}
                Err(error) => return Box::new(std::iter::once(Err(error))) as BatchReader,
            }
        }
        let built =
            ParquetRecordBatchReaderBuilder::new_with_metadata(reader.clone(), metadata.clone())
                .with_projection(projection.clone())
                .with_batch_size(reader.io.decode_batch_rows.get())
                .with_row_groups(vec![index])
                .build();
        match reader.finish_read(built, "Parquet group reader") {
            Ok(mut ordinary) => {
                let reader = reader.clone();
                Box::new(std::iter::from_fn(move || {
                    reader
                        .finish_read(ordinary.next().transpose(), "Parquet group decode")
                        .transpose()
                })) as BatchReader
            }
            Err(error) => Box::new(std::iter::once(Err(error))),
        }
    }
}

fn start_group(
    reader: &RangedReader,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    index: usize,
    plan: GroupRead,
) -> Result<Option<BatchReader>, StorageError> {
    let Ok(mut decoder) = ParquetPushDecoderBuilder::new_with_metadata(metadata)
        .with_projection(projection)
        .with_batch_size(reader.io.decode_batch_rows.get())
        .with_row_groups(vec![index])
        .build()
    else {
        return Ok(None);
    };
    // Admission uses the decoder's actual demand, not the metadata alone.
    let Ok(DecodeResult::NeedsData(due)) = decoder.try_decode() else {
        return Ok(None);
    };
    if due != plan.required {
        return Ok(None);
    }
    *reader.ahead.windows.lock().unwrap() = super::ReadWindows::default();
    let mut parts = Vec::with_capacity(due.len());
    let mut ranges = due.iter().peekable();
    let fetched = if reader.io.range_prefetch_concurrency > 1 && plan.windows.len() > 1 {
        reader.fetch_ranges_concurrent(&plan.windows, RangeBatch::ContinuedGroup)?
    } else {
        let mut out = Vec::with_capacity(plan.windows.len());
        for window in &plan.windows {
            out.push(reader.fetch(window.clone(), ParquetRangePath::Coalesced)?);
        }
        out
    };
    for (window, bytes) in plan.windows.into_iter().zip(fetched) {
        while let Some(range) = ranges.next_if(|range| range.end <= window.end) {
            let start = addressable(range.start - window.start, "Parquet window offset")?;
            let end = addressable(range.end - window.start, "Parquet window offset")?;
            parts.push(Bytes::copy_from_slice(&bytes[start..end]));
        }
    }
    decoder
        .push_ranges(due, parts)
        .map_err(|err| StorageError::Decode(err.to_string()))?;
    Ok(Some(Box::new(std::iter::from_fn(move || {
        match decoder.try_decode() {
            Ok(DecodeResult::Data(batch)) => Some(Ok(batch)),
            Ok(DecodeResult::Finished) => None,
            Ok(DecodeResult::NeedsData(_)) => Some(Err(StorageError::Decode(
                "Parquet group decoder requested data beyond the admitted group ranges".into(),
            ))),
            Err(error) => Some(Err(StorageError::Decode(error.to_string()))),
        }
    }))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_plan_rejects_a_chunk_that_reaches_into_the_footer() {
        use arrow::{array::Int64Array, record_batch::RecordBatch};
        use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
        use std::sync::Arc;

        let rows = i64::try_from(DEFAULT_BATCH_SIZE * 2).unwrap();
        let col = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_from_iter([
            ("a", col.clone() as arrow::array::ArrayRef),
            ("b", col as arrow::array::ArrayRef),
        ])
        .unwrap();
        let options = WriterProperties::builder()
            .set_max_row_group_row_count(Some(DEFAULT_BATCH_SIZE))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(options)).unwrap();
        writer.write(&batch).unwrap();
        let data = Bytes::from(writer.into_inner().unwrap());
        let grounded = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
        let metadata = grounded.metadata();
        let projection = ProjectionMask::all();
        let policy = GroupReadPolicy::from_settings(0, 9_500);
        let tail = data.last_chunk::<8>().unwrap();
        let footer =
            data.len() as u64 - 8 - u64::from(u32::from_le_bytes(tail[..4].try_into().unwrap()));
        let candidate = group_plan(metadata, &projection, footer, policy, true, &[0, 1]).unwrap();
        let data_end = candidate[1].as_ref().unwrap().required.last().unwrap().end;
        assert!(data_end <= footer);
        assert!(group_plan(metadata, &projection, data_end - 1, policy, true, &[0, 1]).is_none());
    }
}
