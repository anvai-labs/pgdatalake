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

use super::{BatchReader, RangedReader, StorageError, PARQUET_WINDOW_CAP};
use crate::read_profile::ParquetRangePath;

const MAX_EXTRA_BYTES: u64 = 64 * 1024;
pub const PG_DATALAKE_GROUP_GAP_MAX: i32 = 64 * 1024;
pub const PG_DATALAKE_GROUP_PREFETCH_OFF: i32 = 10_000;
use self::PG_DATALAKE_GROUP_PREFETCH_OFF as GROUP_PREFETCH_OFF;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct GroupReadPolicy {
    pub(crate) gap: u64,
    pub(crate) coverage: u64,
}

impl Default for GroupReadPolicy {
    fn default() -> Self {
        Self {
            gap: 0,
            coverage: GROUP_PREFETCH_OFF as u64,
        }
    }
}

impl GroupReadPolicy {
    pub(crate) fn from_settings(gap: i32, coverage: i32) -> Self {
        Self {
            gap: u64::try_from(gap)
                .ok()
                .filter(|v| *v <= PG_DATALAKE_GROUP_GAP_MAX as u64)
                .unwrap_or(0),
            coverage: u64::try_from(coverage)
                .ok()
                .filter(|v| *v <= GROUP_PREFETCH_OFF as u64)
                .unwrap_or(GROUP_PREFETCH_OFF as u64),
        }
    }

    pub(super) fn enabled(self, zero_gap: bool) -> bool {
        zero_gap || self.gap != 0 || self.coverage < GROUP_PREFETCH_OFF as u64
    }

    fn whole_group(self, required: u64, span: u64) -> bool {
        u128::from(required) * GROUP_PREFETCH_OFF as u128
            > u128::from(span) * u128::from(self.coverage)
    }
}

struct GroupRead {
    required: Vec<Range<u64>>,
    windows: Vec<Range<u64>>,
}

fn group_plan(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    footer_start: u64,
    policy: GroupReadPolicy,
    allow_unions: bool,
) -> Option<Vec<Option<GroupRead>>> {
    // The ordinary reader can cross row groups to fill its first batch.
    // Retain that first-pull behavior when it cannot fit in group zero.
    let first_rows = usize::try_from(metadata.row_groups().first()?.num_rows()).ok()?;
    if metadata.num_row_groups() < 2
        || metadata.page_index().is_some()
        || first_rows < DEFAULT_BATCH_SIZE
    {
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
        let bytes: u64 = required.iter().map(|r| r.end - r.start).sum();
        let span = start..end;
        if index == 0 || required.len() < 2 || bytes > PARQUET_WINDOW_CAP {
            plans.push(None);
            continue;
        }
        let windows = select_windows(&required, &span, policy, allow_unions);
        plans.push(
            (!windows.is_empty() && windows.len() < required.len())
                .then_some(GroupRead { required, windows }),
        );
    }
    plans.iter().any(Option::is_some).then_some(plans)
}

fn select_windows(
    required: &[Range<u64>],
    span: &Range<u64>,
    policy: GroupReadPolicy,
    allow_unions: bool,
) -> Vec<Range<u64>> {
    let windows = if allow_unions {
        merge_windows(required, policy.gap)
    } else {
        required.to_vec()
    };
    let useful = required.iter().map(|r| r.end - r.start).sum::<u64>();
    let span_bytes = span.end - span.start;
    if windows.len() > 1
        && policy.whole_group(useful, span_bytes)
        && span_bytes <= PARQUET_WINDOW_CAP
        && span_bytes - useful <= MAX_EXTRA_BYTES
    {
        return vec![span.clone()];
    }
    windows
}

fn merge_windows(required: &[Range<u64>], gap_limit: u64) -> Vec<Range<u64>> {
    let mut windows: Vec<Range<u64>> = Vec::new();
    let mut total = required.iter().map(|r| r.end - r.start).sum::<u64>();
    let mut extra = 0;
    for range in required {
        if let Some(last) = windows.last_mut() {
            let gap = range.start - last.end;
            if gap <= gap_limit
                && extra + gap <= MAX_EXTRA_BYTES
                && total + gap <= PARQUET_WINDOW_CAP
            {
                last.end = range.end;
                extra += gap;
                total += gap;
                continue;
            }
        }
        windows.push(range.clone());
    }
    windows
}

pub(super) fn continued_groups(
    reader: &RangedReader,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
) -> Option<BatchReader> {
    let policy = reader.io.group_read_policy;
    // Never split the first pull just to enter the continued-group path.
    if usize::try_from(metadata.metadata().row_groups().first()?.num_rows()).ok()?
        < reader.io.decode_batch_rows.get()
    {
        return None;
    }
    let plans = group_plan(
        metadata.metadata(),
        &projection,
        *reader.ahead.footer_start.get()?,
        policy,
        reader.io.read_coalescing || policy.gap != 0,
    )?;
    let reader = reader.clone();
    Some(Box::new(plans.into_iter().enumerate().flat_map(
        move |(index, plan)| {
            if let Some(plan) = plan {
                match start_group(&reader, metadata.clone(), projection.clone(), index, plan) {
                    Ok(Some(batches)) => return batches,
                    Ok(None) => {}
                    Err(error) => return Box::new(std::iter::once(Err(error))) as BatchReader,
                }
            }
            let built = ParquetRecordBatchReaderBuilder::new_with_metadata(
                reader.clone(),
                metadata.clone(),
            )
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
        },
    )))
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
        reader.fetch_ranges_concurrent(&plan.windows, ParquetRangePath::Coalesced)?
    } else {
        let mut out = Vec::with_capacity(plan.windows.len());
        for window in &plan.windows {
            out.push(reader.fetch(window.clone(), ParquetRangePath::Coalesced)?);
        }
        out
    };
    for (window, bytes) in plan.windows.into_iter().zip(fetched) {
        while let Some(range) = ranges.next_if(|range| range.end <= window.end) {
            parts.push(Bytes::copy_from_slice(
                &bytes[(range.start - window.start) as usize..(range.end - window.start) as usize],
            ));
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
        let candidate = group_plan(metadata, &projection, footer, policy, true).unwrap();
        let data_end = candidate[1].as_ref().unwrap().required.last().unwrap().end;
        assert!(data_end <= footer);
        assert!(group_plan(metadata, &projection, data_end - 1, policy, true).is_none());
    }

    #[test]
    fn exact_threshold_and_independent_gap_limits() {
        let rule = GroupReadPolicy::from_settings(16_384, 9_500);
        assert!(!rule.whole_group(9_500, 10_000));
        assert!(rule.whole_group(9_501, 10_000));
        assert!(!GroupReadPolicy::default().whole_group(10_000, 10_000));

        // 92% coverage and a 24 KiB interior gap. The remaining gap
        // is after the last requested column.
        let required = [0..240_000, 264_576..484_576];
        let span = 0..500_000;
        assert_eq!(select_windows(&required, &span, rule, true), required);
        assert_eq!(
            select_windows(
                &required,
                &span,
                GroupReadPolicy::from_settings(16_384, 9_000),
                true
            ),
            vec![span.clone()],
        );
        for threshold in [9_000, 9_500] {
            assert_eq!(
                select_windows(
                    &required,
                    &span,
                    GroupReadPolicy::from_settings(32_768, threshold),
                    true
                ),
                vec![0..484_576],
            );
        }
        assert_eq!(
            merge_windows(&[0..10, 16_394..16_404], 16_384),
            vec![0..16_404]
        );
        let just_over = [0..10, 16_395..16_405];
        assert_eq!(merge_windows(&just_over, 16_384), just_over);
    }
}
