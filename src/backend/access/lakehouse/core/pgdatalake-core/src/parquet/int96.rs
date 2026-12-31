//! Decode projected scalar INT96 leaves once, before any row or delete filter.
//! arrow-rs converts to i64 nanos (which can wrap) or truncates each positive
//! time of day separately (which floors fractional instants before 1970).
//! Use its normal page and dictionary decoders and narrow the signed instant.

use super::{
    BatchReader, BufferPermit, ChunkReader, ParquetRecordBatchReaderBuilder, PhysicalProjection,
    ProjectionMask, StorageError,
};
use arrow::array::{ArrayRef, TimestampMicrosecondBuilder};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use parquet::basic::Type::INT96;
use parquet::column::reader::ColumnReaderImpl;
use parquet::data_type::{Int96, Int96Type};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::serialized_reader::SerializedPageReader;
use std::sync::Arc;

fn invalid(message: impl std::fmt::Display) -> StorageError {
    StorageError::Decode(format!("Parquet INT96: {message}"))
}

fn micros(value: &Int96) -> Result<i64, StorageError> {
    const DAY: i128 = 86_400_000_000_000;
    let words = value.data();
    let days = i128::from(words[2]) - 2_440_588;
    let nanos = i128::from(words[1]) << 32 | i128::from(words[0]);
    if nanos >= DAY {
        return Err(invalid("time of day outside day"));
    }
    i64::try_from((days * DAY + nanos) / 1000).map_err(|_| invalid("timestamp out of range"))
}

pub(super) fn count<T: ChunkReader + 'static>(
    builder: &ParquetRecordBatchReaderBuilder<T>,
    projection: &PhysicalProjection,
) -> usize {
    let roots = builder.parquet_schema().root_schema().get_fields();
    projection
        .roots
        .iter()
        .filter(|&&i| {
            roots[i].is_primitive()
                && roots[i].get_physical_type() == INT96
                && matches!(
                    builder.schema().field(i).data_type(),
                    DataType::Timestamp(..)
                )
        })
        .count()
}

// Reuse the largest batch's scratch across every column and row group.
// Drop the buffers before returning their memory credit.
struct Scratch {
    values: Vec<Int96>,
    levels: Vec<i16>,
    _permit: BufferPermit,
}

impl Scratch {
    fn new(count: usize) -> Result<Self, StorageError> {
        let bytes = count
            .checked_mul(std::mem::size_of::<Int96>() + std::mem::size_of::<i16>())
            .ok_or_else(|| invalid("batch size overflow"))?;
        let permit = BufferPermit::exact(bytes as u64)?;
        Ok(Self {
            values: Vec::with_capacity(count),
            levels: Vec::with_capacity(count),
            _permit: permit,
        })
    }
}

struct Column {
    leaf: usize,
    position: usize,
    group: usize,
    remaining: usize,
    reader: Option<ColumnReaderImpl<Int96Type>>,
}

impl Column {
    fn next<T: ChunkReader + 'static>(
        &mut self,
        source: &Arc<T>,
        metadata: &ParquetMetaData,
        groups: Option<&[usize]>,
        count: usize,
        scratch: &mut Scratch,
    ) -> Result<ArrayRef, StorageError> {
        #[cfg(feature = "host-integration")]
        if crate::memory::front::on_helper() && crate::memory::front::enabled() {
            use crate::memory::front::ExecutionPermit;
            use crate::retained_batch::retain_buffer;
            use arrow::array::TimestampMicrosecondArray;
            use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};

            // These output allocations can escape the decoder independently.
            // Reserve both before reading or advancing the column.
            let bitmap = count.div_ceil(8);
            let bytes = std::alloc::Layout::array::<i64>(count)
                .ok()
                .and_then(|layout| layout.size().checked_add(bitmap))
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| {
                    StorageError::MemoryBudgetExhausted("helper INT96 output too large".into())
                })?;
            let permit = Arc::new(ExecutionPermit::take(bytes)?);
            let mut values = Vec::with_capacity(count);
            let mut validity = vec![0_u8; bitmap];
            let mut has_nulls = false;
            self.decode(source, metadata, groups, count, scratch, |value| {
                if value.is_some() {
                    arrow::util::bit_util::set_bit(&mut validity, values.len());
                } else {
                    has_nulls = true;
                }
                values.push(value.unwrap_or_default());
            })?;
            let values = retain_buffer(Buffer::from_vec(values), &permit);
            let nulls = has_nulls.then(|| {
                let bits = retain_buffer(Buffer::from_vec(validity), &permit);
                NullBuffer::new(BooleanBuffer::new(bits, 0, count))
            });
            return Ok(Arc::new(TimestampMicrosecondArray::new(
                values.into(),
                nulls,
            )));
        }
        let mut batch = TimestampMicrosecondBuilder::with_capacity(count);
        self.decode(source, metadata, groups, count, scratch, |value| {
            batch.append_option(value);
        })?;
        Ok(Arc::new(batch.finish()))
    }

    fn decode<T: ChunkReader + 'static>(
        &mut self,
        source: &Arc<T>,
        metadata: &ParquetMetaData,
        groups: Option<&[usize]>,
        count: usize,
        scratch: &mut Scratch,
        mut append: impl FnMut(Option<i64>),
    ) -> Result<(), StorageError> {
        let mut needed = count;
        let Scratch { values, levels, .. } = scratch;
        while needed != 0 {
            if self.remaining == 0 {
                let index = match groups {
                    None => self.group,
                    Some(kept) => *kept
                        .get(self.group)
                        .ok_or_else(|| invalid("group selection ended early"))?,
                };
                let group = metadata
                    .row_groups()
                    .get(index)
                    .ok_or_else(|| invalid("missing row group"))?;
                self.group += 1;
                let rows = usize::try_from(group.num_rows()).map_err(invalid)?;
                if rows == 0 {
                    continue;
                }
                let chunk = group
                    .columns()
                    .get(self.leaf)
                    .ok_or_else(|| invalid("missing column"))?;
                if chunk.num_values() != group.num_rows() {
                    return Err(invalid("scalar column length differs from row group"));
                }
                let pages = SerializedPageReader::new(Arc::clone(source), chunk, rows, None)
                    .map_err(invalid)?;
                self.reader = Some(ColumnReaderImpl::new(
                    chunk.column_descr_ptr(),
                    Box::new(pages),
                ));
                self.remaining = rows;
            }
            let take = self.remaining.min(needed);
            values.clear();
            levels.clear();
            let (rows, defined, decoded) = self
                .reader
                .as_mut()
                .ok_or_else(|| invalid("missing decoder"))?
                .read_records(take, Some(levels), None, values)
                .map_err(invalid)?;
            if rows != take
                || decoded != take
                || defined != values.len()
                || (!levels.is_empty() && levels.len() != take)
            {
                return Err(invalid("short scalar column"));
            }
            let mut iter = values.iter();
            for at in 0..take {
                match levels.get(at).copied().unwrap_or(1) {
                    0 => append(None),
                    1 => append(Some(micros(
                        iter.next().ok_or_else(|| invalid("missing value"))?,
                    )?)),
                    _ => return Err(invalid("invalid definition level")),
                }
            }
            if iter.next().is_some() {
                return Err(invalid("extra values"));
            }
            needed -= take;
            self.remaining -= take;
            if self.remaining == 0 {
                self.reader = None;
            }
        }
        Ok(())
    }
}

/// Keep the ordinary reader as the driver even for a zero-column projection.
/// It determines batch lengths and selected group order. Each legacy cursor
/// advances by exactly that many physical rows, including nulls.
pub(super) fn open<T: ChunkReader + 'static>(
    builder: ParquetRecordBatchReaderBuilder<T>,
    source: T,
    projection: &PhysicalProjection,
    scalars: usize,
    groups: Option<Vec<usize>>,
) -> Result<BatchReader, StorageError> {
    let metadata = builder.metadata().clone();
    let desc = builder.parquet_schema();
    let bytes = scalars
        .checked_mul(std::mem::size_of::<Column>())
        .and_then(|n| n.checked_add(desc.num_columns()))
        .and_then(|n| {
            n.checked_add(projection.roots.len().checked_mul(
                std::mem::size_of::<ArrayRef>() + std::mem::size_of::<arrow::datatypes::FieldRef>(),
            )?)
        })
        .ok_or_else(|| invalid("projection overflow"))?;
    let credit = BufferPermit::exact(bytes as u64)?;
    let schema = Arc::new(
        builder
            .schema()
            .project(&projection.roots)
            .map_err(invalid)?,
    );
    let mut legacy = Vec::with_capacity(scalars);
    let mask = ProjectionMask::leaves(
        desc,
        (0..desc.num_columns()).filter(|&leaf| {
            let root = desc.get_column_root_idx(leaf);
            let Ok(position) = projection.roots.binary_search(&root) else {
                return false;
            };
            if desc.column(leaf).physical_type() == INT96
                && matches!(schema.field(position).data_type(), DataType::Timestamp(..))
            {
                legacy.push(Column {
                    leaf,
                    position,
                    group: 0,
                    remaining: 0,
                    reader: None,
                });
                return false;
            }
            true
        }),
    );
    let reader = builder.with_projection(mask).build().map_err(invalid)?;
    let source = Arc::new(source);
    let mut scratch = Scratch::new(0)?;
    let batches = reader.map(move |result| {
        let _credit = &credit;
        let batch = result.map_err(invalid)?;
        let count = batch.num_rows();
        if scratch.values.capacity() < count {
            scratch = Scratch::new(count)?;
        }
        let mut columns = Vec::with_capacity(schema.fields().len());
        let mut plain = batch.columns().iter();
        let mut special = legacy.iter_mut().peekable();
        for position in 0..schema.fields().len() {
            if let Some(column) = special.next_if(|c| c.position == position) {
                columns.push(column.next(
                    &source,
                    &metadata,
                    groups.as_deref(),
                    count,
                    &mut scratch,
                )?);
            } else {
                columns.push(
                    plain
                        .next()
                        .ok_or_else(|| invalid("missing projected column"))?
                        .clone(),
                );
            }
        }
        RecordBatch::try_new(schema.clone(), columns).map_err(invalid)
    });
    Ok(Box::new(batches))
}

#[cfg(all(test, feature = "host-integration"))]
mod credit_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_day_and_narrow_only_the_complete_instant() {
        const DAY: u64 = 86_400_000_000_000;
        let value = |day, nanos: u64| {
            let mut time = Int96::new();
            time.set_data((nanos & 0xffff_ffff) as u32, (nanos >> 32) as u32, day);
            micros(&time)
        };
        assert_eq!(value(2_440_587, DAY - 1).unwrap(), 0);
        assert_eq!(value(2_440_587, DAY - 1_001).unwrap(), -1);
        assert_eq!(value(2_440_588, 1_001).unwrap(), 1);
        assert!(value(2_440_588, DAY).is_err());
        assert!(value(u32::MAX, 0).is_err());
    }
}
