//! Values of a fixed width for a host column that holds bytes. Nothing in a
//! Parquet file tells the 16 bytes of an Iceberg `uuid` from those of a
//! `fixed[16]`, for writers leave the annotation out. A cell of 16 bytes is
//! therefore the text of a uuid, and that text would reach such a column as
//! its 36 characters. The host names the columns it wants the stored bytes
//! of. They are handed over as plain binary, whatever their width.

use super::{BufferPermit, CellValue, StorageError};
use crate::memory::front::ExecutionPermit;
use arrow::array::{Array as _, ArrayRef, AsArray as _, BinaryArray};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use std::sync::Arc;

/// The places of these columns in the projection.
#[derive(Default)]
pub(super) struct Columns {
    places: Vec<usize>,
    _credit: Option<BufferPermit>,
}

impl Columns {
    pub(super) fn named(wanted: &[String], projection: &[String]) -> Result<Self, StorageError> {
        let found = || {
            let places = 0..projection.len();
            places.filter(|&place| wanted.contains(&projection[place]))
        };
        let count = found().count();
        if count == 0 {
            return Ok(Self::default());
        }
        let credit = BufferPermit::exact((count * size_of::<usize>()) as u64)?;
        let mut places = Vec::with_capacity(count);
        places.extend(found());
        Ok(Self {
            places,
            _credit: Some(credit),
        })
    }

    /// The cell of a column at this place, if the array has a fixed width.
    /// The row has a value.
    pub(super) fn cell(&self, place: usize, array: &ArrayRef, row: usize) -> Option<CellValue> {
        let fixed = array.as_fixed_size_binary_opt()?;
        let text = || CellValue::Str(super::hex_escape_bytes(fixed.value(row)));
        self.places.contains(&place).then(text)
    }

    /// `batch` with these columns as binary, where they have a fixed width.
    /// `indices` maps a place in the projection to one in the batch.
    pub(super) fn read(
        &self,
        batch: RecordBatch,
        indices: &[usize],
    ) -> Result<RecordBatch, StorageError> {
        let fixed = |index: usize| {
            matches!(
                batch.column(index).data_type(),
                DataType::FixedSizeBinary(_)
            )
        };
        let mut found = self.places.iter().map(|&place| indices[place]);
        if !found.any(fixed) {
            return Ok(batch);
        }
        let rows = batch.num_rows();
        let (schema, mut arrays, _) = batch.into_parts();
        let mut fields = schema.fields().to_vec();
        for index in self.places.iter().map(|&place| indices[place]) {
            if let Some(bytes) = binary(&arrays[index])? {
                arrays[index] = bytes;
                let field: &Field = &fields[index];
                fields[index] = Arc::new(field.clone().with_data_type(DataType::Binary));
            }
        }
        let metadata = schema.metadata().clone();
        let schema = arrow::datatypes::Schema::new_with_metadata(fields, metadata);
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        RecordBatch::try_new_with_options(Arc::new(schema), arrays, &options)
            .map_err(|error| StorageError::Decode(error.to_string()))
    }
}

/// The same values and NULLs as plain binary, which shares their buffer.
fn binary(array: &ArrayRef) -> Result<Option<ArrayRef>, StorageError> {
    let Some(fixed) = array.as_fixed_size_binary_opt() else {
        return Ok(None);
    };
    let (rows, width) = (fixed.len(), fixed.value_size());
    let too_long = || StorageError::Decode("a batch of fixed-length values is too long".into());
    rows.checked_mul(width)
        .and_then(|bytes| i32::try_from(bytes).ok())
        .ok_or_else(too_long)?;
    let size = (rows + 1) * size_of::<i32>();
    let permit = ExecutionPermit::take(size as u64)?;
    let mut ends = Vec::with_capacity(rows + 1);
    ends.extend((0..=rows).map(|row| i32::try_from(row * width).unwrap_or(i32::MAX)));
    let ends = Buffer::from_vec(ends);
    #[cfg(feature = "host-integration")]
    let ends = crate::retained_batch::retain_buffer(ends, &Arc::new(permit));
    #[cfg(not(feature = "host-integration"))]
    let _ = permit;
    let ends = OffsetBuffer::new(ScalarBuffer::new(ends, 0, rows + 1));
    let bytes = BinaryArray::try_new(ends, fixed.values().clone(), fixed.nulls().cloned())
        .map_err(|error| StorageError::Decode(error.to_string()))?;
    Ok(Some(Arc::new(bytes)))
}

#[cfg(test)]
mod tests;
