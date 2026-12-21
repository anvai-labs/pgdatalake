//! Storage transferred out of a helper. The decoder keeps its own batch.
//! A budgeted transfer must not retain the decoder's unknown backing owners.
use super::{FileBatch, UnitError};
use crate::memory::front::{self, ExecutionPermit};
use crate::retained_batch::retain_buffer;
use crate::storage::StorageError;
use arrow::array::{layout, make_array, ArrayData, ArrayRef, BufferSpec};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) type OutputBatch = FileBatch<ScalarBuffer<u32>>;

impl FileBatch {
    pub(super) fn transfer(self, limit: usize) -> Result<(OutputBatch, usize), UnitError> {
        if !front::enabled() {
            let bytes = self.charge()?;
            check_limit(bytes, limit)?;
            return Ok((
                FileBatch {
                    file: self.file,
                    start_abs: self.start_abs,
                    data: self.data,
                    live_idx: self.live_idx.into(),
                },
                bytes,
            ));
        }

        // Plan one copy per projected array. Count the exact lengths to
        // be copied, including offsets, value storage and retained bitmaps.
        let mut bytes = self
            .live_idx
            .capacity()
            .checked_mul(size_of::<u32>())
            .ok_or(UnitError::ByteOverflow)?;
        let mut arrays = Vec::new();
        let mut seen = HashMap::new();
        let mut order = Vec::with_capacity(self.data.num_columns());
        for column in self.data.columns() {
            let key = Arc::as_ptr(column).cast::<()>();
            if let Some(&index) = seen.get(&key) {
                order.push(index);
                continue;
            }
            let data = column.to_data();
            if data.data_type().is_nested() || !data.child_data().is_empty() {
                return Err(
                    StorageError::Decode("nested helper output cannot be funded".into()).into(),
                );
            }
            for buffer in data
                .buffers()
                .iter()
                .chain(data.nulls().map(NullBuffer::buffer))
            {
                bytes = bytes
                    .checked_add(buffer.len())
                    .ok_or(UnitError::ByteOverflow)?;
            }
            order.push(arrays.len());
            seen.insert(key, arrays.len());
            arrays.push(data);
        }
        check_limit(bytes, limit)?;
        let permit = Arc::new(ExecutionPermit::take(
            u64::try_from(bytes).map_err(|_| UnitError::ByteOverflow)?,
        )?);
        let copied = arrays
            .into_iter()
            .map(|data| copy_array(data, &permit))
            .collect::<Result<Vec<_>, _>>()?;
        let columns = order.into_iter().map(|i| copied[i].clone()).collect();
        let options = RecordBatchOptions::new().with_row_count(Some(self.data.num_rows()));
        let data = RecordBatch::try_new_with_options(self.data.schema(), columns, &options)
            .map_err(|e| StorageError::Decode(e.to_string()))?;
        // Reuse the index allocation. Its full capacity was charged above.
        // Even a projection with no columns keeps its own receipt.
        let indices = retain_buffer(Buffer::from_vec(self.live_idx), &permit);
        Ok((
            FileBatch {
                file: self.file,
                start_abs: self.start_abs,
                live_idx: indices.into(),
                data,
            },
            bytes,
        ))
    }
}

fn check_limit(bytes: usize, limit: usize) -> Result<(), UnitError> {
    if bytes > limit {
        return Err(UnitError::BatchTooLarge { bytes, limit });
    }
    Ok(())
}

fn copy_array(data: ArrayData, permit: &Arc<ExecutionPermit>) -> Result<ArrayRef, UnitError> {
    let spec = layout(data.data_type());
    let mut buffers = Vec::with_capacity(data.buffers().len());
    for (index, source) in data.buffers().iter().enumerate() {
        // A byte vector alone does not guarantee numeric alignment.
        // Typed copies use the exact buffer length without Arrow's padding.
        let alignment = match spec.buffers.get(index) {
            Some(BufferSpec::FixedWidth { alignment, .. }) => *alignment,
            _ => 1,
        };
        let buffer = match alignment {
            1 => Buffer::from_vec(source.as_slice().to_vec()),
            2 => Buffer::from_vec(source.typed_data::<u16>().to_vec()),
            4 => Buffer::from_vec(source.typed_data::<u32>().to_vec()),
            8 => Buffer::from_vec(source.typed_data::<u64>().to_vec()),
            16 => Buffer::from_vec(source.typed_data::<u128>().to_vec()),
            _ => {
                return Err(
                    StorageError::Decode("unsupported helper buffer alignment".into()).into(),
                )
            }
        };
        buffers.push(retain_buffer(buffer, permit));
    }
    let nulls = data.nulls().map(|bits| {
        let buffer = Buffer::from_vec(bits.buffer().as_slice().to_vec());
        NullBuffer::new(BooleanBuffer::new(
            retain_buffer(buffer, permit),
            bits.offset(),
            bits.len(),
        ))
    });
    let data = data
        .into_builder()
        .buffers(buffers)
        .nulls(nulls)
        .build()
        .map_err(|e| StorageError::Decode(e.to_string()))?;
    Ok(make_array(data))
}
