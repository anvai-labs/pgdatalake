//! Projected Arrow storage. Callers supply the reservation and decide
//! what can be exposed. Copying physical buffers does not remove dead rows.
use super::RetainedBatchError;
use arrow::array::{layout, make_array, ArrayData, ArrayRef, BufferSpec};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Backing {
    /// Known, freshly compacted visible arrays. Keep each allocation once.
    Compact,
    /// Unknown decoder backing. Copy the initialized buffers of each array.
    Detached,
}

pub(super) struct Projection {
    schema: SchemaRef,
    rows: usize,
    arrays: Vec<ArrayData>,
    // Empty unless an array repeats. Each index names its first output slot.
    order: Vec<usize>,
    slots: Vec<ArrayRef>,
    backing: Backing,
    bytes: usize,
    pub(super) delivered_bytes: u64,
}

impl Projection {
    pub(super) fn compact(batch: RecordBatch) -> Result<Self, RetainedBatchError> {
        Self::plan(batch, Backing::Compact)
    }

    fn plan(batch: RecordBatch, backing: Backing) -> Result<Self, RetainedBatchError> {
        let (schema, mut columns, rows) = batch.into_parts();
        let mut projections = HashMap::new();
        let mut allocations = HashSet::new();
        let mut order = Vec::new();
        let mut arrays = Vec::new();
        let mut bytes = 0_usize;
        let mut delivered_bytes = 0_u64;

        for (slot, column) in columns.iter().enumerate() {
            let identity = Arc::as_ptr(column).cast::<()>();
            if let Some(&index) = projections.get(&identity) {
                if order.is_empty() {
                    order.reserve_exact(columns.len());
                    order.extend(0..slot);
                }
                order.push(index);
                continue;
            }

            let data = column.to_data();
            let supported = match backing {
                Backing::Compact => matches!(
                    data.data_type(),
                    DataType::Boolean
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Date32
                        | DataType::Decimal128(_, _)
                        | DataType::Utf8
                ),
                Backing::Detached => !data.data_type().is_nested() && data.child_data().is_empty(),
            };
            if !supported {
                return Err(RetainedBatchError::UnsupportedType(
                    data.data_type().clone(),
                ));
            }
            for buffer in data
                .buffers()
                .iter()
                .chain(data.nulls().map(NullBuffer::buffer))
            {
                let charge = match backing {
                    Backing::Compact => {
                        delivered_bytes = delivered_bytes.saturating_add(buffer.len() as u64);
                        let capacity = buffer.capacity();
                        if !allocations.insert((buffer.data_ptr(), capacity)) {
                            continue;
                        }
                        capacity
                    }
                    Backing::Detached => buffer.len(),
                };
                bytes = bytes
                    .checked_add(charge)
                    .ok_or(RetainedBatchError::ByteCountOverflow)?;
            }

            projections.insert(identity, slot);
            if !order.is_empty() {
                order.push(slot);
            }
            arrays.push(data);
        }
        // Release source array references before admission. Keep only an
        // exact-width vector so a small projection cannot pin excess slots.
        let slots = if columns.capacity() == columns.len() {
            columns.clear();
            columns
        } else {
            Vec::new()
        };
        Ok(Self {
            schema,
            rows,
            arrays,
            order,
            slots,
            backing,
            bytes,
            delivered_bytes,
        })
    }

    /// Every nonempty buffer shares one grant. The caller also gets the
    /// grant for storage outside the arrays, including count-only results.
    pub(super) fn fund<T, E>(
        self,
        reserve: impl FnOnce(usize) -> Result<T, E>,
    ) -> Result<(RecordBatch, Arc<T>), E>
    where
        T: Send + Sync + 'static,
        E: From<RetainedBatchError>,
    {
        let grant = Arc::new(reserve(self.bytes)?);
        let mut columns = self.slots;
        columns.reserve_exact(self.schema.fields().len());
        // First occurrences arrive in output order. Fill any following
        // repeats from the same funded array before taking the next one.
        for data in self.arrays {
            columns.push(retain_array(data, self.backing, &grant)?);
            while let Some(&first) = self.order.get(columns.len()) {
                if first == columns.len() {
                    break;
                }
                columns.push(columns[first].clone());
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let batch = RecordBatch::try_new_with_options(self.schema, columns, &options)
            .map_err(RetainedBatchError::from)?;
        Ok((batch, grant))
    }
}

/// Private physical rows. Only the indexed positions are eligible for delivery.
pub(crate) struct IndexedBatch {
    pub(crate) batch: RecordBatch,
    pub(crate) live_idx: ScalarBuffer<u32>,
    pub(crate) bytes: usize,
}

/// Reserve once before copying. The same opaque grant funds the moved
/// indices and each detached buffer, even after the consumer drops the batch.
pub(crate) fn retain_indexed<T, E>(
    batch: RecordBatch,
    live_idx: Vec<u32>,
    reserve: impl FnOnce(usize) -> Result<T, E>,
) -> Result<IndexedBatch, E>
where
    T: Send + Sync + 'static,
    E: From<RetainedBatchError>,
{
    let mut projection = Projection::plan(batch, Backing::Detached)?;
    projection.bytes = live_idx
        .capacity()
        .checked_mul(size_of::<u32>())
        .and_then(|indices| indices.checked_add(projection.bytes))
        .ok_or(RetainedBatchError::ByteCountOverflow)?;
    let bytes = projection.bytes;
    let (batch, grant) = projection.fund(reserve)?;
    let live_idx = retain_buffer(Buffer::from_vec(live_idx), &grant).into();
    Ok(IndexedBatch {
        batch,
        live_idx,
        bytes,
    })
}

fn retain_array<T: Send + Sync + 'static>(
    data: ArrayData,
    backing: Backing,
    reservation: &Arc<T>,
) -> Result<ArrayRef, RetainedBatchError> {
    let buffers = match backing {
        Backing::Compact => data
            .buffers()
            .iter()
            .map(|buffer| retain_buffer(buffer.clone(), reservation))
            .collect(),
        Backing::Detached => {
            let spec = layout(data.data_type());
            let mut buffers = Vec::with_capacity(data.buffers().len());
            for (index, source) in data.buffers().iter().enumerate() {
                let alignment = match spec.buffers.get(index) {
                    Some(BufferSpec::FixedWidth { alignment, .. }) => *alignment,
                    _ => 1,
                };
                buffers.push(retain_buffer(copy_aligned(source, alignment)?, reservation));
            }
            buffers
        }
    };
    let nulls = data.nulls().map(|bits| {
        let buffer = match backing {
            Backing::Compact => bits.buffer().clone(),
            Backing::Detached => Buffer::from_vec(bits.buffer().as_slice().to_vec()),
        };
        NullBuffer::new(BooleanBuffer::new(
            retain_buffer(buffer, reservation),
            bits.offset(),
            bits.len(),
        ))
    });
    let retained = data.into_builder().buffers(buffers).nulls(nulls).build()?;
    Ok(make_array(retained))
}

// Typed copies preserve numeric alignment without adding Arrow padding.
fn copy_aligned(source: &Buffer, alignment: usize) -> Result<Buffer, RetainedBatchError> {
    Ok(match alignment {
        1 => Buffer::from_vec(source.as_slice().to_vec()),
        2 => Buffer::from_vec(source.typed_data::<u16>().to_vec()),
        4 => Buffer::from_vec(source.typed_data::<u32>().to_vec()),
        8 => Buffer::from_vec(source.typed_data::<u64>().to_vec()),
        16 => Buffer::from_vec(source.typed_data::<u128>().to_vec()),
        _ => {
            return Err(RetainedBatchError::InvalidArrow(
                "unsupported buffer alignment".into(),
            ))
        }
    })
}

struct BufferOwner<T> {
    buffer: Buffer,
    _reservation: Arc<T>,
}

impl<T> AsRef<[u8]> for BufferOwner<T> {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_slice()
    }
}

pub(crate) fn retain_buffer<T: Send + Sync + 'static>(
    buffer: Buffer,
    reservation: &Arc<T>,
) -> Buffer {
    // The owner follows Arrow's shared allocation through any shallow clone or
    // slice. Each buffer shares the whole batch reservation to bound retained
    // batches even when callers keep just one buffer from each.
    Buffer::from(Bytes::from_owner(BufferOwner {
        buffer,
        _reservation: reservation.clone(),
    }))
}

#[test]
fn distinct_arrays_need_no_order_vector() {
    use arrow::array::Int64Array;

    let batch = RecordBatch::try_from_iter([
        ("a", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("b", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ])
    .unwrap();
    let (schema, arrays, _) = batch.into_parts();
    for backing in [Backing::Compact, Backing::Detached] {
        for capacity in [2, 128] {
            let mut columns = Vec::with_capacity(capacity);
            columns.extend_from_slice(&arrays);
            let slots = columns.as_ptr();
            let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
            let projection = Projection::plan(batch, backing).unwrap();
            assert_eq!(projection.order.capacity(), 0);
            assert_eq!(projection.slots.len(), 0);
            if capacity == 2 {
                assert_eq!(projection.slots.capacity(), 2);
                assert_eq!(projection.slots.as_ptr(), slots);
            } else {
                assert_eq!(projection.slots.capacity(), 0);
            }
        }
    }
}
