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
    // For mixed arrays each repeat and all later slots name their first
    // output slot. A lone array fills the entire schema without an order.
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

        // Stop at the first distinct array. If every slot shares one Arc,
        // the schema alone records how many times to deliver it.
        let sources = match columns.split_first() {
            Some((first, rest)) if rest.iter().all(|other| Arc::ptr_eq(first, other)) => {
                std::slice::from_ref(first)
            }
            _ => columns.as_slice(),
        };
        for (slot, column) in sources.iter().enumerate() {
            if sources.len() > 1 {
                let identity = Arc::as_ptr(column).cast::<()>();
                let first = *projections.entry(identity).or_insert(slot);
                if first != slot {
                    if order.is_empty() {
                        order.reserve_exact(columns.len() - slot);
                    }
                    order.push(first);
                    continue;
                }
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
        let width = self.schema.fields().len();
        columns.reserve_exact(width);
        // Before the first repeat every column comes from the next array.
        // In the suffix, a slot naming itself consumes the next array.
        let first_repeat = width - self.order.len();
        let mut order = self.order.into_iter();
        for data in self.arrays {
            columns.push(make_array(retain_data(data, self.backing, &grant)?));
            if columns.len() < first_repeat {
                continue;
            }
            for first in order.by_ref() {
                if first == columns.len() {
                    break;
                }
                columns.push(columns[first].clone());
            }
        }
        if columns.len() == 1 && width > 1 {
            columns.resize(width, columns[0].clone());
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

fn retain_data<T: Send + Sync + 'static>(
    data: ArrayData,
    backing: Backing,
    reservation: &Arc<T>,
) -> Result<ArrayData, RetainedBatchError> {
    let (ty, len, nulls, offset, buffers, children) = data.into_parts();
    let buffers = match backing {
        // Mapping owned buffers to buffers lets Vec reuse its slots and
        // transfers the original allocation handles into the grant owners.
        Backing::Compact => buffers
            .into_iter()
            .map(|buffer| retain_buffer(buffer, reservation))
            .collect(),
        Backing::Detached => {
            let spec = layout(&ty);
            let mut buffers = buffers;
            for (index, source) in buffers.iter_mut().enumerate() {
                let alignment = match spec.buffers.get(index) {
                    Some(BufferSpec::FixedWidth { alignment, .. }) => *alignment,
                    _ => 1,
                };
                *source = retain_buffer(copy_aligned(source, alignment)?, reservation);
            }
            buffers
        }
    };
    let nulls = nulls.map(|bits| {
        // A sliced validity bitmap has its own offset, independent of the array.
        let (bit_offset, bit_len) = (bits.offset(), bits.len());
        let buffer = match backing {
            Backing::Compact => bits.into_inner().into_inner(),
            Backing::Detached => Buffer::from_vec(bits.buffer().as_slice().to_vec()),
        };
        NullBuffer::new(BooleanBuffer::new(
            retain_buffer(buffer, reservation),
            bit_offset,
            bit_len,
        ))
    });
    ArrayData::builder(ty)
        .len(len)
        .offset(offset)
        .buffers(buffers)
        .child_data(children)
        .nulls(nulls)
        .build()
        .map_err(RetainedBatchError::from)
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
fn both_backings_reuse_buffer_slots_and_preserve_independent_offsets() {
    use arrow::array::{Array, StringArray};

    let source = StringArray::from(vec!["prefix", "hidden", "été"])
        .to_data()
        .into_builder()
        .offset(1)
        .len(2)
        .nulls(Some(
            NullBuffer::from(vec![true, false, true, false, true]).slice(3, 2),
        ))
        .build()
        .unwrap();
    for backing in [Backing::Compact, Backing::Detached] {
        let data = source.clone();
        let slots = data.buffers().as_ptr();
        let grant = Arc::new(());
        let weak = Arc::downgrade(&grant);
        let funded = retain_data(data, backing, &grant).unwrap();
        assert_eq!(funded.buffers().as_ptr(), slots, "replaced buffer slots");
        assert_eq!(funded.offset(), 1);
        let validity = funded.nulls().unwrap();
        assert_eq!(validity.offset(), 3);
        let before = source
            .buffers()
            .iter()
            .chain([source.nulls().unwrap().buffer()]);
        let after = funded.buffers().iter().chain([validity.buffer()]);
        for (input, output) in before.zip(after) {
            assert_eq!(
                input.as_ptr() == output.as_ptr(),
                matches!(backing, Backing::Compact)
            );
        }
        let held = validity.buffer().clone();
        let values = StringArray::from(funded);
        assert!(values.is_null(0));
        assert_eq!(values.value(1), "été");
        drop(grant);
        drop(values);
        assert!(weak.upgrade().is_some());
        drop(held);
        assert!(weak.upgrade().is_none());
    }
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

#[test]
fn a_late_repeat_records_only_the_remaining_slots() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};

    let mut columns: Vec<ArrayRef> = (0..1024_i64)
        .map(|value| Arc::new(Int64Array::from(vec![value])) as ArrayRef)
        .collect();
    columns.push(columns[17].clone());
    columns.push(Arc::new(Int64Array::from(vec![1024])));
    columns.push(columns[0].clone());
    columns.push(columns[1025].clone());
    let field = Arc::new(Field::new("key", DataType::Int64, false));
    let schema = Arc::new(Schema::new(vec![field; columns.len()]));
    let batch = RecordBatch::try_new(schema, columns).unwrap();

    for backing in [Backing::Compact, Backing::Detached] {
        let projection = Projection::plan(batch.clone(), backing).unwrap();
        assert_eq!(projection.order.capacity(), 4);
        assert_eq!(projection.order, [17, 1025, 0, 1025]);
        let (output, _) = projection
            .fund(|_| Ok::<_, RetainedBatchError>(()))
            .unwrap();
        assert_eq!(output, batch);
        for (slot, first) in [(1024, 17), (1026, 0), (1027, 1025)] {
            assert!(Arc::ptr_eq(output.column(slot), output.column(first)));
        }
    }
}

#[test]
fn a_single_array_needs_no_order_even_when_repeated() {
    use arrow::array::Int64Array;

    let values = Int64Array::from(vec![1, 2, 3]);
    let capacity = values.values().inner().capacity();
    let a = Arc::new(values.slice(0, 2)) as ArrayRef;
    let b = Arc::new(values.slice(1, 2)) as ArrayRef;
    let source = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();

    for backing in [Backing::Compact, Backing::Detached] {
        for indices in [&[][..], &[0], &[0, 0, 0], &[0, 0, 1, 0, 1]] {
            let batch = source.project(indices).unwrap();
            let plan = Projection::plan(batch.clone(), backing).unwrap();
            let distinct = plan.arrays.len();
            if indices.contains(&1) {
                assert_eq!(distinct, 2);
                assert_eq!(plan.order, [0, 2, 0, 2]);
            } else {
                assert_eq!(distinct, usize::from(!indices.is_empty()));
                assert_eq!(plan.order.capacity(), 0);
            }
            let expected = match backing {
                Backing::Compact => capacity * usize::from(distinct > 0),
                Backing::Detached => 2 * size_of::<i64>() * distinct,
            };
            let (output, _) = plan
                .fund(|bytes| {
                    assert_eq!(bytes, expected);
                    Ok::<_, RetainedBatchError>(())
                })
                .unwrap();
            assert_eq!(output, batch);
            assert_eq!(output.num_rows(), 2);
            for (i, column) in output.columns().iter().enumerate() {
                for (j, other) in output.columns().iter().enumerate() {
                    assert_eq!(Arc::ptr_eq(column, other), indices[i] == indices[j]);
                }
            }
        }
    }
}
