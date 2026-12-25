//! Both ownership paths run without PostgreSQL or an instance owner.
use super::{retain_indexed, ReaderAdmission, RetainedBatchBudget, RetainedBatchError};
use arrow::array::{ArrayRef, Int64Array, StringArray, StructArray, UInt8Array};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

type Error = RetainedBatchError;

#[test]
fn one_projection_two_ownership_policies() {
    let mut values = Vec::with_capacity(128);
    values.extend(0..8_i64);
    let values = Int64Array::from(values);
    let capacity = values.values().inner().capacity();
    let a = Arc::new(values.slice(1, 2)) as ArrayRef;
    let b = Arc::new(values.slice(2, 2)) as ArrayRef;
    let source = RecordBatch::try_from_iter([("a", a.clone()), ("b", b), ("a2", a)]).unwrap();

    let reader = ReaderAdmission::new(1, 1, capacity);
    let mut budget = RetainedBatchBudget::new(1, capacity);
    budget.attach(&reader);
    let public = budget.retain(source.clone()).unwrap();
    assert_eq!(reader.retained_bytes(), capacity);
    assert_eq!(budget.stats().delivered_buffer_bytes, 32);
    let original = source.column(0).to_data().buffers()[0].as_ptr();
    assert_eq!(
        public.record_batch().column(0).to_data().buffers()[0].as_ptr(),
        original
    );

    let mut indices = Vec::with_capacity(9);
    indices.push(1);
    let expected = 32 + indices.capacity() * size_of::<u32>();
    let grant = Arc::new(());
    let weak = Arc::downgrade(&grant);
    let output = retain_indexed(source.clone(), indices, |bytes| {
        assert_eq!(bytes, expected);
        Ok::<_, Error>(grant)
    })
    .unwrap();
    assert_eq!(output.bytes, expected);
    assert_eq!(output.batch, source);
    assert!(Arc::ptr_eq(output.batch.column(0), output.batch.column(2)));
    let tail = output.batch.column(0).to_data().buffers()[0].slice(8);
    assert_ne!(
        output.batch.column(0).to_data().buffers()[0].as_ptr(),
        original
    );
    assert_eq!(tail.typed_data::<i64>(), &[2]);
    drop(public);
    assert_eq!(reader.retained_bytes(), 0);
    drop(output);
    assert!(weak.upgrade().is_some());
    std::thread::spawn(move || drop(tail)).join().unwrap();
    assert!(weak.upgrade().is_none());
}

#[test]
fn validity_offsets_and_values_independently_hold_the_grant() {
    let text =
        Arc::new(StringArray::from(vec![Some("before"), None, Some("é")]).slice(1, 2)) as ArrayRef;
    let source = RecordBatch::try_from_iter([("a", text)]).unwrap();
    let data = source.column(0).to_data();
    let validity = data.nulls().unwrap();
    let bytes = data.buffers().iter().map(Buffer::len).sum::<usize>() + validity.buffer().len() + 4;
    for part in 0..3 {
        let grant = Arc::new(());
        let weak = Arc::downgrade(&grant);
        let output = retain_indexed(source.clone(), vec![1], |requested| {
            assert_eq!(requested, bytes);
            Ok::<_, Error>(grant)
        })
        .unwrap();
        assert_eq!(output.batch, source);
        let held = {
            let copied = output.batch.column(0).to_data();
            if part == 2 {
                let bits = copied.nulls().unwrap();
                assert_eq!(bits.offset(), validity.offset());
                assert_ne!(bits.buffer().as_ptr(), validity.buffer().as_ptr());
                bits.buffer().clone()
            } else {
                assert_ne!(
                    copied.buffers()[part].as_ptr(),
                    data.buffers()[part].as_ptr()
                );
                copied.buffers()[part].clone()
            }
        };
        drop(output);
        assert!(weak.upgrade().is_some());
        drop(held);
        assert!(weak.upgrade().is_none());
    }
}

#[test]
fn count_only_indices_keep_their_own_capacity_and_grant() {
    let source =
        RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
            .unwrap()
            .project(&[])
            .unwrap();
    let mut indices = Vec::with_capacity(16);
    indices.push(1);
    let ptr = indices.as_ptr();
    let capacity = indices.capacity() * size_of::<u32>();
    let grant = Arc::new(());
    let weak = Arc::downgrade(&grant);
    let output = retain_indexed(source, indices, |bytes| {
        assert_eq!(bytes, capacity);
        Ok::<_, Error>(grant)
    })
    .unwrap();
    assert_eq!(output.batch.num_rows(), 2);
    assert_eq!(output.live_idx.as_ptr(), ptr);
    let held = output.live_idx.slice(0, 1);
    drop(output);
    assert!(weak.upgrade().is_some());
    assert_eq!(held, [1]);
    drop(held);
    assert!(weak.upgrade().is_none());
}

#[test]
fn indexed_output_detaches_foreign_storage_without_widening_public_types() {
    struct External(Arc<Vec<u8>>);
    impl AsRef<[u8]> for External {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    let owner = Arc::new(vec![7; 65536]);
    let weak = Arc::downgrade(&owner);
    let bytes = Buffer::from(bytes::Bytes::from_owner(External(owner)));
    let array = UInt8Array::new(ScalarBuffer::new(bytes, 500, 3), None);
    let source = RecordBatch::try_from_iter([("a", Arc::new(array) as ArrayRef)]).unwrap();
    let budget = RetainedBatchBudget::new(1, usize::MAX);
    assert!(matches!(
        budget.retain(source.clone()),
        Err(Error::UnsupportedType(_))
    ));
    assert_eq!(budget.stats().retained_batches, 0);
    let output = retain_indexed(source, vec![2], |bytes| {
        assert_eq!(bytes, 7);
        Ok::<_, Error>(())
    })
    .unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(
        output.batch.column(0).to_data().buffers()[0].as_slice(),
        &[7; 3]
    );
}

#[test]
fn nested_output_declines_before_reservation_and_grant_errors_propagate() {
    let nested = Arc::new(StructArray::new_empty_fields(1, None)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("nested", nested)]).unwrap();
    let result = retain_indexed(batch, vec![0], |_| -> Result<(), Error> {
        panic!("reserved nested output")
    });
    assert!(matches!(result, Err(Error::UnsupportedType(_))));

    let values = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("a", values)]).unwrap();
    let result = retain_indexed(batch, vec![0], |bytes| {
        assert_eq!(bytes, 12);
        Err::<(), _>(Error::LimitExceeded {
            max_batches: 1,
            max_bytes: 11,
            retained_batches: 0,
            retained_bytes: 0,
            requested_bytes: bytes,
        })
    });
    assert!(matches!(
        result,
        Err(Error::LimitExceeded {
            requested_bytes: 12,
            ..
        })
    ));
}
