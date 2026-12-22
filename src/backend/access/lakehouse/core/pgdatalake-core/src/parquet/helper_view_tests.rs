use super::{BatchColumnView, ParquetRows, RecordBatch, StorageError};
use crate::memory::{front, read::ReadBudget};
use arrow::array::{ArrayRef, Int32Array, UInt32Array};
use std::sync::Arc;

fn duplicate() -> ParquetRows {
    let batch = RecordBatch::try_from_iter([
        (
            "private",
            Arc::new(UInt32Array::from(vec![7, 9])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int32Array::from(vec![Some(4), None])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
    rows.column_names = vec!["id".into(), "id".into()];
    rows.column_indices = vec![1, 1, 0];
    rows.projection_len = 2;
    rows
}

#[test]
fn release_batch_without_invalidating_held_projection() {
    let ids = Arc::new(Int32Array::from(vec![11]));
    let key = Arc::new(UInt32Array::from(vec![7]));
    let projected = Arc::downgrade(&ids);
    let private = Arc::downgrade(&key);
    let batch =
        RecordBatch::try_from_iter([("s", ids as ArrayRef), ("key", key as ArrayRef)]).unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)).chain(
        std::iter::from_fn(move || {
            assert!(
                private.upgrade().is_none(),
                "private column still owned at decoder entry"
            );
            None
        }),
    ));
    rows.column_indices.push(1);
    let held = rows.next_file_batch(0).unwrap().unwrap();
    assert!(rows.next_file_batch(0).unwrap().is_none());
    drop(rows);
    assert_eq!(held.data.num_columns(), 1);
    assert_eq!(projected.upgrade().unwrap().value(0), 11);
    drop(held);
    assert!(projected.upgrade().is_none());
}

#[test]
fn helper_views_need_credit_for_each_occurrence_before_conversion() {
    let bytes = 8 + 2 * (size_of::<BatchColumnView>() + 2 * (1 + size_of::<i64>()));
    for exact in [false, true] {
        std::thread::spawn(move || {
            let available = bytes as u64 - u64::from(!exact);
            let credit = ReadBudget::for_test(available);
            front::install_helper(Some(credit.clone()));
            let mut rows = duplicate();
            let result = rows.next_file_batch(8);
            if exact {
                let out = result.unwrap().unwrap();
                assert_eq!(out.data.num_columns(), 2);
                assert_eq!(out.live_idx, [0, 1]);
            } else {
                assert!(
                    matches!(result, Err(StorageError::MemoryBudgetExhausted(_))),
                    "worker returned a batch without funding both column views"
                );
                assert!(matches!(
                    rows.next_file_batch(8),
                    Err(StorageError::MemoryBudgetExhausted(_))
                ));
            }
            assert_eq!(credit.free(), available);
        })
        .join()
        .unwrap();
    }
}

#[test]
fn helper_views_check_physical_text_before_conversion_and_refund_on_error() {
    use super::BatchSpan;
    use arrow::array::StringArray;
    let batch = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringArray::from(vec!["é", "a\0b"])) as ArrayRef,
    )])
    .unwrap();
    let bytes = 8
        + size_of::<BatchColumnView>()
        + 2 * (1 + size_of::<String>() + size_of::<BatchSpan>())
        + 5;
    std::thread::spawn(move || {
        let credit = ReadBudget::for_test(bytes as u64);
        front::install_helper(Some(credit.clone()));
        let cursor = || {
            let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch.clone())));
            rows.deletes.positions.insert(1);
            rows
        };

        // Even a deleted row must be accounted for if the view is built.
        let competing = front::ExecutionPermit::take(1).unwrap();
        let mut short = cursor();
        assert!(matches!(
            short.next_file_batch(0),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        drop(competing);
        assert_eq!(credit.free(), bytes as u64);
        assert!(matches!(
            short.next_file_batch(0),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));

        let serial = cursor().next_batch().unwrap_err();
        let mut funded = cursor();
        let Err(StorageError::Decode(message)) = funded.next_file_batch(0) else {
            panic!("expected the same conversion failure as serial");
        };
        assert!(message.contains("interior NUL"));
        assert!(matches!(serial, StorageError::Decode(text) if text == message));
        assert_eq!(credit.free(), bytes as u64);

        // A completely deleted batch never starts conversion.
        let all = front::ExecutionPermit::take(bytes as u64 - 8).unwrap();
        let mut deleted = cursor();
        deleted.deletes.positions.insert(0);
        assert!(deleted.next_file_batch(0).unwrap().is_none());
        drop(all);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_views_skip_private_keys_and_filter_with_no_extra_credit() {
    use crate::scan::ScanPredicate;
    std::thread::spawn(|| {
        let bytes = 8 + 2 * (size_of::<BatchColumnView>() + 2 * (1 + size_of::<i64>()));
        let credit = ReadBudget::for_test(bytes as u64);
        front::install_helper(Some(credit.clone()));
        let mut rows = duplicate();
        rows.row_filter = Some(super::RowFilterSet::compile(
            &ScanPredicate::Eq { field: "id".into(), value: 9.into() },
            &["id", "id"],
        ));
        let out = rows.next_file_batch(0).unwrap().unwrap();
        // 4 fails the predicate. The null is left for the SQL recheck.
        assert_eq!(out.live_idx, [1]);
        assert_eq!(credit.free(), bytes as u64 - 8);
        drop(out);
        assert_eq!(credit.free(), bytes as u64);

        let _held = front::ExecutionPermit::take(bytes as u64 - 8).unwrap();
        let mut count = duplicate();
        count.projection_len = 0;
        let batch = count.next_file_batch(0).unwrap().unwrap();
        assert_eq!(batch.data.num_columns(), 0);
        assert_eq!(batch.live_idx, [0, 1]);
        assert_eq!(credit.free(), 0);
        drop(batch);
        let mut unknown = duplicate();
        unknown.column_indices[0] = 0;
        assert!(matches!(unknown.next_file_batch(0), Err(StorageError::MemoryBudgetExhausted(message)) if message.contains("unknown")));
    }).join().unwrap();
}

#[test]
fn helper_live_index_requires_credit_before_zero_column_output() {
    for bytes in [7, 8] {
        std::thread::spawn(move || {
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            let mut rows = duplicate();
            rows.projection_len = 0;
            rows.deletes.positions.insert(0);
            let result = rows.next_file_batch(0);
            if bytes < 8 {
                assert!(
                    matches!(result, Err(StorageError::MemoryBudgetExhausted(_))),
                    "worker allocated a two-row live index with only seven bytes"
                );
            } else {
                let pending = result.unwrap().unwrap();
                assert_eq!(pending.live_idx, [1]);
                assert_eq!(credit.free(), 0);
                drop(pending);
                assert_eq!(credit.free(), bytes);
            }
        })
        .join()
        .unwrap();
    }
}
