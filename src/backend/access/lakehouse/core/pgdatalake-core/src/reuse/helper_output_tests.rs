//! Helper output lifetime under the real Linux owner.
use super::{Server, Table, MIB};
use crate::memory::front::{flush_all, set_enabled};
use crate::scan_helpers::{FileBatch, Limits, ScanPool};
use crate::storage::ReadCancellation;
use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

fn owner(limit: u64) -> Server {
    let table = Table::new();
    let server = Server::start(1, limit, 0, table.bytes(), &table);
    super::super::set_owner(Some(&server.path));
    set_enabled(true);
    server
}

fn pool(batch: RecordBatch) -> ScanPool {
    ScanPool::launch(
        1,
        ReadCancellation::default(),
        Limits {
            workers: 1,
            batches: 1,
            bytes: MIB as usize,
        },
        move |file, emit| {
            emit(FileBatch {
                file,
                start_abs: 17,
                live_idx: vec![0],
                data: batch.clone(),
            })
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap()
}

#[test]
fn scan_helpers_fund_the_last_independent_buffer_after_join() {
    let server = owner(MIB);
    let mut pool = pool(one());
    let out = pool.next().unwrap().unwrap();
    let tail = out.data.column(0).to_data().buffers()[0].slice(8);
    drop(out);
    assert!(pool.next().unwrap().is_none());
    drop(pool);
    flush_all();
    assert_eq!(server.memory()["execution_bytes"], 28);
    std::thread::spawn(move || drop(tail)).join().unwrap();
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_keep_indices_alive_without_projected_columns() {
    let server = owner(4);
    let mut pool = pool(one().project(&[]).unwrap());
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.data.num_rows(), 3);
    let indices = out.live_idx;
    drop(out.data);
    pool.stop();
    flush_all();
    assert_eq!(indices, [0]);
    assert_eq!(server.memory()["execution_bytes"], 4);
    drop(indices);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

fn one() -> RecordBatch {
    let values = Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef;
    RecordBatch::try_from_iter([("a", values)]).unwrap()
}

#[test]
fn scan_helpers_reject_transfer_one_byte_short() {
    use crate::read_binding::TaskOpenError;
    use crate::scan_helpers::UnitError;
    use crate::storage::StorageError;
    let server = owner(27);
    let mut pool = pool(one());
    assert!(matches!(
        pool.next(),
        Err(UnitError::Task(TaskOpenError::Storage(
            StorageError::MemoryBudgetExhausted(_)
        )))
    ));
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_fund_projected_slices_and_their_independent_validity() {
    let server = owner(MIB);
    let a = Int64Array::from(vec![Some(7), Some(8), None, Some(10)]).slice(1, 2);
    let values = Arc::new(a) as ArrayRef;
    let source = RecordBatch::try_from_iter([("a", values.clone()), ("b", values)]).unwrap();
    let mut pool = pool(source.clone());
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.data, source);
    assert!(Arc::ptr_eq(out.data.column(0), out.data.column(1)));
    let validity = out.data.column(0).nulls().unwrap().clone();
    let src = source.column(0).nulls().unwrap();
    assert_ne!(src.buffer().data_ptr(), validity.buffer().data_ptr());
    assert_eq!(validity.offset(), src.offset());
    let expected = 4 + 2 * 8 + src.buffer().len();
    drop(out);
    pool.stop();
    flush_all();
    assert_eq!(server.memory()["execution_bytes"], expected);
    assert!(validity.is_null(1));
    drop(validity);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_do_not_pin_foreign_allocations_with_an_output_slice() {
    use arrow::array::UInt8Array;
    use arrow::buffer::{Buffer, ScalarBuffer};
    struct External(Arc<Vec<u8>>);
    impl AsRef<[u8]> for External {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    let server = owner(7);
    let large = Arc::new(vec![42; 65536]);
    let owner = Arc::downgrade(&large);
    let data = Buffer::from(bytes::Bytes::from_owner(External(large)));
    let values = Arc::new(UInt8Array::new(ScalarBuffer::new(data, 500, 3), None)) as ArrayRef;
    let mut pool = pool(RecordBatch::try_from_iter([("a", values)]).unwrap());
    let out = pool.next().unwrap().unwrap();
    pool.stop();
    drop(pool);
    assert!(
        owner.upgrade().is_none(),
        "output retained an external allocation"
    );
    assert_eq!(
        out.data.column(0).to_data().buffers()[0].as_slice(),
        &[42; 3]
    );
    assert_eq!(server.memory()["execution_bytes"], 7);
    drop(out);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_fund_blocked_output_and_return_credit_on_stop() {
    let server = owner(56);
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        Limits {
            workers: 1,
            batches: 1,
            bytes: 28,
        },
        move |file, emit| {
            for start_abs in [0, 3] {
                emit(FileBatch {
                    file,
                    start_abs,
                    live_idx: vec![0],
                    data: one(),
                })?;
            }
            Ok(())
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap();
    pool.wait_for_blocked(1);
    assert_eq!(server.memory()["execution_bytes"], 56);
    pool.stop();
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_caller_borrows_until_next_pull_or_stop() {
    use crate::ffi::scan_helpers_tests::check_funded_output;
    use arrow::array::{BinaryArray, Decimal128Array, TimestampMillisecondArray};
    let server = owner(MIB);
    let columns = RecordBatch::try_from_iter([
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![123])) as ArrayRef,
        ),
        (
            "d",
            Arc::new(
                Decimal128Array::from(vec![789])
                    .with_precision_and_scale(30, 2)
                    .unwrap(),
            ) as ArrayRef,
        ),
        (
            "b",
            Arc::new(BinaryArray::from(vec![b"a\0b".as_slice()])) as ArrayRef,
        ),
    ])
    .unwrap();
    for stop in [false, true] {
        for (batch, bytes) in [
            (columns.clone(), 8 + 16 + 8 + 3 + 4),
            (columns.project(&[]).unwrap(), 4),
        ] {
            check_funded_output(
                batch.num_columns() as u64,
                pool(batch),
                |live| {
                    flush_all();
                    assert_eq!(
                        server.memory()["execution_bytes"],
                        if live { bytes } else { 0 }
                    );
                },
                stop,
            );
        }
    }
}

#[test]
fn scan_helpers_conversion_error_releases_output_before_stop() {
    use arrow::array::StringArray;
    let server = owner(MIB);
    let text = Arc::new(StringArray::from(vec!["bad\0text"])) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("bad", text)]).unwrap();
    crate::ffi::scan_helpers_tests::check_failed_output(pool(batch), || {
        flush_all();
        assert_eq!(server.memory()["records"], 0);
    });
}

#[test]
fn scan_helpers_decline_nested_output_before_queueing() {
    use crate::read_binding::TaskOpenError;
    use crate::scan_helpers::UnitError;
    use crate::storage::StorageError;
    use arrow::array::StructArray;
    let server = owner(MIB);
    for array in [
        StructArray::from(one()),
        StructArray::new_empty_fields(3, None),
    ] {
        let col = Arc::new(array) as ArrayRef;
        let mut pool = pool(RecordBatch::try_from_iter([("nested", col)]).unwrap());
        assert!(matches!(
            pool.next(),
            Err(UnitError::Task(TaskOpenError::Storage(
                StorageError::Decode(_)
            )))
        ));
    }
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_fund_spare_index_capacity_and_reject_a_small_lane_first() {
    use crate::scan_helpers::UnitError;
    let server = owner(64);
    let start = |bytes| {
        ScanPool::launch(
            1,
            ReadCancellation::default(),
            Limits {
                workers: 1,
                batches: 1,
                bytes,
            },
            move |file, emit| {
                let mut live_idx = Vec::with_capacity(16);
                live_idx.push(1);
                emit(FileBatch {
                    file,
                    start_abs: 0,
                    live_idx,
                    data: one().project(&[]).unwrap(),
                })
            },
            |worker| std::thread::Builder::new().spawn(worker),
        )
        .unwrap()
    };
    let mut exact = start(64);
    let output = exact.next().unwrap().unwrap();
    assert_eq!(output.live_idx, [1]);
    assert_eq!(server.memory()["execution_bytes"], 64);
    let mut short = start(63);
    assert!(matches!(
        short.next(),
        Err(UnitError::BatchTooLarge {
            bytes: 64,
            limit: 63
        })
    ));
    assert_eq!(server.memory()["refused"], 0);
    drop(output);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_copy_sliced_boolean_and_variable_width_buffers() {
    use arrow::array::{BooleanArray, LargeBinaryArray, StringArray};
    let server = owner(MIB);
    let columns = RecordBatch::try_from_iter([
        (
            "bits",
            Arc::new(BooleanArray::from(vec![true, false, true]).slice(1, 2)) as ArrayRef,
        ),
        (
            "bytes",
            Arc::new(
                LargeBinaryArray::from(vec![Some(b"prefix".as_slice()), None, Some(b"tail")])
                    .slice(1, 2),
            ) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from(vec!["prefix", "é", ""]).slice(1, 2)) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut pool = pool(columns.clone());
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.data, columns);
    let offsets = out.data.column(1).to_data().buffers()[0].clone();
    drop(out);
    pool.stop();
    flush_all();
    assert_eq!(server.memory()["records"], 1);
    drop(offsets);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}
