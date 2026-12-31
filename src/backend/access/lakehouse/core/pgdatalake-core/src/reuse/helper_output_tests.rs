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

fn pool(batch: RecordBatch, execution_bytes: u64) -> ScanPool {
    with_caller(batch, execution_bytes, 0)
}

fn with_caller(batch: RecordBatch, execution_bytes: u64, caller_bytes: usize) -> ScanPool {
    ScanPool::launch(
        1,
        ReadCancellation::default(),
        Limits {
            workers: 1,
            batches: 1,
            bytes: usize::try_from(MIB).unwrap(),
            execution_bytes,
            caller_bytes,
        },
        move |file, emit| {
            emit(FileBatch {
                view: None,
                index_credit: None,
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
    let mut pool = pool(one(), 28);
    let out = pool.next().unwrap().unwrap();
    let tail = out.columns[0].to_data().buffers()[0].slice(8);
    drop(out);
    assert!(pool.next().unwrap().is_none());
    drop(pool);
    flush_all();
    assert_eq!(server.memory()["execution_bytes"], 28);
    // The final reference dies on another pool's worker. Neither its
    // own grant nor the earlier one can be settled by that worker.
    let last = std::sync::Mutex::new(Some(tail));
    let mut other = super::helper(1, move || {
        drop(last.lock().unwrap().take());
        flush_all();
    });
    assert!(other.next().unwrap().is_none());
    assert_eq!(server.memory()["execution_bytes"], 29);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_keep_indices_alive_without_projected_columns() {
    let server = owner(4);
    let mut pool = pool(one().project(&[]).unwrap(), 4);
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.rows, 3);
    let indices = out.live_idx;
    drop(out.columns);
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
    let mut pool = pool(one(), 27);
    assert!(matches!(
        pool.next(),
        Err(UnitError::Task(TaskOpenError::Storage(
            StorageError::MemoryBudgetExhausted(_)
        )))
    ));
    flush_all();
    assert_eq!(server.memory()["refused"], 0);
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_fund_projected_slices_and_their_independent_validity() {
    let server = owner(MIB);
    let a = Int64Array::from(vec![Some(7), Some(8), None, Some(10)]).slice(1, 2);
    let values = Arc::new(a) as ArrayRef;
    let source = RecordBatch::try_from_iter([("a", values.clone()), ("b", values)]).unwrap();
    let src = source.column(0).nulls().unwrap();
    let expected = 4 + 2 * 8 + src.buffer().len();
    let mut pool = pool(source.clone(), expected as u64);
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.rows, source.num_rows());
    assert_eq!(out.columns, source.columns());
    assert!(Arc::ptr_eq(&out.columns[0], &out.columns[1]));
    let validity = out.columns[0].nulls().unwrap().clone();
    assert_ne!(src.buffer().data_ptr(), validity.buffer().data_ptr());
    assert_eq!(validity.offset(), src.offset());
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
    let mut pool = pool(RecordBatch::try_from_iter([("a", values)]).unwrap(), 7);
    let out = pool.next().unwrap().unwrap();
    pool.stop();
    drop(pool);
    assert!(
        owner.upgrade().is_none(),
        "output retained an external allocation"
    );
    assert_eq!(out.columns[0].to_data().buffers()[0].as_slice(), &[42; 3]);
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
            caller_bytes: 0,
            execution_bytes: 56,
        },
        move |file, emit| {
            for start_abs in [0, 3] {
                emit(FileBatch {
                    view: None,
                    index_credit: None,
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
    assert_eq!(server.memory()["records"], 1);
    pool.cancel();
    assert!(matches!(
        pool.next(),
        Err(crate::scan_helpers::UnitError::Cancelled)
    ));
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
            let caller = if batch.num_columns() == 0 {
                0
            } else {
                3 * (descriptors() + 1) + 16 + size_of::<crate::parquet::BatchSpan>()
            };
            let bytes = bytes + caller as u64;
            check_funded_output(
                batch.num_columns() as u64,
                with_caller(batch, bytes, caller),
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
    let batch = RecordBatch::try_from_iter([
        ("first", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("bad", text),
    ])
    .unwrap();
    crate::ffi::scan_helpers_tests::check_failed_output(with_caller(batch, MIB, 4096), || {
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
        let mut pool = pool(RecordBatch::try_from_iter([("nested", col)]).unwrap(), MIB);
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
                caller_bytes: 0,
                execution_bytes: 64,
            },
            move |file, emit| {
                let mut live_idx = Vec::with_capacity(16);
                live_idx.push(1);
                emit(FileBatch {
                    view: None,
                    index_credit: None,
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
    assert!(exact.next().unwrap().is_none());
    drop(output);
    flush_all();
    let mut short = start(63);
    assert!(matches!(
        short.next(),
        Err(UnitError::BatchTooLarge {
            bytes: 64,
            limit: 63
        })
    ));
    assert_eq!(server.memory()["refused"], 0);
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
    let mut pool = pool(columns.clone(), MIB);
    let out = pool.next().unwrap().unwrap();
    assert_eq!(out.rows, columns.num_rows());
    assert_eq!(out.columns, columns.columns());
    let offsets = out.columns[1].to_data().buffers()[0].clone();
    drop(out);
    pool.stop();
    flush_all();
    assert_eq!(server.memory()["records"], 1);
    drop(offsets);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HelperVector {
    version: u8,
    ledger_capacity_bytes: u64,
    unfunded_capacity_bytes: u64,
    execution_bytes: u64,
    queue_bytes: usize,
    first_debit_bytes: u64,
    second_debit_bytes: u64,
}

impl HelperVector {
    fn limits(&self) -> Limits {
        Limits {
            workers: 1,
            batches: 1,
            bytes: self.queue_bytes,
            caller_bytes: 0,
            execution_bytes: self.execution_bytes,
        }
    }
}

fn helper_vector() -> HelperVector {
    let json = include_str!("../../tests/fixtures/reader-f5-helper-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let v: HelperVector = serde_json::from_str(json).unwrap();
    assert_eq!(v.version, 1);
    assert!(v.queue_bytes > 0 && v.queue_bytes as u64 <= v.unfunded_capacity_bytes);
    assert_eq!(
        v.unfunded_capacity_bytes.checked_add(1),
        Some(v.execution_bytes)
    );
    assert!(v.first_debit_bytes > 0 && v.second_debit_bytes > 0);
    assert_eq!(
        v.first_debit_bytes.checked_add(v.second_debit_bytes),
        Some(v.execution_bytes)
    );
    // The backend has room for a request that must fail locally.
    assert!(v.ledger_capacity_bytes.saturating_sub(v.execution_bytes) > v.second_debit_bytes);
    v
}

fn register_with_trace(server: &Server, client: &super::Client) -> (serde_json::Value, usize) {
    // An extra connection is visible even if it changes no balance.
    let (initial, start) = server.memory_trace();
    assert_eq!(client.register(), Some(super::Budget::On));
    let (idle, registered) = server.memory_trace();
    assert_eq!(initial, idle);
    assert_eq!(idle["records"], 0);
    assert_eq!(registered, start + 2); // Registration and status.
    (idle, registered)
}

#[test]
fn scan_helpers_use_one_backend_grant_before_spawn_and_never_call_the_owner() {
    use crate::memory::front::{acquire, Credit, ExecutionPermit};
    use crate::storage::StorageError;
    let v = helper_vector();
    let server = owner(v.ledger_capacity_bytes);
    let client = super::super::owner_client().unwrap();
    let (idle, _) = register_with_trace(&server, &client);
    let backend = std::thread::current().id();
    let (send, recv) = std::sync::mpsc::channel();
    let mut funded = None;
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        v.limits(),
        move |_, _| {
            // Give this thread a known address so mere absence cannot pass the check.
            super::super::set_owner(client.path.as_deref());
            assert!(super::super::owner_client().is_none());
            assert!(client.register().is_none());
            assert!(client.reserve(super::GrantClass::Execution, 1).is_none());
            assert!(client.release(0).is_none());
            assert_eq!(acquire(1), Credit::Refused);
            set_enabled(false);
            let refused = |bytes| {
                assert!(matches!(
                    ExecutionPermit::take(bytes),
                    Err(StorageError::MemoryBudgetExhausted(_))
                ));
            };
            let part = ExecutionPermit::take(v.first_debit_bytes).unwrap();
            refused(v.second_debit_bytes + 1);
            let rest = ExecutionPermit::take(v.second_debit_bytes).unwrap();
            refused(u64::MAX);
            drop(part);
            let replacement = ExecutionPermit::take(v.first_debit_bytes).unwrap();
            refused(1);
            drop((rest, replacement));
            flush_all();
            send.send(std::thread::current().id()).unwrap();
            Ok(())
        },
        |worker| {
            assert_eq!(std::thread::current().id(), backend);
            let (before, accepted) = server.memory_trace();
            assert_eq!(before["execution_bytes"], v.execution_bytes, "before spawn");
            assert_eq!(before["records"], 1);
            assert_eq!(before["holders"][0]["pid"], std::process::id());
            assert_eq!(before["retention_bytes"], 0);
            assert_eq!(before["refused"], 0);
            assert!(funded.replace((before, accepted)).is_none());
            std::thread::Builder::new().spawn(worker)
        },
    )
    .unwrap();
    assert!(pool.next().unwrap().is_none());
    assert_ne!(recv.try_recv().unwrap(), backend);
    let (before, at_spawn) = funded.unwrap();
    let (after, at_join) = server.memory_trace();
    assert_eq!(after, before);
    // A helper contacting the owner would add at least one connection
    // beyond the caller's own status request, even with a net zero debit.
    assert_eq!(at_join, at_spawn + 1);
    assert_eq!(super::super::ledger().pending_count(), 1);
    flush_all();
    assert!(!super::super::ledger().has_pending());
    assert_eq!(server.memory(), idle);

    let probe = ExecutionPermit::take(v.ledger_capacity_bytes).unwrap();
    assert_eq!(server.memory()["execution_bytes"], v.ledger_capacity_bytes);
    drop(probe);
    flush_all();
    assert_eq!(server.memory(), idle);
}

#[test]
fn scan_helpers_reject_an_unfunded_pool_before_startup() {
    use crate::read_binding::TaskOpenError;
    use crate::scan_helpers::UnitError;
    use crate::storage::StorageError;
    let v = helper_vector();
    let server = owner(v.unfunded_capacity_bytes);
    let mut idle = server.memory();
    let result = ScanPool::launch(
        1,
        ReadCancellation::default(),
        v.limits(),
        |_, _| panic!("unfunded work"),
        |_| panic!("spawned without funding"),
    );
    assert!(matches!(
        result,
        Err(UnitError::Task(TaskOpenError::Storage(
            StorageError::MemoryBudgetExhausted(_)
        )))
    ));
    assert!(!super::super::ledger().has_pending());
    idle["refused"] = 1.into();
    assert_eq!(server.memory(), idle);
}

#[test]
fn scan_helpers_cannot_double_spend_one_pool_reservation() {
    use crate::memory::front::ExecutionPermit;
    let server = owner(128);
    let (send, recv) = std::sync::mpsc::channel();
    let mut pool = ScanPool::launch(
        2,
        ReadCancellation::default(),
        Limits {
            workers: 2,
            batches: 2,
            bytes: 128,
            caller_bytes: 0,
            execution_bytes: 64,
        },
        move |_, _| {
            // Hold any successful debit until both workers have finished.
            send.send(ExecutionPermit::take(33).ok()).unwrap();
            Ok(())
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap();
    assert!(pool.next().unwrap().is_none());
    let results = [recv.try_recv().unwrap(), recv.try_recv().unwrap()];
    assert_eq!(results.iter().flatten().count(), 1);
    flush_all();
    assert_eq!(server.memory()["execution_bytes"], 64);
    assert_eq!(server.memory()["refused"], 0);
    drop(results);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_skip_unused_credit_and_unwind_partial_startup() {
    use crate::scan_helpers::UnitError;
    let server = owner(64);
    let limits = Limits {
        workers: 2,
        batches: 2,
        bytes: 64,
        caller_bytes: 0,
        execution_bytes: 64,
    };
    let no_start = |files, token, limits| {
        ScanPool::launch(
            files,
            token,
            limits,
            |_, _| panic!("unexpected work"),
            |_| panic!("unexpected spawn"),
        )
    };
    let cancelled = ReadCancellation::default();
    cancelled.cancel();
    assert!(matches!(
        no_start(2, cancelled, limits),
        Err(UnitError::Cancelled)
    ));
    assert!(matches!(
        no_start(
            2,
            ReadCancellation::default(),
            Limits {
                caller_bytes: 0,
                execution_bytes: 0,
                ..limits
            }
        ),
        Err(UnitError::InvalidLimits)
    ));
    let mut empty = no_start(0, ReadCancellation::default(), limits).unwrap();
    assert!(empty.next().unwrap().is_none());
    assert_eq!(server.memory()["records"], 0);
    let mut starts = 0;
    let result = ScanPool::launch(
        2,
        ReadCancellation::default(),
        limits,
        |_, _| panic!("early dispatch"),
        |worker| {
            starts += 1;
            if starts == 2 {
                return Err(std::io::Error::other("second worker"));
            }
            std::thread::Builder::new().spawn(worker)
        },
    );
    assert!(matches!(result, Err(UnitError::Start(_))));
    assert_eq!(starts, 2);
    assert_eq!(server.memory()["execution_bytes"], 64);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn scan_helpers_keep_owner_transport_off_even_without_budgeting() {
    let server = owner(64);
    set_enabled(false);
    let client = server.client();
    let (idle, registered) = register_with_trace(&server, &client);
    let backend = std::thread::current().id();
    let (send, recv) = std::sync::mpsc::channel();
    let mut pool = super::helper(0, move || {
        assert!(!crate::memory::front::enabled());
        super::super::set_owner(client.path.as_deref());
        assert!(super::super::owner_client().is_none());
        assert!(client.register().is_none());
        assert!(client.reserve(super::GrantClass::Execution, 1).is_none());
        assert!(client.release(0).is_none());
        send.send(std::thread::current().id()).unwrap();
    });
    assert!(pool.next().unwrap().is_none());
    assert_ne!(recv.try_recv().unwrap(), backend);
    let (after, at_join) = server.memory_trace();
    assert_eq!(after, idle);
    // No cache reads in this task. Only the caller's status opens a connection.
    assert_eq!(at_join, registered + 1);
}

fn descriptors() -> usize {
    size_of::<crate::parquet::BatchColumnView>() + size_of::<crate::ffi::PgDatalakeBatchColumn>()
}

#[test]
fn scan_helpers_charge_each_view_and_every_physical_row_before_conversion() {
    use crate::ffi::scan_helpers_tests::check_view_limit;
    let server = owner(MIB);
    let batch = one().project(&[0, 0]).unwrap();
    // Both occurrences borrow the same three i64s. Each needs descriptors
    // and three null flags even though the live list contains only one row.
    let exact = 2 * (descriptors() + 3);
    for limit in [exact, exact - 1] {
        let pool = with_caller(batch.clone(), 28 + limit as u64, limit);
        check_view_limit(pool, usize::from(limit == exact), limit < exact);
        flush_all();
        assert_eq!(server.memory()["records"], 0);
    }
}

#[test]
fn scan_helpers_invalidate_previous_view_when_the_next_conversion_is_short() {
    use crate::ffi::scan_helpers_tests::check_view_limit;
    let server = owner(MIB);
    for short in [false, true] {
        let limit = 2 * (descriptors() + 3) - usize::from(short);
        let pool = ScanPool::launch(
            1,
            ReadCancellation::default(),
            Limits {
                workers: 1,
                batches: 1,
                bytes: 28,
                caller_bytes: limit,
                execution_bytes: 56 + limit as u64,
            },
            |file, emit| {
                for count in [1, 2] {
                    emit(FileBatch {
                        view: None,
                        index_credit: None,
                        file,
                        start_abs: 0,
                        live_idx: vec![0],
                        data: one().project(&vec![0; count]).unwrap(),
                    })?;
                }
                Ok(())
            },
            |worker| std::thread::Builder::new().spawn(worker),
        )
        .unwrap();
        pool.wait_for_blocked(1);
        check_view_limit(pool, if short { 1 } else { 2 }, short);
        flush_all();
        assert_eq!(server.memory()["records"], 0);
    }
}

#[test]
fn scan_helpers_protect_the_caller_share_even_before_the_first_pull() {
    use crate::memory::front::ExecutionPermit;
    use crate::scan_helpers::UnitError;
    let server = owner(MIB);
    let limits = Limits {
        workers: 1,
        batches: 1,
        bytes: 28,
        caller_bytes: 35,
        execution_bytes: 64,
    };
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        limits,
        |_, _| {
            assert!(ExecutionPermit::take(30).is_err());
            drop(ExecutionPermit::take(29).unwrap());
            Ok(())
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap();
    assert_eq!(pool.caller_limit(), Some(35));
    assert!(pool.next().unwrap().is_none());
    assert_eq!(pool.caller_limit(), None);
    flush_all();
    assert!(matches!(
        ScanPool::launch(
            1,
            ReadCancellation::default(),
            Limits {
                caller_bytes: 65,
                ..limits
            },
            |_, _| panic!("unexpected work"),
            |_| panic!("unexpected spawn")
        ),
        Err(UnitError::InvalidLimits)
    ));
    assert_eq!(server.memory()["records"], 0);
    assert_eq!(server.memory()["refused"], 0);
}

#[test]
fn scan_helpers_cancel_with_a_live_view_and_a_full_queue() {
    let server = owner(MIB);
    let limit = descriptors() + 3;
    let token = ReadCancellation::default();
    let (queued, full) = std::sync::mpsc::channel();
    let pool = ScanPool::launch(
        1,
        token.clone(),
        Limits {
            workers: 1,
            batches: 1,
            bytes: 28,
            caller_bytes: limit,
            execution_bytes: 84 + limit as u64,
        },
        move |file, emit| {
            for start_abs in [0, 3, 6] {
                emit(FileBatch {
                    view: None,
                    index_credit: None,
                    file,
                    start_abs,
                    live_idx: vec![0],
                    data: one(),
                })?;
                if start_abs == 3 {
                    queued.send(()).unwrap();
                }
            }
            Ok(())
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap();
    pool.wait_for_blocked(1);
    crate::ffi::scan_helpers_tests::cancel_live_view(pool, &token, &full);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
enum Terminal {
    ReadDenied,
    Panicked,
    Cancelled,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TerminalVector {
    version: u8,
    execution_bytes: u64,
    queue_bytes: usize,
    slice_index: usize,
    slice_value: i64,
    cases: [Terminal; 3],
}

fn retain_until_terminal(v: &TerminalVector, case: Terminal) -> ArrayRef {
    use crate::read_binding::TaskOpenError;
    use crate::scan_helpers::UnitError;
    use crate::storage::StorageError;
    use std::sync::{mpsc, Mutex};
    use std::time::Duration;
    use Terminal::{Cancelled, Panicked, ReadDenied};

    const TIMEOUT: Duration = Duration::from_secs(60);

    let (signal, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let (done, finished) = mpsc::channel();
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        Limits {
            workers: 1,
            batches: 1,
            bytes: v.queue_bytes,
            caller_bytes: 0,
            execution_bytes: v.execution_bytes,
        },
        move |file, emit| {
            for start_abs in [0, 3] {
                emit(FileBatch {
                    view: None,
                    index_credit: None,
                    file,
                    start_abs,
                    live_idx: vec![1],
                    data: one(),
                })?;
                if start_abs == 0 {
                    gate.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                }
            }
            match case {
                ReadDenied => Err(StorageError::ReadDenied("scripted denial".into()).into()),
                Panicked => panic!("scripted helper panic"),
                Cancelled => Ok(()),
            }
        },
        move |worker| {
            let done = done.clone();
            std::thread::Builder::new().spawn(move || {
                worker();
                let _ = done.send(());
            })
        },
    )
    .unwrap();
    // Drop the sender before the pool on unwind, releasing a waiting worker.
    let resume = signal;
    let first = pool.next().unwrap().unwrap();
    assert_eq!(first.start_abs, 0);
    assert_eq!(first.live_idx, [1]);
    let slice = first.columns[0].slice(v.slice_index, 1);
    drop(first);
    resume.send(()).unwrap();
    // Wait for the worker to publish its terminal state before pulling again.
    finished.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(pool.work().batches, [2]);
    if case == Cancelled {
        pool.cancel();
    }
    let actual = match pool.next() {
        Err(UnitError::Task(TaskOpenError::Storage(StorageError::ReadDenied(_)))) => ReadDenied,
        Err(UnitError::Panicked) => Panicked,
        Err(UnitError::Cancelled) => Cancelled,
        _ => panic!("expected terminal {case:?} before queued output"),
    };
    assert_eq!(actual, case);
    assert!(pool.next().unwrap().is_none());
    drop(pool);

    slice
}

#[test]
fn scan_helpers_terminal_exit_keeps_the_grant_until_last_slice() {
    use crate::memory::front::ExecutionPermit;
    use Terminal::{Cancelled, Panicked, ReadDenied};

    let json = include_str!("../../tests/fixtures/reader-f5-helper-terminal-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let v: TerminalVector = serde_json::from_str(json).unwrap();
    assert_eq!(v.version, 1);
    assert_eq!((v.execution_bytes, v.queue_bytes), (56, 28));
    assert_eq!((v.slice_index, v.slice_value), (1, 2));
    assert_eq!(v.cases, [ReadDenied, Panicked, Cancelled]);

    let server = owner(v.execution_bytes);
    let (idle, _) = register_with_trace(&server, &super::super::owner_client().unwrap());
    let ledger = super::super::ledger();
    for case in v.cases {
        let slice = retain_until_terminal(&v, case);
        assert_eq!(ledger.pending_count(), 0, "slice must keep the grant");
        flush_all();
        let held = server.memory();
        assert_eq!(held["execution_bytes"], v.execution_bytes);
        assert_eq!(held["records"], 1);
        let values = slice.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(v.slice_value)]);
        std::thread::spawn(move || drop(slice)).join().unwrap();
        assert_eq!(ledger.pending_count(), 1);
        assert_eq!(server.memory(), held);
        flush_all();
        assert_eq!(ledger.pending_count(), 0);
        assert_eq!(server.memory(), idle);

        let probe = ExecutionPermit::take(v.execution_bytes).unwrap();
        assert_eq!(server.memory()["execution_bytes"], v.execution_bytes);
        drop(probe);
        flush_all();
        assert_eq!(server.memory(), idle);
    }
}
