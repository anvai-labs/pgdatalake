use super::*;
use crate::scan_helpers::TIMEOUT;
use arrow::array::{ArrayRef, BinaryArray, Int64Array};
use arrow::record_batch::RecordBatch;
use std::sync::mpsc;

fn batch(file: u64, start_abs: u64) -> FileBatch {
    let data =
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
            .unwrap();
    FileBatch {
        index_credit: None,
        file,
        start_abs,
        data,
        live_idx: vec![0],
    }
}

fn limits(workers: usize) -> Limits {
    Limits {
        caller_bytes: 0,
        execution_bytes: 0,
        workers,
        batches: workers,
        bytes: workers * batch(0, 0).charge().unwrap(),
    }
}

fn drain(mut pool: ScanPool) -> Vec<(u64, u64)> {
    let (tx, rx) = mpsc::channel();
    let consumer = thread::spawn(move || {
        let mut seen = Vec::new();
        while let Some(b) = pool.next().unwrap() {
            seen.push((b.file, b.start_abs));
        }
        assert!(pool.handles.is_empty());
        assert!(pool.next().unwrap().is_none());
        tx.send(seen).unwrap();
    });
    let seen = rx.recv_timeout(TIMEOUT).expect("stalled drain");
    consumer.join().unwrap();
    seen
}

#[test]
fn later_files_cannot_block_the_head_or_run_beyond_the_window() {
    let (ready, queued) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let pool = ScanPool::launch(
        9,
        ReadCancellation::default(),
        limits(3),
        move |file, emit| {
            if file == 0 {
                gate.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            }
            if file != 4 {
                emit(batch(file, 0))?;
                ready.send(file).unwrap();
                emit(batch(file, 1))?;
            }
            Ok(())
        },
        spawn,
    )
    .unwrap();
    let mut got = [
        queued.recv_timeout(TIMEOUT).unwrap(),
        queued.recv_timeout(TIMEOUT).unwrap(),
    ];
    got.sort_unstable();
    assert_eq!(got, [1, 2]);
    release.send(()).unwrap();
    let expected: Vec<_> = (0..9)
        .filter(|f| *f != 4)
        .flat_map(|f| [(f, 0), (f, 1)])
        .collect();
    assert_eq!(drain(pool), expected);
}

#[test]
fn shuffled_file_completions_preserve_coverage_even_with_empty_files() {
    for seed in 1..=5 {
        let mut order = [0, 1, 2, 3];
        let mut state = seed;
        for i in (1..order.len()).rev() {
            state = (state * 25173 + 13849) % 65536;
            order.swap(i, state % (i + 1));
        }
        let (done, finished) = mpsc::channel();
        let (send, recv): (Vec<_>, Vec<_>) = (0..4)
            .map(|_| {
                let (tx, rx) = mpsc::channel();
                (tx, Mutex::new(rx))
            })
            .unzip();
        let pool = ScanPool::launch(
            4,
            ReadCancellation::default(),
            limits(4),
            move |file, emit| {
                recv[file as usize]
                    .lock()
                    .unwrap()
                    .recv_timeout(TIMEOUT)
                    .unwrap();
                if file != 2 {
                    emit(batch(file, 7))?;
                }
                done.send(file).unwrap();
                Ok(())
            },
            spawn,
        )
        .unwrap();
        for file in order {
            send[file].send(()).unwrap();
            assert_eq!(finished.recv_timeout(TIMEOUT).unwrap(), file as u64);
        }
        assert_eq!(drain(pool), [(0, 7), (1, 7), (3, 7)]);
    }
}

#[test]
fn count_and_byte_limits_each_block_and_shutdown_joins_full_queues() {
    for (batches, bytes, drop_only) in [(2, 10000, false), (10, limits(2).bytes, true)] {
        let (tx, rx) = mpsc::channel();
        let pool = ScanPool::launch(
            6,
            ReadCancellation::default(),
            Limits {
                caller_bytes: 0,
                execution_bytes: 0,
                workers: 2,
                batches,
                bytes,
            },
            move |file, emit| {
                emit(batch(file, 0))?;
                tx.send(file).unwrap();
                emit(batch(file, 1))?;
                panic!("queue exceeded its limit");
            },
            spawn,
        )
        .unwrap();
        rx.recv_timeout(TIMEOUT).unwrap();
        rx.recv_timeout(TIMEOUT).unwrap();
        pool.wait_for_blocked(2);
        let shared = Arc::downgrade(&pool.shared);
        let (done, stopped) = mpsc::channel();
        let stopper = thread::spawn(move || {
            let mut owned = pool;
            if !drop_only {
                owned.stop();
                owned.stop();
                assert!(owned.handles.is_empty());
                assert!(owned.next().unwrap().is_none());
            }
            drop(owned);
            done.send(()).unwrap();
        });
        stopped.recv_timeout(TIMEOUT).expect("stop deadlocked");
        stopper.join().unwrap();
        assert!(shared.upgrade().is_none());
    }
}

#[test]
fn a_later_failure_or_panic_interrupts_a_full_earlier_queue() {
    for panic in [false, true] {
        let (signal, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let mut pool = ScanPool::launch(
            5,
            ReadCancellation::default(),
            limits(2),
            move |file, emit| {
                if file == 0 {
                    emit(batch(file, 0))?;
                    return emit(batch(file, 1));
                }
                wait.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                assert!(!panic, "injected worker panic");
                Err(UnitError::Task(
                    crate::read_binding::TaskOpenError::IndexOutOfRange(file),
                ))
            },
            spawn,
        )
        .unwrap();
        pool.wait_for_blocked(1);
        signal.send(()).unwrap();
        pool.wait_for_failure();
        let err = pool.next().err().unwrap();
        if panic {
            assert!(matches!(err, UnitError::Panicked));
        } else {
            assert!(matches!(
                err,
                UnitError::Task(crate::read_binding::TaskOpenError::IndexOutOfRange(1))
            ));
        }
        assert!(pool.handles.is_empty());
        assert!(pool.next().unwrap().is_none());
    }
}

#[test]
fn external_cancel_interrupts_a_full_queue_and_discards_pending_rows() {
    let token = ReadCancellation::default();
    let mut pool = ScanPool::launch(
        1,
        token.clone(),
        limits(1),
        |file, emit| {
            emit(batch(file, 0))?;
            emit(batch(file, 1))
        },
        spawn,
    )
    .unwrap();
    pool.wait_for_blocked(1);
    token.cancel();
    assert!(matches!(pool.next(), Err(UnitError::Cancelled)));
    assert!(pool.handles.is_empty());
}

#[test]
fn no_dispatch_on_invalid_limits_empty_inventory_or_partial_start() {
    let mut none = ScanPool::launch(
        0,
        ReadCancellation::default(),
        limits(2),
        |_, _| unreachable!(),
        spawn,
    )
    .unwrap();
    assert!(none.handles.is_empty());
    assert!(none.next().unwrap().is_none());
    for bad in [
        Limits {
            workers: 0,
            ..limits(1)
        },
        Limits {
            batches: 0,
            ..limits(1)
        },
        Limits {
            bytes: 0,
            ..limits(1)
        },
    ] {
        assert!(matches!(
            ScanPool::launch(
                1,
                ReadCancellation::default(),
                bad,
                |_, _| unreachable!(),
                spawn
            ),
            Err(UnitError::InvalidLimits)
        ));
    }
    let (tx, rx) = mpsc::channel();
    let mut first = true;
    let result = ScanPool::launch(
        3,
        ReadCancellation::default(),
        limits(3),
        move |file, _| {
            tx.send(file).unwrap();
            Ok(())
        },
        |worker| {
            if std::mem::take(&mut first) {
                spawn(worker)
            } else {
                Err(std::io::Error::other("injected start failure"))
            }
        },
    );
    assert!(matches!(
        result,
        Err(UnitError::Start(std::io::ErrorKind::Other))
    ));
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn oversized_batch_fails_without_waiting_for_space() {
    let mut cap = limits(2);
    cap.bytes -= 1;
    let mut pool = ScanPool::launch(
        2,
        ReadCancellation::default(),
        cap,
        |file, emit| emit(batch(file, 0)),
        spawn,
    )
    .unwrap();
    assert!(matches!(pool.next(), Err(UnitError::BatchTooLarge { bytes, limit }) if bytes > limit));
    assert!(pool.handles.is_empty());
}

#[test]
fn charge_counts_backing_capacity_nulls_and_indices_once_per_batch() {
    use arrow::array::Array;
    let binary = BinaryArray::from(vec![Some(&[5u8; 8192][..]), None, Some(&[7u8; 64][..])]);
    let data = binary.to_data();
    let bytes = data
        .buffers()
        .iter()
        .map(arrow::buffer::Buffer::capacity)
        .sum::<usize>()
        + data.nulls().unwrap().inner().inner().capacity();
    assert!(bytes >= 8256);
    let mut b = batch(0, 0);
    b.live_idx.reserve(256);
    let index_bytes = b.live_idx.capacity() * size_of::<u32>();
    let col = Arc::new(binary.slice(1, 1)) as ArrayRef;
    b.data = RecordBatch::try_from_iter([("a", col.clone()), ("b", col)]).unwrap();
    assert_eq!(b.charge().unwrap(), bytes + index_bytes);
    b.data = b.data.project(&[]).unwrap();
    assert_eq!(b.charge().unwrap(), index_bytes);
}

impl ScanPool {
    pub(crate) fn wait_for_blocked(&self, count: usize) {
        let (state, _) = self
            .shared
            .changed
            .wait_timeout_while(self.shared.lock(), TIMEOUT, |s| {
                s.blocked < count && s.failure.is_none()
            })
            .unwrap();
        assert_eq!(state.blocked, count, "worker failure: {:?}", state.failure);
    }

    fn wait_for_failure(&self) {
        let (state, _) = self
            .shared
            .changed
            .wait_timeout_while(self.shared.lock(), TIMEOUT, |s| s.failure.is_none())
            .unwrap();
        assert!(state.failure.is_some());
    }
}

#[test]
fn a_panic_after_the_last_end_marker_is_not_successful_eof() {
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        limits(1),
        |_, _| Ok(()),
        |worker| {
            thread::Builder::new().spawn(move || {
                worker();
                panic!("injected teardown panic");
            })
        },
    )
    .unwrap();
    assert!(matches!(pool.next(), Err(UnitError::Panicked)));
    assert!(pool.handles.is_empty());
    assert!(pool.next().unwrap().is_none());
}

#[test]
fn full_byte_share_is_reusable_after_each_pull() {
    let mut cap = limits(2);
    cap.bytes *= 2;
    cap.batches = 12;
    let pool = ScanPool::launch(
        4,
        ReadCancellation::default(),
        cap,
        |file, emit| {
            for row in 0..5 {
                emit(batch(file, row))?;
            }
            Ok(())
        },
        spawn,
    )
    .unwrap();
    pool.wait_for_blocked(2);
    {
        let state = pool.shared.lock();
        assert_eq!(
            state.lanes.iter().map(|lane| lane.bytes).sum::<usize>(),
            cap.bytes
        );
        assert!(state.lanes.iter().all(|lane| lane.queue.len() == 2));
    }
    let expected: Vec<_> = (0..4).flat_map(|f| (0..5).map(move |r| (f, r))).collect();
    assert_eq!(drain(pool), expected);
}

#[test]
fn a_completed_empty_file_holds_its_slot_until_consumed() {
    let (send, recv) = mpsc::channel();
    let mut cap = limits(2);
    cap.workers = 5;
    let pool = ScanPool::launch(
        7,
        ReadCancellation::default(),
        cap,
        move |file, _| {
            send.send(file).unwrap();
            Ok(())
        },
        spawn,
    )
    .unwrap();
    assert_eq!(pool.handles.len(), 2);
    {
        let (state, _) = pool
            .shared
            .changed
            .wait_timeout_while(pool.shared.lock(), TIMEOUT, |s| {
                !s.lanes.iter().all(|lane| lane.done)
            })
            .unwrap();
        assert!(state.lanes.iter().all(|lane| lane.done));
        let mut seen: Vec<_> = recv.try_iter().collect();
        seen.sort_unstable();
        assert_eq!(seen, [0, 1]);
    }
    assert_eq!(drain(pool), [] as [(u64, u64); 0]);
    let mut rest: Vec<_> = recv.iter().collect();
    rest.sort_unstable();
    assert_eq!(rest, [2, 3, 4, 5, 6]);
}

#[test]
fn externally_owned_arrow_slices_are_charged_at_least_to_their_end() {
    use arrow::array::UInt8Array;
    use arrow::buffer::{Buffer, ScalarBuffer};
    let buffer = Buffer::from(bytes::Bytes::from(vec![5; 500]));
    let array = UInt8Array::new(ScalarBuffer::new(buffer, 400, 3), None);
    let mut b = batch(0, 0);
    b.data = RecordBatch::try_from_iter([("slice", Arc::new(array) as ArrayRef)]).unwrap();
    assert!(b.charge().unwrap() >= 403 + b.live_idx.capacity() * size_of::<u32>());
}

#[test]
fn all_valid_slices_still_retain_the_original_validity_buffer() {
    use arrow::array::{Array, StructArray};
    use arrow::datatypes::{DataType, Field};

    let values = Int64Array::from(vec![Some(1), None]).slice(0, 1);
    let mask = values.nulls().unwrap().buffer().capacity();
    assert!(mask > 0);
    assert_eq!(values.null_count(), 0);
    let expected = values.values().inner().capacity() + mask;
    let leaf = Arc::new(values) as ArrayRef;
    let nested = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("n", DataType::Int64, true)),
        leaf.clone(),
    )])) as ArrayRef;
    for column in [leaf, nested] {
        let mut b = batch(0, 0);
        b.data = RecordBatch::try_from_iter([("a", column.clone()), ("b", column)]).unwrap();
        let bytes = expected + b.live_idx.capacity() * size_of::<u32>();
        assert_eq!(b.charge().unwrap(), bytes);
        let start = |limit| {
            let data = b.data.clone();
            ScanPool::launch(
                1,
                ReadCancellation::default(),
                Limits {
                    bytes: limit,
                    ..limits(1)
                },
                move |file, emit| {
                    let mut item = batch(file, 0);
                    item.data = data.clone();
                    emit(item)
                },
                spawn,
            )
            .unwrap()
        };
        assert_eq!(drain(start(bytes)), [(0, 0)]);
        assert!(matches!(
            start(bytes - 1).next(),
            Err(UnitError::BatchTooLarge { bytes: required, limit })
                if required == bytes && limit == bytes - 1
        ));
    }
}

// Exercise both sides of thread creation. A worker that masks itself on
// entry would pass the second check but leave a signal delivery race.
#[cfg(unix)]
#[test]
fn signals_are_blocked_at_spawn_and_in_every_worker() {
    use crate::ffi::scan_helpers_tests::{blocked_signals, with_mixed_mask, HOST_SIGNALS};
    with_mixed_mask(|original| {
        let (send, observations) = mpsc::channel();
        let mut creating = Vec::new();
        let pool = ScanPool::launch(
            3,
            ReadCancellation::default(),
            limits(3),
            move |_, _| {
                send.send(blocked_signals()).unwrap();
                Ok(())
            },
            |worker| {
                creating.push(blocked_signals());
                spawn(worker)
            },
        )
        .unwrap();
        assert_eq!(blocked_signals(), original);
        let observed: Vec<_> = (0..3)
            .map(|_| observations.recv_timeout(TIMEOUT).unwrap())
            .collect();
        assert_eq!(drain(pool), [] as [(u64, u64); 0]);
        assert_eq!(creating, vec![HOST_SIGNALS; 3], "mask before spawn");
        assert_eq!(observed, vec![HOST_SIGNALS; 3], "inherited worker mask");
    });
}

#[cfg(unix)]
#[test]
fn signals_are_restored_on_partial_start_failure_and_unwind() {
    use crate::ffi::scan_helpers_tests::{blocked_signals, with_mixed_mask, HOST_SIGNALS};
    with_mixed_mask(|original| {
        for unwind in [false, true] {
            let (send, stopped) = mpsc::channel();
            let mut first = true;
            let mut on_failure = Vec::new();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                ScanPool::launch(
                    2,
                    ReadCancellation::default(),
                    limits(2),
                    |_, _| unreachable!(),
                    |worker| {
                        if std::mem::take(&mut first) {
                            let send = send.clone();
                            return spawn(Box::new(move || {
                                worker();
                                send.send(blocked_signals()).unwrap();
                            }));
                        }
                        on_failure = blocked_signals();
                        assert!(!unwind, "injected spawn panic");
                        Err(std::io::Error::other("injected spawn failure"))
                    },
                )
            }));
            assert_eq!(blocked_signals(), original);
            if unwind {
                assert!(outcome.is_err());
            } else {
                assert!(matches!(outcome, Ok(Err(UnitError::Start(_)))));
            }
            assert_eq!(on_failure, HOST_SIGNALS);
            assert_eq!(stopped.try_recv().unwrap(), HOST_SIGNALS);
        }
    });
}

#[test]
fn group_overflow_invalidates_observation() {
    let groups = RowGroupStats {
        considered: u64::MAX,
        pruned: 1,
    };
    let stats = PruningStats::default().opened(groups).unwrap();
    assert!(stats.opened(groups).is_none());
}

#[test]
fn host_capacity_tracks_the_number_of_started_helpers() {
    use crate::ffi::pg_datalake_scan_helpers_capacity;

    // The host can grant fewer permits than the preflight ceiling. It
    // must never hold more permits than the pool can use.
    for (files, requested, batches, bytes, expected) in [
        (6, 3, 2, 1 << 20, 2),
        (6, 3, 3, 2, 2),
        (1, 3, 3, 3, 1),
        (6, 1, 3, 3, 1),
        (0, 3, 3, 3, 0),
    ] {
        let grant = requested.min(pg_datalake_scan_helpers_capacity(files, batches, bytes));
        let pool = ScanPool::launch(
            files as usize,
            ReadCancellation::default(),
            Limits {
                // A zero grant skips launch in the host. Observe the actual
                // empty inventory behavior using a positive requested count.
                workers: requested as usize,
                batches: batches as usize,
                bytes: bytes as usize,
                ..limits(1)
            },
            |_, _| Ok(()),
            spawn,
        )
        .unwrap();
        assert_eq!(grant as usize, pool.handles.len(), "host over-reserved");
        assert_eq!(grant, expected);
    }
    assert_eq!(pg_datalake_scan_helpers_capacity(6, 0, 1), 0);
    assert_eq!(pg_datalake_scan_helpers_capacity(6, 1, 0), 0);
}

#[test]
fn helper_live_index_credit_follows_the_last_retained_buffer() {
    use crate::memory::{front, read::ReadBudget};
    use crate::parquet::ParquetRows;
    use crate::storage::StorageError;

    std::thread::spawn(|| {
        // 128 live indices (512 bytes) and one detached Int64 array (1024).
        // The temporary view is smaller than the detached array.
        let credit = ReadBudget::for_test(1536);
        front::install_helper(Some(credit.clone()));
        let pending = || {
            let data = RecordBatch::try_from_iter([(
                "n",
                Arc::new(Int64Array::from(vec![42; 128])) as ArrayRef,
            )])
            .unwrap();
            let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(data)));
            let batch = rows.next_file_batch(0).unwrap().unwrap();
            assert_eq!(credit.free(), 1024);
            batch
        };

        // The full capacity counts against the queue despite prior payment.
        assert!(matches!(
            pending().transfer(1535),
            Err(UnitError::BatchTooLarge {
                bytes: 1536,
                limit: 1535
            })
        ));
        assert_eq!(credit.free(), 1536);

        let batch = pending();
        let competing = front::ExecutionPermit::take(1).unwrap();
        assert!(matches!(
            batch.transfer(1536),
            Err(UnitError::Task(
                crate::read_binding::TaskOpenError::Storage(StorageError::MemoryBudgetExhausted(_))
            ))
        ));
        assert_eq!(credit.free(), 1535);
        drop(competing);

        let (output, charge) = pending().transfer(1536).unwrap();
        assert_eq!(charge, 1536);
        let last = output.data.column(0).slice(127, 1);
        drop(output);
        assert_eq!(credit.free(), 0);
        drop(last);
        assert_eq!(credit.free(), 1536);

        let (output, _) = pending().transfer(1536).unwrap();
        let last = output.live_idx.slice(127, 1);
        drop(output);
        assert_eq!(credit.free(), 0);
        drop(last);
        assert_eq!(credit.free(), 1536);
    })
    .join()
    .unwrap();
}
