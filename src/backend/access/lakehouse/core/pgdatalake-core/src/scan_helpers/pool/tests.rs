use super::*;
use crate::scan_helpers::{ColumnViews, TIMEOUT};
use arrow::array::{ArrayRef, BinaryArray, Int64Array};
use arrow::record_batch::RecordBatch;
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;

fn batch(file: u64, start_abs: u64) -> FileBatch {
    let data =
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
            .unwrap();
    FileBatch {
        view: None,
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

fn sorted<T: Ord>(mut items: Vec<T>) -> Vec<T> {
    items.sort_unstable();
    items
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
fn wide_helper_view_uses_bounded_pointer_probes() {
    let mut b = batch(0, 0);
    let names: Vec<_> = (0..128).map(|i| format!("c{i}")).collect();
    b.data = RecordBatch::try_from_iter(
        names
            .iter()
            .map(|name| (name, Arc::new(Int64Array::from(vec![42])) as ArrayRef)),
    )
    .unwrap();
    let bare = b.charge().unwrap();
    let cols = crate::parquet::ParquetRows::batch_columns(&b.data, 0..128, &names, &[0]).unwrap();
    b.view = Some(ColumnViews::new(cols));
    POINTER_PROBES.set(0);
    assert_eq!(
        b.charge().unwrap(),
        bare + 128 * (size_of::<crate::parquet::BatchColumnView>() + 1)
    );
    assert!(
        POINTER_PROBES.get() <= 256,
        "{} probes",
        POINTER_PROBES.get()
    );
}

#[test]
fn a_converted_batch_is_charged_for_its_columns_once() {
    use arrow::array::{
        BooleanArray, Decimal128Array, Float32Array, StringArray, TimestampMillisecondArray,
    };
    let views = |b: &FileBatch| {
        let cols = crate::parquet::ParquetRows::batch_columns(
            &b.data,
            0..1,
            &["n".into()],
            &(0..u32::try_from(b.data.num_rows()).unwrap()).collect::<Vec<_>>(),
        );
        Some(ColumnViews::new(cols.unwrap()))
    };
    let mut b = batch(0, 0);
    let bare = b.charge().unwrap();
    b.view = views(&b);
    // The view shares the 64-bit values. Its own are the null flags.
    let column = size_of::<crate::parquet::BatchColumnView>();
    assert_eq!(b.charge().unwrap(), bare + column + 1);
    // It shares the 32-bit values too, whole or a window of them.
    let ints = arrow::array::Int32Array::from(vec![42; 1003]);
    for narrow in [
        Arc::new(ints.slice(3, 1000)) as ArrayRef,
        Arc::new(arrow::array::Date32Array::from(vec![42; 1000])),
        Arc::new(Float32Array::from(vec![1.5; 1000])),
    ] {
        b.view = None;
        b.data = RecordBatch::try_from_iter([("n", narrow)]).unwrap();
        let bare = b.charge().unwrap();
        b.view = views(&b);
        assert_eq!(b.charge().unwrap(), bare + column + 1000);
    }

    // Every other buffer of a view's own: flags, rescaled timestamps, spans,
    // and rendered text with its headers. `least` counts what 1,000 rows need.
    let rendered = 30;
    let text = Decimal128Array::from(vec![10_i128.pow(29); 1000])
        .with_precision_and_scale(38, -1)
        .unwrap();
    let span = size_of::<crate::parquet::BatchSpan>();
    for (array, least) in [
        (
            Arc::new(BooleanArray::from(vec![true; 1000])) as ArrayRef,
            1,
        ),
        (Arc::new(TimestampMillisecondArray::from(vec![1; 1000])), 8),
        (Arc::new(StringArray::from(vec!["text"; 1000])), span),
        (Arc::new(text), span + size_of::<String>() + rendered),
    ] {
        let kind = array.data_type().clone();
        b.view = None;
        b.data = RecordBatch::try_from_iter([("n", array)]).unwrap();
        let bare = b.charge().unwrap();
        b.view = views(&b);
        let own = b.charge().unwrap() - bare;
        let least = column + 1000 * (1 + least);
        assert!(
            (least..least + 2_000).contains(&own),
            "{kind}: {own} of {least}"
        );
    }
}

#[test]
fn a_stalled_head_leaves_the_rest_of_the_queue_bounded_and_complete() {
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
    // Other files get ahead of the stalled one, up to the queue's limit.
    let got = [
        queued.recv_timeout(TIMEOUT).unwrap(),
        queued.recv_timeout(TIMEOUT).unwrap(),
    ];
    assert!(got.iter().all(|&file| file != 0), "{got:?}");
    pool.wait_for_blocked(2);
    assert_eq!(pool.shared.lock().queue.len(), 3);
    release.send(()).unwrap();
    let expected: Vec<_> = (0..9)
        .filter(|f| *f != 4)
        .flat_map(|f| [(f, 0), (f, 1)])
        .collect();
    assert_eq!(sorted(drain(pool)), expected);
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
                recv[usize::try_from(file).unwrap()]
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
        assert_eq!(sorted(drain(pool)), [(0, 7), (1, 7), (3, 7)]);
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
                emit(batch(file, 2))?;
                panic!("queue exceeded its limit");
            },
            spawn,
        )
        .unwrap();
        // One file may take every slot. Both workers must end up waiting.
        rx.recv_timeout(TIMEOUT).unwrap();
        pool.wait_for_blocked(2);
        let shared = Arc::downgrade(&pool.shared);
        let (done, stopped) = mpsc::channel();
        let stop_thread = thread::spawn(move || {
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
        stop_thread.join().unwrap();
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
                    emit(batch(file, 1))?;
                    return emit(batch(file, 2));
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
        // A panic of the worker itself names no file.
        let failed = (!panic).then_some(super::FailedFile {
            file: 1,
            opened: false,
        });
        assert_eq!(pool.failed_file(), failed);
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
                s.turns.len() < count && s.failure.is_none()
            })
            .unwrap();
        assert_eq!(
            state.turns.len(),
            count,
            "worker failure: {:?}",
            state.failure
        );
    }

    fn wait_for_running(&self, count: usize) {
        let (state, wait) = self
            .shared
            .changed
            .wait_timeout_while(self.shared.lock(), TIMEOUT, |s| {
                s.running + s.open.len() != count && s.failure.is_none()
            })
            .unwrap();
        assert!(!wait.timed_out(), "{} files run", state.running);
        assert!(state.failure.is_none(), "{:?}", state.failure);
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
        assert_eq!(state.bytes, cap.bytes);
        assert_eq!(state.queue.len(), 4);
    }
    let seen = drain(pool);
    let expected: Vec<_> = (0..4).flat_map(|f| (0..5).map(move |r| (f, r))).collect();
    // Files may interleave. The batches of one file may not.
    for file in 0..4 {
        assert!(seen.iter().filter(|b| b.0 == file).is_sorted());
    }
    assert_eq!(sorted(seen), expected);
}

#[test]
fn empty_files_need_no_pull_to_reach_the_end() {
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
    // Nothing waits on the caller, so no worker does either.
    let seen: Vec<_> = (0..7)
        .map(|_| recv.recv_timeout(TIMEOUT).unwrap())
        .collect();
    assert_eq!(sorted(seen), [0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(drain(pool), [] as [(u64, u64); 0]);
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
        assert_eq!(drain(start(bytes - 1)), [(0, 0)]);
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
    let stats = PruningStats::default().opened(groups, 0, 0).unwrap();
    assert!(stats.opened(groups, 0, 0).is_none());
    let stats = PruningStats::default()
        .opened(RowGroupStats::default(), 0, u64::MAX)
        .unwrap();
    assert!(stats.opened(RowGroupStats::default(), 0, 1).is_none());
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
            usize::try_from(files).unwrap(),
            ReadCancellation::default(),
            Limits {
                // A zero grant skips launch in the host. Observe the actual
                // empty inventory behavior using a positive requested count.
                workers: requested as usize,
                batches: batches as usize,
                bytes: usize::try_from(bytes).unwrap(),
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
fn helper_output_releases_schema_and_keeps_worker_spans() {
    use crate::parquet::ParquetRows;
    use arrow::array::StringArray;

    let text = Arc::new(StringArray::from(vec!["é"])) as ArrayRef;
    let data = RecordBatch::try_from_iter([("physical", text)]).unwrap();
    let mut cursor = ParquetRows::from_test_batches(std::iter::once(Ok(data)));
    let pending = FileBatch::next(&mut cursor, 0).unwrap().unwrap();
    drop(cursor);
    let schema = Arc::downgrade(pending.data.schema_ref());
    let slots = pending.data.columns().as_ptr();
    let (output, _) = pending.transfer(0).unwrap();
    assert!(schema.upgrade().is_none(), "worker view retained schema");
    assert_eq!(slots, output.columns.as_ptr());
    let view = output.view.unwrap().into_inner();
    assert_eq!(crate::ffi::text_at(&view[0], 0), "é");
}

#[test]
fn helper_output_releases_schema_before_queueing() {
    use crate::memory::{front, read::ReadBudget};
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::collections::HashMap;

    thread::spawn(|| {
        let credit = ReadBudget::for_test(4096);
        front::install_helper(Some(credit.clone()));
        for projection in [&[1, 0, 1][..], &[]] {
            let field = Field::new("physical", DataType::Utf8, true)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "17".into())]));
            let schema = Schema::new_with_metadata(
                vec![Field::new("n", DataType::Int64, false), field],
                HashMap::from([("note".into(), "x".repeat(8192))]),
            );
            let mut pending = batch(3, 7);
            pending.live_idx = vec![0, 2];
            pending.data = RecordBatch::try_new(
                Arc::new(schema),
                vec![
                    Arc::new(Int64Array::from(vec![31, 32, 33])),
                    Arc::new(StringArray::from(vec![Some("ok"), Some("bad\0text"), None])),
                ],
            )
            .unwrap()
            .project(projection)
            .unwrap();
            let source = Arc::downgrade(pending.data.schema_ref());
            let field = pending
                .data
                .schema_ref()
                .fields()
                .first()
                .map(Arc::downgrade);
            let schema_map = Arc::downgrade(pending.data.schema_ref().metadata().as_arc().unwrap());
            let field_map = pending
                .data
                .schema_ref()
                .fields()
                .first()
                .map(|f| Arc::downgrade(f.metadata().as_arc().unwrap()));
            let (output, _) = pending.transfer(4096).unwrap();
            assert!(source.upgrade().is_none(), "queued output retained schema");
            assert!(field.is_none_or(|field| field.upgrade().is_none()));
            assert!(schema_map.upgrade().is_none());
            assert!(field_map.is_none_or(|map| map.upgrade().is_none()));
            assert_eq!((output.file, output.start_abs), (3, 7));
            assert_eq!(output.live_idx, [0, 2]);
            assert_eq!(output.rows, 3);
            assert_eq!(output.columns.len(), projection.len());
            if !projection.is_empty() {
                use crate::parquet::ParquetRows;
                let columns = &output.columns;
                assert!(Arc::ptr_eq(&columns[0], &columns[2]));
                let names = ["clé".into(), "n".into(), "alias".into()];
                let convert =
                    |live: &[u32]| ParquetRows::array_columns(columns, 0..3, &names, live);
                let views = convert(&output.live_idx).unwrap();
                for index in [0, 2] {
                    assert_eq!(crate::ffi::text_at(&views[index], 0), "ok");
                    assert_eq!(views[index].nulls[2], 1);
                }
                assert_eq!(views[1].i64s()[2], 33);
                let error = convert(&[1]).unwrap_err();
                assert!(error.to_string().contains("column \"clé\""));
            }
            drop(output);
            assert_eq!(credit.free(), 4096);
        }
    })
    .join()
    .unwrap();
}

#[test]
fn helper_field_outlives_both_detached_slices() {
    use crate::memory::{front, read::ReadBudget};
    use crate::parquet::ParquetRows;
    use crate::storage::StorageError;
    use arrow::datatypes::{DataType, Field, Schema};

    thread::spawn(|| {
        const BYTES: usize = 128 * (size_of::<u32>() + size_of::<i64>());
        let credit = ReadBudget::for_test(BYTES as u64);
        front::install_helper(Some(credit.clone()));
        let pending = || {
            let field = Field::new("clé", DataType::Int64, false).with_metadata(
                std::collections::HashMap::from([("PARQUET:field_id".into(), "17".into())]),
            );
            let data = RecordBatch::try_new(
                Arc::new(Schema::new(vec![field])),
                vec![Arc::new(Int64Array::from(vec![42; 128]))],
            )
            .unwrap();
            let mut cursor = ParquetRows::from_test_batches(std::iter::once(Ok(data)));
            FileBatch::next(&mut cursor, 0)
        };

        for index_last in [true, false] {
            let batch = pending().unwrap().unwrap();
            // A consumer that cloned the field before transfer still owns it.
            let schema = Arc::downgrade(batch.data.schema_ref());
            let field = batch.data.schema_ref().fields()[0].clone();
            let source = Arc::downgrade(&field);
            let (output, charge) = batch.transfer(BYTES).unwrap();
            assert_eq!(charge, BYTES);
            assert!(schema.upgrade().is_none());
            assert_eq!(Arc::strong_count(&field), 1);
            let mut array = Some(output.columns[0].slice(127, 1));
            let mut index = Some(output.live_idx.slice(127, 1));
            drop(output);

            if index_last {
                drop(array.take());
            } else {
                drop(index.take());
            }
            assert_eq!(credit.free(), 0);
            assert!(matches!(
                pending(),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            thread::spawn(move || drop((array, index))).join().unwrap();
            assert_eq!(credit.free(), BYTES as u64);

            // A retry can spend the entire payload grant while the field
            // and its metadata still have an independent owner.
            let (retry, _) = pending().unwrap().unwrap().transfer(BYTES).unwrap();
            assert_eq!(credit.free(), 0);
            assert_eq!(field.name(), "clé");
            assert_eq!(field.metadata()["PARQUET:field_id"], "17");
            drop(field);
            assert!(source.upgrade().is_none());
            drop(retry);
            assert_eq!(credit.free(), BYTES as u64);
        }
    })
    .join()
    .unwrap();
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
        let cursor = || {
            let data = RecordBatch::try_from_iter([(
                "n",
                Arc::new(Int64Array::from(vec![42; 128])) as ArrayRef,
            )])
            .unwrap();
            ParquetRows::from_test_batches(std::iter::once(Ok(data)))
        };
        let pending = || {
            let batch = FileBatch::next(&mut cursor(), 0).unwrap().unwrap();
            assert_eq!(credit.free(), 1024);
            assert!(batch.view.is_none(), "nothing funded converted columns");
            batch
        };

        // One byte short of the index: refused, and the cursor stays ended
        // when the credit is back.
        let competing = front::ExecutionPermit::take(1025).unwrap();
        let mut short = cursor();
        let mut refused = || {
            matches!(
                FileBatch::next(&mut short, 0),
                Err(StorageError::MemoryBudgetExhausted(_))
            )
        };
        assert!(refused());
        assert_eq!(credit.free(), 511);
        drop(competing);
        assert!(refused());
        assert_eq!(credit.free(), 1536);

        // A batch that is never transferred returns its credit too. The GDB
        // probe scan-helper-index-order.py checks that the index goes first.
        drop(pending());
        assert_eq!(credit.free(), 1536);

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
        let last = output.columns[0].slice(127, 1);
        drop(output);
        assert_eq!(credit.free(), 0);
        drop(last);
        assert_eq!(credit.free(), 1536);

        // The transfer copies the arrays, so columns that point into the old
        // ones must not reach the caller.
        let mut batch = pending();
        batch.view = Some(ColumnViews::new(Vec::new()));
        let (output, _) = batch.transfer(1536).unwrap();
        assert!(output.view.is_none());
        let last = output.live_idx.slice(127, 1);
        drop(output);
        assert_eq!(credit.free(), 0);
        drop(last);
        assert_eq!(credit.free(), 1536);
    })
    .join()
    .unwrap();
}

/// A pull in a helper thread, so that a stalled pool fails the test
/// instead of hanging it. Returns the pool for the next pull.
fn pull(mut pool: ScanPool) -> (ScanPool, Option<(u64, u64)>) {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let got = pool.next().unwrap().map(|b| (b.file, b.start_abs));
        let _ = tx.send((pool, got));
    });
    rx.recv_timeout(TIMEOUT).expect("stalled pull")
}

#[test]
fn a_slow_file_does_not_hold_back_the_files_after_it() {
    // One file can hold far more batches than the queue. If the caller had
    // to finish it first, every other helper would fill its share and stop.
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let mut pool = ScanPool::launch(
        6,
        ReadCancellation::default(),
        limits(2),
        move |file, emit| {
            emit(batch(file, 0))?;
            if file == 0 {
                gate.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                emit(batch(file, 1))?;
            }
            Ok(())
        },
        spawn,
    )
    .unwrap();
    let mut seen = Vec::new();
    for _ in 0..6 {
        let got;
        (pool, got) = pull(pool);
        seen.push(got.unwrap());
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..6).map(|f| (f, 0)).collect::<Vec<_>>());
    release.send(()).unwrap();
    assert_eq!(drain(pool), [(0, 1)]);
}

#[test]
fn a_batch_wider_than_the_queue_passes_alone() {
    // A serial scan holds one batch of any width. So must a helper scan:
    // the limit bounds what waits beside other batches.
    let mut cap = limits(2);
    cap.bytes = 2;
    let pool = ScanPool::launch(
        4,
        ReadCancellation::default(),
        cap,
        |file, emit| {
            emit(batch(file, 0))?;
            emit(batch(file, 1))
        },
        spawn,
    )
    .unwrap();
    let mut seen = drain(pool);
    seen.sort_unstable();
    let expected: Vec<_> = (0..4).flat_map(|f| [(f, 0), (f, 1)]).collect();
    assert_eq!(seen, expected);
}

#[test]
fn a_blocked_wide_batch_goes_before_later_narrow_ones() {
    // The queue holds four narrow batches. The wide one needs it empty. A
    // narrow batch that arrives while the wide one waits must line up, even
    // with room for it, or a busy helper could keep the wide one out.
    let mut cap = limits(2);
    cap.bytes *= 2;
    cap.batches = 12;
    let (queued, first) = mpsc::channel();
    let (resume, waiting) = mpsc::channel();
    // One lock each: a file holds its lock while it waits.
    let (first, waiting) = (Mutex::new(first), Mutex::new(waiting));
    let mut pool = ScanPool::launch(
        2,
        ReadCancellation::default(),
        cap,
        move |file, emit| {
            if file == 0 {
                first.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                let mut wide = batch(0, 0);
                wide.live_idx.reserve(4096);
                return emit(wide);
            }
            emit(batch(1, 0))?;
            queued.send(()).unwrap();
            // The wide batch is waiting by now.
            waiting.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            for start in 1..20 {
                emit(batch(1, start))?;
            }
            Ok(())
        },
        spawn,
    )
    .unwrap();
    pool.wait_for_blocked(1);
    resume.send(()).unwrap();
    pool.wait_for_blocked(2);
    assert_eq!(
        pool.shared.lock().queue.len(),
        1,
        "a narrow batch jumped in"
    );
    let mut head = Vec::new();
    for _ in 0..2 {
        let got;
        (pool, got) = pull(pool);
        head.push(got.unwrap());
    }
    assert_eq!(head, [(1, 0), (0, 0)]);
    let rest: Vec<_> = (1..20).map(|start| (1, start)).collect();
    assert_eq!(drain(pool), rest);
}

/// Host permits with scripted reads: each file reports its open, then runs.
fn permitted(
    files: usize,
    workers: usize,
    run: impl Fn(u64, Sink<'_>) -> Result<(), UnitError> + Send + Sync + 'static,
) -> ScanPool {
    // Without a join hint the plan keeps every index, so four real tasks
    // can stand for any number of scripted ones.
    let plan = Arc::new(crate::read_task_tests::scan_helpers::four_file_plan());
    let row_out = AtomicBool::new(false);
    ScanPool::launch_inner(
        files,
        plan.token().clone(),
        Limits {
            batches: 64,
            ..limits(workers)
        },
        Some(plan),
        move |file, earlier, opened, emit| {
            // A file continues a scan once a row is out. Before that the
            // files run one at a time, so no other can emit in between.
            let out = row_out.load(Ordering::SeqCst);
            assert_eq!((earlier.file, earlier.rows), (out, out));
            opened(RowGroupStats::default(), 0, 0);
            run(file, &mut |batch| {
                row_out.store(true, Ordering::SeqCst);
                emit(batch)
            })
            .map(|()| false)
        },
        spawn,
    )
    .unwrap()
}

/// Pull with a bound, so a stalled scheduler fails instead of hanging.
fn poll(pool: &mut ScanPool) -> Pull<OutputBatch> {
    let deadline = std::time::Instant::now() + TIMEOUT;
    pool.next_interruptible(|| std::time::Instant::now() > deadline)
        .unwrap()
}

fn grant(pool: &mut ScanPool, files: u32) {
    let deadline = std::time::Instant::now() + TIMEOUT;
    pool.open(files, || std::time::Instant::now() > deadline)
        .unwrap();
}

/// The first file's only batch, taken after its worker went idle.
fn first_batch(pool: &mut ScanPool) {
    assert!(matches!(poll(pool), Pull::Open(1)));
    grant(pool, 1);
    pool.wait_for_running(0);
    // An idle worker and an unopened file do not justify a second open.
    assert!(matches!(poll(pool), Pull::Batch(b) if b.file == 0));
}

/// `sent[f]` batches of each file on two workers. File `f` reports its open
/// once the files before number `after(f)` are finished. The queue holds two
/// batches, and `room` of them in bytes.
fn opening_after(sent: &'static [u64], room: usize, after: fn(u64) -> u64) -> ScanPool {
    let plan = Arc::new(crate::read_task_tests::scan_helpers::four_file_plan());
    let token = plan.token().clone();
    let finished = AtomicU64::new(0);
    ScanPool::launch_inner(
        sent.len(),
        token.clone(),
        Limits {
            bytes: room * batch(0, 0).charge().unwrap(),
            ..limits(2)
        },
        Some(plan),
        move |file, _, opened, emit| {
            while finished.load(Ordering::SeqCst) < after(file) {
                token.check()?;
                thread::sleep(Duration::from_millis(1));
            }
            opened(RowGroupStats::default(), 0, 0);
            for start in 0..sent[usize::try_from(file).unwrap()] {
                emit(batch(file, start))?;
            }
            finished.fetch_max(file + 1, Ordering::SeqCst);
            Ok(false)
        },
        spawn,
    )
    .unwrap()
}

/// Files open in pairs: the second waits until the first has sent everything.
fn opening_in_pairs(sent: &'static [u64], room: usize) -> ScanPool {
    opening_after(sent, room, |file| if file % 2 == 0 { file } else { 0 })
}

#[test]
fn an_idle_worker_opens_another_file_during_a_long_open() {
    // File 2 opens only after file 3 is finished, on the other worker.
    let mut pool = opening_after(&[1; 5], 32, |file| if file == 2 { 4 } else { 0 });
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    let (deadline, mut asked) = (Instant::now() + TIMEOUT, Vec::new());
    pool.open_with(
        2,
        || Instant::now() > deadline,
        |want, _| {
            asked.push(want);
            // The host has none to spare at first.
            u32::from(asked.len() > 1)
        },
    )
    .unwrap();
    assert!(
        asked.len() > 1 && asked.iter().all(|&n| n == 1),
        "{asked:?}"
    );
    assert_eq!(sorted(drain(pool)), [(1, 0), (2, 0), (3, 0), (4, 0)]);
}

#[test]
fn a_file_without_a_spare_permit_is_asked_for_after_the_open() {
    let mut pool = opening_in_pairs(&[1, 1, 1, 1], 32);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    let (shared, deadline) = (pool.shared.clone(), Instant::now() + TIMEOUT);
    let mut refused = 0;
    pool.open_with(
        2,
        || Instant::now() > deadline,
        |_, _| {
            refused += 1;
            0
        },
    )
    .unwrap();
    assert_eq!(shared.lock().opening, 0);
    let mut seen = Vec::new();
    loop {
        match poll(&mut pool) {
            Pull::Open(ask) => grant(&mut pool, ask),
            Pull::Batch(b) => seen.push((b.file, b.start_abs)),
            Pull::End => break,
        }
    }
    assert_eq!(sorted(seen), [(1, 0), (2, 0), (3, 0)]);
}

/// Open two files, of which the second never opens, until the other worker
/// stays blocked. Returns how many batches the workers handed over in all.
fn handed_over_until_blocked(pool: &mut ScanPool) -> u64 {
    let shared = pool.shared.clone();
    let (deadline, mut settled, mut last) = (Instant::now() + TIMEOUT, 0, 0);
    let stopped = pool.open(2, || {
        let state = shared.lock();
        // A full queue alone may have been emptied and filled since the last look.
        let handed: u64 = state.work.batches.iter().sum();
        let full = state.turns.len() == 1 && state.queue.len() == 2;
        settled = if full && handed == last {
            settled + 1
        } else {
            0
        };
        last = handed;
        settled > 5 || Instant::now() > deadline
    });
    assert!(matches!(stopped, Err(UnitError::Cancelled)));
    assert!(settled > 5, "the producer was not blocked");
    assert!(pool.collected.is_empty(), "a stopped pool keeps nothing");
    let handed = shared.lock().work.batches.iter().sum();
    handed
}

/// Opens small files while file 1 is held in its open, with permits as the
/// host counts them. Returns the pool, how many files opened before the scan
/// stopped by itself, and the most permits held at once. Only the first `full`
/// files hold a batch.
fn small_files_during_a_long_open(workers: usize, permits: u32, full: u64) -> (ScanPool, u64, u32) {
    const FILES: usize = 1_000;
    let plan = Arc::new(crate::read_task_tests::scan_helpers::four_file_plan());
    let token = plan.token().clone();
    let (opened_files, release) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let (count, gate) = (opened_files.clone(), release.clone());
    let mut pool = ScanPool::launch_inner(
        FILES,
        token.clone(),
        Limits {
            // Only the number of files may stop the pool.
            bytes: FILES * batch(0, 0).charge().unwrap(),
            ..limits(workers)
        },
        Some(plan),
        move |file, _, opened, emit| {
            count.fetch_add(1, Ordering::SeqCst);
            while file == 1 && !gate.load(Ordering::SeqCst) {
                token.check()?;
                thread::sleep(Duration::from_millis(1));
            }
            opened(RowGroupStats::default(), 0, 0);
            if file < full {
                emit(batch(file, 0))?;
            }
            Ok(false)
        },
        spawn,
    )
    .unwrap();
    first_batch(&mut pool);
    let Pull::Open(asked) = poll(&mut pool) else {
        panic!("idle workers and files, but no request")
    };
    let first = asked.min(permits);
    let (held, most) = (Cell::new(first), Cell::new(first));
    let (mut last, mut settled) = (0, 0);
    let deadline = Instant::now() + TIMEOUT;
    pool.open_with(
        first,
        || {
            // Once no further file has opened for a while, let file 1 open.
            let now = opened_files.load(Ordering::SeqCst);
            settled = if now == last { settled + 1 } else { 0 };
            last = now;
            if settled == 40 {
                release.store(true, Ordering::SeqCst);
            }
            thread::sleep(Duration::from_millis(1));
            Instant::now() > deadline
        },
        |want, opening| {
            let spare = held.get() - opening;
            let added = want.saturating_sub(spare).min(permits - held.get());
            held.set(held.get() + added);
            most.set(most.get().max(held.get()));
            want.min(spare) + added
        },
    )
    .unwrap();
    (pool, opened_files.load(Ordering::SeqCst), most.get())
}

#[test]
fn small_files_are_not_all_read_ahead_of_the_caller() {
    for workers in [2, 4, 8] {
        let (mut pool, opened, _) = small_files_during_a_long_open(workers, 1_000, 1_000);
        // The first file, two waiting for each worker, and one in each hand.
        let most = 1 + 3 * workers as u64;
        assert!(opened <= most, "{workers} workers opened {opened} files");
        assert!(opened > workers as u64, "nobody read ahead: {opened}");
        // What waits goes out before the pool asks for further files.
        for _ in 0..workers {
            assert!(matches!(poll(&mut pool), Pull::Batch(_)));
        }
        let seen = drain(pool);
        assert_eq!(seen.len() + workers + 1, 1_000);
    }
}

#[test]
fn files_without_rows_do_not_extend_a_wave_while_rows_wait() {
    for workers in [2, 4, 8] {
        // File 1 stays in its open. File 2 has the only rows that wait.
        let (mut pool, opened, _) = small_files_during_a_long_open(workers, 1_000, 3);
        let most = 8 * workers as u64;
        assert!(opened <= most, "{workers} workers opened {opened} files");
        assert!(matches!(poll(&mut pool), Pull::Batch(_)));
    }
}

#[test]
fn a_finished_open_lends_its_permit_to_the_next_file() {
    // One permit for file 1 and one that the other files share in turn.
    let (_, opened, held) = small_files_during_a_long_open(4, 2, 1_000);
    assert_eq!(held, 2);
    assert!(opened > 4, "the shared permit served {opened} files");
    let (_, _, held) = small_files_during_a_long_open(4, 1_000, 1_000);
    assert!(held <= 4, "{held} permits for four workers");
}

/// What a host with `permits` saw until it had `wanted` batches.
#[derive(Debug)]
struct Seen {
    opened: u64,
    most_held: u32,
    most_opening: u64,
}

/// Pull as the backend does: grant what is free, lend the permits of finished
/// opens, return all after each open. Only the first `full` files hold a batch.
fn pull_like_a_backend(workers: usize, permits: u32, full: u64, wanted: usize) -> Seen {
    const FILES: usize = 400;
    let plan = Arc::new(crate::read_task_tests::scan_helpers::four_file_plan());
    let token = plan.token().clone();
    let counts = Arc::new([const { AtomicU64::new(0) }; 3]);
    let (seen, sent) = (counts.clone(), AtomicU64::new(0));
    let mut pool = ScanPool::launch_inner(
        FILES,
        token.clone(),
        Limits {
            bytes: FILES * batch(0, 0).charge().unwrap(),
            ..limits(workers)
        },
        Some(plan),
        move |file, _, opened, emit| {
            let [files, opening, most] = &*counts;
            files.fetch_add(1, Ordering::SeqCst);
            most.fetch_max(opening.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            thread::sleep(Duration::from_micros(500 + 700 * (file % 3)));
            // A file without rows opens after all rows are out. Otherwise many
            // of them may open while a busy machine holds back one with rows.
            while file >= full && sent.load(Ordering::SeqCst) < full {
                token.check()?;
                thread::sleep(Duration::from_micros(100));
            }
            opening.fetch_sub(1, Ordering::SeqCst);
            opened(RowGroupStats::default(), 0, 0);
            if file < full {
                emit(batch(file, 0))?;
                sent.fetch_add(1, Ordering::SeqCst);
            }
            Ok(false)
        },
        spawn,
    )
    .unwrap();
    let (mut got, mut most_held) = (0, 0);
    let deadline = Instant::now() + TIMEOUT;
    while got < wanted {
        match poll(&mut pool) {
            Pull::Batch(_) => got += 1,
            Pull::End => break,
            Pull::Open(asked) => {
                let held = Cell::new(asked.min(permits));
                pool.open_with(
                    held.get(),
                    || Instant::now() > deadline,
                    |want, opening| {
                        let spare = held.get() - opening;
                        let added = want.saturating_sub(spare).min(permits - held.get());
                        held.set(held.get() + added);
                        want.min(spare) + added
                    },
                )
                .unwrap();
                most_held = most_held.max(held.get());
            }
        }
    }
    pool.stop();
    let [files, _, most] = &*seen;
    Seen {
        opened: files.load(Ordering::SeqCst),
        most_held,
        most_opening: most.load(Ordering::SeqCst),
    }
}

#[test]
fn files_without_rows_do_not_keep_a_satisfied_caller_waiting() {
    for (workers, permits) in [(8, 64), (4, 64), (8, 4), (2, 1)] {
        for _ in 0..5 {
            let seen = pull_like_a_backend(workers, permits, 3, 3);
            // Each of the few requests and one added file for each worker.
            let most = 8 * workers as u64;
            assert!(seen.opened <= most, "{workers} of {permits}: {seen:?}");
        }
    }
}

#[test]
fn a_backend_holds_a_permit_for_each_open_and_none_beyond_its_workers() {
    for (workers, permits) in [(4, 64), (8, 64), (4, 2), (8, 3)] {
        for full in [0, 400] {
            let seen = pull_like_a_backend(workers, permits, full, usize::MAX);
            assert_eq!(seen.opened, 400);
            assert!(
                seen.most_held <= u32::try_from(workers).unwrap(),
                "{workers}: {seen:?}"
            );
            assert!(seen.most_opening <= permits.into(), "{permits}: {seen:?}");
        }
    }
}

#[test]
fn delivering_a_collected_batch_makes_room_for_another() {
    let mut pool = opening_in_pairs(&[1, 20, 1], 32);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    grant(&mut pool, 2);
    assert_ne!(pool.collected_bytes, 0);
    while !pool.collected.is_empty() {
        assert!(matches!(poll(&mut pool), Pull::Batch(_)));
    }
    assert_eq!(pool.collected_bytes, 0);
}

#[test]
fn the_caller_collects_batches_while_a_file_opens() {
    let mut pool = opening_in_pairs(&[1, 20, 1], 32);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    // Returns only if the first file could send all its batches meanwhile.
    grant(&mut pool, 2);
    let seen = drain(pool);
    let of = |file| -> Vec<_> { seen.iter().filter(|b| b.0 == file).map(|b| b.1).collect() };
    assert_eq!(of(1), (0..20).collect::<Vec<_>>());
    assert_eq!(of(2), [0]);
}

#[test]
fn what_the_caller_collects_while_a_file_opens_is_bounded() {
    let mut pool = opening_in_pairs(&[1, 1000, 1], 2);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    // One of the first file, two collected and two queued.
    assert_eq!(handed_over_until_blocked(&mut pool), 5);
}

#[test]
fn what_the_caller_collects_while_a_file_opens_is_bounded_in_batches() {
    // The byte limit alone would hold every batch of a file of nearly empty ones.
    let mut pool = opening_in_pairs(&[1, 1000, 1], 2000);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    // One of the first file, 64 times the queue's two batches collected, two queued.
    assert_eq!(handed_over_until_blocked(&mut pool), 1 + 64 * 2 + 2);
}

#[test]
fn several_opens_share_one_bound_for_what_is_collected() {
    let mut pool = opening_in_pairs(&[1, 4, 0, 1000, 1], 3);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    grant(&mut pool, 2);
    pool.wait_for_running(0);
    let kept = pool.collected.len() as u64;
    assert!(kept >= 2, "the queue alone holds two of the four");
    // What waits goes out first. Then both workers are idle and one file waits.
    assert!(matches!(poll(&mut pool), Pull::Batch(b) if (b.file, b.start_abs) == (1, 0)));
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    // Beyond those two, three collected and two queued remain the most.
    assert_eq!(handed_over_until_blocked(&mut pool), 2 + 3 + 2);
}

#[test]
fn an_idle_worker_gets_a_file_while_the_caller_waits_for_another() {
    let (release_one, one) = mpsc::channel();
    let (release_two, two) = mpsc::channel();
    let gates = [Mutex::new(one), Mutex::new(two)];
    let mut pool = permitted(4, 2, move |file, emit| {
        if let 1 | 2 = file {
            gates[usize::try_from(file).unwrap() - 1]
                .lock()
                .unwrap()
                .recv_timeout(4 * TIMEOUT)
                .unwrap();
        }
        emit(batch(file, 0))
    });
    // Dropped before the pool, so a failed check lets its workers end.
    let (release_one, release_two) = (release_one, release_two);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    grant(&mut pool, 2);
    // Both workers read and the queue is empty. The probe runs before each
    // wait, so its third call proves that the caller has waited.
    let mut polls = 0;
    let deadline = std::time::Instant::now() + TIMEOUT;
    let got = pool
        .next_interruptible(|| {
            polls += 1;
            if polls == 3 {
                release_two.send(()).unwrap();
            }
            std::time::Instant::now() > deadline
        })
        .unwrap();
    assert!(matches!(got, Pull::Batch(b) if b.file == 2));
    pool.wait_for_running(1);
    // One worker is busy, so one file is wanted, not two.
    assert!(matches!(poll(&mut pool), Pull::Open(1)));
    grant(&mut pool, 1);
    assert!(matches!(poll(&mut pool), Pull::Batch(b) if b.file == 3));
    release_one.send(()).unwrap();
    assert_eq!(drain(pool), [(1, 0)]);
}

#[test]
fn a_worker_that_goes_idle_wakes_a_waiting_caller() {
    let (release_one, one) = mpsc::channel();
    let (release_two, two) = mpsc::channel();
    let gates = [Mutex::new(one), Mutex::new(two)];
    let mut pool = permitted(4, 2, move |file, emit| {
        if let 1 | 2 = file {
            gates[usize::try_from(file).unwrap() - 1]
                .lock()
                .unwrap()
                .recv_timeout(4 * TIMEOUT)
                .unwrap();
        }
        // File 2 has no row: its end alone must wake the caller.
        if file == 2 {
            return Ok(());
        }
        emit(batch(file, 0))
    });
    // Dropped before the pool, so a failed check lets its workers end.
    let (release_one, release_two) = (release_one, release_two);
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    grant(&mut pool, 2);
    let mut polls = 0;
    let deadline = std::time::Instant::now() + TIMEOUT;
    let got = pool
        .next_interruptible(|| {
            polls += 1;
            if polls == 3 {
                release_two.send(()).unwrap();
            }
            std::time::Instant::now() > deadline
        })
        .unwrap();
    assert!(matches!(got, Pull::Open(1)));
    grant(&mut pool, 1);
    release_one.send(()).unwrap();
    assert_eq!(sorted(drain(pool)), [(1, 0), (3, 0)]);
}

#[test]
fn workers_wait_for_the_files_a_partial_grant_left_out() {
    // Files 2 and 3 finish only once both have started. A worker that left
    // after the partial grant would keep them from ever running together.
    let both = Arc::new((Mutex::new(0), Condvar::new()));
    let mut pool = permitted(4, 3, move |file, emit| {
        if file >= 2 {
            let (started, changed) = &*both;
            *started.lock().unwrap() += 1;
            changed.notify_all();
            let (_guard, wait) = changed
                .wait_timeout_while(started.lock().unwrap(), TIMEOUT, |n| *n < 2)
                .unwrap();
            assert!(!wait.timed_out(), "file {file} ran alone");
        }
        emit(batch(file, 0))
    });
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(3)));
    grant(&mut pool, 1);
    pool.wait_for_running(0);
    assert!(matches!(poll(&mut pool), Pull::Batch(b) if b.file == 1));
    assert!(matches!(poll(&mut pool), Pull::Open(2)));
    grant(&mut pool, 2);
    assert_eq!(sorted(drain(pool)), [(2, 0), (3, 0)]);
}

#[test]
fn every_worker_gets_a_file_beyond_the_size_of_one_request() {
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    let mut pool = permitted(64, 40, move |file, emit| {
        if file != 0 {
            // Closed by the test once all the workers are busy.
            let _ = gate.lock().unwrap().recv_timeout(TIMEOUT);
        }
        emit(batch(file, 0))
    });
    // Dropped before the pool, so a failed check lets its workers end.
    let release = release;
    first_batch(&mut pool);
    assert!(matches!(poll(&mut pool), Pull::Open(32)));
    grant(&mut pool, 32);
    assert!(matches!(poll(&mut pool), Pull::Open(8)));
    grant(&mut pool, 8);
    pool.wait_for_running(40);
    drop(release);
    assert_eq!(drain(pool).len(), 63);
}

#[test]
fn a_worker_that_finishes_gets_a_new_file_while_another_still_reads() {
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let mut pool = permitted(4, 2, move |file, emit| {
        emit(batch(file, 0))?;
        if file == 1 {
            gate.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            emit(batch(file, 1))?;
        }
        Ok(())
    });
    let mut seen = Vec::new();
    for _ in 0..4 {
        let got;
        (pool, got) = pull(pool);
        seen.push(got.unwrap());
    }
    assert_eq!(sorted(seen), [(0, 0), (1, 0), (2, 0), (3, 0)]);
    release.send(()).unwrap();
    assert_eq!(drain(pool), [(1, 1)]);
}

#[test]
fn one_file_is_open_until_a_row_is_out() {
    let (opened, seen) = mpsc::channel();
    let mut pool = permitted(4, 3, move |file, emit| {
        opened.send(file).unwrap();
        if file < 2 {
            return Ok(());
        }
        emit(batch(file, 0))
    });
    for file in 0..3 {
        // The empty files before the first row never raise the width.
        assert!(matches!(
            pool.next_interruptible(|| false),
            Ok(Pull::Open(1))
        ));
        assert!(seen.try_recv().is_err());
        pool.open(1, || false).unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), file);
    }
    assert!(matches!(pool.next_interruptible(|| false), Ok(Pull::Batch(b)) if b.file == 2));
}

#[test]
fn the_pool_counts_what_each_worker_queued_and_what_waited() {
    // Two workers fill a queue of two; file 0 gives three batches, file 1 one.
    // File 0 waits until file 1 is taken, or a fast worker could read both.
    let (release, held) = mpsc::channel();
    let (take, taken) = mpsc::channel();
    let (held, taken) = (Mutex::new(held), Mutex::new(taken));
    let mut pool = ScanPool::launch(
        2,
        ReadCancellation::default(),
        Limits {
            batches: 2,
            ..limits(2)
        },
        move |file, emit| {
            if file == 1 {
                take.send(()).unwrap();
                held.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                return emit(batch(1, 0));
            }
            taken.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            (0..3).try_for_each(|start| emit(batch(0, start)))
        },
        spawn,
    )
    .unwrap();
    pool.wait_for_blocked(1);
    let before = pool.work();
    assert_eq!(before.peak_batches, 2);
    assert_eq!(before.batches.iter().sum::<u64>(), 2);
    let bytes = pool.shared.lock().bytes;
    assert_eq!(before.peak_bytes, bytes);
    assert_eq!((before.empty, before.open, before.join), Default::default());
    // The blocked worker has waited at least this long when it gets room.
    let held_for = Duration::from_millis(20);
    thread::sleep(held_for);
    assert!(pool.work().full >= held_for, "a wait in progress counts");
    for _ in 0..3 {
        assert_eq!(pool.next().unwrap().unwrap().file, 0);
    }
    let blocked = pool.work();
    assert!(blocked.full >= held_for, "{blocked:?}");
    // Now the caller waits: the other worker holds its only batch back. The
    // probe runs before each wait, and a wait takes ten milliseconds unless
    // something wakes it. So at the sixth look the caller has waited five times.
    let (shared, since) = (pool.shared.clone(), Instant::now());
    let mut looks = Vec::new();
    let got = pool.next_interruptible(|| {
        looks.push((Instant::now(), shared.lock().work.empty));
        if looks.len() == 6 {
            release.send(()).unwrap();
        }
        false
    });
    assert!(matches!(got.unwrap(), Pull::Batch(b) if b.file == 1));
    // What was counted between two looks is never more than the time between
    // them. Nor is it far less every time: a busy machine may take the
    // processor between a wait and a look, but not at all five.
    let waits = looks.windows(2).map(|w| {
        let count = w[1].1.checked_sub(w[0].1);
        (count.expect("the count went back"), w[1].0 - w[0].0)
    });
    assert!(
        waits.clone().all(|(count, time)| count <= time),
        "{looks:?}"
    );
    assert!(
        waits.clone().any(|(count, time)| count > time / 2),
        "{looks:?}"
    );
    assert!(pool.next().unwrap().is_none());
    let whole = since.elapsed();
    let after = pool.work();
    assert_eq!(sorted(after.batches.clone()), [1, 3]);
    assert_eq!((after.peak_batches, after.peak_bytes), (2, bytes));
    assert_eq!(after.full, blocked.full);
    assert!(after.empty >= held_for, "{after:?}");
    assert!(after.empty <= blocked.empty + whole, "{after:?}");
    assert!(after.join > Duration::ZERO);
    // Reading it changes nothing, and an ended pool keeps it.
    assert_eq!(pool.work(), after);
}

#[test]
fn a_stopped_pool_keeps_the_wait_of_its_blocked_worker() {
    let mut pool = ScanPool::launch(
        1,
        ReadCancellation::default(),
        Limits {
            batches: 1,
            ..limits(1)
        },
        |file, emit| (0..3).try_for_each(|start| emit(batch(file, start))),
        spawn,
    )
    .unwrap();
    pool.wait_for_blocked(1);
    let held_for = Duration::from_millis(20);
    thread::sleep(held_for);
    let open = pool.work();
    pool.stop();
    let ended = pool.work();
    assert!(open.full >= held_for, "{open:?}");
    assert!(ended.full >= open.full, "{ended:?}");
    assert_eq!(ended.batches, [1]);
    // Nobody waits any more.
    thread::sleep(Duration::from_millis(2));
    assert_eq!(pool.work(), ended);
}

/// A file that gave rows but had none left is demand for the next one. One
/// without rows is not.
#[test]
fn a_file_without_a_match_continues_the_scan() {
    let plan = Arc::new(crate::read_task_tests::scan_helpers::four_file_plan());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let mut pool = ScanPool::launch_inner(
        4,
        plan.token().clone(),
        limits(1),
        Some(plan),
        move |file, earlier, opened, _| {
            assert!(!earlier.rows, "no row was given");
            log.lock().unwrap().push(earlier.file);
            opened(RowGroupStats::default(), 0, 0);
            Ok(file == 1)
        },
        spawn,
    )
    .unwrap();
    while let Pull::Open(files) = poll(&mut pool) {
        grant(&mut pool, files);
    }
    assert_eq!(*seen.lock().unwrap(), [false, false, true, true]);
}
