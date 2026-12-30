use super::super::workers::tests::{Host, SlowDrop};
use super::*;
use std::convert::Infallible;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Barrier, Mutex};
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(5);

fn block_on<T>(stage: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async { tokio::time::timeout(TIMEOUT, stage).await.unwrap() })
}

fn grain(items: usize) -> NonZeroUsize {
    NonZeroUsize::new(items).unwrap()
}

/// Run a stage on `width` workers and require them all back.
fn run<T: Send + 'static, E: Send + 'static>(
    width: usize,
    items: usize,
    size: usize,
    token: &ReadCancellation,
    work: impl Fn(Range<usize>, &ReadCancellation) -> Result<T, E> + Send + Sync + 'static,
) -> Result<Vec<T>, StageError<E>> {
    let host = Host::new(width);
    let group = host.workers.try_reserve(width).unwrap();
    let result = block_on(run_finite(group, items, grain(size), token.clone(), work));
    host.wait_for(width);
    result
}

fn until_cancelled(token: &ReadCancellation) {
    let end = Instant::now() + TIMEOUT;
    while !token.is_cancelled() {
        assert!(Instant::now() < end, "the stage was not cancelled");
        std::thread::yield_now();
    }
}

#[test]
fn outputs_follow_the_input_order() {
    for (width, items, size) in [(1, 7, 1), (1, 7, 3), (3, 9, 2), (4, 2, 1), (2, 3, 8)] {
        let token = ReadCancellation::default();
        let ranges = run(width, items, size, &token, |range, _| {
            Ok::<_, Infallible>(range)
        });
        let expected: Vec<_> = (0..items)
            .step_by(size)
            .map(|start| start..items.min(start + size))
            .collect();
        assert_eq!(ranges, Ok(expected), "{width} {items} {size}");
        assert!(!token.is_cancelled());
    }
}

/// The first range ends only after all the others have been processed.
#[test]
fn a_slow_range_does_not_hold_up_the_rest() {
    let (send, others) = mpsc::channel();
    let (send, others) = (Mutex::new(send), Mutex::new(others));
    let result = run(2, 6, 1, &ReadCancellation::default(), move |range, _| {
        if range.start == 0 {
            let others = others.lock().unwrap();
            for _ in 1..6 {
                others.recv_timeout(TIMEOUT).unwrap();
            }
        } else {
            send.lock().unwrap().send(()).unwrap();
        }
        Ok::<_, Infallible>(range.start)
    });
    assert_eq!(result, Ok(vec![0, 1, 2, 3, 4, 5]));
}

#[test]
fn an_empty_input_starts_no_work() {
    let token = ReadCancellation::default();
    let none = |_: Range<usize>, _: &ReadCancellation| -> Result<(), Infallible> {
        panic!("work without items")
    };
    assert_eq!(run(2, 0, 1, &token, none), Ok(vec![]));
    token.cancel();
    let cancelled = Err(StageError::Worker(WorkerError::Cancelled));
    assert_eq!(run(2, 0, 1, &token, none), cancelled);
}

#[test]
fn a_spent_group_is_refused() {
    let host = Host::new(1);
    for items in [0, 1] {
        host.wait_for(1);
        let mut group = host.workers.try_reserve(1).unwrap();
        let job = group.spawn(ReadCancellation::default(), || ()).unwrap();
        assert_eq!(group.width(), 0);
        let token = ReadCancellation::default();
        let stage = run_finite(
            group,
            items,
            grain(1),
            token,
            |_, _| Ok::<_, Infallible>(()),
        );
        let refused = Err(StageError::Worker(WorkerError::InvalidWidth));
        assert_eq!(block_on(stage), refused);
        block_on(job.finish()).unwrap();
    }
}

/// Workers that find no range are free while the stage still runs.
#[test]
fn surplus_workers_return_at_once() {
    let host = Host::new(3);
    let workers = host.workers.clone();
    let group = workers.try_reserve(3).unwrap();
    let result = block_on(run_finite(
        group,
        1,
        grain(1),
        ReadCancellation::default(),
        move |_, _| {
            let end = Instant::now() + TIMEOUT;
            while workers.available() != 2 {
                assert!(Instant::now() < end, "surplus workers stayed reserved");
                std::thread::yield_now();
            }
            Ok::<_, Infallible>(())
        },
    ));
    assert_eq!(result, Ok(vec![()]));
}

/// The failing job names the cause although its sibling ends first or is
/// cancelled, and the stage returns only after that sibling has stopped.
#[test]
fn a_failure_stops_the_siblings_and_keeps_its_cause() {
    for panics in [false, true] {
        let token = ReadCancellation::default();
        let both = Barrier::new(2);
        let stopped = Arc::new(AtomicUsize::new(0));
        let (seen, calls) = (stopped.clone(), Arc::new(AtomicUsize::new(0)));
        let counted = calls.clone();
        let host = Host::new(2);
        let group = host.workers.try_reserve(2).unwrap();
        let stage = run_finite(group, 9, grain(1), token, move |range, token| {
            counted.fetch_add(1, Ordering::SeqCst);
            both.wait();
            if range.start == 0 {
                assert!(!panics, "injected");
                return Err("bad range");
            }
            until_cancelled(token);
            // Long enough for a stage that does not wait to return first.
            std::thread::sleep(Duration::from_millis(50));
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        let result = block_on(stage);
        assert_eq!(stopped.load(Ordering::SeqCst), 1, "it did not wait");
        let cause = if panics {
            StageError::Worker(WorkerError::Panicked)
        } else {
            StageError::Work("bad range")
        };
        assert_eq!(result, Err(cause));
        assert_eq!(calls.load(Ordering::SeqCst), 2, "a range began after it");
    }
}

/// Runs its action when a failed job drops the outputs it had finished.
struct OnDrop(Option<Box<dyn FnOnce() + Send>>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(action) = self.0.take() {
            action();
        }
    }
}

/// One worker does range 0 and fails on range 2. Between losing its claim
/// and reporting, it lets the sibling on range 1 finish and report first.
#[test]
fn a_stopped_sibling_that_reports_first_does_not_hide_the_cause() {
    let host = Host::new(2);
    let group = host.workers.try_reserve(2).unwrap();
    let workers = host.workers.clone();
    let (send, failed) = mpsc::channel();
    let failed = Mutex::new(failed);
    let apart = Barrier::new(2);
    let stage = run_finite(
        group,
        3,
        grain(1),
        ReadCancellation::default(),
        move |range, _| match range.start {
            0 => {
                apart.wait();
                let (send, workers) = (send.clone(), workers.clone());
                Ok(OnDrop(Some(Box::new(move || {
                    send.send(()).unwrap();
                    let end = Instant::now() + TIMEOUT;
                    while workers.available() == 0 && Instant::now() < end {
                        std::thread::yield_now();
                    }
                }))))
            }
            1 => {
                apart.wait();
                failed.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                Ok(OnDrop(None))
            }
            _ => Err("bad range"),
        },
    );
    assert_eq!(block_on(stage).err(), Some(StageError::Work("bad range")));
}

#[test]
fn a_range_finished_after_the_stop_is_not_accepted() {
    let plan = Morsels::new(3, 1, 2).unwrap();
    let TryClaim::Work(lost) = plan.try_claim() else {
        panic!("no first range")
    };
    let token = ReadCancellation::default();
    let lost = Mutex::new(Some(lost));
    let part = take_ranges(&plan, &token, &|range: Range<usize>, _: &_| {
        drop(lost.lock().unwrap().take());
        Ok::<_, Infallible>(range)
    });
    assert_eq!(part, Ok(None), "a late range was accepted");
    let part = take_ranges(&plan, &token, &|range: Range<usize>, _: &_| {
        Ok::<_, Infallible>(range)
    });
    assert_eq!(part, Ok(None));
}

#[test]
fn a_cancelled_stage_delivers_nothing() {
    let cancelled = || Err(StageError::Worker(WorkerError::Cancelled));
    let token = ReadCancellation::default();
    token.cancel();
    let result = run(2, 4, 1, &token, |_, _| -> Result<(), Infallible> {
        panic!("work after cancellation")
    });
    assert_eq!(result, cancelled());

    let token = ReadCancellation::default();
    let host_side = token.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let result = run(1, 4, 1, &token, move |_, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        host_side.cancel();
        Ok::<_, Infallible>(())
    });
    assert_eq!(result, cancelled());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn close_ends_a_running_stage_and_refuses_a_new_one() {
    let host = Host::new(2);
    let group = host.workers.try_reserve(2).unwrap();
    let owner = host.workers.clone();
    // Closing before both jobs exist would refuse the second one instead.
    let both = Barrier::new(2);
    let result = block_on(run_finite(
        group,
        2,
        grain(1),
        ReadCancellation::default(),
        move |_, token| {
            both.wait();
            owner.close();
            until_cancelled(token);
            Ok::<_, Infallible>(())
        },
    ));
    assert_eq!(result, Err(StageError::Worker(WorkerError::Cancelled)));

    let host = Host::new(1);
    let group = host.workers.try_reserve(1).unwrap();
    host.workers.close();
    let token = ReadCancellation::default();
    let stage = run_finite(group, 1, grain(1), token.clone(), |_, _| {
        Ok::<_, Infallible>(())
    });
    assert_eq!(
        block_on(stage),
        Err(StageError::Worker(WorkerError::Closed))
    );
    assert!(token.is_cancelled());
}

#[test]
fn a_stage_that_was_never_polled_starts_nothing() {
    let host = Host::new(1);
    let group = host.workers.try_reserve(1).unwrap();
    let token = ReadCancellation::default();
    let none = |_: Range<usize>, _: &ReadCancellation| -> Result<(), Infallible> {
        panic!("work before the first poll")
    };
    drop(run_finite(group, 1, grain(1), token.clone(), none));
    assert_eq!(host.workers.available(), 1);
    assert!(!token.is_cancelled(), "there was nothing to cancel");
}

#[test]
fn dropping_the_stage_cancels_it() {
    let host = Host::new(1);
    let group = host.workers.try_reserve(1).unwrap();
    let token = ReadCancellation::default();
    let (send, started) = mpsc::channel();
    let send = Mutex::new(send);
    let mut stage = Box::pin(run_finite(
        group,
        3,
        grain(1),
        token.clone(),
        move |_, token| {
            send.lock().unwrap().send(()).unwrap();
            until_cancelled(token);
            Ok::<_, Infallible>(())
        },
    ));
    assert_eq!(host.workers.available(), 0, "the stage owns its workers");
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(stage.as_mut().poll(&mut context).is_pending());
    started.recv_timeout(TIMEOUT).unwrap();
    drop(stage);
    assert!(token.is_cancelled());
    host.wait_for(1);
    assert!(started.try_recv().is_err(), "a second range began");
}

/// What the closure owns, such as a read grant, is gone with the stage.
#[test]
fn no_job_keeps_the_closure() {
    let host = Host::new(2);
    for (fail, cancel) in [(false, false), (true, false), (false, true)] {
        host.wait_for(2);
        let group = host.workers.try_reserve(2).unwrap();
        let (grant, gone) = SlowDrop::new();
        let token = ReadCancellation::default();
        if cancel {
            token.cancel();
        }
        let result = block_on(run_finite(group, 8, grain(1), token, move |_, _| {
            let _ = &grant;
            if fail {
                Err("refused")
            } else {
                Ok(())
            }
        }));
        // Read it before the workers are idle again.
        assert!(gone.load(Ordering::SeqCst), "{fail} {cancel}");
        assert_eq!(result.is_err(), fail || cancel);
    }
}

/// The caller may be async code, where some captures must not be dropped.
#[test]
fn a_worker_drops_the_closure() {
    let host = Host::new(2);
    for panics in [false, true] {
        for _ in 0..50 {
            host.wait_for(2);
            let group = host.workers.try_reserve(2).unwrap();
            let (send, dropped_on) = mpsc::channel();
            let capture = Mutex::new(OnDrop(Some(Box::new(move || {
                send.send(std::thread::current().id()).unwrap();
                assert!(!panics, "injected");
            }))));
            let token = ReadCancellation::default();
            let result = block_on(run_finite(group, 4, grain(1), token, move |_, _| {
                let _ = &capture;
                Ok::<_, Infallible>(())
            }));
            assert_ne!(dropped_on.try_recv(), Ok(std::thread::current().id()));
            let expected = if panics {
                Err(StageError::Worker(WorkerError::Panicked))
            } else {
                Ok(vec![(); 4])
            };
            assert_eq!(result, expected);
        }
    }
}

#[test]
fn gathering_reuses_the_first_nonempty_worker_buffer() {
    let mut chunks = Vec::new();
    append_chunks(&mut chunks, Vec::new());
    let mut first = Vec::with_capacity(3);
    first.push((1..2, 'b'));
    let buffer = first.as_ptr();
    append_chunks(&mut chunks, first);
    assert_eq!(chunks.as_ptr(), buffer, "copied the first worker's chunks");

    append_chunks(&mut chunks, Vec::new());
    append_chunks(&mut chunks, vec![(0..1, 'a'), (2..3, 'c')]);
    assert_eq!(chunks.as_ptr(), buffer, "lost the spare capacity");
    assert_eq!(in_order(3, chunks), Some(vec!['a', 'b', 'c']));
}

#[test]
fn only_exact_coverage_is_delivered() {
    let part = |ranges: &[(usize, usize)]| {
        let chunks = ranges.iter().map(|&(a, b)| (a..b, a)).collect();
        in_order(4, chunks)
    };
    assert_eq!(part(&[(2, 4), (0, 2)]), Some(vec![0, 2]));
    for bad in [
        &[][..],
        &[(0, 2)],
        &[(2, 4)],
        &[(0, 2), (3, 4)],
        &[(0, 2), (2, 4), (2, 4)],
        &[(0, 3), (2, 4)],
        &[(0, 2), (2, 5)],
        &[(0, 2), (2, 2), (2, 4)],
    ] {
        assert_eq!(part(bad), None, "{bad:?}");
    }
    assert_eq!(in_order::<()>(0, vec![]), Some(vec![]));
}
