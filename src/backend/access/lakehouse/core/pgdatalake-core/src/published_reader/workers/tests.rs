use super::*;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// Generous, because the machine may be heavily loaded. Reaching it fails.
const TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) struct Host {
    pub(crate) workers: ReaderWorkers,
    threads: Vec<std::thread::JoinHandle<Result<(), WorkerError>>>,
}

impl Host {
    pub(crate) fn new(width: usize) -> Self {
        let workers = ReaderWorkers::default();
        let threads = (0..width)
            .map(|_| {
                let service = workers.clone();
                std::thread::spawn(move || service.serve())
            })
            .collect();
        let host = Self { workers, threads };
        host.wait_for(width);
        host
    }

    pub(crate) fn wait_for(&self, width: usize) {
        let end = Instant::now() + TIMEOUT;
        while self.workers.available() != width {
            assert!(Instant::now() < end, "worker capacity did not recover");
            std::thread::yield_now();
        }
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        self.workers.close();
        for handle in self.threads.drain(..) {
            handle.join().unwrap().unwrap();
        }
    }
}

pub(crate) fn finish<T>(result: ReaderCompletion<T>) -> Result<T, WorkerError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(TIMEOUT, result.finish())
                .await
                .unwrap()
        })
}

/// A capture that takes a while to go, and says when it has.
pub(crate) struct SlowDrop(Arc<std::sync::atomic::AtomicBool>);

impl SlowDrop {
    pub(crate) fn new() -> (Self, Arc<std::sync::atomic::AtomicBool>) {
        let gone = Arc::default();
        (Self(Arc::clone(&gone)), gone)
    }
}

impl Drop for SlowDrop {
    fn drop(&mut self) {
        std::thread::sleep(Duration::from_millis(20));
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[test]
fn a_result_follows_the_release_of_what_the_job_owned() {
    let host = Host::new(1);
    for (cancel, panics) in [(false, false), (true, false), (false, true)] {
        host.wait_for(1);
        let (grant, gone) = SlowDrop::new();
        let token = ReadCancellation::default();
        if cancel {
            token.cancel();
        }
        let mut group = host.workers.try_reserve(1).unwrap();
        let job = group.spawn(token, move || {
            let _ = &grant;
            assert!(!panics, "injected");
        });
        let expected = match (cancel, panics) {
            (true, _) => Err(WorkerError::Cancelled),
            (_, true) => Err(WorkerError::Panicked),
            _ => Ok(()),
        };
        assert_eq!(finish(job.unwrap()), expected);
        assert!(
            gone.load(std::sync::atomic::Ordering::SeqCst),
            "{expected:?}"
        );
    }
}

#[test]
fn reservation_storage_tracks_only_the_admitted_width() {
    let host = Host::new(4);
    let workers = &host.workers;
    let first = workers.try_reserve(1).unwrap();
    let middle = workers.try_reserve(1).unwrap();
    drop(first);
    for width in [4, usize::MAX] {
        assert!(matches!(workers.try_reserve(width), Err(WorkerError::Busy)));
        assert_eq!(workers.available(), 3);
    }
    let remaining = workers.try_reserve(3).unwrap();
    assert_eq!(remaining.slots, [0, 2, 3]);
    assert_eq!(remaining.slots.capacity(), 3);
    assert_eq!(middle.slots.capacity(), 1);
    assert_eq!(workers.available(), 0);
    drop((middle, remaining));
    assert_eq!(workers.available(), 4);
    workers.close();
    assert!(matches!(
        workers.try_reserve(0),
        Err(WorkerError::InvalidWidth)
    ));
    assert!(matches!(
        workers.try_reserve(usize::MAX),
        Err(WorkerError::Closed)
    ));
}

#[test]
fn paused_inputs_cannot_queue_a_dependent_sibling() {
    let host = Host::new(2);
    let workers = &host.workers;
    assert!(matches!(
        workers.try_reserve(0),
        Err(WorkerError::InvalidWidth)
    ));
    assert!(matches!(workers.try_reserve(3), Err(WorkerError::Busy)));
    let mut group = workers.try_reserve(2).unwrap();
    let (ready, started) = mpsc::channel();
    let mut paused = Vec::new();
    for _ in 0..2 {
        let (release, wait) = mpsc::channel();
        let ready = ready.clone();
        let job = group
            .spawn(ReadCancellation::default(), move || {
                let worker = std::thread::current().id();
                ready.send(worker).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
                worker
            })
            .unwrap();
        paused.push((release, job));
    }
    let first = started.recv_timeout(TIMEOUT).unwrap();
    let second = started.recv_timeout(TIMEOUT).unwrap();
    assert_ne!(first, second);
    assert_ne!(first, std::thread::current().id());
    assert!(matches!(
        group.spawn(ReadCancellation::default(), || ()),
        Err(WorkerError::Busy)
    ));
    assert!(matches!(workers.try_reserve(1), Err(WorkerError::Busy)));
    let (release, job) = paused.pop().unwrap();
    release.send(()).unwrap();
    let released = finish(job).unwrap();
    host.wait_for(1);
    assert!(matches!(workers.try_reserve(2), Err(WorkerError::Busy)));
    let fresh = workers
        .try_reserve(1)
        .unwrap()
        .spawn(ReadCancellation::default(), || std::thread::current().id())
        .unwrap();
    assert_eq!(finish(fresh), Ok(released));
    for (release, job) in paused {
        release.send(()).unwrap();
        finish(job).unwrap();
    }
    host.wait_for(2);
}

#[test]
fn cancellation_and_unwind_do_not_lose_the_worker() {
    let host = Host::new(1);
    let workers = &host.workers;
    let cancelled = ReadCancellation::default();
    cancelled.cancel();
    let job = workers
        .try_reserve(1)
        .unwrap()
        .spawn(cancelled, || panic!("cancelled opener ran"))
        .unwrap();
    assert_eq!(finish::<()>(job), Err(WorkerError::Cancelled));
    host.wait_for(1);
    let failed = workers
        .try_reserve(1)
        .unwrap()
        .spawn(ReadCancellation::default(), || panic!("test panic"))
        .unwrap();
    assert_eq!(finish::<()>(failed), Err(WorkerError::Panicked));
    host.wait_for(1);
    for abandon in [true, false] {
        let signal = ReadCancellation::default();
        let token = signal.clone();
        let (tx, rx) = mpsc::channel();
        let pending = workers
            .try_reserve(1)
            .unwrap()
            .spawn(signal.clone(), move || {
                tx.send(()).unwrap();
                let end = Instant::now() + TIMEOUT;
                while !token.is_cancelled() {
                    assert!(Instant::now() < end);
                    std::thread::yield_now();
                }
                7
            })
            .unwrap();
        rx.recv_timeout(TIMEOUT).unwrap();
        if abandon {
            drop(pending);
            assert!(signal.is_cancelled());
        } else {
            pending.cancel();
            assert_eq!(finish(pending), Err(WorkerError::Cancelled));
        }
        host.wait_for(1);
    }
}

#[test]
fn close_cancels_active_work_and_refuses_reserved_work() {
    let host = Host::new(3);
    let workers = &host.workers;
    let mut group = workers.try_reserve(2).unwrap();
    let token = ReadCancellation::default();
    let (tx, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let held = group
        .spawn(token.clone(), move || {
            tx.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        })
        .unwrap();
    rx.recv_timeout(TIMEOUT).unwrap();
    workers.close();
    workers.close();
    assert!(token.is_cancelled());
    assert_eq!(workers.available(), 0);
    assert!(matches!(workers.try_reserve(1), Err(WorkerError::Closed)));
    assert!(matches!(
        group.spawn(ReadCancellation::default(), || ()),
        Err(WorkerError::Closed)
    ));
    assert_eq!(workers.serve(), Err(WorkerError::Closed));
    release.send(()).unwrap();
    assert_eq!(finish(held), Err(WorkerError::Cancelled));
}

#[test]
fn unused_reservations_return_and_async_submission_preserves_the_runtime() {
    let host = Host::new(2);
    let workers = &host.workers;
    let mut group = workers.try_reserve(2).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        assert_eq!(workers.serve(), Err(WorkerError::WrongThread));
        let done = group
            .spawn(ReadCancellation::default(), || {
                tokio::runtime::Handle::try_current().is_ok()
            })
            .unwrap();
        drop(group);
        assert_eq!(done.finish().await, Ok(false));
    });
    host.wait_for(2);
}

#[cfg(feature = "host-integration")]
#[test]
fn helper_is_not_a_host_worker() {
    std::thread::spawn(|| {
        crate::memory::front::install_helper(None);
        let workers = ReaderWorkers::default();
        workers.close();
        assert_eq!(workers.serve(), Err(WorkerError::WrongThread));
    })
    .join()
    .unwrap();
}

#[test]
fn panic_during_payload_cleanup_preserves_worker_capacity() {
    struct BadPayload;
    impl Drop for BadPayload {
        fn drop(&mut self) {
            panic!("payload cleanup failed");
        }
    }

    let mut host = Host::new(1);
    let thread = host.threads.pop().unwrap();
    let job = host
        .workers
        .try_reserve(1)
        .unwrap()
        .spawn::<()>(ReadCancellation::default(), || {
            std::panic::panic_any(BadPayload)
        })
        .unwrap();
    assert_eq!(finish(job), Err(WorkerError::Panicked));
    let end = Instant::now() + TIMEOUT;
    while host.workers.available() == 0 && !thread.is_finished() {
        assert!(Instant::now() < end, "capacity did not recover");
        std::thread::yield_now();
    }
    let retry = host
        .workers
        .try_reserve(1)
        .unwrap()
        .spawn(ReadCancellation::default(), || 42)
        .unwrap();
    assert_eq!(finish(retry), Ok(42));
    host.workers.close();
    assert_eq!(thread.join().unwrap(), Ok(()));
}
