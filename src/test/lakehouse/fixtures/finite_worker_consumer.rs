//! External host for the finite worker checks in 06h F6.
#![forbid(unsafe_code)]

use std::ops::Range;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use ctrlstep_graph::{Cancelled, Claim, Frontier, Graph, Morsels, NotReady, TryClaim};
use pgdatalake_core::published_reader::{
    workers::{ReaderCompletion, ReaderWorkers, WorkerError},
    ReadCancellation,
};

const TIMEOUT: Duration = Duration::from_secs(10);

type Output = Result<Vec<(Range<usize>, i64)>, WorkerError>;

fn stage() -> Frontier<'static> {
    let graph = Graph::compile(&[
        ("publish", vec!["metadata", "values"]),
        ("metadata", vec![]),
        ("values", vec![]),
    ])
    .unwrap();
    let mut run = graph.into_frontier();
    assert_eq!(run.ready(), [1, 2]);
    assert_eq!(run.succeed(1).unwrap(), Vec::<usize>::new());
    assert_eq!(run.succeed(0), Err(NotReady { node: 0 }));
    run
}

fn accept(run: &mut Frontier<'_>, plan: &Morsels, values: &[i64], replies: [Output; 2]) -> bool {
    let [Ok(mut chunks), Ok(other)] = replies else {
        return false;
    };
    if !matches!(plan.try_claim(), TryClaim::Drained) {
        return false;
    }
    chunks.extend(other);
    chunks.sort_unstable_by_key(|(range, _)| range.start);
    let mut offset = 0;
    for (range, sum) in chunks {
        if range.start != offset
            || range.is_empty()
            || range.end > values.len()
            || values[range.clone()].iter().sum::<i64>() != sum
        {
            return false;
        }
        offset = range.end;
    }
    offset == values.len() && run.succeed(2).unwrap() == [0]
}

fn wait_for(workers: &ReaderWorkers, count: usize) {
    let end = Instant::now() + TIMEOUT;
    while workers.available() != count {
        assert!(Instant::now() < end, "expected {count} idle workers");
        thread::yield_now();
    }
}

struct Host {
    workers: ReaderWorkers,
    threads: Vec<thread::JoinHandle<Result<(), WorkerError>>>,
}

impl Host {
    fn start() -> Self {
        let workers = ReaderWorkers::default();
        let threads = (0..2)
            .map(|_| {
                let service = workers.clone();
                thread::spawn(move || service.serve())
            })
            .collect();
        let host = Self { workers, threads };
        wait_for(&host.workers, 2);
        host
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.workers.close();
        for handle in self.threads.drain(..) {
            let result = handle.join();
            if !thread::panicking() {
                assert_eq!(result.unwrap(), Ok(()));
            }
        }
    }
}

async fn finish<T>(job: ReaderCompletion<T>) -> Result<T, WorkerError> {
    tokio::time::timeout(TIMEOUT, job.finish()).await.unwrap()
}

fn claim(plan: &Morsels) -> Claim {
    let TryClaim::Work(next) = plan.try_claim() else {
        panic!("missing assignment")
    };
    next
}

#[tokio::test]
async fn a_drained_cursor_does_not_prove_delivery() {
    let host = Host::start();
    let plan = Morsels::new(2, 1, 2).unwrap();
    let mut group = host.workers.try_reserve(2).unwrap();
    let first = claim(&plan);
    let last = claim(&plan);
    let token = ReadCancellation::default();
    let job = group
        .spawn(token.clone(), move || {
            let output = vec![(last.range(), 7)];
            last.finish().unwrap();
            // Cancellation between claim acceptance and job publication.
            token.cancel();
            output
        })
        .unwrap();
    let left = group
        .spawn(ReadCancellation::default(), move || {
            let output = vec![(first.range(), 7)];
            first.finish().unwrap();
            output
        })
        .unwrap();
    let delivered = finish(left).await;
    assert_eq!(delivered, Ok(vec![(0..1, 7)]));
    let cancelled = finish(job).await;
    assert_eq!(cancelled, Err(WorkerError::Cancelled));
    assert!(matches!(plan.try_claim(), TryClaim::Drained));
    for second in [
        cancelled,
        Ok(vec![]),
        Ok(vec![(0..1, 7)]),
        Ok(vec![(1..2, 8)]),
    ] {
        let mut run = stage();
        assert!(!accept(
            &mut run,
            &plan,
            &[7, 7],
            [delivered.clone(), second]
        ));
        assert_eq!(run.succeed(0), Err(NotReady { node: 0 }));
    }
    wait_for(&host.workers, 2);
}

#[tokio::test]
async fn disjoint_coverage_releases_one_successor() {
    let host = Host::start();
    let workers = &host.workers;
    let mut run = stage();
    let values = [7, -4, 0, 12, 7, 7, 3, 9, -8];
    let plan = Morsels::new(values.len(), 2, 2).unwrap();
    assert!(matches!(workers.try_reserve(3), Err(WorkerError::Busy)));
    let mut group = workers.try_reserve(2).unwrap();
    // Give both workers a first range, even if one runs to completion first.
    let [left, right] = [claim(&plan), claim(&plan)];
    assert!(matches!(plan.try_claim(), TryClaim::Busy));
    let [a, b] = [left, right].map(|first| {
        let cursor = plan.clone();
        group
            .spawn(ReadCancellation::default(), move || {
                let mut chunks = Vec::new();
                let mut next = TryClaim::Work(first);
                while let TryClaim::Work(part) = next {
                    let range = part.range();
                    let sum = values[range.clone()].iter().sum();
                    part.finish().unwrap();
                    chunks.push((range, sum));
                    next = cursor.try_claim();
                }
                chunks
            })
            .unwrap()
    });
    let replies = [finish(b).await, finish(a).await];
    let mut ranges = replies
        .iter()
        .flat_map(|job| job.as_ref().unwrap())
        .map(|(range, _)| range.clone())
        .collect::<Vec<_>>();
    ranges.sort_unstable_by_key(|range| range.start);
    assert_eq!(ranges, [0..2, 2..4, 4..6, 6..8, 8..9]);
    assert!(accept(&mut run, &plan, &values, replies));
    assert_eq!(run.ready(), [0]);
    assert_eq!(run.succeed(2), Err(NotReady { node: 2 }));
    assert_eq!(run.succeed(0).unwrap(), Vec::<usize>::new());
    assert_eq!(run.ready(), Vec::<usize>::new());
    wait_for(workers, 2);
}

#[derive(Clone, Copy)]
enum Failure {
    Cancel,
    Abandon,
    Unwind,
}

#[tokio::test]
async fn failed_claim_rejects_late_sibling_and_restores_capacity() {
    let host = Host::start();
    let workers = &host.workers;
    for mode in [Failure::Cancel, Failure::Abandon, Failure::Unwind] {
        let mut run = stage();
        let plan = Morsels::new(2, 1, 2).unwrap();
        let mut group = workers.try_reserve(2).unwrap();
        let first = claim(&plan);
        let late = claim(&plan);
        assert!(matches!(plan.try_claim(), TryClaim::Busy));
        let (start, started) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let token = ReadCancellation::default();
        let job = group
            .spawn(token.clone(), move || {
                start.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
                if matches!(mode, Failure::Unwind) {
                    panic!("injected worker unwind");
                }
                drop(first);
            })
            .unwrap();
        let (resume, paused) = mpsc::channel();
        let sibling = group
            .spawn(ReadCancellation::default(), move || {
                paused.recv_timeout(TIMEOUT).unwrap();
                late.finish()
            })
            .unwrap();
        started.recv_timeout(TIMEOUT).unwrap();
        match mode {
            Failure::Abandon => {
                drop(job);
                assert!(token.is_cancelled());
                release.send(()).unwrap();
            }
            Failure::Cancel => {
                job.cancel();
                assert!(token.is_cancelled());
                release.send(()).unwrap();
                assert_eq!(finish(job).await, Err(WorkerError::Cancelled));
            }
            Failure::Unwind => {
                release.send(()).unwrap();
                assert_eq!(finish(job).await, Err(WorkerError::Panicked));
            }
        }
        wait_for(workers, 1);
        assert!(matches!(plan.try_claim(), TryClaim::Cancelled));
        resume.send(()).unwrap();
        assert_eq!(finish(sibling).await, Ok(Err(Cancelled)));
        // Even apparently complete stale deliveries must leave the stage blocked.
        let stale = [Ok(vec![(0..1, 7)]), Ok(vec![(1..2, 7)])];
        assert!(!accept(&mut run, &plan, &[7, 7], stale));
        assert_eq!(run.succeed(0), Err(NotReady { node: 0 }));
        wait_for(workers, 2);
    }
}
