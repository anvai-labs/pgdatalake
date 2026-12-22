//! An external host that drives its own graph with finite stages (06h F6).
#![forbid(unsafe_code)]

use std::num::NonZeroUsize;
use std::thread;
use std::time::{Duration, Instant};

use ctrlstep_graph::{Graph, NotReady};
use pgdatalake_core::published_reader::{
    finite::{run_finite, StageError},
    workers::{ReaderWorkers, WorkerError},
    ReadCancellation,
};

const TIMEOUT: Duration = Duration::from_secs(10);
const VALUES: [i64; 9] = [7, -4, 0, 12, 7, 7, 3, 9, -8];

fn wait_for(workers: &ReaderWorkers, count: usize) {
    let end = Instant::now() + TIMEOUT;
    while workers.available() != count {
        assert!(Instant::now() < end, "expected {count} idle workers");
        thread::yield_now();
    }
}

/// Sum the values two at a time. A bad value fails its own range.
async fn sum(
    workers: &ReaderWorkers,
    token: ReadCancellation,
    bad: Option<i64>,
) -> Result<i64, StageError<String>> {
    let group = workers.try_reserve(2).map_err(StageError::Worker)?;
    let grain = NonZeroUsize::new(2).unwrap();
    let parts = run_finite(group, VALUES.len(), grain, token, move |range, _| {
        let part = &VALUES[range];
        match bad.filter(|value| part.contains(value)) {
            Some(value) => Err(format!("bad value {value}")),
            None => Ok(part.iter().sum::<i64>()),
        }
    });
    let parts = tokio::time::timeout(TIMEOUT, parts).await.unwrap()?;
    assert_eq!(parts, [3, 12, 14, 12, -8]);
    Ok(parts.iter().sum())
}

#[tokio::test]
async fn only_a_delivered_stage_releases_its_successor() {
    let workers = ReaderWorkers::default();
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let service = workers.clone();
            thread::spawn(move || service.serve())
        })
        .collect();
    wait_for(&workers, 2);

    let graph = Graph::compile(&[
        ("publish", vec!["metadata", "values"]),
        ("metadata", vec![]),
        ("values", vec![]),
    ])
    .unwrap();
    let mut run = graph.into_frontier();
    assert_eq!(run.ready(), [1, 2]);
    assert_eq!(run.succeed(1).unwrap(), Vec::<usize>::new());

    // The host's rule: a failed attempt leaves the graph as it was.
    let failed = sum(&workers, ReadCancellation::default(), Some(3)).await;
    assert_eq!(failed, Err(StageError::Work("bad value 3".into())));
    assert_eq!(run.succeed(0), Err(NotReady { node: 0 }));
    wait_for(&workers, 2);

    let token = ReadCancellation::default();
    token.cancel();
    let cancelled = sum(&workers, token, None).await;
    assert_eq!(cancelled, Err(StageError::Worker(WorkerError::Cancelled)));
    wait_for(&workers, 2);

    // A new attempt starts over, with a fresh token.
    let total = sum(&workers, ReadCancellation::default(), None).await;
    assert_eq!(total, Ok(VALUES.iter().sum()));
    assert_eq!(run.succeed(2).unwrap(), [0]);
    assert_eq!(run.succeed(0).unwrap(), Vec::<usize>::new());
    wait_for(&workers, 2);

    workers.close();
    for handle in threads {
        assert_eq!(handle.join().unwrap(), Ok(()));
    }
}
