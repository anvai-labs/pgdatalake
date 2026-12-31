//! One finite stage on reserved workers (06h F6).
//!
//! `ctrlstep-graph` hands out the ranges and records abandoned ones. This
//! module adds what it leaves to the host: dispatch, cancellation, the
//! drain and the proof that every range was delivered once.

use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;

use ctrlstep_graph::{Morsels, TryClaim};
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::workers::{WorkerError, WorkerReservation};
use super::ReadCancellation;

/// Why a stage delivered nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StageError<E> {
    /// Dispatch failed, a worker panicked or the stage was cancelled.
    Worker(WorkerError),
    /// The work itself returned an error.
    Work(E),
    /// Every worker succeeded, but the ranges do not cover the input once.
    Incomplete,
}

impl<E: std::fmt::Display> std::fmt::Display for StageError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Worker(error) => error.fmt(f),
            Self::Work(error) => error.fmt(f),
            Self::Incomplete => f.write_str("a finite stage did not cover its input"),
        }
    }
}

impl<E: std::error::Error> std::error::Error for StageError<E> {}

type Chunk<T> = (Range<usize>, T);

/// Apply `work` to every range of at most `grain` items in `0..items` and
/// return one output per range, in input order.
///
/// Nothing starts before the first poll. The workers of `group` then take
/// ranges as they become free, so a slow range does not hold up the rest.
/// A worker that finds no range left returns to its owner at once.
///
/// Pass a fresh `token` for each attempt. It is cancelled on any failure,
/// and `work` must observe it in its own waits. A failed stage waits for
/// its other jobs, then returns the first failure seen and no output.
/// Once polled, dropping the future cancels the stage but cannot wait for
/// it. When the stage returns, no job holds `work` or its captures any more:
/// a worker has dropped them, or the caller if the owner refused a job.
/// A panic while an output or an error is being dropped can replace the
/// failure, or reach the caller before the other jobs have stopped.
///
/// A range conveys no authority to read. The host bounds the size of the
/// outputs, which stay in memory until the stage ends, and advances its own
/// dependency graph only after this returns `Ok`.
///
/// # Errors
///
/// See [`StageError`]. A group without workers is
/// [`WorkerError::InvalidWidth`], even for an empty input.
pub async fn run_finite<T, E, F>(
    mut group: WorkerReservation,
    items: usize,
    grain: NonZeroUsize,
    token: ReadCancellation,
    work: F,
) -> Result<Vec<T>, StageError<E>>
where
    T: Send + 'static,
    E: Send + 'static,
    F: Fn(Range<usize>, &ReadCancellation) -> Result<T, E> + Send + Sync + 'static,
{
    let width = group.width();
    let plan = Morsels::new(items, grain.get(), width)
        .map_err(|_| StageError::Worker(WorkerError::InvalidWidth))?;
    let mut jobs = FuturesUnordered::new();
    let mut failure = None;
    // The last job gets the original, so a worker drops the closure.
    for work in std::iter::repeat_n(Arc::new(work), width) {
        let (plan, stop) = (plan.clone(), token.clone());
        match group.spawn(token.clone(), move || take_ranges(&plan, &stop, &*work)) {
            Ok(job) => jobs.push(job.finish()),
            Err(error) => {
                failure = Some(StageError::Worker(error));
                token.cancel();
                break;
            }
        }
    }

    let mut chunks = Vec::new();
    while let Some(outcome) = jobs.next().await {
        let error = match outcome {
            Ok(Ok(Some(part))) => {
                append_chunks(&mut chunks, part);
                continue;
            }
            // Another job stopped this one, and its own outcome says why.
            Ok(Ok(None)) => continue,
            Ok(Err(error)) => StageError::Work(error),
            Err(error) => StageError::Worker(error),
        };
        token.cancel();
        failure.get_or_insert(error);
    }
    if let Some(error) = failure {
        return Err(error);
    }
    in_order(items, chunks).ok_or(StageError::Incomplete)
}

/// Take ranges until none is left. `None` means the stage stopped first.
fn take_ranges<T, E>(
    plan: &Morsels,
    stop: &ReadCancellation,
    work: &impl Fn(Range<usize>, &ReadCancellation) -> Result<T, E>,
) -> Result<Option<Vec<Chunk<T>>>, E> {
    let mut done = Vec::new();
    loop {
        if stop.is_cancelled() {
            return Ok(None);
        }
        let claim = match plan.try_claim() {
            TryClaim::Work(claim) => claim,
            // Each job holds at most one claim, so there is always a free
            // slot, and Busy means that others hold the last ranges.
            TryClaim::Busy | TryClaim::Drained => return Ok(Some(done)),
            TryClaim::Cancelled => return Ok(None),
        };
        // An error or a panic drops the claim, which stops the others.
        let output = work(claim.range(), stop)?;
        done.push((claim.range(), output));
        if claim.finish().is_err() {
            return Ok(None);
        }
    }
}

/// Keep the first nonempty worker's buffer and use its spare slots for later results.
fn append_chunks<T>(chunks: &mut Vec<Chunk<T>>, part: Vec<Chunk<T>>) {
    if chunks.is_empty() {
        *chunks = part;
    } else {
        chunks.extend(part);
    }
}

/// The outputs in input order, if their ranges cover `0..items` once.
fn in_order<T>(items: usize, mut chunks: Vec<Chunk<T>>) -> Option<Vec<T>> {
    chunks.sort_unstable_by_key(|(range, _)| range.start);
    let mut next = 0;
    for (range, _) in &chunks {
        if range.start != next || range.is_empty() {
            return None;
        }
        next = range.end;
    }
    (next == items).then(|| chunks.into_iter().map(|(_, output)| output).collect())
}

#[cfg(test)]
mod tests;
