//! Pre-registered mechanism comparisons. Only the ignored manual study
//! reads a clock. The original visibility pilot remains unchanged.
use super::{bounds, Demand, Marks, Peer};

use super::super::{Error, Operation};
use super::fixture::{self, drain, request_with, setup};
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

const ROUNDS: usize = bounds::PAIRS;
const WATCHDOG: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Arm {
    limit: usize,
    peer: Peer,
    demand: Demand,
    pad: bool,
}

impl Arm {
    const fn new(limit: usize, peer: Peer, demand: Demand, pad: bool) -> Self {
        Self {
            limit,
            peer,
            demand,
            pad,
        }
    }

    fn run<T>(self, measure: impl FnOnce(&mut dyn FnMut()) -> T) -> T {
        fixture::run_with_padding(self.limit, self.peer, self.demand, self.pad, measure)
    }

    fn expected_trace(self) -> Vec<Operation> {
        let mut trace = Vec::new();
        if self.demand == Demand::Cold {
            trace.push(Operation::CandidateProbe);
            if self.peer == Peer::Resident {
                trace.push(Operation::BodyComparison);
                if self.limit == 2 {
                    trace.push(Operation::BodySwap);
                }
            }
        }
        trace
    }

    fn check_trace(self) {
        let mut owner = setup(self.limit, self.peer, self.demand);
        let padding = self.pad.then(|| owner.physical.reserve(4).unwrap());
        let before = (
            owner.order.clone(),
            owner.logical.snapshot(),
            owner.physical.snapshot(),
        );
        let revision = Arc::clone(&owner.revision);
        if self.demand == Demand::Denied {
            fixture::delay_denied(&owner, true);
        }
        let mut trace = Vec::new();
        let result = request_with(&mut owner, |event| {
            trace.push(event);
        });
        if self.demand == Demand::Denied {
            fixture::delay_denied(&owner, false);
            assert_eq!(result, Err(Error::Denied));
            assert_eq!(
                (
                    owner.order.clone(),
                    owner.logical.snapshot(),
                    owner.physical.snapshot()
                ),
                before
            );
            assert!(Arc::ptr_eq(&owner.revision, &revision));
        } else {
            let (cold, bytes) = result.unwrap();
            assert_eq!(cold, self.demand == Demand::Cold);
            assert_eq!(bytes, b"abcd");
        }
        assert_eq!(trace, self.expected_trace(), "{self:?}");
        drop(padding);
        drain(owner);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cell {
    Paths,
    Context0,
    Context2,
    Warm,
    Denied0,
    Denied2,
}

impl Cell {
    const ALL: [Self; 6] = [
        Self::Paths,
        Self::Context0,
        Self::Context2,
        Self::Warm,
        Self::Denied0,
        Self::Denied2,
    ];
    const PATHS: [Arm; 3] = [
        Arm::new(0, Peer::Unrelated, Demand::Cold, false),
        Arm::new(0, Peer::Resident, Demand::Cold, false),
        Arm::new(2, Peer::Resident, Demand::Cold, false),
    ];
    const CONTEXT0: [Arm; 2] = [
        Arm::new(0, Peer::Absent, Demand::Cold, false),
        Arm::new(0, Peer::Evicted, Demand::Cold, false),
    ];
    const CONTEXT2: [Arm; 2] = [
        Arm::new(2, Peer::Absent, Demand::Cold, false),
        Arm::new(2, Peer::Evicted, Demand::Cold, false),
    ];
    const WARM: [Arm; 2] = [
        Arm::new(2, Peer::Resident, Demand::Warm, true),
        Arm::new(2, Peer::Unrelated, Demand::Warm, false),
    ];
    const DENIED0: [Arm; 2] = [
        Arm::new(0, Peer::Resident, Demand::Denied, false),
        Arm::new(0, Peer::Unrelated, Demand::Denied, false),
    ];
    const DENIED2: [Arm; 2] = [
        Arm::new(2, Peer::Resident, Demand::Denied, false),
        Arm::new(2, Peer::Unrelated, Demand::Denied, false),
    ];

    fn arms(self) -> &'static [Arm] {
        match self {
            Self::Paths => &Self::PATHS,
            Self::Context0 => &Self::CONTEXT0,
            Self::Context2 => &Self::CONTEXT2,
            Self::Warm => &Self::WARM,
            Self::Denied0 => &Self::DENIED0,
            Self::Denied2 => &Self::DENIED2,
        }
    }

    fn pairs(self) -> &'static [(&'static str, usize, usize)] {
        match self {
            Self::Paths => &[("comparison", 0, 1), ("installation", 1, 2)],
            Self::Context0 | Self::Context2 => &[("control", 0, 1)],
            Self::Warm => &[("copy", 0, 1)],
            Self::Denied0 | Self::Denied2 => &[("denied", 0, 1)],
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Paths => "paths",
            Self::Context0 => "context-0",
            Self::Context2 => "context-2",
            Self::Warm => "warm",
            Self::Denied0 => "denied-0",
            Self::Denied2 => "denied-2",
        }
    }
}

#[derive(Clone, Copy)]
struct Visit {
    cell: Cell,
    round: usize,
    arm: Arm,
}

fn schedule() -> Vec<Visit> {
    let mut visits = Vec::new();
    for cell in Cell::ALL {
        let arms = cell.arms();
        for round in 0..ROUNDS {
            for position in 0..arms.len() {
                let index = (position + round) % arms.len();
                visits.push(Visit {
                    cell,
                    round,
                    arm: arms[index],
                });
            }
        }
    }
    visits
}

struct Sample {
    cell: Cell,
    round: usize,
    arm: Arm,
    marks: Marks,
}

struct PairResult {
    cell: Cell,
    name: &'static str,
    queue: bounds::Decision,
    completion: bounds::Decision,
}

struct Outcome {
    samples: Vec<Sample>,
    pairs: Vec<PairResult>,
    failure: Option<String>,
}

impl Outcome {
    fn expect_complete(self) -> (Vec<Sample>, Vec<PairResult>) {
        assert!(self.failure.is_none(), "{:?}", self.failure);
        (self.samples, self.pairs)
    }
}

enum Progress {
    Ready,
    Failed(String),
}

fn run(now: impl Fn() -> u64 + Sync) -> (Vec<Sample>, Vec<PairResult>) {
    run_outcome(now, |_| false, |_| false).expect_complete()
}

fn run_outcome(
    now: impl Fn() -> u64 + Sync,
    invalid: impl Fn(usize) -> bool + Sync,
    fail: impl Fn(usize) -> bool + Sync,
) -> Outcome {
    run_with_watchdog(now, invalid, fail, WATCHDOG, |_| {})
}

fn run_with_watchdog(
    now: impl Fn() -> u64 + Sync,
    invalid: impl Fn(usize) -> bool + Sync,
    fail: impl Fn(usize) -> bool + Sync,
    watchdog: Duration,
    before_submit: impl Fn(usize) + Sync,
) -> Outcome {
    let visits = schedule();
    let expected = visits.len();
    let (samples, mut failure) = std::thread::scope(|threads| {
        let (events, progress) = channel();
        let (submit, requests) = channel();
        let now = &now;
        let invalid = &invalid;
        let fail = &fail;
        let worker = threads.spawn(move || {
            let mut samples = Vec::with_capacity(expected);
            let mut failure = None;
            for visit in visits {
                let index = samples.len();
                let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    assert!(!fail(index), "injected failure at {index}");
                    visit.arm.check_trace();
                    let mut marks = None;
                    visit.arm.run(|call| {
                        events.send(Progress::Ready).unwrap();
                        let submitted = requests.recv_timeout(watchdog).unwrap();
                        let dispatched = now();
                        call();
                        let completed = now();
                        marks = Some(Marks {
                            submitted,
                            dispatched,
                            completed: if invalid(index) {
                                dispatched
                            } else {
                                completed
                            },
                        });
                    });
                    Sample {
                        cell: visit.cell,
                        round: visit.round,
                        arm: visit.arm,
                        marks: marks.unwrap(),
                    }
                }));
                match attempt {
                    Ok(sample) => samples.push(sample),
                    Err(payload) => {
                        let message = if let Some(text) = payload.downcast_ref::<String>() {
                            text.clone()
                        } else if let Some(text) = payload.downcast_ref::<&str>() {
                            (*text).to_owned()
                        } else {
                            "unknown panic".to_owned()
                        };
                        let _ = events.send(Progress::Failed(message.clone()));
                        failure = Some(message);
                        break;
                    }
                }
            }
            (samples, failure)
        });
        let mut reported = None;
        for index in 0..expected {
            match progress.recv_timeout(watchdog) {
                Ok(Progress::Ready) => {
                    before_submit(index);
                    if submit.send(now()).is_err() {
                        break;
                    }
                }
                Ok(Progress::Failed(message)) => {
                    reported = Some(message);
                    break;
                }
                Err(_) => break,
            }
        }
        let (samples, mut failure) = worker.join().unwrap();
        if failure.is_none() {
            failure = reported;
        }
        (samples, failure)
    });
    if samples.len() != expected && failure.is_none() {
        failure = Some(format!("collected {} of {expected}", samples.len()));
    }
    let pairs = if failure.is_none() {
        summarize(&samples)
    } else {
        incomplete_pairs()
    };
    Outcome {
        samples,
        pairs,
        failure,
    }
}

fn incomplete_pairs() -> Vec<PairResult> {
    let mut pairs = Vec::new();
    for cell in Cell::ALL {
        for &(name, _, _) in cell.pairs() {
            pairs.push(PairResult {
                cell,
                name,
                queue: bounds::Decision::Inconclusive,
                completion: bounds::Decision::Inconclusive,
            });
        }
    }
    pairs
}

fn summarize(samples: &[Sample]) -> Vec<PairResult> {
    assert_eq!(samples.len(), 39);
    let mut pairs = Vec::new();
    for cell in Cell::ALL {
        let invalid = samples
            .iter()
            .any(|sample| sample.cell == cell && sample.marks.durations() == [0, 0]);
        let arms = cell.arms();
        let mut by_arm = Vec::new();
        for arm in arms {
            let mut rows: Vec<_> = samples
                .iter()
                .filter(|sample| sample.cell == cell && sample.arm == *arm)
                .collect();
            assert_eq!(rows.len(), ROUNDS);
            rows.sort_by_key(|sample| sample.round);
            by_arm.push(rows);
        }
        for &(name, left, right) in cell.pairs() {
            let mut metrics = [Vec::new(), Vec::new()];
            for round in 0..ROUNDS {
                let a = by_arm[left][round].marks.durations();
                let b = by_arm[right][round].marks.durations();
                for metric in 0..2 {
                    metrics[metric].push((a[metric], b[metric]));
                }
            }
            pairs.push(PairResult {
                cell,
                name,
                queue: if invalid {
                    bounds::Decision::Inconclusive
                } else {
                    bounds::screen(&metrics[0])
                },
                completion: if invalid {
                    bounds::Decision::Inconclusive
                } else {
                    bounds::screen(&metrics[1])
                },
            });
        }
    }
    pairs
}

#[test]
fn schedule_balances_paths_and_alternates_each_control() {
    let visits = schedule();
    assert_eq!(visits.len(), 39);
    for cell in Cell::ALL {
        let arms = cell.arms();
        let rows: Vec<_> = visits.iter().filter(|v| v.cell == cell).collect();
        assert_eq!(rows.len(), arms.len() * bounds::PAIRS);
        for (index, arm) in arms.iter().enumerate() {
            let samples: Vec<_> = rows.iter().filter(|v| v.arm == *arm).collect();
            assert_eq!(samples.len(), bounds::PAIRS);
            let mut rounds: Vec<_> = samples.iter().map(|v| v.round).collect();
            rounds.sort_unstable();
            assert_eq!(rounds, vec![0, 1, 2], "{cell:?} arm {index}");
        }
        for round in 0..bounds::PAIRS {
            let first = rows.iter().find(|v| v.round == round).unwrap().arm;
            let expected = if arms.len() == 3 {
                arms[round]
            } else {
                arms[round % 2]
            };
            assert_eq!(first, expected, "{cell:?} round {round}");
        }
    }
    let paths: Vec<_> = visits
        .iter()
        .filter(|v| v.cell == Cell::Paths)
        .map(|v| Cell::PATHS.iter().position(|arm| *arm == v.arm).unwrap())
        .collect();
    assert_eq!(paths, [0, 1, 2, 1, 2, 0, 2, 0, 1]);
}

#[test]
fn every_arm_matches_its_functional_trace_without_a_clock() {
    for cell in Cell::ALL {
        for arm in cell.arms() {
            arm.check_trace();
        }
    }
}

#[test]
fn synthetic_clock_orders_39_samples_and_7_comparisons() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    let (samples, pairs) = run(|| clock.fetch_add(1, Ordering::SeqCst));
    assert_eq!(samples.len(), 39);
    for (index, sample) in samples.iter().enumerate() {
        assert_eq!(sample.marks.submitted, index as u64 * 3);
        assert_eq!(sample.marks.durations(), [1, 2]);
    }
    assert_eq!(pairs.len(), 7);
    for pair in pairs {
        assert_eq!(pair.queue, bounds::Decision::Within);
        assert_eq!(pair.completion, bounds::Decision::Within);
    }
}

#[test]
fn comparisons_keep_comparison_installation_and_controls_separate() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    let (samples, pairs) = run(|| clock.fetch_add(1, Ordering::SeqCst));
    assert_eq!(samples.len(), 39);
    let names: Vec<_> = pairs.iter().map(|p| (p.cell, p.name)).collect();
    assert_eq!(
        names,
        [
            (Cell::Paths, "comparison"),
            (Cell::Paths, "installation"),
            (Cell::Context0, "control"),
            (Cell::Context2, "control"),
            (Cell::Warm, "copy"),
            (Cell::Denied0, "denied"),
            (Cell::Denied2, "denied"),
        ]
    );
    for pair in pairs {
        assert_eq!(pair.queue, bounds::Decision::Within);
        assert_eq!(pair.completion, bounds::Decision::Within);
    }
}

#[test]
fn an_invalid_interval_in_any_arm_invalidates_its_whole_cell() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    for cell in Cell::ALL {
        for arm in cell.arms() {
            let target = schedule()
                .iter()
                .position(|visit| visit.cell == cell && visit.arm == *arm && visit.round == 1)
                .unwrap();
            let (_, pairs) = run_outcome(
                || clock.fetch_add(1, Ordering::SeqCst),
                |index| index == target,
                |_| false,
            )
            .expect_complete();
            for pair in pairs {
                let expected = if pair.cell == cell {
                    bounds::Decision::Inconclusive
                } else {
                    bounds::Decision::Within
                };
                assert_eq!(pair.queue, expected, "{cell:?} {arm:?}");
                assert_eq!(pair.completion, expected, "{cell:?} {arm:?}");
            }
        }
    }
}

#[test]
fn a_failure_preserves_the_prefix_and_marks_every_comparison_inconclusive() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    let outcome = run_outcome(
        || clock.fetch_add(1, Ordering::SeqCst),
        |_| false,
        |index| index == 5,
    );
    assert_eq!(outcome.samples.len(), 5);
    assert!(outcome.failure.unwrap().contains("injected failure at 5"));
    assert_eq!(outcome.pairs.len(), 7);
    for pair in outcome.pairs {
        assert_eq!(pair.queue, bounds::Decision::Inconclusive);
        assert_eq!(pair.completion, bounds::Decision::Inconclusive);
    }
}

#[test]
fn denied_delay_holds_refunds_until_the_shared_barrier() {
    let owner = setup(0, Peer::Resident, Demand::Denied);
    fixture::delay_denied(&owner, true);
    let receipt = owner.physical.reserve(4).unwrap();
    drop(receipt);
    assert_eq!(owner.physical.pending(), vec![4]);
    fixture::delay_denied(&owner, false);
    assert_eq!(owner.physical.retry_releases(), 1);
    assert_eq!(owner.physical.pending(), Vec::<u64>::new());
    drain(owner);
}

#[test]
fn a_submitter_timeout_keeps_the_collected_prefix() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    let outcome = run_with_watchdog(
        || clock.fetch_add(1, Ordering::SeqCst),
        |_| false,
        |_| false,
        Duration::from_millis(200),
        |index| {
            if index == 5 {
                std::thread::sleep(Duration::from_millis(600));
            }
        },
    );
    assert_eq!(outcome.samples.len(), 5);
    assert!(
        outcome.failure.unwrap().to_lowercase().contains("timeout"),
        "watchdog failure must be reported"
    );
    assert_eq!(outcome.pairs.len(), 7);
    for pair in outcome.pairs {
        assert_eq!(pair.queue, bounds::Decision::Inconclusive);
        assert_eq!(pair.completion, bounds::Decision::Inconclusive);
    }
}

// Run only in a reserved window on the approved optimized artifact.
#[test]
#[ignore = "manual diagnostic, requires an approved build and quiet reservation"]
fn reserved_mechanism_pilot() {
    assert_eq!(std::env::var("PGDL_A9_STUDY").as_deref(), Ok("reserved"));
    let start = std::time::Instant::now();
    let outcome = run_outcome(
        || u64::try_from(start.elapsed().as_nanos()).unwrap(),
        |_| false,
        |_| false,
    );
    for row in outcome.samples {
        let m = row.marks;
        println!(
            "observation {} {} {:?} {} {} {}",
            row.cell.name(),
            row.round,
            row.arm,
            m.submitted,
            m.dispatched,
            m.completed
        );
    }
    for pair in outcome.pairs {
        println!(
            "screen {} {} {:?} {:?}",
            pair.cell.name(),
            pair.name,
            pair.queue,
            pair.completion
        );
    }
    if let Some(failure) = outcome.failure {
        panic!("incomplete study: {failure}");
    }
}
