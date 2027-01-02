//! Score synthetic A9 visits only. There is no clock or default tolerance.
use super::contrast::{compare, Contrast};
use super::plan::{self, Visit};
use super::{Demand, PeerState};
use Demand::{Cold, Revoked, Warm};
use Metric::{Completion, Queue};
use PeerState::{Absent, Evicted, Matching, Unrelated};

#[derive(Clone, Copy)]
struct Sample {
    visit: Visit,
    // Submission, dispatch and return on one axis. Missing evidence
    // or a failed control invalidates both metrics.
    marks: Option<[u64; 3]>,
}

#[derive(Clone, Copy)]
struct Bounds {
    queue_bps: u16,
    completion_bps: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Metric {
    Queue,
    Completion,
}

struct Cell {
    demand: Demand,
    metric: Metric,
    states: [PeerState; 2],
    result: Contrast,
}

// Reject the entire input before interpreting any one pair. The caller
// keeps the original observations in acquisition order, including faults.
fn screen(rows: &[Sample], bounds: Bounds) -> Option<Vec<Cell>> {
    if !rows.iter().map(|s| s.visit).eq(plan::schedule()) {
        return None;
    }
    let mut previous = None;
    let mut visits = Vec::new();
    for sample in rows {
        let [submit, dispatch, end] = sample.marks?;
        if previous.is_some_and(|t| t >= submit) || submit >= dispatch || dispatch >= end {
            return None;
        }
        previous = Some(end);
        visits.push((sample.visit, dispatch - submit, end - submit));
    }
    let states = [Absent, Matching, Unrelated, Evicted];
    let mut cells = Vec::new();
    for demand in [Cold, Warm, Revoked] {
        for (metric, bps) in [
            (Queue, bounds.queue_bps),
            (Completion, bounds.completion_bps),
        ] {
            // Each arm occurs once per attempt. Select by label even
            // when two visits reverse order between attempts.
            let arm = |state| {
                visits
                    .iter()
                    .filter(move |(v, _, _)| v.demand == demand && v.state == state)
                    .map(move |&(_, queue, completion)| match metric {
                        Queue => queue,
                        Completion => completion,
                    })
            };
            for (i, &left) in states.iter().enumerate() {
                for &right in &states[i + 1..] {
                    let pairs = arm(left).zip(arm(right)).collect::<Vec<_>>();
                    cells.push(Cell {
                        demand,
                        metric,
                        states: [left, right],
                        result: compare(pairs.try_into().ok()?, bps)?,
                    });
                }
            }
        }
    }
    Some(cells)
}

// Deliberately different fictional limits. No runtime or default policy.
const EXAMPLE: Bounds = Bounds {
    queue_bps: 100,
    completion_bps: 200,
};

fn examples() -> Vec<Sample> {
    plan::schedule()
        .enumerate()
        .map(|(i, visit)| {
            let start = i as u64 * 10_000;
            Sample {
                visit,
                marks: Some([start, start + 1_000, start + 5_000]),
            }
        })
        .collect()
}

#[test]
fn a9_restore_labels_and_keep_attempts_separate() {
    let mut rows = examples();
    // Give every visit a unique signature, including the same state
    // under different demands. Stay within both example bounds.
    for (index, row) in rows.iter_mut().enumerate() {
        let start = index as u64 * 100_000;
        let offset = index as u64;
        row.marks = Some([start, start + 10_000 + offset, start + 50_000 + offset]);
    }
    let report = screen(&rows, EXAMPLE).unwrap();
    assert_eq!(report.len(), 36);
    for demand in [Cold, Warm, Revoked] {
        for states in [
            [Absent, Matching],
            [Absent, Unrelated],
            [Absent, Evicted],
            [Matching, Unrelated],
            [Matching, Evicted],
            [Unrelated, Evicted],
        ] {
            for (metric, base) in [(Queue, 10_000), (Completion, 50_000)] {
                let cell = report
                    .iter()
                    .find(|c| c.demand == demand && c.states == states && c.metric == metric)
                    .unwrap();
                let expected = [1, 2, 3].map(|attempt| {
                    let [left, right] = states.map(|state| {
                        let visit = Visit {
                            attempt,
                            demand,
                            state,
                        };
                        base + rows.iter().position(|r| r.visit == visit).unwrap() as u64
                    });
                    (left, right)
                });
                assert_eq!(cell.result.pairs, expected);
                assert_eq!(cell.result.outside, [false; 3]);
            }
        }
    }
}

#[test]
fn a9_one_excess_survives_a_matching_median() {
    for (metric, index, at_bound) in [(Queue, 1, 1_010), (Completion, 2, 5_100)] {
        let mut rows = examples();
        let last = rows.len() - 1;
        let visit = rows[last].visit;
        let start = rows[last].marks.unwrap()[0];
        rows[last].marks.as_mut().unwrap()[index] = start + at_bound;
        assert!(screen(&rows, EXAMPLE)
            .unwrap()
            .iter()
            .all(|c| !c.result.outside.contains(&true)));
        rows[last].marks.as_mut().unwrap()[index] += 1;
        let report = screen(&rows, EXAMPLE).unwrap();
        let flagged: Vec<_> = report
            .iter()
            .filter(|c| c.result.outside.contains(&true))
            .collect();
        assert_eq!(flagged.len(), 3);
        for cell in flagged {
            assert_eq!(cell.metric, metric);
            assert_eq!(cell.demand, visit.demand);
            assert!(cell.states.contains(&visit.state));
            assert_eq!(cell.result.outside, [false, false, true]);
            assert_eq!(cell.result.delta()[1], 0);
        }
    }
}

#[test]
fn a9_bad_evidence_prevents_a_verdict_even_after_an_excess() {
    let mut rows = examples();
    rows[0].marks = Some([0, 2_000, 3_000]);
    let invalid = |rows: &[Sample]| assert!(screen(rows, EXAMPLE).is_none());
    invalid(&rows[1..]);
    invalid(&rows[..rows.len() - 1]);
    rows.push(rows[0]);
    invalid(&rows);
    rows.pop();
    let first = rows[1].visit;
    rows[1].visit = rows[2].visit;
    rows[2].visit = first;
    invalid(&rows);
    rows[2].visit = rows[1].visit;
    invalid(&rows);
    let mut bad = examples();
    bad[0].marks = Some([0, 2_000, 3_000]);
    bad.last_mut().unwrap().marks = None;
    invalid(&bad);
    for marks in [
        None,
        Some([5_000, 6_000, 7_000]),
        Some([10_000, 10_000, 12_000]),
        Some([10_000, 11_000, 10_999]),
        Some([10_000, 11_000, 11_000]),
    ] {
        let mut bad = examples();
        bad[1].marks = marks;
        invalid(&bad);
    }
}
