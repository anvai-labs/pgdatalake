//! Single-client handoff to a dedicated owner thread. The control
//! messages carry no file, grant, or match information.
use super::{bounds, compare, Demand, Marks, Peer};
use std::sync::mpsc::channel;
use std::time::Duration;

const WATCHDOG: Duration = Duration::from_secs(10);

struct Sample {
    limit: usize,
    demand: Demand,
    peer: Peer,
    marks: Marks,
}

struct Cell {
    limit: usize,
    demand: Demand,
    queue: bounds::Decision,
    completion: bounds::Decision,
}

fn run(now: impl Fn() -> u64 + Sync) -> (Vec<Sample>, Vec<Cell>) {
    const REQUESTS: usize = 2 * 3 * bounds::PAIRS * 4;
    std::thread::scope(|threads| {
        let (ready, prepared) = channel();
        let (submit, requests) = channel();
        let now = &now;
        let worker = threads.spawn(move || {
            let mut samples = Vec::with_capacity(REQUESTS);
            let mut decisions = Vec::new();
            for limit in [0, 2] {
                for demand in [Demand::Denied, Demand::Cold, Demand::Warm] {
                    let [queue, completion] =
                        compare(limit, demand, bounds::PAIRS, |peer, call| {
                            ready.send(()).unwrap();
                            let submitted = requests.recv_timeout(WATCHDOG).unwrap();
                            let dispatched = now();
                            call();
                            let completed = now();
                            let marks = Marks {
                                submitted,
                                dispatched,
                                completed,
                            };
                            samples.push(Sample {
                                limit,
                                demand,
                                peer,
                                marks,
                            });
                            marks
                        });
                    decisions.push(Cell {
                        limit,
                        demand,
                        queue: bounds::screen(&queue),
                        completion: bounds::screen(&completion),
                    });
                }
            }
            (samples, decisions)
        });
        for _ in 0..REQUESTS {
            prepared.recv_timeout(WATCHDOG).unwrap();
            submit.send(now()).unwrap();
        }
        worker.join().unwrap()
    })
}

#[test]
fn a_synthetic_clock_orders_all_three_marks_across_the_handoff() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let clock = AtomicU64::new(0);
    let (samples, decisions) = run(|| clock.fetch_add(1, Ordering::SeqCst));
    assert_eq!(decisions.len(), 6);
    for cell in decisions {
        assert_eq!(cell.queue, bounds::Decision::Within);
        assert_eq!(cell.completion, bounds::Decision::Within);
    }
    assert_eq!(samples.len(), 72);
    for (index, sample) in samples.iter().enumerate() {
        assert_eq!(sample.marks.submitted, index as u64 * 3);
        assert_eq!(sample.marks.durations(), [1, 2]);
    }
}

// Run only in a reserved window on the approved optimized artifact.
#[test]
#[ignore = "manual diagnostic, requires a quiet reservation and approved bounds"]
fn reserved_visibility_pilot() {
    assert_eq!(std::env::var("PGDL_A9_PILOT").as_deref(), Ok("reserved"));
    let start = std::time::Instant::now();
    let (samples, decisions) = run(|| u64::try_from(start.elapsed().as_nanos()).unwrap());
    for row in samples {
        let m = row.marks;
        println!(
            "observation {} {:?} {:?} {} {} {}",
            row.limit, row.demand, row.peer, m.submitted, m.dispatched, m.completed
        );
    }
    for cell in decisions {
        println!(
            "screen {} {:?} {:?} {:?}",
            cell.limit, cell.demand, cell.queue, cell.completion
        );
    }
}
