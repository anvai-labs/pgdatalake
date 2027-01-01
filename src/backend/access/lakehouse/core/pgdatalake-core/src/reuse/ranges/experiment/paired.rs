//! A9 paired controls. Only the ignored pilot takes clock readings.
mod bounds;
mod fixture;
mod pilot;
mod study;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peer {
    Absent,
    Resident,
    Evicted,
    Unrelated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Demand {
    Denied,
    Cold,
    Warm,
}

// The observer supplies three marks from one clock. Preserve invalid
// samples in their original pair so a fault cannot bias the comparison.
#[derive(Clone, Copy)]
struct Marks {
    submitted: u64,
    dispatched: u64,
    completed: u64,
}

impl Marks {
    fn durations(self) -> [u64; 2] {
        if self.submitted < self.dispatched && self.dispatched < self.completed {
            [
                self.dispatched - self.submitted,
                self.completed - self.submitted,
            ]
        } else {
            [0; 2]
        }
    }
}

fn compare(
    limit: usize,
    demand: Demand,
    rounds: usize,
    mut observe: impl FnMut(Peer, &mut dyn FnMut()) -> Marks,
) -> [Vec<(u64, u64)>; 2] {
    use Peer::{Absent, Evicted, Resident, Unrelated};
    assert!(rounds <= bounds::PAIRS, "at most three samples per arm");
    let mut metrics = [Vec::new(), Vec::new()];
    for round in 0..rounds {
        // Keep the two equal-load cases adjacent. Restore canonical
        // order before examining the observations.
        let mut order = [Absent, Resident, Unrelated, Evicted];
        let reverse = round % 2 == 1;
        if reverse {
            order.reverse();
        }
        let mut samples = order
            .map(|peer| fixture::run(limit, peer, demand, |call| observe(peer, call)).durations());
        if reverse {
            samples.reverse();
        }
        let invalid = samples.contains(&[0, 0]);
        let [_, a, b, _] = samples;
        for (i, pairs) in metrics.iter_mut().enumerate() {
            pairs.push(if invalid { (0, 0) } else { (a[i], b[i]) });
        }
    }
    metrics
}

#[test]
fn the_dry_run_balances_order_without_pooling_controls() {
    use Peer::{Absent, Evicted, Resident, Unrelated};
    for limit in [0, 2] {
        for demand in [Demand::Denied, Demand::Cold, Demand::Warm] {
            let mut order = Vec::new();
            let [queue, completion] = compare(limit, demand, 2, |peer, call| {
                order.push(peer);
                call();
                let start = match peer {
                    Resident => 21,
                    Unrelated => 22,
                    Absent | Evicted => 99,
                };
                Marks {
                    submitted: 10,
                    dispatched: start,
                    completed: start + 100,
                }
            });
            assert_eq!(
                order,
                [Absent, Resident, Unrelated, Evicted, Evicted, Unrelated, Resident, Absent]
            );
            assert_eq!(queue, [(11, 12); 2]);
            assert_eq!(completion, [(111, 112); 2]);
            for pairs in [queue, completion] {
                assert_eq!(bounds::screen(&pairs), bounds::Decision::Inconclusive);
            }
        }
    }
}

#[test]
fn a_bad_control_invalidates_the_whole_round() {
    for fault in [Peer::Absent, Peer::Evicted, Peer::Resident, Peer::Unrelated] {
        let metrics = compare(2, Demand::Cold, 1, |peer, call| {
            call();
            Marks {
                submitted: 10,
                dispatched: 20,
                completed: if fault == peer { 19 } else { 30 },
            }
        });
        assert_eq!(metrics, [vec![(0, 0)], vec![(0, 0)]]);
    }
}

#[test]
#[should_panic(expected = "at most three samples")]
fn the_sample_cap_precedes_any_request() {
    compare(0, Demand::Denied, 4, |_, _| panic!("unexpected request"));
}

#[test]
fn a_queue_difference_can_hide_inside_completion() {
    use bounds::{screen, Decision};
    let [queue, completion] = compare(2, Demand::Warm, 3, |peer, call| {
        call();
        Marks {
            submitted: 0,
            dispatched: if peer == Peer::Resident { 100 } else { 106 },
            completed: if peer == Peer::Resident { 1000 } else { 1006 },
        }
    });
    assert_eq!(screen(&queue), Decision::Outside);
    assert_eq!(screen(&completion), Decision::Within);
}
