//! Proposed A9 visit order. Run the whole issued model without a clock.
use super::{empty, prepare, verify_private, Demand, PeerState};
use Demand::{Cold, Revoked, Warm};
use PeerState::{Absent, Evicted, Matching, Unrelated};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Visit {
    pub(super) attempt: usize,
    pub(super) demand: Demand,
    pub(super) state: PeerState,
}

pub(super) fn schedule() -> impl Iterator<Item = Visit> {
    let orders = [
        [Absent, Matching, Unrelated, Evicted],
        [Evicted, Unrelated, Matching, Absent],
        [Matching, Evicted, Absent, Unrelated],
    ];
    orders.into_iter().enumerate().flat_map(|(index, states)| {
        let mut demands = [Cold, Warm, Revoked];
        demands.rotate_left(index);
        demands.into_iter().flat_map(move |demand| {
            states.into_iter().map(move |state| Visit {
                attempt: index + 1,
                demand,
                state,
            })
        })
    })
}

pub(super) fn replay(visit: Visit) {
    let (mut group, outsider) = prepare(2, visit.state);
    assert_eq!(group.grant_calls, 2);
    verify_private(&mut group, &outsider, visit.demand);
    assert_eq!(group.grant_calls, 3);
    group.close_group();
    empty(&group);
}

#[test]
fn a9_plan_has_three_visits_per_arm_in_the_declared_order() {
    let mut visits = schedule();
    for (attempt, demands, order) in [
        (1, [Cold, Warm, Revoked], "AMUE"),
        (2, [Warm, Revoked, Cold], "EUMA"),
        (3, [Revoked, Cold, Warm], "MEAU"),
    ] {
        for demand in demands {
            let mut states = String::new();
            for _ in 0..4 {
                let visit = visits.next().unwrap();
                assert_eq!((visit.attempt, visit.demand), (attempt, demand));
                states.push(match visit.state {
                    Absent => 'A',
                    Matching => 'M',
                    Unrelated => 'U',
                    Evicted => 'E',
                });
            }
            assert_eq!(states, order);
        }
    }
    assert_eq!(visits.next(), None);
}

#[test]
fn a9_replay_starts_each_visit_with_fresh_owners() {
    for visit in schedule() {
        replay(visit);
    }
}
