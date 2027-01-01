//! Exact operation traces, with no stored observer or clock in the owner.
use super::{drain, request_with, setup, Binding, Demand, Error, Operation, Peer, DATA, READER};

#[test]
fn cold_requests_report_candidate_and_body_events_in_order() {
    for limit in [0, 2] {
        for peer in [Peer::Absent, Peer::Evicted, Peer::Resident, Peer::Unrelated] {
            let mut owner = setup(limit, peer, Demand::Cold);
            let mut trace = Vec::new();
            let (cold, bytes) = request_with(&mut owner, |event| {
                trace.push(event);
            })
            .unwrap();
            assert!(cold);
            assert_eq!(bytes, DATA);
            let mut expected = vec![Operation::CandidateProbe];
            if peer == Peer::Resident {
                expected.push(Operation::BodyComparison);
                if limit == 2 {
                    expected.push(Operation::BodySwap);
                }
            }
            assert_eq!(trace, expected, "limit {limit}, peer {peer:?}");
            drain(owner);
        }
    }
}

#[test]
fn denied_and_warm_requests_report_no_candidate_or_body_events() {
    for limit in [0, 2] {
        for peer in [Peer::Absent, Peer::Evicted, Peer::Resident, Peer::Unrelated] {
            for demand in [Demand::Denied, Demand::Warm] {
                let mut owner = setup(limit, peer, demand);
                let mut trace = Vec::new();
                let result = request_with(&mut owner, |event| {
                    trace.push(event);
                });
                if demand == Demand::Denied {
                    assert_eq!(result, Err(Error::Denied));
                } else {
                    let (cold, bytes) = result.unwrap();
                    assert!(!cold);
                    assert_eq!(bytes, DATA);
                }
                assert_eq!(trace, Vec::new(), "limit {limit}, {peer:?}, {demand:?}");
                drain(owner);
            }
        }
    }
}

#[test]
fn a_contradiction_reports_comparison_but_never_a_swap() {
    for limit in [0, 2] {
        for peer in [Peer::Resident, Peer::Unrelated] {
            let mut owner = setup(limit, peer, Demand::Cold);
            let mut trace = Vec::new();
            let pending = owner
                .stage_observed(READER, &Binding::approved(), 0, b"abcX", |event| {
                    trace.push(event);
                })
                .unwrap();
            let result = owner.commit(pending.compare_observed(|event| {
                trace.push(event);
            }));
            let mut expected = vec![Operation::CandidateProbe];
            if peer == Peer::Resident {
                expected.push(Operation::BodyComparison);
                assert_eq!(result, Err(Error::Conflict));
            } else {
                result.unwrap();
            }
            assert_eq!(trace, expected, "limit {limit}, peer {peer:?}");
            drain(owner);
        }
    }
}
