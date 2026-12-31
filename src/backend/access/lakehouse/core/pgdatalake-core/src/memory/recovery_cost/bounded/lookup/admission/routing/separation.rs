//! Replay with distinct ordinary and drain keys, including rows written
//! before the ordinary key restriction. The real host supplies the image.
use super::*;
use Class::{Execution, Retention};
use HostError::{Ledger, ReplayMismatch};
use Request::{Drain, Ordinary};

fn reopen(host: &Host<'_>, run: impl FnOnce(&mut Separated)) {
    let cost = layout(8).unwrap().get();
    let mut funding = AdmissionLedger::new(1, limits(cost, 0), NonZeroUsize::MIN);
    let gate = Gate::open(
        host.bytes,
        8,
        2,
        limits(8, 0),
        host.owner_generation,
        &mut funding,
    )
    .unwrap();
    let mut separated = Separated::new(gate);
    run(&mut separated);
    assert!(funding
        .acknowledge_release(1, Holder::Owner, separated.gate.retire())
        .unwrap());
    assert_eq!(funding.usage(), Usage::default());
}

fn ask(
    separated: &mut Separated,
    epoch: u64,
    holder: Holder,
    bytes: u64,
    request: Request,
) -> Result<ReservationId, HostError> {
    let state = |gate: &Gate| {
        (
            gate.next_id,
            gate.usage(),
            gate.records(),
            gate.index.free.front().copied(),
        )
    };
    let before = state(&separated.gate);
    let (result, sample) = measure(|| separated.route(epoch, holder, sized(bytes), request));
    assert_eq!(sample.allocations, 0);
    let fresh = result.as_ref().is_ok_and(|id| id.get() == before.0);
    if !fresh {
        assert_eq!(state(&separated.gate), before);
    }
    result
}

#[test]
fn ordinary_requests_cannot_claim_or_replay_the_drain_key() {
    for class in [Retention, Execution] {
        let mut image = table();
        let host = attach(&mut image, 1);
        reopen(&host, |g| {
            let h = Holder::Owner;
            let invalid = Ordinary(class, DRAIN_KEY);
            assert_eq!(
                ask(g, 1, h, 4, invalid),
                Err(Ledger(AdmissionError::StaleEpoch))
            );
            assert_eq!(ask(g, 2, h, 4, invalid), Err(ReplayMismatch));
            let last = Ordinary(class, DRAIN_KEY - 1);
            let ordinary = ask(g, 2, h, 4, last).unwrap();
            let drain = ask(g, 2, h, 4, Drain).unwrap();
            assert_ne!(ordinary, drain);
            g.gate.set_limits(2, limits(1, 0)).unwrap();
            assert_eq!(ask(g, 2, h, 4, invalid), Err(ReplayMismatch));
            assert_eq!(ask(g, 2, h, 4, last), Ok(ordinary));
            assert_eq!(ask(g, 2, h, 4, Drain), Ok(drain));
            assert_eq!(ask(g, 2, h, 3, Drain), Err(ReplayMismatch));
            assert_eq!(g.gate.debt().total, 7);
        });
    }
}

#[test]
fn drain_cannot_adopt_a_recovered_retention_charge() {
    let mut image = table();
    let mut host = attach(&mut image, 1);
    let old = Holder::Backend(backend(7, 100));
    let new = Holder::Backend(backend(7, 101));
    let id = host.reserve(old, Retention, sized(4), DRAIN_KEY).unwrap();
    reopen(&host, |g| {
        assert_eq!(ask(g, 2, old, 4, Drain), Err(ReplayMismatch));
        assert_eq!(
            ask(g, 2, old, 4, Ordinary(Retention, DRAIN_KEY)),
            Err(ReplayMismatch)
        );
        let peer = ask(g, 2, new, 4, Drain).unwrap();
        assert_ne!(peer, id);
        assert_eq!(
            g.gate.usage(),
            Usage {
                retention: 4,
                execution: 4
            }
        );
        assert_eq!(g.gate.acknowledge_release(2, old, id), Ok(true));
        let fresh = ask(g, 2, old, 4, Drain).unwrap();
        assert_ne!(fresh, id);
        assert_eq!(
            g.gate.usage(),
            Usage {
                retention: 0,
                execution: 8
            }
        );
        assert_eq!(ask(g, 2, new, 4, Drain), Ok(peer));
    });
}

#[test]
fn ambiguous_execution_rows_require_settlement_even_for_a_real_drain() {
    let holder = Holder::Backend(backend(7, 100));
    for ordinary in [true, false] {
        let mut image = table();
        let mut host = attach(&mut image, 1);
        let retained = host
            .reserve(holder, Retention, sized(4), DRAIN_KEY - 1)
            .unwrap();
        let id = if ordinary {
            host.reserve(holder, Execution, sized(4), DRAIN_KEY)
        } else {
            host.reserve_drain(holder, sized(4))
        }
        .unwrap();
        reopen(&host, |g| {
            assert_eq!(ask(g, 2, holder, 4, Drain), Err(ReplayMismatch));
            assert_eq!(
                ask(g, 2, holder, 4, Ordinary(Retention, DRAIN_KEY - 1)),
                Ok(retained)
            );
            assert_eq!(
                ask(g, 2, holder, 4, Ordinary(Execution, DRAIN_KEY)),
                Err(ReplayMismatch)
            );
            assert_eq!(g.gate.usage().execution, 4);
            assert_eq!(g.gate.acknowledge_release(2, holder, id), Ok(true));
            let fresh = ask(g, 2, holder, 4, Drain).unwrap();
            assert_ne!(fresh, id);
            assert_eq!(ask(g, 2, holder, 4, Drain), Ok(fresh));
            assert_eq!(g.gate.usage().execution, 4);
        });
    }
}

#[path = "separation/interrupted.rs"]
mod interrupted;
