//! Drive both implementations through the same freeze, failed
//! reconciliation and retry. The host owns the confirmation input.
use super::*;
use AdmissionError::{Recovering, StaleEpoch, UnconfirmedReservation};

fn finish(
    gate: &mut Gate,
    ledger: &mut AdmissionLedger,
    epoch: u64,
    confirmed: &[ReconciledReservation],
    expect: Result<(), AdmissionError>,
) {
    let before = gate.index.free.clone();
    let actual = ledger.finish_recovery(epoch, confirmed);
    assert_eq!(actual, expect);
    let (result, sample) = measure(|| gate.finish_recovery(epoch, confirmed));
    assert_eq!(sample.allocations, 0);
    assert_eq!(result, actual);
    assert_eq!(gate.index.free, before);
    assert_eq!(gate.recovering(), ledger.recovering());
    assert_eq!(gate.records(), ledger.records());
    assert_eq!(gate.usage(), ledger.usage());
    assert_eq!(gate.debt(), ledger.debt());
}

#[test]
fn every_backend_receipt_must_match_in_the_same_pass() {
    for slots in [8, 64, 1024] {
        let count = NonZeroUsize::new(slots).unwrap();
        let (image, own) = empty(slots, 0);
        let target = limits(slots as u64, 0);
        let mut funding = AdmissionLedger::new(1, limits(layout(slots).unwrap().get(), 0), count);
        let mut gate = Gate::open(&image, slots, 1, target, own, &mut funding).unwrap();
        let mut ledger = AdmissionLedger::new(1, target, count);
        let mut all = Vec::new();
        for i in 0..slots {
            let backend = backend(11, i64::try_from(i % 2).unwrap() + 1);
            let holder = if i == 0 {
                Holder::Owner
            } else {
                Holder::Backend(backend)
            };
            let id = ledger
                .reserve(1, holder, Class::Execution, sized(1))
                .unwrap();
            assert_eq!(
                gate.reserve(
                    1,
                    holder,
                    Class::Execution,
                    sized(1),
                    u32::try_from(i).unwrap()
                ),
                Ok(id)
            );
            if i > 0 {
                all.push(ReconciledReservation { backend, id });
            }
        }
        all.reverse();
        for epoch in [2, 2, 1, 3] {
            assert_eq!(gate.begin_recovery(epoch), ledger.begin_recovery(epoch));
        }
        assert!(gate.recovering());
        // Stale epoch wins over a freeze, which wins over a full table.
        for (epoch, error) in [(2, StaleEpoch), (3, Recovering)] {
            assert_eq!(
                ledger.reserve(epoch, Holder::Owner, Class::Execution, sized(1)),
                Err(error)
            );
            assert_eq!(
                gate.reserve(epoch, Holder::Owner, Class::Execution, sized(1), 21),
                Err(error)
            );
        }
        finish(&mut gate, &mut ledger, 2, &all, Err(StaleEpoch));
        let denied = Err(UnconfirmedReservation);
        finish(&mut gate, &mut ledger, 3, &all[1..], denied);
        finish(&mut gate, &mut ledger, 3, &all[..1], denied);
        let first = all[0];
        all[0].backend = all[1].backend;
        all.extend([all[1]; 4]);
        finish(&mut gate, &mut ledger, 3, &all, denied);
        // Releases and limit updates remain possible during a freeze.
        for epoch in [2, 3] {
            assert_eq!(
                gate.set_limits(epoch, limits(0, 0)),
                ledger.set_limits(epoch, limits(0, 0))
            );
            let who = Holder::Backend(first.backend);
            assert_eq!(
                gate.acknowledge_release(epoch, who, first.id),
                ledger.acknowledge_release(epoch, who, first.id)
            );
        }
        assert_eq!(gate.records(), slots - 1);
        finish(&mut gate, &mut ledger, 3, &all, Ok(()));
        finish(&mut gate, &mut ledger, 3, &[], Ok(()));
        assert!(!gate.recovering());
        assert_eq!(gate.debt().total, slots as u64 - 1);
        // Restore headroom and consume the released slot. A new freeze
        // must work even when the queue is empty again.
        gate.set_limits(3, target).unwrap();
        ledger.set_limits(3, target).unwrap();
        let next = ledger
            .reserve(3, Holder::Owner, Class::Execution, sized(1))
            .unwrap();
        assert_eq!(
            gate.reserve(3, Holder::Owner, Class::Execution, sized(1), 21),
            Ok(next)
        );
        gate.begin_recovery(4).unwrap();
        ledger.begin_recovery(4).unwrap();
        finish(&mut gate, &mut ledger, 4, &all, Ok(()));
        assert!(funding
            .acknowledge_release(1, Holder::Owner, gate.retire())
            .unwrap());
    }
}
