//! Run each request against a real host and a separately funded shadow.
//! Only the shadow's decision falls inside the allocation probe.
use super::*;
use AdmissionError::{BudgetExceeded, LedgerFull, StaleEpoch};
use Class::{Execution, Retention};
use Holder::{Backend, Owner};
use HostError::{Ledger, ReplayMismatch};
use Request::{Drain, Ordinary};

struct Pair<'a> {
    host: Host<'a>,
    gate: Gate,
}

fn compare(slots: usize, run: impl FnOnce(&mut Pair<'_>)) {
    let (mut image, own) = empty(slots, 0);
    let count = NonZeroUsize::new(slots).unwrap();
    let target = limits(1024, 0);
    let host =
        Host::attach_with(&mut image, 1, target, count, plain, |_| Liveness::Unknown).unwrap();
    let mut funding = AdmissionLedger::new(1, limits(layout(slots).unwrap().get(), 0), count);
    let gate = Gate::open(host.bytes, slots, 1, target, own, &mut funding).unwrap();
    let mut pair = Pair { host, gate };
    run(&mut pair);
    assert!(funding
        .acknowledge_release(1, Owner, pair.gate.retire())
        .unwrap());
    assert_eq!(funding.usage(), Usage::default());
}

impl Pair<'_> {
    fn ask(
        &mut self,
        epoch: u64,
        holder: Holder,
        n: u64,
        request: Request,
    ) -> Result<u64, HostError> {
        let bytes = sized(n);
        let actual = match request {
            Ordinary(class, key) => {
                let answer = self.host.reserve_at_epoch(epoch, holder, class, bytes, key);
                // Retrying the same request without an intervening change
                // has the same decision, independent of refusal counters.
                assert_eq!(
                    self.host.reserve_retried(epoch, holder, class, bytes, key),
                    answer
                );
                answer
            }
            Drain => self.host.reserve_drain_at_epoch(epoch, holder, bytes),
        };
        let (shadow, sample) = measure(|| self.gate.route(epoch, holder, bytes, request));
        assert_eq!(sample.allocations, 0, "{request:?}");
        assert_eq!(shadow, actual, "{request:?}");
        assert_eq!(self.gate.next_id, u64_at(self.host.bytes, O_NEXT_ID));
        assert_eq!(self.gate.records(), self.host.records());
        assert_eq!(self.gate.usage(), self.host.usage());
        assert_eq!(self.gate.debt(), self.host.debt());
        if let Ok(id) = &actual {
            let row = self.gate.index.get(*id).unwrap();
            assert_eq!(
                Some((row.holder, row.class, row.bytes)),
                self.host.reservation(*id)
            );
        }
        actual.map(ReservationId::get)
    }
}

#[test]
fn replay_precedes_debt_but_never_epoch_or_shape() {
    compare(8, |p| {
        let old = Backend(backend(7, 100));
        let new = Backend(backend(7, 101));
        let request = Ordinary(Retention, 5);
        assert_eq!(p.ask(1, old, 4, request), Ok(0));
        assert_eq!(p.ask(1, new, 4, request), Ok(1));
        assert_eq!(p.ask(1, old, 2, Drain), Ok(2));
        assert_eq!(p.ask(1, new, 2, Drain), Ok(3));
        let target = limits(8, 0);
        p.host.set_limits(target).unwrap();
        p.gate.set_limits(1, target).unwrap();
        assert_eq!(p.ask(0, old, 4, request), Err(Ledger(StaleEpoch)));
        assert_eq!(p.ask(0, new, 3, Drain), Err(Ledger(StaleEpoch)));
        assert_eq!(p.ask(1, old, 3, request), Err(ReplayMismatch));
        assert_eq!(
            p.ask(1, old, 4, Ordinary(Execution, 5)),
            Err(ReplayMismatch)
        );
        assert_eq!(p.ask(1, new, 3, Drain), Err(ReplayMismatch));
        assert_eq!(p.ask(1, old, 4, request), Ok(0));
        assert_eq!(p.ask(1, new, 2, Drain), Ok(3));
        assert_eq!(p.ask(1, Owner, 1, Drain), Err(Ledger(BudgetExceeded)));
        let id = ReservationId::from(0);
        assert_eq!(p.host.release(old, id), Ok(true));
        assert_eq!(p.gate.acknowledge_release(1, old, id), Ok(true));
        assert_eq!(p.ask(1, old, 4, request), Err(Ledger(BudgetExceeded)));
        let target = limits(12, 0);
        p.host.set_limits(target).unwrap();
        p.gate.set_limits(1, target).unwrap();
        assert_eq!(p.ask(1, old, 4, request), Ok(4));
        assert_eq!(p.ask(1, new, 4, request), Ok(1));
    });
}

#[test]
fn host_counts_all_rows_before_the_execution_and_drain_reserves() {
    // Hand-picked boundaries test tiny tables, the second execution slot
    // at 32 rows and the cap of 32 execution slots at the largest table.
    for (slots, ceiling) in [(1, 0), (2, 0), (3, 1), (31, 29), (32, 29), (1024, 991)] {
        compare(slots, |p| {
            let end = u32::try_from(slots - 1).unwrap();
            for key in 0..end {
                if key == ceiling {
                    assert_eq!(
                        p.ask(1, Owner, 1, Ordinary(Retention, key)),
                        Err(Ledger(LedgerFull))
                    );
                }
                let class = if key == 0 || key >= ceiling {
                    Execution
                } else {
                    Retention
                };
                assert_eq!(p.ask(1, Owner, 1, Ordinary(class, key)), Ok(u64::from(key)));
            }
            for class in [Retention, Execution] {
                assert_eq!(
                    p.ask(1, Owner, 1, Ordinary(class, end)),
                    Err(Ledger(LedgerFull))
                );
            }
            assert!(p.host.drain_free());
            assert_eq!(p.ask(1, Owner, 1, Drain), Ok(u64::from(end)));
            assert!(!p.host.drain_free());
            assert_eq!(p.ask(1, Owner, 1, Drain), Ok(u64::from(end)));
            assert_eq!(p.ask(1, Owner, 2, Drain), Err(ReplayMismatch));
            assert_eq!(
                p.ask(1, Backend(backend(12, 1)), 1, Drain),
                Err(Ledger(LedgerFull))
            );
            if end > 0 {
                assert_eq!(p.ask(1, Owner, 1, Ordinary(Execution, 0)), Ok(0));
            }
        });
    }
}

#[test]
fn an_ordinary_request_using_the_drain_key_aliases_the_host_drain() {
    // Characterize the host's reserved-key collision. An equal size is
    // enough for the drain to return a retention ID, never fresh credit.
    compare(4, |p| {
        let holder = Backend(backend(7, 100));
        assert_eq!(p.ask(1, holder, 4, Ordinary(Retention, DRAIN_KEY)), Ok(0));
        assert_eq!(p.ask(1, holder, 4, Drain), Ok(0));
        assert_eq!(
            p.ask(1, holder, 4, Ordinary(Execution, DRAIN_KEY)),
            Err(ReplayMismatch)
        );
        assert_eq!(
            p.gate.usage(),
            Usage {
                retention: 4,
                execution: 0
            }
        );
    });
}
