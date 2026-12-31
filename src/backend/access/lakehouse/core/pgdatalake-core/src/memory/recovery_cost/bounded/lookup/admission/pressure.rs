//! Every request uses a fresh host key. Compare admission itself, including
//! which error wins when more than one limit would stop the same request.
use super::*;
use AdmissionError::{BudgetExceeded, IdentifierExhausted, LedgerFull, StaleEpoch, WrongHolder};
use Class::{Execution, Retention};
use Holder::{Backend, Owner};

enum Step {
    Reserve(Class, u64, Result<u64, AdmissionError>),
    Resize(Limits),
    Release(u64, Holder, u64, Result<bool, AdmissionError>),
}
use Step::{Release, Reserve, Resize};

fn compare(slots: usize, target: Limits, first: u64, steps: &[Step]) {
    let (image, own) = empty(slots, first);
    let count = NonZeroUsize::new(slots).unwrap();
    let mut funding = AdmissionLedger::new(1, limits(layout(slots).unwrap().get(), 0), count);
    let mut gate = Gate::open(&image, slots, 1, target, own, &mut funding).unwrap();
    let mut ledger = AdmissionLedger::restore(1, target, count, first, []).unwrap();
    let mut next = first;
    for (i, step) in steps.iter().enumerate() {
        let key = u32::try_from(i).unwrap();
        let sample = match *step {
            Reserve(class, n, expected) => {
                let actual = ledger.reserve(1, Owner, class, sized(n));
                assert_eq!(actual.map(ReservationId::get), expected);
                if actual.is_ok() {
                    next += 1;
                }
                measure(|| assert_eq!(gate.reserve(1, Owner, class, sized(n), key), actual)).1
            }
            Resize(new) => {
                ledger.set_limits(1, new).unwrap();
                measure(|| gate.set_limits(1, new).unwrap()).1
            }
            Release(epoch, holder, value, expected) => {
                let id = ReservationId::from(value);
                let actual = ledger.acknowledge_release(epoch, holder, id);
                assert_eq!(actual, expected);
                measure(|| assert_eq!(gate.acknowledge_release(epoch, holder, id), actual)).1
            }
        };
        assert_eq!(sample.allocations, 0, "step {i}");
        assert_eq!(gate.next_id, next);
        assert_eq!(gate.records(), ledger.records());
        assert_eq!(gate.usage(), ledger.usage());
        assert_eq!(gate.debt(), ledger.debt());
    }
    assert!(funding
        .acknowledge_release(1, Owner, gate.retire())
        .unwrap());
    assert_eq!(funding.usage(), Usage::default());
}

#[test]
fn shrink_preserves_debt_and_refusals_preserve_the_frontier() {
    compare(
        3,
        limits(10, 2),
        0,
        &[
            Reserve(Retention, 8, Ok(0)),
            Reserve(Retention, 1, Err(BudgetExceeded)),
            // Total headroom remains, but the new retention ceiling is seven.
            Resize(limits(10, 3)),
            Reserve(Execution, 1, Err(BudgetExceeded)),
            Resize(limits(10, 2)),
            Reserve(Execution, 2, Ok(1)),
            Resize(limits(5, 1)),
            Release(0, Owner, 0, Err(StaleEpoch)),
            Release(1, Backend(backend(7, 9)), 0, Err(WrongHolder)),
            Release(1, Owner, 0, Ok(true)),
            Reserve(Execution, 3, Ok(2)),
            Release(1, Owner, 0, Ok(false)),
            Reserve(Execution, 1, Err(BudgetExceeded)),
        ],
    );
}

#[test]
fn slot_checks_precede_byte_checks_and_exhaustion() {
    let last = u64::MAX - 1;
    compare(
        2,
        limits(u64::MAX, 0),
        last - 1,
        &[
            Reserve(Retention, 1, Ok(last - 1)),
            Reserve(Retention, u64::MAX, Err(LedgerFull)),
            Reserve(Execution, u64::MAX, Err(BudgetExceeded)),
            Reserve(Execution, u64::MAX - 1, Ok(last)),
            Reserve(Execution, 1, Err(LedgerFull)),
            Release(1, Owner, last, Ok(true)),
            Reserve(Execution, u64::MAX, Err(BudgetExceeded)),
            Reserve(Execution, 1, Err(IdentifierExhausted)),
            Release(1, Owner, last - 1, Ok(true)),
            Reserve(Retention, 1, Err(IdentifierExhausted)),
        ],
    );
}

#[test]
fn execution_borrows_unused_bytes_and_counts_separately_for_slots() {
    // The retention ceiling counts just the retention rows.
    compare(
        2,
        limits(6, 1),
        0,
        &[
            Reserve(Execution, 5, Ok(0)),
            Reserve(Retention, 1, Ok(1)),
            Release(1, Owner, 0, Ok(true)),
            Reserve(Retention, 1, Err(LedgerFull)),
            Reserve(Execution, 5, Ok(2)),
            Release(1, Owner, 0, Ok(false)),
            Release(1, Owner, 2, Ok(true)),
            Release(1, Owner, 1, Ok(true)),
        ],
    );
}
