use super::*;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

const EPOCH: u64 = 3;

fn bytes(amount: u64) -> NonZeroU64 {
    NonZeroU64::new(amount).unwrap()
}

fn backend(pid: u32, started_at: i64) -> BackendGeneration {
    BackendGeneration {
        pid: NonZeroU32::new(pid).unwrap(),
        started_at,
    }
}

fn ledger() -> AdmissionLedger {
    AdmissionLedger::new(
        EPOCH,
        Limits::new(100, 20).unwrap(),
        NonZeroUsize::new(16).unwrap(),
    )
}

#[test]
fn retention_leaves_the_execution_reserve_available() {
    let mut ledger = ledger();
    let reader = Holder::Backend(backend(12, 1));
    ledger
        .reserve(EPOCH, Holder::Owner, Class::Retention, bytes(80))
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, reader, Class::Retention, bytes(1)),
        Err(AdmissionError::BudgetExceeded)
    );
    ledger
        .reserve(EPOCH, reader, Class::Execution, bytes(20))
        .unwrap();
    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 80,
            execution: 20
        }
    );
    assert_eq!(
        ledger.reserve(EPOCH, reader, Class::Execution, bytes(1)),
        Err(AdmissionError::BudgetExceeded)
    );
}

#[test]
fn retention_cannot_consume_the_last_slot_for_execution() {
    let mut ledger = AdmissionLedger::new(
        EPOCH,
        Limits::new(100, 20).unwrap(),
        NonZeroUsize::new(2).unwrap(),
    );
    ledger
        .reserve(EPOCH, Holder::Owner, Class::Retention, bytes(1))
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, Holder::Owner, Class::Retention, bytes(1)),
        Err(AdmissionError::LedgerFull)
    );
    ledger
        .reserve(EPOCH, Holder::Owner, Class::Execution, bytes(20))
        .unwrap();
}

#[test]
fn execution_can_borrow_unspent_retention_and_each_copy_needs_credit() {
    let mut ledger = ledger();
    let reader = Holder::Backend(backend(12, 1));
    let source = ledger
        .reserve(EPOCH, Holder::Owner, Class::Retention, bytes(60))
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, reader, Class::Execution, bytes(60)),
        Err(AdmissionError::BudgetExceeded)
    );
    let copy = ledger
        .reserve(EPOCH, reader, Class::Execution, bytes(40))
        .unwrap();
    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 60,
            execution: 40
        }
    );
    assert!(ledger.acknowledge_release(EPOCH, reader, copy).unwrap());
    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 60,
            execution: 0
        }
    );
    assert!(ledger
        .acknowledge_release(EPOCH, Holder::Owner, source)
        .unwrap());
    assert_eq!(ledger.usage(), Usage::default());
}

#[test]
fn stale_and_wrong_holder_release_receipts_leave_current_credit_in_place() {
    let mut ledger = ledger();
    let reader = Holder::Backend(backend(12, 1));
    let peer = Holder::Backend(backend(13, 1));
    let old = ledger
        .reserve(EPOCH, reader, Class::Retention, bytes(30))
        .unwrap();
    assert_eq!(
        ledger.acknowledge_release(EPOCH, peer, old),
        Err(AdmissionError::WrongHolder)
    );
    assert!(ledger.acknowledge_release(EPOCH, reader, old).unwrap());
    let new = ledger
        .reserve(EPOCH, reader, Class::Retention, bytes(30))
        .unwrap();
    assert_ne!(old, new);
    assert!(!ledger.acknowledge_release(EPOCH, reader, old).unwrap());
    assert_eq!(ledger.usage().retention, 30);
}

#[test]
fn confirmed_exit_matches_the_exact_backend_generation() {
    let mut ledger = ledger();
    let before = backend(12, 1);
    let after = backend(12, 2);
    ledger
        .reserve(EPOCH, Holder::Backend(before), Class::Retention, bytes(25))
        .unwrap();
    ledger
        .reserve(EPOCH, Holder::Backend(after), Class::Execution, bytes(35))
        .unwrap();
    assert_eq!(
        ledger.confirm_exit(EPOCH, backend(12, 9)).unwrap(),
        Usage::default()
    );
    assert_eq!(
        ledger.confirm_exit(EPOCH, before).unwrap(),
        Usage {
            retention: 25,
            execution: 0
        }
    );
    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 0,
            execution: 35
        }
    );
}

#[test]
fn restart_freezes_new_reservations_and_preserves_each_existing_grant() {
    let mut ledger = ledger();
    let reader = backend(12, 1);
    let old = ledger
        .reserve(EPOCH, Holder::Backend(reader), Class::Retention, bytes(60))
        .unwrap();
    let owner = ledger
        .reserve(EPOCH, Holder::Owner, Class::Execution, bytes(35))
        .unwrap();
    ledger.begin_recovery(EPOCH + 1).unwrap();
    assert_eq!(
        ledger.acknowledge_release(EPOCH, Holder::Backend(reader), old),
        Err(AdmissionError::StaleEpoch)
    );
    assert_eq!(
        ledger.reserve(EPOCH + 1, Holder::Owner, Class::Execution, bytes(1)),
        Err(AdmissionError::Recovering)
    );
    assert_eq!(
        ledger.finish_recovery(EPOCH + 1, &[]),
        Err(AdmissionError::UnconfirmedReservation)
    );
    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 60,
            execution: 35
        }
    );
    assert_eq!(
        ledger.finish_recovery(
            EPOCH + 1,
            &[ReconciledReservation {
                backend: backend(12, 2),
                id: old
            }]
        ),
        Err(AdmissionError::UnconfirmedReservation)
    );
    assert_eq!(
        ledger.finish_recovery(
            EPOCH + 1,
            &[ReconciledReservation {
                backend: reader,
                id: owner
            }]
        ),
        Err(AdmissionError::UnconfirmedReservation)
    );
    ledger
        .finish_recovery(
            EPOCH + 1,
            &[ReconciledReservation {
                backend: reader,
                id: old,
            }],
        )
        .unwrap();
    ledger
        .finish_recovery(
            EPOCH + 1,
            &[ReconciledReservation {
                backend: reader,
                id: old,
            }],
        )
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, Holder::Owner, Class::Execution, bytes(1)),
        Err(AdmissionError::StaleEpoch)
    );
    let new = ledger
        .reserve(EPOCH + 1, Holder::Owner, Class::Execution, bytes(5))
        .unwrap();
    assert!(new != old && new != owner);

    assert_eq!(
        ledger.usage(),
        Usage {
            retention: 60,
            execution: 40
        }
    );
    assert!(ledger
        .acknowledge_release(EPOCH + 1, Holder::Backend(reader), old)
        .unwrap());
    assert!(ledger
        .acknowledge_release(EPOCH + 1, Holder::Owner, owner)
        .unwrap());
    assert!(ledger
        .acknowledge_release(EPOCH + 1, Holder::Owner, new)
        .unwrap());
    assert_eq!(ledger.usage(), Usage::default());
}

#[test]
fn a_shrink_exposes_debt_and_preserves_credit_until_acknowledged() {
    let mut ledger = ledger();
    let source = ledger
        .reserve(EPOCH, Holder::Owner, Class::Retention, bytes(60))
        .unwrap();
    let reader = Holder::Backend(backend(12, 1));
    ledger
        .reserve(EPOCH, reader, Class::Execution, bytes(30))
        .unwrap();
    ledger
        .set_limits(EPOCH, Limits::new(70, 20).unwrap())
        .unwrap();
    assert_eq!(
        ledger.debt(),
        Debt {
            total: 20,
            retention: 10
        }
    );
    assert_eq!(
        ledger.reserve(EPOCH, reader, Class::Execution, bytes(1)),
        Err(AdmissionError::BudgetExceeded)
    );
    ledger
        .acknowledge_release(EPOCH, Holder::Owner, source)
        .unwrap();
    assert_eq!(ledger.debt(), Debt::default());
    ledger
        .reserve(EPOCH, reader, Class::Execution, bytes(40))
        .unwrap();
}

#[test]
fn capacity_and_u64_limits_leave_the_ledger_unchanged_on_failure() {
    assert!(Limits::new(20, 21).is_none());
    let slots = NonZeroUsize::new(2).unwrap();
    let mut ledger = AdmissionLedger::new(EPOCH, Limits::new(u64::MAX, 0).unwrap(), slots);
    let first = ledger
        .reserve(EPOCH, Holder::Owner, Class::Execution, bytes(u64::MAX - 1))
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, Holder::Owner, Class::Execution, bytes(2)),
        Err(AdmissionError::BudgetExceeded)
    );
    let second = ledger
        .reserve(EPOCH, Holder::Owner, Class::Execution, bytes(1))
        .unwrap();
    assert_eq!(
        ledger.reserve(EPOCH, Holder::Owner, Class::Retention, bytes(1)),
        Err(AdmissionError::LedgerFull)
    );
    assert!(ledger
        .acknowledge_release(EPOCH, Holder::Owner, first)
        .unwrap());
    assert!(ledger
        .acknowledge_release(EPOCH, Holder::Owner, second)
        .unwrap());
    assert_eq!(ledger.usage(), Usage::default());
}

#[test]
fn exhausted_identifiers_and_stale_epochs_leave_accounting_unchanged() {
    let mut ledger = ledger();
    let reader = backend(12, 1);
    ledger.begin_recovery(EPOCH + 1).unwrap();
    assert_eq!(
        ledger.begin_recovery(EPOCH + 1),
        Err(AdmissionError::StaleEpoch)
    );
    assert_eq!(
        ledger.confirm_exit(EPOCH, reader),
        Err(AdmissionError::StaleEpoch)
    );
    assert_eq!(
        ledger.set_limits(EPOCH, Limits::new(0, 0).unwrap()),
        Err(AdmissionError::StaleEpoch)
    );
    assert_eq!(
        ledger.finish_recovery(EPOCH, &[]),
        Err(AdmissionError::StaleEpoch)
    );
    ledger.finish_recovery(EPOCH + 1, &[]).unwrap();
    ledger.next_id = u64::MAX;
    assert_eq!(
        ledger.reserve(EPOCH + 1, Holder::Owner, Class::Retention, bytes(1)),
        Err(AdmissionError::IdentifierExhausted)
    );
    assert_eq!(ledger.usage(), Usage::default());
    assert!(ledger.reservations.is_empty());
}

#[test]
fn funding_matches_the_sum_of_outstanding_reservations_through_reloads() {
    let mut ledger = ledger();
    let mut live = Vec::new();
    let mut seed = 365_u64;
    let owner = Holder::Owner;
    let reader = Holder::Backend(backend(42, 1));

    for _ in 0..5000 {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let selector = seed >> 32;
        match selector % 5 {
            0 => {
                let total = 50 + (selector % 100);
                ledger
                    .set_limits(EPOCH, Limits::new(total, 20).unwrap())
                    .unwrap();
            }
            1 => {
                if let Some((id, holder, _, _)) = live.pop() {
                    assert!(ledger.acknowledge_release(EPOCH, holder, id).unwrap());
                }
            }
            2 => {
                ledger.confirm_exit(EPOCH, backend(42, 1)).unwrap();
                live.retain(|&(_, holder, _, _)| holder != reader);
            }
            _ => {
                let class = if selector.is_multiple_of(2) {
                    Class::Retention
                } else {
                    Class::Execution
                };
                let holder = if selector.is_multiple_of(3) {
                    owner
                } else {
                    reader
                };
                let amount = 1 + (selector % 50);
                let usage = ledger.usage();
                if let Ok(id) = ledger.reserve(EPOCH, holder, class, bytes(amount)) {
                    live.push((id, holder, class, amount));
                    assert_eq!(ledger.debt(), Debt::default());
                } else {
                    assert_eq!(ledger.usage(), usage);
                }
            }
        }

        let usage = live
            .iter()
            .fold(Usage::default(), |mut usage, &(_, _, class, amount)| {
                *usage.class_mut(class) += amount;
                usage
            });
        assert_eq!(ledger.usage(), usage);
        assert_eq!(ledger.reservations.len(), live.len());
        let retained = live
            .iter()
            .filter(|&&(_, _, class, _)| class == Class::Retention)
            .count();
        assert_eq!(ledger.retention_slots, retained);
        assert!(retained < ledger.slots.get());
    }
}

#[test]
fn restore_rebuilds_the_booked_reservations_and_continues_identifiers() {
    let mut ledger = ledger();
    let first = ledger
        .reserve(EPOCH, Holder::Owner, Class::Execution, bytes(10))
        .unwrap();
    let second = ledger
        .reserve(
            EPOCH,
            Holder::Backend(backend(42, 1)),
            Class::Retention,
            bytes(30),
        )
        .unwrap();
    let third = ledger
        .reserve(
            EPOCH,
            Holder::Backend(backend(42, 1)),
            Class::Retention,
            bytes(30),
        )
        .unwrap();
    assert!(ledger
        .acknowledge_release(EPOCH, Holder::Backend(backend(42, 1)), second)
        .unwrap());
    let booked = [
        (first, Holder::Owner, Class::Execution, bytes(10)),
        (
            third,
            Holder::Backend(backend(42, 1)),
            Class::Retention,
            bytes(30),
        ),
    ];
    // The next owner rebuilds the ledger from what the table committed, under
    // the table's epoch, then adopts its own.
    let mut restored = AdmissionLedger::restore(
        EPOCH,
        Limits::new(100, 20).unwrap(),
        NonZeroUsize::new(16).unwrap(),
        third.get() + 1,
        booked,
    )
    .unwrap();
    assert_eq!(restored.usage(), ledger.usage());
    assert_eq!(restored.records(), 2);
    assert_eq!(
        restored.next_id,
        third.get() + 1,
        "identifiers never repeat"
    );
    assert!(!restored.recovering());
    restored.begin_recovery(EPOCH + 1).unwrap();
    assert!(restored.recovering());
    // Grants stay frozen until each booked backend reservation is confirmed.
    assert!(matches!(
        restored.reserve(EPOCH + 1, Holder::Owner, Class::Execution, bytes(5)),
        Err(AdmissionError::Recovering)
    ));
    restored
        .finish_recovery(
            EPOCH + 1,
            &[ReconciledReservation {
                backend: backend(42, 1),
                id: third,
            }],
        )
        .unwrap();
    let next = restored
        .reserve(EPOCH + 1, Holder::Owner, Class::Execution, bytes(5))
        .unwrap();
    assert_eq!(next.get(), third.get() + 1);
    assert_eq!(restored.usage().execution, 15);
}

#[test]
fn restore_rejects_an_inconsistent_book() {
    let slots = NonZeroUsize::new(4).unwrap();
    let limits = Limits::new(100, 20).unwrap();
    let book = |next_id, entries: Vec<(u64, Holder, Class)>| {
        AdmissionLedger::restore(
            EPOCH,
            limits,
            slots,
            next_id,
            entries
                .into_iter()
                .map(|(id, holder, class)| (ReservationId::from(id), holder, class, bytes(1))),
        )
    };
    // An identifier the table never issued, a duplicate, and a retention
    // book that leaves no record for execution are all unreadable.
    assert!(matches!(
        book(7, vec![(7, Holder::Owner, Class::Execution)]),
        Err(AdmissionError::Inconsistent)
    ));
    assert!(matches!(
        book(
            8,
            vec![
                (1, Holder::Owner, Class::Execution),
                (1, Holder::Owner, Class::Execution)
            ]
        ),
        Err(AdmissionError::Inconsistent)
    ));
    // (Three retention records in four slots leave one for execution: legal.)
    assert!(matches!(
        book(
            8,
            vec![
                (1, Holder::Owner, Class::Retention),
                (2, Holder::Owner, Class::Retention),
                (3, Holder::Owner, Class::Retention),
                (4, Holder::Owner, Class::Retention)
            ]
        ),
        Err(AdmissionError::Inconsistent)
    ));
    // Four execution reservations fill four records: a consistent book.
    assert_eq!(
        book(
            8,
            vec![
                (0, Holder::Owner, Class::Execution),
                (1, Holder::Owner, Class::Execution),
                (2, Holder::Owner, Class::Execution),
                (3, Holder::Owner, Class::Execution)
            ]
        )
        .unwrap()
        .records(),
        4
    );
    assert_eq!(
        book(0, vec![]).unwrap().records(),
        0,
        "an empty table restores as an empty ledger"
    );
}
