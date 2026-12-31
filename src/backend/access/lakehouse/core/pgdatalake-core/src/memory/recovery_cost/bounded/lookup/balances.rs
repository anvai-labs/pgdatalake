//! Compare heap requests for the reservation book alone. The table
//! and the image's row storage already exist at this boundary.
use super::*;

#[test]
fn restored_balances_need_no_second_book() {
    let mut image = table();
    let mut host = attach(&mut image, 1);
    for i in 0..6 {
        host.reserve(Holder::Owner, Class::Retention, sized(3), i)
            .unwrap();
    }
    let mut ledger = AdmissionLedger::new(1, limits(4096, 0), NonZeroUsize::new(1).unwrap());
    let index = Lookup::open(&host.checkpoint(), 8, &mut ledger, Holder::Owner).unwrap();
    let (book, sample) = measure(|| {
        AdmissionLedger::restore(
            1,
            host.limits(),
            NonZeroUsize::new(8).unwrap(),
            6,
            index.by_id.iter().map(|&slot| {
                let r = index.rows[slot];
                (ReservationId::from(r.id), r.holder, r.class, sized(r.bytes))
            }),
        )
        .unwrap()
    });
    assert_eq!(book.usage(), host.usage());
    assert!(sample.allocations > 0);
    let ((), candidate) = measure(|| {
        assert_eq!(index.usage, book.usage());
        assert_eq!(index.retention_slots, 6);
        assert_eq!(index.debt(host.limits()), book.debt());
    });
    assert_eq!(candidate.allocations, 0);
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, index.retire())
        .unwrap());
}

#[test]
fn refused_charges_leave_both_balances_and_the_drain_intact() {
    let mut image = table();
    let mut host = attach(&mut image, 1);
    let id = host
        .reserve(Holder::Owner, Class::Retention, sized(1), 0)
        .unwrap();
    let row = host.by_id[&id];
    let mut ledger = AdmissionLedger::new(
        1,
        limits(layout(8).unwrap().get(), 0),
        NonZeroUsize::new(1).unwrap(),
    );
    let mut index = Lookup::open(&host.checkpoint(), 8, &mut ledger, Holder::Owner).unwrap();
    let ((), sample) = measure(|| {
        for slot in 1..8 {
            let next = Record {
                slot,
                id: row.id + slot as u64,
                key: u32::try_from(slot).unwrap(),
                ..row
            };
            for bytes in [0, u64::MAX] {
                assert_eq!(
                    index.insert(Record {
                        class: Class::Execution,
                        bytes,
                        ..next
                    }),
                    Err(Failure::Records)
                );
            }
            assert_eq!(index.free.front(), Some(&slot));
            assert_eq!(
                index.usage,
                Usage {
                    retention: slot as u64,
                    execution: 0
                }
            );
            assert_eq!(index.retention_slots, slot);
            if slot == 7 {
                assert_eq!(index.insert(next), Err(Failure::Records));
                index
                    .insert(Record {
                        class: Class::Execution,
                        bytes: u64::MAX - 7,
                        ..next
                    })
                    .unwrap();
            } else {
                index.insert(next).unwrap();
            }
        }
        assert_eq!(index.len(), 8);
        assert_eq!(index.retention_slots, 7);
        assert_eq!(
            index.debt(limits(6, 2)),
            Debt {
                total: u64::MAX - 6,
                retention: 3
            }
        );
    });
    assert_eq!(sample.allocations, 0);
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, index.retire())
        .unwrap());
}
