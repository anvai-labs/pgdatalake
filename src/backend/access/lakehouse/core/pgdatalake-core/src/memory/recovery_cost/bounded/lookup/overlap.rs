//! Keep two populated tables in flight. Their booked data bytes and the
//! execution grants for the lookup buffers have independent receipts.
use super::*;
use crate::memory::host::tests::{plain, Host};

fn populated(slots: usize, generations: usize) -> Vec<u8> {
    let mut image = vec![0; table_bytes(slots).unwrap()];
    let mut host = Host::attach_with(
        &mut image,
        1,
        limits(3 * slots as u64, 0),
        NonZeroUsize::new(slots).unwrap(),
        plain,
        |_| Liveness::Alive,
    )
    .unwrap();
    for i in 0..slots {
        let holder = Holder::Backend(backend(77, i64::try_from(i % generations).unwrap() + 1));
        if i + 1 == slots {
            host.reserve_drain(holder, sized(3)).unwrap();
        } else {
            let (class, bytes) = if i < slots / 2 {
                (Class::Retention, 2)
            } else {
                (Class::Execution, 3)
            };
            host.reserve(holder, class, sized(bytes), u32::try_from(i).unwrap())
                .unwrap();
        }
    }
    image
}

fn sweep(
    index: &mut Lookup,
    owner: BackendGeneration,
    observation: Liveness,
    expected_probes: usize,
) {
    let mut probes = 0;
    let ((), sample) = measure(|| {
        index.reconcile(owner, |_| {
            probes += 1;
            observation
        });
    });
    assert_eq!(sample.allocations, 0);
    assert_eq!(probes, expected_probes);
}

#[test]
fn settling_rows_does_not_refund_either_lookup() {
    for slots in [8, 64, 1024] {
        let distinct = populated(slots, slots);
        let shared = populated(slots, 1);
        let cost = layout(slots).unwrap().get();
        let first = backend(99, 1);
        let second = backend(99, 2);
        let mut ledger =
            AdmissionLedger::new(1, limits(2 * cost - 1, 0), NonZeroUsize::new(3).unwrap());
        let mut a = Lookup::open(&distinct, slots, &mut ledger, Holder::Backend(first)).unwrap();
        let (denied, sample) = measure(|| {
            Lookup::open(&shared, slots, &mut ledger, Holder::Backend(second))
                .map(|mut index| index.reconcile(second, |_| panic!("unfunded probe")))
                .err()
        });
        assert_eq!(denied, Some(Failure::Budget));
        assert_eq!(sample.allocations, 0);
        assert_eq!(ledger.usage().execution, cost);

        ledger.set_limits(1, limits(2 * cost, 0)).unwrap();
        let mut b = Lookup::open(&shared, slots, &mut ledger, Holder::Backend(second)).unwrap();
        let booked = Usage {
            retention: slots as u64,
            execution: 3 * (slots as u64 / 2),
        };
        sweep(&mut a, first, Liveness::Unknown, slots);
        sweep(&mut b, second, Liveness::Unknown, 1);
        assert_eq!(a.usage, booked);
        assert_eq!(b.usage, booked);
        assert_eq!(ledger.usage().execution, 2 * cost);

        ledger.set_limits(1, limits(cost, 0)).unwrap();
        sweep(&mut a, first, Liveness::Gone, slots);
        assert_eq!(a.usage, Usage::default());
        assert_eq!(a.len(), 0);
        assert_eq!(ledger.debt().total, cost);
        let pending = a.retire();
        assert_eq!(b.usage, booked);
        assert_eq!(b.len(), slots);
        assert_eq!(ledger.usage().execution, 2 * cost);
        assert_eq!(ledger.debt().total, cost);
        assert!(ledger
            .acknowledge_release(1, Holder::Backend(first), pending)
            .unwrap());
        assert_eq!(ledger.debt(), Debt::default());

        sweep(&mut b, second, Liveness::Gone, 1);
        assert_eq!(b.usage, Usage::default());
        assert_eq!(b.len(), 0);
        assert_eq!(ledger.usage().execution, cost);
        assert!(ledger
            .acknowledge_release(1, Holder::Backend(second), b.retire())
            .unwrap());
        assert_eq!(ledger.usage(), Usage::default());
        assert_eq!(ledger.records(), 0);
    }
}
