//! Compare repeated in-memory sweeps with the real host's epoch changes.
use super::*;
use crate::memory::host::tests::{plain, Host};

type Observation = (BackendGeneration, Liveness);

fn observe(trace: &mut &[Observation], generation: BackendGeneration) -> Liveness {
    let (&(expected, result), rest) = trace.split_first().expect("unexpected probe");
    assert_eq!(generation, expected);
    *trace = rest;
    result
}

fn compare(index: &Lookup, host: &Host<'_>, original: &[Record]) {
    assert_eq!(index.usage, host.usage());
    assert_eq!(index.debt(host.limits()), host.debt());
    assert_eq!(index.len(), host.records());
    assert_eq!(index.by_key.len(), host.by_key.len());
    for &row in original {
        let id = ReservationId::from(row.id);
        let (holder, generation, request) = key(row);
        let expected = host.by_key.get(&(holder, generation, request)).copied();
        assert_eq!(index.find(holder, generation, request), expected);
        assert_eq!(
            index.get(id).map(|r| r.slot),
            host.by_id.get(&id).map(|r| r.slot)
        );
    }
    // The host releases groups in hash iteration order. Preserve multiplicity.
    let mut actual: Vec<_> = index.free.iter().copied().collect();
    let mut expected: Vec<_> = host.free.iter().copied().collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn mixed_generations_match_host_takeover_without_scratch_allocations() {
    use Liveness::{Alive, Gone, Unknown};
    let slots = NonZeroUsize::new(16).unwrap();
    let mut image = vec![0; table_bytes(slots.get()).unwrap()];
    let mut previous =
        Host::attach_with(&mut image, 1, limits(100, 0), slots, plain, |_| Alive).unwrap();
    let own = previous.owner_generation;
    let [old, shared, waiting, live] = [-4, -3, -2, -1].map(|start| backend(71, start));
    // Seed grants from two earlier owners while keeping the current header.
    // Reuse the same request keys across owners and both holder roles.
    for (holder, generation) in [
        (Holder::Owner, shared),
        (Holder::Backend(live), live),
        (Holder::Owner, old),
        (Holder::Backend(waiting), waiting),
        (Holder::Backend(shared), shared),
        (Holder::Owner, own),
    ] {
        if holder == Holder::Owner {
            previous.owner_generation = generation;
        }
        previous
            .reserve(holder, Class::Retention, sized(5), 1)
            .unwrap();
        previous
            .reserve(holder, Class::Execution, sized(3), 2)
            .unwrap();
    }
    let original: Vec<_> = previous.by_id.values().copied().collect();
    assert_eq!(original.len(), 12);
    let image = previous.into_table();
    let cost = layout(slots.get()).unwrap().get();
    let mut ledger = AdmissionLedger::new(1, limits(cost, 0), slots);
    let mut index = Lookup::open(image, slots.get(), &mut ledger, Holder::Owner).unwrap();
    let target = limits(24, 16);
    // The shared generation becomes known gone between the owner and backend
    // probes. Its owner credit survives until the next owner probe.
    let first = [
        (old, Gone),
        (shared, Unknown),
        (shared, Gone),
        (waiting, Unknown),
        (live, Alive),
    ];
    let second = [(shared, Gone), (waiting, Gone), (live, Alive)];
    for (epoch, trace, kept, debt) in [
        (
            2,
            first.as_slice(),
            4,
            Debt {
                total: 8,
                retention: 12,
            },
        ),
        (
            3,
            second.as_slice(),
            2,
            Debt {
                total: 0,
                retention: 2,
            },
        ),
        (
            4,
            &[(live, Alive)][..],
            2,
            Debt {
                total: 0,
                retention: 2,
            },
        ),
    ] {
        let mut remaining = trace;
        let host = Host::attach_with(image, epoch, target, slots, plain, |g| {
            observe(&mut remaining, g)
        })
        .unwrap();
        assert_eq!(remaining, []);
        remaining = trace;
        let ((), sample) = measure(|| index.reconcile(own, |g| observe(&mut remaining, g)));
        assert_eq!(sample.allocations, 0);
        assert_eq!(remaining, []);
        compare(&index, &host, &original);
        assert_eq!(index.debt(target), debt);
        assert_eq!(index.retention_slots, kept);
        assert_eq!(index.len(), 2 * kept);
    }
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, index.retire())
        .unwrap());
    assert_eq!(ledger.usage().total(), 0);
}
