//! Same-epoch parity with the live host. Only the candidate index operations
//! are measured. The host owns admission, publication and acknowledgements.
use super::*;
use crate::memory::host::table_bytes;
use crate::memory::host::tests::{plain, Host, HostError};

fn without_growth<T>(operation: impl FnOnce() -> T) -> T {
    let (value, sample) = measure(operation);
    assert_eq!(sample.allocations, 0);
    value
}

fn insert(index: &mut Lookup, row: Record) {
    without_growth(|| index.insert(row).unwrap());
}

fn release(host: &mut Host<'_>, index: &mut Lookup, holder: Holder, id: ReservationId) {
    let row = host.by_id[&id];
    let generation = row.generation.unwrap();
    assert_eq!(host.release(holder, id), Ok(true));
    without_growth(|| {
        assert_eq!(index.remove(holder, id), Ok(true));
        assert!(index.get(id).is_none());
        assert_eq!(index.find(holder, generation, row.key), None);
    });
    compare(host, index);
}

fn compare(host: &Host<'_>, index: &Lookup) {
    without_growth(|| {
        assert_eq!(index.len(), host.records());
        assert_eq!(index.usage, host.usage());
        assert_eq!(index.debt(host.limits()), host.debt());
        assert_eq!(
            index.retention_slots,
            host.by_id
                .values()
                .filter(|row| row.class == Class::Retention)
                .count()
        );
        assert_eq!(index.len(), host.by_key.len());
        assert_eq!(index.len(), host.by_id.len());
        assert_eq!(index.free, host.free);
        for (&(holder, generation, key), &id) in &host.by_key {
            assert_eq!(index.find(holder, generation, key), Some(id));
        }
        for (&id, expected) in &host.by_id {
            let row = index.get(id).unwrap();
            assert_eq!(row.id, expected.id);
            assert_eq!(row.slot, expected.slot);
            assert_eq!(row.holder, expected.holder);
            assert_eq!(row.generation, expected.generation);
            assert_eq!(row.key, expected.key);
            assert_eq!(row.class, expected.class);
            assert_eq!(row.bytes, expected.bytes);
            assert_eq!(row.state, expected.state);
        }
    });
}

fn owner(image: &mut [u8], slots: usize) -> Host<'_> {
    Host::attach_with(
        image,
        1,
        limits(8192, 0),
        NonZeroUsize::new(slots).unwrap(),
        plain,
        |_| Liveness::Unknown,
    )
    .unwrap()
}

fn retire(index: Lookup, ledger: &mut AdmissionLedger) {
    let receipt = index.retire();
    assert_eq!(ledger.records(), 1);
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, receipt)
        .unwrap());
    assert_eq!(ledger.usage().total(), 0);
}

#[test]
fn replay_and_slot_reuse_match_the_host_without_index_growth() {
    for slots in [8, 64, 1024] {
        let mut image = vec![0; table_bytes(slots).unwrap()];
        let mut host = owner(&mut image, slots);
        let cost = layout(slots).unwrap().get();
        let mut ledger = AdmissionLedger::new(1, limits(cost, 0), NonZeroUsize::new(1).unwrap());
        let mut index =
            Lookup::open(&host.checkpoint(), slots, &mut ledger, Holder::Owner).unwrap();
        compare(&host, &index);
        let mut grants = Vec::new();
        // Same PID and request key, distinct start times.
        for slot in 0..slots - 1 {
            let holder = Holder::Backend(backend(77, i64::try_from(slot).unwrap() + 1));
            let class = if slot == 0 {
                Class::Retention
            } else {
                Class::Execution
            };
            let id = host.reserve(holder, class, sized(2), 7).unwrap();
            grants.push((holder, id));
            insert(&mut index, host.by_id[&id]);
        }
        let drain = host.reserve_drain(Holder::Owner, sized(1)).unwrap();
        insert(&mut index, host.by_id[&drain]);
        compare(&host, &index);
        retire(index, &mut ledger);

        let mut index =
            Lookup::open(&host.checkpoint(), slots, &mut ledger, Holder::Owner).unwrap();
        let mut host = owner(host.into_table(), slots);
        compare(&host, &index);
        assert_eq!(host.reserve_drain(Holder::Owner, sized(1)), Ok(drain));
        let mut other = host.owner_generation;
        other.started_at ^= 1;
        let key = host.by_id[&drain].key;
        assert_eq!(
            without_growth(|| index.find(Holder::Owner, other, key)),
            None
        );
        let (holder, old) = grants[1];
        let generation = host.generation_of(holder);
        assert_eq!(host.reserve(holder, Class::Execution, sized(2), 7), Ok(old));
        for (class, bytes) in [(Class::Execution, 3), (Class::Retention, 2)] {
            assert_eq!(
                host.reserve(holder, class, sized(bytes), 7),
                Err(HostError::ReplayMismatch)
            );
            without_growth(|| {
                let id = index.find(holder, generation, 7).unwrap();
                let row = index.get(id).unwrap();
                assert_ne!((row.class, row.bytes), (class, bytes));
            });
        }
        compare(&host, &index);
        // Release out of slot order. The held drain stays booked until its own acknowledgement.
        for (who, id) in [grants[3], grants[1], (Holder::Owner, drain)] {
            release(&mut host, &mut index, who, id);
        }
        for (who, slot) in [(holder, 3), (grants[3].0, 1)] {
            let id = host.reserve(who, Class::Execution, sized(4), 7).unwrap();
            assert_eq!(host.by_id[&id].slot, slot);
            insert(&mut index, host.by_id[&id]);
        }
        assert_eq!(host.release(holder, old), Ok(false));
        assert_eq!(without_growth(|| index.remove(holder, old)), Ok(false));
        compare(&host, &index);

        // A restart rebuilds free slots in table order, unlike live FIFO reuse.
        let (who, id) = grants[0];
        release(&mut host, &mut index, who, id);
        assert_eq!(index.free.front(), Some(&(slots - 1)));
        retire(index, &mut ledger);
        let index = Lookup::open(&host.checkpoint(), slots, &mut ledger, Holder::Owner).unwrap();
        let host = owner(host.into_table(), slots);
        assert_eq!(index.free.front(), Some(&0));
        compare(&host, &index);
        retire(index, &mut ledger);
    }
}

#[test]
fn aborted_grant_rotates_the_free_queue_but_aborted_release_does_not() {
    use crate::memory::host::Interrupt;
    let mut image = table();
    let mut host = owner(&mut image, 8);
    let cost = layout(8).unwrap().get();
    let mut ledger = AdmissionLedger::new(1, limits(cost, 0), NonZeroUsize::new(1).unwrap());
    let mut index = Lookup::open(&host.checkpoint(), 8, &mut ledger, Holder::Owner).unwrap();
    let holder = Holder::Backend(backend(17, 5));
    let slot = host.free[0];
    host.inject(Interrupt::BeforeCommit);
    assert_eq!(
        host.reserve(holder, Class::Retention, sized(3), 1),
        Err(HostError::Interrupted)
    );
    assert_ne!(host.free[0], slot);
    without_growth(|| index.abort_grant(slot).unwrap());
    compare(&host, &index);
    let id = host.reserve(holder, Class::Retention, sized(3), 1).unwrap();
    insert(&mut index, host.by_id[&id]);
    host.inject(Interrupt::BeforeCommit);
    assert_eq!(host.release(holder, id), Err(HostError::Interrupted));
    compare(&host, &index);
    release(&mut host, &mut index, holder, id);
    retire(index, &mut ledger);
}
