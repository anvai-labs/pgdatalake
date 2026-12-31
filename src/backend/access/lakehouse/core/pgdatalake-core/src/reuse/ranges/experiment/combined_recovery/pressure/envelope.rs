//! Price concurrent work outside both the recovering and active ledgers.
use super::super::{
    aggregate::POOLS, attach, populate, table_bytes, AtomicU64, Book, Liveness, Plan,
};
use super::{delivery, filled, growth, COPY, RETAINED};
use crate::ffi::allocation_probe::{checkpoint, measure};
use std::sync::{mpsc::sync_channel, Mutex};

#[test]
fn simultaneous_requests_fit_the_outer_envelope() {
    for slots in [8, 64, 1024] {
        for limit in [0, 2] {
            for path in [1, 2] {
                observe(Plan::for_slots(slots).unwrap(), limit, path);
            }
        }
    }
}

fn observe(plan: Plan, limit: usize, path: u64) {
    let len = table_bytes(plan.slots).unwrap();
    let fixed = len + align_of::<AtomicU64>() - 1;
    // The inner cache debit alone misses the hosted tables and indexes.
    // Reuse the full synthetic pool allowance from the single-thread trace.
    let total = fixed as u64 + plan.retained + plan.extra + POOLS;
    let book = Book::new(total - 1, 0, 8);
    let table = book.execution(fixed as u64).unwrap();
    let mut buffer = vec![0; fixed].into_boxed_slice();
    let start = buffer.as_ptr().align_offset(align_of::<AtomicU64>());
    let bytes = &mut buffer[start..start + len];
    populate(bytes, plan.slots);

    let floor = book.execution(plan.retained).unwrap();
    let scratch = book.execution(plan.extra).unwrap();
    assert!(book.execution(POOLS).is_none());
    book.resize(total, 0);
    let cache = book.execution(POOLS).unwrap();
    assert!(book.execution(1).is_none());

    // Only the sample crosses threads. On unwind the sender disconnects
    // or the guard drops, so neither side needs the other to complete.
    let pause = &Mutex::new(());
    std::thread::scope(|threads| {
        let guard = pause.lock().unwrap();
        let (ready, arrived) = sync_channel(1);
        let worker = threads.spawn(move || {
            let mut first = true;
            measure(|| {
                let host = attach(bytes, plan.slots, 2, |backend| {
                    assert_eq!(backend.started_at, 10);
                    if first {
                        first = false;
                        let held = checkpoint();
                        ready.send(held).unwrap();
                        drop(pause.lock().unwrap());
                        assert_eq!(checkpoint().live, held.live);
                        assert_eq!(checkpoint().allocations, held.allocations);
                    }
                    Liveness::Unknown
                })
                .unwrap();
                assert_eq!(host.records(), plan.slots);
                let retained = checkpoint().live;
                drop(host);
                retained
            })
        });
        let held = arrived
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap();
        let ((), reader) = measure(|| {
            let peak = RETAINED + 2 * COPY;
            let owner = filled(peak, limit, path);
            owner.logical.resize(peak - 1, 0);
            let peer = owner.prepare(owner.hold(2, 0, 4).unwrap()).unwrap();
            delivery(&owner, peak);
            growth(&owner.logical, peak - COPY);
            assert_eq!(owner.finish(peer).unwrap(), b"abcd");
        });
        drop(guard);
        let (retained, recovery) = worker.join().unwrap();
        assert_eq!((reader.live, recovery.live), (0, 0));
        assert!(retained as u64 <= plan.retained);
        assert!(recovery.peak as u64 <= plan.retained + plan.extra);
        assert!(
            reader.peak as u64 <= POOLS,
            "reader={reader:?} allowance={POOLS}"
        );
        // The entire reader window runs with the worker paused. Outside
        // that interval only the worker owns measured allocations.
        let peak = fixed + recovery.peak.max(held.live + reader.peak);
        eprintln!(
            "slots={} limit={limit} path={path} fixed={fixed} held={} recovery={} reader={} joint={peak} total={total}",
            plan.slots, held.live, recovery.peak, reader.peak
        );
        assert!(peak as u64 <= total);
    });
    drop((cache, scratch, floor, buffer, table));
    assert_eq!(book.stats().1.total(), 0);
}
