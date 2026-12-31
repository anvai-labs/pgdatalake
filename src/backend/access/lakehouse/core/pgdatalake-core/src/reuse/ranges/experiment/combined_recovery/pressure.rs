//! Delivery and index replacement while a full ledger is reattaching.
mod envelope;
use super::super::{fill, Binding, Owner, Payload, OVERHEAD};
use super::{
    measure, populate, recover_probing, table_bytes, AtomicU64, Book, FundedFlat, Liveness, Plan,
};
use std::sync::{mpsc::sync_channel, Arc, Mutex};

const COPY: u64 = size_of::<(Arc<Payload>, std::ops::Range<usize>)>() as u64 + 4;
const RETAINED: u64 = 2 * (2 * OVERHEAD + 4);

#[test]
fn recovery_cannot_spend_the_next_delivery_twice() {
    for slots in [8, 64, 1024] {
        for limit in [0, 2] {
            for path in [1, 2] {
                overlap(Plan::for_slots(slots).unwrap(), limit, path);
            }
        }
    }
}

fn filled(total: u64, limit: usize, path: u64) -> Owner {
    let mut owner = Owner::hosted(total, 16, 0).unwrap();
    owner.set_limit(limit);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    let binding = Binding {
        path,
        ..Binding::approved()
    };
    let staged = owner.stage(2, &binding, 0, b"abcd").unwrap();
    owner.commit(staged.compare()).unwrap();
    let saving = if limit == 2 && path == 1 { 4 } else { 0 };
    assert_eq!(owner.physical.stats().1.retention, RETAINED - saving);
    owner
}

fn overlap(plan: Plan, limit: usize, path: u64) {
    let len = table_bytes(plan.slots).unwrap();
    let fixed = len + align_of::<AtomicU64>() - 1;
    let peak = fixed as u64 + plan.retained + plan.extra + RETAINED + 2 * COPY;
    let mut owner = filled(peak - 1, limit, path);
    let peer = owner.prepare(owner.hold(2, 0, 4).unwrap()).unwrap();

    // The active owner's logical ledger governs all admissions. Its physical
    // view tracks cache costs only. Never add the two views or spend savings.
    let book = &owner.logical;
    let storage = book.execution(fixed as u64).unwrap();
    let mut buffer = vec![0; fixed].into_boxed_slice();
    let start = buffer.as_ptr().align_offset(align_of::<AtomicU64>());
    let bytes = &mut buffer[start..start + len];
    populate(bytes, plan.slots);

    let pause = &Mutex::new(());
    std::thread::scope(|threads| {
        // Stop inside the first backend probe, after rebuilding the indexes.
        // Unwinding drops the guard or disconnects the channel on failure.
        let guard = pause.lock().unwrap();
        let (ready, arrived) = sync_channel(1);
        let worker = threads.spawn(move || {
            let mut first = true;
            recover_probing(
                book,
                bytes,
                |backend| {
                    assert_eq!(backend.started_at, 10); // populated generation
                    if first {
                        first = false;
                        ready.send(()).unwrap();
                        drop(pause.lock().unwrap());
                    }
                    Liveness::Unknown
                },
                plan,
                || true,
            )
        });
        arrived.recv().unwrap();
        // Only transient table restores and local copy work. The peer and
        // worker keep their grants. Ten logical records plus one copy fit
        // the current trace map root. Exclude growth, which can split it.
        assert_eq!(book.stats().0, 10);
        let ((), sample) = measure(|| delivery(&owner, peak));
        assert_eq!(sample.live, 0);
        assert!(sample.peak as u64 <= super::aggregate::POOLS);
        eprintln!(
            "slots={} limit={limit} path={path} delivery={sample:?}",
            plan.slots
        );
        growth(book, peak - COPY);

        book.delay_releases(true);
        drop(guard);
        let recovered = worker.join().unwrap().unwrap();
        assert_eq!(recovered.host.records(), plan.slots);
        assert_eq!(book.pending(), [plan.extra]);
        assert!(owner.hold(1, 0, 4).is_none());
        book.delay_releases(false);
        assert_eq!(book.retry_releases(), 1);
        assert_eq!(
            owner.deliver(owner.hold(1, 0, 4).unwrap()).unwrap(),
            b"abcd"
        );
        assert_eq!(owner.finish(peer).unwrap(), b"abcd");
    });
    drop(buffer);
    drop(storage);
    owner.discard(1);
    owner.discard(2);
    for ledger in [&owner.logical, &owner.physical, &owner.pins] {
        assert_eq!(ledger.snapshot(), Vec::new());
    }
}

fn delivery(owner: &Owner, peak: u64) {
    let book = &owner.logical;
    assert_eq!(book.stats().1.total(), peak - COPY);
    assert!(
        owner.hold(1, 0, 4).is_none(),
        "second delivery admitted one byte short"
    );
    let smaller = owner.hold(1, 0, 3).unwrap();
    assert_eq!(book.stats().1.total(), peak - 1);
    assert_eq!(owner.deliver(smaller).unwrap(), b"abc");

    book.resize(peak, 0);
    let mut pin = owner.hold(1, 0, 4).unwrap();
    let signal = pin.cancellation.handle();
    let ready = owner.prepare(pin).unwrap();
    assert_eq!(book.stats().1.total(), peak);
    owner.physical.delay_releases(true);
    assert!(signal.cancel());
    assert!(owner.finish(ready).is_none());
    assert_eq!(book.pending(), [COPY]);
    assert!(book.execution(1).is_none());
    assert!(owner.hold(1, 0, 1).is_none());
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.retry_releases(), 1);
    assert_eq!(book.stats().1.total(), peak - COPY);
    assert_eq!(
        owner.deliver(owner.hold(1, 0, 4).unwrap()).unwrap(),
        b"abcd"
    );
}

fn growth(book: &Book, base: u64) {
    let old = FundedFlat::bytes(4).unwrap();
    let new = FundedFlat::bytes(5).unwrap();
    let peak = base + old + new;
    book.resize(peak - 1, 0);
    let mut index = FundedFlat::new(book, 4).unwrap();
    let before = book.snapshot();
    assert!(index.resize(5).is_none());
    assert_eq!(book.snapshot(), before);
    book.resize(peak, 0);
    book.delay_releases(true);
    index.resize(5).unwrap();
    assert_eq!(book.pending(), [old]);
    assert_eq!(book.stats().1.total(), peak);
    book.delay_releases(false);
    assert_eq!(book.retry_releases(), 1);
    drop(index);
    book.resize(base, 0);
    assert_eq!(book.stats().1.total(), base);
}
