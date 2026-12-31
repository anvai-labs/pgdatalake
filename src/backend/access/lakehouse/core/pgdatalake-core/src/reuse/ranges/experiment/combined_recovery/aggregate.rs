//! One thread owns both caches and two paused copies while a separate
//! full ledger reattaches. No grants come from the recovering image.
use super::super::super::Index;
use super::super::{fill, private_index_cost::populate_private, Owner, OVERHEAD};
use super::{attach, populate, table_bytes, AtomicU64, Book, Liveness, Plan};
use crate::ffi::allocation_probe::{checkpoint, measure};

// Synthetic envelope for this trace only. The outer book and table
// predate the measurement. Include the table once in the total.
pub(super) const POOLS: u64 = 64 * 1024;

#[test]
fn recovery_competes_with_both_indexes_and_pinned_deliveries() {
    for slots in [8, 64, 1024] {
        for limit in [0, 2] {
            overlap(Plan::for_slots(slots).unwrap(), limit);
        }
    }
}

fn overlap(plan: Plan, limit: usize) {
    let len = table_bytes(plan.slots).unwrap();
    let fixed = len + align_of::<AtomicU64>() - 1;
    let total = fixed as u64 + POOLS + plan.retained + plan.extra;
    let book = Book::new(total - 1, 0, 8);
    let table = book.execution(fixed as u64).unwrap();
    let mut buffer = vec![0; fixed].into_boxed_slice();
    let start = buffer.as_ptr().align_offset(align_of::<AtomicU64>());
    let bytes = &mut buffer[start..start + len];
    populate(bytes, plan.slots);
    let pools = book.execution(POOLS).unwrap();
    let floor = book.execution(plan.retained).unwrap();
    assert!(book.execution(plan.extra).is_none());
    book.resize(total, 0);
    let scratch = book.execution(plan.extra).unwrap();
    assert!(book.execution(1).is_none());

    let ((before, after), sample) = measure(|| {
        let mut private = Index {
            capacity: 2 * (2 * OVERHEAD + 1),
            ..Index::default()
        };
        populate_private(&mut private, 2, 1);
        assert_eq!(private.used, private.capacity);
        let mut owner = Owner::hosted(16_384, 16, 0).unwrap();
        owner.set_limit(limit);
        let pins = [1, 2].map(|scope| {
            fill(&mut owner, scope, 0, b"abcd").unwrap();
            owner.prepare(owner.hold(scope, 0, 4).unwrap()).unwrap()
        });
        let logical = owner.logical.stats().1;
        let physical = owner.physical.stats().1;
        assert_eq!(logical.retention, 2 * (2 * OVERHEAD + 4));
        assert_eq!(
            physical.retention,
            logical.retention - if limit == 2 { 4 } else { 0 }
        );
        assert_eq!(physical.execution, logical.execution);
        let part = size_of::<(
            std::sync::Arc<super::super::Payload>,
            std::ops::Range<usize>,
        )>();
        assert_eq!(physical.execution, 2 * (part as u64 + 4));
        let before = checkpoint();
        let recovered = attach(bytes, plan.slots, 2, |_| Liveness::Unknown).unwrap();
        let after = checkpoint();
        assert_eq!(recovered.records(), plan.slots);
        assert_eq!(private.files.len(), 2);
        for pin in pins {
            assert_eq!(owner.finish(pin).unwrap(), b"abcd");
        }
        assert_eq!(owner.logical.stats().1.execution, 0);
        std::hint::black_box((&private, &owner, &recovered));
        (before, after)
    });
    eprintln!(
        "slots={} limit={limit} before={before:?} after={after:?} end={sample:?}",
        plan.slots
    );
    assert_eq!(sample.live, 0);
    assert!(before.peak as u64 <= POOLS);
    assert!(after.live > before.live);
    assert!((after.live - before.live) as u64 <= plan.retained);
    let attach_peak = before.live as u64 + plan.retained + plan.extra;
    assert!(after.peak as u64 <= attach_peak.max(before.peak as u64));
    assert!(sample.peak as u64 + fixed as u64 <= total);
    drop((scratch, floor, pools, buffer, table));
    assert_eq!(book.stats().1.total(), 0);
}
