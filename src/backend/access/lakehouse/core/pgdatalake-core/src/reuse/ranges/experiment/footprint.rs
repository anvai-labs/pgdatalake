//! Count selected live allocations independently of the reservation tables.
//! This excludes allocator rounding, Arc headers and tree nodes.
use super::*;
use crate::memory::admission::{Debt, Usage};
use std::mem::{align_of, size_of_val};
use std::ops::Range;
use std::sync::atomic::AtomicU64;

const SLOTS: usize = 37;
const TOTAL: u64 = 32_768;
const PART: usize = size_of::<(Arc<Payload>, Range<usize>)>();

// The header allowance covers all slots even when no copy is held.
// Count both private tables, including their alignment allowance.
fn check_controls(owner: &Owner) {
    let table = crate::memory::host::table_bytes(SLOTS).unwrap() + align_of::<AtomicU64>() - 1;
    let fixed = size_of_val(owner)
        + size_of_val(owner.conflict.as_ref())
        + owner.order.capacity()
        + owner.conflict.lock().unwrap().objects.capacity() * size_of::<Binding>()
        + SLOTS * size_of::<CopyPin>()
        + SLOTS * (size_of::<Payload>() + size_of::<Body>())
        + 2 * table
        + Book::trace_bytes(SLOTS).unwrap();
    assert_eq!(Owner::hosted_control_bytes(SLOTS), Some(fixed));
}

// At settled checkpoints a payload can have both a directory entry and
// several copy pins. Multiple scoped payloads can also share one body.
fn check(owner: &Owner, pins: &[CopyPin], total: u64) -> (usize, usize) {
    check_controls(owner);
    let mut scoped = BTreeMap::new();
    let mut metadata = owner.files.len();
    for file in owner.files.values() {
        metadata += file.extents.len();
        for extent in file.extents.values() {
            scoped.insert(Arc::as_ptr(&extent.payload), &extent.payload);
        }
    }
    let mut execution = 0;
    for pin in pins {
        for (payload, _) in &pin.parts {
            scoped.insert(Arc::as_ptr(payload), payload);
        }
        execution += pin.parts.capacity() * size_of_val(&pin.parts[0]) + pin.output.capacity();
    }
    let bodies: BTreeMap<_, _> = scoped
        .values()
        .map(|p| (Arc::as_ptr(&p.body), p.body.as_ref()))
        .collect();
    let logical = scoped.values().map(|p| p.body.bytes.len()).sum::<usize>();
    let physical = bodies.values().map(|b| b.bytes.len()).sum::<usize>();
    // An evicted entry can leave its wrappers behind until the final
    // pin retires. Count each live allocation once even after unlink.
    let wrappers = scoped
        .values()
        .map(|p| size_of_val(p.as_ref()))
        .sum::<usize>()
        + bodies.values().map(|b| size_of_val(*b)).sum::<usize>();
    let base = Owner::control_bytes(SLOTS).unwrap() + Book::hosted_bytes(SLOTS).unwrap();
    assert!(base + wrappers <= Owner::hosted_control_bytes(SLOTS).unwrap());
    for (book, allocations, bytes) in [
        (&owner.logical, scoped.len(), logical),
        (&owner.physical, bodies.len(), physical),
    ] {
        let usage = Usage {
            retention: metadata as u64 * OVERHEAD + bytes as u64,
            execution: execution as u64,
        };
        let debt = Debt {
            total: usage.total().saturating_sub(total),
            retention: usage.retention.saturating_sub(total - total / 4),
        };
        assert_eq!(
            book.stats(),
            (metadata + allocations + pins.len(), usage, debt)
        );
    }
    assert_eq!(owner.pins.receipts(), vec![1; pins.len()]);
    (scoped.len(), bodies.len())
}

#[test]
fn simultaneous_copies_preserve_logical_cost_through_the_fanout_boundary() {
    let bytes = b"0123456789abcdef";
    for limit in [0, 8] {
        let mut owner = Owner::hosted(TOTAL, SLOTS, 25).unwrap();
        owner.set_limit(limit);
        let mut pins = Vec::new();
        for scope in 1..=9 {
            assert!(owner.hold(scope, 0, 16).is_none());
            if scope == 9 {
                // Eight scopes plus eight copies use 32 records. The
                // retention limit is 34, and staging needs four records.
                for _ in 0..2 {
                    assert_eq!(fill(&mut owner, scope, 0, bytes), Err(Error::Full));
                    check(&owner, &pins, TOTAL);
                    drop(pins.pop().unwrap());
                }
            }
            fill(&mut owner, scope, 0, bytes).unwrap();
            pins.push(owner.hold(scope, 0, 16).unwrap());
            let n = usize::from(scope);
            let bodies = if limit == 0 {
                n
            } else {
                1 + n.saturating_sub(limit)
            };
            assert_eq!(check(&owner, &pins, TOTAL), (n, bodies));
        }
        for scope in [7, 8] {
            pins.push(owner.hold(scope, 0, 16).unwrap());
            check(&owner, &pins, TOTAL);
        }
        assert_eq!(owner.logical.stats().1.execution, 9 * (PART + 16) as u64);
        assert!(owner.hold(1, 0, 1).is_none()); // record 37 is reserved for drain
        owner.resize(0);
        check(&owner, &pins, 0);
        for scope in 1..=9 {
            assert_eq!(owner.evict_oldest(), Some(scope));
            check(&owner, &pins, 0);
        }
        assert_eq!(owner.evict_oldest(), None);
        while let Some(pin) = pins.pop() {
            if pins.len().is_multiple_of(2) {
                assert_eq!(owner.deliver(pin).unwrap(), bytes);
            } else {
                drop(pin);
            }
            check(&owner, &pins, 0);
        }
    }
}

#[test]
fn duplicate_pins_pay_for_private_vectors_but_keep_one_scoped_payload_per_extent() {
    let mut owner = Owner::hosted(TOTAL, SLOTS, 25).unwrap();
    owner.set_limit(2);
    for scope in [1, 2] {
        fill(&mut owner, scope, 0, b"abc").unwrap();
        fill(&mut owner, scope, 3, b"defgh").unwrap();
    }
    let mut pins: Vec<_> = [1, 1, 2]
        .map(|scope| owner.hold(scope, 1, 7).unwrap())
        .into();
    assert_eq!(check(&owner, &pins, TOTAL), (4, 2));
    assert_eq!(owner.logical.stats().1.execution, 3 * (2 * PART + 6) as u64);
    owner.discard(1);
    owner.discard(2);
    drop(pins.pop());
    assert_eq!(check(&owner, &pins, TOTAL), (2, 2));
    drop(pins.pop());
    assert_eq!(check(&owner, &pins, TOTAL), (2, 2));
    assert_eq!(owner.deliver(pins.pop().unwrap()).unwrap(), b"bcdefg");
    assert_eq!(check(&owner, &pins, TOTAL), (0, 0));
}
