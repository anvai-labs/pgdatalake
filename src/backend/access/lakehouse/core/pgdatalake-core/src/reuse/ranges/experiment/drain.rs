//! Reader admission through paired host tables, including the drain record.
use super::*;

#[test]
fn execution_occupancy_stops_allocation_at_the_first_unfunded_gap() {
    // Two islands occupy five records. With the copies below, only
    // 1, 3 or 5 more records can go to retention. Each gap needs two.
    // At 14 slots one physical-only grant makes the second book bind.
    // At 32 slots the host protects two execution records plus drain.
    for (slots, copies, funded) in [(9, 1, 0), (11, 1, 1), (13, 1, 2), (14, 1, 2), (32, 19, 2)] {
        for limit in [0, 2] {
            let mut owner = Owner::hosted(16_384, slots, 0).unwrap();
            owner.set_limit(limit);
            fill(&mut owner, 1, 1, b"b").unwrap();
            fill(&mut owner, 1, 3, b"d").unwrap();
            let mut pins: Vec<_> = (0..copies).map(|_| owner.hold(1, 1, 2).unwrap()).collect();
            let _extra = (slots == 14).then(|| owner.physical.execution(1).unwrap());
            let before = owner.logical.snapshot();
            let physical = owner.physical.snapshot();
            let mut calls = 0;
            let result = owner.stage_with(1, &Binding::approved(), 0, b"abcde", || {
                calls += 1;
                true
            });
            assert_eq!(calls, funded, "slots={slots}");
            assert!(matches!(result, Err(Error::Full)));
            assert_eq!(owner.logical.snapshot(), before);
            assert_eq!(owner.physical.snapshot(), physical);
            assert!(owner.hold(1, 0, 5).is_none());
            assert_eq!(owner.deliver(pins.pop().unwrap()).unwrap(), b"b");
            if funded == 2 {
                fill(&mut owner, 1, 0, b"abcde").unwrap();
                assert_eq!(
                    owner.deliver(owner.hold(1, 0, 5).unwrap()).unwrap(),
                    b"abcde"
                );
            }
        }
    }
}

fn paired(limit: usize) -> Owner {
    // Nine slots admit the seventh, temporary comparison record.
    let mut owner = Owner::hosted(8192, 9, 25).unwrap();
    owner.set_limit(limit);
    for scope in [1, 2] {
        fill(&mut owner, scope, 0, b"abcd").unwrap();
    }
    assert_eq!(owner.logical.receipts(), [4, 4, 1024, 1024, 1024, 1024]);
    assert_eq!(
        owner.physical.receipts().len(),
        if limit == 0 { 6 } else { 5 }
    );
    owner
}

#[test]
fn neither_a_shared_body_nor_the_drain_slot_funds_a_third_copy() {
    for limit in [0, 2] {
        let mut owner = paired(limit);
        let first = owner.hold(1, 0, 4).unwrap();
        let second = owner.prepare(owner.hold(2, 0, 4).unwrap()).unwrap();
        assert!(owner.hold(2, 0, 1).is_none());
        assert_eq!(owner.pins.receipts(), [1, 1]);
        let drain = owner.drain(1).unwrap();
        assert_eq!(owner.logical.receipts().len(), 9);
        assert_eq!(
            owner.physical.receipts().len(),
            if limit == 0 { 9 } else { 8 }
        );
        drop(first);
        assert!(owner.hold(1, 0, 1).is_none());
        drop(drain);
        assert!(owner.hold(1, 0, 1).is_some());
        assert_eq!(owner.finish(second).unwrap(), b"abcd");
        owner.restart();
        for book in [&owner.logical, &owner.physical, &owner.pins] {
            assert_eq!(book.receipts(), Vec::<u64>::new());
        }
    }
}

#[test]
fn a_replayed_drain_cannot_own_a_second_release() {
    let owner = paired(2);
    let drain = owner.drain(1).unwrap();
    let charged = owner.logical.snapshot();
    assert!(owner.drain(1).is_none());
    assert!(owner.drain(2).is_none());
    owner.physical.delay_releases(true);
    drop(drain);
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.pending(), [1]);
    assert!(owner.drain(1).is_none());
    assert_eq!(owner.logical.snapshot(), charged);
    let old = owner.physical.pending_releases().pop().unwrap();
    assert_eq!(old.acknowledge(), Ok(true));
    assert!(owner.drain(1).is_none());
    assert_eq!(owner.physical.retry_releases(), 0);
    let fresh = owner.drain(1).unwrap();
    assert_eq!(old.acknowledge(), Ok(false));
    assert_eq!(owner.physical.receipts(), [1, 4, 1024, 1024, 1024, 1024]);
    drop(fresh);
}

#[test]
fn drain_respects_retention_debt_and_cannot_spend_saved_bytes() {
    for limit in [0, 2] {
        let mut owner = paired(limit);
        let copy = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        owner.resize(5468); // 4,101 retention bytes, enough only in the linked physical view.
        assert!(owner.drain(1).is_none());
        assert!(owner.hold(2, 0, 1).is_none());
        assert_eq!(owner.finish(copy).unwrap(), b"abcd");
        assert!(owner.drain(1).is_none());
        owner.resize(5471); // 4,104 retention bytes and 1,367 remaining.
        assert!(owner.drain(1368).is_none());
        let exact = owner.drain(1367).unwrap();
        assert!(owner.hold(2, 0, 1).is_none());
        drop(exact);
        assert!(owner.hold(2, 0, 1).is_some());
    }
}
