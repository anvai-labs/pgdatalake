//! Fixed registration and conflict storage, independent of per-entry costs.
use super::*;

#[test]
fn fixed_state_has_a_byte_floor_even_with_an_empty_cache() {
    for slots in [1, 8, 256, 512] {
        let cost = Owner::control_bytes(slots).unwrap();
        assert!(Owner::try_new(0, slots, cost - 1).is_none());
        let mut owner = Owner::try_new(0, slots, cost).unwrap();
        assert_eq!(fill(&mut owner, 1, 0, b"x"), Err(Error::Full));
        assert_eq!(owner.order.capacity(), slots.min(256));
        assert_eq!(owner.conflict.lock().unwrap().objects.capacity(), slots);
    }
    assert!(Owner::try_new(1, 0, usize::MAX).is_none());
    assert!(Owner::try_new(1, usize::MAX, usize::MAX).is_none());
}

#[test]
fn a_failed_allocation_in_any_gap_rolls_back_the_entire_fill() {
    for fail in 0..3 {
        let mut owner = Owner::new(65_536, 32);
        owner.set_limit(2);
        fill(&mut owner, 1, 1, b"b").unwrap();
        fill(&mut owner, 1, 3, b"d").unwrap();
        fill(&mut owner, 2, 0, b"abcde").unwrap();
        let before = owner.physical.receipts();
        let mut calls = 0;
        let result = owner.stage_with(1, &Binding::approved(), 0, b"abcde", || {
            calls += 1;
            calls != fail + 1
        });
        assert!(matches!(result, Err(Error::Full)));
        assert_eq!(calls, fail + 1);
        assert_eq!(owner.physical.receipts(), before);
        assert_eq!(owner.logical.receipts(), before);
        assert!(owner.hold(1, 0, 5).is_none());
        assert_eq!(
            owner.deliver(owner.hold(2, 0, 5).unwrap()).unwrap(),
            b"abcde"
        );
        fill(&mut owner, 1, 0, b"abcde").unwrap();
        assert_eq!(
            owner.deliver(owner.hold(1, 0, 5).unwrap()).unwrap(),
            b"abcde"
        );
    }
}

#[test]
fn shrinking_the_fixture_stops_new_copy_buffers_but_keeps_old_credit() {
    let mut owner = Owner::new(8192, 16);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    let prior = owner.hold(1, 0, 4).unwrap();
    let charged = owner.separate_copies().receipts();
    owner.resize(0);
    assert!(owner.hold(1, 0, 4).is_none());
    assert_eq!(owner.separate_copies().receipts(), charged);
    assert_eq!(owner.deliver(prior).unwrap(), b"abcd");
    assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
    assert!(owner.hold(1, 0, 4).is_none());
    owner.resize(8192);
    assert!(owner.hold(1, 0, 4).is_some());
}

#[test]
fn interrupted_spill_does_not_give_a_peer_unacknowledged_headroom() {
    for limit in [0, 2] {
        let mut owner = Owner::new(4108, 8);
        owner.set_limit(limit);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        let spill = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        assert_eq!(owner.evict_oldest(), Some(1));
        assert_eq!(fill(&mut owner, 3, 0, b"abcd"), Err(Error::Full));
        owner.logical.delay_releases(true);
        drop(spill);
        owner.logical.delay_releases(false);
        assert_eq!(owner.logical.pending(), [4]);
        assert_eq!(fill(&mut owner, 3, 0, b"abcd"), Err(Error::Full));
        assert_eq!(
            owner.deliver(owner.hold(2, 0, 4).unwrap()).unwrap(),
            b"abcd"
        );
        assert_eq!(owner.logical.retry_releases(), 1);
        fill(&mut owner, 3, 0, b"abcd").unwrap();
        assert_eq!(owner.evict_oldest(), Some(2));
        assert_eq!(owner.evict_oldest(), Some(3));
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}
