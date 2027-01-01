//! Explicit displaced-body lifetime for an untimed settlement study.
use super::{drain, setup, Binding, Demand, Error, Peer, DATA, PEER, READER};
use std::sync::Arc;

#[test]
fn deferred_commit_keeps_the_displaced_body_charged_until_release() {
    let mut owner = setup(2, Peer::Resident, Demand::Cold);
    let binding = Binding::approved();
    let staged = owner.stage(READER, &binding, 0, DATA).unwrap();
    let donor = Arc::as_ptr(&owner.files[&PEER].extents[&0].payload.body);
    let incoming = Arc::as_ptr(&staged.extents[&0].payload.body);
    owner.physical.delay_releases(true);
    let retirement = owner.commit_deferred(staged.compare()).unwrap().unwrap();
    assert_eq!(std::ptr::from_ref(retirement.body().unwrap()), incoming);
    assert_eq!(retirement.bytes().unwrap(), DATA);
    assert_eq!(
        Arc::as_ptr(&owner.files[&READER].extents[&0].payload.body),
        donor
    );
    assert_eq!(owner.physical.stats().1.total(), 4_104);
    assert_eq!(owner.logical.stats().1.total(), 4_108);
    assert_eq!(owner.physical.pending(), Vec::<u64>::new());
    drop(retirement);
    assert_eq!(owner.physical.pending(), vec![4]);
    assert_eq!(owner.logical.pending(), vec![4]);
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.retry_releases(), 1);
    assert_eq!(owner.logical.retry_releases(), 0);
    assert_eq!(owner.physical.stats().1.total(), 4_100);
    assert_eq!(owner.logical.stats().1.total(), 4_104);
    let pin = owner.access_bound(READER, &binding, 0, 4).unwrap().unwrap();
    assert_eq!(owner.deliver(pin).unwrap(), DATA);
    drain(owner);
}

#[test]
fn unlinked_commit_keeps_comparison_headroom() {
    for (limit, peer) in [(0, Peer::Resident), (2, Peer::Unrelated)] {
        let mut owner = setup(limit, peer, Demand::Cold);
        let binding = Binding::approved();
        let staged = owner.stage(READER, &binding, 0, DATA).unwrap();
        let retirement = owner.commit_deferred(staged.compare()).unwrap().unwrap();
        assert!(retirement.body().is_none());
        assert_eq!(owner.physical.stats().1.total(), 4_104);
        assert_eq!(owner.logical.stats().1.total(), 4_108);
        drop(retirement);
        assert_eq!(owner.physical.stats().1.total(), 4_104);
        assert_eq!(owner.logical.stats().1.total(), 4_104);
        drain(owner);
    }
}

#[test]
fn deferred_settlement_preserves_equal_copy_headroom() {
    for (limit, peer) in [(0, Peer::Resident), (2, Peer::Resident)] {
        let mut owner = setup(limit, peer, Demand::Cold);
        let binding = Binding::approved();
        let staged = owner.stage(READER, &binding, 0, DATA).unwrap();
        let retirement = owner.commit_deferred(staged.compare()).unwrap().unwrap();
        owner.discard(PEER);
        owner.resize(2_736);
        assert_eq!(owner.logical.stats().1.total(), 2_056);
        let expected_physical = if limit == 2 { 2_056 } else { 2_052 };
        assert_eq!(owner.physical.stats().1.total(), expected_physical);
        assert!(owner
            .access_bound(READER, &binding, 0, 4)
            .unwrap()
            .is_none());
        drop(retirement);
        let pin = owner.access_bound(READER, &binding, 0, 4).unwrap().unwrap();
        assert_eq!(owner.deliver(pin).unwrap(), DATA);
        drain(owner);
    }
}

#[test]
fn two_retirements_release_each_displaced_body_once() {
    let mut owner = setup(3, Peer::Resident, Demand::Cold);
    owner.install_grant(3, 10);
    let binding = Binding::approved();
    let first = owner.stage(READER, &binding, 0, DATA).unwrap();
    let first = owner.commit_deferred(first.compare()).unwrap().unwrap();
    let second = owner.stage(3, &binding, 0, DATA).unwrap();
    let second = owner.commit_deferred(second.compare()).unwrap().unwrap();
    owner.physical.delay_releases(true);
    assert_eq!(owner.logical.stats().1.total(), 6_164);
    assert_eq!(owner.physical.stats().1.total(), 6_156);
    drop(first);
    assert_eq!(owner.physical.pending(), vec![4]);
    assert_eq!(owner.physical.stats().1.total(), 6_156);
    drop(second);
    assert_eq!(owner.physical.pending(), vec![4, 4]);
    assert_eq!(owner.physical.stats().1.total(), 6_156);
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.retry_releases(), 2);
    assert_eq!(owner.logical.retry_releases(), 0);
    assert_eq!(owner.physical.stats().1.total(), 6_148);
    assert_eq!(owner.logical.stats().1.total(), 6_156);
    owner.discard(3);
    drain(owner);
}

#[test]
fn stale_deferred_commit_drops_the_handle_and_publishes_nothing() {
    let mut owner = setup(2, Peer::Resident, Demand::Cold);
    let binding = Binding::approved();
    let staged = owner.stage(READER, &binding, 0, DATA).unwrap();
    owner.physical.delay_releases(true);
    let compared = staged.compare();
    owner.changed();
    assert!(matches!(owner.commit_deferred(compared), Err(Error::Stale)));
    assert!(!owner.files.contains_key(&READER));
    assert_eq!(owner.physical.pending(), vec![4, 1_024, 1_024]);
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.retry_releases(), 3);
    assert_eq!(owner.logical.retry_releases(), 0);
    assert_eq!(owner.physical.stats().1.total(), 2_052);
    assert_eq!(owner.logical.stats().1.total(), 2_052);
    drain(owner);
}
