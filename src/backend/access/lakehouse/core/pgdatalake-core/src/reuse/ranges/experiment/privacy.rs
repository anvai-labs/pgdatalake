//! Requester-visible results in the hosted fixture. These checks cover
//! decisions and bytes, without modeling timing or provider traffic.
use super::*;

const READER: u8 = 1;
const PEER: u8 = 2;

fn enrolled(limit: usize) -> Owner {
    let mut owner = Owner::explicit_hosted(16_384, 32, 0).unwrap();
    owner.set_limit(limit);
    owner
}

#[test]
fn restart_requires_fresh_admission_and_a_scoped_fill() {
    for limit in [0, 2] {
        let mut owner = enrolled(limit);
        for scope in [PEER, READER] {
            owner.install_grant(scope, 10);
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        let old = owner.prepare(owner.hold(READER, 0, 4).unwrap()).unwrap();
        let pending = owner
            .stage(READER, &Binding::approved(), 4, b"ef")
            .unwrap()
            .compare();
        owner.advance_to(5);
        owner.restart();
        for scope in [PEER, READER] {
            assert_eq!(fill(&mut owner, scope, 0, b"abcd"), Err(Error::Denied));
            owner.install_grant(scope, 5);
            assert_eq!(fill(&mut owner, scope, 0, b"abcd"), Err(Error::Denied));
            owner.install_grant(scope, 10);
            assert!(owner.access(scope, 0, 4).is_none());
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        assert!(owner.finish(old).is_none());
        assert_eq!(owner.commit(pending), Err(Error::Stale));
        assert!(owner.access(READER, 0, 6).is_none());
        let new = owner.access(READER, 0, 4).unwrap();
        assert_eq!(owner.deliver(new).unwrap(), b"abcd");
    }
}

#[derive(Clone, Copy)]
enum Peer {
    Absent,
    Resident,
    Evicted,
}

#[derive(Clone, Copy)]
enum Denial {
    Missing,
    Expired,
    Revoked,
}

fn check_denial(mut owner: Owner, peer: Peer, denial: Denial) {
    owner.install_grant(PEER, 20);
    if !matches!(peer, Peer::Absent) {
        fill(&mut owner, PEER, 0, b"abcd").unwrap();
    }
    // Keep a second LRU position to detect a touch of a resident peer.
    owner.install_grant(3, 20);
    fill(&mut owner, 3, 4, b"efgh").unwrap();
    let held = if matches!(peer, Peer::Evicted) {
        let pin = owner.hold(PEER, 0, 4).unwrap();
        assert_eq!(owner.evict_oldest(), Some(PEER));
        Some(pin)
    } else {
        None
    };
    if !matches!(denial, Denial::Missing) {
        owner.install_grant(READER, 10);
        fill(&mut owner, READER, 0, b"abcd").unwrap();
        let old = owner.prepare(owner.hold(READER, 0, 4).unwrap()).unwrap();
        if matches!(denial, Denial::Expired) {
            owner.advance_to(10);
        } else {
            owner.revoke(READER);
            owner.install_grant(READER, 20);
        }
        assert!(owner.finish(old).is_none());
    }

    // Delay refunds so even transient successful reservations stay visible.
    let books = |o: &Owner| {
        [
            o.logical.snapshot(),
            o.physical.snapshot(),
            o.pins.snapshot(),
        ]
    };
    for book in [&owner.logical, &owner.physical, &owner.pins] {
        book.delay_releases(true);
    }
    let before = books(&owner);
    let order = owner.order.clone();
    let revision = owner.revision.clone();
    for bytes in [b"abcd", b"abcX"] {
        assert!(owner.access(READER, 0, 4).is_none());
        let refused = owner.stage_with(READER, &Binding::approved(), 0, bytes, || {
            panic!("denied requester reached payload allocation")
        });
        assert_eq!(refused.err(), Some(Error::Denied));
    }
    assert_eq!(books(&owner), before);
    assert_eq!(owner.order, order);
    assert!(Arc::ptr_eq(&owner.revision, &revision));
    assert!(!owner.files.contains_key(&READER));
    assert!(!owner
        .conflict
        .lock()
        .unwrap()
        .blocks(READER, &Binding::approved()));
    let fresh = owner.access(PEER, 0, 4);
    assert_eq!(fresh.is_some(), matches!(peer, Peer::Resident));
    if let Some(pin) = held.or(fresh) {
        assert_eq!(owner.deliver(pin).unwrap(), b"abcd");
    }
}

#[test]
fn denied_reads_and_fills_are_inert_across_peer_states() {
    for limit in [0, 2] {
        for peer in [Peer::Absent, Peer::Resident, Peer::Evicted] {
            for denial in [Denial::Missing, Denial::Expired, Denial::Revoked] {
                check_denial(enrolled(limit), peer, denial);
            }
        }
    }
}

#[test]
fn equal_load_gives_the_same_reader_and_eviction_decisions_during_grant_churn() {
    // Price one output and one slice descriptor before choosing the arm.
    // Reading back each arm's own charge could hide a different threshold.
    let retained = 2 * (2 * OVERHEAD + 4);
    let descriptor = size_of::<(Arc<Payload>, std::ops::Range<usize>)>() as u64;
    let copy_peak = retained + 4 + descriptor;
    for limit in [0, 2] {
        // An unrelated path keeps peer demand constant without matching.
        for path in [1, 2] {
            let binding = Binding {
                path,
                ..Binding::approved()
            };
            let admit_peer = |owner: &mut Owner| {
                owner.install_grant(PEER, 20);
                assert!(owner.access(PEER, 0, 4).is_none());
                let own_response = owner.stage(PEER, &binding, 0, b"abcd").unwrap();
                owner.commit(own_response.compare()).unwrap();
            };
            let mut owner = enrolled(limit);
            owner.install_grant(READER, 20);
            owner.install_grant(3, 20);
            fill(&mut owner, READER, 0, b"abcd").unwrap();
            admit_peer(&mut owner);
            for _ in 0..4 {
                let small = owner.access(READER, 1, 3).unwrap();
                let prior = owner.prepare(owner.hold(PEER, 0, 4).unwrap()).unwrap();
                let pending = owner.stage(PEER, &binding, 4, b"ef").unwrap().compare();
                admit_peer(&mut owner);
                assert_eq!(owner.deliver(small).unwrap(), b"bc");
                assert!(owner.finish(prior).is_none());
                assert_eq!(owner.commit(pending), Err(Error::Stale));
                assert!(owner.access(PEER, 0, 6).is_none());
            }

            let saving = if limit > 0 && path == 1 { 4 } else { 0 };
            assert_eq!(owner.logical.stats().1.total(), retained);
            assert_eq!(owner.physical.stats().1.total(), retained - saving);

            // One byte short denies the copy and LRU promotion in every
            // arm. At the exact logical peak both must succeed.
            owner.resize(copy_peak - 1);
            assert!(owner.access(READER, 0, 4).is_none());
            assert_eq!(owner.order, [READER, PEER]);
            owner.resize(copy_peak);
            let pin = owner.access(READER, 0, 4).unwrap();
            assert_eq!(owner.logical.stats().1.total(), copy_peak);
            assert_eq!(owner.physical.stats().1.total(), copy_peak - saving);
            assert_eq!(owner.order, [PEER, READER]);
            assert_eq!(owner.deliver(pin).unwrap(), b"abcd");

            // A third file needs two metadata charges, its own bytes and
            // comparison headroom. Evict the peer before retrying the fill.
            owner.resize(retained + 2 * OVERHEAD + 4 + 4 - 1);
            assert_eq!(fill(&mut owner, 3, 4, b"efgh"), Err(Error::Full));
            assert_eq!(owner.evict_oldest(), Some(PEER));
            fill(&mut owner, 3, 4, b"efgh").unwrap();
            assert!(owner.access(PEER, 0, 4).is_none());
            let pin = owner.access(READER, 0, 4).unwrap();
            assert_eq!(owner.deliver(pin).unwrap(), b"abcd");
        }
    }
}
