//! Occupancy consent is separate from whole-file authority.
use super::super::super::{funding::Release, Operation};
use super::super::dispatch::Enrollment::{Independent, MutualOccupancy};
use super::super::{denied, Arc, DEADLINE};
use super::{unchanged, Binding, Data, Error, Host, Lease, Provider};

#[test]
fn only_the_enrolled_pair_enters_the_owner() {
    let file = Binding::approved();
    let member = (file, MutualOccupancy(file.revision));
    let (mut host, [a, b, outsider]) =
        Host::with_policy(2, file.revision, [member, member, (file, Independent)]);

    // Exercise the same authorized outsider on an empty owner, beside
    // each fill, under debt and after a conflict inside the group.
    let isolated = |host: &mut Host| {
        unchanged(host, |h| {
            assert!(h.route(&outsider, &file).unwrap().is_none());
            assert_eq!(h.issue(&outsider, &file).err(), Some(Error::Denied));
            assert_eq!(h.owner.grants.generation(2), 0);
            assert!(!h.owner.grants.permits(2));
        });
    };
    isolated(&mut host);
    for context in [&a, &b] {
        let opened = host.issue(context, &file).unwrap();
        let mut provider = Provider::default();
        let mut lease = Lease::new(&opened);
        for _ in 0..2 {
            assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
        }
        assert_eq!(provider.calls, [Data(0..4, None)]);
        isolated(&mut host);
    }
    assert_eq!(host.owner.logical.stats().0, 6);
    assert_eq!(host.owner.physical.stats().0, 5);
    host.owner.resize(1);
    isolated(&mut host);
    host.owner.resize(32_768);
    let second = host.issue(&b, &file).unwrap();
    let conflict = second.response(&host.owner, &file, 0, b"abcX").unwrap();
    assert_eq!(host.owner.commit(conflict.compare()), Err(Error::Conflict));
    assert_eq!(host.route(&a, &file).err(), Some(Error::Conflict));
    isolated(&mut host);
}

#[test]
fn a_file_grant_or_a_group_label_alone_cannot_enroll_a_reader() {
    let file = Binding::approved();
    for other in [
        Binding { tenant: 2, ..file },
        Binding {
            database: 2,
            ..file
        },
        Binding {
            installation: 2,
            ..file
        },
        Binding {
            key_authority: 2,
            ..file
        },
        Binding {
            domain: Some(2),
            ..file
        },
        Binding { root: 2, ..file },
        Binding {
            domain: None,
            ..file
        },
        Binding {
            data_age: 1,
            ..file
        },
        Binding {
            transform: 1,
            ..file
        },
        Binding {
            revision: 2,
            ..file
        },
    ] {
        let (mut host, [foreign, stale]) = Host::with_policy(
            2,
            1,
            [(other, MutualOccupancy(1)), (file, MutualOccupancy(2))],
        );
        unchanged(&mut host, |h| {
            assert!(h.route(&foreign, &other).unwrap().is_none());
            assert!(h.route(&stale, &file).unwrap().is_none());
            assert_eq!(h.route(&foreign, &file).err(), Some(Error::Denied));
            assert_eq!(h.route(&Arc::new(()), &file).err(), Some(Error::Denied));
        });
    }
}

#[test]
fn isolated_routing_never_recovers_a_denial() {
    let file = Binding::approved();
    let weak = Binding { tag: 0, ..file };
    let (mut host, [revoked, expired, invalid]) = Host::with_policy(
        2,
        1,
        [
            (file, Independent),
            (file, Independent),
            (weak, Independent),
        ],
    );
    host.owner.revoke(0);
    assert_eq!(host.route(&revoked, &file).err(), Some(Error::Denied));
    assert_eq!(host.route(&invalid, &weak).err(), Some(Error::Denied));
    host.owner.advance_to(DEADLINE);
    assert_eq!(host.route(&expired, &file).err(), Some(Error::Denied));
}

#[test]
fn closing_the_group_fences_both_publication_and_delivery() {
    let file = Binding::approved();
    let (mut host, [a, b]) = Host::new(2);
    let opened = host.issue(&a, &file).unwrap();
    opened.acquire(&mut host.owner);
    let pin = opened.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    let copy = host.owner.prepare(pin).unwrap();
    let peer = host.issue(&b, &file).unwrap();
    let staged = peer
        .response(&host.owner, &file, 0, b"abcd")
        .unwrap()
        .compare();
    host.close_group();
    denied(&mut host, &opened);
    denied(&mut host, &peer);
    assert_eq!(host.route(&a, &file).err(), Some(Error::Denied));
    assert_eq!(host.owner.commit(staged), Err(Error::Denied));
    assert!(host.owner.finish(copy).is_none());
    let next = Binding {
        revision: 2,
        ..file
    };
    let (mut replacement, [fresh, removed]) =
        Host::with_policy(2, 2, [(next, MutualOccupancy(2)), (next, Independent)]);
    assert_eq!(replacement.route(&a, &next).err(), Some(Error::Denied));
    assert!(replacement.route(&removed, &next).unwrap().is_none());
    let current = replacement.issue(&fresh, &next).unwrap();
    assert_eq!(current.candidate(&replacement.owner), Ok(false));
    denied(&mut replacement, &opened);
    for book in [&host.owner.logical, &host.owner.physical, &host.owner.pins] {
        assert_eq!(book.snapshot(), Vec::new());
    }
}

#[test]
fn deny_incomplete_pins_before_selecting_either_route() {
    let file = Binding::approved();
    let deny = |pin: Binding| {
        for enrollment in [Independent, MutualOccupancy(1), MutualOccupancy(2)] {
            let (mut host, [context]) = Host::with_policy(2, 1, [(pin, enrollment)]);
            unchanged(&mut host, |h| {
                assert_eq!(
                    h.route(&context, &pin).err(),
                    Some(Error::Denied),
                    "{pin:?}"
                );
                assert_eq!(h.owner.grants.generation(0), 0);
            });
        }
    };
    macro_rules! unknown {
        ($($field:ident),+) => {
            $(deny(Binding { $field: 0, ..file });)+
        };
    }
    unknown!(
        path,
        bucket,
        installation,
        database,
        tenant,
        key_authority,
        revision,
        catalog,
        server,
        table,
        snapshot,
        schema,
        provider,
        endpoint,
        region,
        addressing,
        root,
        generation,
        tag,
        len,
        representation,
        encoding
    );
    deny(Binding {
        domain: Some(0),
        ..file
    });
    deny(Binding {
        proof_current: false,
        ..file
    });
}

#[derive(Clone, Copy)]
enum Stop {
    Cancel,
    Expire,
    Replace,
}

#[test]
fn private_work_survives_group_cancellation_expiry_and_roster_replacement() {
    for limit in [0, 2] {
        for stop in [Stop::Cancel, Stop::Expire, Stop::Replace] {
            interrupted_group(limit, stop);
        }
    }
}

fn interrupted_group(limit: usize, stop: Stop) {
    let file = Binding::approved();
    let (mut private, reader) = Host::private([file], 32_768, 32);
    let opened = private.issue(&reader, &file).unwrap();
    opened.acquire(&mut private.owner);
    let pin = opened.lookup(&mut private.owner, 0, 4).unwrap().unwrap();
    let ready = private.owner.prepare(pin).unwrap();
    let extension = opened
        .response(&private.owner, &file, 4, b"efgh")
        .unwrap()
        .compare();

    let (mut group, [a, b]) = Host::new(limit);
    let donor = group.issue(&a, &file).unwrap();
    let peer = group.issue(&b, &file).unwrap();
    donor.acquire(&mut group.owner);
    let mut pin = donor.lookup(&mut group.owner, 0, 4).unwrap().unwrap();
    let cancel_copy = pin.cancellation.handle();
    let copy = group.owner.prepare(pin).unwrap();
    let mut pending = peer.response(&group.owner, &file, 0, b"abcd").unwrap();
    let cancel_fill = pending.cancellation.handle();
    let mut swapped = false;
    let compared = pending.compare_observed(|op| swapped |= op == Operation::BodySwap);
    assert_eq!(swapped, limit == 2);
    let logical = group.owner.logical.snapshot();
    let physical = group.owner.physical.snapshot();
    group.owner.physical.delay_releases(true);
    let expected = match stop {
        Stop::Cancel => {
            assert!(cancel_copy.cancel());
            assert!(cancel_fill.cancel());
            Error::Cancelled
        }
        Stop::Expire => {
            group.owner.advance_to(DEADLINE);
            Error::Denied
        }
        Stop::Replace => {
            group.close_group();
            Error::Denied
        }
    };
    assert!(group.owner.finish(copy).is_none());
    assert_eq!(group.owner.commit(compared), Err(expected));
    assert_eq!(group.owner.pins.snapshot(), []);
    if matches!(stop, Stop::Cancel) {
        assert_eq!(donor.candidate(&group.owner), Ok(true));
        assert_eq!(peer.candidate(&group.owner), Ok(false));
    } else {
        assert_eq!(donor.candidate(&group.owner), Err(Error::Denied));
        assert_eq!(peer.candidate(&group.owner), Err(Error::Denied));
    }

    // An independent reader already has both operations in flight. Neither
    // operation needs the group's outstanding releases to settle.
    assert_eq!(private.owner.finish(ready).unwrap(), b"abcd");
    private.owner.commit(extension).unwrap();
    let mut provider = Provider::default();
    let bytes = Lease::new(&opened)
        .read(&mut private, &mut provider, 0..8)
        .unwrap();
    assert_eq!(bytes, b"abcdefgh");
    assert_eq!(provider.calls, [super::Validate]);
    assert_eq!(private.owner.evict_oldest(), Some(0));
    drained(&private);

    assert_eq!(group.owner.logical.snapshot(), logical);
    assert_eq!(group.owner.physical.snapshot(), physical);
    let refunds = if matches!(stop, Stop::Cancel) {
        4 // Peer header, extent, incoming body and the donor's copy.
    } else {
        physical.len()
    };
    let messages = group.owner.physical.pending_releases();
    assert_eq!(messages.len(), refunds);
    group.owner.physical.delay_releases(false);
    assert_eq!(group.owner.physical.retry_releases(), refunds);
    assert_eq!(group.owner.physical.retry_releases(), 0);
    if matches!(stop, Stop::Cancel) {
        let hit = donor.lookup(&mut group.owner, 0, 4).unwrap().unwrap();
        assert_eq!(group.owner.deliver(hit).unwrap(), b"abcd");
        assert_eq!(group.owner.evict_oldest(), Some(0));
    }
    drained(&group);
    if matches!(stop, Stop::Replace) {
        replacement(limit, &a, messages);
    }
}

// Replay only after the old group drains and a new revision has its own
// live receipts. Even the same file needs a fresh context and first fill.
fn replacement(limit: usize, old: &Arc<()>, messages: Vec<Release>) {
    let next = Binding {
        revision: 2,
        ..Binding::approved()
    };
    let (mut group, [fresh, removed]) =
        Host::with_policy(limit, 2, [(next, MutualOccupancy(2)), (next, Independent)]);
    assert_eq!(group.route(old, &next).err(), Some(Error::Denied));
    assert!(group.route(&removed, &next).unwrap().is_none());
    let opened = group.issue(&fresh, &next).unwrap();
    let mut provider = Provider {
        next: Some(Ok(next)),
        ..Provider::default()
    };
    let mut lease = Lease::new(&opened);
    assert_eq!(
        lease.read(&mut group, &mut provider, 0..4).unwrap(),
        b"abcd"
    );
    let retained = group.owner.physical.snapshot();
    assert_eq!(retained.len(), 3);
    for message in messages {
        assert_eq!(message.acknowledge(), Ok(false));
    }
    assert_eq!(group.owner.physical.snapshot(), retained);
    assert_eq!(
        lease.read(&mut group, &mut provider, 0..4).unwrap(),
        b"abcd"
    );
    assert_eq!(provider.calls, [Data(0..4, None)]);
    assert_eq!(group.owner.evict_oldest(), Some(0));
    drained(&group);
}

fn drained(host: &Host) {
    for book in [&host.owner.logical, &host.owner.physical, &host.owner.pins] {
        assert_eq!(book.snapshot(), []);
    }
}
