//! Occupancy consent is separate from whole-file authority.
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
