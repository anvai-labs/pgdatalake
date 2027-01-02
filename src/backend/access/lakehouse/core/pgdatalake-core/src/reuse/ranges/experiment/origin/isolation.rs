//! A9 control for host denial versus a conditional provider refusal.
//! The Reader makes real loopback requests. The two ledgers and contexts
//! belong to the synthetic hosts. No origin response grants enrollment.
use super::*;
use crate::reuse::ranges::{experiment::PeerState, OVERHEAD};
use crate::reuse::test_origin::Served;

fn group(origin: &Origin, peer: PeerState, other: Binding) -> Host {
    let file = if matches!(peer, PeerState::Unrelated) {
        other
    } else {
        Binding::approved()
    };
    let (mut group, readers) = Host::with_enrolled_files(2, [file; 2]);
    // Keep the roster and registration counts fixed even without any
    // residents. Align scope zero with the second private registration.
    group.issue(&readers[0], &file).unwrap();
    let opened = readers.map(|reader| group.issue(&reader, &file).unwrap());
    if !matches!(peer, PeerState::Absent) {
        // Each member first pays for its own conditional body. Both
        // resident cases then retain two edges to one four-byte payload.
        for issued in opened {
            let mark = origin.mark();
            let bytes = read(origin, &mut group, &issued, file, true).unwrap();
            assert_eq!(bytes, object(file).1[4..8]);
            request(origin, mark, file, false, 206);
        }
        assert_eq!(
            group.owner.logical.receipts(),
            [4, 4, OVERHEAD, OVERHEAD, OVERHEAD, OVERHEAD]
        );
        assert_eq!(
            group.owner.physical.receipts(),
            [4, OVERHEAD, OVERHEAD, OVERHEAD, OVERHEAD]
        );
    }
    if matches!(peer, PeerState::Evicted) {
        assert_eq!(group.owner.evict_oldest(), Some(0));
        assert_eq!(group.owner.evict_oldest(), Some(1));
    }
    if matches!(peer, PeerState::Absent | PeerState::Evicted) {
        assert_eq!(group.owner.logical.snapshot(), []);
        assert_eq!(group.owner.physical.snapshot(), []);
    }
    group
}

fn private_trace(origin: &Origin, group: &mut Host) -> Vec<Served> {
    let file = Binding::approved();
    let (mut host, reader) = Host::private([file], 32_768, 32);
    let old = host.issue(&reader, &file).unwrap();
    let current = host.issue(&reader, &file).unwrap();
    assert_eq!(host.owner.grants.generation(0), 2);
    assert_eq!(group.owner.grants.generation(0), 2);
    let start = origin.mark();
    for warm in [false, true] {
        assert_eq!(current.candidate(&host.owner), Ok(warm));
        let mark = origin.mark();
        unchanged(&mut host, |h| {
            assert!(matches!(
                read(origin, h, &old, file, true),
                Err(Failure::Owner(Error::Denied))
            ));
        });
        // Even when scope, file and generation numbers coincide, a
        // private handle has no authority in the group's owner epoch.
        assert!(matches!(
            read(origin, group, &current, file, true),
            Err(Failure::Owner(Error::Denied))
        ));
        assert_eq!(origin.mark(), mark);

        for status in [403, 412] {
            if status == 403 {
                origin.script(DATA, Answer::Status(status));
            } else {
                origin.replace(DATA, vec![b'x'; BODY.len()]);
            }
            let before = origin.mark();
            unchanged(&mut host, |h| {
                let result = read(origin, h, &current, file, true);
                assert!(matches!(
                    (status, result),
                    (403, Err(Failure::Provider(StorageError::ReadDenied(_))))
                        | (412, Err(Failure::Provider(StorageError::Precondition(_))))
                ));
            });
            request(origin, before, file, warm, status);
            origin.replace(DATA, BODY.to_vec());
            assert_eq!(current.candidate(&host.owner), Ok(warm));
        }

        let before = origin.mark();
        assert_eq!(
            read(origin, &mut host, &current, file, true).unwrap(),
            b"efgh"
        );
        request(origin, before, file, warm, 206);
    }
    assert_eq!(host.owner.evict_oldest(), Some(0));
    assert_eq!(host.owner.logical.snapshot(), []);
    assert_eq!(host.owner.physical.snapshot(), []);
    assert_eq!(host.owner.pins.snapshot(), []);
    origin.since(start)
}

#[test]
fn a9_private_denials_and_provider_failures_are_independent_of_group_state() {
    let other = Binding {
        path: 2,
        tag: 2,
        ..Binding::approved()
    };
    let (key, body) = object(other);
    assert_ne!(&body[4..8], &BODY[4..8]);
    let origin = Origin::start(
        BTreeMap::from([
            (DATA.into(), BODY.to_vec()),
            (format!("/fixture/{key}"), body),
        ]),
        METADATA,
    );
    let replay = |peer| {
        let mut group = group(&origin, peer, other);
        let mut trace = Vec::new();
        unchanged(&mut group, |g| trace = private_trace(&origin, g));
        group.close_group();
        assert_eq!(group.owner.logical.snapshot(), []);
        assert_eq!(group.owner.physical.snapshot(), []);
        trace
    };
    let absent = replay(PeerState::Absent);
    assert_eq!(absent.len(), 6);
    for peer in [
        PeerState::Matching,
        PeerState::Unrelated,
        PeerState::Evicted,
    ] {
        assert_eq!(replay(peer), absent);
    }
}
