//! A9 preflight. Only the two enrolled readers may see each other's occupancy.
use super::super::super::{Operation, PeerState, OVERHEAD};
use super::super::dispatch::Enrollment::{Independent, MutualOccupancy};
use super::super::Arc;
use super::{unchanged, Binding, Data, Error, Host, Lease, Provider, Validate};
use Operation::{BodyComparison, BodySwap, CandidateProbe};

#[path = "isolation/contrast.rs"]
mod contrast;
#[path = "isolation/plan.rs"]
mod plan;
#[path = "isolation/screen.rs"]
mod screen;

const FILE: u64 = 2 * OVERHEAD + 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Demand {
    Revoked,
    Cold,
    Warm,
}

// Both group readers fetch their own complete range, including when
// the second comparison replaces a backing. The unrelated pair uses
// the same bytes and prices under a different path.
fn prepare(limit: usize, state: PeerState) -> (Host, Arc<()>) {
    let file = Binding::approved();
    let peer = if matches!(state, PeerState::Unrelated) {
        Binding { path: 2, ..file }
    } else {
        file
    };
    let member = (peer, MutualOccupancy(file.revision));
    let (mut group, [first, second, outsider]) =
        Host::with_policy(limit, file.revision, [member, member, (file, Independent)]);
    let members = [first, second].map(|reader| group.issue(&reader, &peer).unwrap());
    if !matches!(state, PeerState::Absent) {
        for (index, opened) in members.iter().enumerate() {
            let mut provider = Provider {
                next: Some(Ok(peer)),
                ..Provider::default()
            };
            let mut events = Vec::new();
            let bytes = Lease::new(opened)
                .read_observed(&mut group, &mut provider, 0..4, |op| events.push(op))
                .unwrap();
            assert_eq!(bytes, b"abcd");
            assert_eq!(provider.calls, [Data(0..4, None)]);
            let mut expected = vec![CandidateProbe];
            if index == 1 {
                expected.push(BodyComparison);
                if limit == 2 {
                    expected.push(BodySwap);
                }
            }
            assert_eq!(events, expected);
        }
        let saving = if limit == 2 { 4 } else { 0 };
        assert_eq!(group.owner.logical.stats().1.total(), 2 * FILE);
        assert_eq!(group.owner.physical.stats().1.total(), 2 * FILE - saving);
        if matches!(state, PeerState::Evicted) {
            assert_eq!(group.owner.evict_oldest(), Some(0));
            assert_eq!(group.owner.evict_oldest(), Some(1));
            empty(&group);
        }
    }
    (group, outsider)
}

fn empty(host: &Host) {
    for book in [&host.owner.logical, &host.owner.physical, &host.owner.pins] {
        assert_eq!(book.snapshot(), []);
    }
}

fn independent(context: &Arc<()>, demand: Demand) {
    let file = Binding::approved();
    let mut private = Host::private_for(context, [file], 32_768, 32);
    assert_eq!(private.owner.limit, None);
    assert_eq!(private.grant_calls, 0);
    let opened = private.issue(context, &file).unwrap();
    match demand {
        Demand::Warm => opened.acquire(&mut private.owner),
        Demand::Revoked => private.owner.revoke(0),
        Demand::Cold => {}
    }
    let mut provider = Provider::default();
    let mut events = Vec::new();
    let mut lease = Lease::new(&opened);
    for _ in 0..2 {
        let mut read =
            |host: &mut Host| lease.read_observed(host, &mut provider, 0..4, |op| events.push(op));
        if matches!(demand, Demand::Revoked) {
            unchanged(&mut private, |host| {
                assert_eq!(read(host), Err(Error::Denied));
            });
        } else {
            assert_eq!(read(&mut private).unwrap(), b"abcd");
        }
        assert_eq!(events, [], "{demand:?}");
    }
    match demand {
        Demand::Cold => assert_eq!(provider.calls, [Data(0..4, None)]),
        Demand::Warm => assert_eq!(provider.calls, [Validate]),
        Demand::Revoked => assert_eq!(provider.calls, []),
    }
    if !matches!(demand, Demand::Revoked) {
        assert_eq!(private.owner.logical.stats().1.total(), FILE);
        assert_eq!(private.owner.physical.stats().1.total(), FILE);
        assert_eq!(private.owner.evict_oldest(), Some(0));
    }
    empty(&private);
}

fn verify_private(group: &mut Host, outsider: &Arc<()>, demand: Demand) {
    unchanged(group, |host| {
        assert!(host
            .route(outsider, &Binding::approved())
            .unwrap()
            .is_none());
        assert!(!host.owner.grants.permits(2));
        independent(outsider, demand);
    });
}

#[test]
fn a9_independent_requests_never_probe_an_enrolled_group() {
    for limit in [0, 2] {
        for state in [
            PeerState::Absent,
            PeerState::Matching,
            PeerState::Unrelated,
            PeerState::Evicted,
        ] {
            let (mut group, outsider) = prepare(limit, state);
            for demand in [Demand::Cold, Demand::Warm, Demand::Revoked] {
                verify_private(&mut group, &outsider, demand);
            }
            group.close_group();
            empty(&group);
        }
    }
}
