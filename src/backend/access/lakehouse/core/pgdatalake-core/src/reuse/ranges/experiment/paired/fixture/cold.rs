//! Pause a cold fill at comparison and settlement, outside the pilot.
use super::{drain, setup, Binding, Demand, Error, Peer, DATA, OVERHEAD, PEER, READER};
use std::sync::Arc;

#[test]
fn a_cold_match_can_compare_without_linking() {
    for limit in [0, 2] {
        for peer in [Peer::Resident, Peer::Unrelated] {
            let mut owner = setup(limit, peer, Demand::Cold);
            let binding = Binding::approved();
            assert!(owner
                .access_bound(READER, &binding, 0, 4)
                .unwrap()
                .is_none());
            let matching = peer == Peer::Resident;
            let linked = matching && limit == 2;
            let staged = owner.stage(READER, &binding, 0, DATA).unwrap();
            assert_eq!(
                staged.candidate.as_ref().map(|c| c.link),
                matching.then_some(linked)
            );
            // Observe identity without pinning either body past its release.
            let donor = Arc::as_ptr(&owner.files[&PEER].extents[&0].payload.body);
            let incoming = Arc::as_ptr(&staged.extents[&0].payload.body);
            assert_ne!(donor, incoming);
            let logical = owner.logical.snapshot();
            let physical = owner.physical.snapshot();
            assert_eq!(
                owner.logical.receipts(),
                [4, 4, 4, OVERHEAD, OVERHEAD, OVERHEAD, OVERHEAD]
            );
            assert_eq!(
                owner.physical.receipts(),
                [4, 4, OVERHEAD, OVERHEAD, OVERHEAD, OVERHEAD]
            );

            owner.physical.delay_releases(true);
            let compared = staged.compare();
            let installed = if linked { donor } else { incoming };
            assert_eq!(Arc::as_ptr(&compared.0.extents[&0].payload.body), installed);
            if let Some(candidate) = &compared.0.candidate {
                assert_eq!(
                    Arc::as_ptr(&candidate.body),
                    if linked { incoming } else { donor }
                );
            }
            assert_eq!(owner.physical.pending(), Vec::<u64>::new());
            assert_eq!(owner.logical.pending(), Vec::<u64>::new());
            owner.commit(compared).unwrap();
            assert_eq!(
                Arc::as_ptr(&owner.files[&READER].extents[&0].payload.body),
                installed
            );
            // Only a swap retires a body. All arms retire comparison credit.
            assert_eq!(owner.logical.snapshot(), logical);
            assert_eq!(owner.physical.snapshot(), physical);
            assert_eq!(owner.logical.pending(), [4]);
            assert!(owner.logical.pending_releases().is_empty());
            assert_eq!(owner.physical.pending(), vec![4; usize::from(linked)]);
            owner.physical.delay_releases(false);
            assert_eq!(owner.physical.retry_releases(), usize::from(linked));
            assert_eq!(owner.logical.snapshot().len(), 6);
            assert_eq!(owner.physical.snapshot().len(), 6 - usize::from(linked));

            let pin = owner.access_bound(READER, &binding, 0, 4).unwrap().unwrap();
            assert_eq!(owner.deliver(pin).unwrap(), DATA);
            drain(owner);
        }
    }
}

#[test]
fn a_contradiction_detects_the_comparison_even_at_zero_fanout() {
    for peer in [Peer::Resident, Peer::Unrelated] {
        let mut owner = setup(0, peer, Demand::Cold);
        let staged = owner
            .stage(READER, &Binding::approved(), 0, b"abcX")
            .unwrap();
        let result = owner.commit(staged.compare());
        if peer == Peer::Resident {
            assert_eq!(result, Err(Error::Conflict));
            assert!(!owner.files.contains_key(&READER));
            assert!(matches!(
                owner.access_bound(PEER, &Binding::approved(), 0, 4),
                Err(Error::Conflict)
            ));
        } else {
            result.unwrap();
            let pin = owner.hold(READER, 0, 4).unwrap();
            assert_eq!(owner.deliver(pin).unwrap(), b"abcX");
        }
        drain(owner);
    }
}
