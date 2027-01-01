//! One scoped request per fresh owner. Only the request crosses the
//! observation boundary. Grants, peer state and checks stay outside.
use super::super::{fill, Binding, Error, Operation, Owner, OVERHEAD};
use super::{Demand, Peer};
use std::sync::Arc;

mod cold;
mod retirement;
mod warm;
mod work;

const READER: u8 = 1;
const PEER: u8 = 2;
const DATA: &[u8; 4] = b"abcd";

fn request(owner: &mut Owner) -> Result<(bool, Vec<u8>), Error> {
    request_with(owner, |_| {})
}

pub(super) fn request_with(
    owner: &mut Owner,
    mut observe: impl FnMut(Operation),
) -> Result<(bool, Vec<u8>), Error> {
    let binding = Binding::approved();
    let lookup = |o: &mut Owner| o.access_bound(READER, &binding, 0, 4);
    let (cold, pin) = if let Some(pin) = lookup(owner)? {
        (false, pin)
    } else {
        // The four bytes stand for this reader's own verified response.
        let pending = owner.stage_observed(READER, &binding, 0, DATA, &mut observe)?;
        owner.commit(pending.compare_observed(&mut observe))?;
        (true, lookup(owner)?.ok_or(Error::Full)?)
    };
    Ok((cold, owner.deliver(pin).ok_or(Error::Stale)?))
}

pub(super) fn setup(limit: usize, peer: Peer, demand: Demand) -> Owner {
    let mut owner = Owner::explicit_hosted(16_384, 32, 25).unwrap();
    owner.set_limit(limit);
    owner.install_grant(PEER, 10);
    if peer != Peer::Absent {
        let binding = Binding {
            path: if peer == Peer::Unrelated { 2 } else { 1 },
            ..Binding::approved()
        };
        let pending = owner.stage(PEER, &binding, 0, DATA).unwrap();
        owner.commit(pending.compare()).unwrap();
        if peer == Peer::Evicted {
            assert_eq!(owner.evict_oldest(), Some(PEER));
        }
    }
    if demand != Demand::Denied {
        owner.install_grant(READER, 10);
        if demand == Demand::Warm {
            fill(&mut owner, READER, 0, DATA).unwrap();
        }
    }
    owner
}

pub(super) fn run<T>(
    limit: usize,
    peer: Peer,
    demand: Demand,
    measure: impl FnOnce(&mut dyn FnMut()) -> T,
) -> T {
    run_with_padding(limit, peer, demand, false, measure)
}

pub(super) fn run_with_padding<T>(
    limit: usize,
    peer: Peer,
    demand: Demand,
    pad: bool,
    measure: impl FnOnce(&mut dyn FnMut()) -> T,
) -> T {
    assert!(
        !pad || (demand == Demand::Warm && peer == Peer::Resident),
        "padding is only for the linked warm control"
    );
    let mut owner = setup(limit, peer, demand);
    let padding = pad.then(|| owner.physical.reserve(4).unwrap());
    if pad {
        let retained = 2 * (2 * OVERHEAD + 4);
        assert_eq!(owner.logical.stats().1.total(), retained);
        assert_eq!(owner.physical.stats().1.total(), retained);
    }
    let state = |o: &Owner| (o.order.clone(), o.logical.snapshot(), o.physical.snapshot());
    // Expose even transient credit taken by a denied request.
    let before = state(&owner);
    if demand == Demand::Denied {
        delay_denied(&owner, true);
    }
    let revision = Arc::clone(&owner.revision);
    let mut outcome = None;
    let mut calls = 0;
    let sample = measure(&mut || {
        calls += 1;
        outcome = Some(request(&mut owner));
    });
    assert_eq!(calls, 1);
    let result = outcome.unwrap();
    if demand == Demand::Denied {
        delay_denied(&owner, false);
        assert_eq!(result, Err(Error::Denied));
        assert_eq!(state(&owner), before);
        assert!(Arc::ptr_eq(&owner.revision, &revision));
    } else {
        let (cold, bytes) = result.unwrap();
        assert_eq!(cold, demand == Demand::Cold);
        assert_eq!(bytes, DATA);
    }

    let resident = matches!(peer, Peer::Resident | Peer::Unrelated);
    let files = u64::from(resident) + u64::from(demand != Demand::Denied);
    let logical = files * (2 * OVERHEAD + 4);
    let linked = limit > 1 && peer == Peer::Resident && demand != Demand::Denied;
    assert_eq!(owner.logical.stats().1.total(), logical);
    assert_eq!(
        owner.physical.stats().1.total(),
        logical - 4 * u64::from(linked) + 4 * u64::from(pad)
    );
    drop(padding);
    drain(owner);
    sample
}

pub(super) fn delay_denied(owner: &Owner, enabled: bool) {
    for book in [&owner.logical, &owner.physical, &owner.pins] {
        book.delay_releases(enabled);
    }
}

pub(super) fn drain(mut owner: Owner) {
    owner.discard(READER);
    owner.discard(PEER);
    for book in [&owner.logical, &owner.physical, &owner.pins] {
        assert_eq!(book.snapshot(), Vec::new());
    }
}

#[test]
fn equal_peer_load_links_only_the_matching_path() {
    for peer in [Peer::Resident, Peer::Unrelated] {
        run(2, peer, Demand::Cold, |request| request());
    }
}
