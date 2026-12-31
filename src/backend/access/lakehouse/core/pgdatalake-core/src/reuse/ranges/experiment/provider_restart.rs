//! The scripted provider supplies a binding or an error. No HTTP
//! behavior or positive validation-age cache is modeled here.
use super::super::super::OVERHEAD;
use super::super::DEADLINE;
use super::{unchanged, Binding, Data, Error, Host, Lease, Provider, Request, Validate};

#[derive(Clone, Copy)]
enum Demand {
    Cold,
    Warm,
    Evicted,
}

impl Demand {
    fn request(self, generation: u64) -> Request {
        match self {
            Self::Warm => Validate,
            Self::Cold | Self::Evicted => Data(0..4, Some(generation)),
        }
    }
}

#[test]
fn only_an_independent_lease_can_retry_after_a_failed_resume() {
    let file = Binding::approved();
    for limit in [0, 2] {
        for demand in [Demand::Cold, Demand::Warm, Demand::Evicted] {
            for response in [
                Err(Error::Denied),
                Err(Error::Cancelled),
                Ok(Binding {
                    generation: 2,
                    ..file
                }),
                Ok(Binding { tag: 2, ..file }),
                Ok(Binding {
                    proof_current: false,
                    ..file
                }),
            ] {
                retry(limit, demand, response);
            }
        }
    }
}

fn retry(limit: usize, demand: Demand, response: Result<Binding, Error>) {
    let file = Binding::approved();
    let (mut host, [reader, peer]) = Host::new(limit);
    let old = host.issue(&reader, &file).unwrap();
    old.acquire(&mut host.owner);
    host.owner.restart();
    let sibling = host.issue(&peer, &file).unwrap();
    sibling.acquire(&mut host.owner);
    let opened = host.issue(&reader, &file).unwrap();
    let mut lease = Lease::resume(&opened, &file).unwrap();
    let mut provider = Provider::default();
    match demand {
        Demand::Cold => {}
        Demand::Warm => opened.acquire(&mut host.owner),
        Demand::Evicted => {
            assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
            assert_eq!(provider.calls, [Data(0..4, Some(file.generation))]);
            provider.calls.clear();
            host.owner.retire(0, 0);
        }
    }

    // A failed validation or conditional read cannot even transiently
    // acquire a peer's bytes. Cancellation keeps its original error.
    let expected = if matches!(response, Err(Error::Cancelled)) {
        Error::Cancelled
    } else {
        Error::Denied
    };
    provider.next = Some(response);
    unchanged(&mut host, |h| {
        assert_eq!(lease.read(h, &mut provider, 0..4), Err(expected));
        assert_eq!(lease.read(h, &mut provider, 0..4), Err(Error::Denied));
    });
    assert_eq!(provider.calls, [demand.request(file.generation)]);
    provider.calls.clear();

    // The registration is still live. A separate lease can validate
    // or refill, but that success cannot revive the failed lease.
    let mut retry = Lease::resume(&opened, &file).unwrap();
    assert_eq!(retry.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
    unchanged(&mut host, |h| {
        assert_eq!(lease.read(h, &mut provider, 0..4), Err(Error::Denied));
    });
    assert_eq!(provider.calls, [demand.request(file.generation)]);
    let peer_hit = sibling.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    assert_eq!(host.owner.deliver(peer_hit).unwrap(), b"abcd");
}

#[test]
fn a_late_matching_response_cannot_extend_the_reissued_grant() {
    let file = Binding::approved();
    for at in [DEADLINE, DEADLINE + 1] {
        let (mut host, [reader, _]) = Host::new(2);
        let old = host.issue(&reader, &file).unwrap();
        old.acquire(&mut host.owner);
        host.owner.advance_to(DEADLINE - 1);
        host.owner.restart();
        let current = host.issue(&reader, &file).unwrap();
        let mut lease = Lease::resume(&current, &file).unwrap();
        let mut provider = Provider::default();
        assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");

        // Hold the matching provider result between dispatch and
        // staging. The second range was never visible to the reader.
        let (proof, bytes) = provider.data(4..8, Some(file.generation)).unwrap();
        host.owner.advance_to(at);
        unchanged(&mut host, |h| {
            assert_eq!(
                current.response(&h.owner, &proof, 4, bytes).err(),
                Some(Error::Denied)
            );
            assert_eq!(lease.read(h, &mut provider, 0..4), Err(Error::Denied));
            assert_eq!(h.issue(&reader, &file).err(), Some(Error::Denied));
        });
        assert_eq!(
            provider.calls,
            [
                Data(0..4, Some(file.generation)),
                Data(4..8, Some(file.generation))
            ]
        );
        assert_eq!(host.owner.physical.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn optional_retention_shortfalls_do_not_end_verified_reads() {
    for limit in [0, 2] {
        let (mut host, [reader, _]) = Host::new(limit);
        let file = Binding::approved();
        let opened = host.issue(&reader, &file).unwrap();
        let mut lease = Lease::resume(&opened, &file).unwrap();
        let mut provider = Provider::default();

        // Refuse first the header, then the last byte of comparison
        // headroom after funding both records and the body.
        let retained = 2 * OVERHEAD + 4;
        for cap in [0, retained + 3] {
            host.owner.resize(cap);
            assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
            assert_eq!(opened.candidate(&host.owner), Ok(false));
            assert_eq!(host.owner.logical.receipts(), Vec::<u64>::new());
            assert_eq!(host.owner.physical.receipts(), Vec::<u64>::new());
        }
        host.owner.resize(retained + 4);
        assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
        assert_eq!(host.owner.logical.stats().1.total(), retained);
        assert_eq!(opened.candidate(&host.owner), Ok(true));

        // The resident range fits but a funded copy does not. Fetch
        // under the same pin and check the retained intersection.
        host.owner.resize(retained);
        assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
        assert_eq!(
            provider.calls,
            (0..4).map(|_| Data(0..4, Some(1))).collect::<Vec<_>>()
        );
        assert_eq!(host.owner.logical.stats().1.total(), retained);
        // A provider failure is terminal even if its error is also
        // used by the optional staging path.
        provider.next = Some(Err(Error::Full));
        assert_eq!(lease.read(&mut host, &mut provider, 0..4), Err(Error::Full));
        host.owner.resize(8192);
        assert_eq!(
            lease.read(&mut host, &mut provider, 0..4),
            Err(Error::Denied)
        );
        assert_eq!(provider.calls.len(), 5);
    }
}
