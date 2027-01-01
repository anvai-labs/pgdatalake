//! Replay the same four bytes from equal and distinct file identities.
//! Observe each request and both books before moving to the next reader.
use super::super::super::OVERHEAD;
use super::{Binding, Data, Host, Lease, Provider, Validate};

const LIMIT: usize = 8;

#[test]
fn each_grant_fetches_and_validates_its_own_bytes_across_the_link_limit() {
    for limit in [0, LIMIT] {
        for unique in [false, true] {
            observe(limit, unique);
        }
    }
}

fn observe(limit: usize, unique: bool) {
    let files: [_; LIMIT + 1] = std::array::from_fn(|i| Binding {
        path: if unique { i as u64 + 1 } else { 1 },
        ..Binding::approved()
    });
    let (mut host, readers) = Host::with_enrolled_files(limit, files);
    for (i, file) in files.iter().enumerate() {
        if unique && i > 0 {
            assert_eq!(
                host.issue(&readers[i], &files[0]).err(),
                Some(super::Error::Denied)
            );
        }
        let opened = host.issue(&readers[i], file).unwrap();
        let mut lease = Lease::new(&opened);
        let mut provider = Provider {
            next: Some(Ok(*file)),
            ..Provider::default()
        };
        for _ in 0..2 {
            assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
        }
        assert_eq!(provider.calls, [Data(0..4, None)]);
        provider.next = Some(Ok(*file));
        assert_eq!(
            Lease::new(&opened)
                .read(&mut host, &mut provider, 0..4)
                .unwrap(),
            b"abcd"
        );
        assert_eq!(provider.calls, [Data(0..4, None), Validate]);

        let n = i + 1;
        let bodies = if unique || limit == 0 {
            n
        } else {
            1 + n.saturating_sub(limit)
        };
        let (logical, used, _) = host.owner.logical.stats();
        let (physical, backing, _) = host.owner.physical.stats();
        let metadata = 2 * n as u64 * OVERHEAD;
        assert_eq!(logical, 3 * n);
        assert_eq!(physical, 2 * n + bodies);
        assert_eq!(used.total(), metadata + 4 * n as u64);
        assert_eq!(backing.total(), metadata + 4 * bodies as u64);
        assert_eq!(host.grant_calls, n + if unique { i } else { 0 });
    }
}

#[test]
fn concurrent_first_publishers_recheck_the_winning_bytes() {
    for limit in [0, 2] {
        for mismatch in [false, true] {
            compete(limit, mismatch);
        }
    }
}

fn compete(limit: usize, mismatch: bool) {
    use std::sync::{Barrier, Mutex};
    let file = Binding::approved();
    let (mut host, readers) = Host::new(limit);
    let grants = readers.map(|reader| host.issue(&reader, &file).unwrap());
    let data = [b"abcd", if mismatch { b"abcX" } else { b"abcd" }];
    let race = Barrier::new(2);
    let book = Mutex::new(&mut host.owner);
    // Both independently checked responses precede any publication.
    // No wait or comparison holds the directory lock.
    let plans = [0, 1].map(|i| {
        grants[i]
            .response(&book.lock().unwrap(), &file, 0, data[i])
            .unwrap()
    });
    let results = std::thread::scope(|threads| {
        let workers = plans.map(|plan| {
            threads.spawn(|| {
                race.wait();
                let compared = plan.compare();
                book.lock().unwrap().commit(compared)
            })
        });
        workers.map(|worker| worker.join().unwrap())
    });
    let retry = match results {
        [Ok(()), Err(super::Error::Stale)] => 1,
        [Err(super::Error::Stale), Ok(())] => 0,
        other => panic!("expected a single winner, got {other:?}"),
    };
    assert_eq!(host.owner.logical.stats().0, 3);
    assert_eq!(host.owner.physical.stats().0, 3);

    // Retry only publication of the already verified demand.
    let pending = grants[retry]
        .response(&host.owner, &file, 0, data[retry])
        .unwrap();
    let result = host.owner.commit(pending.compare());
    if mismatch {
        assert_eq!(result, Err(super::Error::Conflict));
        for grant in &grants {
            assert_eq!(grant.candidate(&host.owner), Err(super::Error::Conflict));
        }
    } else {
        assert_eq!(result, Ok(()));
        assert_eq!(host.owner.logical.stats().0, 6);
        assert_eq!(
            host.owner.physical.stats().0,
            if limit == 0 { 6 } else { 5 }
        );
        for grant in &grants {
            let pin = grant.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
            assert_eq!(host.owner.deliver(pin).unwrap(), b"abcd");
        }
    }
    for scope in [0, 1] {
        host.owner.discard(scope);
    }
    assert_eq!(host.owner.logical.stats().0, 0);
    assert_eq!(host.owner.physical.stats().0, 0);
}

#[test]
fn even_a_known_context_cannot_enroll_an_ineligible_file() {
    let good = Binding::approved();
    for file in [
        Binding {
            data_age: 1,
            ..good
        },
        Binding {
            transform: 1,
            ..good
        },
        Binding {
            domain: None,
            ..good
        },
        Binding {
            proof_current: false,
            ..good
        },
        Binding { tag: 0, ..good },
    ] {
        let (mut host, [reader]) = Host::with_enrolled_files(LIMIT, [file]);
        assert_eq!(host.issue(&reader, &file).err(), Some(super::Error::Denied));
        assert!(!host.owner.grants.permits(0));
    }
}
