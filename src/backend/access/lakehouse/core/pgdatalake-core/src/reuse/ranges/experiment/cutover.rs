//! Keep two prepared outputs and a comparison pinned across the same cutover.
use super::{fill, Binding, Error, Owner};
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy)]
enum Change {
    Revoke,
    ExpireAndRegrant,
    Restart,
}

#[test]
fn delayed_evidence_precedes_publication_and_delivery_after_cutover() {
    for limit in [0, 3] {
        for change in [Change::Revoke, Change::ExpireAndRegrant, Change::Restart] {
            for conflict in [false, true] {
                run(limit, change, conflict);
            }
        }
    }
}

fn run(limit: usize, change: Change, conflict: bool) {
    let mut owner = Owner::hosted(32_768, 32, 25).unwrap();
    owner.set_limit(limit);
    owner.install_grant(1, 10);
    for scope in [1, 2] {
        fill(&mut owner, scope, 0, b"abcd").unwrap();
    }
    let incoming = if conflict { b"abcX" } else { b"abcd" };
    let pending = owner.stage(3, &Binding::approved(), 0, incoming).unwrap();
    let prepared = [1, 2].map(|id| owner.prepare(owner.hold(id, 0, 4).unwrap()).unwrap());
    let directory = Mutex::new(owner);

    thread::scope(|threads| {
        // Only the coordinator waits for both workers. On unwind, dropping
        // either sender disconnects its worker before the scoped joins.
        let (ready, parked) = mpsc::channel();
        let comparing = ready.clone();
        let (compare, go) = mpsc::channel();
        let comparison = threads.spawn(move || {
            comparing.send(()).unwrap();
            go.recv_timeout(WAIT).unwrap();
            pending.compare()
        });

        let (deliver, resume) = mpsc::channel();
        let host = &directory;
        let copies = threads.spawn(move || {
            ready.send(()).unwrap();
            resume.recv_timeout(WAIT).unwrap();
            let owner = host.try_lock().unwrap();
            prepared.map(|output| owner.finish(output))
        });

        parked.recv_timeout(WAIT).unwrap();
        parked.recv_timeout(WAIT).unwrap();
        {
            let mut owner = directory
                .try_lock()
                .expect("copy held the directory while paused");
            assert!(owner.conflict.try_lock().is_ok());
            for book in [&owner.logical, &owner.physical, &owner.pins] {
                assert!(book.unlocked());
            }
            match change {
                Change::Revoke => owner.revoke(1),
                Change::ExpireAndRegrant => {
                    owner.advance_to(10);
                    owner.install_grant(1, 20);
                }
                Change::Restart => owner.restart(),
            }
            owner.discard(2);
            assert!(owner.files.is_empty());
            // Both copies, their pinned payloads and the staged comparison
            // survive the final unlink. A fresh fill cannot use retired bytes.
            assert_eq!(owner.pins.receipts(), [1, 1]);
            assert_eq!(owner.logical.snapshot().len(), 8);
            let retained = if limit == 0 { 7 } else { 6 };
            assert_eq!(owner.physical.snapshot().len(), retained);
            fill(&mut owner, 4, 0, b"abcd").unwrap();
            assert_eq!(owner.physical.snapshot().len(), retained + 3);
        }

        compare.send(()).unwrap();
        let compared = comparison.join().unwrap();
        // A contradiction fences even the new file before the stale
        // publisher returns. A plain unlink preserves the second grant.
        deliver.send(()).unwrap();
        let [old, peer] = copies.join().unwrap();
        assert_eq!(old, None);
        let permitted = !conflict && !matches!(change, Change::Restart);
        assert_eq!(peer.as_deref(), permitted.then_some(b"abcd".as_slice()));

        let mut owner = directory.try_lock().unwrap();
        let error = if conflict {
            Error::Conflict
        } else {
            Error::Stale
        };
        assert_eq!(owner.hold(4, 0, 4).is_some(), !conflict);
        assert_eq!(owner.commit(compared), Err(error));
        assert!(!owner.files.contains_key(&3));
        owner.discard(4);
        for book in [&owner.logical, &owner.physical, &owner.pins] {
            assert_eq!(book.receipts(), Vec::<u64>::new());
        }
    });
}
