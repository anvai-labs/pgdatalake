//! A clean socket-owner handoff with a backend still alive on both books.
use super::{Budget, Domains, GrantClass, ReleaseOutcome, Server, Table};
use crate::memory::front;
use crate::reuse::ranges::instance::{self, reply, Operation, Request};

// A reserve flushes the calling thread's receipts. Never offer a receipt
// pending on the lost socket to the other owner, even with equal IDs.
fn independent<T: Send>(request: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|scope| scope.spawn(request).join().unwrap())
}

fn restart(lost: Server, table: &Table, retained: u64, peer: &Server, peer_bytes: u64) {
    let other = independent(|| {
        peer.client()
            .reserve(GrantClass::Retention, peer_bytes)
            .unwrap()
    });
    let client = lost.client();
    assert_eq!(client.register(), Some(Budget::On));
    let held = client.reserve(GrantClass::Retention, retained).unwrap();
    assert_eq!(held.id, other.id);
    instance::set_owner(Some(&lost.path));
    front::set_enabled(true);
    drop(lost);
    front::release(held.id);
    front::flush_all();
    assert!(front::has_pending_releases());

    independent(|| {
        let live = peer.client();
        let execution = live.reserve(GrantClass::Execution, 1).unwrap();
        let memory = peer.memory();
        assert_eq!(memory["records"], 2);
        assert_eq!(memory["retention_bytes"], peer_bytes);
        assert_eq!(memory["execution_bytes"], 1);
        assert_eq!(live.release(execution.id), Some(ReleaseOutcome::Released));
    });
    let before = peer.memory();
    assert_eq!(before["records"], 1);
    assert!(front::has_pending_releases());

    // Only the corresponding original table can carry this debt. The
    // successor receives a smaller grant ceiling and one reserved byte.
    let next = Server::start(2, retained - 1, 1, table.bytes(), table);
    let client = next.client();
    let restored = next.memory();
    assert_eq!(restored["epoch"], 2);
    assert_eq!(restored["records"], 1);
    assert_eq!(restored["retention_bytes"], retained);
    assert_eq!(restored["debt_bytes"], 1);
    assert_eq!(restored["retention_debt_bytes"], 2);
    assert_eq!(client.release_once(held.id), Some(ReleaseOutcome::Retry));

    // Replay directly on the wire before the pending release can drain.
    assert_eq!(
        client.reserve_with_key(GrantClass::Retention, retained, held.key),
        Some(held)
    );
    let ask = |key| {
        client.exchange_raw(&Request {
            size: 1,
            ..Request::ledger(Operation::Reserve, key, 0, GrantClass::Execution)
        })
    };
    assert_eq!(ask(held.key), Some(vec![reply::MISMATCH]));
    assert_eq!(ask(held.key + 1), Some(vec![reply::REFUSED]));
    assert_eq!(next.memory()["retention_bytes"], retained);
    assert!(front::has_pending_releases());

    instance::set_owner(Some(&next.path));
    front::flush_all();
    assert!(!front::has_pending_releases());
    let drained = next.memory();
    for field in [
        "records",
        "retention_bytes",
        "debt_bytes",
        "retention_debt_bytes",
    ] {
        assert_eq!(drained[field], 0, "{field}");
    }
    let fresh = client.reserve(GrantClass::Execution, retained - 1).unwrap();
    assert_ne!(fresh.id, held.id);
    assert_eq!(
        client.release(held.id),
        Some(ReleaseOutcome::AlreadyReleased)
    );
    assert_eq!(next.memory()["execution_bytes"], retained - 1);
    assert_eq!(client.release(fresh.id), Some(ReleaseOutcome::Released));
    assert_eq!(next.memory()["records"], 0);
    front::set_enabled(false);
    instance::set_owner(None);

    assert_eq!(peer.memory(), before);
    assert_eq!(
        independent(|| peer.client().release(other.id)),
        Some(ReleaseOutcome::Released)
    );
    assert_eq!(peer.memory()["records"], 0);
}

#[test]
fn group_restart_preserves_private_credit() {
    let pair = Domains::fixed(8192, 2048, 4096, 1024);
    restart(pair.group, &pair.group_table, 3072, &pair.private, 6144);
}

#[test]
fn private_restart_preserves_group_credit() {
    let pair = Domains::fixed(8192, 2048, 4096, 1024);
    restart(pair.private, &pair.private_table, 6144, &pair.group, 3072);
}
