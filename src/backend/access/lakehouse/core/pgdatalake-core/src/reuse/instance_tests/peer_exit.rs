//! A backend exits without releasing its grant. A live peer with the same
//! key must keep its own credit across two real socket owner replacements.
use super::child::Child;
use super::{Budget, GrantClass, ReleaseOutcome, Server, Table};
use crate::memory::host::start_ticks;
use std::io::Write;
use std::path::Path;

#[test]
fn reap_only_the_exited_peer_after_shrink() {
    const TEST: &str = "reuse::ranges::instance::instance_tests::peer_exit::reap_only_the_exited_peer_after_shrink";
    const OWNER: &str = "PGDL_TEST_PEER_EXIT_SOCKET";
    const RECEIPT: &str = "PGDL_TEST_PEER_EXIT_RECEIPT";
    const KEY: u32 = 7;
    let class = GrantClass::Execution;
    if let Ok(path) = std::env::var(OWNER) {
        super::super::set_owner(Some(&path));
        let client = super::super::owner_client().unwrap();
        assert_eq!(client.register(), Some(Budget::On));
        let grant = client.reserve_with_key(class, 4, KEY).unwrap();
        std::fs::File::create_new(std::env::var_os(RECEIPT).unwrap())
            .unwrap()
            .write_all(&grant.id.to_le_bytes())
            .unwrap();
        Child::park();
        return;
    }

    let table = Table::new();
    let first = Server::start(1, 8, 0, table.bytes(), &table);
    let client = first.client();
    assert_eq!(client.register(), Some(Budget::On));
    let live = client.reserve_with_key(class, 4, KEY).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let receipt = dir.path().join("receipt");
    let mut child = Child::spawn(
        TEST,
        &[(OWNER, Path::new(&first.path)), (RECEIPT, &receipt)],
    );
    child.until(|| std::fs::metadata(&receipt).is_ok_and(|m| m.len() == 8));
    let abandoned = u64::from_le_bytes(std::fs::read(receipt).unwrap().try_into().unwrap());
    assert_ne!(live.id, abandoned);
    assert_eq!(first.memory()["records"], 2);
    drop(first);

    // A paused client making no requests is still a live generation.
    let second = Server::start(2, 5, 0, table.bytes(), &table);
    let memory = second.memory();
    assert_eq!(memory["debt_bytes"], 3);
    assert_eq!(memory["execution_bytes"], 8);
    assert_eq!(memory["holders_total"], 2);
    for pid in [std::process::id(), child.id()] {
        let holders = memory["holders"].as_array().unwrap();
        let holder = holders.iter().find(|h| h["pid"] == pid).unwrap();
        assert_eq!(holder["started_at"], start_ticks(pid).unwrap());
        assert_eq!(holder["bytes"], 4);
    }
    let client = second.client();
    assert_eq!(client.release(abandoned), Some(ReleaseOutcome::WrongHolder));
    assert_eq!(client.reserve_with_key(class, 4, KEY), Some(live));
    assert!(client.reserve_with_key(class, 1, KEY + 1).is_none());
    child.terminate();
    // The test owner has no timer. An explicit reattach probes liveness.
    assert_eq!(second.memory()["records"], 2);
    drop(second);

    let third = Server::start(3, 5, 0, table.bytes(), &table);
    let memory = third.memory();
    assert_eq!(memory["records"], 1);
    assert_eq!(memory["execution_bytes"], 4);
    assert_eq!(memory["debt_bytes"], 0);
    assert_eq!(memory["holders"][0]["pid"], std::process::id());
    let client = third.client();
    assert_eq!(
        client.release(abandoned),
        Some(ReleaseOutcome::AlreadyReleased)
    );
    assert_eq!(client.reserve_with_key(class, 4, KEY), Some(live));
    assert!(client.reserve_with_key(class, 2, KEY + 1).is_none());
    let last = client.reserve_with_key(class, 1, KEY + 2).unwrap();
    assert_eq!(client.release(last.id), Some(ReleaseOutcome::Released));
    assert_eq!(client.release(live.id), Some(ReleaseOutcome::Released));
    assert_eq!(third.memory()["records"], 0);
}
