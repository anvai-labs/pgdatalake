//! Exhaust the process counter only in a dedicated client. Even an
//! ordinary request at the end of the sequence must leave the drain
//! key to the owner. Releasing an ID needs no fresh request key.
use super::super::{owner_client, set_owner, NEXT_KEY};
use super::child::Child;
use super::{Budget, GrantClass, Ordering, ReleaseOutcome, Server, Table};
use std::path::Path;

#[test]
fn the_last_wire_keys_do_not_wrap_into_an_existing_grant() {
    const TEST: &str = "reuse::ranges::instance::instance_tests::key_limit::the_last_wire_keys_do_not_wrap_into_an_existing_grant";
    const PATH: &str = "PGDL_TEST_KEY_LIMIT_SOCKET";
    const DONE: &str = "PGDL_TEST_KEY_LIMIT_DONE";
    if let Ok(path) = std::env::var(PATH) {
        set_owner(Some(&path));
        let client = owner_client().unwrap();
        assert_eq!(client.register(), Some(Budget::On));
        NEXT_KEY.store(u32::MAX - 2, Ordering::Relaxed);
        let first = client.reserve(GrantClass::Retention, 1).unwrap();
        let last = client.reserve(GrantClass::Execution, 1).unwrap();
        assert_eq!([first.key, last.key], [u32::MAX - 2, u32::MAX - 1]);
        assert_ne!(first.id, last.id);
        for class in [GrantClass::Retention, GrantClass::Execution] {
            assert_eq!(client.reserve(class, 1), None);
        }
        assert_eq!(NEXT_KEY.load(Ordering::Relaxed), u32::MAX);
        assert_eq!(client.release(first.id), Some(ReleaseOutcome::Released));
        assert_eq!(client.release(last.id), Some(ReleaseOutcome::Released));
        // The normal client needs a key even for a drain. Distinguish
        // its exhaustion from a host out of bytes or record slots.
        assert_eq!(client.reserve(GrantClass::Drain, 1), None);
        let drain = client
            .reserve_with_key(GrantClass::Drain, 1, u32::MAX)
            .unwrap();
        assert_ne!(drain.id, first.id);
        assert_ne!(drain.id, last.id);
        assert_eq!(client.release(drain.id), Some(ReleaseOutcome::Released));
        std::fs::write(std::env::var_os(DONE).unwrap(), []).unwrap();
        Child::park();
        return;
    }

    let table = Table::new();
    let server = Server::start(1, 8, 0, table.bytes(), &table);
    let dir = tempfile::tempdir().unwrap();
    let done = dir.path().join("done");
    let mut child = Child::spawn(TEST, &[(PATH, Path::new(&server.path)), (DONE, &done)]);
    child.until(|| done.exists());
    assert_eq!(server.memory()["records"], 0);
    child.terminate();
}
