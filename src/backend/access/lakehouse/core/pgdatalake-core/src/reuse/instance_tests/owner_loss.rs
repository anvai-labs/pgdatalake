//! Freeze a Linux owner between requests for the live takeover control.
//! The commit tests use a shared mapping across successive owner processes.
#[path = "commit.rs"]
mod commit;
use super::super::local;
use super::child::Child;
use super::{
    publish, segments, Arc, AtomicBool, Budget, Client, Duration, GrantClass, Limits, NonZeroUsize,
    ReleaseOutcome, Server, Table, SLOTS,
};
use crate::memory::host::{Fenced, Host};
use crate::reuse::data_age::Check;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Instant;

const DIRECTORY: &str = "PGDL_TEST_OWNER_DIRECTORY";
// The response includes one tier byte. Removing it keeps the allocation.
const REPLY: u64 = 5;
const RETAINED: u64 = 2 * 1024 + 4;
// After a refill, allow the entry, the receiver and the owner's output.
const LIMIT: u64 = RETAINED + REPLY + 4;
const ID: [u8; 32] = [7; 32];
const TAG: &str = r#""12345678901234567890123456789012""#;

fn serve(dir: &Path) {
    let cfg = segments::parse("none", 7, Path::new("/pgdata")).unwrap();
    let table = Table::new().bytes().unwrap();
    local::start_with_table(
        dir.join("socket").to_str().unwrap(),
        4096,
        &cfg,
        Some((table, publish)),
        1,
        Limits::new(8192, 0),
    )
    .unwrap();
    fs::write(dir.join("ready"), []).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !dir.join("capture").exists() {
        assert!(Instant::now() < deadline, "no checkpoint request");
        if !local::tick() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    // From here until process exit the owner cannot mutate the image.
    freeze(dir, &local::checkpoint());
}

fn freeze(dir: &Path, image: &[u8]) {
    fs::write(dir.join("image"), image).unwrap();
    fs::write(dir.join("parked"), []).unwrap();
    Child::park();
}

fn start(test: &str) -> (tempfile::TempDir, Child, Client) {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let dir = temp.path();
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = Child::spawn(test, &[(DIRECTORY, dir)]);
    child.until(|| dir.join("ready").exists());
    let client = Client {
        path: Some(dir.join("socket").to_str().unwrap().into()),
        partition: [0; 32],
        permitted: Arc::new(AtomicBool::new(true)),
    };
    (temp, child, client)
}

#[test]
fn successor_retains_peer_credit_but_no_owner_bytes_or_positive_checks() {
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        return serve(Path::new(&dir));
    }
    let (temp, mut child, client) = start(
        "reuse::ranges::instance::instance_tests::owner_loss::successor_retains_peer_credit_but_no_owner_bytes_or_positive_checks",
    );
    let dir = temp.path();
    assert_eq!(client.register(), Some(Budget::On));
    let peer = client
        .reserve_with_key(GrantClass::Execution, REPLY, 77)
        .unwrap();
    client.publish(ID, 4, TAG, 0, b"data");
    let check = Check { at: 123, writes: 7 };
    client.checked(ID, 4, TAG, check);
    assert_eq!(client.candidate_checked(ID).unwrap().2, check);
    let (_, paused) = client.lookup(ID, 4, TAG, 0, 4).unwrap();
    assert_eq!(paused, b"data");

    assert_eq!(paused.capacity() as u64, REPLY);
    let status = local::status(client.path.as_deref().unwrap()).unwrap();
    let status: serde_json::Value = serde_json::from_slice(&status).unwrap();
    assert_eq!(status["memory"]["retention_bytes"], RETAINED);
    assert_eq!(status["memory"]["execution_bytes"], REPLY);
    assert_eq!(status["memory"]["records"], 2);
    fs::write(dir.join("capture"), []).unwrap();
    child.until(|| dir.join("parked").exists());
    let back = Table::new();
    let image = back.bytes().unwrap();
    image.copy_from_slice(&fs::read(dir.join("image")).unwrap());
    let limits = Limits::new(LIMIT, 0).unwrap();
    assert!(matches!(
        Host::attach(image, 2, limits, NonZeroUsize::new(SLOTS).unwrap(), publish),
        Err(Fenced::OwnerAlive)
    ));
    child.terminate();
    assert_eq!(client.register(), None);
    assert!(!client.private());
    assert!(client.lookup(ID, 4, TAG, 0, 4).is_none());

    // Advance the epoch to reconcile this clean image on attachment.
    let second = Server::start(2, LIMIT, 0, Some(image), &back);
    let memory = second.memory();
    assert_eq!(memory["epoch"], 2);
    assert_eq!(memory["retention_bytes"], 0);
    assert_eq!(memory["execution_bytes"], REPLY);
    assert_eq!(memory["records"], 1);
    assert_eq!(memory["holders"][0]["pid"], std::process::id());
    let next = second.client();
    assert!(next.candidate_checked(ID).is_none());
    assert!(next.lookup(ID, 4, TAG, 0, 4).is_none());
    let replay = next
        .reserve_with_key(GrantClass::Execution, REPLY, 77)
        .unwrap();
    assert_eq!(replay.id, peer.id);
    assert!(next
        .reserve_with_key(GrantClass::Execution, LIMIT - REPLY + 1, 78)
        .is_none());
    assert_eq!(paused, b"data");
    drop(paused);
    assert_eq!(next.release(peer.id), Some(ReleaseOutcome::Released));
    assert_eq!(second.memory()["records"], 0);

    // Refill under exactly the old identity. An empty directory alone
    // would not expose a stale check hidden until this publication.
    next.publish(ID, 4, TAG, 0, b"data");
    assert_eq!(
        next.candidate_checked(ID).unwrap().2,
        Check { at: 0, writes: 0 }
    );
    let fresh = next
        .reserve_with_key(GrantClass::Execution, REPLY, 79)
        .unwrap();
    assert_ne!(fresh.id, peer.id);
    assert_eq!(next.release(peer.id), Some(ReleaseOutcome::AlreadyReleased));
    assert_eq!(second.memory()["execution_bytes"], REPLY);
    assert_eq!(next.lookup(ID, 4, TAG, 0, 4).unwrap().1, b"data");
    assert_eq!(next.release(fresh.id), Some(ReleaseOutcome::Released));
    assert_eq!(second.memory()["retention_bytes"], RETAINED);
}

#[test]
fn status_and_prefix_capacity_reflect_owner_retention() {
    let table = Table::new();
    let server = Server::start(1, 8192, 2048, table.bytes(), &table);
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    for retained in [0, RETAINED] {
        if retained != 0 {
            client.publish(ID, 4, TAG, 0, b"data");
        }
        let status = server.status();
        let json = crate::memory::global_json(Some(&status.to_string()));
        let doc: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(doc["owner"], status);
        assert_eq!(status["memory"]["retention_bytes"], retained);
        let (bytes, grant) = client.reserve_prefix(1, 8192).unwrap();
        assert_eq!(bytes, 6144 - retained);
        assert_eq!(server.memory()["retention_bytes"], 6144);
        assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
        assert_eq!(server.memory()["retention_bytes"], retained);
    }
}
