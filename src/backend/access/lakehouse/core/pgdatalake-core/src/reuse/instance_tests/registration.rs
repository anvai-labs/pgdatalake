//! One test-only file registration. The parent models a trusted host.
//! The peer supplies neither policy nor a file identifier over the socket.
use super::super::{local::test_peer_generation, owner_client, set_owner};
use super::child::Child;
use super::{Budget, GrantClass, Server, Table};
use crate::memory::admission::BackendGeneration;
use crate::memory::host::{probe_generation, start_ticks, Liveness};
use std::ffi::OsString;
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::Duration;

#[path = "registration/handoff.rs"]
mod handoff;
#[path = "registration/process.rs"]
mod process;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Approval {
    peer: BackendGeneration,
    epoch: u64,
    serial: u64,
    scope: u64,
    pin: u64,
    whole_file: bool,
    policy_dependent: bool,
    expires: u64,
}

// Borrow the owner so a previous registration cannot outlive it.
// Keep the host serial high-water mark even when a slot is revoked.
struct Slot<'owner, T = Server> {
    owner: &'owner T,
    epoch: u64,
    last: u64,
    current: Option<Approval>,
}

impl<'owner> Slot<'owner> {
    fn new(server: &'owner Server) -> Self {
        Self::bound(server, server.memory()["epoch"].as_u64().unwrap())
    }
}

impl<'owner, T> Slot<'owner, T> {
    fn bound(owner: &'owner T, epoch: u64) -> Self {
        Self {
            owner,
            epoch,
            last: 0,
            current: None,
        }
    }

    fn install(&mut self, peer: Option<BackendGeneration>, issued: Approval, now: u64) -> bool {
        if self.current.is_some()
            || !issued.whole_file
            || issued.policy_dependent
            || issued.serial <= self.last
            || issued.epoch != self.epoch
            || peer != Some(issued.peer)
            || now >= issued.expires
            || probe_generation(issued.peer) != Liveness::Alive
        {
            return false;
        }
        self.last = issued.serial;
        self.current = Some(issued);
        true
    }

    fn revoke(&mut self, issued: Approval) {
        if self.current == Some(issued) {
            self.current = None;
        }
    }

    fn permits(&self, peer: Option<BackendGeneration>, queued: Approval, now: u64) -> bool {
        self.permits_with(peer, queued, now, probe_generation)
    }

    fn permits_with(
        &self,
        peer: Option<BackendGeneration>,
        queued: Approval,
        now: u64,
        probe: impl FnOnce(BackendGeneration) -> Liveness,
    ) -> bool {
        self.current == Some(queued)
            && peer == Some(queued.peer)
            && now < queued.expires
            && probe(queued.peer) == Liveness::Alive
    }
}

const OWNER: &str = "PGDL_TEST_REGISTRATION_OWNER";
const CONTROL: &str = "PGDL_TEST_REGISTRATION_CONTROL";

fn fund_receiver(path: &str) -> OsString {
    set_owner(Some(path));
    let client = owner_client().unwrap();
    assert_eq!(client.register(), Some(Budget::On));
    let _credit = client.reserve(GrantClass::Execution, 4).unwrap();
    std::env::var_os(CONTROL).unwrap()
}

fn hold(path: &str) {
    let socket = fund_receiver(path);
    let mut first = UnixStream::connect(&socket).unwrap();
    let _second = UnixStream::connect(&socket).unwrap();
    first.read_exact(&mut [0]).unwrap();
    drop(first);
    Child::park();
}

fn accept(child: &mut Child, listener: &UnixListener) -> UnixStream {
    let mut connection = None;
    child.until(|| match listener.accept() {
        Ok((stream, _)) => {
            connection = Some(stream);
            true
        }
        Err(error) if error.kind() == ErrorKind::WouldBlock => false,
        Err(error) => panic!("{error}"),
    });
    let stream = connection.unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
}

fn spawn_peer(test: &str, server: &Server) -> (tempfile::TempDir, UnixListener, Child) {
    let root = tempfile::tempdir().unwrap();
    let control = root.path().join("peer");
    let listener = UnixListener::bind(&control).unwrap();
    listener.set_nonblocking(true).unwrap();
    let child = Child::spawn(
        test,
        &[(OWNER, Path::new(&server.path)), (CONTROL, &control)],
    );
    (root, listener, child)
}

fn approval(first: &UnixStream, child: &Child, server: &Server) -> Approval {
    let peer = test_peer_generation(first).unwrap();
    assert_eq!(peer.pid.get(), child.id());
    assert_eq!(peer.started_at, start_ticks(child.id()).unwrap());
    let memory = server.memory();
    assert_eq!(memory["holders"][0]["pid"], peer.pid.get());
    assert_eq!(memory["holders"][0]["started_at"], peer.started_at);
    assert_eq!(memory["execution_bytes"], 4);

    Approval {
        peer,
        epoch: 1,
        serial: 1,
        scope: 7,
        pin: 9,
        whole_file: true,
        policy_dependent: false,
        expires: 10,
    }
}

#[test]
fn only_the_registered_incarnation_can_finish_a_paused_read() {
    const TEST: &str = "reuse::ranges::instance::instance_tests::registration::only_the_registered_incarnation_can_finish_a_paused_read";
    if let Ok(path) = std::env::var(OWNER) {
        return hold(&path);
    }
    let table = Table::new();
    let server = Server::start(1, 8, 0, table.bytes(), &table);
    let (_root, listener, mut child) = spawn_peer(TEST, &server);
    let mut first = accept(&mut child, &listener);
    let second = accept(&mut child, &listener);
    let old = approval(&first, &child, &server);
    let peer = old.peer;
    let mut slot = Slot::new(&server);
    assert!(!slot.permits(Some(peer), old, 1));
    assert!(!slot.install(None, old, 1));
    let reused = BackendGeneration {
        started_at: peer.started_at + 1,
        ..peer
    };
    assert!(!slot.install(Some(reused), old, 1));
    assert!(slot.install(Some(peer), old, 1));
    let fresh = Approval { serial: 2, ..old };
    assert!(!slot.install(Some(peer), fresh, 1));
    assert!(slot.permits(Some(peer), old, 1));

    // Observe EOF on the first connection while the peer remains live.
    first.write_all(&[1]).unwrap();
    first.set_nonblocking(true).unwrap();
    child.until(|| match first.read(&mut [0]) {
        Ok(0) => true,
        Err(error) if error.kind() == ErrorKind::WouldBlock => false,
        other => panic!("{other:?}"),
    });
    slot.revoke(old);
    assert_eq!(server.memory()["execution_bytes"], 4);
    let observed = test_peer_generation(&second);
    assert_eq!(observed, Some(peer));
    assert!(!slot.install(observed, old, 2));
    assert!(slot.install(observed, fresh, 2));
    slot.revoke(old);
    assert!(!slot.permits(observed, old, 2));
    assert!(!slot.permits(None, fresh, 2));
    assert!(!slot.permits(Some(reused), fresh, 2));
    assert!(!slot.permits(observed, Approval { scope: 8, ..fresh }, 2));
    assert!(!slot.permits(observed, Approval { pin: 10, ..fresh }, 2));
    assert!(!slot.permits_with(observed, fresh, 9, |_| Liveness::Unknown));
    assert!(slot.permits(observed, fresh, 9));
    assert!(!slot.permits(observed, fresh, 10));

    slot.revoke(fresh);
    let paused = Approval {
        serial: 3,
        expires: 20,
        ..fresh
    };
    assert!(slot.install(observed, paused, 10));
    assert!(slot.permits(observed, paused, 10));
    drop(server);
    restart(&table, child, &second, paused);
}

fn restart(table: &Table, child: Child, stream: &UnixStream, paused: Approval) {
    let next = Server::start(2, 3, 0, table.bytes(), table);
    assert_eq!(next.memory()["debt_bytes"], 1);
    let mut slot = Slot::new(&next);
    let observed = test_peer_generation(stream);
    // Everything but the owner epoch still matches, including expiry.
    assert!(!slot.install(observed, paused, 11));
    let live = Approval { epoch: 2, ..paused };
    assert!(slot.install(observed, live, 11));
    assert!(!slot.permits(observed, paused, 11));
    assert!(slot.permits(observed, live, 11));
    child.terminate();
    assert_eq!(probe_generation(live.peer), Liveness::Gone);
    assert!(!slot.permits(observed, live, 12));
    drop(next);
    let recovered = Server::start(3, 3, 0, table.bytes(), table);
    assert_eq!(recovered.memory()["records"], 0);
}
