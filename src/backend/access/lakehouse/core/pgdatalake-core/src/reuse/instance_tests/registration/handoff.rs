//! Keep the registration socket and one funded destination across attempts.
//! Each reply gets a separate data socket so EOF proves the exact length.
//! The host serializes cancellation, reissue and the final send.
use super::super::ReleaseOutcome;
use super::{
    accept, approval, fund_receiver, spawn_peer, test_peer_generation, Approval, Child, GrantClass,
    Server, Slot, Table,
};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;

// Both owner threads run in the same process generation. Budget for two
// retained entries, the destination, the paused reply and owner output.
const ENTRY: u64 = 2_048 + 4;
const LIMIT: u64 = 2 * ENTRY + 4 + 5 + 4;

fn receive(path: &str) {
    let socket = fund_receiver(path);
    let _registration = UnixStream::connect(&socket).unwrap();
    let mut body = [0; 4];
    loop {
        let mut stream = UnixStream::connect(&socket).unwrap();
        let mut used = 0;
        while used < body.len() {
            let n = stream.read(&mut body[used..]).unwrap();
            if n == 0 {
                break;
            }
            used += n;
        }
        assert_eq!(stream.read(&mut [0]).unwrap(), 0);
        assert_eq!(&body[..used], &b"data"[..used]);
        stream.write_all(&[u8::try_from(used).unwrap()]).unwrap();
        if used != 0 {
            return Child::park();
        }
    }
}

impl Approval {
    // Synthetic route and generation select the actual partitioned entry.
    fn file(self) -> ([u8; 32], String) {
        (
            [u8::try_from(self.scope).unwrap(); 32],
            format!("\"{:032x}\"", self.pin),
        )
    }
}

struct Paused {
    approval: Approval,
    stream: UnixStream,
    body: Vec<u8>,
    credit: u64,
    cancelled: bool,
}

impl Paused {
    fn prepare(slot: &Slot<'_>, stream: UnixStream, approval: Approval, now: u64) -> Self {
        assert!(slot.permits(test_peer_generation(&stream), approval, now));
        let client = slot.owner.client();
        assert!(!client.private());
        let (id, tag) = approval.file();
        client.publish(id, 4, &tag, 0, b"data");
        let credit = client.reserve(GrantClass::Execution, 5).unwrap().id;
        let (_, body) = client.lookup(id, 4, &tag, 0, 4).unwrap();
        assert_eq!(body.capacity(), 5);
        assert_eq!(slot.owner.memory()["execution_bytes"], 9);
        Self {
            approval,
            stream,
            body,
            credit,
            cancelled: false,
        }
    }

    fn cancel(&mut self, slot: &Slot<'_>, now: u64) -> bool {
        let live = slot.permits(test_peer_generation(&self.stream), self.approval, now);
        self.cancelled |= live;
        live
    }

    fn finish(mut self, slot: &Slot<'_>, now: u64, expected: u8) {
        if !self.cancelled && slot.permits(test_peer_generation(&self.stream), self.approval, now) {
            self.stream.write_all(&self.body).unwrap();
        }
        self.stream.shutdown(Shutdown::Write).unwrap();
        let mut received = [0];
        self.stream.read_exact(&mut received).unwrap();
        assert_eq!(received, [expected], "bytes seen by the child");
        drop(self.body);
        assert_eq!(
            slot.owner.client().release(self.credit),
            Some(ReleaseOutcome::Released)
        );
        assert_eq!(slot.owner.memory()["execution_bytes"], 4);
    }
}

fn reauthorize(slot: &mut Slot<'_>, registration: &UnixStream, original: Approval) -> Approval {
    let observed = test_peer_generation(registration);
    let mut resume = |issued: Approval| {
        issued.scope == original.scope
            && issued.pin == original.pin
            && slot.install(observed, issued, 5)
    };
    // Hold the peer, serial and expiry fixed to isolate the epoch check.
    let fresh = Approval {
        epoch: 2,
        ..original
    };
    for refused in [
        original,
        Approval { scope: 8, ..fresh },
        Approval { pin: 10, ..fresh },
        Approval {
            whole_file: false,
            ..fresh
        },
        Approval {
            policy_dependent: true,
            ..fresh
        },
    ] {
        assert!(!resume(refused));
    }
    assert!(resume(fresh));
    fresh
}

#[test]
fn paused_handoff_requires_a_live_registration_after_restart() {
    const TEST: &str = "reuse::ranges::instance::instance_tests::registration::handoff::paused_handoff_requires_a_live_registration_after_restart";
    if let Ok(path) = std::env::var(super::OWNER) {
        return receive(&path);
    }
    let table = Table::new();
    let server = Server::start(1, LIMIT, 0, table.bytes(), &table);
    let (_root, listener, mut child) = spawn_peer(TEST, &server);
    let registration = accept(&mut child, &listener);
    let original = approval(&registration, &child, &server);
    let mut slot = Slot::new(&server);
    assert!(slot.install(test_peer_generation(&registration), original, 1));
    let mut cancelled = Paused::prepare(&slot, accept(&mut child, &listener), original, 1);
    assert!(cancelled.cancel(&slot, 2));
    cancelled.finish(&slot, 2, 0);

    // Cancelling one copy leaves the registration available to its sibling.
    let replaced = Paused::prepare(&slot, accept(&mut child, &listener), original, 3);
    slot.revoke(original);
    let current = Approval {
        serial: 2,
        ..original
    };
    assert!(slot.install(test_peer_generation(&registration), current, 3));
    replaced.finish(&slot, 3, 0);

    let mut stale = Paused::prepare(&slot, accept(&mut child, &listener), current, 4);
    let old = server.client();
    drop(server);
    let (id, tag) = current.file();
    assert!(!old.private());
    assert!(old.lookup(id, 4, &tag, 0, 4).is_none());
    let next = Server::start(2, LIMIT, 0, table.bytes(), &table);
    let memory = next.memory();
    assert_eq!(memory["execution_bytes"], 9);
    // The directory is cold, but a thread exit cannot confirm owner death.
    assert_eq!(memory["records"], 3);
    assert_eq!(memory["retention_bytes"], ENTRY);
    assert!(next.client().candidate_checked(id).is_none());
    let mut slot = Slot::new(&next);
    let fresh = reauthorize(&mut slot, &registration, current);
    assert!(!stale.cancel(&slot, 5));
    stale.finish(&slot, 5, 0);

    // A late cancellation after reissue must never clear a terminal decision.
    let mut stopped = Paused::prepare(&slot, accept(&mut child, &listener), fresh, 6);
    assert!(stopped.cancel(&slot, 6));
    slot.revoke(fresh);
    let last = Approval {
        serial: fresh.serial + 1,
        ..fresh
    };
    assert!(slot.install(test_peer_generation(&registration), last, 7));
    assert!(!stopped.cancel(&slot, 7));
    assert!(stopped.cancelled);
    stopped.finish(&slot, 7, 0);

    Paused::prepare(&slot, accept(&mut child, &listener), last, 8).finish(&slot, 8, 4);
    child.terminate();
    drop(next);
    let last = Server::start(3, LIMIT, 0, table.bytes(), &table);
    let memory = last.memory();
    assert_eq!(memory["execution_bytes"], 0);
    assert_eq!(memory["records"], 2);
    assert_eq!(memory["retention_bytes"], 2 * ENTRY);
}
