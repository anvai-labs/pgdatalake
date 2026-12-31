//! The parent keeps the receiver credit and the ledger. Each child owns
//! a fresh experimental directory and one funded sender buffer.
use super::super::ReleaseOutcome;
use super::{
    accept, owner_client, set_owner, test_peer_generation, Approval, Budget, Child, Duration,
    GrantClass, Path, Read, Server, Slot, Table, UnixListener, UnixStream, Write, CONTROL, OWNER,
};
use crate::reuse::ranges::{experiment::registered_copy, instance::EPOCH};
use std::net::Shutdown;

const READER: &str = "PGDL_TEST_REGISTERED_READER";
const TEST: &str = "reuse::ranges::instance::instance_tests::registration::process::only_a_fresh_owner_may_send_the_registered_range";

fn serve(path: &str) {
    set_owner(Some(path));
    let client = owner_client().unwrap();
    assert_eq!(client.register(), Some(Budget::On));
    let epoch = EPOCH.get();
    let mut slot = Slot::bound(&client, epoch);
    let mut socket = UnixStream::connect(std::env::var_os(CONTROL).unwrap()).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let peer = test_peer_generation(&socket).unwrap();
    // Enrollment comes from the parent fixture, independently of the socket.
    let expected = std::env::var(READER).unwrap();
    assert_eq!(expected, format!("{}-{}", peer.pid, peer.started_at));
    let mut limit = [0];
    socket.read_exact(&mut limit).unwrap();
    let mut approval = Approval {
        peer,
        epoch: epoch.saturating_sub(1),
        serial: 1,
        scope: 1,
        pin: 1,
        whole_file: true,
        policy_dependent: false,
        expires: 10,
    };
    if epoch > 1 {
        assert!(!slot.install(Some(peer), approval, 1));
    }
    approval.epoch = epoch;
    assert!(slot.install(Some(peer), approval, 1));
    let credit = client.reserve(GrantClass::Execution, 4).unwrap();
    assert!(slot.permits(test_peer_generation(&socket), approval, 2));
    for (scope, generation) in [(0, approval.pin), (approval.scope, 2)] {
        assert!(
            registered_copy(scope, generation, usize::from(limit[0]), false, || {
                panic!("foreign route or generation reached send")
            })
            .is_none()
        );
    }
    let response = registered_copy(
        approval.scope,
        approval.pin,
        usize::from(limit[0]),
        epoch == 3,
        || {
            socket.write_all(b"P").unwrap();
            let mut action = [0];
            socket.read_exact(&mut action).unwrap();
            match action[0] {
                b'R' => slot.revoke(approval),
                b'S' => (),
                _ => panic!("unknown test decision"),
            }
            slot.permits(test_peer_generation(&socket), approval, 3)
        },
    );
    if let Some(body) = response {
        assert_eq!(body.capacity(), 4);
        socket.write_all(&body).unwrap();
    }
    assert_eq!(client.release(credit.id), Some(ReleaseOutcome::Released));
    socket.shutdown(Shutdown::Write).unwrap();
    Child::park();
}

fn connect(server: &Server, limit: u8) -> (Child, UnixStream) {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reader");
    let listener = UnixListener::bind(&path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let pid = std::process::id();
    let reader = format!("{pid}-{}", super::start_ticks(pid).unwrap());
    let mut child = Child::spawn(
        TEST,
        &[
            (OWNER, Path::new(&server.path)),
            (CONTROL, &path),
            (READER, Path::new(&reader)),
        ],
    );
    let mut socket = accept(&mut child, &listener);
    assert_eq!(test_peer_generation(&socket).unwrap().pid.get(), child.id());
    socket.write_all(&[limit]).unwrap();
    (child, socket)
}

fn await_copy(server: &Server, socket: &mut UnixStream) {
    let mut event = [0];
    socket.read_exact(&mut event).unwrap();
    assert_eq!(&event, b"P");
    assert_eq!(server.memory()["execution_bytes"], 8);
}

#[test]
fn only_a_fresh_owner_may_send_the_registered_range() {
    if let Ok(path) = std::env::var(OWNER) {
        return serve(&path);
    }
    for limit in [0, 2] {
        let table = Table::new();
        let first = Server::start(1, 8, 0, table.bytes(), &table);
        let client = first.client();
        assert_eq!(client.register(), Some(Budget::On));
        let held = client.reserve(GrantClass::Execution, 4).unwrap();
        let mut bytes = [0; 4];
        let (child, mut socket) = connect(&first, limit);
        await_copy(&first, &mut socket);
        child.terminate();
        assert_eq!(socket.read(&mut bytes).unwrap(), 0);
        drop(first);
        assert!(!client.private());
        assert_eq!(client.register(), None);

        for (epoch, action) in [(2, b'R'), (3, b'I'), (4, b'S')] {
            let next = Server::start(epoch, 8, 0, table.bytes(), &table);
            let client = next.client();
            assert_eq!(client.register(), Some(Budget::On));
            assert_eq!(next.memory()["execution_bytes"], 4);
            assert_eq!(
                client.reserve_with_key(GrantClass::Execution, 4, held.key),
                Some(held)
            );
            let (child, mut socket) = connect(&next, limit);
            if action != b'I' {
                await_copy(&next, &mut socket);
                socket.write_all(&[action]).unwrap();
            }
            if action == b'S' {
                socket.read_exact(&mut bytes).unwrap();
                assert_eq!(&bytes, b"efgh");
            }
            assert_eq!(socket.read(&mut [0]).unwrap(), 0, "unexpected body");
            assert_eq!(next.memory()["execution_bytes"], 4);
            child.terminate();
            if action == b'S' {
                assert_eq!(client.release(held.id), Some(ReleaseOutcome::Released));
                assert_eq!(next.memory()["records"], 0);
            }
        }
    }
}
