//! Cancellation at the publish boundary on the existing partitioned socket.
use super::super::{Operation, Request, MAX_BODY};
use super::{Budget, GrantClass, ReleaseOutcome, Server, Table};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::time::Duration;

const ID: [u8; 32] = [7; 32];
const TAG: &str = r#""12345678901234567890123456789012""#;

// The normal client always declares exactly the number of bytes it
// sends. Split the exchange so the caller controls when it disconnects.
fn begin(server: &Server, length: u64, start: u64, size: u64) -> UnixStream {
    let mut stream = UnixStream::connect(&server.path).unwrap();
    let deadline = Some(Duration::from_secs(3));
    stream.set_read_timeout(deadline).unwrap();
    stream.set_write_timeout(deadline).unwrap();
    let header = serde_json::to_vec(&Request {
        length,
        start,
        size,
        tag: TAG.to_owned(),
        ..Request::check(Operation::Publish, ID)
    })
    .unwrap();
    stream
        .write_all(&u16::try_from(header.len()).unwrap().to_be_bytes())
        .unwrap();
    stream.write_all(&header).unwrap();
    stream
}

fn disconnect(server: &Server, sent: usize) {
    let mut stream = begin(server, 8, 4, 4);
    let mut admitted = [0];
    stream.read_exact(&mut admitted).unwrap();
    assert_eq!(admitted, [1]);
    // Stop receiving before the last byte could commit the body.
    stream.shutdown(Shutdown::Read).unwrap();
    stream.write_all(&b"next"[..sent]).unwrap();
}

#[test]
fn disconnect_keeps_only_complete_ranges_and_settles_transit_credit() {
    // Existing header, extent and body. A second extent needs 1,028
    // more bytes while the upload is still booked. The reader holds
    // four destination bytes and the tier byte throughout.
    const FIRST: u64 = 2_052;
    const SECOND: u64 = 1_028;
    const PEER: u64 = 5;
    let table = Table::new();
    let limit = FIRST + SECOND + PEER + 4;
    let server = Server::start(1, limit, 0, table.bytes(), &table);
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    let peer = client
        .reserve_with_key(GrantClass::Execution, PEER, 7)
        .unwrap();
    client.publish(ID, 8, TAG, 0, b"base");

    let check = |complete: bool, extra: u64| {
        // The owner accepts one request at a time. Status therefore
        // observes settlement even after a client dropped the reply.
        let memory = server.memory();
        assert_eq!(memory["records"], 2 + u64::from(complete) + extra);
        assert_eq!(
            memory["retention_bytes"],
            FIRST + u64::from(complete) * SECOND
        );
        assert_eq!(memory["execution_bytes"], PEER + extra);
        assert_eq!(client.lookup(ID, 8, TAG, 0, 4).unwrap().1, b"base");
        if complete {
            // The budget has room for exactly one four-byte owner copy.
            assert_eq!(client.lookup(ID, 8, TAG, 4, 4).unwrap().1, b"next");
        } else {
            assert!(client.lookup(ID, 8, TAG, 4, 1).is_none());
        }
    };
    for sent in 0..4 {
        disconnect(&server, sent);
        check(false, 0);
    }
    assert_eq!(server.memory()["refused"], 0);

    // A full body can arrive with one byte too little for retention.
    let extra = client
        .reserve_with_key(GrantClass::Execution, 1, 8)
        .unwrap();
    disconnect(&server, 4);
    check(false, 1);
    assert_eq!(server.memory()["refused"], 1);
    assert_eq!(client.release(extra.id), Some(ReleaseOutcome::Released));

    // At exact fit the body commits even if the reply is lost. A retry
    // must neither duplicate the extent nor require more retention.
    disconnect(&server, 4);
    check(true, 0);
    client.publish(ID, 8, TAG, 4, b"next");
    check(true, 0);
    assert_eq!(client.release(peer.id), Some(ReleaseOutcome::Released));
    let memory = server.memory();
    assert_eq!(memory["execution_bytes"], 0);
    assert_eq!(memory["refused"], 1);
}

#[test]
fn invalid_upload_bounds_stop_before_admission() {
    let table = Table::new();
    let server = Server::start(1, 8, 0, table.bytes(), &table);
    for (length, start, size) in [
        (8, 4, 0),
        (8, 5, 4),
        (u64::MAX, u64::MAX, 1),
        (MAX_BODY + 1, 0, MAX_BODY + 1),
    ] {
        // Invalid requests close without the admission byte.
        assert_eq!(
            begin(&server, length, start, size).read(&mut [0]).unwrap(),
            0
        );
    }
    assert_eq!(server.memory()["refused"], 0);
    // The largest valid shape reaches admission and receives a refusal.
    let mut answer = [1];
    begin(&server, MAX_BODY, 0, MAX_BODY)
        .read_exact(&mut answer)
        .unwrap();
    assert_eq!(answer, [0]);
    let memory = server.memory();
    assert_eq!(memory["refused"], 1);
    assert_eq!(memory["records"], 0);
}
