//! Control which socket can accept work. Observe order, never elapsed time.
use super::super::{reply, Operation, Request};
use super::{domains::Domains, Budget, GrantClass, ReleaseOutcome, Server};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::time::Duration;

const CAP: u64 = 6144;

// Submit complete requests before either reply is due. The socket
// timeouts only bound a broken fixture after the owner resumes.
fn submit(server: &Server, request: &Request) -> UnixStream {
    let mut stream = UnixStream::connect(&server.path).unwrap();
    let deadline = Some(Duration::from_secs(5));
    stream.set_write_timeout(deadline).unwrap();
    stream.set_read_timeout(deadline).unwrap();
    let header = serde_json::to_vec(request).unwrap();
    stream
        .write_all(&u16::try_from(header.len()).unwrap().to_be_bytes())
        .unwrap();
    stream.write_all(&header).unwrap();
    stream
}

fn pending(mut stream: &UnixStream) {
    stream.set_nonblocking(true).unwrap();
    assert_eq!(
        stream.read(&mut [0]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    stream.set_nonblocking(false).unwrap();
}

fn response<const N: usize>(mut stream: UnixStream) -> [u8; N] {
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    assert_eq!(usize::try_from(u32::from_be_bytes(length)).unwrap(), N);
    let mut body = [0; N];
    stream.read_exact(&mut body).unwrap();
    body
}

fn progress(active: &Server, queued: &Server) {
    let peer = queued.client();
    assert_eq!(peer.register(), Some(Budget::On));
    let held = peer
        .reserve_with_key(GrantClass::Retention, CAP, 1)
        .unwrap();
    let client = active.client();
    assert_eq!(client.register(), Some(Budget::On));
    let own = client
        .reserve_with_key(GrantClass::Retention, CAP, 1)
        .unwrap();
    assert_eq!(held, own);

    let (release, refill) = queued.while_paused(|| {
        let release = submit(
            queued,
            &Request::ledger(Operation::Release, 0, held.id, GrantClass::Execution),
        );
        let refill = submit(
            queued,
            &Request {
                size: CAP,
                ..Request::ledger(Operation::Reserve, 2, 0, GrantClass::Retention)
            },
        );
        pending(&release);
        pending(&refill);

        // Same ID and replay keys on each socket. The active owner
        // completes a full turnover before its peer accepts either call.
        assert_eq!(client.release(own.id), Some(ReleaseOutcome::Released));
        let next = client
            .reserve_with_key(GrantClass::Retention, CAP, 2)
            .unwrap();
        assert_ne!(next.id, own.id);
        assert_eq!(active.memory()["retention_bytes"], CAP);
        assert_eq!(client.release(next.id), Some(ReleaseOutcome::Released));
        assert_eq!(active.memory()["records"], 0);
        pending(&release);
        pending(&refill);
        (release, refill)
    });

    assert_eq!(response::<1>(release), [reply::RELEASED]);
    let granted = response::<9>(refill);
    assert_eq!(granted[0], reply::GRANTED);
    let next = peer
        .reserve_with_key(GrantClass::Retention, CAP, 2)
        .unwrap();
    assert_eq!(granted[1..], next.id.to_be_bytes());
    assert_ne!(next.id, held.id);
    assert_eq!(peer.release(held.id), Some(ReleaseOutcome::AlreadyReleased));
    let memory = queued.memory();
    assert_eq!(memory["records"], 1);
    assert_eq!(memory["retention_bytes"], CAP);
    assert_eq!(peer.release(next.id), Some(ReleaseOutcome::Released));
    for server in [active, queued] {
        let status = server.memory();
        assert_eq!(status["records"], 0);
        assert_eq!(status["refused"], 0);
    }
}

#[test]
fn a_queued_refund_and_refill_do_not_block_the_other_socket() {
    let pair = Domains::fixed(8192, 2048, 8192, 2048);
    progress(&pair.private, &pair.group);
    progress(&pair.group, &pair.private);
}
