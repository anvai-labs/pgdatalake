//! Bounded decoder threads for one scan (module 06m).

mod column_views;
pub(crate) use column_views::ColumnViews;
mod output;
pub(crate) use output::OutputBatch;
mod pool;
pub(crate) use pool::{Limits, PoolWork, Pull, ScanPool};
mod unit;
pub(crate) use unit::{FileBatch, HelperPlan, UnitError};

/// What the scan had done when a file was taken.
#[derive(Clone, Copy, Default)]
struct Earlier {
    /// A file was read, or a batch taken.
    file: bool,
    /// The host was given a row.
    rows: bool,
}

#[cfg(test)]
use crate::storage::{Location, ReadCancellation, S3Options, StorageError, StorageIo};
#[cfg(test)]
use std::sync::mpsc;
#[cfg(test)]
use std::time::Duration;
#[cfg(test)]
use tiny_http::{Header, Request, Response, Server};

// How long a test waits for a state before it fails. Generous, because a
// loaded machine can starve a thread for seconds.
#[cfg(test)]
const TIMEOUT: Duration = Duration::from_secs(60);

#[cfg(test)]
fn origin() -> (StorageIo, Server) {
    let server = Server::http("127.0.0.1:0").unwrap();
    let s3 = S3Options {
        endpoint: Some(format!("http://{}", server.server_addr())),
        region: Some("us-east-1".into()),
        access_key_id: Some("fixture".into()),
        secret_access_key: Some("fixture-secret".into()),
        path_style: true,
    };
    let io = StorageIo::open(
        &Location::S3 {
            bucket: "fixture".into(),
            key: "table".into(),
        },
        Some(&s3),
    )
    .unwrap();
    (io, server)
}

#[cfg(test)]
fn receive(server: &Server, key: &str) -> Request {
    let request = server.recv_timeout(TIMEOUT).unwrap().expect("missing GET");
    assert_eq!(request.method(), &tiny_http::Method::Get);
    assert!(request.url().ends_with(key), "{}", request.url());
    request
}

#[cfg(test)]
fn reply(request: Request, body: &str) {
    let modified = Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 00:00:00 GMT").unwrap();
    request
        .respond(Response::from_string(body).with_header(modified))
        .unwrap();
}

#[test]
fn a_slow_read_on_one_thread_does_not_hold_another() {
    // R1. Withhold the first response until the second reader has its
    // bytes. The timeout only bounds failure on a serialized runtime.
    let (io, server) = origin();
    let first = io.clone();
    let slow = std::thread::spawn(move || first.get_bytes("table/slow"));
    let pending = receive(&server, "/table/slow");
    let (send, done) = mpsc::channel();
    let fast = std::thread::spawn(move || send.send(io.get_bytes("table/fast")).unwrap());
    reply(receive(&server, "/table/fast"), "second");
    assert_eq!(done.recv_timeout(TIMEOUT).unwrap().unwrap(), b"second");
    reply(pending, "first");
    fast.join().unwrap();
    assert_eq!(slow.join().unwrap().unwrap(), b"first");
}

#[test]
fn a_helper_can_finish_a_read_after_the_original_handle_drops() {
    // R3. The clone owns the transport for the lifetime of its request.
    let (io, server) = origin();
    let handle = io.clone();
    let reader = std::thread::spawn(move || handle.get_bytes("table/data"));
    let pending = receive(&server, "/table/data");
    drop(io);
    reply(pending, "data");
    assert_eq!(reader.join().unwrap().unwrap(), b"data");
}

#[test]
fn a_helper_thread_read_stops_when_the_token_flips() {
    // R1 and D6. No origin response can wake the reader before cancellation.
    let (io, server) = origin();
    let token = ReadCancellation::default();
    let handle = io.with_cancellation(token.clone());
    let (send, done) = mpsc::channel();
    let reader = std::thread::spawn(move || send.send(handle.get_bytes("table/data")).unwrap());
    let pending = receive(&server, "/table/data");
    token.cancel();
    let result = done.recv_timeout(TIMEOUT).unwrap();
    assert!(
        matches!(result, Err(StorageError::ReadInterrupted)),
        "{result:?}"
    );
    reader.join().unwrap();
    drop(pending);
}

#[test]
fn the_memory_front_is_thread_local() {
    // A fresh thread starts unbudgeted. The pool must install local
    // execution credit before work and leave owner access on the backend.
    crate::memory::front::set_enabled(true);
    let helper = std::thread::spawn(move || {
        let before = crate::memory::front::enabled();
        crate::memory::front::set_enabled(true);
        let credit = crate::memory::front::acquire(1024);
        crate::memory::front::set_enabled(false);
        (before, credit)
    });
    let (before, credit) = helper.join().unwrap();
    assert!(!before, "a new thread began with the budget on");
    assert_eq!(
        credit,
        crate::memory::front::Credit::Refused,
        "a helper with no owner address on its own thread"
    );
    assert!(
        crate::memory::front::enabled(),
        "the helper's switch changed the test thread's"
    );
    crate::memory::front::set_enabled(false);
}

#[test]
fn a_release_returns_to_the_backend_that_took_the_credit() {
    // R2. A buffer's last owner may drop on any thread; its release goes
    // back to the acquiring backend even on an unrelated thread.
    use crate::memory::front::{has_pending_releases, set_enabled, ReleaseOnDrop};
    set_enabled(true);
    assert!(!has_pending_releases());
    let permit = ReleaseOnDrop::new(7);
    std::thread::spawn(move || drop(permit)).join().unwrap();
    assert!(
        has_pending_releases(),
        "the release did not come back to the acquiring backend"
    );
    set_enabled(false);
}

#[cfg(test)]
fn is_send<T: Send + 'static>() {}

#[cfg(test)]
fn is_sync<T: Sync + 'static>() {}

#[test]
fn the_inputs_a_helper_needs_can_move_to_another_thread() {
    // R4. Stated to the compiler: a handle, a plan and a cursor may
    // cross to a helper thread, and the two plans may be shared by
    // reference between the main thread and the helpers. One that
    // cannot fails to build here.
    is_send::<StorageIo>();
    is_send::<crate::scan::ScanPlan>();
    is_send::<crate::read_binding::PreparedReadPlan>();
    is_send::<crate::parquet::ParquetRows>();
    is_send::<crate::parquet::RowDeletes>();
    is_sync::<crate::scan::ScanPlan>();
    is_sync::<crate::read_binding::PreparedReadPlan>();
}

#[test]
fn helper_requests_share_one_budget_and_cancel_without_a_response() {
    let (io, server) = origin();
    let first = ReadCancellation::for_helpers(1).unwrap();
    let second = ReadCancellation::for_helpers(1).unwrap();
    assert!(ReadCancellation::for_helpers(2).is_none());
    let slow = io.clone().with_cancellation(first.clone());
    let holding = std::thread::spawn(move || slow.get_bytes("table/held"));
    let pending = receive(&server, "/table/held");
    let waiter = io.clone().with_cancellation(second.clone());
    let (send, done) = mpsc::channel();
    let waiting = std::thread::spawn(move || send.send(waiter.get_bytes("table/queued")).unwrap());
    assert!(server
        .recv_timeout(Duration::from_millis(150))
        .unwrap()
        .is_none());
    second.cancel();
    assert!(matches!(
        done.recv_timeout(TIMEOUT).unwrap(),
        Err(StorageError::ReadInterrupted)
    ));
    assert!(server.try_recv().unwrap().is_none());
    waiting.join().unwrap();
    reply(pending, "release");
    assert_eq!(holding.join().unwrap().unwrap(), b"release");
    let next = io.with_cancellation(first.clone());
    let after = std::thread::spawn(move || next.get_bytes("table/after"));
    reply(receive(&server, "/table/after"), "ok");
    assert_eq!(after.join().unwrap().unwrap(), b"ok");
    drop((first, second));
    assert!(ReadCancellation::for_helpers(2).is_some());
}
