//! Memory admission over the local owner socket. Most clients use the test
//! process. The exit tests also exercise a distinct Linux peer or owner.
#[path = "instance_tests/child.rs"]
mod child;
#[path = "instance_tests/disconnect.rs"]
mod disconnect;
#[path = "instance_tests/domains.rs"]
pub(in crate::reuse::ranges) mod domains;
#[path = "instance_tests/key_limit.rs"]
mod key_limit;
#[path = "instance_tests/owner_loss.rs"]
mod owner_loss;
#[path = "instance_tests/parquet_retention.rs"]
mod parquet_retention;
#[path = "instance_tests/peer_exit.rs"]
mod peer_exit;
#[path = "instance_tests/registration.rs"]
mod registration;
#[path = "instance_tests/scheduling.rs"]
mod scheduling;
#[path = "instance_tests/staged_prefix.rs"]
mod staged_prefix;

use super::super::segments;
use super::{Budget, Client, GrantClass, ReleaseOutcome};
use crate::memory::admission::Limits;
use crate::memory::host::table_bytes;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

const SLOTS: usize = 16;
const MIB: u64 = 1024 * 1024;

/// A table that outlives one owner, as the shared memory segment does. One
/// owner holds it at a time: the harness hands it to a server, which puts
/// it back when it stops.
#[derive(Clone)]
pub(crate) struct Table(Arc<std::sync::Mutex<Option<&'static mut [u8]>>>);

impl Table {
    pub(crate) fn new() -> Self {
        let bytes: &'static mut [u8] =
            Box::leak(vec![0; table_bytes(SLOTS).unwrap()].into_boxed_slice());
        Self(Arc::new(std::sync::Mutex::new(Some(bytes))))
    }

    pub(in crate::reuse::ranges) fn bytes(&self) -> Option<&'static mut [u8]> {
        self.0.lock().unwrap().take()
    }
}

/// No owner here crashes inside a store, so a plain one is enough.
fn publish(word: &mut [u8; 8], value: u64) {
    *word = value.to_le_bytes();
}

/// How many times the counting store published.
static STORE_CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// A store that publishes as the host's does and counts its calls.
fn counting_store(word: &mut [u8; 8], value: u64) {
    STORE_CALLS.fetch_add(1, Ordering::SeqCst);
    *word = value.to_le_bytes();
}

enum BetweenTicks {
    Count(mpsc::Sender<usize>),
    Pause {
        ready: mpsc::Sender<()>,
        resume: mpsc::Receiver<()>,
    },
}

/// The owner lives in a thread-local: `start` and every `tick` run on the
/// thread that created it.
pub(crate) struct Server {
    pub(in crate::reuse::ranges) path: String,
    stop: Arc<AtomicBool>,
    control: mpsc::Sender<BetweenTicks>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    /// Start an owner under `epoch`; `None` is an owner without a budget.
    pub(crate) fn start(
        epoch: u64,
        total: u64,
        reserve: u64,
        table: Option<&'static mut [u8]>,
        back: &Table,
    ) -> Server {
        Self::start_storing(epoch, total, reserve, table, back, publish)
    }

    /// As `start`, with the store the owner attaches the table with.
    fn start_storing(
        epoch: u64,
        total: u64,
        reserve: u64,
        table: Option<&'static mut [u8]>,
        back: &Table,
        store: crate::memory::host::MarkerStore,
    ) -> Server {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = format!(
            "/tmp/lh-admission-test-{}-{}.sock",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let _ = std::fs::remove_file(&path);
        let stop = Arc::new(AtomicBool::new(false));
        let (started, ready) = std::sync::mpsc::channel();
        let (control, queries) = mpsc::channel();
        let thread = {
            let path = path.clone();
            let stop = Arc::clone(&stop);
            let slot = back.clone();
            std::thread::spawn(move || {
                let config = segments::parse("none", 7, std::path::Path::new("/pgdata")).unwrap();
                let limits = (total > 0).then(|| Limits::new(total, reserve).unwrap());
                let table = table.map(|bytes| (bytes, store));
                super::local::start_with_table(&path, 4096, &config, table, epoch, limits).unwrap();
                // The socket path exists before listen and table attachment.
                let _ = started.send(());
                let mut accepted = 0;
                while !stop.load(Ordering::Relaxed) {
                    if let Ok(command) = queries.try_recv() {
                        match command {
                            BetweenTicks::Count(reply) => {
                                let _ = reply.send(accepted);
                            }
                            BetweenTicks::Pause { ready, resume } => {
                                let _ = ready.send(());
                                // A panic in the caller also drops its sender.
                                let _ = resume.recv();
                            }
                        }
                    }
                    if super::local::tick() {
                        accepted += 1;
                    } else {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                *slot.0.lock().unwrap() = super::local::stop_with_table();
            })
        };
        // Own the thread before waiting so timeout or early exit also
        // stops and joins it and removes the socket.
        let server = Server {
            path,
            stop,
            control,
            thread: Some(thread),
        };
        ready
            .recv_timeout(Duration::from_secs(4))
            .expect("test owner failed to start");
        server
    }

    pub(crate) fn client(&self) -> Client {
        Client {
            path: Some(self.path.clone().into()),
            partition: [0; 32],
            permitted: super::PERMITTED.with(Clone::clone),
        }
    }

    fn while_paused<T>(&self, run: impl FnOnce() -> T) -> T {
        let (ready, waiting) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        self.control
            .send(BetweenTicks::Pause { ready, resume })
            .unwrap();
        waiting.recv_timeout(Duration::from_secs(4)).unwrap();
        let result = run();
        drop(release);
        result
    }

    fn status(&self) -> serde_json::Value {
        let doc = super::local::status(&self.path).unwrap();
        serde_json::from_slice(&doc).unwrap()
    }

    // A synchronous status request fences earlier connections. Ask the
    // owner thread for its count between ticks, so the tick that sent
    // the status reply has also returned. The count includes that reply.
    fn memory_trace(&self) -> (serde_json::Value, usize) {
        let memory = self.memory();
        let (reply, count) = std::sync::mpsc::channel();
        self.control.send(BetweenTicks::Count(reply)).unwrap();
        (memory, count.recv_timeout(Duration::from_secs(4)).unwrap())
    }

    pub(in crate::reuse::ranges) fn memory(&self) -> serde_json::Value {
        self.status()["memory"].clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let joined = self.thread.take().map(std::thread::JoinHandle::join);
        let _ = std::fs::remove_file(&self.path);
        // A failing startup already unwinds the test on disconnection.
        if !std::thread::panicking() {
            if let Some(Err(panic)) = joined {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

#[test]
#[should_panic(expected = "test owner failed to start")]
fn a_failed_test_owner_is_never_returned_to_a_client() {
    // An empty table fails validation after the socket path is published.
    let _server = Server::start(1, MIB, 0, Some(&mut []), &Table::new());
}

#[test]
fn a_client_registers_reserves_and_releases_under_its_own_generation() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    let grant = client.reserve(GrantClass::Retention, 8 * MIB).unwrap();
    assert_eq!(grant.id, 0);
    let memory = server.memory();
    assert_eq!(memory["retention_bytes"], 8 * MIB);
    assert_eq!(memory["records"], 1);
    // The holder is the generation the owner observed, not anything the
    // client could have put on the wire.
    let holder = &memory["holders"][0];
    assert_eq!(holder["pid"], u64::from(std::process::id()));
    assert_eq!(holder["reservations"], 1);
    assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
    assert_eq!(server.memory()["retention_bytes"], 0);
    assert_eq!(
        client.release(grant.id),
        Some(ReleaseOutcome::AlreadyReleased),
        "a replayed receipt is completed"
    );
}

#[test]
fn independent_ledger_clients_charge_equal_buffers_separately_under_one_backend() {
    use crate::memory::front::{flush_all, set_enabled, ExecutionPermit};

    let table = Table::new();
    let server = Server::start(1, 8 * MIB, 2 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    let main = ExecutionPermit::take(4 * MIB).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            assert!(!crate::memory::front::enabled());
            super::set_owner(Some(&server.path));
            set_enabled(true);
            let helper = ExecutionPermit::take(4 * MIB).unwrap();
            assert_eq!(server.memory()["execution_bytes"], 8 * MIB);
            assert!(ExecutionPermit::take(1).is_err());
            drop(helper);
            flush_all();
        });
    });
    assert_eq!(server.memory()["execution_bytes"], 4 * MIB);
    drop(main);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    set_enabled(false);
    super::set_owner(None);
}

#[test]
fn a_retry_after_a_lost_reply_returns_the_first_grant() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    let first = client.reserve(GrantClass::Execution, 8 * MIB).unwrap();
    // The reply was lost and the client asks again under the same key.
    let again = client
        .reserve_with_key(GrantClass::Execution, 8 * MIB, first.key)
        .unwrap();
    assert_eq!(again, first);
    assert_eq!(
        server.memory()["execution_bytes"],
        8 * MIB,
        "nothing is booked twice"
    );
    let next = client.reserve(GrantClass::Execution, 8 * MIB).unwrap();
    assert_ne!(next.key, first.key);
    assert_eq!(server.memory()["execution_bytes"], 16 * MIB);
}

#[test]
fn a_refused_grant_is_an_empty_reply_and_books_nothing() {
    let table = Table::new();
    let server = Server::start(1, 8 * MIB, 2 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    // Retention may not take the execution reserve.
    assert!(client.reserve(GrantClass::Retention, 7 * MIB).is_none());
    assert!(client.reserve(GrantClass::Retention, 6 * MIB).is_some());
    // The whole total is more than the ledger funds.
    assert!(client.reserve(GrantClass::Execution, 3 * MIB).is_none());
    assert_eq!(server.memory()["records"], 1);
    assert_eq!(server.memory()["refused"], 2);
}

#[test]
fn an_owner_without_a_budget_says_so() {
    let server = Server::start(1, 0, 0, None, &Table::new());
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::Off));
    assert!(client.reserve(GrantClass::Retention, MIB).is_none());
    assert!(server.memory().is_null());
}

#[test]
fn a_successor_owner_admits_against_the_book_before_registration() {
    let table = Table::new();
    let first = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let grant = {
        let client = first.client();
        client.register();
        // The raw request below uses key 2. Keep both fixture keys
        // independent of reservations made by other tests in this process.
        client
            .reserve_with_key(GrantClass::Retention, 8 * MIB, 1)
            .unwrap()
    };
    drop(first);
    // The previous owner exited cleanly; its successor finds the grant
    // booked and accounts for it when serving a new grant.
    let second = Server::start(2, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = second.client();
    let memory = second.memory();
    assert_eq!(memory["retention_bytes"], 8 * MIB);
    assert_eq!(memory["epoch"], 2);
    assert_eq!(memory["recovering"], false);
    let request = super::Request {
        epoch: 2,
        size: MIB,
        ..super::Request::ledger(super::Operation::Reserve, 2, 0, GrantClass::Execution)
    };
    let response = client.exchange_raw(&request).unwrap();
    assert_eq!(response[0], super::reply::GRANTED);
    assert_eq!(
        u64::from_be_bytes(response[1..].try_into().unwrap()),
        grant.id + 1
    );
    assert_eq!(client.register(), Some(Budget::On));
    assert_eq!(second.memory()["execution_bytes"], MIB);
    // A receipt from before the rollover still names its grant.
    assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
    assert_eq!(second.memory()["retention_bytes"], 0);
}

#[test]
fn a_stale_epoch_on_the_wire_is_refused() {
    let table = Table::new();
    let server = Server::start(7, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    let grant = client.reserve(GrantClass::Retention, MIB).unwrap();
    assert!(
        client.exchange_raw(&super::Request {
            op: super::Operation::Release,
            id: [0; 32],
            length: 0,
            tag: String::new(),
            start: 0,
            size: 0,
            epoch: 6,
            key: 0,
            reservation: grant.id,
            following: Vec::new(),
            class: 0,
            prefix: false,
        }) == Some(vec![3]),
        "not released: retryable under the current epoch"
    );
    assert_eq!(
        server.memory()["retention_bytes"],
        MIB,
        "an older epoch's receipt changes nothing"
    );
    assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
}

#[test]
fn the_slots_limit_is_taken_from_the_table() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    for _ in 0..SLOTS - 2 {
        client.reserve(GrantClass::Retention, MIB).unwrap();
    }
    assert!(client.reserve(GrantClass::Retention, MIB).is_none());
    assert!(client.reserve(GrantClass::Execution, MIB).is_some());
    assert!(
        client.reserve(GrantClass::Execution, MIB).is_none(),
        "the last record is the drain's"
    );
    let drain = client.reserve(GrantClass::Drain, MIB).unwrap();
    assert_eq!(server.memory()["records"], SLOTS);
    assert_eq!(client.release(drain.id), Some(ReleaseOutcome::Released));
    let _ = NonZeroUsize::new(SLOTS);
}

/// The front-end over the socket: credit from the owner, released when the
/// entries die, kept when no owner acknowledges.
#[test]
fn the_front_end_takes_credit_from_the_owner_and_returns_it() {
    use crate::memory::front::{acquire, flush_all, release, Credit};
    let table = Table::new();
    let server = Server::start(1, 8 * MIB, 2 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    flush_all();
    // Retention may take 6 MiB (the total less the reserve).
    let Credit::Granted(first) = acquire(4 * MIB) else {
        panic!("the first request is granted");
    };
    assert_eq!(server.memory()["retention_bytes"], 4 * MIB);
    let Credit::Granted(second) = acquire(2 * MIB) else {
        panic!("retention up to the limit is granted");
    };
    // Retention never draws on execution credit: past the retention
    // ceiling the whole request is refused, never half-funded.
    assert!(matches!(acquire(2 * MIB), Credit::Refused));
    assert_eq!(server.memory()["execution_bytes"], 0);
    assert!(matches!(acquire(1), Credit::Refused));
    assert_eq!(
        server.memory()["refused"],
        2,
        "one count per refused request"
    );
    release(first);
    release(second);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    assert_eq!(server.memory()["retention_bytes"], 0);
    assert_eq!(server.memory()["execution_bytes"], 0);
    super::set_owner(None);
}

/// The reviewer's controls (2026-12-16), each over the socket.

#[test]
fn a_lost_owner_leaves_an_enabled_budget_refusing_not_unbudgeted() {
    use crate::memory::front::{acquire, flush_all, release, Credit};
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let Credit::Granted(first) = acquire(MIB) else {
        panic!("granted");
    };
    drop(server);
    // Enabled, with no owner to ask: retention is declined, never funded
    // from the backend's own cap.
    assert_eq!(acquire(MIB), Credit::Refused);
    // A successor on the same table answers again, on its own socket: the
    // backend's owner address is refreshed at its next configuration.
    let server = Server::start(2, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let Credit::Granted(grant) = acquire(MIB) else {
        panic!("the successor funds again");
    };
    release(first);
    release(grant);
    flush_all();
    assert_eq!(
        server.memory()["records"],
        0,
        "every grant, the lost owner's included, released under the successor"
    );
    super::set_owner(None);
}

#[test]
fn a_stale_epoch_receipt_stays_pending_until_the_current_epoch_completes_it() {
    use crate::memory::front::{acquire, flush_all, release, Credit};
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let Credit::Granted(grant) = acquire(MIB) else {
        panic!("granted");
    };
    let client = server.client();
    client.register();
    drop(server);
    let server = Server::start(2, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let successor = server.client();
    // A receipt under the epoch the backend remembers is retryable, and the
    // client repeats it under the current one: nothing stays booked.
    assert_eq!(successor.release_once(grant), Some(ReleaseOutcome::Retry));
    assert_eq!(successor.release(grant), Some(ReleaseOutcome::Released));
    release(grant);
    flush_all();
    assert_eq!(
        server.memory()["records"],
        0,
        "1 KiB stayed booked after the rollover"
    );
    super::set_owner(None);
}

#[test]
fn a_fenced_owner_declines_retention_and_says_why() {
    use crate::memory::front::{acquire, Credit};
    let table = Table::new();
    {
        let _server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    }
    // Unreadable to the next owner: fenced, and reported as such.
    if let Some(bytes) = table.0.lock().unwrap().as_mut() {
        bytes[4] = 0xff;
    }
    let server = Server::start(2, 100 * MIB, 25 * MIB, table.bytes(), &table);
    assert_eq!(server.client().register(), Some(Budget::Fenced));
    let mut request =
        super::Request::ledger(super::Operation::Reserve, 1, 0, GrantClass::Execution);
    request.size = MIB;
    assert_eq!(
        server.client().exchange_raw(&request).as_deref(),
        Some(&[super::reply::RETRY][..]),
        "a fenced owner cannot say a previously sent key was denied"
    );
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    assert_eq!(acquire(MIB), Credit::Refused, "a fenced table never funds");
    super::set_owner(None);
}

#[test]
fn a_retry_of_another_shape_is_refused_on_the_wire() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    let first = client.reserve(GrantClass::Retention, 8 * MIB).unwrap();
    let other = client.exchange_raw(&super::Request {
        op: super::Operation::Reserve,
        id: [0; 32],
        length: 0,
        tag: String::new(),
        start: 0,
        size: 4 * MIB,
        epoch: 1,
        key: first.key,
        reservation: 0,
        following: Vec::new(),
        class: 1,
        prefix: false,
    });
    assert_eq!(
        other.as_deref(),
        Some(&[4u8][..]),
        "a retry of another size is a mismatch"
    );
    assert_eq!(server.memory()["records"], 1);
}

#[test]
fn a_duplicate_publish_keeps_one_record() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    let tag = "\"12345678901234567890123456789012\"";
    for _ in 0..2 {
        client.publish([7; 32], 8192, tag, 12, &[9u8; 1800]);
    }
    let memory = server.memory();
    assert_eq!(memory["records"], 1, "one resident entry, one record");
    assert_eq!(memory["holders_total"], 1);
}

#[test]
fn both_lookup_shapes_serve_the_same_charged_bytes() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    let tag = "\"12345678901234567890123456789012\"";
    client.publish([7; 32], 8192, tag, 12, &[9u8; 1800]);
    let tiered = client.lookup([7; 32], 8192, tag, 12, 100).unwrap();
    let plain = client.exchange_raw(&super::Request {
        op: super::Operation::Lookup,
        id: [7; 32],
        length: 8192,
        tag: tag.to_owned(),
        start: 12,
        size: 100,
        epoch: 0,
        key: 0,
        reservation: 0,
        following: Vec::new(),
        class: 0,
        prefix: false,
    });
    assert_eq!(
        plain.as_deref(),
        Some(&tiered.1[..]),
        "the legacy shape carries the same bytes"
    );
    assert_eq!(tiered.0, super::Tier::Memory, "resident");
}

#[test]
fn a_reader_holding_the_payload_keeps_its_credit_until_the_last_drop() {
    use crate::memory::front::flush_all;
    use crate::reuse::store::{Authority, Held, Store};
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let authority = Authority::s3(
        "bucket",
        &crate::storage::S3Options {
            endpoint: Some("http://127.0.0.1:1".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("key".into()),
            secret_access_key: Some("secret".into()),
            path_style: true,
        },
    );
    let store = Store::new(1 << 20);
    store.insert(
        &authority,
        "object",
        b"0123456789",
        "\"12345678901234567890123456789012\"",
        crate::reuse::metadata_age::asking(),
    );
    assert_eq!(server.memory()["records"], 1);
    let Held::Stored { bytes: reader, .. } = store.held(&authority, "object") else {
        panic!("stored");
    };
    // Evicted from the store while the reader holds the bytes: the credit
    // stays until the last holder lets go.
    store.set_max_bytes(0);
    flush_all();
    assert_eq!(
        server.memory()["records"],
        1,
        "the credit went with the entry, not the payload"
    );
    let another = reader.clone();
    drop(reader);
    std::thread::spawn(move || {
        assert_eq!(&another[..], b"0123456789");
        drop(another);
    })
    .join()
    .unwrap();
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    super::set_owner(None);
}

#[test]
fn a_refused_private_publish_returns_its_receipt() {
    use super::super::owner::ReaderCache;
    use crate::memory::front::flush_all;
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    crate::memory::front::set_enabled(true);
    let tag: std::sync::Arc<str> = std::sync::Arc::from("\"12345678901234567890123456789012\"");
    // The private pool is this thread's, sized as a session configures it.
    super::super::set_capacity(64 * 1024);
    let pool = super::super::STORE.with(std::clone::Clone::clone);
    let private = ReaderCache::from_pool(&pool);
    private.publish([7; 32], 8192, &tag, 12, &[9u8; 1800]);
    assert_eq!(server.memory()["records"], 1, "the first publish is funded");
    // The same range again is covered: nothing retained, and its receipt
    // returned at once.
    private.publish([7; 32], 8192, &tag, 12, &[9u8; 1800]);
    flush_all();
    assert_eq!(
        server.memory()["records"],
        1,
        "two ledger records for one entry"
    );
    super::super::clear();
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    super::set_owner(None);
}

#[test]
fn execution_credit_funds_the_entire_buffer_and_drains_before_the_next_open() {
    use crate::memory::front::{flush_all, set_enabled, ExecutionPermit, MINIMUM_WINDOW};
    let table = Table::new();
    let server = Server::start(1, MINIMUM_WINDOW, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    assert!(ExecutionPermit::take(2 * MINIMUM_WINDOW).is_err());
    let permit = ExecutionPermit::take(MINIMUM_WINDOW).unwrap();
    assert_eq!(server.memory()["execution_bytes"], MINIMUM_WINDOW);
    drop(permit);
    let next = ExecutionPermit::take(MINIMUM_WINDOW).expect("release preceding window first");
    assert_eq!(server.memory()["records"], 1);
    drop(next);
    flush_all();
    assert_eq!(server.memory()["records"], 0);

    super::set_owner(None);
    assert!(ExecutionPermit::take(MINIMUM_WINDOW).is_err());
}

#[test]
fn retained_output_stays_outside_the_instance_ledger() {
    use crate::memory::front::{flush_all, set_enabled, ExecutionPermit};
    use crate::retained_batch::{ReaderAdmission, RetainedBatchBudget};
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::record_batch::RecordBatch;

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LedgerVector {
        version: u8,
        ledger_capacity_bytes: u64,
        probe_bytes: u64,
        input_keys: [i64; 2],
        input_capacity_bytes: usize,
        slice_index: usize,
        slice_key: i64,
    }

    let json = include_str!("../../tests/fixtures/reader-f5-ledger-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let v: LedgerVector = serde_json::from_str(json).unwrap();
    assert_eq!(v.version, 1);
    assert!(v.probe_bytes > 0 && v.probe_bytes < v.ledger_capacity_bytes);
    assert!(v.input_capacity_bytes > size_of_val(&v.input_keys));
    assert!(v.input_capacity_bytes as u64 <= v.ledger_capacity_bytes);
    assert_eq!(v.slice_index, 1);
    assert_ne!(v.input_keys[0], v.slice_key);

    let table = Table::new();
    let server = Server::start(1, v.ledger_capacity_bytes, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);

    // Exercise the owned reader's output budget on the very thread that
    // can charge this owner. Start after decode, outside any input credit.
    let check_output = || {
        let (before, mut count) = server.memory_trace();
        let mut check_unchanged = || {
            let (after, accepted) = server.memory_trace();
            count += 1; // Only the status connection in memory_trace.
            assert_eq!(after, before);
            assert_eq!(accepted, count);
        };
        let mut keys = Vec::with_capacity(v.input_capacity_bytes / size_of::<i64>());
        keys.extend_from_slice(&v.input_keys);
        let values = Arc::new(Int64Array::from(keys)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("k", values)]).unwrap();
        let bytes = batch.column(0).to_data().buffers()[0].capacity();
        assert_eq!(bytes, v.input_capacity_bytes);
        let owner = ReaderAdmission::new(1, 1, bytes);
        let mut budget = RetainedBatchBudget::new(1, bytes);
        budget.attach(&owner);
        let output = budget.retain(batch).unwrap();
        assert_eq!(owner.retained_batches(), 1);
        assert_eq!(owner.retained_bytes(), bytes);
        check_unchanged();

        let slice = output.record_batch().column(0).slice(v.slice_index, 1);
        drop((output, budget));
        let keys = slice.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(keys.values().as_ref(), &[v.slice_key]);
        assert_eq!(owner.retained_batches(), 1);
        assert_eq!(owner.retained_bytes(), bytes);
        check_unchanged();
        std::thread::spawn(move || drop(slice)).join().unwrap();
        flush_all();
        assert_eq!(owner.retained_batches(), 0);
        assert_eq!(owner.retained_bytes(), 0);
        assert_eq!(owner.peak_retained_bytes(), bytes);
        check_unchanged();
    };

    // A full ledger exposes a refused charge even if the caller ignores
    // the refusal. A free ledger exposes an opportunistic reservation.
    let mut idle = server.memory();
    assert_eq!(idle["records"], 0);
    assert_eq!(idle["execution_bytes"], 0);
    assert_eq!(idle["retention_bytes"], 0);
    assert_eq!(idle["refused"], 0);
    let permit = ExecutionPermit::take(v.ledger_capacity_bytes).unwrap();
    let mut full = server.memory();
    assert_eq!(full["execution_bytes"], v.ledger_capacity_bytes);
    assert_eq!(full["records"], 1);
    assert_eq!(full["refused"], 0);
    assert!(matches!(
        ExecutionPermit::take(v.probe_bytes),
        Err(crate::storage::StorageError::MemoryBudgetExhausted(_))
    ));
    full["refused"] = 1.into();
    assert_eq!(server.memory(), full);
    check_output();
    drop(permit);
    flush_all();
    idle["refused"] = 1.into();
    assert_eq!(server.memory(), idle);
    check_output();

    // The same probe must succeed after the full grant has drained.
    let probe = ExecutionPermit::take(v.probe_bytes).unwrap();
    let charged = server.memory();
    assert_eq!(charged["execution_bytes"], v.probe_bytes);
    assert_eq!(charged["records"], 1);
    drop(probe);
    flush_all();
    assert_eq!(server.memory(), idle);
    set_enabled(false);
    super::set_owner(None);
}

#[test]
fn borrowed_credit_follows_the_last_slice() {
    use crate::memory::front::{flush_all, set_enabled, MINIMUM_WINDOW};
    use crate::memory::read::ReadBudget;
    let table = Table::new();
    let server = Server::start(1, MINIMUM_WINDOW, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    let budget = ReadBudget::start(None).unwrap().unwrap();
    let first =
        budget.claim(MINIMUM_WINDOW).unwrap().into_bytes(vec![
            0;
            usize::try_from(MINIMUM_WINDOW)
                .unwrap()
        ]);
    let tail = first.slice(64..);
    drop(first);
    assert!(
        budget.claim(1).is_err(),
        "the slice still owns the funded bytes"
    );
    drop(budget);
    flush_all();
    assert_eq!(server.memory()["execution_bytes"], MINIMUM_WINDOW);
    std::thread::spawn(move || drop(tail)).join().unwrap();
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn a_cap_below_the_minimum_window_refuses_the_open() {
    use crate::memory::front::set_enabled;
    use crate::memory::read::ReadBudget;
    let table = Table::new();
    let server = Server::start(1, 100 * 1024, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    assert!(ReadBudget::start(None).is_err());
    assert_eq!(server.memory()["records"], 0);
    assert!(server.memory()["refused"].as_u64().unwrap() >= 1);
}

#[test]
fn reserve_and_release_refresh_epoch_after_owner_replacement() {
    let table = Table::new();
    let first = Server::start(1, MIB, 0, table.bytes(), &table);
    let client = first.client();
    assert_eq!(client.register(), Some(Budget::On));
    let original = client.reserve(GrantClass::Execution, 64).unwrap();
    drop(first);
    let second = Server::start(2, MIB, 0, table.bytes(), &table);
    let client = second.client();
    let next = client
        .reserve(GrantClass::Execution, 64)
        .expect("retry under epoch 2");
    assert_eq!(second.memory()["execution_bytes"], 128);
    super::EPOCH.set(1);
    assert_eq!(
        client.release(original.id),
        Some(super::ReleaseOutcome::Released)
    );
    assert_eq!(
        client.release(next.id),
        Some(super::ReleaseOutcome::Released)
    );
    assert_eq!(second.memory()["records"], 0);
}

#[test]
fn a_declined_upload_leaves_no_body_or_resident_charge() {
    let table = Table::new();
    let server = Server::start(1, 16, 0, table.bytes(), &table);
    let client = server.client();
    let tag = r#""0123456789abcdef0123456789abcdef""#;
    client.publish([1; 32], 32, tag, 0, &[7; 32]);
    assert_eq!(server.memory()["records"], 0);
    assert_eq!(server.memory()["refused"], 1);
    assert!(client.lookup([1; 32], 32, tag, 0, 8).is_none());
}

#[test]
fn retained_projection_credit_follows_the_decoder_slice_and_protects_execution() {
    use crate::memory::front::{flush_all, set_enabled, MINIMUM_WINDOW};
    use crate::memory::read::{retain_projection, ReadBudget};
    use crate::storage::StorageError;

    let table = Table::new();
    let server = Server::start(
        1,
        MINIMUM_WINDOW + 32_769,
        MINIMUM_WINDOW,
        table.bytes(),
        &table,
    );
    super::set_owner(Some(&server.path));
    set_enabled(true);
    assert!(retain_projection(32_768, || Err(StorageError::ReadInterrupted)).is_err());
    flush_all();
    assert_eq!(server.memory()["retention_bytes"], 0);
    let window = retain_projection(32_768, || {
        assert_eq!(server.memory()["retention_bytes"], 32_769);
        Ok(vec![7; 32_768])
    })
    .unwrap()
    .unwrap();
    let slice = window.slice(32_000..);
    drop(window);
    flush_all();
    assert_eq!(server.memory()["retention_bytes"], 32_769);
    assert!(
        retain_projection(512, || panic!("a refused window performed I/O"))
            .unwrap()
            .is_none()
    );
    let execution = ReadBudget::start(None).unwrap().unwrap();
    assert_eq!(server.memory()["execution_bytes"], MINIMUM_WINDOW);
    std::thread::spawn(move || drop(slice)).join().unwrap();
    flush_all();
    assert_eq!(server.memory()["retention_bytes"], 0);
    drop(execution);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

// Run one scripted task through the same startup and join as a scan.
fn helper(bytes: u64, run: impl Fn() + Send + Sync + 'static) -> crate::scan_helpers::ScanPool {
    use crate::scan_helpers::{Limits as QueueLimits, ScanPool};
    ScanPool::launch(
        1,
        crate::storage::ReadCancellation::default(),
        QueueLimits {
            caller_bytes: 0,
            execution_bytes: bytes,
            workers: 1,
            batches: 1,
            bytes: 1,
        },
        move |_, _| {
            run();
            Ok(())
        },
        |worker| std::thread::Builder::new().spawn(worker),
    )
    .unwrap()
}

#[test]
fn scan_helpers_return_final_slice_credit_after_worker_exit() {
    use crate::memory::front::{flush_all, has_pending_releases, set_enabled, MINIMUM_WINDOW};
    use crate::memory::read::ReadBudget;

    let table = Table::new();
    let first = Server::start(1, 2 * MINIMUM_WINDOW, 0, table.bytes(), &table);
    super::set_owner(Some(&first.path));
    set_enabled(true);
    let (send, slices) = std::sync::mpsc::channel();
    let open = || {
        let send = send.clone();
        helper(MINIMUM_WINDOW, move || {
            let budget = ReadBudget::start(None).unwrap().expect("worker budget");
            assert!(budget.claim(MINIMUM_WINDOW + 1).is_err());
            let data = budget.claim(MINIMUM_WINDOW).unwrap().into_bytes(vec![
                0;
                usize::try_from(
                    MINIMUM_WINDOW
                )
                .unwrap()
            ]);
            send.send(data.slice(64..)).unwrap();
        })
    };
    let mut a = open();
    let mut b = open();
    assert!(a.next().unwrap().is_none());
    assert!(b.next().unwrap().is_none());
    drop((a, b));
    let a = slices.try_recv().unwrap();
    let b = slices.try_recv().unwrap();
    flush_all();
    assert_eq!(first.memory()["execution_bytes"], 2 * MINIMUM_WINDOW);
    std::thread::spawn(move || drop(a)).join().unwrap();
    flush_all();
    assert_eq!(first.memory()["execution_bytes"], MINIMUM_WINDOW);
    drop(first);
    drop(b);
    flush_all();
    assert!(has_pending_releases());
    let second = Server::start(2, 2 * MINIMUM_WINDOW, 0, table.bytes(), &table);
    super::set_owner(Some(&second.path));
    assert_eq!(second.memory()["execution_bytes"], MINIMUM_WINDOW);
    flush_all();
    assert_eq!(second.memory()["records"], 0);
    assert!(!has_pending_releases());
}

#[test]
fn scan_helpers_refuse_unfunded_work_without_calling_a_refresh_callback() {
    use crate::memory::front::{acquire, Credit, ExecutionPermit};
    static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    extern "C" fn refresh(_: *mut u8, _: usize) -> usize {
        CALLS.fetch_add(1, Ordering::Relaxed);
        0
    }
    let table = Table::new();
    let server = Server::start(1, 1, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    super::set_published_address(Some(refresh));
    crate::memory::front::set_enabled(true);
    let mut pool = helper(1, || {
        super::set_published_address(Some(refresh));
        assert!(super::owner_client().is_none());
        assert!(ExecutionPermit::take(2).is_err());
        assert_eq!(acquire(1), Credit::Refused);
        assert!(super::current_client().is_none());
    });
    assert!(pool.next().unwrap().is_none());
    assert_eq!(CALLS.load(Ordering::Relaxed), 0);
    crate::memory::front::flush_all();
    super::set_owner(None);
    assert!(ExecutionPermit::take(1).is_err());
    assert_eq!(CALLS.load(Ordering::Relaxed), 1);
}

#[test]
fn a_helper_reuses_ranges_under_the_backends_live_switch_and_no_budget() {
    let server = Server::start(1, 0, 0, None, &Table::new());
    // The client a scan captures, as its planning does.
    super::attach_catalog(Some(server.path.clone()), [1; 4], [b"route"; 4]);
    let client = super::current_client().unwrap();
    super::attach_catalog(None, [0; 4], [b""; 4]);
    let tag = "\"12345678901234567890123456789012\"";
    // What one helper finds, and whether what it publishes stays. The test
    // owner holds one entry at a time.
    let on_helper = |id: u8| {
        client.publish([7; 32], 8192, tag, 12, &[9u8; 1800]);
        let lent = client.clone();
        let (send, got) = std::sync::mpsc::channel();
        let mut pool = helper(1, move || {
            let hit = lent.lookup([7; 32], 8192, tag, 12, 100);
            lent.publish([id; 32], 8192, tag, 0, &[3u8; 1024]);
            send.send(hit.map(|(_, bytes)| bytes)).unwrap();
        });
        assert!(pool.next().unwrap().is_none());
        let kept = client.lookup([id; 32], 8192, tag, 0, 1024).is_some();
        (got.recv().unwrap(), kept)
    };
    assert_eq!(on_helper(1), (Some(vec![9; 100]), true));
    // The scan captured its client before the session's change.
    super::permit(false);
    assert_eq!(on_helper(2), (None, false));
    super::permit(true);
    assert!(client.lookup([2; 32], 8192, tag, 0, 1024).is_none());
    assert_eq!(on_helper(3), (Some(vec![9; 100]), true));
    // A helper reaches no ledger even where it may reuse.
    let ledger = client.clone();
    let mut pool = helper(1, move || {
        assert!(ledger.reserve(super::GrantClass::Execution, 1).is_none());
        assert!(super::owner_client().is_none());
    });
    assert!(pool.next().unwrap().is_none());
}

#[test]
fn a_helper_under_a_budget_reuses_nothing() {
    // Credit is plentiful, so only the rule for helpers can refuse.
    let table = Table::new();
    let server = Server::start(1, 1 << 20, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    super::attach_catalog(Some(server.path.clone()), [1; 4], [b"route"; 4]);
    let client = super::current_client().unwrap();
    super::attach_catalog(None, [0; 4], [b""; 4]);
    let tag = "\"12345678901234567890123456789012\"";
    client.publish([7; 32], 8192, tag, 12, &[9u8; 1800]);
    let kept = || client.lookup([7; 32], 8192, tag, 12, 100).is_some();
    assert!(kept(), "the owner holds the range");
    crate::memory::front::set_enabled(true);
    let lent = client.clone();
    let mut pool = helper(1, move || {
        assert!(crate::memory::front::enabled());
        assert!(lent.lookup([7; 32], 8192, tag, 12, 100).is_none());
    });
    assert!(pool.next().unwrap().is_none());
    drop(pool);
    assert!(kept(), "only the helper was refused");
    crate::memory::front::flush_all();
    crate::memory::front::set_enabled(false);
}

// Forward a single reserve to the real owner. Close the listener before
// replying so retries (and any follow-up release) cannot reach this path.
fn one_reserve(server: &Server, lose_reply: bool, run: impl FnOnce(Client)) -> u32 {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay");
    let socket = UnixListener::bind(&path).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = server.path.clone();
    let relay = std::thread::spawn(move || {
        let (mut stream, _) = socket.accept().unwrap();
        drop(socket);
        let mut len = [0; 2];
        stream.read_exact(&mut len).unwrap();
        let mut body = vec![0; usize::from(u16::from_be_bytes(len))];
        stream.read_exact(&mut body).unwrap();
        let request: super::Request = serde_json::from_slice(&body).unwrap();
        assert!(request.op == super::Operation::Reserve);
        let reply = super::local::exchange(&owner, &request, &[]).unwrap();
        assert_eq!(reply[0], super::reply::GRANTED);
        if !lose_reply {
            stream
                .write_all(&u32::try_from(reply.len()).unwrap().to_be_bytes())
                .unwrap();
            stream.write_all(&reply).unwrap();
        }
        tx.send(request.key).unwrap();
    });
    run(Client {
        path: Some(path.to_str().unwrap().into()),
        partition: [0; 32],
        permitted: super::PERMITTED.with(Clone::clone),
    });
    let key = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("no reservation");
    relay.join().unwrap();
    key
}

#[test]
fn scan_helpers_resolve_a_lost_grant_before_a_sibling_takes_the_last_byte() {
    use crate::memory::front::{flush_all, has_pending_releases, set_enabled, ExecutionPermit};
    let table = Table::new();
    let server = Server::start(1, MIB, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    one_reserve(&server, true, |client| {
        assert!(client.reserve(GrantClass::Execution, MIB).is_none());
    });
    assert_eq!(server.memory()["execution_bytes"], MIB);
    assert!(has_pending_releases(), "backend must notice a lost grant");
    let mut sibling = helper(MIB, || {
        drop(ExecutionPermit::take(MIB).expect("resolve before reserving"));
    });
    assert!(sibling.next().unwrap().is_none());
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    assert!(!has_pending_releases());
}

#[test]
fn scan_helpers_queue_the_sixteenth_release_without_recursive_resolution() {
    use crate::memory::front::{flush_all, has_pending_releases, set_enabled, ReleaseOnDrop};
    let table = Table::new();
    let server = Server::start(1, MIB, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    let receipt = server
        .client()
        .reserve(GrantClass::Execution, 1)
        .unwrap()
        .id;
    assert_eq!(
        server.client().release(receipt),
        Some(ReleaseOutcome::Released)
    );
    let first = one_reserve(&server, true, |client| {
        assert!(client.reserve(GrantClass::Execution, 64).is_none());
    });
    // Already acknowledged receipts are safe to replay.
    for _ in 0..15 {
        drop(ReleaseOnDrop::new(receipt));
    }
    let replay = one_reserve(&server, false, |client| {
        let (sent, done) = std::sync::mpsc::channel();
        let ledger = super::ledger();
        let caller = std::thread::spawn(move || {
            super::LEDGER.set(ledger);
            client.flush_all();
            sent.send(()).unwrap();
        });
        done.recv_timeout(Duration::from_secs(5))
            .expect("reservation replay stalled");
        caller.join().unwrap();
    });
    assert_eq!(first, replay);
    assert!(has_pending_releases());
    assert_eq!(server.memory()["execution_bytes"], 64);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    assert!(!has_pending_releases());
}

#[test]
fn scan_helpers_keep_a_release_visible_until_the_owner_acknowledges() {
    use crate::memory::front::{flush_all, has_pending_releases, set_enabled, ExecutionPermit};
    use std::os::unix::net::UnixListener;
    let table = Table::new();
    let server = Server::start(1, MIB, 0, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    set_enabled(true);
    drop(ExecutionPermit::take(MIB).unwrap());

    // Pause one pool's release before the owner has received it.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stale");
    let socket = UnixListener::bind(&path).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let listener = std::thread::spawn(move || tx.send(socket.accept().unwrap().0).unwrap());
    let ledger = super::ledger();
    let retiring = std::thread::spawn(move || {
        super::LEDGER.set(ledger);
        super::set_owner(path.to_str());
        flush_all();
    });
    let stream = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let visible = has_pending_releases();
    drop(stream);
    listener.join().unwrap();
    retiring.join().unwrap();
    let mut sibling = helper(MIB, || {
        drop(ExecutionPermit::take(MIB).expect("retry the earlier release first"));
    });

    assert!(visible, "the retiring pool hid the unacknowledged release");
    assert!(sibling.next().unwrap().is_none());
    flush_all();
    assert_eq!(server.memory()["records"], 0);
}

#[path = "helper_output_tests.rs"]
mod helper_output_tests;

#[test]
fn one_connection_settles_sixteen_releases_and_a_lost_reply_is_replayable() {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixListener;

    let table = Table::new();
    let server = Server::start(1, MIB, 0, table.bytes(), &table);
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    let ledger = super::Ledger::default();
    for _ in 1..16 {
        ledger.enqueue(client.reserve(GrantClass::Execution, 1).unwrap().id);
    }
    // The last slot is reserved for draining.
    ledger.enqueue(client.reserve(GrantClass::Drain, 1).unwrap().id);
    assert_eq!(server.memory()["records"], 16);
    let mut largest = super::Request::ledger(
        super::Operation::Release,
        0,
        u64::MAX,
        GrantClass::Execution,
    );
    largest.epoch = u64::MAX;
    largest.following = vec![u64::MAX; 15];
    assert!(serde_json::to_vec(&largest).unwrap().len() <= 512);
    largest.following = vec![0; 16];
    assert!(client.exchange_raw(&largest).is_none());
    assert_eq!(server.memory()["records"], 16);
    let dir = tempfile::tempdir().unwrap();
    // The relay accepts exactly one connection per pass. First lose the
    // owner's reply. Then acknowledge only one ID, as an old owner would.
    for (pass, expected) in [(0, 16), (1, 15), (2, 0)] {
        let path = dir.path().join(pass.to_string());
        let socket = UnixListener::bind(&path).unwrap();
        let owner = server.path.clone();
        let relay = std::thread::spawn(move || {
            let (mut stream, _) = socket.accept().unwrap();
            drop(socket);
            let mut len = [0; 2];
            stream.read_exact(&mut len).unwrap();
            let mut body = vec![0; usize::from(u16::from_be_bytes(len))];
            stream.read_exact(&mut body).unwrap();
            let request = serde_json::from_slice(&body).unwrap();
            let mut answer = super::local::exchange(&owner, &request, &[]).unwrap();
            if pass == 0 {
                return;
            }
            if pass == 1 {
                answer.truncate(1);
            }
            stream
                .write_all(&u32::try_from(answer.len()).unwrap().to_be_bytes())
                .unwrap();
            stream.write_all(&answer).unwrap();
        });
        ledger.flush(&Client {
            path: Some(path.to_str().unwrap().into()),
            partition: [0; 32],
            permitted: super::PERMITTED.with(Clone::clone),
        });
        relay.join().unwrap();
        assert_eq!(ledger.pending_count(), expected);
        assert_eq!(server.memory()["records"], 0);
    }
}

/// Module 21a's limit, in force against an owner whose socket takes the
/// connection and the request, but who never looks at them.
#[test]
fn a_silent_owner_is_given_up_after_the_products_limit() {
    use super::local::{exchange_within, PATIENCE};
    assert_eq!(PATIENCE, Duration::from_millis(200));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("silent");
    let silent = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let (given_up, outcome) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let request =
            super::Request::ledger(super::Operation::Register, 0, 0, GrantClass::Execution);
        let since = std::time::Instant::now();
        let answer = exchange_within(PATIENCE, path.to_str().unwrap(), &request, &[]);
        let _ = given_up.send((answer.map_err(|error| error.kind()), since.elapsed()));
    });
    let (answer, waited) = outcome
        .recv_timeout(Duration::from_secs(20))
        .expect("the client still waits");
    // Closing the connection would have been another kind of error.
    assert_eq!(answer, Err(std::io::ErrorKind::WouldBlock));
    assert!(waited >= PATIENCE, "{waited:?}");
    drop(silent);
}

/// A released credit is queued from destructors, which must not panic while
/// a statement is already failing.
#[test]
fn a_poisoned_release_queue_keeps_its_receipts() {
    let ledger = super::Ledger::default();
    ledger.enqueue(1);
    crate::test_poison::poison(|| ledger.pending.lock());
    assert_eq!(ledger.enqueue(2), 2);
    assert!(ledger.has_pending());

    // The next exchange still settles both with the owner.
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    ledger.flush(&client);
    assert_eq!(ledger.pending_count(), 0);
}

#[test]
fn an_owner_publishes_through_the_store_it_was_given() {
    // A fresh table is written in one piece. A later owner at a new epoch
    // publishes it, and nothing but the store it was handed can.
    let table = Table::new();
    {
        let server = Server::start_storing(7, MIB, 0, table.bytes(), &table, counting_store);
        assert_eq!(server.memory()["epoch"], 7);
    }
    let before = STORE_CALLS.load(Ordering::SeqCst);
    let server = Server::start_storing(8, MIB, 0, table.bytes(), &table, counting_store);
    assert_eq!(server.memory()["epoch"], 8);
    assert!(
        STORE_CALLS.load(Ordering::SeqCst) > before,
        "the owner attached without the store it was given"
    );
}
#[test]
fn staged_prefix_fits_both_live_limits_without_weakening_exact_requests() {
    use crate::memory::front::{self, acquire, Credit};
    let table = Table::new();
    let server = Server::start(1, 8 * MIB, 2 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    front::set_enabled(true);
    let client = server.client();
    let first = client.reserve(GrantClass::Retention, MIB).unwrap();
    for (execution, expected) in [(0, 5), (4, 3), (7, 0)] {
        let other = (execution != 0).then(|| {
            client
                .reserve(GrantClass::Execution, execution * MIB)
                .unwrap()
        });
        assert_eq!(acquire(9 * MIB), Credit::Refused);
        let (bytes, grant) = front::retain_prefix(1, 9 * MIB);
        assert_eq!(bytes as u64, expected * MIB);
        assert_eq!(grant.is_some(), expected > 0);
        assert_eq!(server.memory()["retention_bytes"], (expected + 1) * MIB);
        assert_eq!(server.memory()["execution_bytes"], execution * MIB);
        drop(grant);
        front::flush_all();
        assert_eq!(server.memory()["retention_bytes"], MIB);
        if let Some(other) = other {
            assert_eq!(client.release(other.id), Some(ReleaseOutcome::Released));
        }
    }
    assert_eq!(client.release(first.id), Some(ReleaseOutcome::Released));
    assert_eq!(server.memory()["records"], 0);
    front::set_enabled(false);
    super::set_owner(None);
}

#[test]
fn a_superseded_offer_neither_funds_the_prefix_nor_chases_more_offers() {
    let table = Table::new();
    let server = Server::start(1, 8 * MIB, 2 * MIB, table.bytes(), &table);
    let client = server.client();
    let mut competing = None;
    let mut requests = Vec::new();
    let result = Client::fund_prefix(1, 9 * MIB, |bytes| {
        requests.push(bytes);
        assert!(requests.len() <= 2);
        let reply = client.try_reserve(GrantClass::Retention, bytes, true)?;
        if competing.is_none() {
            assert_eq!(server.memory()["records"], 0);
            competing = client.reserve(GrantClass::Retention, MIB);
        }
        Some(reply)
    });
    assert!(result.is_none());
    assert_eq!(requests, [9 * MIB, 6 * MIB]);
    assert_eq!(server.memory()["retention_bytes"], MIB);
    assert_eq!(
        client.release(competing.unwrap().id),
        Some(ReleaseOutcome::Released)
    );
    assert_eq!(server.memory()["records"], 0);
}

#[test]
fn a_lost_prefix_grant_is_released_before_another_reservation() {
    let table = Table::new();
    let server = Server::start(1, MIB, 0, table.bytes(), &table);
    one_reserve(&server, true, |client| {
        assert!(client.reserve_prefix(1, MIB).is_none());
    });
    assert_eq!(server.memory()["retention_bytes"], MIB);
    let client = server.client();
    let (size, next) = client.reserve_prefix(1, MIB).unwrap();
    assert_eq!(size, MIB);
    assert_eq!(server.memory()["records"], 1);
    assert_eq!(client.release(next.id), Some(ReleaseOutcome::Released));
    assert_eq!(server.memory()["records"], 0);
}

/// 21e lifetime experiment. Compare two real indexes and the real owner
/// with independent copies (shipping) and an explicit test-only link.
/// Synthetic admission here does not qualify a new serving path.
#[test]
fn local_metadata_receipts_follow_the_last_holder_in_every_order() {
    use crate::cache::BlockCache;
    use crate::memory::front;
    use crate::reuse::store::{Held, Store};
    use crate::storage::{S3Options, StorageIo};

    #[derive(Clone, Copy)]
    enum Release {
        Validator,
        Handle,
        Pin,
    }
    use Release::{Handle, Pin, Validator};

    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    super::set_owner(Some(&server.path));
    front::set_enabled(true);
    let options = S3Options {
        endpoint: Some("http://fixture.invalid".into()),
        region: None,
        access_key_id: None,
        secret_access_key: None,
        path_style: true,
    };
    let io = StorageIo::test_handle(Box::new(object_store::memory::InMemory::new()), "admitted")
        .test_with_authority("bucket", &options);
    let auth = io.reuse_authority().unwrap();
    for linked in [false, true] {
        for order in [
            [Validator, Handle, Pin],
            [Validator, Pin, Handle],
            [Handle, Validator, Pin],
            [Handle, Pin, Validator],
            [Pin, Validator, Handle],
            [Pin, Handle, Validator],
        ] {
            let store = Store::new(4);
            let cache = BlockCache::new(4);
            store.insert(
                auth,
                "k",
                b"body",
                "v1",
                crate::reuse::metadata_age::asking(),
            );
            let Held::Stored { bytes, .. } = store.held(auth, "k") else {
                panic!("no candidate")
            };
            if linked {
                cache.test_link_whole(&io, "k", bytes.clone());
            } else {
                cache.keep_bytes(&io, "k", &bytes, true);
            }
            let mut pin = Some(bytes);
            let mut validator = true;
            let mut handle = true;
            let check = |validator: bool, handle: bool, pinned: bool| {
                front::flush_all();
                let shared = validator || pinned;
                let records = u64::from(shared) + u64::from(handle && (!linked || !shared));
                let memory = server.memory();
                assert_eq!(memory["records"], records);
                assert_eq!(memory["retention_bytes"], records * 4);
                assert_eq!(store.memory_stats().charged, u64::from(validator) * 4);
                assert_eq!(cache.memory_stats().charged, u64::from(handle) * 4);
                assert_eq!(
                    cache.held_bytes(&io, "k").as_deref(),
                    handle.then_some(b"body".as_slice())
                );
            };
            check(true, true, true);
            for release in order {
                match release {
                    Validator => {
                        assert!(store.discard(auth, "k"));
                        validator = false;
                    }
                    Handle => {
                        cache.set_max_bytes(0);
                        handle = false;
                    }
                    Pin => {
                        assert_eq!(&*pin.take().unwrap(), b"body");
                    }
                }
                check(validator, handle, pin.is_some());
            }
        }
    }
    super::set_owner(None);
}
