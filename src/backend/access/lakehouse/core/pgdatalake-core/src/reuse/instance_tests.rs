//! The owner's socket protocol for memory admission (memory plan M1): one
//! owner on its own thread with the table beside it, clients from the test
//! thread — whose generation is therefore the one the owner observes.
use super::super::segments;
use super::{Budget, Client, GrantClass};
use crate::memory::admission::Limits;
use crate::memory::host::table_bytes;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const SLOTS: usize = 16;
const MIB: u64 = 1024 * 1024;

/// A table that outlives one owner, as the shared memory segment does. One
/// owner holds it at a time: the harness hands it to a server, which puts
/// it back when it stops.
#[derive(Clone)]
struct Table(Arc<std::sync::Mutex<Option<&'static mut [u8]>>>);

impl Table {
    fn new() -> Self {
        let bytes: &'static mut [u8] =
            Box::leak(vec![0; table_bytes(SLOTS).unwrap()].into_boxed_slice());
        Self(Arc::new(std::sync::Mutex::new(Some(bytes))))
    }

    fn bytes(&self) -> Option<&'static mut [u8]> {
        self.0.lock().unwrap().take()
    }
}

/// The owner lives in a thread-local: `start` and every `tick` run on the
/// thread that created it.
struct Server {
    path: String,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    /// Start an owner under `epoch`; `None` is an owner without a budget.
    fn start(
        epoch: u64,
        total: u64,
        reserve: u64,
        table: Option<&'static mut [u8]>,
        back: &Table,
    ) -> Server {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = format!(
            "/tmp/lh-admission-test-{}-{}.sock",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let _ = std::fs::remove_file(&path);
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let path = path.clone();
            let stop = Arc::clone(&stop);
            let slot = back.clone();
            std::thread::spawn(move || {
                let config = segments::parse("none", 7, std::path::Path::new("/pgdata")).unwrap();
                let limits = (total > 0).then(|| Limits::new(total, reserve).unwrap());
                super::local::start_with_table(&path, 4096, &config, table, epoch, limits).unwrap();
                while !stop.load(Ordering::Relaxed) {
                    if !super::local::tick() {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                *slot.0.lock().unwrap() = super::local::stop_with_table();
            })
        };
        for _ in 0..4000 {
            if std::path::Path::new(&path).exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Server {
            path,
            stop,
            thread: Some(thread),
        }
    }

    fn client(&self) -> Client {
        Client {
            path: Some(self.path.clone().into()),
            partition: [0; 32],
        }
    }

    fn status(&self) -> serde_json::Value {
        let doc = super::local::status(&self.path).unwrap();
        serde_json::from_slice(&doc).unwrap()
    }

    fn memory(&self) -> serde_json::Value {
        self.status()["memory"].clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
        let _ = std::fs::remove_file(&self.path);
    }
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
    assert!(client.release(grant.id).unwrap());
    assert_eq!(server.memory()["retention_bytes"], 0);
    assert!(
        !client.release(grant.id).unwrap(),
        "a replayed receipt is a no-op"
    );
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
fn a_successor_owner_restores_the_book_and_freezes_grants_until_registration() {
    let table = Table::new();
    let first = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let grant = {
        let client = first.client();
        client.register();
        client.reserve(GrantClass::Retention, 8 * MIB).unwrap()
    };
    drop(first);
    // The previous owner exited cleanly; its successor finds the grant
    // booked and asks the backend to present itself before new grants.
    let second = Server::start(2, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = second.client();
    let memory = second.memory();
    assert_eq!(memory["retention_bytes"], 8 * MIB);
    assert_eq!(memory["epoch"], 2);
    assert_eq!(memory["recovering"], true);
    assert!(
        client.reserve(GrantClass::Execution, MIB).is_none(),
        "frozen"
    );
    assert_eq!(client.register(), Some(Budget::On));
    assert_eq!(second.memory()["recovering"], false);
    let next = client.reserve(GrantClass::Execution, MIB).unwrap();
    assert_eq!(next.id, grant.id + 1, "identifiers continue");
    // A receipt from before the rollover still names its grant.
    assert!(client.release(grant.id).unwrap());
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
            class: 0,
        }) == Some(vec![0]),
        "refused: not released"
    );
    assert_eq!(
        server.memory()["retention_bytes"],
        MIB,
        "an older epoch's receipt changes nothing"
    );
    assert!(client.release(grant.id).unwrap());
}

#[test]
fn the_slots_limit_is_taken_from_the_table() {
    let table = Table::new();
    let server = Server::start(1, 100 * MIB, 25 * MIB, table.bytes(), &table);
    let client = server.client();
    client.register();
    for _ in 0..SLOTS - 1 {
        client.reserve(GrantClass::Retention, MIB).unwrap();
    }
    assert!(client.reserve(GrantClass::Retention, MIB).is_none());
    assert!(
        client.reserve(GrantClass::Execution, MIB).is_none(),
        "the last record is the drain's"
    );
    let drain = client.reserve(GrantClass::Drain, MIB).unwrap();
    assert_eq!(server.memory()["records"], SLOTS);
    assert!(client.release(drain.id).unwrap());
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
    flush_all();
    // Retention may take 6 MiB (the total less the reserve).
    let Credit::Granted(first) = acquire(4 * MIB) else {
        panic!("the first request is granted");
    };
    assert_eq!(server.memory()["retention_bytes"], 4 * MIB);
    let Credit::Granted(second) = acquire(2 * MIB) else {
        panic!("retention up to the limit is granted");
    };
    // Execution borrows the unused retention capacity, up to the total.
    let Credit::Granted(execution) = acquire(2 * MIB) else {
        panic!("execution borrows unused retention up to the total");
    };
    assert_eq!(server.memory()["execution_bytes"], 2 * MIB);
    // The total is taken: even one byte is refused, in both classes.
    assert!(matches!(acquire(1), Credit::Refused));
    // The owner counts every refusal it answered: the borrowed request's
    // retention attempt, then one byte in each class.
    assert_eq!(server.memory()["refused"], 3);
    release(first);
    release(second);
    release(execution);
    flush_all();
    assert_eq!(server.memory()["records"], 0);
    assert_eq!(server.memory()["retention_bytes"], 0);
    assert_eq!(server.memory()["execution_bytes"], 0);
    super::set_owner(None);
}
