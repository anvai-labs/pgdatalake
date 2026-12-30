//! What one backend remembers of each table's load-table answer
//! (specs/lakehouse/23-reader-reuse.md §4, "Table answers across
//! statements"): the metadata pointer the catalog named for one table, under
//! one catalog and token, one set of storage credentials, and the storage
//! options its configuration merged, kept from one statement to the next for
//! at most `lakehouse.table_max_age`.
//!
//! A kept answer replaces the walk's load-table request (and its
//! configuration request): the walk then reads the metadata at the kept
//! pointer as it reads it at a fresh one. What a kept answer can miss is a
//! commit some other engine made since; three rules bound that.
//!
//! - **Age.** An answer is used for the setting's age at most, measured from
//!   the request that returned it; a hit never renews it. Zero keeps nothing.
//! - **This instance's writes.** Every commit or table creation this
//!   PostgreSQL instance sends to a catalog moves an instance-wide epoch (the
//!   host keeps it in shared memory); an answer kept under an older epoch is
//!   not used. A backend, its publisher and every other backend of the
//!   instance therefore read their own writes at once. A commit whose outcome
//!   is unknown may still land later: until [`MAX_AGE`] has passed since it
//!   was sent, no backend of the instance keeps or uses any answer. A fresh
//!   answer that names another pointer than one kept for the same table moves
//!   the epoch too.
//! - **What is never kept.** An answer whose table configuration, or whose
//!   catalog configuration, carries storage credentials (the catalog ends
//!   their life, and the client cannot see when); an answer for a client
//!   that shares nothing (a token provider).
//!
//! A kept answer may delay when a read sees another engine's commit, and do
//! nothing else:
//!
//! - **It fails no read.** When what the kept pointer names cannot serve the
//!   scan (its metadata or manifests are gone, it lacks the snapshot or a
//!   column the scan names), the answer is dropped and the walk asks the
//!   catalog once more (`TableReader::observe_and_plan`). Two things fail
//!   one statement, and a statement whose run fails drops every kept answer:
//!   what only the rows show (a data file another engine deleted ahead of
//!   the snapshot's manifest list among it), and a column or files a later
//!   scan of the statement lacks when an earlier one read from the kept
//!   answer, for a fresh one would give the statement a second snapshot.
//! - **It decides no write, and mixes with no other read.** The host names
//!   the statements a kept answer may serve: a `SELECT` its client sent that
//!   can run no other statement inside it. Everything else asks
//!   (`scope::must_ask`); the answers received are kept for the reads that
//!   follow.
//!
//! An answer is kept and used only while the statement shares (`lakehouse.
//! reuse_scope`), and only while the catalog's configuration may be kept
//! (`lakehouse.cache_catalog_config`, `lakehouse.catalog_config_max_age`), for
//! the shorter of the two ages: the answer carries the storage options that
//! configuration merged.
//!
//! The memory belongs to the thread that asks the catalog, which under
//! PostgreSQL is the backend's: a parallel worker starts with none, and
//! imports its leader's plan in any case.

use crate::cache::recency::RecencyMap;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::catalog::types::{CatalogConfig, LoadTableResult};
use crate::storage::S3Options;

/// The ceiling of `lakehouse.table_max_age`, the same ten minutes the
/// catalog configuration may be kept: it bounds how long a commit by another
/// engine, or a revoked catalog grant, can go unseen.
pub(crate) const MAX_AGE: Duration = Duration::from_secs(600);

/// The default of `lakehouse.table_max_age`.
pub(crate) const DEFAULT_AGE: Duration = Duration::from_secs(300);

/// The most table answers per thread. Evict expired entries first.
const CAPACITY: usize = 256;

/// Keys whose presence in a table's or a catalog's configuration means the
/// catalog sends storage credentials with it.
const CREDENTIAL_KEYS: [&str; 3] = [
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

struct Kept {
    /// The table without the storage credentials: the catalog, its token,
    /// the namespace and the name.
    table: [u8; 32],
    pointer: String,
    s3: S3Options,
    /// When the request that returned it was about to be sent.
    born: Instant,
    epoch: u64,
    /// When the configuration its storage options were merged from may no
    /// longer be used.
    config_until: Instant,
}

/// What a lookup notes before it sends the request whose answer may be
/// kept: the instance's epoch, the time, and until when the catalog's
/// configuration it asks under may be used.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Asked {
    epoch: u64,
    at: Instant,
    config_until: Instant,
}

impl Asked {
    /// When the request was about to be sent.
    pub(crate) fn at(&self) -> Instant {
        self.at
    }
}

/// Note what [`remember`] needs, before the request is sent, for the catalog
/// `catalog` (the lookup's statement key).
///
/// A statement may still lend a configuration the backend keeps no longer
/// (its age passed meanwhile). An answer merged from that one is not kept.
pub(crate) fn asking(catalog: Option<&[u8; 32]>) -> Asked {
    let at = Instant::now();
    Asked {
        epoch: epoch(),
        at,
        config_until: catalog
            .and_then(crate::reuse::config_cache::kept_at)
            .map_or(at, |kept| kept + crate::reuse::config_cache::max_age()),
    }
}

thread_local! {
    /// Zero until the host's assign hook runs with the setting's value, as a
    /// host does before the first statement: the crate's own tests start
    /// from it, and a reader without a host keeps nothing.
    static AGE: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    static KEPT: RefCell<RecencyMap<[u8; 32], Kept>> = RefCell::default();
}

/// The instance-wide write epoch: read and moved through the host's shared
/// memory once the host registers it, else a process-local counter (tests,
/// and a reader without a host, where this process is the only writer).
struct EpochHooks {
    read: extern "C" fn() -> u64,
    /// `true`: the change's outcome is unknown, and it may land later.
    bump: extern "C" fn(bool),
}

static HOOKS: OnceLock<EpochHooks> = OnceLock::new();
#[cfg(not(test))]
static LOCAL_EPOCH: AtomicU64 = AtomicU64::new(0);
// The crate's tests run in parallel threads of one process, and some of them
// commit: each test thread has its own epoch.
// A test may hand its thread's epoch to another thread, as another backend.
#[cfg(test)]
thread_local! {
    static TEST_EPOCH: std::sync::Arc<AtomicU64> = std::sync::Arc::new(AtomicU64::new(0));
}

fn local_epoch<R>(f: impl FnOnce(&AtomicU64) -> R) -> R {
    #[cfg(not(test))]
    return f(&LOCAL_EPOCH);
    #[cfg(test)]
    return TEST_EPOCH.with(|epoch| f(epoch));
}

#[cfg(test)]
pub(crate) fn shared_epoch() -> std::sync::Arc<AtomicU64> {
    TEST_EPOCH.with(std::sync::Arc::clone)
}

thread_local! {
    /// Without host hooks (tests): until when a change of unknown outcome
    /// holds kept answers off.
    static LOCAL_HOLD: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Whether answers may be kept and used at all now.
fn open() -> bool {
    if AGE.with(Cell::get).is_zero() || crate::reuse::config_cache::max_age().is_zero() {
        return false;
    }
    if !crate::reuse::scope::sharing_now() {
        return false;
    }
    instance_open()
}

/// Whether this instance's commits can be told, and none of unknown outcome
/// is being waited for.
pub(crate) fn instance_open() -> bool {
    match HOOKS.get() {
        // the host's read returns a value no answer matches while held
        Some(_) => true,
        // a host that has not registered the instance's epoch keeps nothing:
        // it could miss another process's commit
        None if !cfg!(test) => false,
        None => LOCAL_HOLD
            .with(Cell::get)
            .is_none_or(|until| Instant::now() >= until),
    }
}

/// The age an answer may be used for: the setting's, and no longer than the
/// configuration it was merged from may be kept.
fn usable_age() -> Duration {
    AGE.with(Cell::get)
        .min(crate::reuse::config_cache::max_age())
}

/// Register the host's epoch: `read` returns it, `bump` moves it. Called
/// once, when the library loads; a second registration is ignored.
pub(crate) fn set_epoch_hooks(read: extern "C" fn() -> u64, bump: extern "C" fn(bool)) {
    let _ = HOOKS.set(EpochHooks { read, bump });
}

/// The instance's count of catalog changes. Read it before the request whose
/// answer may be kept and pass it to [`remember`]: a commit sent while the
/// request was out then ends the answer.
pub(crate) fn epoch() -> u64 {
    match HOOKS.get() {
        Some(hooks) => (hooks.read)(),
        None => local_epoch(|epoch| epoch.load(Ordering::Acquire)),
    }
}

/// This process sent a catalog a change (a commit, whatever its outcome, or
/// a table creation): no backend of the instance uses an answer kept before.
pub(crate) fn moved() {
    match HOOKS.get() {
        Some(hooks) => (hooks.bump)(false),
        None => {
            local_epoch(|epoch| epoch.fetch_add(1, Ordering::AcqRel));
        }
    }
}

/// A change this process sent has an unknown outcome (no reply, a timeout, a
/// 5xx, a redirect, a success that cannot be read, a 409 whose type does not
/// say that nothing was applied, a table that cannot be read after a 409): the
/// catalog may still apply it later. No backend of the instance keeps or uses
/// an answer until [`MAX_AGE`] has passed.
pub(crate) fn unsettled() {
    if let Some(hooks) = HOOKS.get() {
        (hooks.bump)(true);
    } else {
        local_epoch(|epoch| epoch.fetch_add(1, Ordering::AcqRel));
        LOCAL_HOLD.with(|hold| hold.set(Some(Instant::now() + MAX_AGE)));
    }
}

/// A fresh answer for `table` (see [`Kept::table`]) names `pointer`: an
/// answer kept for the same table under another pointer shows the table has
/// moved. Every such answer is dropped; when one of them could still have
/// been used, the instance's epoch moves, so no backend uses one kept before.
/// One no lookup could use any more moves nothing.
pub(crate) fn seen(table: &[u8; 32], pointer: &str) {
    let now = epoch();
    let age = usable_age();
    let live_one = KEPT.with(|map| {
        let mut live = false;
        map.borrow_mut().retain(|_, kept| {
            let old = &kept.table == table && kept.pointer != pointer;
            live |= old && kept.usable(now, age);
            !old
        });
        live
    });
    if live_one {
        moved();
    }
}

impl Kept {
    fn usable(&self, epoch: u64, age: Duration) -> bool {
        self.epoch == epoch && self.born.elapsed() < age && Instant::now() < self.config_until
    }
}

/// Drop every kept answer: the configuration they were merged from may not
/// be kept any more, or was replaced; or a statement failed, which may be
/// for what a kept answer lacks (a column replaced under its old name), and
/// the next one must not fail for the same reason.
pub(crate) fn clear_all() {
    super::metadata_age::end_metadata();
    KEPT.with(|map| map.borrow_mut().clear());
}

/// How long an answer is kept (the host's setting, at most [`MAX_AGE`]).
/// Any change drops what was kept: an answer kept under a longer age may be
/// older than the new one allows, and turning it on again must not revive
/// what was kept before.
pub(crate) fn set_max_age(age: Duration) {
    let age = age.min(MAX_AGE);
    if AGE.with(|cell| cell.replace(age)) != age {
        KEPT.with(|kept| kept.borrow_mut().clear());
    }
}

fn credential(map: &BTreeMap<String, String>) -> bool {
    map.keys()
        .any(|key| CREDENTIAL_KEYS.contains(&key.as_str()))
}

/// Keep `answer` for the table under `key`, asked under `config` and merged
/// into `s3`, when it may be kept; `asked` is what [`asking`] noted before
/// its request was sent.
pub(crate) fn remember(
    key: [u8; 32],
    table: [u8; 32],
    answer: &LoadTableResult,
    config: &CatalogConfig,
    s3: &S3Options,
    asked: Asked,
) {
    seen(&table, &answer.metadata_location);
    if !open()
        || credential(&answer.config)
        || credential(&config.defaults)
        || credential(&config.overrides)
    {
        return;
    }
    let kept = Kept {
        table,
        pointer: answer.metadata_location.clone(),
        s3: s3.clone(),
        born: asked.at,
        epoch: asked.epoch,
        config_until: asked.config_until,
    };
    KEPT.with(|map| {
        let mut map = map.borrow_mut();
        if map.len() >= CAPACITY {
            let now = epoch();
            let age = usable_age();
            map.make_room(&key, CAPACITY, |answer| answer.usable(now, age));
        }
        map.insert(key.into(), kept);
    });
}

thread_local! {
    /// Kept answers this backend used, and the count at the last reset
    /// (`lakehouse.request_stats()`, `table_answers_used`).
    static USED: Cell<u64> = const { Cell::new(0) };
    static USED_AT_RESET: Cell<u64> = const { Cell::new(0) };
}

/// Kept answers used since the last [`reset_used`]: each one a load-table
/// request this backend did not send.
pub(crate) fn used() -> u64 {
    USED.with(Cell::get) - USED_AT_RESET.with(Cell::get)
}

pub(crate) fn reset_used() {
    USED_AT_RESET.with(|at| at.set(USED.with(Cell::get)));
}

/// The kept answer for the table under `key`, when it is young enough and no
/// write of this instance has moved the epoch since: the metadata pointer and
/// the storage options, and when its request was about to be sent. An answer
/// that no longer qualifies is dropped.
/// Each answer returned is counted as used: a load-table request not sent.
pub(crate) fn answer(key: &[u8; 32]) -> Option<(String, S3Options, Instant)> {
    let found = usable(key);
    if found.is_some() {
        USED.with(|used| used.set(used.get() + 1));
    }
    found
}

fn usable(key: &[u8; 32]) -> Option<(String, S3Options, Instant)> {
    if !open() || crate::reuse::scope::must_ask() {
        return None;
    }
    let age = usable_age();
    let now = epoch();
    KEPT.with(|map| {
        let mut map = map.borrow_mut();
        match map.access(key) {
            Some(kept) if kept.usable(now, age) => {
                Some((kept.pointer.clone(), kept.s3.clone(), kept.born))
            }
            Some(_) => {
                map.remove(key);
                None
            }
            None => None,
        }
    })
}

/// Whether a usable answer is kept for `key` (see [`answer`]).
pub(crate) fn holds(key: &[u8; 32]) -> bool {
    usable(key).is_some()
}

/// Drop the answer kept for `key`: its pointer could not be read, or the
/// catalog refused or did not know the table.
pub(crate) fn forget(key: &[u8; 32]) {
    super::metadata_age::end_all();
    KEPT.with(|map| {
        map.borrow_mut().remove(key);
    });
}

/// The load-table answer a kept one stands for: the pointer alone. The
/// catalog's copy of the metadata is not kept; the walk reads the metadata
/// at the pointer as it always does.
pub(crate) fn as_load(pointer: String) -> LoadTableResult {
    LoadTableResult {
        metadata_location: pointer,
        config: BTreeMap::new(),
        metadata: None,
    }
}

#[cfg(test)]
pub(crate) fn clear() {
    KEPT.with(|map| map.borrow_mut().clear());
    LOCAL_HOLD.with(|hold| hold.set(None));
}

/// Whether a change of unknown outcome holds kept answers off (tests).
#[cfg(test)]
pub(crate) fn held() -> bool {
    LOCAL_HOLD
        .with(Cell::get)
        .is_some_and(|until| Instant::now() < until)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reuse::meter::RequestCounters;
    use crate::reuse::scope::{self, ReuseScope};
    use crate::reuse::test_origin::{
        object_path, table_objects, Answer, Origin, DEFAULT_KEY, DEFAULT_ROUTE, DEFAULT_WAREHOUSE,
        LIST, METADATA, METADATA_V2,
    };

    fn catalog(config: u64, load_table: u64) -> RequestCounters {
        RequestCounters {
            config,
            load_table,
            ..RequestCounters::default()
        }
    }

    /// A backend at `age`, statements `n`: the snapshot each scan planned
    /// and the catalog requests it made.
    struct Backend<'a> {
        origin: &'a Origin,
        statement: u64,
    }

    impl<'a> Backend<'a> {
        fn new(origin: &'a Origin, age: Duration) -> Self {
            scope::set_mode(ReuseScope::Statement);
            // answers are kept only while the configuration may be
            crate::reuse::config_cache::set_enabled(true);
            clear();
            set_max_age(age);
            Self {
                origin,
                statement: 0,
            }
        }

        fn scan_as(&mut self, secret: &str) -> (i64, RequestCounters) {
            // the statement's scope ends even when the scan fails the test
            struct Statement(u64);
            impl Drop for Statement {
                fn drop(&mut self) {
                    scope::leave(self.0);
                }
            }
            self.statement += 1;
            scope::enter(self.statement);
            let _statement = Statement(self.statement);
            let (snapshot, _, counters) = self.origin.scan("", secret, None);
            (snapshot, counters)
        }

        fn scan(&mut self) -> (i64, RequestCounters) {
            self.scan_as("secret-a")
        }
    }

    impl Drop for Backend<'_> {
        fn drop(&mut self) {
            set_max_age(Duration::ZERO);
            clear();
        }
    }

    #[test]
    fn catalog_churn_keeps_hot_answers_and_config_without_renewal() {
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        let config: CatalogConfig =
            serde_json::from_str(r#"{"defaults":{},"overrides":{}}"#).unwrap();
        let s3 = origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .merged_storage(&config);
        let insert = |key| {
            crate::reuse::config_cache::remember(key, config.clone().into());
            remember(
                key,
                key,
                &as_load(METADATA.to_string()),
                &config,
                &s3,
                Asked {
                    config_until: Instant::now() + MAX_AGE,
                    ..asking(None)
                },
            );
        };
        for i in 0..=255 {
            insert([i; 32]);
        }
        let hot = [0; 32];
        let cold = [1; 32];
        let before = crate::reuse::config_cache::kept_at(&hot).unwrap();
        let answer_at = scope::as_statement(1, || answer(&hot).unwrap().2);
        assert!(crate::reuse::config_cache::config(&hot).is_some());
        let mut extra = hot;
        extra[1] = 1;
        insert(extra);
        assert_eq!(
            scope::as_statement(2, || answer(&hot).map(|x| x.2)),
            Some(answer_at)
        );
        assert_eq!(crate::reuse::config_cache::kept_at(&hot), Some(before));
        assert!(scope::as_statement(3, || answer(&cold)).is_none());
        assert!(crate::reuse::config_cache::config(&cold).is_none());
        assert_eq!(KEPT.with(|m| m.borrow().len()), CAPACITY);
    }

    #[test]
    fn a_kept_answer_replaces_the_catalog_requests() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        reset_used();
        assert_eq!(backend.scan(), (42, catalog(1, 1)));
        assert_eq!(used(), 0);
        assert_eq!(backend.scan(), (42, catalog(0, 0)));
        assert_eq!(backend.scan(), (42, catalog(0, 0)));
        assert_eq!(used(), 2, "each kept answer used is counted");
        reset_used();
        assert_eq!(used(), 0);
    }

    /// At an age of zero every statement asks, as before.
    #[test]
    fn age_zero_keeps_nothing() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, Duration::ZERO);
        assert_eq!(backend.scan(), (42, catalog(1, 1)));
        assert_eq!(backend.scan(), (42, catalog(0, 1)));
    }

    /// Past the age the next statement asks again, and sees what another
    /// engine committed meanwhile; within it, it does not.
    #[test]
    fn an_old_answer_is_not_used() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, Duration::from_secs(30));
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 0)),
            "within the age: the kept answer"
        );
        KEPT.with(|map| {
            for kept in map.borrow_mut().values_mut() {
                kept.born -= Duration::from_secs(31);
            }
        });
        assert_eq!(
            backend.scan(),
            (43, catalog(0, 1)),
            "past the age: asked again"
        );
    }

    /// A commit this instance sends moves the epoch: no kept answer is used,
    /// and the backend reads its own write at once.
    #[test]
    fn this_instances_write_ends_every_kept_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        moved();
        assert_eq!(backend.scan(), (43, catalog(0, 1)));
        assert_eq!(backend.scan(), (43, catalog(0, 0)));
    }

    /// A commit sent while the table's request is out (another backend's,
    /// between the request and its answer) ends that answer: it is kept
    /// under the count read before the request was sent.
    #[test]
    fn a_commit_during_the_request_ends_its_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        let (held, holds) = std::sync::mpsc::channel();
        origin.script(
            DEFAULT_ROUTE,
            Answer::HoldFor(Duration::from_secs(10), held),
        );
        let epoch = shared_epoch();
        let committer = std::thread::spawn(move || {
            let release = holds.recv().unwrap();
            epoch.fetch_add(1, Ordering::AcqRel);
            release.send(()).unwrap();
        });
        assert_eq!(backend.scan(), (42, catalog(1, 1)));
        committer.join().unwrap();
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 1)),
            "kept under the count before the commit"
        );
        assert_eq!(backend.scan(), (42, catalog(0, 0)));
    }

    /// Another set of storage credentials is another key: it never finds the
    /// answer kept for the first.
    #[test]
    fn other_credentials_find_nothing() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan_as("secret-a").1, catalog(1, 1));
        assert_eq!(backend.scan_as("secret-b").1, catalog(0, 1));
        assert_eq!(backend.scan_as("secret-a").1, catalog(0, 0));
    }

    /// A catalog that sends storage credentials with its configuration: its
    /// answers are never kept.
    #[test]
    fn a_vending_catalog_is_never_kept() {
        let origin = Origin::start(table_objects(), METADATA);
        origin.vend(DEFAULT_WAREHOUSE);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().1, catalog(1, 1));
        assert_eq!(backend.scan().1, catalog(1, 1));
    }

    /// A kept pointer whose metadata is gone (another engine committed and
    /// expired the old version): the answer is dropped and the table loaded
    /// again in the same statement, which reads the new version.
    #[test]
    fn a_pointer_that_cannot_be_read_is_asked_again() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        origin.remove(&object_path(METADATA));
        // the kept answer cost nothing; asking again costs the walk's own
        // configuration and load-table requests
        assert_eq!(backend.scan(), (43, catalog(0, 1)));
        assert_eq!(backend.scan(), (43, catalog(0, 0)));
    }

    /// A pointer the catalog has just given that cannot be read fails the
    /// walk after one load-table request, as with no answers kept, for a
    /// scan and for a planner's statistics walk; and it is not kept.
    #[test]
    fn a_fresh_pointer_that_cannot_be_read_is_not_asked_again() {
        let _serial = crate::stats_head::test_serial();
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        origin.remove(&object_path(METADATA));
        for walk in ["scan", "statistics", "scan again"] {
            let client = origin.host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
            crate::reuse::meter::begin_capture();
            let failed = if walk == "statistics" {
                client
                    .stats_head(&["analytics"], "events", None, [9; 32])
                    .is_err()
            } else {
                client
                    .scan_table(&["analytics"], "events", None, None)
                    .is_err()
            };
            let counters = crate::reuse::meter::end_capture();
            assert!(failed, "{walk}");
            // the configuration is the backend's after the first walk
            let config = u64::from(walk == "scan");
            assert_eq!(counters, catalog(config, 1), "{walk}");
        }
    }

    /// A commit of unknown outcome may still land: nothing is kept or used
    /// until it must have, though the epoch has moved since.
    #[test]
    fn a_commit_of_unknown_outcome_holds_every_answer_off() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan(), (42, catalog(1, 1)));
        unsettled();
        assert!(held());
        assert_eq!(backend.scan(), (42, catalog(0, 1)));
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 1)),
            "nothing kept while held"
        );
        LOCAL_HOLD.with(|hold| hold.set(Some(Instant::now())));
        assert_eq!(backend.scan(), (42, catalog(0, 1)));
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 0)),
            "kept again once it must have landed"
        );
    }

    /// A fresh answer that names another pointer than one kept for the same
    /// table under other credentials: the table has moved, and the kept one
    /// is not used.
    #[test]
    fn a_fresh_answer_past_a_kept_one_ends_it() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan_as("secret-a").0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        assert_eq!(backend.scan_as("secret-b"), (43, catalog(0, 1)));
        assert_eq!(
            backend.scan_as("secret-a"),
            (43, catalog(0, 1)),
            "the kept answer was ended"
        );
    }

    /// A write session's fresh answer past a kept one ends it: a copy-on-write
    /// statement retried after its conflict scans the write's base.
    #[test]
    fn a_write_past_a_kept_answer_ends_it() {
        use crate::catalog::metadata::IcebergType;
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 0)),
            "kept: another engine's commit unseen"
        );
        origin
            .host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .write_table_open(
                &["analytics"],
                "events",
                &[("id".to_string(), IcebergType::Long)],
            )
            .unwrap();
        assert_eq!(
            backend.scan(),
            (43, catalog(0, 1)),
            "the scan reads the write's base"
        );
    }

    /// Without the configuration kept, or in a statement that shares nothing,
    /// no table answer is kept either.
    #[test]
    fn no_answer_is_kept_without_the_configuration_or_the_scope() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().1, catalog(1, 1));
        crate::reuse::config_cache::set_enabled(false);
        assert_eq!(backend.scan().1, catalog(1, 1), "configuration not kept");
        assert_eq!(backend.scan().1, catalog(1, 1), "configuration not kept");
        crate::reuse::config_cache::set_enabled(true);
        scope::set_mode(ReuseScope::Off);
        assert_eq!(backend.scan().1, catalog(1, 1));
        assert_eq!(
            backend.scan().1,
            catalog(0, 1),
            "a statement that shares nothing"
        );
        scope::set_mode(ReuseScope::Statement);
        assert_eq!(backend.scan().1, catalog(0, 1));
        assert_eq!(backend.scan().1, catalog(0, 0));
        crate::reuse::config_cache::set_max_age(Duration::from_secs(60));
        assert_eq!(
            backend.scan().1,
            catalog(1, 1),
            "a new configuration age drops them"
        );
    }

    /// An answer is used no longer than the configuration it was merged from
    /// may be kept.
    #[test]
    fn the_configurations_shorter_age_bounds_an_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        crate::reuse::config_cache::set_max_age(Duration::from_secs(60));
        assert_eq!(backend.scan().1, catalog(1, 1));
        assert_eq!(backend.scan().1, catalog(0, 0));
        KEPT.with(|map| {
            for kept in map.borrow_mut().values_mut() {
                kept.born -= Duration::from_secs(61);
            }
        });
        assert_eq!(
            backend.scan().1,
            catalog(0, 1),
            "older than the configuration's age"
        );
    }

    /// A fresh answer past an answer no lookup could use any more drops it
    /// and moves nothing: the backend's live answers stay in use.
    #[test]
    fn a_dead_answer_past_its_pointer_moves_nothing() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan_as("secret-b").0, 42);
        KEPT.with(|map| {
            for kept in map.borrow_mut().values_mut() {
                kept.born -= DEFAULT_AGE;
            }
        });
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let before = epoch();
        assert_eq!(backend.scan_as("secret-a"), (43, catalog(0, 1)));
        assert_eq!(epoch(), before, "a dead answer moves nothing");
        assert_eq!(backend.scan_as("secret-a"), (43, catalog(0, 0)));
        assert_eq!(
            KEPT.with(|map| map.borrow().len()),
            1,
            "the dead answer was dropped"
        );
    }

    /// An answer is used no longer than the configuration it was merged
    /// from: it carries that configuration's deadline.
    #[test]
    fn an_answer_ends_with_its_configuration() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().1, catalog(1, 1));
        let until = KEPT.with(|map| map.borrow().values().next().map(|kept| kept.config_until));
        assert!(until.is_some_and(|until| until > Instant::now()));
        KEPT.with(|map| {
            for kept in map.borrow_mut().values_mut() {
                kept.config_until = Instant::now();
            }
        });
        assert_eq!(
            backend.scan().1,
            catalog(0, 1),
            "past the configuration's deadline"
        );
    }

    /// A selector naming a snapshot the kept pointer does not have (another
    /// engine committed it since): the scan asks the catalog once and plans
    /// it, instead of failing for up to the age.
    #[test]
    fn a_snapshot_the_kept_pointer_lacks_is_asked_for() {
        use crate::catalog::metadata::SnapshotSelector;
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(origin.scan("", "secret-a", None).0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let newer = SnapshotSelector::Id { value: 43 };
        let (snapshot, _, counters) = origin.scan("", "secret-a", Some(&newer));
        assert_eq!((snapshot, counters), (43, catalog(0, 1)));
    }

    /// The catalog refuses the table to a statement that asks: the answer
    /// kept before is dropped, and the next statement asks too.
    #[test]
    fn a_refused_lookup_drops_the_kept_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        backend.scan();
        assert_eq!(backend.scan().1, catalog(0, 0));
        origin.refuse(DEFAULT_ROUTE);
        scope::set_asking(true);
        let refused = origin.scan_named("", "secret-a", "events");
        scope::set_asking(false);
        origin.admit(DEFAULT_ROUTE);
        assert!(refused.is_none());
        assert_eq!(backend.scan().1.load_table, 1);
    }

    /// An answer's age counts from before its request was sent, not from its
    /// arrival: a slow answer is not used past the age of what it says.
    #[test]
    fn an_answers_age_counts_from_its_request() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, Duration::from_secs(2));
        let (held, holds) = std::sync::mpsc::channel();
        origin.script(
            DEFAULT_ROUTE,
            Answer::HoldFor(Duration::from_secs(10), held),
        );
        let releaser = std::thread::spawn(move || {
            let release = holds.recv().unwrap();
            std::thread::sleep(Duration::from_millis(1800));
            release.send(()).unwrap();
        });
        let sent = Instant::now();
        assert_eq!(backend.scan(), (42, catalog(1, 1)));
        releaser.join().unwrap();
        // 2.05 s after the request, about 0.25 s after the answer arrived
        std::thread::sleep(
            (sent + Duration::from_millis(2050)).saturating_duration_since(Instant::now()),
        );
        assert_eq!(
            backend.scan(),
            (42, catalog(0, 1)),
            "older than the age, counted from the request"
        );
    }

    fn snapshot_of(
        origin: &Origin,
    ) -> (Result<i64, crate::storage::StorageError>, RequestCounters) {
        let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        crate::reuse::meter::begin_capture();
        let read = client
            .scan_table(&["analytics"], "events", None, None)
            .map(|(plan, _, _)| plan.snapshot_id);
        (read, crate::reuse::meter::end_capture())
    }

    /// Manifests the kept pointer names that another engine has expired: the
    /// scan asks the catalog once and reads the new version, although the
    /// kept metadata itself can still be read.
    #[test]
    fn manifests_gone_from_the_kept_pointer_are_asked_for() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        origin.remove(&object_path(LIST));
        assert_eq!(backend.scan(), (43, catalog(0, 1)));
        assert_eq!(backend.scan(), (43, catalog(0, 0)));
    }

    /// The same failure at a pointer the catalog has just given is final.
    #[test]
    fn manifests_gone_from_a_fresh_pointer_are_not_asked_again() {
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        origin.remove(&object_path(LIST));
        let (read, counters) = snapshot_of(&origin);
        assert!(read.is_err());
        assert_eq!(counters, catalog(1, 1));
    }

    /// A column the kept pointer's schema lacks sends the scan to the
    /// catalog once; one it has does not. A name the catalog's own answer
    /// lacks too is the scan's to report: it is not asked for twice.
    #[test]
    fn a_column_the_kept_pointer_lacks_is_asked_for() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        let plan = |column: &str| {
            scope::enter(71);
            crate::reuse::meter::begin_capture();
            let (observed, plan) = client
                .observe_and_plan(&["analytics"], "events", false, &[column.into()], |read| {
                    read.plan(None, None)
                })
                .unwrap();
            let counters = crate::reuse::meter::end_capture();
            scope::leave(71);
            (plan.snapshot_id, observed.kept(), counters)
        };
        assert_eq!(plan("id"), (42, true, catalog(0, 0)));
        assert_eq!(plan("added"), (43, false, catalog(0, 1)));
    }

    /// A later scan of one statement never reads another snapshot than an
    /// earlier one did: it keeps the statement's observation, and the next
    /// statement asks. One that names its snapshot itself may ask at once.
    #[test]
    fn a_statement_does_not_move_between_snapshots() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        for pinned in [false, true] {
            origin.point(DEFAULT_ROUTE, METADATA);
            moved();
            assert_eq!(backend.scan().0, 42);
            origin.point(DEFAULT_ROUTE, METADATA_V2);
            let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
            scope::enter(70);
            assert_eq!(snapshot_of(&origin).0.unwrap(), 42);
            crate::reuse::meter::begin_capture();
            let (_, second) = client
                .observe_and_plan(
                    &["analytics"],
                    "events",
                    pinned,
                    &["added".into()],
                    |read| read.plan(None, None),
                )
                .unwrap();
            let counters = crate::reuse::meter::end_capture();
            // the statement's own observation stays for its other scans
            let third = snapshot_of(&origin).0.unwrap();
            scope::leave(70);
            assert_eq!(third, 42);
            let (snapshot, loads) = if pinned { (43, 1) } else { (42, 0) };
            assert_eq!(
                (second.snapshot_id, counters),
                (snapshot, catalog(0, loads))
            );
            assert_eq!(backend.scan(), (43, catalog(0, 1 - loads)));
        }
    }

    /// A read the host cancelled says nothing about the answer: it is not
    /// asked for again, and stays.
    #[test]
    fn a_cancelled_read_keeps_the_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        let _scope = scope::implicit();
        let calls = Cell::new(0);
        let read = client.observe_and_plan(&["analytics"], "events", false, &[], |_| {
            calls.set(calls.get() + 1);
            Err::<(), _>(crate::storage::StorageError::ReadInterrupted)
        });
        assert!(matches!(
            read,
            Err(crate::storage::StorageError::ReadInterrupted)
        ));
        assert_eq!(calls.get(), 1);
        let key = client.observation_key(&["analytics"], "events").unwrap();
        assert!(scope::as_statement(9, || holds(&key)));
    }

    /// A statement that writes uses no kept answer, nor does one that runs
    /// inside it; what they received serves the reads that follow.
    #[test]
    fn a_writing_statement_asks() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        scope::enter_as(80, true);
        // a function the statement calls, before its own scan
        scope::enter_as(81, false);
        let inner = snapshot_of(&origin);
        scope::leave(81);
        let outer = snapshot_of(&origin);
        scope::leave(80);
        assert_eq!((inner.0.unwrap(), inner.1), (43, catalog(0, 1)));
        assert_eq!((outer.0.unwrap(), outer.1), (43, catalog(0, 1)));
        assert_eq!(backend.scan(), (43, catalog(0, 0)));
    }

    /// A cursor opened before a writing statement, and read by it, asks; read
    /// on its own again, it does not.
    #[test]
    fn a_cursor_a_write_reads_asks() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        scope::enter(85);
        scope::set_running(85, false);
        scope::enter_as(86, true);
        scope::set_running(85, true);
        let inside = snapshot_of(&origin).1;
        scope::set_running(85, false);
        scope::leave(86);
        scope::leave(85);
        assert_eq!(inside, catalog(0, 1));
        assert_eq!(backend.scan().1, catalog(0, 0));
    }

    /// The plan of a writing statement asks as well, and hands its answer to
    /// the statement. A writing statement takes over no answer that was kept
    /// before its plan, whoever made the plan.
    #[test]
    fn a_writing_statements_plan_asks() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        for (plan_writes, planned, run) in [
            // planned as a read: the kept answer, which the write leaves
            (false, catalog(0, 0), catalog(0, 1)),
            (true, catalog(0, 1), catalog(0, 0)),
        ] {
            // each round starts from a usable answer another engine's
            // commit has outdated
            origin.point(DEFAULT_ROUTE, METADATA);
            moved();
            backend.scan();
            assert_eq!(backend.scan(), (42, catalog(0, 0)));
            origin.point(DEFAULT_ROUTE, METADATA_V2);
            scope::enter_plan_as(plan_writes);
            let asked = origin.stats_named("", "secret-a", "events").unwrap();
            assert_eq!(asked, planned, "{plan_writes}");
            scope::leave_plan();
            scope::enter_as(90, true);
            scope::adopt_plan_loads();
            let (read, counters) = snapshot_of(&origin);
            scope::leave(90);
            assert_eq!((read.unwrap(), counters), (43, run), "{plan_writes}");
        }
    }

    /// A portal is planned and started before the transaction writes, and
    /// opens its scan after: the kept answer its plan handed over is not
    /// used, and one the plan received from the catalog is.
    #[test]
    fn a_plans_kept_answer_ends_where_asking_begins() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        for (planned, run) in [
            (catalog(0, 0), catalog(0, 1)),
            (catalog(0, 1), catalog(0, 0)),
        ] {
            scope::enter_plan();
            let asked = origin.stats_named("", "secret-a", "events").unwrap();
            assert_eq!(asked, planned);
            scope::leave_plan();
            scope::enter(92);
            scope::adopt_plan_loads();
            scope::set_asking(true);
            let (read, counters) = snapshot_of(&origin);
            scope::set_asking(false);
            scope::leave(92);
            assert_eq!((read.unwrap(), counters), (43, run));
            // the next round's plan receives its own
            clear();
        }
    }

    /// What `EXPLAIN` says of a scan's answer: the statement's own request,
    /// its planning's, or a kept one, the last two with the time just before
    /// the request that gave them, also when a plan hands a kept one over.
    #[test]
    fn a_scan_knows_where_its_answer_came_from() {
        use scope::PointerSource::{Asked, Kept, Planned};
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        let source = |id: u64, planned: bool| {
            if planned {
                scope::enter_plan();
                origin.stats_named("", "secret-a", "events").unwrap();
                scope::leave_plan();
            }
            scope::enter(id);
            if planned {
                scope::adopt_plan_loads();
            }
            let source = origin
                .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                .observe(&["analytics"], "events")
                .map(|observation| observation.source());
            scope::leave(id);
            source.unwrap()
        };
        assert_eq!(source(100, false), Asked);
        clear();
        let before = Instant::now();
        let first = source(101, true);
        let after = Instant::now();
        let Planned(at) = first else {
            panic!("the planning cycle asked: {first:?}")
        };
        assert!(before <= at && at <= after);
        // kept since that request, whichever way it reaches the scan
        for planned in [false, true] {
            let next = source(102, planned);
            let Kept(at) = next else {
                panic!("kept from an earlier statement: {next:?}")
            };
            assert!(before <= at && at <= after, "planned {planned}");
        }
    }

    /// Hold the next answer at `path`: when the origin had received that
    /// request, and when it was about to answer it.
    fn hold_next(origin: &Origin, path: &str) -> std::thread::JoinHandle<(Instant, Instant)> {
        let (send, holds) = std::sync::mpsc::channel();
        origin.script(path, Answer::HoldFor(Duration::from_secs(10), send));
        std::thread::spawn(move || {
            let release = holds.recv_timeout(Duration::from_secs(60)).unwrap();
            let received = Instant::now();
            std::thread::sleep(Duration::from_millis(20));
            let answered = Instant::now();
            release.send(()).unwrap();
            (received, answered)
        })
    }

    /// Plan with `walks` walks of the table, run the plan, and say where the
    /// run had its pointer. Each walk reads the table itself: the statistics
    /// memo, which the whole test process shares, is not asked.
    fn planned_source(origin: &Origin, walks: usize) -> scope::PointerSource {
        scope::enter_plan();
        for _ in 0..walks {
            origin
                .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                .plan_statistics(&["analytics"], "events", None, |_, _| None::<()>)
                .unwrap();
        }
        scope::leave_plan();
        scope::enter(110);
        scope::adopt_plan_loads();
        let source = observed_source(origin);
        scope::leave(110);
        source
    }

    fn observed_source(origin: &Origin) -> scope::PointerSource {
        origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .observe(&["analytics"], "events")
            .unwrap()
            .source()
    }

    /// The time of a planned answer: after the configuration arrived, and
    /// before the catalog received the table's request. A second walk of the
    /// cycle, for another foreign table or another snapshot of the same
    /// remote table, finds the answer kept; it is the cycle's own all the
    /// same.
    #[test]
    fn a_planned_answer_is_as_old_as_its_own_request() {
        for walks in [1, 2] {
            let origin = Origin::start(table_objects(), METADATA);
            let _backend = Backend::new(&origin, DEFAULT_AGE);
            let config = hold_next(&origin, "/v1/config");
            let table = hold_next(&origin, DEFAULT_ROUTE);
            let source = planned_source(&origin, walks);
            let (_, configured) = config.join().unwrap();
            let (received, _) = table.join().unwrap();
            let scope::PointerSource::Planned(at) = source else {
                panic!("{walks} walks: {source:?}")
            };
            assert!(configured <= at && at <= received, "{walks} walks");
        }
    }

    /// The same for an answer a batch received some time before the walk.
    #[test]
    fn a_batched_answer_is_as_old_as_the_batch() {
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        let table = hold_next(&origin, DEFAULT_ROUTE);
        scope::enter_plan();
        let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        let key = client.batch_key(&["analytics"], "events").unwrap();
        let pending = client.pending_lookup(key).unwrap();
        pending.keep(client.catalog().load_table(&["analytics"], "events"));
        let (received, _) = table.join().unwrap();
        origin.stats_named("", "secret-a", "events").unwrap();
        scope::leave_plan();
        scope::enter(111);
        scope::adopt_plan_loads();
        let source = observed_source(&origin);
        scope::leave(111);
        let scope::PointerSource::Planned(at) = source else {
            panic!("{source:?}")
        };
        assert!(at <= received);
    }

    /// A kept answer that cannot be used is asked for again: the scan then
    /// reports the new request, not the kept answer, whether the planning or
    /// the statement itself sent it.
    #[test]
    fn an_answer_asked_for_again_is_not_a_kept_one() {
        for planned in [true, false] {
            let origin = Origin::start(table_objects(), METADATA);
            let mut backend = Backend::new(&origin, DEFAULT_AGE);
            assert_eq!(backend.scan().0, 42);
            let kept = Instant::now();
            origin.point(DEFAULT_ROUTE, METADATA_V2);
            origin.remove(&object_path(METADATA));
            let table = hold_next(&origin, DEFAULT_ROUTE);
            let source = if planned {
                planned_source(&origin, 1)
            } else {
                scope::enter(112);
                let source = observed_source(&origin);
                scope::leave(112);
                source
            };
            let (received, _) = table.join().unwrap();
            match source {
                scope::PointerSource::Planned(at) if planned => {
                    assert!(kept <= at && at <= received);
                }
                scope::PointerSource::Asked if !planned => {}
                other => panic!("planned {planned}: {other:?}"),
            }
        }
    }

    /// What a cycle received stays its own when a later walk finds the same
    /// pointer kept; another pointer, which a lookup made meanwhile has kept,
    /// takes its place.
    #[test]
    fn a_cycles_answer_gives_way_to_another_pointer_only() {
        use scope::PointerSource::{Kept, Planned};
        scope::set_mode(ReuseScope::Statement);
        let (first, second) = (Instant::now(), Instant::now());
        for (pointer, expected) in [(METADATA, Planned(first)), (METADATA_V2, Kept(second))] {
            let s3 = || S3Options {
                endpoint: None,
                region: None,
                access_key_id: None,
                secret_access_key: None,
                path_style: true,
            };
            scope::enter_plan();
            scope::remember_plan_load([3; 32], METADATA.into(), s3(), Planned(first));
            scope::remember_plan_load([3; 32], pointer.into(), s3(), Kept(second));
            scope::leave_plan();
            scope::enter(113);
            scope::adopt_plan_loads();
            let load = scope::take_plan_load(&[3; 32]).map(|l| (l.pointer.clone(), l.source));
            scope::leave(113);
            assert_eq!(load, Some((pointer.to_string(), expected)));
        }
    }

    /// A walk that follows a moved route reports its second request.
    #[test]
    fn a_followed_route_dates_the_answer_from_its_second_request() {
        const MOVED: &str = "/v1/p2/namespaces/analytics/tables/events";
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        moved();
        origin.point(MOVED, METADATA);
        origin.drop_route(DEFAULT_ROUTE);
        origin.set_prefix(DEFAULT_WAREHOUSE, Some("p2"));
        let config = hold_next(&origin, "/v1/config");
        let table = hold_next(&origin, MOVED);
        let source = planned_source(&origin, 1);
        let (_, configured) = config.join().unwrap();
        let (received, _) = table.join().unwrap();
        let scope::PointerSource::Planned(at) = source else {
            panic!("{source:?}")
        };
        assert!(configured <= at && at <= received);
    }

    /// Storage keys in the catalog's defaults, in its overrides or in the
    /// table's own configuration: each alone keeps the answer out.
    #[test]
    fn storage_keys_anywhere_keep_an_answer_out() {
        let origin = Origin::start(table_objects(), METADATA);
        let _backend = Backend::new(&origin, DEFAULT_AGE);
        let none = r#"{"defaults": {}, "overrides": {}}"#;
        for key in CREDENTIAL_KEYS {
            for place in ["nowhere", "defaults", "overrides", "table"] {
                let config = match place {
                    "defaults" => none.replacen("{}", &format!(r#"{{"{key}": "v"}}"#), 1),
                    "overrides" => {
                        format!(r#"{{"defaults": {{}}, "overrides": {{"{key}": "v"}}}}"#)
                    }
                    _ => none.to_string(),
                };
                let config: CatalogConfig = serde_json::from_str(&config).unwrap();
                let mut answer = as_load(METADATA.to_string());
                if place == "table" {
                    answer.config.insert(key.to_string(), "v".to_string());
                }
                clear();
                let s3 = origin
                    .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                    .merged_storage(&config);
                let asked = Asked {
                    config_until: Instant::now() + MAX_AGE,
                    ..asking(None)
                };
                remember([1; 32], [2; 32], &answer, &config, &s3, asked);
                let kept = scope::as_statement(9, || holds(&[1; 32]));
                assert_eq!(kept, place == "nowhere", "{key} in {place}");
            }
        }
    }

    /// A command that may store what it reads asks, with no statement of its
    /// own and for the statements inside it, until the outermost one ends.
    #[test]
    fn a_command_that_may_store_asks() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        scope::set_asking(true);
        scope::set_asking(true);
        let outside = snapshot_of(&origin).1;
        scope::set_asking(false);
        // a transaction may end inside the command
        scope::clear();
        let inside = backend.scan().1;
        scope::set_asking(false);
        assert_eq!(outside, catalog(0, 1));
        assert_eq!(inside, catalog(0, 1));
        assert_eq!(backend.scan().1, catalog(0, 0));
        scope::set_asking(false);
        assert_eq!(backend.scan().1, catalog(0, 0), "the count stops at zero");
    }

    /// A configuration a statement still lends after the backend stopped
    /// keeping it gives an answer no deadline to use: it is not kept.
    #[test]
    fn a_configuration_kept_no_longer_leaves_nothing_kept() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        assert!(client.asking().config_until > Instant::now());
        assert!(asking(None).config_until <= Instant::now());
    }

    /// The statistics walk's second load is the one its statement starts
    /// from: the statement asks for nothing.
    #[test]
    fn a_plans_second_walk_serves_its_statement() {
        let _serial = crate::stats_head::test_serial();
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        origin.remove(&object_path(LIST));
        scope::enter_plan();
        crate::reuse::meter::begin_capture();
        // a key of its own: the statistics memo may know the usual one
        origin
            .host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .stats_head(&["analytics"], "events", None, [91; 32])
            .unwrap();
        let planned = crate::reuse::meter::end_capture();
        scope::leave_plan();
        // only what the plan hands over may serve the statement
        clear();
        scope::enter(91);
        scope::adopt_plan_loads();
        let (read, counters) = snapshot_of(&origin);
        scope::leave(91);
        assert_eq!(planned, catalog(0, 1));
        assert_eq!((read.unwrap(), counters), (43, catalog(0, 0)));
    }

    /// A scan opened outside any statement and any plan, as autovacuum's
    /// ANALYZE opens one, asks; what it received serves the next statement.
    #[test]
    fn a_scan_outside_a_statement_asks() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        assert_eq!(snapshot_of(&origin).1, catalog(0, 1));
        assert_eq!(backend.scan().1, catalog(0, 0));
    }

    /// Creating a table moves the epoch, whatever the catalog answers.
    #[test]
    fn a_table_creation_ends_every_kept_answer() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().0, 42);
        let schema = serde_json::from_str(r#"{"type": "struct", "schema-id": 0, "fields": []}"#);
        let _ = origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .catalog()
            .create_table(&["analytics"], "made", &schema.unwrap());
        assert_eq!(backend.scan().1, catalog(0, 1));
    }

    /// Changing the age drops what was kept.
    #[test]
    fn a_new_age_drops_the_kept_answers() {
        let origin = Origin::start(table_objects(), METADATA);
        let mut backend = Backend::new(&origin, DEFAULT_AGE);
        assert_eq!(backend.scan().1, catalog(1, 1));
        set_max_age(Duration::from_secs(120));
        assert_eq!(backend.scan().1, catalog(0, 1));
        set_max_age(Duration::from_secs(120));
        assert_eq!(backend.scan().1, catalog(0, 0));
    }
}
