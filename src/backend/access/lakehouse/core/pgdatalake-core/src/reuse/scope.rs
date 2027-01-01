//! The statement scope (specs/lakehouse/23-reader-reuse.md §4): what one
//! SQL statement may share, and for how long.
//!
//! The host enters a scope before a statement's executor starts, marks it
//! running while it runs the statement, and leaves it when the executor
//! ends (R2). A scan opened then finds the table's observation in that
//! scope, or makes one and leaves it there. A scan opened at any other
//! time, in ANALYZE or planning or between the fetches of a cursor, joins
//! nothing: it gets a scope that ends with the call that opened it. So no
//! observation is shared beyond one statement's own run.
//!
//! The planning cycle has a scope too. The host enters it around a cycle;
//! the table walks the planner makes for its statistics take the catalog
//! configuration the first of them fetched, and a cycle nested in another
//! shares the outer one's scope. It holds configurations and the load-table
//! answers those walks received; no table observation and no storage handle
//! ever enters it, and it ends with the cycle, before any executor starts.
//! Only the answers outlive it: pending until the next executor starts,
//! which adopts them when the host finds it runs the plan that cycle made
//! (one client message, the first executor since), and drops them
//! otherwise. A statement that adopted them takes each once, at its first
//! scan of that table, and reads the metadata itself (spec 23 §4).

pub(crate) use super::identity::{bound_handle_key, fingerprint, handle_key};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::catalog::metadata::{Schema, TableMetadata};
use crate::catalog::rest::{RestCatalog, RestError};
use crate::catalog::types::{CatalogConfig, LoadTableResult};
use crate::read_root::open_for;
use crate::reuse::authority::ReadAuthority;
use crate::storage::{parse_location, Location, S3Options, StorageError, StorageIo};

/// What a statement may share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReuseScope {
    /// Each table's catalog answer alone, so that a statement reads one
    /// snapshot of it. Every scan reads the metadata and the manifests itself,
    /// through handles of its own.
    Off,
    /// Scans inside one statement share what the statement already observed.
    Statement,
}

thread_local! {
    /// The GUC's default, `statement` (spec 23 §9). A host that defines the
    /// setting runs its assign hook with the boot value as it does, so under
    /// PostgreSQL this value is replaced before the first statement, whatever
    /// a session sets or never sets. It is what the crate starts from when no
    /// host does: its own tests, and a reader that embeds it without
    /// PostgreSQL.
    static MODE: Cell<ReuseScope> = const { Cell::new(ReuseScope::Statement) };
    static STACK: RefCell<Vec<Scope>> = const { RefCell::new(Vec::new()) };
    /// The scopes whose statements the host is running, the one it took up
    /// last on top: that is the statement executing now.
    static RUNNING: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
    /// For each command the host runs now, one inside another ([`set_command`]),
    /// the statements that were running when it began.
    static ASIDE: RefCell<Vec<Vec<u64>>> = const { RefCell::new(Vec::new()) };
    /// The planning cycles the host is in: how many nest, and the scope of
    /// the outermost. A nested cycle shares that scope, as it shares the
    /// outer cycle's statistics. It is not a statement and never runs:
    /// configurations and load-table answers are kept in it for the table
    /// walks the planner makes with no statement running.
    static PLAN: RefCell<Option<Scope>> = const { RefCell::new(None) };
    static PLAN_DEPTH: Cell<u32> = const { Cell::new(0) };
    /// How many commands the host runs now, one inside another, that may
    /// store what they read without being a statement of the executor.
    static ASKING: Cell<u32> = const { Cell::new(0) };
    /// The load-table answers of the planning cycle that ended last, for the
    /// statement that runs its plan (spec 23 §4): the host hands them to
    /// that statement or drops them when the next executor starts.
    static PENDING: RefCell<BTreeMap<[u8; 32], Arc<PlannedLoad>>> =
        const { RefCell::new(BTreeMap::new()) };
}

/// What a planning walk keeps of one table's load-table answer, with the
/// storage options its catalog configuration merged: the metadata pointer.
/// The statement that takes it reads the metadata at that pointer itself.
pub(crate) struct PlannedLoad {
    pub(crate) pointer: String,
    pub(crate) s3: S3Options,
    /// [`PointerSource::Kept`] when the backend had kept it from an earlier
    /// statement, [`PointerSource::Planned`] when the catalog gave it to this
    /// cycle.
    pub(crate) source: PointerSource,
    /// The manifest lists of the snapshots the cycle planned at the pointer.
    pub(crate) lists: Vec<String>,
}

/// The most a statement keeps of each kind. Past it a scan still runs; it
/// shares nothing further but each table's answer ([`answer`]).
pub(crate) const CAPACITY: usize = 256;
/// The id of the scope that covers one scan opened outside the executor.
const IMPLICIT: u64 = u64::MAX;

struct Scope {
    id: u64,
    /// Whether the setting was on when the statement started. A statement
    /// that started with it off shares its `answers` alone, whatever a
    /// function does to the setting meanwhile.
    enabled: bool,
    /// The statement writes, or runs for one that does: what it reads may
    /// decide what is written, so it takes no table answer kept from an
    /// earlier statement (spec 23 §4).
    writes: bool,
    configs: BTreeMap<[u8; 32], Arc<CatalogBootstrap>>,
    observations: BTreeMap<[u8; 32], Arc<TableObservation>>,
    /// Where the statement found each table whose observation it does not
    /// keep, because it does not share or is full ([`CAPACITY`]). Sharing is
    /// for speed; that two scans of one table read one snapshot is not.
    answers: BTreeMap<[u8; 32], Arc<PlannedLoad>>,
    handles: BTreeMap<[u8; 32], StorageIo>,
    /// In a planning cycle, what its walks loaded; in a statement, what the
    /// cycle that planned it loaded and no scan has taken yet.
    loads: BTreeMap<[u8; 32], Arc<PlannedLoad>>,
    /// In a planning cycle only: the load-table answers a batch received
    /// for tables no walk has reached yet (`crate::catalog_batch`). A walk
    /// takes its table's answer once, instead of asking the catalog.
    batched: BTreeMap<[u8; 32], BatchedLoad>,
    /// The manifest lists checked before their scans opened, by handle and
    /// key ([`confirm_list`]).
    confirmed: BTreeMap<(Arc<str>, String), Confirmed>,
}

/// A stored manifest list the provider confirmed for the statement.
struct Confirmed {
    e_tag: Arc<str>,
    /// Just before the request was sent.
    at: Instant,
}

/// How long a list's early check stands for its scan's own. A scan that
/// opens later asks: the answer is what tells it that another engine expired
/// the snapshot, and a portal, a cursor or a join's later input may open long
/// after the statement started.
pub(crate) const CONFIRMED_FOR: Duration = Duration::from_secs(2);

/// One table's load-table answer from a batch (`crate::catalog_batch`), as
/// the table's walk would have received it: the catalog's answer or its
/// refusal, the configuration it was asked under and the storage options
/// merged over it, and whether that lookup asked for the configuration
/// itself, as the first walk through a catalog does.
pub(crate) struct BatchedLoad {
    pub(crate) answer: Result<LoadTableResult, RestError>,
    pub(crate) config: Arc<CatalogConfig>,
    pub(crate) s3: S3Options,
    pub(crate) fresh_config: bool,
    /// The instance's catalog change count before the batch was sent
    /// (spec 23 §4, "Table answers across statements").
    #[cfg(feature = "host-integration")]
    pub(crate) asked: crate::reuse::table_answers::Asked,
}

/// What the first scan through a catalog learned from it.
pub(crate) struct CatalogBootstrap {
    pub(crate) config: Arc<CatalogConfig>,
    /// Shares its route prefix and its HTTP pool with every later scan of
    /// the statement through the same catalog and token.
    pub(crate) rest: RestCatalog,
}

/// Where a statement had the pointer it observed a table at. An answer to
/// another request than the statement's own carries the time that request was
/// about to be sent, so its age is never understated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PointerSource {
    /// The catalog's answer to the statement's own request.
    Asked,
    /// The catalog's answer to the planning cycle: as old as the plan.
    Planned(Instant),
    /// An answer the backend had kept.
    Kept(Instant),
}

impl PointerSource {
    pub(crate) fn is_kept(self) -> bool {
        matches!(self, Self::Kept(_))
    }
}

/// One table as a statement observed it.
pub(crate) struct TableObservation {
    metadata: Arc<TableMetadata>,
    s3: S3Options,
    authority: ReadAuthority,
    source: PointerSource,
}

impl TableObservation {
    pub(crate) fn new(metadata: TableMetadata, s3: S3Options, authority: ReadAuthority) -> Self {
        Self {
            metadata: Arc::new(metadata),
            s3,
            authority,
            source: PointerSource::Asked,
        }
    }

    /// Record where the pointer came from.
    pub(crate) fn with_source(mut self, source: PointerSource) -> Self {
        self.source = source;
        self
    }

    /// Whether the catalog may name a newer pointer: this one came from an
    /// answer the backend had kept.
    pub(crate) fn kept(&self) -> bool {
        self.source.is_kept()
    }

    /// Whether the statement asked the catalog for the pointer itself. The
    /// table may have been replaced since any other answer.
    pub(crate) fn asked(&self) -> bool {
        self.source == PointerSource::Asked
    }

    pub(crate) fn source(&self) -> PointerSource {
        self.source
    }

    pub(crate) fn schema(&self) -> Result<Schema, StorageError> {
        self.metadata
            .current_schema()
            .cloned()
            .ok_or_else(|| StorageError::Config("scan: table has no current schema".to_string()))
    }

    /// Whether the current schema has a top-level column of each name.
    pub(crate) fn has_columns(&self, names: &[String]) -> bool {
        names.is_empty()
            || self.metadata.current_schema().is_some_and(|schema| {
                names
                    .iter()
                    .all(|name| schema.fields.iter().any(|field| &field.name == name))
            })
    }

    pub(crate) fn s3(&self) -> &S3Options {
        &self.s3
    }

    pub(crate) fn authority(&self) -> &ReadAuthority {
        &self.authority
    }

    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    /// The table the observed metadata names.
    pub(crate) fn table_uuid(&self) -> Uuid {
        self.metadata.table_uuid
    }
}

impl Scope {
    /// A scope that shares if the setting is on now. Whether it does was
    /// decided when it started: a statement that started with it off never
    /// shares, whatever a function does to the setting meanwhile.
    fn start(id: u64, writes: bool) -> Self {
        Self {
            id,
            enabled: MODE.with(Cell::get) == ReuseScope::Statement,
            writes,
            configs: BTreeMap::new(),
            observations: BTreeMap::new(),
            answers: BTreeMap::new(),
            handles: BTreeMap::new(),
            loads: BTreeMap::new(),
            batched: BTreeMap::new(),
            confirmed: BTreeMap::new(),
        }
    }
}

/// Set what a statement may share. Read when a statement starts.
pub(crate) fn set_mode(mode: ReuseScope) {
    MODE.with(|cell| cell.set(mode));
}

/// Run `f` as statement `id`, which only reads.
#[cfg(test)]
pub(crate) fn as_statement<R>(id: u64, f: impl FnOnce() -> R) -> R {
    enter(id);
    let result = f();
    leave(id);
    result
}

/// Enter the scope of statement `id`, running: the host is starting the
/// statement's executor, which is when its scans open. Every executor
/// statement gets one with an id of its own, so a live statement always
/// has a scope of its own and never joins a paused cursor's or a dead
/// statement's; whether it shares was decided by the setting at start.
pub(crate) fn enter(id: u64) {
    enter_as(id, false);
}

/// [`enter`], for a statement that `writes` or not. One that runs inside a
/// writing statement (a function it calls) counts as writing too.
pub(crate) fn enter_as(id: u64, writes: bool) {
    let writes = writes || surroundings_ask();
    STACK.with(|stack| stack.borrow_mut().push(Scope::start(id, writes)));
    set_running(id, true);
}

/// The host begins (`true`) or ends a command that is no executor statement
/// and may store what is read in it (COPY FROM, ANALYZE, DDL), or the write
/// state a transaction has of managed tables. A transaction may end inside
/// such a command, so [`clear`] leaves the count alone.
pub(crate) fn set_asking(begin: bool) {
    ASKING.with(|depth| {
        depth.set(if begin {
            depth.get() + 1
        } else {
            depth.get().saturating_sub(1)
        });
    });
}

/// The host begins (`true`) or ends a command that is no executor statement,
/// such as COPY or ANALYZE. It asks ([`set_asking`]), and it is no part of a
/// statement around it, one that called the function that runs it: until it
/// ends, its scans share nothing with that statement, as if it stood alone.
pub(crate) fn set_command(begin: bool) {
    set_asking(begin);
    if begin {
        let around = RUNNING.take();
        ASIDE.with_borrow_mut(|aside| aside.push(around));
    } else if let Some(around) = ASIDE.with_borrow_mut(Vec::pop) {
        // none where the transaction ended inside the command ([`clear`])
        RUNNING.set(around);
    }
}

/// Whether the host runs or plans a statement now. A scan opened at any
/// other time (ANALYZE by autovacuum) serves no statement, and may be stored.
fn in_a_statement_or_plan() -> bool {
    in_a_statement() || PLAN.with(|slot| slot.borrow().is_some())
}

/// Whether any statement being run writes, and not only the one taken up
/// last: a writing statement may fetch from a cursor opened before it.
fn a_running_scope_writes() -> bool {
    RUNNING.with(|running| {
        let running = running.borrow();
        STACK.with(|stack| {
            stack
                .borrow()
                .iter()
                .any(|scope| scope.writes && running.contains(&scope.id))
        })
    })
}

/// Whether table answers kept from an earlier statement may not be used now:
/// a statement being run writes, the one being planned does, none is, or both run
/// inside a command that may ([`set_asking`]).
pub(crate) fn must_ask() -> bool {
    surroundings_ask() || !in_a_statement_or_plan()
}

/// Whether what runs or is planned now asks, and so what starts inside it.
pub(crate) fn surroundings_ask() -> bool {
    ASKING.with(Cell::get) > 0
        || a_running_scope_writes()
        || PLAN.with(|slot| slot.borrow().as_ref().is_some_and(|scope| scope.writes))
}

/// Whether the host is running statement `id` now. Between a cursor's
/// fetches it is not, and nothing may share what the cursor observed. Taken
/// up again, a cursor becomes the statement executing, though its scope
/// sits below the statement that fetched it.
pub(crate) fn set_running(id: u64, running: bool) {
    if running == is_running(id) {
        return;
    }
    RUNNING.with(|stack| {
        let mut stack = stack.borrow_mut();
        if running {
            stack.push(id);
        } else if let Some(at) = stack.iter().rposition(|scope| *scope == id) {
            stack.remove(at);
        }
    });
}

fn is_running(id: u64) -> bool {
    RUNNING.with(|stack| stack.borrow().contains(&id))
}

/// Whether statement `id` waits for a command that runs inside it.
fn is_aside(id: u64) -> bool {
    ASIDE.with_borrow(|aside| aside.iter().flatten().any(|around| *around == id))
}

/// The scope of the statement being run, whether or not it shares: the one
/// the host took up last.
fn running_scope<R>(f: impl FnOnce(&Scope) -> R) -> Option<R> {
    let running = RUNNING.with(|stack| stack.borrow().last().copied())?;
    STACK.with(|stack| {
        stack
            .borrow()
            .iter()
            .rev()
            .find(|scope| scope.id == running)
            .map(f)
    })
}

/// Whether a scan prepared now may share its files through one handle (spec
/// 23 §4, R2): as the statement running now was started, or, with no
/// statement running, as the setting is now. A paused cursor's scope is
/// never asked: what runs between its fetches is not the cursor's.
pub(crate) fn sharing_now() -> bool {
    running_scope(|scope| scope.enabled)
        .unwrap_or_else(|| MODE.with(Cell::get) == ReuseScope::Statement)
}

/// Whether a scan being prepared shares its files through one handle (spec
/// 23 §4). Decided here, when the scan is prepared, and never when a file
/// opens: a scan prepared while no statement runs, where a published reader
/// prepares its scans, shares within itself only.
pub(crate) fn scan_shares() -> bool {
    sharing_now()
}

/// Leave the scope of statement `id`, and no other: each ends with its own
/// statement, a cursor's with its CLOSE, below or above the others.
pub(crate) fn leave(id: u64) {
    set_running(id, false);
    STACK.with(|stack| {
        let at = stack.borrow().iter().rposition(|scope| scope.id == id);
        if let Some(at) = at {
            stack.borrow_mut().remove(at);
        }
    });
}

/// How many live scopes belong to a statement that is not running. Between
/// statements this is the number of cursors the transaction holds open, and
/// nothing else; whatever statement reads it sees the same number.
pub(crate) fn paused() -> usize {
    STACK.with(|stack| {
        stack
            .borrow()
            .iter()
            .filter(|scope| !is_running(scope.id) && !is_aside(scope.id))
            .count()
    })
}

/// Leave every scope: the host's transaction aborted. The state is empty
/// before any handle ends, so a panic in one cannot leave a scope for the
/// next transaction.
pub(crate) fn clear() {
    let ended = (STACK.take(), PLAN.take(), PENDING.take());
    RUNNING.take();
    ASIDE.take();
    PLAN_DEPTH.set(0);
    drop(ended);
}

/// Join the scope of the statement being run. A scan opened with no
/// statement running gets a scope that ends when the guard is dropped, so
/// it shares with itself and with nothing else.
pub(crate) struct ImplicitScope(Option<u64>);

impl Drop for ImplicitScope {
    fn drop(&mut self) {
        if let Some(id) = self.0 {
            leave(id);
        }
    }
}

pub(crate) fn implicit() -> ImplicitScope {
    if RUNNING.with(|stack| !stack.borrow().is_empty()) {
        return ImplicitScope(None);
    }
    enter(IMPLICIT);
    ImplicitScope(Some(IMPLICIT))
}

/// Enter the planning cycle the host begins: until
/// [`leave_plan`] the table walks made with no statement running share the
/// configuration response of each catalog among themselves. Cycles nest as
/// the host counts them (`lakehouse_stats_depth`): a nested cycle shares
/// the scope of the outermost one, so what any of them learned is there for
/// the walks of all the others until the outermost ends.
/// Whether the scope shares was decided by the setting as the outermost
/// cycle began, as it is for a scan opened outside the executor.
/// `writes` says whether the statement being planned does ([`must_ask`]);
/// the outermost cycle decides that too.
pub(crate) fn enter_plan_as(writes: bool) {
    if PLAN_DEPTH.with(|depth| depth.replace(depth.get() + 1)) > 0 {
        return;
    }
    // what an earlier cycle loaded serves no plan of this one
    drop_plan_loads();
    PLAN.with(|slot| *slot.borrow_mut() = Some(Scope::start(0, writes)));
}

/// [`enter_plan_as`] for a statement that only reads.
#[cfg(test)]
pub(crate) fn enter_plan() {
    enter_plan_as(false);
}

/// Leave the innermost planning cycle. The outermost ends with its scope,
/// before any executor starts: of it only the load-table answers its walks
/// received remain, pending, for the host to hand to the statement that
/// runs the plan or to drop ([`adopt_plan_loads`]).
pub(crate) fn leave_plan() {
    let outermost = PLAN_DEPTH.with(|depth| {
        let open = depth.get();
        depth.set(open.saturating_sub(1));
        open == 1
    });
    if outermost {
        let ended = PLAN.with(|slot| slot.borrow_mut().take());
        let loads = ended.map_or_else(BTreeMap::new, |scope| scope.loads);
        PENDING.with(|pending| *pending.borrow_mut() = loads);
    }
}

/// Keep a planning walk's load-table answer, its metadata pointer, under
/// the table's observation key (spec 23 §4): only in a sharing planning
/// cycle the host runs with no statement running, the one that plans the
/// statement that starts next.
pub(crate) fn remember_plan_load(
    key: [u8; 32],
    pointer: String,
    s3: S3Options,
    source: PointerSource,
) {
    if in_a_statement() || !plan_open() {
        return;
    }
    let mut load = PlannedLoad {
        pointer,
        s3,
        source,
        lists: Vec::new(),
    };
    with_plan(|scope| {
        // The backend keeps what an earlier walk of this cycle received. A
        // later walk of the same table finds it kept, but the catalog gave
        // it to this cycle: that walk's entry stays.
        let ours = scope.loads.get(&key).is_some_and(|had| {
            source.is_kept() && !had.source.is_kept() && had.pointer == load.pointer
        });
        if !ours && scope.loads.len() < CAPACITY {
            // the lists of the other snapshots the cycle planned at the pointer
            if let Some(had) = scope.loads.get(&key) {
                if had.pointer == load.pointer {
                    load.lists.clone_from(&had.lists);
                }
            }
            scope.loads.insert(key, Arc::new(load));
        }
    });
}

/// Note that the cycle planned a snapshot whose manifest list is `list` for
/// the table under `key`, while the table's load is still at `pointer`.
pub(crate) fn note_plan_list(key: &[u8; 32], pointer: &str, list: &str) {
    if !batch_open() || list.is_empty() {
        return;
    }
    with_plan(|scope| {
        if let Some(load) = scope.loads.get_mut(key).and_then(Arc::get_mut) {
            if load.pointer == pointer && !load.lists.iter().any(|had| had == list) {
                load.lists.push(list.to_string());
            }
        }
    });
}

/// The manifest lists the plan of the running statement was made from, with
/// their tables' storage options: those of the loads it adopted and may use.
pub(crate) fn adopted_lists() -> Vec<(String, S3Options)> {
    if !in_a_statement() {
        return Vec::new();
    }
    let ask = must_ask();
    with_scope(|scope| {
        scope
            .loads
            .values()
            .filter(|load| !(load.source.is_kept() && ask))
            .flat_map(|load| {
                load.lists
                    .iter()
                    .map(|list| (list.clone(), load.s3.clone()))
            })
            .collect()
    })
    .unwrap_or_default()
}

/// The provider confirmed, by a request sent just after `at`, that the
/// stored list `key` under `handle` is still the one tagged `e_tag`.
pub(crate) fn confirm_list(handle: &Arc<str>, key: &str, e_tag: &Arc<str>, at: Instant) {
    with_scope(|scope| {
        let confirmed = Confirmed {
            e_tag: Arc::clone(e_tag),
            at,
        };
        scope
            .confirmed
            .insert((Arc::clone(handle), key.to_string()), confirmed);
    });
}

/// Whether the running statement checked the list a moment ago
/// ([`CONFIRMED_FOR`]) and found it tagged `e_tag`. It says so once.
pub(crate) fn take_confirmed_list(handle: &Arc<str>, key: &str, e_tag: &str) -> bool {
    with_scope(|scope| {
        if scope.confirmed.is_empty() {
            return false;
        }
        scope
            .confirmed
            .remove(&(Arc::clone(handle), key.to_string()))
            .is_some_and(|had| *had.e_tag == *e_tag && had.at.elapsed() < CONFIRMED_FOR)
    })
    .unwrap_or(false)
}

/// Make every confirmation of the running statement `by` older.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn age_confirmed_lists(by: Duration) {
    with_scope(|scope| {
        for had in scope.confirmed.values_mut() {
            had.at = had
                .at
                .checked_sub(by)
                .expect("the clock is older than that");
        }
    });
}

/// Whether a sharing planning cycle is open with no statement running: the
/// only place a batch of table lookups leaves its answers.
pub(crate) fn batch_open() -> bool {
    !in_a_statement() && plan_open()
}

/// Keep one answer a batch of table lookups received, refusal included, under the table's
/// observation key, for the walk of this planning cycle that reaches it.
/// Outside a sharing planning cycle nothing is kept.
pub(crate) fn remember_batched_load(key: [u8; 32], load: BatchedLoad) {
    if !batch_open() {
        return;
    }
    with_plan(|scope| {
        if scope.batched.len() < CAPACITY {
            scope.batched.insert(key, load);
        }
    });
}

/// Whether this planning cycle already holds an answer for the table under
/// `key`, from a batch or from a walk: a later batch does not ask again.
pub(crate) fn planned_or_batched(key: &[u8; 32]) -> bool {
    batch_open()
        && with_plan(|scope| scope.batched.contains_key(key) || scope.loads.contains_key(key))
            .unwrap_or(false)
}

/// Take the batched answer for the table under `key`, once.
pub(crate) fn take_batched_load(key: &[u8; 32]) -> Option<BatchedLoad> {
    if !batch_open() {
        return None;
    }
    with_plan(|scope| scope.batched.remove(key)).flatten()
}

/// Hand the loads of the planning cycle that ended last to the statement
/// being run: the host found that this statement runs the plan that cycle
/// made, for the first time, in the command that planned it. A statement
/// that does not share takes nothing. They are pending no longer either way.
pub(crate) fn adopt_plan_loads() {
    let loads = PENDING.with(|pending| std::mem::take(&mut *pending.borrow_mut()));
    if loads.is_empty() || !in_a_statement() {
        return;
    }
    with_scope(|scope| {
        scope.loads = loads;
        if scope.writes {
            // its plan was made as a writing one's, which keeps none; this
            // does not depend on the host having said so twice
            scope.loads.retain(|_, load| !load.source.is_kept());
        }
    });
}

/// Drop the loads of the planning cycle that ended last: the statement
/// that starts does not run its plan, or not for the first time.
pub(crate) fn drop_plan_loads() {
    PENDING.with(|pending| pending.borrow_mut().clear());
}

/// Take the load-table answer the statement's planning cycle received for
/// the table under `key`, once: the statement's first scan of it. One the
/// cycle took from a kept answer is not used where that answer may not be:
/// a portal's scan may open after its transaction has written.
pub(crate) fn take_plan_load(key: &[u8; 32]) -> Option<Arc<PlannedLoad>> {
    if !in_a_statement() {
        return None;
    }
    with_scope(|scope| scope.loads.remove(key))
        .flatten()
        .filter(|load| !(load.source.is_kept() && must_ask()))
}

/// The sharing scope of the planning cycles the host is in, if it shares.
fn with_plan<R>(f: impl FnOnce(&mut Scope) -> R) -> Option<R> {
    PLAN.with(|slot| {
        let mut slot = slot.borrow_mut();
        let scope = slot.as_mut()?;
        scope.enabled.then(|| f(scope))
    })
}

/// The scope of the statement being run, when it shares: the one taken up
/// last. A statement that does not share is still the statement being run,
/// so nothing reaches a sharing statement below it.
fn with_scope<R>(f: impl FnOnce(&mut Scope) -> R) -> Option<R> {
    with_running(|scope| scope.enabled.then(|| f(scope))).flatten()
}

/// The scope of the statement being run, whether it shares or not.
fn with_running<R>(f: impl FnOnce(&mut Scope) -> R) -> Option<R> {
    let running = RUNNING.with(|stack| stack.borrow().last().copied())?;
    STACK.with(|stack| {
        let mut stack = stack.borrow_mut();
        let scope = stack.iter_mut().rev().find(|scope| scope.id == running)?;
        Some(f(scope))
    })
}

/// The catalog config the statement already learned under `key`; outside a
/// statement, the one the planning cycle learned.
pub(crate) fn config(key: &[u8; 32]) -> Option<Arc<CatalogConfig>> {
    bootstrap(key).map(|known| known.config.clone())
}

/// The catalog client the statement already uses under `key`; outside a
/// statement, the one the planning cycle uses.
pub(crate) fn catalog(key: &[u8; 32]) -> Option<RestCatalog> {
    bootstrap(key).map(|known| known.rest.clone())
}

fn bootstrap(key: &[u8; 32]) -> Option<Arc<CatalogBootstrap>> {
    let in_scope = |scope: &mut Scope| scope.configs.get(key).cloned();
    if a_statement_runs() {
        // an executor never finds the planning scope, even one that runs
        // while a planner evaluates a function
        return with_scope(in_scope).flatten();
    }
    with_scope(in_scope)
        .flatten()
        .or_else(|| with_plan(in_scope).flatten())
}

/// Whether the host is running a statement's executor now: a scope other
/// than the one of a scan opened outside the executor is on top.
fn a_statement_runs() -> bool {
    RUNNING.with(|stack| stack.borrow().last().is_some_and(|id| *id != IMPLICIT))
}

/// Whether a statement's executor runs now, or a command inside one
/// ([`set_command`]). What is planned in either takes over no answer.
fn in_a_statement() -> bool {
    a_statement_runs() || ASIDE.with_borrow(|aside| aside.iter().any(|around| !around.is_empty()))
}

/// Keep a configuration response where the walks that follow look for it:
/// the scope of the statement being run; outside a statement, the planning
/// cycle's scope, else the scope that ends with the scan. A key already kept
/// is replaced: a walk that found the kept response stale asked again.
pub(crate) fn remember_config(key: [u8; 32], config: Arc<CatalogConfig>, rest: RestCatalog) {
    let known = Arc::new(CatalogBootstrap { config, rest });
    let keep = |scope: &mut Scope| {
        if scope.configs.len() < CAPACITY || scope.configs.contains_key(&key) {
            scope.configs.insert(key, Arc::clone(&known));
        }
    };
    if !a_statement_runs() && plan_open() {
        with_plan(keep);
    } else {
        with_scope(keep);
    }
}

/// Whether a planning cycle is open and shares.
fn plan_open() -> bool {
    PLAN.with(|slot| slot.borrow().as_ref().is_some_and(|scope| scope.enabled))
}

pub(crate) fn observation(key: &[u8; 32]) -> Option<Arc<TableObservation>> {
    let mut observation = None;
    with_scope(|scope| {
        if let Some(known) = scope.observations.get(key) {
            observation = Some(Arc::clone(known));
        }
    });
    observation
}

/// Keep what the statement observed at `pointer`, whose metadata was read:
/// the observation when it shares and has room, else the answer alone.
pub(crate) fn remember_observation(
    key: [u8; 32],
    pointer: &str,
    observation: Arc<TableObservation>,
) {
    with_running(|scope| {
        let room = scope.observations.len() < CAPACITY || scope.observations.contains_key(&key);
        if scope.enabled && room {
            scope.observations.insert(key, observation);
        } else {
            let answer = PlannedLoad {
                pointer: pointer.to_string(),
                s3: observation.s3().clone(),
                source: observation.source(),
                lists: Vec::new(),
            };
            scope.answers.insert(key, Arc::new(answer));
        }
    });
}

/// The catalog's answer the statement being run already read the table
/// under `key` at, where it keeps no observation of it. A later scan reads
/// the metadata at that pointer again, through a handle of its own.
pub(crate) fn answer(key: &[u8; 32]) -> Option<Arc<PlannedLoad>> {
    with_running(|scope| scope.answers.get(key).cloned()).flatten()
}

/// Both authority paths use the same admission and capacity rules.
/// Return None outside a sharing statement so each caller keeps its
/// own fallback. Release the scope borrow before opening a client.
pub(crate) fn statement_handle(
    key: [u8; 32],
    open: impl FnOnce() -> Result<StorageIo, StorageError>,
) -> Result<Option<StorageIo>, StorageError> {
    let Some((id, known)) = with_scope(|scope| (scope.id, scope.handles.get(&key).cloned())) else {
        return Ok(None);
    };
    if let Some(handle) = known {
        return Ok(Some(handle));
    }
    let opened = open()?;
    with_scope(|scope| {
        if scope.id == id && scope.handles.len() < CAPACITY {
            scope.handles.insert(key, opened.clone());
        }
    });
    Ok(Some(opened))
}

/// A handle for reading `uri` under `s3`, and the authority later objects of
/// the statement are opened through.
///
/// Inside a statement that shares, a remote location is read through the
/// statement's one handle for its bucket and credentials. Anything else, a
/// local location included, opens as it always did: one handle per object.
pub(crate) fn storage_handle(
    uri: &str,
    s3: &S3Options,
) -> Result<(StorageIo, String, ReadAuthority), StorageError> {
    let own = |uri: &str, s3: &S3Options| {
        open_for(uri, Some(s3)).map(|(io, key)| (io, key, ReadAuthority::PerOpen))
    };
    let Location::S3 { bucket, key } = parse_location(uri)? else {
        return own(uri, s3);
    };
    let Some(handle) = statement_handle(handle_key(&bucket, s3), || {
        open_for(uri, Some(s3)).map(|(io, _)| io)
    })?
    else {
        return own(uri, s3);
    };
    Ok((
        handle.clone(),
        key,
        ReadAuthority::Shared {
            handle: Arc::new(handle),
            bucket,
        },
    ))
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;

    /// A handle's end does real work. If it panics while the transaction
    /// aborts, no scope of that transaction may serve the next one.
    #[test]
    fn a_panic_while_clearing_leaves_no_scope_behind() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::test_remote_handle(
            Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
            "remote:test-clear-panic",
        );
        enter_plan();
        PLAN.with_borrow_mut(|plan| {
            plan.as_mut().unwrap().handles.insert([1; 32], io);
        });
        enter(7);

        crate::test_fault::arm("read handle end");
        assert!(std::panic::catch_unwind(clear).is_err());
        assert!(crate::test_fault::fired());

        assert_eq!(PLAN_DEPTH.get(), 0);
        assert!(PLAN.with_borrow(Option::is_none));
        assert!(STACK.with_borrow(Vec::is_empty));
        assert!(RUNNING.with_borrow(Vec::is_empty));
    }
}
