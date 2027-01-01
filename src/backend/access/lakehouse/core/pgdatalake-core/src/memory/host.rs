//! The host side of admission: an authoritative table in shared memory that
//! outlives an owner, the commit point that makes a grant or a release
//! durable across an owner change, and the adapter that binds the merged
//! ledger to it. The ledger accounts; this module publishes and restores.
//!
//! The table is a 128-byte header followed by `slots` 64-byte records, all
//! little-endian, every 8-byte field aligned. A record keeps a committed
//! image and a separate pending image whose sequence word is written last.
//! A transition writes its pending image, then publishes it by advancing the
//! header's commit sequence — one 8-byte store, the commit point. A pending
//! image at or below the header is the record's effective state; one above it
//! was interrupted, so a grant that never committed is not a grant and a
//! release that never committed leaves its grant booked for the backend's
//! retry; attach folds the published ones into the committed image and
//! clears the rest before any new transition can advance the header. An
//! owner that cannot read the table fences it: no new admission on top of a
//! book it cannot trust.
//!
//! Ordinary reservations leave the last record free: it belongs to the
//! drain and release paths, which must never need fresh credit to make
//! progress. A successor restores the authoritative book before serving.
//! Every restored grant counts against admission, including those of idle
//! or unreadable generations. A process's credit can be reclaimed by
//! observation only once its exact generation is confirmed gone.

use super::admission::{
    AdmissionError, AdmissionLedger, BackendGeneration, Class, Debt, Holder, Limits, ReservationId,
    Usage,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

pub const HEADER_BYTES: usize = 128;
pub const RECORD_BYTES: usize = 64;
// The same two sizes as the table's header stores them. The public constants
// stay literals: the generated C header carries them.
const HEADER_FIELD: u32 = 128;
const RECORD_FIELD: u32 = 64;
const _: () =
    assert!(HEADER_FIELD as usize == HEADER_BYTES && RECORD_FIELD as usize == RECORD_BYTES);
const MAGIC: [u8; 4] = *b"PGDM";
const VERSION: u32 = 1;

// Header offsets.
const O_VERSION: usize = 4;
const O_HEADER_BYTES: usize = 8;
const O_RECORD_BYTES: usize = 12;
const O_SLOTS: usize = 16;
const O_STATE: usize = 20;
const O_EPOCH: usize = 24;
const O_NEXT_ID: usize = 32;
const O_COMMIT: usize = 40;
const O_LIMIT_TOTAL: usize = 48;
const O_LIMIT_RESERVE: usize = 56;
const O_OWNER_PID: usize = 64;
const O_OWNER_STARTED: usize = 68;
// Record offsets: the committed image, then the pending image whose
// sequence word is the last written.
const R_ID: usize = 0;
const R_BYTES: usize = 8;
const R_STARTED: usize = 16;
const R_SEQ: usize = 24;
const R_PSEQ: usize = 32;
const R_PBYTES: usize = 40;
const R_PID: usize = 48;
const R_KEY: usize = 52;
const R_HOLDER: usize = 56;
const R_CLASS: usize = 57;
const R_STATE: usize = 58;
const R_PCLASS: usize = 59;
const R_PSTATE: usize = 60;

const STATE_CLEAN: u32 = 0;
const STATE_RECOVERING: u32 = 1;
const STATE_FENCED: u32 = 2;
const HOLDER_OWNER: u8 = 1;
const HOLDER_BACKEND: u8 = 2;
const CLASS_RETENTION: u8 = 1;
const CLASS_EXECUTION: u8 = 2;
const STATE_EMPTY: u8 = 0;
const STATE_FUNDED: u8 = 1;
const STATE_RELEASED: u8 = 2;
/// The drain's requests carry no replay key.
const DRAIN_KEY: u32 = u32::MAX;
/// The status document lists at most this many holders, largest first.
const HOLDERS_MAX: usize = 32;

/// What the host could establish about a process generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Liveness {
    Alive,
    /// No such process, or a process that started at another time.
    Gone,
    /// The observation failed: nothing is reclaimed on it.
    Unknown,
}

/// Why an owner refused the table. Every variant except a stale epoch
/// marks the table fenced.
#[derive(Debug, Eq, PartialEq)]
pub enum Fenced {
    Version { found: u32 },
    Layout,
    Marked,
    Records(&'static str),
    OwnerAlive,
    StaleEpoch,
}

#[derive(Debug, Eq, PartialEq)]
pub enum HostError {
    Fenced(Fenced),
    Ledger(AdmissionError),
    /// A retry under this key asked for another class or size than the
    /// reservation it repeats: never a replay, never granted.
    ReplayMismatch,
    Interrupted,
}

/// A fault a test can place between a transition's write and its commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Interrupt {
    BeforeCommit,
}

/// The table's size for `slots` records, if it is representable.
#[must_use]
pub fn table_bytes(slots: usize) -> Option<usize> {
    HEADER_BYTES.checked_add(slots.checked_mul(RECORD_BYTES)?)
}

/// The record count of a table of `len` bytes.
#[must_use]
pub fn table_slots(len: usize) -> Option<usize> {
    len.checked_sub(HEADER_BYTES)?.checked_div(RECORD_BYTES)
}

/// The offset of record `index` in a table of `slots` records.
#[must_use]
pub fn record_offset(slots: usize, index: usize) -> Option<usize> {
    (index < slots).then(|| HEADER_BYTES + index * RECORD_BYTES)
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn i64_at(bytes: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn put_u32(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], at: usize, value: u64) {
    bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

/// Publishes one aligned word of the table: a pending marker, the commit
/// point or the epoch. The host passes a single atomic store, because a crash
/// may leave the word old or new and never torn. The table has no other way
/// to publish, so a host cannot fall back to a plain write by omission.
pub type MarkerStore = fn(&mut [u8; 8], u64);

fn store_marker(store: MarkerStore, bytes: &mut [u8], at: usize, value: u64) {
    store((&mut bytes[at..at + 8]).try_into().unwrap(), value);
}

fn put_i64(bytes: &mut [u8], at: usize, value: i64) {
    bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

/// Mark the table fenced unless the refusal is the caller's own error.
fn refused(bytes: &mut [u8], reason: Fenced) -> Fenced {
    if !matches!(reason, Fenced::StaleEpoch) {
        put_u32(bytes, O_STATE, STATE_FENCED);
    }
    reason
}

fn class_code(class: Class) -> u8 {
    match class {
        Class::Retention => CLASS_RETENTION,
        Class::Execution => CLASS_EXECUTION,
    }
}

fn class_of(code: u8) -> Option<Class> {
    match code {
        CLASS_RETENTION => Some(Class::Retention),
        CLASS_EXECUTION => Some(Class::Execution),
        _ => None,
    }
}

/// A record's effective state, as a reader sees it under `commit`.
#[derive(Clone, Copy)]
struct Record {
    slot: usize,
    id: u64,
    bytes: u64,
    class: Class,
    state: u8,
    holder: Holder,
    generation: Option<BackendGeneration>,
    key: u32,
}

impl Record {
    /// None when the bytes are not a record this version wrote.
    fn read(bytes: &[u8], slot: usize, commit: u64) -> Option<Self> {
        looked_at_a_record();
        let at = slot * RECORD_BYTES + HEADER_BYTES;
        let id = u64_at(bytes, at + R_ID);
        let pending_seq = u64_at(bytes, at + R_PSEQ);
        let published = pending_seq != 0 && pending_seq <= commit;
        let state = if published {
            bytes[at + R_PSTATE]
        } else {
            bytes[at + R_STATE]
        };
        // Free slots may contain a partially written new identity.
        // Identity becomes readable only when a funded image is published.
        if matches!(state, STATE_EMPTY | STATE_RELEASED) {
            return Some(Self::empty(slot));
        }
        if state != STATE_FUNDED {
            return None;
        }
        let generation = BackendGeneration {
            pid: NonZeroU32::new(u32_at(bytes, at + R_PID))?,
            started_at: i64_at(bytes, at + R_STARTED),
        };
        let holder = match bytes[at + R_HOLDER] {
            HOLDER_OWNER => Holder::Owner,
            HOLDER_BACKEND => Holder::Backend(generation),
            _ => return None,
        };
        let class = class_of(if published {
            bytes[at + R_PCLASS]
        } else {
            bytes[at + R_CLASS]
        })?;
        Some(Self {
            slot,
            id,
            bytes: if published {
                u64_at(bytes, at + R_PBYTES)
            } else {
                u64_at(bytes, at + R_BYTES)
            },
            class,
            state,
            holder,
            generation: Some(generation),
            key: u32_at(bytes, at + R_KEY),
        })
    }

    const fn empty(slot: usize) -> Self {
        Self {
            slot,
            id: 0,
            bytes: 0,
            class: Class::Retention,
            state: STATE_EMPTY,
            holder: Holder::Owner,
            generation: None,
            key: 0,
        }
    }

    /// Fold a published pending image into the committed one, then clear
    /// the pending area; clear an unpublished one. Idempotent: every order
    /// of crash leaves the effective state unchanged.
    fn normalize(store: MarkerStore, bytes: &mut [u8], record: &Self, commit: u64) {
        let at = record.slot * RECORD_BYTES + HEADER_BYTES;
        let pending_seq = u64_at(bytes, at + R_PSEQ);
        if pending_seq == 0 {
            return;
        }
        if pending_seq <= commit {
            put_u64(bytes, at + R_BYTES, u64_at(bytes, at + R_PBYTES));
            bytes[at + R_CLASS] = bytes[at + R_PCLASS];
            bytes[at + R_STATE] = bytes[at + R_PSTATE];
            put_u64(bytes, at + R_SEQ, pending_seq);
        }
        store_marker(store, bytes, at + R_PSEQ, 0);
    }
}

#[cfg(test)]
thread_local! {
    /// The records this thread read from a table or met in a walk.
    static LOOKED_AT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn looked_at_a_record() {
    LOOKED_AT.set(LOOKED_AT.get() + 1);
}

#[cfg(not(test))]
const fn looked_at_a_record() {}

/// One owner's view of the table: the merged ledger for the accounting, the
/// records that make it durable, and the indexes over the committed
/// records that keep every operation off the table's full scan.
pub struct Host<'a> {
    bytes: &'a mut [u8],
    store: MarkerStore,
    slots: NonZeroUsize,
    ledger: AdmissionLedger,
    /// Replay key to reservation, over funded records.
    by_key: HashMap<(Holder, BackendGeneration, u32), ReservationId>,
    owner_generation: BackendGeneration,
    #[cfg(any(test, all(feature = "host-integration", target_os = "linux")))]
    next_owner_key: u32,
    /// Reservation to its record, over funded records.
    by_id: HashMap<ReservationId, Record>,
    /// Records whose committed state is empty or released.
    free: VecDeque<usize>,
    interrupt: Option<Interrupt>,
    refused: u64,
}

// Linux host tests arm this thread-local probe to stop on either side of
// the marker without copying the table or rolling back pending data.
#[cfg(all(test, feature = "host-integration", target_os = "linux"))]
pub(crate) mod commit_probe {
    use std::cell::Cell;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Edge {
        Prepared,
        Published,
    }

    type Observer = fn(Edge);

    thread_local! {
        pub(crate) static OBSERVER: Cell<Option<Observer>> = const { Cell::new(None) };
    }

    pub(super) fn observe(edge: Edge) {
        if let Some(observer) = OBSERVER.get() {
            observer(edge);
        }
    }
}

impl Host<'_> {
    /// The records the table holds.
    #[must_use]
    pub const fn slots(&self) -> usize {
        self.slots.get()
    }

    /// Optional retention leaves a small share of records available for
    /// ordinary execution, independently of the byte reserve and drain.
    fn retention_record_limit(&self) -> usize {
        self.slots.get()
            - 1
            - (self.slots.get() / 16)
                .clamp(1, 32)
                .min(self.slots.get() - 1)
    }

    /// The table and the ledger as one bounded document, for the status
    /// operation: holders grouped by their full generation, at most
    /// [`HOLDERS_MAX`] of them, largest first.
    #[must_use]
    pub fn document(&self) -> serde_json::Value {
        let usage = self.usage();
        let debt = self.debt();
        let limits = self.limits();
        let mut holders: BTreeMap<Holder, (u64, u64)> = BTreeMap::new();
        for record in self.funded() {
            let entry = holders.entry(record.holder).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += record.bytes;
        }
        let mut holders: Vec<(Holder, u64, u64)> =
            holders.into_iter().map(|(h, (n, b))| (h, n, b)).collect();
        holders.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
        let total = holders.len();
        let listed: Vec<serde_json::Value> = holders
            .iter()
            .take(HOLDERS_MAX)
            .map(|(holder, reservations, bytes)| match holder {
                Holder::Owner => serde_json::json!({
                    "holder": "owner", "pid": null, "started_at": null,
                    "reservations": reservations, "bytes": bytes,
                }),
                Holder::Backend(backend) => serde_json::json!({
                    "holder": null, "pid": backend.pid.get(), "started_at": backend.started_at,
                    "reservations": reservations, "bytes": bytes,
                }),
            })
            .collect();
        serde_json::json!({
            "epoch": self.epoch(),
            "recovering": self.recovering(),
            "records": self.records(),
            "slots": self.slots(),
            "retention_bytes": usage.retention,
            "execution_bytes": usage.execution,
            "total_bytes": limits.total(),
            "execution_reserve_bytes": limits.execution_reserve(),
            "debt_bytes": debt.total,
            "retention_debt_bytes": debt.retention,
            "drain_free": self.drain_free(),
            "refused": self.refused,
            "holders": listed,
            "holders_total": total,
        })
    }

    fn count_refused(&mut self, error: HostError) -> HostError {
        self.refused += 1;
        error
    }
}

impl<'a> Host<'a> {
    /// Attach to the table with the host's own liveness probe. `store`
    /// publishes every marker for as long as this owner holds the table.
    /// The store is an argument, so no host attaches without one:
    ///
    /// ```
    /// use pgdatalake_core::memory::admission::Limits;
    /// use pgdatalake_core::memory::host::{Host, MarkerStore};
    /// use std::num::NonZeroUsize;
    ///
    /// fn plain(word: &mut [u8; 8], value: u64) {
    ///     *word = value.to_le_bytes();
    /// }
    ///
    /// fn attaches(bytes: &mut [u8], limits: Limits, slots: NonZeroUsize) {
    ///     let store: MarkerStore = plain;
    ///     let _ = Host::attach(bytes, 7, limits, slots, store);
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use pgdatalake_core::memory::admission::Limits;
    /// use pgdatalake_core::memory::host::Host;
    /// use std::num::NonZeroUsize;
    ///
    /// fn attaches(bytes: &mut [u8], limits: Limits, slots: NonZeroUsize) {
    ///     let _ = Host::attach(bytes, 7, limits, slots);
    /// }
    /// ```
    ///
    /// # Errors
    /// The table is unreadable, already fenced, or held by a newer epoch.
    pub fn attach(
        bytes: &'a mut [u8],
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
        store: MarkerStore,
    ) -> Result<Self, Fenced> {
        Self::attach_with(bytes, epoch, limits, slots, store, probe_generation)
    }

    /// Checks the layout of the table, initializing one that is all zero,
    /// and refuses a version it does not know, a fenced table and a newer
    /// epoch. Returns the epoch the table records.
    fn open_table(
        bytes: &mut [u8],
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
    ) -> Result<u64, Fenced> {
        if bytes.len() != table_bytes(slots.get()).ok_or(Fenced::Layout)?
            || !(bytes.as_ptr() as usize)
                .is_multiple_of(std::mem::align_of::<std::sync::atomic::AtomicU64>())
        {
            return Err(Fenced::Layout);
        }
        if bytes[..4].iter().all(|&byte| byte == 0) {
            initialize(bytes, epoch, limits, slots);
        }
        if bytes[..4] != MAGIC
            || u32_at(bytes, O_VERSION) != VERSION
            || u32_at(bytes, O_HEADER_BYTES) as usize != HEADER_BYTES
            || u32_at(bytes, O_RECORD_BYTES) as usize != RECORD_BYTES
            || u32_at(bytes, O_SLOTS) as usize != slots.get()
        {
            let found = u32_at(bytes, O_VERSION);
            return Err(refused(
                bytes,
                if bytes[..4] == MAGIC {
                    Fenced::Version { found }
                } else {
                    Fenced::Layout
                },
            ));
        }
        if u32_at(bytes, O_STATE) == STATE_FENCED {
            return Err(Fenced::Marked);
        }
        let table_epoch = u64_at(bytes, O_EPOCH);
        if epoch < table_epoch {
            return Err(Fenced::StaleEpoch);
        }
        Ok(table_epoch)
    }

    /// Attach with an explicit liveness probe. The resolved limits are
    /// applied and published before the owner serves.
    ///
    /// # Errors
    /// The table is unreadable, already fenced, or held by a newer epoch.
    ///
    /// # Panics
    /// Does not panic: a process ID is never zero, and a funded record always
    /// has the generation of its backend and, once checked here, a size that
    /// is not zero.
    pub fn attach_with(
        bytes: &'a mut [u8],
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
        store: MarkerStore,
        mut probe: impl FnMut(BackendGeneration) -> Liveness,
    ) -> Result<Self, Fenced> {
        let table_epoch = Self::open_table(bytes, epoch, limits, slots)?;
        let own = BackendGeneration {
            pid: NonZeroU32::new(std::process::id()).unwrap(),
            started_at: own_start_ticks(),
        };
        let previous_owner =
            NonZeroU32::new(u32_at(bytes, O_OWNER_PID)).map(|pid| BackendGeneration {
                pid,
                started_at: i64_at(bytes, O_OWNER_STARTED),
            });
        if previous_owner.is_some_and(|owner| owner != own && probe(owner) == Liveness::Alive) {
            return Err(Fenced::OwnerAlive);
        }
        let recovering = u32_at(bytes, O_STATE) == STATE_RECOVERING;
        // Normalize every record first: published pending images fold into
        // the committed one, interrupted ones are cleared, so no later
        // transition can commit what was never committed.
        let commit = u64_at(bytes, O_COMMIT);
        let next_id = u64_at(bytes, O_NEXT_ID);
        let records: Vec<Record> = (0..slots.get())
            .map(|slot| Record::read(bytes, slot, commit))
            .collect::<Option<_>>()
            .ok_or_else(|| refused(bytes, Fenced::Records("record")))?;
        let mut by_id = HashMap::new();
        let mut by_key = HashMap::new();
        let mut free = VecDeque::new();
        for record in &records {
            Record::normalize(store, bytes, record, commit);
            let record = *record;
            match record.state {
                STATE_FUNDED => {
                    let id = ReservationId::from(record.id);
                    if record.id >= next_id || record.bytes == 0 {
                        return Err(refused(bytes, Fenced::Records("identifier or bytes")));
                    }
                    if by_id.insert(id, record).is_some()
                        || by_key
                            .insert((record.holder, record.generation.unwrap(), record.key), id)
                            .is_some()
                    {
                        return Err(refused(bytes, Fenced::Records("duplicate identity")));
                    }
                }
                STATE_EMPTY | STATE_RELEASED => free.push_back(record.slot),
                _ => return Err(refused(bytes, Fenced::Records("state"))),
            }
        }
        let booked = by_id.values().map(|record| {
            (
                ReservationId::from(record.id),
                record.holder,
                record.class,
                NonZeroU64::new(record.bytes).unwrap(),
            )
        });
        let ledger = AdmissionLedger::restore(epoch, limits, slots, next_id, booked)
            .map_err(|_| refused(bytes, Fenced::Records("book")))?;
        let mut host = Self {
            bytes,
            store,
            slots,
            ledger,
            by_key,
            owner_generation: own,
            #[cfg(any(test, all(feature = "host-integration", target_os = "linux")))]
            next_owner_key: 0,
            by_id,
            free,
            interrupt: None,
            refused: 0,
        };
        if epoch == table_epoch && !recovering {
            host.publish_limits(limits);
            return Ok(host);
        }
        put_u32(host.bytes, O_STATE, STATE_RECOVERING);
        store_marker(store, host.bytes, O_EPOCH, epoch);
        host.reconcile_previous_owners(&mut probe);
        let backends = host.booked_backends();
        for backend in backends {
            if probe(backend) == Liveness::Gone {
                host.confirm_exit(backend);
            }
        }
        host.publish_limits(limits);
        write_owner(host.bytes);
        put_u32(host.bytes, O_STATE, STATE_CLEAN);
        Ok(host)
    }

    /// Copy the image between requests while the test owner is still alive.
    #[cfg(all(test, feature = "host-integration", target_os = "linux"))]
    pub(crate) fn checkpoint(&self) -> Vec<u8> {
        self.bytes.to_vec()
    }

    /// Let go of the table, which outlives this owner.
    #[must_use]
    pub fn into_table(self) -> &'a mut [u8] {
        self.bytes
    }

    /// The epoch this owner acts under.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        u64_at(self.bytes, O_EPOCH)
    }

    #[must_use]
    pub fn usage(&self) -> Usage {
        self.ledger.usage()
    }

    /// The debt a lower limit left booked.
    #[must_use]
    pub fn debt(&self) -> Debt {
        self.ledger.debt()
    }

    /// The limits the table holds, or zero limits when the stored pair is
    /// not a valid one.
    ///
    /// # Panics
    /// Does not panic: zero limits are always valid.
    #[must_use]
    pub fn limits(&self) -> Limits {
        Limits::new(
            u64_at(self.bytes, O_LIMIT_TOTAL),
            u64_at(self.bytes, O_LIMIT_RESERVE),
        )
        .unwrap_or(Limits::new(0, 0).unwrap())
    }

    /// Records booked now.
    #[must_use]
    pub fn records(&self) -> usize {
        self.ledger.records()
    }

    /// Whether new grants wait for reconciliation.
    #[must_use]
    pub fn recovering(&self) -> bool {
        u32_at(self.bytes, O_STATE) == STATE_RECOVERING
    }

    /// Whether the last record is free for the drain.
    #[must_use]
    pub fn drain_free(&self) -> bool {
        self.ledger.records() < self.slots.get()
    }

    /// A booked reservation, as the table holds it.
    #[must_use]
    pub fn reservation(&self, id: ReservationId) -> Option<(Holder, Class, u64)> {
        self.by_id
            .get(&id)
            .map(|record| (record.holder, record.class, record.bytes))
    }

    /// Place a fault before the next transition's commit.
    pub fn inject(&mut self, interrupt: Interrupt) {
        self.interrupt = Some(interrupt);
    }

    /// Fund an allocation before the holder spends it. `key` identifies the
    /// request for its holder: a retry after a lost reply returns the first
    /// reservation and books nothing twice, and must repeat its class and
    /// size exactly.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, the ledger's refusal, a retry of
    /// another shape, or the fault.
    pub fn reserve(
        &mut self,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        let epoch = self.epoch();
        self.reserve_at_epoch(epoch, holder, class, bytes, key)
    }

    /// `reserve` under an explicit epoch: a request from a client that
    /// remembered an older owner is refused, never applied to this one.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, the ledger's refusal, a retry of
    /// another shape, or the fault.
    pub fn reserve_at_epoch(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        self.reserve_inner(epoch, holder, class, bytes, key, true)
    }

    /// `reserve_at_epoch` for a request already counted: a retry after the
    /// owner reclaimed room for it is the same request, refused once.
    ///
    /// # Errors
    /// As `reserve_at_epoch`.
    pub fn reserve_retried(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        self.reserve_inner(epoch, holder, class, bytes, key, false)
    }

    /// The owner's synchronous local allocations each need their own
    /// active identity, including when the key sequence wraps.
    ///
    /// # Errors
    /// As `reserve_at_epoch`.
    #[cfg(any(test, all(feature = "host-integration", target_os = "linux")))]
    pub(crate) fn reserve_for_owner(
        &mut self,
        class: Class,
        bytes: NonZeroU64,
    ) -> Result<ReservationId, HostError> {
        loop {
            let key = self.next_owner_key;
            self.next_owner_key = key.wrapping_add(1);
            if key != DRAIN_KEY
                && !self
                    .by_key
                    .contains_key(&(Holder::Owner, self.owner_generation, key))
            {
                return self.reserve(Holder::Owner, class, bytes, key);
            }
        }
    }

    fn reserve_inner(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
        counted: bool,
    ) -> Result<ReservationId, HostError> {
        let count = |host: &mut Self, error: HostError| {
            if counted {
                host.count_refused(error)
            } else {
                error
            }
        };
        if let Err(error) = self.check(epoch) {
            return Err(count(self, error));
        }
        if let Some(&id) = self.by_key.get(&(holder, self.generation_of(holder), key)) {
            return match self.by_id.get(&id) {
                Some(record) if record.class == class && record.bytes == bytes.get() => Ok(id),
                Some(_) => Err(count(self, HostError::ReplayMismatch)),
                None => Err(count(
                    self,
                    HostError::Ledger(AdmissionError::UnconfirmedReservation),
                )),
            };
        }
        let limit = match class {
            Class::Retention => self.retention_record_limit(),
            Class::Execution => self.slots.get() - 1,
        };
        if self.ledger.records() >= limit {
            return Err(count(self, HostError::Ledger(AdmissionError::LedgerFull)));
        }
        self.book(epoch, holder, class, bytes, key)
            .map_err(|error| count(self, error))
    }

    /// Fund a drain or release path's own buffer on the record ordinary
    /// reservations keep free.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, the ledger's refusal, or the fault.
    pub fn reserve_drain(
        &mut self,
        holder: Holder,
        bytes: NonZeroU64,
    ) -> Result<ReservationId, HostError> {
        let epoch = self.epoch();
        self.reserve_drain_at_epoch(epoch, holder, bytes)
    }

    /// `reserve_drain` under an explicit epoch.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, the ledger's refusal, or the fault.
    pub fn reserve_drain_at_epoch(
        &mut self,
        epoch: u64,
        holder: Holder,
        bytes: NonZeroU64,
    ) -> Result<ReservationId, HostError> {
        if let Err(error) = self.check(epoch) {
            return Err(self.count_refused(error));
        }
        if let Some(&id) = self
            .by_key
            .get(&(holder, self.generation_of(holder), DRAIN_KEY))
        {
            let record = &self.by_id[&id];
            return if record.bytes == bytes.get() {
                Ok(id)
            } else {
                Err(self.count_refused(HostError::ReplayMismatch))
            };
        }
        if !self.drain_free() {
            return Err(self.count_refused(HostError::Ledger(AdmissionError::LedgerFull)));
        }
        self.book(epoch, holder, Class::Execution, bytes, DRAIN_KEY)
            .map_err(|error| self.count_refused(error))
    }

    fn book(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        let id = self
            .ledger
            .reserve(epoch, holder, class, bytes)
            .map_err(HostError::Ledger)?;
        let Some(slot) = self.free.pop_front() else {
            let _ = self.ledger.acknowledge_release(epoch, holder, id);
            return Err(HostError::Ledger(AdmissionError::LedgerFull));
        };
        let at = slot * RECORD_BYTES + HEADER_BYTES;
        let generation = self.generation_of(holder);
        // A fresh record starts empty; the identity is written before the
        // grant is prepared, so an interrupted grant reads as empty and its
        // identifier is never issued again.
        put_u64(self.bytes, O_NEXT_ID, id.get() + 1);
        put_u64(self.bytes, at + R_ID, id.get());
        put_i64(self.bytes, at + R_STARTED, generation.started_at);
        put_u32(self.bytes, at + R_PID, generation.pid.get());
        put_u32(self.bytes, at + R_KEY, key);
        self.bytes[at + R_HOLDER] = match holder {
            Holder::Owner => HOLDER_OWNER,
            Holder::Backend(_) => HOLDER_BACKEND,
        };
        put_u64(self.bytes, at + R_BYTES, 0);
        self.bytes[at + R_CLASS] = CLASS_RETENTION;
        self.bytes[at + R_STATE] = STATE_EMPTY;
        if let Err(error) = self.prepare(at, bytes.get(), class, STATE_FUNDED) {
            // Not published: the ledger forgets it too, and the record is
            // free again. The identifier stays consumed.
            let _ = self.ledger.acknowledge_release(epoch, holder, id);
            self.free.push_back(slot);
            return Err(error);
        }
        self.publish();
        self.by_id.insert(
            id,
            Record {
                slot,
                id: id.get(),
                bytes: bytes.get(),
                class,
                state: STATE_FUNDED,
                holder,
                generation: Some(generation),
                key,
            },
        );
        self.by_key.insert((holder, generation, key), id);
        Ok(id)
    }

    /// Acknowledge that the reservation's allocations are all free. A
    /// receipt for a reservation already released is a no-op.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, a receipt from another holder, or the fault.
    pub fn release(&mut self, holder: Holder, id: ReservationId) -> Result<bool, HostError> {
        let epoch = self.epoch();
        self.release_at_epoch(epoch, holder, id)
    }

    /// `release` under an explicit epoch.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, a receipt from another holder, or the fault.
    ///
    /// # Panics
    /// Does not panic: only funded records are indexed by ID, and each has the
    /// generation of its backend.
    pub fn release_at_epoch(
        &mut self,
        epoch: u64,
        holder: Holder,
        id: ReservationId,
    ) -> Result<bool, HostError> {
        self.check(epoch)?;
        let Some(&record) = self.by_id.get(&id) else {
            return Ok(false);
        };
        if record.holder != holder {
            return Err(HostError::Ledger(AdmissionError::WrongHolder));
        }
        let at = record.slot * RECORD_BYTES + HEADER_BYTES;
        self.prepare(at, record.bytes, record.class, STATE_RELEASED)?;
        self.publish();
        self.by_id.remove(&id);
        self.by_key
            .remove(&(holder, record.generation.unwrap(), record.key));
        self.free.push_back(record.slot);
        self.ledger
            .acknowledge_release(epoch, holder, id)
            .map_err(HostError::Ledger)
    }

    /// Apply new limits as a live target and publish them: existing credit
    /// stays booked, any debt shows until it drains or is reclaimed.
    ///
    /// # Errors
    /// A stale epoch.
    pub fn set_limits(&mut self, limits: Limits) -> Result<(), HostError> {
        self.ledger
            .set_limits(self.epoch(), limits)
            .map_err(HostError::Ledger)?;
        self.publish_limits(limits);
        Ok(())
    }

    fn publish_limits(&mut self, limits: Limits) {
        put_u64(self.bytes, O_LIMIT_TOTAL, limits.total());
        put_u64(self.bytes, O_LIMIT_RESERVE, limits.execution_reserve());
    }

    fn check(&self, epoch: u64) -> Result<(), HostError> {
        if u32_at(self.bytes, O_STATE) == STATE_FENCED {
            return Err(HostError::Fenced(Fenced::Marked));
        }
        if epoch != self.epoch() {
            return Err(HostError::Ledger(AdmissionError::StaleEpoch));
        }
        Ok(())
    }

    /// Write the pending image of a transition and arm it; the commit
    /// point, the header's sequence, is what publishes it.
    fn prepare(&mut self, at: usize, bytes: u64, class: Class, state: u8) -> Result<(), HostError> {
        let commit = u64_at(self.bytes, O_COMMIT);
        // Fold a pending image an earlier transition published into the
        // committed one, so the area is free; then prepare the new one,
        // its sequence word last.
        let pending_seq = u64_at(self.bytes, at + R_PSEQ);
        if pending_seq != 0 {
            if pending_seq <= commit {
                put_u64(self.bytes, at + R_BYTES, u64_at(self.bytes, at + R_PBYTES));
                self.bytes[at + R_CLASS] = self.bytes[at + R_PCLASS];
                self.bytes[at + R_STATE] = self.bytes[at + R_PSTATE];
                put_u64(self.bytes, at + R_SEQ, pending_seq);
            }
            store_marker(self.store, self.bytes, at + R_PSEQ, 0);
        }
        put_u64(self.bytes, at + R_PBYTES, bytes);
        self.bytes[at + R_PCLASS] = class_code(class);
        self.bytes[at + R_PSTATE] = state;
        store_marker(
            self.store,
            self.bytes,
            at + R_PSEQ,
            commit
                .checked_add(1)
                .ok_or(HostError::Ledger(AdmissionError::IdentifierExhausted))?,
        );
        if self.interrupt.take() == Some(Interrupt::BeforeCommit) {
            // Interrupted before publication: the owner is alive, so the
            // prepared image is rolled back at once.
            store_marker(self.store, self.bytes, at + R_PSEQ, 0);
            return Err(HostError::Interrupted);
        }
        Ok(())
    }

    /// Publish every prepared image.
    fn publish(&mut self) {
        #[cfg(all(test, feature = "host-integration", target_os = "linux"))]
        commit_probe::observe(commit_probe::Edge::Prepared);
        store_marker(
            self.store,
            self.bytes,
            O_COMMIT,
            u64_at(self.bytes, O_COMMIT) + 1,
        );
        #[cfg(all(test, feature = "host-integration", target_os = "linux"))]
        commit_probe::observe(commit_probe::Edge::Published);
    }

    /// Every funded record. A walk: no grant and no release takes one.
    fn funded(&self) -> impl Iterator<Item = &Record> {
        self.by_id.values().inspect(|_| looked_at_a_record())
    }

    fn ids_of(&self, holder: Holder) -> Vec<ReservationId> {
        self.funded()
            .filter(|record| record.holder == holder)
            .map(|record| ReservationId::from(record.id))
            .collect()
    }

    /// Settle a reservation by observation: the record is released and
    /// committed before the ledger follows.
    fn settle(&mut self, holder: Holder, id: ReservationId) {
        let _ = self.release_at_epoch(self.epoch(), holder, id);
    }

    /// Every backend with a reservation still booked.
    #[must_use]
    pub fn booked_backends(&self) -> Vec<BackendGeneration> {
        let mut backends: Vec<BackendGeneration> = self
            .funded()
            .filter_map(|record| match record.holder {
                Holder::Backend(backend) => Some(backend),
                Holder::Owner => None,
            })
            .collect();
        backends.sort();
        backends.dedup();
        backends
    }

    /// Recover a generation's reservations once its exit is confirmed. A
    /// timeout alone is no such observation.
    pub fn confirm_exit(&mut self, backend: BackendGeneration) {
        for id in self.ids_of(Holder::Backend(backend)) {
            self.settle(Holder::Backend(backend), id);
        }
    }

    fn generation_of(&self, holder: Holder) -> BackendGeneration {
        match holder {
            Holder::Owner => self.owner_generation,
            Holder::Backend(backend) => backend,
        }
    }

    /// Retire only grants from an owner generation observed to be gone.
    /// The DSM header can advance while older records remain unresolved.
    pub(crate) fn reconcile_previous_owners(
        &mut self,
        mut probe: impl FnMut(BackendGeneration) -> Liveness,
    ) {
        let mut prior: BTreeSet<_> = self
            .funded()
            .filter(|record| record.holder == Holder::Owner)
            .filter_map(|record| record.generation)
            .filter(|generation| *generation != self.owner_generation)
            .collect();
        prior.retain(|generation| probe(*generation) == Liveness::Gone);
        if prior.is_empty() {
            return;
        }
        let ids: Vec<_> = self
            .by_id
            .iter()
            .filter(|(_, record)| {
                record.holder == Holder::Owner
                    && record
                        .generation
                        .is_some_and(|generation| prior.contains(&generation))
            })
            .map(|(&id, _)| id)
            .collect();
        for id in ids {
            self.settle(Holder::Owner, id);
        }
    }
}

fn initialize(bytes: &mut [u8], epoch: u64, limits: Limits, slots: NonZeroUsize) {
    put_u32(bytes, O_VERSION, VERSION);
    put_u32(bytes, O_HEADER_BYTES, HEADER_FIELD);
    put_u32(bytes, O_RECORD_BYTES, RECORD_FIELD);
    // The low 32 bits: `attach_with` reads the field back against the whole
    // count and refuses a table whose count does not fit it.
    let [s0, s1, s2, s3, ..] = slots.get().to_le_bytes();
    put_u32(bytes, O_SLOTS, u32::from_le_bytes([s0, s1, s2, s3]));
    put_u32(bytes, O_STATE, STATE_CLEAN);
    put_u64(bytes, O_EPOCH, epoch);
    put_u64(bytes, O_NEXT_ID, 0);
    put_u64(bytes, O_COMMIT, 0);
    put_u64(bytes, O_LIMIT_TOTAL, limits.total());
    put_u64(bytes, O_LIMIT_RESERVE, limits.execution_reserve());
    write_owner(bytes);
    bytes[..4].copy_from_slice(&MAGIC);
}

fn write_owner(bytes: &mut [u8]) {
    put_u32(bytes, O_OWNER_PID, std::process::id());
    put_i64(bytes, O_OWNER_STARTED, own_start_ticks());
}

/// This process's start time in the unit `probe_generation` compares.
fn own_start_ticks() -> i64 {
    start_ticks(std::process::id()).unwrap_or(0)
}

/// A process's start time from `/proc/<pid>/stat`, when it can be read:
/// the unit every generation is written in.
pub(crate) fn start_ticks(pid: u32) -> Option<i64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let fields = stat.get(stat.rfind(')')? + 2..)?;
    fields.split_whitespace().nth(19)?.parse().ok()
}

/// The host's observation of a generation: no such process, or a process
/// that started at another time, is gone; a failed read is unknown.
#[cfg(target_os = "linux")]
#[must_use]
pub fn probe_generation(generation: BackendGeneration) -> Liveness {
    match std::fs::read_to_string(format!("/proc/{}/stat", generation.pid.get())) {
        Ok(stat) => {
            let started = stat
                .rfind(')')
                .and_then(|close| stat.get(close + 2..))
                .and_then(|fields| fields.split_whitespace().nth(19))
                .and_then(|field| field.parse::<i64>().ok());
            match started {
                Some(started) if started == generation.started_at => Liveness::Alive,
                Some(_) => Liveness::Gone,
                None => Liveness::Unknown,
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Liveness::Gone,
        Err(_) => Liveness::Unknown,
    }
}

#[cfg(not(target_os = "linux"))]
#[must_use]
pub fn probe_generation(generation: BackendGeneration) -> Liveness {
    let _ = generation;
    Liveness::Unknown
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;
