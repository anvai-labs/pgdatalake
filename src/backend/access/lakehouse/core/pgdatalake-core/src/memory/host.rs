//! The host side of admission: an authoritative table in shared memory that
//! outlives an owner, the commit point that makes a grant or a release
//! durable across an owner change, and the adapter that binds the merged
//! ledger to it. The ledger accounts; this module publishes and restores.
//!
//! The table is a 128-byte header followed by `slots` 64-byte records, all
//! little-endian. A transition is written to its record with the next commit
//! sequence and is committed when the header's sequence advances. A record
//! ahead of the header was interrupted: a grant that never committed is not
//! a grant, and a release that never committed leaves its grant booked for
//! the backend's retry. An owner that cannot read the table fences it: no
//! new admission on top of a book it cannot trust.
//!
//! Ordinary reservations leave the last record free: it belongs to the
//! drain and release paths, which must never need fresh credit to make
//! progress. A successor owner restores the book, adopts a newer epoch and
//! freezes new grants until each booked backend presents itself or its
//! exact generation is confirmed gone; an unreadable generation is unknown
//! and never reclaims credit. The previous owner's own credit settles only
//! once its generation is confirmed gone.

use super::admission::{
    AdmissionError, AdmissionLedger, BackendGeneration, Class, Debt, Holder, Limits,
    ReconciledReservation, ReservationId, Usage,
};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

pub const HEADER_BYTES: usize = 128;
pub const RECORD_BYTES: usize = 64;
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
// Record offsets.
const R_ID: usize = 0;
const R_BYTES: usize = 8;
const R_SEQ: usize = 16;
const R_STARTED: usize = 24;
const R_PID: usize = 32;
const R_KEY: usize = 36;
const R_HOLDER: usize = 40;
const R_CLASS: usize = 41;
const R_STATE: usize = 42;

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

#[derive(Clone, Copy)]
struct Record {
    id: u64,
    bytes: u64,
    seq: u64,
    pid: u32,
    started: i64,
    key: u32,
    holder: Holder,
    class: Class,
    state: u8,
}

impl Record {
    /// None when the bytes are not a record this version wrote.
    fn read(bytes: &[u8], at: usize) -> Option<Self> {
        if bytes[at + R_HOLDER..=at + R_STATE]
            .iter()
            .all(|&byte| byte == 0)
            && u64_at(bytes, at + R_ID) == 0
        {
            return Some(Self::EMPTY);
        }
        let holder = match bytes[at + R_HOLDER] {
            HOLDER_OWNER => Holder::Owner,
            HOLDER_BACKEND => Holder::Backend(BackendGeneration {
                pid: NonZeroU32::new(u32_at(bytes, at + R_PID))?,
                started_at: i64_at(bytes, at + R_STARTED),
            }),
            _ => return None,
        };
        let class = match bytes[at + R_CLASS] {
            CLASS_RETENTION => Class::Retention,
            CLASS_EXECUTION => Class::Execution,
            _ => return None,
        };
        let state = bytes[at + R_STATE];
        if !matches!(state, STATE_FUNDED | STATE_RELEASED) {
            return None;
        }
        Some(Self {
            id: u64_at(bytes, at + R_ID),
            bytes: u64_at(bytes, at + R_BYTES),
            seq: u64_at(bytes, at + R_SEQ),
            pid: u32_at(bytes, at + R_PID),
            started: i64_at(bytes, at + R_STARTED),
            key: u32_at(bytes, at + R_KEY),
            holder,
            class,
            state,
        })
    }

    const EMPTY: Self = Self {
        id: 0,
        bytes: 0,
        seq: 0,
        pid: 0,
        started: 0,
        key: 0,
        holder: Holder::Owner,
        class: Class::Retention,
        state: STATE_EMPTY,
    };

    fn committed(self, commit: u64) -> bool {
        self.seq <= commit
    }

    /// What a restore makes of the record: a booked grant, nothing, or an
    /// unreadable book.
    fn restored(
        self,
        commit: u64,
        next_id: u64,
    ) -> Result<Option<(ReservationId, Holder, Class, NonZeroU64)>, Fenced> {
        match (self.state, self.committed(commit)) {
            // Empty, a grant that never committed (not a grant), or a
            // release that did.
            (STATE_EMPTY, _) | (STATE_FUNDED, false) | (STATE_RELEASED, true) => Ok(None),
            // A release that never committed leaves its grant booked.
            (STATE_RELEASED, false) | (STATE_FUNDED, true) => {
                let bytes = NonZeroU64::new(self.bytes);
                match (self.id < next_id, bytes) {
                    (true, Some(bytes)) => Ok(Some((
                        ReservationId::from(self.id),
                        self.holder,
                        self.class,
                        bytes,
                    ))),
                    _ => Err(Fenced::Records("identifier or bytes")),
                }
            }
            _ => Err(Fenced::Records("state")),
        }
    }

    fn write(self, bytes: &mut [u8], at: usize) {
        put_u64(bytes, at + R_ID, self.id);
        put_u64(bytes, at + R_BYTES, self.bytes);
        put_u64(bytes, at + R_SEQ, self.seq);
        put_i64(bytes, at + R_STARTED, self.started);
        put_u32(bytes, at + R_PID, self.pid);
        put_u32(bytes, at + R_KEY, self.key);
        bytes[at + R_HOLDER] = match self.holder {
            Holder::Owner => HOLDER_OWNER,
            Holder::Backend(_) => HOLDER_BACKEND,
        };
        bytes[at + R_CLASS] = match self.class {
            Class::Retention => CLASS_RETENTION,
            Class::Execution => CLASS_EXECUTION,
        };
        bytes[at + R_STATE] = self.state;
    }
}

/// One owner's view of the table: the merged ledger for the accounting and
/// the records that make it durable.
pub struct Host<'a> {
    bytes: &'a mut [u8],
    slots: NonZeroUsize,
    ledger: AdmissionLedger,
    confirmed: Vec<ReconciledReservation>,
    interrupt: Option<Interrupt>,
    refused: u64,
}

impl Host<'_> {
    /// The records the table holds.
    #[must_use]
    pub const fn slots(&self) -> usize {
        self.slots.get()
    }

    /// The table and the ledger as one document, for the status operation.
    #[must_use]
    pub fn document(&self) -> serde_json::Value {
        let usage = self.usage();
        let debt = self.debt();
        let mut holders: Vec<serde_json::Value> = Vec::new();
        for record in self.committed_records() {
            if record.state != STATE_FUNDED {
                continue;
            }
            let entry = match record.holder {
                Holder::Owner => serde_json::json!({"holder": "owner"}),
                Holder::Backend(backend) => serde_json::json!({
                    "pid": backend.pid.get(),
                    "started_at": backend.started_at,
                }),
            };
            match holders
                .iter_mut()
                .find(|holder| holder["pid"] == entry["pid"] && holder["holder"] == entry["holder"])
            {
                Some(holder) => {
                    holder["reservations"] = serde_json::json!(holder["reservations"].as_u64().unwrap_or(0) + 1);
                    holder["bytes"] = serde_json::json!(holder["bytes"].as_u64().unwrap_or(0) + record.bytes);
                }
                None => holders.push(serde_json::json!({
                    "pid": entry["pid"], "holder": entry["holder"], "started_at": entry["started_at"],
                    "reservations": 1, "bytes": record.bytes,
                })),
            }
        }
        serde_json::json!({
            "epoch": self.epoch(),
            "recovering": self.recovering(),
            "records": self.records(),
            "slots": self.slots(),
            "retention_bytes": usage.retention,
            "execution_bytes": usage.execution,
            "total_bytes": u64_at(self.bytes, O_LIMIT_TOTAL),
            "execution_reserve_bytes": u64_at(self.bytes, O_LIMIT_RESERVE),
            "debt_bytes": debt.total,
            "retention_debt_bytes": debt.retention,
            "drain_free": self.drain_free(),
            "refused": self.refused,
            "holders": holders,
        })
    }

    fn count_refused(&mut self, error: HostError) -> HostError {
        self.refused += 1;
        error
    }
}

impl<'a> Host<'a> {
    /// Attach to the table with the host's own liveness probe.
    ///
    /// # Errors
    /// The table is unreadable, already fenced, or held by a newer epoch.
    pub fn attach(
        bytes: &'a mut [u8],
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
    ) -> Result<Self, Fenced> {
        Self::attach_with(bytes, epoch, limits, slots, probe_generation)
    }

    /// Attach with an explicit liveness probe.
    ///
    /// # Errors
    /// The table is unreadable, already fenced, or held by a newer epoch.
    pub fn attach_with(
        bytes: &'a mut [u8],
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
        mut probe: impl FnMut(BackendGeneration) -> Liveness,
    ) -> Result<Self, Fenced> {
        if bytes.len() != table_bytes(slots.get()).ok_or(Fenced::Layout)? {
            return Err(Fenced::Layout);
        }
        if bytes[..4].iter().all(|&byte| byte == 0) {
            initialize(bytes, epoch, limits, slots);
        }
        if bytes[..4] != MAGIC
            || u32_at(bytes, O_HEADER_BYTES) as usize != HEADER_BYTES
            || u32_at(bytes, O_RECORD_BYTES) as usize != RECORD_BYTES
            || u32_at(bytes, O_SLOTS) as usize != slots.get()
        {
            return Err(refused(bytes, Fenced::Layout));
        }
        let found = u32_at(bytes, O_VERSION);
        if found != VERSION {
            return Err(refused(bytes, Fenced::Version { found }));
        }
        if u32_at(bytes, O_STATE) == STATE_FENCED {
            return Err(Fenced::Marked);
        }
        let table_epoch = u64_at(bytes, O_EPOCH);
        if epoch < table_epoch {
            return Err(Fenced::StaleEpoch);
        }
        let commit = u64_at(bytes, O_COMMIT);
        let next_id = u64_at(bytes, O_NEXT_ID);
        let records: Vec<Record> = (0..slots.get())
            .map(|index| record_offset(slots.get(), index).unwrap())
            .map(|at| Record::read(bytes, at))
            .collect::<Option<_>>()
            .ok_or_else(|| refused(bytes, Fenced::Records("record")))?;
        let booked: Vec<_> = records
            .iter()
            .map(|record| record.restored(commit, next_id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|reason| refused(bytes, reason))?
            .into_iter()
            .flatten()
            .collect();
        let ledger = AdmissionLedger::restore(table_epoch, limits, slots, next_id, booked)
            .map_err(|_| refused(bytes, Fenced::Records("book")))?;
        let mut host = Self {
            bytes,
            slots,
            ledger,
            confirmed: Vec::new(),
            interrupt: None,
            refused: 0,
        };
        if epoch == table_epoch {
            return Ok(host);
        }
        // A successor: adopt the epoch, freeze grants, and settle what an
        // observation alone can settle.
        host.ledger
            .begin_recovery(epoch)
            .map_err(|_| refused(host.bytes, Fenced::Records("epoch")))?;
        put_u64(host.bytes, O_EPOCH, epoch);
        put_u32(host.bytes, O_STATE, STATE_RECOVERING);
        let own = BackendGeneration {
            pid: NonZeroU32::new(std::process::id()).unwrap(),
            started_at: own_start_ticks(),
        };
        if let Some(owner) = NonZeroU32::new(u32_at(host.bytes, O_OWNER_PID))
            .map(|pid| BackendGeneration {
                pid,
                started_at: i64_at(host.bytes, O_OWNER_STARTED),
            })
            // A process is not its own successor: its own generation is left
            // alone, as a successor leaves a live previous owner's.
            .filter(|owner| *owner != own)
        {
            match probe(owner) {
                Liveness::Gone => {
                    for id in host.ids_of(Holder::Owner) {
                        host.settle(Holder::Owner, id);
                    }
                }
                Liveness::Alive => return Err(refused(host.bytes, Fenced::OwnerAlive)),
                Liveness::Unknown => {}
            }
        }
        let backends: Vec<BackendGeneration> = records
            .iter()
            .filter(|record| record.state == STATE_FUNDED && record.committed(commit))
            .filter_map(|record| match record.holder {
                Holder::Backend(backend) => Some(backend),
                Holder::Owner => None,
            })
            .collect();
        for backend in backends {
            if probe(backend) == Liveness::Gone {
                host.confirm_exit(backend);
            }
        }
        // With no backend left to present itself, grants resume at once.
        if host.ledger.finish_recovery(epoch, &[]).is_ok() {
            put_u32(host.bytes, O_STATE, STATE_CLEAN);
        }
        write_owner(host.bytes);
        Ok(host)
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

    /// Records booked now.
    #[must_use]
    pub fn records(&self) -> usize {
        self.ledger.records()
    }

    /// Whether new grants wait for reconciliation.
    #[must_use]
    pub fn recovering(&self) -> bool {
        self.ledger.recovering()
    }

    /// Whether the last record is free for the drain.
    #[must_use]
    pub fn drain_free(&self) -> bool {
        self.ledger.records() < self.slots.get()
    }

    /// A booked reservation, as the table holds it.
    #[must_use]
    pub fn reservation(&self, id: ReservationId) -> Option<(Holder, Class, u64)> {
        self.committed_records()
            .into_iter()
            .find(|record| record.state == STATE_FUNDED && record.id == id.get())
            .map(|record| (record.holder, record.class, record.bytes))
    }

    /// Place a fault before the next transition's commit.
    pub fn inject(&mut self, interrupt: Interrupt) {
        self.interrupt = Some(interrupt);
    }

    /// Fund an allocation before the holder spends it. `key` identifies the
    /// request for its holder: a retry after a lost reply returns the first
    /// reservation and books nothing twice.
    ///
    /// # Errors
    /// A stale epoch, a fenced table, the ledger's refusal, or the fault.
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
    /// A stale epoch, a fenced table, the ledger's refusal, or the fault.
    pub fn reserve_at_epoch(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        if let Err(error) = self.check(epoch) {
            return Err(self.count_refused(error));
        }
        if let Some(id) = self.by_key(holder, key) {
            return Ok(id);
        }
        // Ordinary reservations leave the last record to the drain.
        if self.ledger.records() >= self.slots.get() - 1 {
            return Err(self.count_refused(HostError::Ledger(AdmissionError::LedgerFull)));
        }
        self.book(holder, class, bytes, key)
            .map_err(|error| self.count_refused(error))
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
        if let Err(error) = self.check(self.epoch()) {
            return Err(self.count_refused(error));
        }
        if !self.drain_free() {
            return Err(self.count_refused(HostError::Ledger(AdmissionError::LedgerFull)));
        }
        self.book(holder, Class::Execution, bytes, DRAIN_KEY)
            .map_err(|error| self.count_refused(error))
    }

    fn book(
        &mut self,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, HostError> {
        let epoch = self.epoch();
        let id = self
            .ledger
            .reserve(epoch, holder, class, bytes)
            .map_err(HostError::Ledger)?;
        let commit = u64_at(self.bytes, O_COMMIT);
        let slot = (0..self.slots.get())
            .map(|index| record_offset(self.slots.get(), index).unwrap())
            .position(|at| {
                Record::read(self.bytes, at).is_some_and(|record| {
                    record.state == STATE_EMPTY
                        || record.state == STATE_RELEASED
                        || (record.state == STATE_FUNDED && !record.committed(commit))
                })
            })
            .expect("a free record follows from the record limits");
        let (pid, started) = generation_of(holder);
        // The identifier sequence advances with the write: an interrupted
        // grant's identifier is never issued again.
        put_u64(self.bytes, O_NEXT_ID, id.get() + 1);
        Record {
            id: id.get(),
            bytes: bytes.get(),
            seq: commit + 1,
            pid,
            started,
            key,
            holder,
            class,
            state: STATE_FUNDED,
        }
        .write(self.bytes, record_offset(self.slots.get(), slot).unwrap());
        if self.interrupt.take() == Some(Interrupt::BeforeCommit) {
            self.ledger
                .acknowledge_release(epoch, holder, id)
                .map_err(HostError::Ledger)?;
            return Err(HostError::Interrupted);
        }
        self.commit();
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
    pub fn release_at_epoch(
        &mut self,
        epoch: u64,
        holder: Holder,
        id: ReservationId,
    ) -> Result<bool, HostError> {
        self.check(epoch)?;
        let commit = u64_at(self.bytes, O_COMMIT);
        let Some(slot) = self.slot_of(id) else {
            return Ok(false);
        };
        let at = record_offset(self.slots.get(), slot).unwrap();
        let record =
            Record::read(self.bytes, at).ok_or(HostError::Ledger(AdmissionError::Inconsistent))?;
        if record.state == STATE_RELEASED && record.committed(commit) {
            return Ok(false);
        }
        if record.holder != holder {
            return Err(HostError::Ledger(AdmissionError::WrongHolder));
        }
        self.transition(slot, STATE_RELEASED);
        if self.interrupt.take() == Some(Interrupt::BeforeCommit) {
            return Err(HostError::Interrupted);
        }
        self.commit();
        self.ledger
            .acknowledge_release(epoch, holder, id)
            .map_err(HostError::Ledger)
    }

    /// A backend presented itself under its authenticated generation: its
    /// booked reservations are reconciled. Grants resume once every booked
    /// backend has done so or been confirmed gone.
    pub fn registered(&mut self, backend: BackendGeneration) {
        if !self.ledger.recovering() {
            return;
        }
        for id in self.ids_of(Holder::Backend(backend)) {
            self.confirmed.push(ReconciledReservation { backend, id });
        }
        if self
            .ledger
            .finish_recovery(self.epoch(), &self.confirmed)
            .is_ok()
        {
            put_u32(self.bytes, O_STATE, STATE_CLEAN);
        }
    }

    /// Apply new limits as a live target: existing credit stays booked and
    /// any debt shows until it drains.
    ///
    /// # Errors
    /// A stale epoch.
    pub fn set_limits(&mut self, limits: Limits) -> Result<(), HostError> {
        self.ledger
            .set_limits(self.epoch(), limits)
            .map_err(HostError::Ledger)?;
        put_u64(self.bytes, O_LIMIT_TOTAL, limits.total());
        put_u64(self.bytes, O_LIMIT_RESERVE, limits.execution_reserve());
        Ok(())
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

    fn commit(&mut self) {
        put_u64(self.bytes, O_COMMIT, u64_at(self.bytes, O_COMMIT) + 1);
    }

    /// Write a record's new state with the next commit sequence, before
    /// the commit itself.
    fn transition(&mut self, slot: usize, state: u8) {
        let at = record_offset(self.slots.get(), slot).unwrap();
        let mut record = Record::read(self.bytes, at).unwrap();
        record.state = state;
        record.seq = u64_at(self.bytes, O_COMMIT) + 1;
        record.write(self.bytes, at);
    }

    /// The records the header has committed.
    fn committed_records(&self) -> Vec<Record> {
        let commit = u64_at(self.bytes, O_COMMIT);
        (0..self.slots.get())
            .filter_map(|index| record_offset(self.slots.get(), index))
            .filter_map(|at| Record::read(self.bytes, at))
            .filter(|record| record.committed(commit))
            .collect()
    }

    fn by_key(&self, holder: Holder, key: u32) -> Option<ReservationId> {
        self.committed_records()
            .into_iter()
            .find(|record| {
                record.state == STATE_FUNDED && record.holder == holder && record.key == key
            })
            .map(|record| ReservationId::from(record.id))
    }

    /// The record holding `id`, booked or released.
    fn slot_of(&self, id: ReservationId) -> Option<usize> {
        (0..self.slots.get()).find(|&index| {
            record_offset(self.slots.get(), index)
                .and_then(|at| Record::read(self.bytes, at))
                .is_some_and(|record| record.id == id.get() && record.state != STATE_EMPTY)
        })
    }

    fn ids_of(&self, holder: Holder) -> Vec<ReservationId> {
        self.committed_records()
            .into_iter()
            .filter(|record| record.state == STATE_FUNDED && record.holder == holder)
            .map(|record| ReservationId::from(record.id))
            .collect()
    }

    /// Settle a reservation by observation: the record is released and
    /// committed before the ledger follows.
    fn settle(&mut self, holder: Holder, id: ReservationId) {
        if let Some(slot) = self.slot_of(id) {
            self.transition(slot, STATE_RELEASED);
            self.commit();
            let _ = self.ledger.acknowledge_release(self.epoch(), holder, id);
        }
    }

    /// Every backend with a reservation still booked.
    #[must_use]
    pub fn booked_backends(&self) -> Vec<BackendGeneration> {
        let mut backends: Vec<BackendGeneration> = self
            .ids_booked()
            .into_iter()
            .filter_map(|holder| match holder {
                Holder::Backend(backend) => Some(backend),
                Holder::Owner => None,
            })
            .collect();
        backends.sort();
        backends.dedup();
        backends
    }

    fn ids_booked(&self) -> Vec<Holder> {
        self.committed_records()
            .into_iter()
            .filter(|record| record.state == STATE_FUNDED)
            .map(|record| record.holder)
            .collect()
    }

    /// Recover a generation's reservations once its exit is confirmed. A
    /// timeout alone is no such observation.
    pub fn confirm_exit(&mut self, backend: BackendGeneration) {
        for id in self.ids_of(Holder::Backend(backend)) {
            self.settle(Holder::Backend(backend), id);
        }
    }
}

fn generation_of(holder: Holder) -> (u32, i64) {
    match holder {
        Holder::Owner => (std::process::id(), own_start_ticks()),
        Holder::Backend(backend) => (backend.pid.get(), backend.started_at),
    }
}

fn initialize(bytes: &mut [u8], epoch: u64, limits: Limits, slots: NonZeroUsize) {
    bytes[..4].copy_from_slice(&MAGIC);
    put_u32(bytes, O_VERSION, VERSION);
    put_u32(bytes, O_HEADER_BYTES, HEADER_BYTES as u32);
    put_u32(bytes, O_RECORD_BYTES, RECORD_BYTES as u32);
    put_u32(bytes, O_SLOTS, slots.get() as u32);
    put_u32(bytes, O_STATE, STATE_CLEAN);
    put_u64(bytes, O_EPOCH, epoch);
    put_u64(bytes, O_NEXT_ID, 0);
    put_u64(bytes, O_COMMIT, 0);
    put_u64(bytes, O_LIMIT_TOTAL, limits.total());
    put_u64(bytes, O_LIMIT_RESERVE, limits.execution_reserve());
    write_owner(bytes);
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
/// that started at another time, is gone; a read that failed is unknown.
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
