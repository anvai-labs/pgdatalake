//! Automatic, host-owned Parquet range reuse (spec 21 §6.5).
//! The pool owns immutable bytes. Only a live, admitted handle owns a pin.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[cfg(feature = "host-integration")]
use super::data_age::{self, DataAge};
use super::{identity, store};
use crate::memory::read::{BufferPermit, ReadBudget};
use crate::storage::{ObjectMetadata, S3Options, StorageError, StorageIo};

#[path = "instance.rs"]
#[cfg(feature = "host-integration")]
pub(crate) mod instance;
/// Mounted cold ranges for the instance owner (module 21a, 2026-12-15).
#[path = "segments.rs"]
#[cfg(feature = "host-integration")]
pub(crate) mod segments;
#[path = "spill.rs"]
mod spill;
#[cfg(feature = "host-integration")]
pub(crate) use instance::{current_client, Client};
#[cfg(feature = "host-integration")]
pub(crate) fn instance_enabled() -> bool {
    current_client().is_some_and(|c| c.available())
}

#[path = "flights.rs"]
mod flights;
#[path = "owner.rs"]
mod owner;
pub use owner::ReaderCache;
#[path = "validation_age.rs"]
mod validation_age;
#[path = "validation_lease.rs"]
mod validation_lease;
pub use validation_lease::{
    ValidationGrant, ValidationMaxAge, PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS,
};
#[path = "wait_meter.rs"]
mod wait_meter;
pub use validation_age::{ValidationAgeShadow, ValidationAgeStats};
#[cfg(feature = "host-integration")]
thread_local! {
    static SHADOW: std::cell::RefCell<Option<ValidationAgeShadow>> = const { std::cell::RefCell::new(None) };
}
#[cfg(feature = "host-integration")]
pub(crate) fn set_shadow(observer: Option<ValidationAgeShadow>) {
    SHADOW.set(observer);
}
#[cfg(feature = "host-integration")]
pub(crate) fn shadow_stats() -> Option<ValidationAgeStats> {
    SHADOW.with_borrow(|observer| observer.as_ref().map(ValidationAgeShadow::stats))
}
#[cfg(feature = "host-integration")]
pub(crate) fn shadow_selected() -> Option<(u64, u64)> {
    SHADOW.with_borrow(|observer| observer.as_ref().map(ValidationAgeShadow::selected_stats))
}
pub use wait_meter::{RangeWaitMeter, RangeWaitStats};

/// Body access proof for a retained Parquet range or published inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ValidationProbe {
    /// Minimal signed conditional range, including on short objects.
    #[default]
    OneByte,
    /// Opt in for transports where a very short response stalls. Transfer
    /// 2 KiB only if doing so still requests strictly less than the object.
    Prefix2KiB,
}

impl ValidationProbe {
    /// Map the optional host setting to the same bounded policy in every adapter.
    #[must_use]
    pub const fn from_prefix(enabled: bool) -> Self {
        if enabled {
            Self::Prefix2KiB
        } else {
            Self::OneByte
        }
    }

    pub(super) fn bytes(self, len: u64) -> u64 {
        match self {
            Self::Prefix2KiB if len > 2048 => 2048,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    Memory,
    Disk,
}

type Cold = Arc<Mutex<spill::Disk>>;

fn cold(store: &Cold) -> std::sync::MutexGuard<'_, spill::Disk> {
    store
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(feature = "host-integration")]
pub(crate) fn set_disk_capacity(bytes: u64) {
    STORE.with(|pool| {
        let disk = locked(pool).disk.clone();
        cold(&disk).resize(bytes);
    });
}

pub(super) type Id = [u8; 32];
type Pool = Arc<Mutex<Index>>;
type Reply = (Vec<u8>, ObjectMetadata);

fn locked(pool: &Pool) -> std::sync::MutexGuard<'_, Index> {
    pool.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(feature = "host-integration")]
thread_local! {
    static STORE: Pool = Pool::default();
}

/// Run `action` on this thread's private pool, for its own tests.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn with_test_pool(action: impl FnOnce(&mut Index)) {
    STORE.with(|pool| action(&mut locked(pool)));
}

/// Tracked memory of this thread's private range cache (memory plan M0).
#[cfg(feature = "host-integration")]
#[must_use]
pub(crate) fn private_memory_stats() -> crate::memory::MemoryStats {
    STORE.with(|pool| {
        let index = locked(pool);
        crate::memory::MemoryStats {
            charged: index.used,
            entries: index.files.len(),
            served: index.served,
            served_disk: index.served_disk,
            evicted: index.retired_bytes,
            released: index.released_bytes,
            rejected: index.rejected_bytes,
            pending: index.pending_spill,
            ..Default::default()
        }
    })
}

#[cfg(not(feature = "host-integration"))]
#[must_use]
pub(crate) fn private_memory_stats() -> crate::memory::MemoryStats {
    crate::memory::MemoryStats::default()
}

/// Budget and charged bytes of this thread's private spool.
#[cfg(feature = "host-integration")]
#[must_use]
pub(crate) fn spool_usage() -> (u64, u64) {
    STORE.with(|pool| {
        let index = locked(pool);
        let usage = cold(&index.disk).usage();
        usage
    })
}

#[cfg(not(feature = "host-integration"))]
#[must_use]
pub(crate) fn spool_usage() -> (u64, u64) {
    (0, 0)
}

#[cfg(feature = "host-integration")]
pub(crate) fn set_validation_probe(probe: ValidationProbe) {
    STORE.with(|pool| locked(pool).probe = probe);
}

#[cfg(feature = "host-integration")]
pub(crate) fn set_capacity(bytes: u64) {
    STORE.with(|pool| {
        let mut index = locked(pool);
        index.capacity = bytes;
        if bytes == 0 {
            cold(&index.disk).clear();
            index.disqualified = false;
            forget_all(&mut index);
        } else {
            index.trim(0, TrimReason::CapacityChange);
            index.evicted.clear();
        }
    });
    released();
}

#[cfg(feature = "host-integration")]
pub(crate) fn clear() {
    STORE.with(|pool| {
        let mut index = locked(pool);
        cold(&index.disk).clear();
        forget_all(&mut index);
    });
    released();
}

/// Every file gone at once: their credit joins the release pass.
fn forget_all(index: &mut Index) {
    index.reservations.extend(
        index
            .files
            .values()
            .flat_map(|file| file.reservations.iter().copied()),
    );
    index.files.clear();
    index.order.clear();
    index.released_bytes += index.used;
    index.used = 0;
}

/// Return the credit of files that died, outside the pool's lock.
#[cfg(feature = "host-integration")]
fn released() {
    let dead = STORE.with(|pool| std::mem::take(&mut locked(pool).reservations));
    owner::credit_back(dead);
}

// A conservative per-file and per-range charge for B-tree nodes, keys,
// allocation overhead and the bounded tag. No duplicate overlapping fills.
const OVERHEAD: u64 = 1024;

struct File {
    tag: Arc<str>,
    len: u64,
    tick: u64,
    cost: u64,
    blocks: BTreeMap<u64, Box<[u8]>>,
    /// Reservations that funded this file under the tracked budget (memory
    /// plan M1), one per inserted range; released when the file is gone.
    reservations: Vec<u64>,
}

impl File {
    /// Merge only in the caller's output. Never invent bytes across a hole.
    fn covered(&self, cursor: u64, end: u64) -> Option<Vec<u8>> {
        let mut output = Vec::new();
        self.append_covered(cursor, end, &mut output)?;
        Some(output)
    }

    fn append_covered(&self, mut cursor: u64, end: u64, output: &mut Vec<u8>) -> Option<()> {
        if cursor == end {
            return Some(());
        }
        let (&first, _) = self.blocks.range(..=cursor).next_back()?;
        output.reserve_exact(usize::try_from(end.checked_sub(cursor)?).ok()?);
        for (&offset, block) in self.blocks.range(first..end) {
            let from = usize::try_from(cursor.checked_sub(offset)?).ok()?;
            let stop = block.len().min(usize::try_from(end - offset).ok()?);
            output.extend_from_slice(block.get(from..stop)?);
            cursor = offset + stop as u64;
            if cursor == end {
                return Some(());
            }
        }
        None
    }
}

/// Disjoint extents missing from an already verified provider response.
fn uncovered<T>(
    blocks: &BTreeMap<u64, T>,
    cursor: u64,
    end: u64,
    length: impl Fn(&T) -> usize,
) -> Vec<std::ops::Range<u64>> {
    gaps(blocks, cursor, end, length).collect()
}

// The sentinel yields a trailing hole. A reader can stop at the first
// hole, or the second when deciding whether one conditional GET suffices.
fn gaps<T, F: Fn(&T) -> usize>(
    blocks: &BTreeMap<u64, T>,
    mut cursor: u64,
    end: u64,
    length: F,
) -> impl Iterator<Item = std::ops::Range<u64>> + use<'_, T, F> {
    let first = blocks
        .range(..=cursor)
        .next_back()
        .map_or(cursor, |(&k, _)| k);
    blocks
        .range(first..end)
        .map(move |(&offset, block)| (offset, length(block) as u64))
        .chain(std::iter::once((end, 0)))
        .filter_map(move |(offset, size)| {
            let gap = (cursor < offset).then_some(cursor..offset);
            cursor = cursor.max(offset + size);
            gap
        })
}

#[derive(Clone, Copy)]
struct RetentionReservation {
    id: u64,
    bytes: u64,
}

#[derive(Default)]
pub(crate) struct Index {
    flights: Option<flights::Flights>,
    probe: ValidationProbe,
    disk: Cold,
    evicted: Vec<(Id, File)>,
    pending_spill: u64,
    // Tracked memory (memory plan M0): cumulative since start.
    retired_bytes: u64,
    released_bytes: u64,
    served: u64,
    served_disk: u64,
    rejected_bytes: u64,
    capacity: u64,
    disqualified: bool,
    order: BTreeSet<(u64, Id)>,
    used: u64,
    tick: u64,
    files: BTreeMap<Id, File>,
    /// Credit of files that died outright, for the next release pass.
    reservations: Vec<u64>,
}

#[derive(Clone, Copy)]
enum TrimReason {
    Admission,
    #[cfg(feature = "host-integration")]
    CapacityChange,
}

/// A complete provider response with checked bounds. This borrows the
/// caller's payload only for the synchronous plan or publication.
struct Fill<'a> {
    id: Id,
    len: u64,
    tag: &'a Arc<str>,
    offset: u64,
    end: u64,
    data: &'a [u8],
}

impl<'a> Fill<'a> {
    fn new(id: Id, len: u64, tag: &'a Arc<str>, offset: u64, data: &'a [u8]) -> Option<Self> {
        let end = offset.checked_add(data.len() as u64)?;
        (offset < end && end <= len).then_some(Self {
            id,
            len,
            tag,
            offset,
            end,
            data,
        })
    }

    fn whole_charge(&self) -> u64 {
        2 * OVERHEAD + self.data.len() as u64
    }
}

enum Skip {
    /// No new coverage, a conflicting file, or an unrepresentable charge.
    Unchanged,
    /// Preserve the rejected-byte counter for disabled or oversize fills.
    Rejected(u64),
}

impl Index {
    fn discard(&mut self, id: &Id) -> bool {
        if let Some(file) = self.files.remove(id) {
            self.used -= file.cost;
            self.released_bytes += file.cost;
            self.order.remove(&(file.tick, *id));
            self.reservations.extend(file.reservations);
            true
        } else {
            false
        }
    }

    fn trim(&mut self, extra: u64, reason: TrimReason) {
        while self
            .used
            .checked_add(extra)
            .is_none_or(|needed| needed > self.capacity)
        {
            let Some(&(_, id)) = self.order.first() else {
                break;
            };
            if let Some(file) = self.files.remove(&id) {
                self.order.remove(&(file.tick, id));
                self.used -= file.cost;
                match reason {
                    TrimReason::Admission => {
                        self.retired_bytes += file.cost;
                        // Retired, not gone: its credit stays until the spill.
                        self.evicted.push((id, file));
                    }
                    #[cfg(feature = "host-integration")]
                    TrimReason::CapacityChange => {
                        self.released_bytes += file.cost;
                        self.reservations.extend(file.reservations);
                    }
                }
            }
        }
    }

    fn lookup(&mut self, id: &Id, tag: &str, start: u64, size: u64) -> Option<Vec<u8>> {
        self.serve(id, tag, |file| {
            let data = file.covered(start, start.checked_add(size)?)?;
            Some((data, size))
        })
    }

    // Account full and partial hits under the same lookup and lock.
    fn serve<T>(
        &mut self,
        id: &Id,
        tag: &str,
        read: impl FnOnce(&File) -> Option<(T, u64)>,
    ) -> Option<T> {
        let file = self.files.get_mut(id)?;
        if &*file.tag != tag {
            return None;
        }
        let (answer, bytes) = read(file)?;
        self.served += bytes;
        self.tick += 1;
        self.order.remove(&(file.tick, *id));
        file.tick = self.tick;
        self.order.insert((file.tick, *id));
        Some(answer)
    }

    /// Price one publication under the current lock. A funding request
    /// only counts gaps. Commit repeats the walk after any intervening
    /// publication or spill and collects exactly the extents it priced.
    fn plan(
        &self,
        fill: &Fill<'_>,
        mut record: impl FnMut(std::ops::Range<u64>),
    ) -> Result<u64, Skip> {
        if self.disqualified || fill.whole_charge() > self.capacity {
            return Err(Skip::Rejected(OVERHEAD + fill.data.len() as u64));
        }
        let Some(kept) = self.files.get(&fill.id) else {
            record(fill.offset..fill.end);
            return Ok(fill.whole_charge());
        };
        if kept.tag != *fill.tag || kept.len != fill.len {
            return Err(Skip::Unchanged);
        }
        let mut charge = 0_u64;
        for gap in gaps(&kept.blocks, fill.offset, fill.end, |block| block.len()) {
            let bytes = gap.end - gap.start;
            charge = charge
                .checked_add(OVERHEAD + bytes)
                .ok_or(Skip::Unchanged)?;
            record(gap);
        }
        (charge > 0).then_some(charge).ok_or(Skip::Unchanged)
    }

    /// Retain a range funded by `reservation`. Every final refusal returns
    /// the reservation with the dead credit; a spill pending in this pool
    /// carries it to the caller's retry.
    fn insert(&mut self, fill: &Fill<'_>, reservation: Option<RetentionReservation>) -> Insert {
        let id = fill.id;
        let mut extents = Vec::new();
        let charge = match self.plan(fill, |gap| extents.push(gap)) {
            Ok(charge) => charge,
            Err(skip) => {
                if let Skip::Rejected(bytes) = skip {
                    self.rejected_bytes += bytes;
                }
                self.give_back(reservation);
                return Insert::Returned;
            }
        };
        self.trim(charge, TrimReason::Admission);
        if !self.evicted.is_empty() {
            // The trim may have retired the very file whose gaps we
            // priced. Keep the original whole-file eviction order, then
            // replan after the spill before allocating a replacement.
            if !self.files.contains_key(&id) {
                self.trim(fill.whole_charge(), TrimReason::Admission);
            }
            return Insert::Carried;
        }
        if reservation.is_some_and(|credit| charge > credit.bytes) {
            self.give_back(reservation);
            return Insert::Returned;
        }
        self.tick += 1;
        let kept = self.files.entry(id).or_insert_with(|| File {
            tag: fill.tag.clone(),
            len: fill.len,
            tick: self.tick,
            cost: 0,
            blocks: BTreeMap::new(),
            reservations: Vec::new(),
        });
        self.order.remove(&(kept.tick, id));
        kept.tick = self.tick;
        self.order.insert((kept.tick, id));
        for gap in extents {
            // Both indices lie within the received slice.
            let from = usize::try_from(gap.start - fill.offset).unwrap();
            let to = usize::try_from(gap.end - fill.offset).unwrap();
            kept.blocks
                .insert(gap.start, Box::from(&fill.data[from..to]));
        }
        kept.cost += charge;
        self.used += charge;
        kept.reservations
            .extend(reservation.map(|credit| credit.id));
        Insert::Retained
    }

    fn give_back(&mut self, reservation: Option<RetentionReservation>) {
        self.reservations
            .extend(reservation.map(|credit| credit.id));
    }
}

/// What became of a publish's reservation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Insert {
    /// The range is retained; the reservation funds its file.
    Retained,
    /// Returned with the dead credit: nothing was retained.
    Returned,
    /// A spill is pending; the caller retries with the same reservation.
    Carried,
}

/// Owned by the handle guard. Separate handles cannot inherit admission.
#[derive(Default)]
pub(crate) struct Admissions(Mutex<BTreeMap<Id, Arc<Lease>>>);

/// Scope of a recorded run. The host's expected validators live with the
/// private plan, independently of any cache candidates or owner lifetime.
pub(crate) struct RecordedData {
    pub(crate) owner: ReaderCache,
    pub(crate) domain: Id,
    pub(crate) validators: Option<BTreeMap<String, String>>,
}

pub(crate) struct Lease {
    validation_grant: Option<ValidationGrant>,
    max_age: ValidationMaxAge,
    coalesce: bool,
    shadow: Option<validation_age::WeakShadow>,
    meter: Option<RangeWaitMeter>,
    required: Option<Arc<str>>,
    private_backend: bool,
    probe_bytes: u64,
    backend: Backend,
    pool: Pool,
    disk: Cold,
    id: Id,
    object: Id,
    len: u64,
    /// Which earlier checks of this file count (spec 23 §6), `None` with the
    /// setting at zero.
    #[cfg(feature = "host-integration")]
    data_age: Option<DataAge>,
    /// The first read's outcome, kept for every clone of this lease, an
    /// error too. An interrupted first read therefore fails later ones. A
    /// scan helper's lease cannot outlive one: `ScanPool::open` returns when
    /// every open has ended, and an interrupt then ends the whole pool.
    pin: tokio::sync::OnceCell<Result<Option<Arc<str>>, StorageError>>,
}

/// The private ranges and diagnostics of the thread that prepared a read. A
/// scan helper binds its files here instead of to a pool of its own, so the
/// backend keeps one budget and one set of ranges.
#[cfg(feature = "host-integration")]
#[derive(Clone)]
pub(crate) struct Host {
    pool: Pool,
    shadow: Option<ValidationAgeShadow>,
}

#[cfg(feature = "host-integration")]
impl Host {
    pub(crate) fn current() -> Self {
        Self {
            pool: STORE.with(Clone::clone),
            shadow: SHADOW.with_borrow(Clone::clone),
        }
    }

    #[cfg(test)]
    pub(crate) fn same_pool(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool)
    }
}

/// Called only for a planned unbound S3 data task. Never for delete files,
/// metadata, speculative opens, local stores or a catalog-vended grant.
#[cfg(feature = "host-integration")]
pub(crate) fn bind(
    io: &mut StorageIo,
    s3: &S3Options,
    key: &str,
    identity: (uuid::Uuid, i64, i64),
    instance: Option<Client>,
    host: Host,
    data_age: Option<DataAge>,
) -> Result<(), StorageError> {
    bind_in(
        io,
        s3,
        key,
        identity,
        host.pool,
        Binding {
            validation_grant: None,
            max_age: ValidationMaxAge::default(),
            // The study needs every request.
            data_age: data_age.filter(|_| host.shadow.is_none()),
            shadow: host.shadow,
            meter: None,
            partition: instance.as_ref().map_or(RangeDomain::Unscoped, |c| {
                RangeDomain::Postgres(c.partition)
            }),
            private_backend: instance.as_ref().is_none_or(Client::private),
            backend: instance
                .filter(|c| !c.private())
                .map_or(Backend::Local, Backend::Instance),
            required: None,
        },
    )
}

enum Backend {
    Local,
    #[cfg(feature = "host-integration")]
    Instance(Client),
}

struct Binding<'a> {
    #[cfg(feature = "host-integration")]
    data_age: Option<DataAge>,
    validation_grant: Option<ValidationGrant>,
    max_age: ValidationMaxAge,
    shadow: Option<ValidationAgeShadow>,
    meter: Option<RangeWaitMeter>,
    partition: RangeDomain,
    backend: Backend,
    private_backend: bool,
    required: Option<&'a str>,
}

/// Only after enrollment, root, caller grant and snapshot membership checks.
pub(crate) fn bind_embedded(
    io: &mut StorageIo,
    s3: &S3Options,
    key: &str,
    identity: (uuid::Uuid, i64, i64),
    data: &RecordedData,
    uri: &str,
) -> Result<(), StorageError> {
    let required = match &data.validators {
        Some(files) => Some(files.get(uri).ok_or_else(mismatch)?.as_str()),
        None => None,
    };
    bind_in(
        io,
        s3,
        key,
        identity,
        data.owner.pool.clone(),
        Binding {
            #[cfg(feature = "host-integration")]
            data_age: None,
            validation_grant: required.and(data.owner.validation_grant.clone()),
            max_age: data.owner.max_age,
            shadow: data.owner.shadow.clone(),
            meter: data.owner.meter.clone(),
            partition: if required.is_some() {
                RangeDomain::Verified(data.domain)
            } else {
                RangeDomain::Embedded(data.domain)
            },
            backend: Backend::Local,
            private_backend: false,
            required,
        },
    )
}

#[derive(Clone, Copy)]
enum RangeDomain {
    #[cfg(feature = "host-integration")]
    Postgres(Id),
    Embedded(Id),
    Verified(Id),
    #[cfg(feature = "host-integration")]
    Unscoped,
}

// A file is a child of its catalog and storage authority. Generation
// (length and strong validator) is checked before any block may be used.
fn range_id(
    domain: RangeDomain,
    storage: Id,
    (table, snapshot, schema): (uuid::Uuid, i64, i64),
    object: Id,
) -> Id {
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    hash.update(b"pgdatalake/parquet/range/v1");
    match domain {
        #[cfg(feature = "host-integration")]
        RangeDomain::Postgres(partition) => {
            hash.update(b"pg");
            hash.update(&partition);
        }
        RangeDomain::Embedded(partition) => {
            hash.update(b"embedded");
            hash.update(&partition);
        }
        RangeDomain::Verified(partition) => {
            hash.update(b"verified-s3-data/v1");
            hash.update(&partition);
        }
        #[cfg(feature = "host-integration")]
        RangeDomain::Unscoped => hash.update(b"unscoped"),
    }
    hash.update(&storage);
    hash.update(table.as_bytes());
    hash.update(&snapshot.to_be_bytes());
    hash.update(&schema.to_be_bytes());
    hash.update(&object);
    hash.finish().as_ref().try_into().unwrap()
}

/// What the pool says of a new binding, read under one hold of its lock:
/// whether it may retain, how it probes, and whether reads of a required
/// generation coalesce.
fn pool_admission(
    pool: &Pool,
    private_backend: bool,
    required: bool,
) -> (bool, ValidationProbe, bool) {
    let index = locked(pool);
    (
        index.capacity > 0 && (!private_backend || !index.disqualified),
        index.probe,
        required && index.flights.is_some(),
    )
}

fn bind_in(
    io: &mut StorageIo,
    s3: &S3Options,
    key: &str,
    (table, snapshot, schema): (uuid::Uuid, i64, i64),
    pool: Pool,
    binding: Binding<'_>,
) -> Result<(), StorageError> {
    let Binding {
        #[cfg(feature = "host-integration")]
        data_age,
        validation_grant,
        max_age,
        shadow,
        meter,
        partition,
        backend,
        private_backend,
        required,
    } = binding;
    let (eligible, probe, coalesce) = pool_admission(&pool, private_backend, required.is_some());
    let authority = match partition {
        RangeDomain::Embedded(_) | RangeDomain::Verified(_) => io.scoped_data_authority.as_ref(),
        #[cfg(feature = "host-integration")]
        RangeDomain::Postgres(_) | RangeDomain::Unscoped => io.reuse_authority(),
    };
    let ineligible = || {
        if required.is_some() {
            Err(mismatch())
        } else {
            Ok(())
        }
    };
    let (Some(authority), Some(guard), Some(len)) = (authority, &io.scope_guard, io.declared_len())
    else {
        return ineligible();
    };
    let admit = crate::cache::enabled() && eligible;
    // With the gate off, skip the digest unless a live handle may still be
    // pinned. A cursor must honor its pin through RESET or eviction.
    if !admit
        && required.is_none()
        && guard
            .admissions
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    {
        return Ok(());
    }
    if s3.access_key_id.as_deref().is_none_or(str::is_empty)
        || s3.secret_access_key.as_deref().is_none_or(str::is_empty)
        || *authority != store::Authority::s3(&authority.bucket, s3)
        || len < 8
    {
        return ineligible();
    }
    let object = identity::fingerprint(&[key]);
    let id = range_id(
        partition,
        identity::handle_key(&authority.bucket, s3),
        (table, snapshot, schema),
        object,
    );
    let make_lease = || {
        let disk = locked(&pool).disk.clone();
        Arc::new(Lease {
            validation_grant,
            max_age,
            coalesce,
            shadow: shadow.as_ref().map(ValidationAgeShadow::downgrade),
            meter,
            required: required.map(Arc::from),
            private_backend,
            probe_bytes: probe.bytes(len),
            backend,
            disk,
            pool,
            id,
            object,
            len,
            #[cfg(feature = "host-integration")]
            data_age,
            pin: tokio::sync::OnceCell::new(),
        })
    };
    // Expected generations apply even without retention or after the
    // handle's optional admission table fills. Keep one lease per task.
    if required.is_some() {
        io.data_lease = Some(make_lease());
        return Ok(());
    }
    let mut admissions = guard
        .admissions
        .0
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if (!admit || admissions.len() >= 4096) && !admissions.contains_key(&id) {
        return Ok(());
    }
    let lease = admissions.entry(id).or_insert_with(make_lease);
    if lease.len != len {
        return Err(mismatch());
    }
    io.data_lease = Some(lease.clone());
    Ok(())
}

fn mismatch() -> StorageError {
    StorageError::Precondition(
        "immutable data file identity changed or could not be verified".into(),
    )
}

struct PartialRange {
    output: Vec<u8>,
    gap: std::ops::Range<u64>,
    at: usize,
    // The original demand owns output. Only the overlapping reply needs
    // extra credit, through the copy or any cancellation/error path.
    _scratch: Option<BufferPermit>,
}

impl PartialRange {
    fn assemble(mut self, (bytes, metadata): Reply) -> Reply {
        self.output[self.at..self.at + bytes.len()].copy_from_slice(&bytes);
        crate::storage::delivery_record(|d| {
            d.memory_hits += 1;
            d.memory_bytes += (self.output.len() - bytes.len()) as u64;
        });
        drop(bytes);
        (self.output, metadata)
    }
}

impl Lease {
    /// Only the ordinary range path can establish a generation. A descriptor
    /// lookup cannot start a probe, refresh a grant or repair a failed pin.
    pub(crate) fn descriptor_identity(&self, path: &str, len: u64) -> Option<(Id, &str)> {
        if self.len != len || self.object != identity::fingerprint(&[path]) {
            return None;
        }
        let tag = self.pin.get()?.as_ref().ok()?.as_deref()?;
        Some((self.id, tag))
    }

    /// Before the first response, no previous handle may serve a hit, unless
    /// a check that counts for a while stands for it (spec 23 §6).
    /// After an unsupported validator, the active handle can cache its own bytes.
    pub(crate) fn handle_only(&self) -> bool {
        matches!(self.pin.get(), Some(Ok(None)))
    }

    fn check<'a>(&self, response: &'a Reply, size: u64) -> Result<&'a str, StorageError> {
        if response.0.len() as u64 != size || response.1.size != self.len {
            return Err(mismatch());
        }
        response
            .1
            .e_tag
            .as_deref()
            .filter(|tag| store::s3_validator(tag))
            .ok_or_else(mismatch)
    }

    async fn probe(
        &self,
        io: &StorageIo,
        key: &str,
        tag: Arc<str>,
    ) -> Result<Arc<str>, StorageError> {
        store::record(store::Event::Probe);
        crate::storage::delivery_record(|d| d.validation_probes += 1);
        let observation = self
            .shadow
            .as_ref()
            .and_then(|shadow| shadow.begin(self.id, self.len, &tag));
        let result = io
            .checked_range_evidence(key, 0, self.probe_bytes, &tag)
            .await
            .and_then(|reply| {
                let changed_size =
                    reply.0.len() as u64 == self.probe_bytes && reply.1.size != self.len;
                if changed_size || self.check(&reply, self.probe_bytes)? != &*tag {
                    return Err(crate::storage::RangeFailure {
                        error: mismatch(),
                        generation_conflict: true,
                    });
                }
                Ok(())
            });
        if let Some(observation) = observation {
            observation.finish(&result);
        }
        let result = result.map_err(|failure| failure.error);
        match &result {
            Ok(()) => {
                crate::storage::delivery_record(|d| d.validated_objects += 1);
                store::record(store::Event::Reuse);
            }
            Err(StorageError::ReadDenied(_)) => store::record(store::Event::Denial),
            Err(StorageError::ReadInterrupted) => (),
            Err(_) => store::record(store::Event::Discard),
        }
        result.map(|()| tag)
    }

    /// A full conditional data response proves the same identity and body
    /// access as a probe. Only successful provider I/O renews the interval.
    async fn checked_data(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
        tag: &Arc<str>,
    ) -> Result<Reply, StorageError> {
        let check = self.validation_grant.as_ref().map(ValidationGrant::begin);
        let response = io.checked_range(key, start, size, tag).await?;
        if self.check(&response, size)? != &**tag {
            return Err(mismatch());
        }
        if let Some(check) = check {
            check.verified(self.id, self.len, tag);
        }
        Ok(response)
    }

    #[cfg(feature = "host-integration")]
    fn taking(&self) -> Option<DataAge> {
        self.data_age.filter(|rule| rule.takes())
    }

    /// Tell the owner of a check that succeeded, for the instance's later
    /// scans. `asking` was taken before the request was sent.
    #[cfg(feature = "host-integration")]
    fn tell(&self, tag: &str, asking: Option<data_age::Check>) {
        if let (Backend::Instance(client), Some(check)) = (&self.backend, asking) {
            client.checked(self.id, self.len, tag, check);
        }
    }

    fn may_reuse(&self) -> bool {
        if !crate::cache::enabled() {
            return false;
        }
        let index = locked(&self.pool);
        index.capacity > 0 && (!self.private_backend || !index.disqualified)
    }

    pub(crate) async fn read(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
        window: Option<&Arc<ReadBudget>>,
    ) -> Result<Reply, StorageError> {
        self.read_pinned(io, key, start, size, window)
            .await
            .inspect_err(|error| {
                if let Some(grant) = &self.validation_grant {
                    grant.revoke();
                }
                // An instance lease borrows the local policy gate only. Its
                // failure must not evict a private copy with the same ID.
                #[cfg(feature = "host-integration")]
                if let Backend::Instance(client) = &self.backend {
                    if self.data_age.is_some() && !matches!(error, StorageError::ReadInterrupted) {
                        client.doubt();
                    }
                    return;
                }
                if matches!(error, StorageError::ReadInterrupted) {
                    return;
                }
                let mut index = locked(&self.pool);
                index.discard(&self.id);
                cold(&self.disk).forget(&self.id);
                // Only a backend-private pool has the legacy administrator reset.
                // A recorded run quarantines this object, leaving independent
                // files and enrollments usable. An owner never takes a purge
                // instruction from a failed client.
                if self.private_backend && matches!(error, StorageError::Http(_)) {
                    index.disqualified = true;
                    cold(&self.disk).clear();
                    forget_all(&mut index);
                }
                let dead = std::mem::take(&mut index.reservations);
                drop(index);
                owner::credit_back(dead);
            })
    }

    fn cached(
        &self,
        pin: &Arc<str>,
        start: u64,
        size: u64,
        can_deliver: impl FnOnce() -> bool,
    ) -> Option<Reply> {
        if self.may_reuse() {
            let hit = match &self.backend {
                #[cfg(feature = "host-integration")]
                Backend::Instance(client) => client.lookup(self.id, self.len, pin, start, size),
                Backend::Local => ReaderCache::from_pool(&self.pool)
                    .lookup_tier(&self.id, self.len, pin, start, size),
            };
            if let Some((tier, bytes)) = hit.filter(|_| can_deliver()) {
                crate::storage::delivery_record(|d| match tier {
                    Tier::Memory => {
                        d.memory_hits += 1;
                        d.memory_bytes += bytes.len() as u64;
                    }
                    Tier::Disk => {
                        d.disk_hits += 1;
                        d.disk_bytes += bytes.len() as u64;
                    }
                });
                return Some((
                    bytes,
                    ObjectMetadata {
                        size: self.len,
                        e_tag: Some(pin.to_string()),
                    },
                ));
            }
        }
        None
    }

    // No owner call or storage I/O under the index lock. Debit only
    // spare credit in the current read window. On refusal the original
    // demand is still fully funded and no gap request has been issued.
    fn partial(
        &self,
        pin: &str,
        start: u64,
        size: u64,
        window: Option<&Arc<ReadBudget>>,
    ) -> Option<PartialRange> {
        if !matches!(self.backend, Backend::Local)
            || size > spill::MAX_BLOCK as u64
            || !self.may_reuse()
        {
            return None;
        }
        let end = start + size;
        locked(&self.pool).serve(&self.id, pin, |file| {
            if file.len != self.len {
                return None;
            }
            let gap = {
                let mut holes = gaps(&file.blocks, start, end, |bytes| bytes.len());
                let gap = holes.next()?;
                if gap == (start..end) || holes.next().is_some() {
                    return None;
                }
                gap
            };
            let missing = gap.end - gap.start;
            let capacity = usize::try_from(size).ok()?;
            let hole = usize::try_from(missing).ok()?;
            let scratch = match window {
                Some(window) => Some(window.claim_local(missing)?),
                None if crate::memory::front::enabled() => return None,
                None => None,
            };
            let mut output = Vec::with_capacity(capacity);
            file.append_covered(start, gap.start, &mut output)?;
            let at = output.len();
            output.resize(at + hole, 0);
            file.append_covered(gap.end, end, &mut output)?;
            Some((
                PartialRange {
                    output,
                    at,
                    gap,
                    _scratch: scratch,
                },
                size - missing,
            ))
        })
    }

    /// The validator this handle is pinned to, decided once: that of a
    /// cached candidate once the provider confirms it, the required one, or
    /// the one of the first range, which is then left in `first`.
    async fn first_pin(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
        first: &mut Option<Reply>,
    ) -> Result<Option<Arc<str>>, StorageError> {
        #[cfg(feature = "host-integration")]
        let (mut checked, asking) = (false, self.taking().map(DataAge::asking));
        let candidate = match &self.backend {
            _ if !self.may_reuse() => None,
            #[cfg(feature = "host-integration")]
            Backend::Instance(client) => match self.taking() {
                None => client.candidate(self.id),
                Some(age) => client.candidate_checked(self.id).map(|(len, tag, check)| {
                    checked = age.counts(check, data_age::now());
                    (len, tag)
                }),
            },
            Backend::Local => ReaderCache::from_pool(&self.pool).candidate(&self.id),
        };
        if let Some((len, tag)) = candidate {
            if len != self.len
                || self
                    .required
                    .as_ref()
                    .is_some_and(|expected| *expected != tag)
            {
                return Err(mismatch());
            }
            // Pinned to the validator: a range the cache lacks is
            // still a conditional request.
            #[cfg(feature = "host-integration")]
            if checked {
                store::record(store::Event::SkipData);
                return Ok(Some(tag));
            }
            let check = self.validation_grant.as_ref().map(ValidationGrant::begin);
            let tag = self.probe(io, key, tag).await?;
            #[cfg(feature = "host-integration")]
            self.tell(&tag, asking);
            if let Some(check) = check {
                check.verified(self.id, self.len, &tag);
            }
            return Ok(Some(tag));
        }
        if let Some(tag) = &self.required {
            // A concurrent fill cannot substitute for this handle's
            // first provider decision, even on a cold candidate miss.
            *first = Some(self.checked_data(io, key, start, size, tag).await?);
            return Ok(Some(tag.clone()));
        }
        let response = io.fetch_range(key, start, size, None).await?;
        if response.0.len() as u64 != size || response.1.size != self.len {
            return Err(mismatch());
        }
        // A non-S3-style validator cannot opt this file into reuse.
        let tag = response
            .1
            .e_tag
            .as_deref()
            .filter(|tag| store::s3_validator(tag))
            .map(Arc::from);
        *first = Some(response);
        #[cfg(feature = "host-integration")]
        if let Some(tag) = &tag {
            self.tell(tag, asking);
        }
        Ok(tag)
    }

    /// Hands a fetched range to the cache this lease may fill.
    fn publish(&self, pin: &Arc<str>, offset: u64, data: &[u8]) {
        if self.may_reuse() {
            match &self.backend {
                #[cfg(feature = "host-integration")]
                Backend::Instance(client) => {
                    client.publish(self.id, self.len, pin, offset, data);
                }
                Backend::Local => owner::credit_back(
                    ReaderCache::from_pool(&self.pool)
                        .publish(self.id, self.len, pin, offset, data),
                ),
            }
        }
    }

    async fn read_pinned(
        &self,
        io: &StorageIo,
        key: &str,
        start: u64,
        size: u64,
        window: Option<&Arc<ReadBudget>>,
    ) -> Result<Reply, StorageError> {
        if self.object != identity::fingerprint(&[key])
            || size == 0
            || start.checked_add(size).is_none_or(|end| end > self.len)
        {
            return Err(mismatch());
        }
        // This shortcut never pins a handle. Check grant and time again after
        // fetching the retained span; a miss goes through ordinary admission.
        if let (Some(grant), Some(tag)) = (&self.validation_grant, &self.required) {
            if self.shadow.is_none()
                && self.pin.get().is_none()
                && grant.permits(self.max_age, &self.id, self.len, tag)
            {
                if let Some(hit) = self.cached(tag, start, size, || {
                    grant.permits(self.max_age, &self.id, self.len, tag)
                }) {
                    return Ok(hit);
                }
            }
        }
        let mut first = None;
        let pin = self
            .pin
            .get_or_init(|| self.first_pin(io, key, start, size, &mut first))
            .await
            .as_ref()
            .map_err(Clone::clone)?;
        let Some(pin) = pin else {
            return match first {
                Some(reply) => Ok(reply),
                None => io.fetch_range(key, start, size, None).await,
            };
        };
        let mut leader = None;
        let mut partial = None;
        let mut offset = start;
        let response = if let Some(response) = first {
            response
        } else {
            if let Some(hit) = self.cached(pin, start, size, || true) {
                return Ok(hit);
            }
            if self.coalesce && self.may_reuse() {
                let range = flights::Key {
                    id: self.id,
                    len: self.len,
                    pin: pin.clone(),
                    start,
                    size,
                };
                let mut meter_after_follow = None;
                match flights::claim_observed(&self.pool, range, self.meter.as_ref()) {
                    flights::Claim::Lead(guard) => leader = Some(guard),
                    flights::Claim::Follow(follower) => {
                        flights::wait(follower).await;
                        meter_after_follow = self.meter.as_ref();
                    }
                    flights::Claim::Bypass | flights::Claim::Expired => {}
                }
                if let Some(interrupt) = io.read_interrupt() {
                    interrupt.check()?;
                }
                // Also close the race between the first miss and claiming
                // a just-completed key. No bytes travel on the wakeup.
                let hit = self.cached(pin, start, size, || true);
                if let Some(meter) = meter_after_follow {
                    meter.recheck(hit.is_some());
                }
                if let Some(hit) = hit {
                    return Ok(hit);
                }
            }
            let wanted = if let Some(parts) = self.partial(pin, start, size, window) {
                offset = parts.gap.start;
                let missing = parts.gap.end - offset;
                if let Some(hit) = self.cached(pin, offset, missing, || true) {
                    return Ok(parts.assemble(hit));
                }
                partial = Some(parts);
                missing
            } else {
                size
            };
            if self.required.is_some() {
                self.checked_data(io, key, offset, wanted, pin).await?
            } else {
                let response = io.fetch_range(key, offset, wanted, Some(pin)).await?;
                if self.check(&response, wanted)? != &**pin {
                    return Err(mismatch());
                }
                response
            }
        };
        self.publish(pin, offset, &response.0);
        drop(leader);
        Ok(match partial {
            Some(parts) => parts.assemble(response),
            None => response,
        })
    }
}

#[cfg(test)]
#[path = "ranges/experiment/mod.rs"]
mod experiment;

#[cfg(test)]
#[path = "ranges_tests.rs"]
mod ranges_tests;

#[cfg(all(test, feature = "host-integration"))]
pub(crate) use ranges_tests::funded_range_fixture;
