//! The per-backend store of metadata objects (specs/lakehouse/23-reader-reuse.md §6).
//!
//! Iceberg writes a manifest, a manifest list and each metadata version
//! under a name it never uses again; only the catalog pointer moves. The
//! store keeps the bytes of such an object with the `ETag` the provider sent
//! them with, so a later statement can ask the provider
//! whether they are still the object's. The validator requires a matching
//! prefix in automatic modes, or a qualified 304 in explicit
//! validate mode (R3), or an earlier check that still counts
//! (`super::metadata_age`).
//!
//! An entry belongs to one principal, the storage authority a handle was
//! opened for (endpoint, region, access key and secret, as a digest), its
//! bucket and its key, as the statement scope's handle key is. Nothing is
//! shared across credentials, endpoints or buckets, and no credential is
//! kept: only the digest.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

use super::metadata_age::Proof;
pub(crate) use crate::storage::identity::Authority;

/// What a statement may reuse from earlier statements (spec 23 §6). `root`,
/// which would serve the objects a validated `metadata.json` names without
/// a request of their own, is not implemented: it amends invariant I1 and
/// needs its own sign-off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReuseMetadata {
    /// Nothing: every handle fetches every metadata object whole.
    Off,
    /// A handle's first read of a stored object asks the provider first,
    /// unless an earlier check still counts (`metadata_age`), here and in
    /// the two modes below.
    #[cfg(feature = "host-integration")]
    Validate,
    /// Verify actual one-byte body access and the returned identity.
    Auto,
    /// Require a checked If-Match prefix for automatic validation.
    #[cfg(feature = "host-integration")]
    AutoPrefix,
}

thread_local! {
    static MODE: Cell<ReuseMetadata> = const { Cell::new(ReuseMetadata::Off) };
}

/// Set what a statement may reuse across statements. Read at each read of a
/// metadata object, as `lakehouse.cache_enabled` is.
#[cfg(feature = "host-integration")]
pub(crate) fn set_mode(mode: ReuseMetadata) {
    MODE.with(|cell| cell.set(mode));
}

pub(crate) fn enabled() -> bool {
    MODE.with(Cell::get) != ReuseMetadata::Off
}

pub(crate) fn automatic() -> bool {
    MODE.with(Cell::get) == ReuseMetadata::Auto || prefix_enabled()
}

pub(super) fn prefix_enabled() -> bool {
    #[cfg(feature = "host-integration")]
    return MODE.with(Cell::get) == ReuseMetadata::AutoPrefix;
    #[cfg(not(feature = "host-integration"))]
    false
}

/// Eligibility filter, never a replacement for provider access or version checks.
pub(crate) fn s3_validator(tag: &str) -> bool {
    let Some(inner) = tag.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
        return false;
    };
    let (digest, parts) = inner
        .split_once('-')
        .map_or((inner, None), |(d, p)| (d, Some(p)));
    digest.len() == 32
        && digest.bytes().all(|b| b.is_ascii_hexdigit())
        && parts.is_none_or(|p| {
            (1..=5).contains(&p.len())
                && !p.starts_with('0')
                && p.bytes().all(|b| b.is_ascii_digit())
                && p.parse::<u32>().is_ok_and(|n| (1..=10_000).contains(&n))
        })
}

/// Tests share one process and run in parallel, so a test forces the mode
/// on its own thread and never writes another test's.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn test_mode(mode: ReuseMetadata) -> ModeOverride {
    ModeOverride(MODE.with(|cell| cell.replace(mode)))
}

/// Restores the mode that `test_mode` replaced.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) struct ModeOverride(ReuseMetadata);

#[cfg(all(test, feature = "host-integration"))]
impl Drop for ModeOverride {
    fn drop(&mut self) {
        MODE.with(|cell| cell.set(self.0));
    }
}

/// One stored object: its principal and its key.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct EntryKey {
    authority: Authority,
    key: Arc<str>,
}

impl EntryKey {
    fn new(authority: &Authority, key: &str) -> Self {
        Self {
            authority: authority.clone(),
            key: Arc::from(key),
        }
    }
}

/// A stored payload with the credit that funds it under the tracked
/// budget (memory plan M1). Clones share the payload, as readers do; the
/// credit goes back when the last of them is gone, never while a validated
/// reader still holds the bytes.
#[derive(Clone)]
pub(crate) struct Funded(Arc<FundedPayload>);

struct FundedPayload {
    data: Arc<[u8]>,
    budget: Option<crate::memory::front::ReleaseOnDrop>,
}

impl std::fmt::Debug for Funded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Funded")
            .field("bytes", &self.0.data.len())
            .field("funded", &self.0.budget.is_some())
            .finish()
    }
}

impl Funded {
    fn new(data: Arc<[u8]>, budget: Option<u64>) -> Self {
        Self(Arc::new(FundedPayload {
            data,
            budget: budget.map(crate::memory::front::ReleaseOnDrop::new),
        }))
    }

    /// Holders of this payload, the store's own included.
    fn holders(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

impl std::ops::Deref for Funded {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0.data
    }
}

#[derive(Debug)]
struct Entry {
    bytes: Funded,
    e_tag: Arc<str>,
    /// The last request that showed the bytes current.
    proof: Proof,
    tick: u64,
}

/// How many objects a provider answered unqualified are remembered. Past it
/// the oldest is forgotten, and its next read probes once more.
pub(crate) const UNQUALIFIED_MEMORY: usize = 1024;

#[derive(Debug, Default)]
struct Inner {
    map: HashMap<EntryKey, Entry>,
    used: u64,
    max_bytes: u64,
    tick: u64,
    /// Objects whose probe the provider could not answer as a validator
    /// would: never filled again, and never probed.
    unqualified: HashSet<EntryKey>,
    unqualified_order: VecDeque<EntryKey>,
    // Tracked memory (memory plan M0): cumulative since start.
    served: u64,
    copied: u64,
    evicted: u64,
    released: u64,
    rejected: u64,
}

/// What the store holds for an object.
#[derive(Debug)]
pub(crate) enum Held {
    /// Nothing: the object was never fetched through this principal, or its
    /// entry was discarded.
    Absent,
    /// The provider showed it unqualified for the one-byte probe. A plain
    /// fetch, and never a fill.
    Unqualified,
    /// The bytes, and the strong `ETag` they were served with. The credit
    /// that funds them goes back when the last holder lets go.
    Stored {
        bytes: Funded,
        e_tag: Arc<str>,
        /// The last request that showed the bytes current.
        proof: Proof,
    },
}

/// A bounded per-backend store of metadata objects, evicting the entry used
/// longest ago once its payload bytes pass the cap.
#[derive(Debug)]
pub(crate) struct Store {
    inner: Mutex<Inner>,
}

impl Store {
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            inner: Mutex::new(Inner {
                max_bytes,
                ..Inner::default()
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A poisoned store still holds valid entries; a later statement must
        // not fail because an earlier one panicked.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Lower or raise the byte cap, evicting what no longer fits, longest
    /// unused first.
    #[cfg(feature = "host-integration")]
    pub(crate) fn set_max_bytes(&self, max_bytes: u64) {
        let mut inner = self.lock();
        inner.max_bytes = max_bytes;
        while inner.used > max_bytes {
            if !evict_longest_unused(&mut inner) {
                break;
            }
        }
    }

    /// What the store holds for `key` under `authority`. Looking at a stored
    /// entry counts as using it.
    pub(crate) fn held(&self, authority: &Authority, key: &str) -> Held {
        let entry_key = EntryKey::new(authority, key);
        let mut inner = self.lock();
        if inner.unqualified.contains(&entry_key) {
            return Held::Unqualified;
        }
        let tick = next_tick(&mut inner);
        let mut served = None;
        let found = match inner.map.get_mut(&entry_key) {
            Some(entry) => {
                entry.tick = tick;
                served = Some(entry.bytes.len() as u64);
                Held::Stored {
                    bytes: entry.bytes.clone(),
                    e_tag: Arc::clone(&entry.e_tag),
                    proof: entry.proof,
                }
            }
            None => Held::Absent,
        };
        if let Some(len) = served {
            inner.served += len;
        }
        found
    }

    /// Keep `bytes` as `key`'s content, served with the strong `ETag`
    /// `e_tag`, replacing what was held. An object the provider showed
    /// unqualified is never filled, nor one past the cap.
    pub(crate) fn insert(
        &self,
        authority: &Authority,
        key: &str,
        bytes: Arc<[u8]>,
        e_tag: Arc<str>,
        proof: Proof,
    ) {
        use crate::memory::front::Credit;
        let entry_key = EntryKey::new(authority, key);
        let cost = bytes.len() as u64;
        if cost == 0 || cost > self.lock().max_bytes {
            if cost > 0 {
                self.lock().rejected += cost;
            }
            return;
        }
        // Credit before the allocation, asked outside the lock: the owner's
        // answer is a socket round trip.
        let credit = crate::memory::front::acquire(cost);
        let mut inner = self.lock();
        if inner.unqualified.contains(&entry_key) {
            drop(inner);
            if let Credit::Granted(reservation) = credit {
                crate::memory::front::release(reservation);
            }
            return;
        }
        if let Some(old) = inner.map.remove(&entry_key) {
            inner.used -= old.bytes.len() as u64;
            inner.released += old.bytes.len() as u64;
            // The old payload's credit stays with it until its last reader
            // lets go.
            drop(old);
        }
        // A refusal keeps the fresh object out of the store; the stale
        // entry is gone either way.
        let budget = match credit {
            Credit::Granted(reservation) => Some(reservation),
            Credit::Refused => {
                inner.rejected += cost;
                return;
            }
            Credit::Unbudgeted => None,
        };
        while cost > inner.max_bytes - inner.used {
            if !evict_longest_unused(&mut inner) {
                break;
            }
        }
        let tick = next_tick(&mut inner);
        inner.map.insert(
            entry_key,
            Entry {
                bytes: Funded::new(bytes, budget),
                e_tag,
                proof,
                tick,
            },
        );
        inner.used += cost;
    }

    /// The provider showed the bytes held under `e_tag` current. An entry
    /// replaced meanwhile keeps its own proof.
    pub(crate) fn prove(&self, authority: &Authority, key: &str, e_tag: &str, proof: Proof) {
        let mut inner = self.lock();
        if let Some(entry) = inner.map.get_mut(&EntryKey::new(authority, key)) {
            if &*entry.e_tag == e_tag {
                entry.proof = proof;
            }
        }
    }

    /// Drop what is held for `key`, if anything. Returns whether there was
    /// an entry.
    pub(crate) fn discard(&self, authority: &Authority, key: &str) -> bool {
        let mut inner = self.lock();
        match inner.map.remove(&EntryKey::new(authority, key)) {
            Some(entry) => {
                inner.used -= entry.bytes.len() as u64;
                inner.released += entry.bytes.len() as u64;
                true
            }
            None => false,
        }
    }

    /// Tracked memory of the store (memory plan M0). `served` counts candidate
    /// lookups that returned a stored buffer, before validation; `copied`
    /// counts the bytes a validated read copied out to a caller; `held` is
    /// resident sharing only: the bytes of entries still in the store weighted
    /// by their outside references (a payload removed while a reader still
    /// holds it is not counted; the ledger of M1 charges through its last
    /// reference). Diagnostics only.
    #[must_use]
    pub(crate) fn memory_stats(&self) -> crate::memory::MemoryStats {
        let inner = self.lock();
        let held = inner
            .map
            .values()
            .map(|entry| entry.bytes.holders().saturating_sub(1) as u64 * entry.bytes.len() as u64)
            .sum();
        crate::memory::MemoryStats {
            charged: inner.used,
            entries: inner.map.len(),
            served: inner.served,
            copied: inner.copied,
            evicted: inner.evicted,
            released: inner.released,
            rejected: inner.rejected,
            held,
            ..Default::default()
        }
    }

    /// A validated read copied `bytes` out of a stored buffer to its caller.
    pub(crate) fn copied(&self, bytes: u64) {
        self.lock().copied += bytes;
        // A test attributes the process-wide counter to its own thread.
        #[cfg(all(test, feature = "host-integration"))]
        COPIED.with(|capture| {
            if let Some(total) = capture.get() {
                capture.set(Some(total + bytes));
            }
        });
    }

    /// Remember that the provider answered `key`'s one-byte probe with
    /// something that is not a validator's answer. Its reads are plain
    /// fetches from now on, and never fill the store; what is held for it
    /// is dropped and counted as released.
    pub(crate) fn mark_unqualified(&self, authority: &Authority, key: &str) {
        let entry_key = EntryKey::new(authority, key);
        let mut inner = self.lock();
        if inner.unqualified.insert(entry_key.clone()) {
            inner.unqualified_order.push_back(entry_key.clone());
            while inner.unqualified_order.len() > UNQUALIFIED_MEMORY {
                if let Some(forgotten) = inner.unqualified_order.pop_front() {
                    inner.unqualified.remove(&forgotten);
                }
            }
        }
        if let Some(entry) = inner.map.remove(&entry_key) {
            let bytes = entry.bytes.len() as u64;
            inner.used -= bytes;
            inner.released += bytes;
        }
    }

    /// (entries, payload bytes held).
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn stats(&self) -> (usize, u64) {
        let inner = self.lock();
        (inner.map.len(), inner.used)
    }
}

fn next_tick(inner: &mut Inner) -> u64 {
    inner.tick = inner.tick.wrapping_add(1).max(1);
    inner.tick
}

/// Evict the entry used longest ago. Returns whether there was one.
fn evict_longest_unused(inner: &mut Inner) -> bool {
    let Some(victim) = inner
        .map
        .iter()
        .min_by_key(|(_, entry)| entry.tick)
        .map(|(key, _)| key.clone())
    else {
        return false;
    };
    match inner.map.remove(&victim) {
        Some(entry) => {
            inner.used -= entry.bytes.len() as u64;
            inner.evicted += entry.bytes.len() as u64;
            true
        }
        None => false,
    }
}

/// Initial metadata store limit before host configuration.
pub const PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT: i32 = 64 * 1024 * 1024;

/// The per-backend store. Its cap is `lakehouse.reuse_max_bytes`.
static GLOBAL: LazyLock<Store> =
    LazyLock::new(|| Store::new(u64::try_from(PG_DATALAKE_REUSE_MAX_BYTES_DEFAULT).unwrap_or(0)));

pub(crate) fn global() -> &'static Store {
    &GLOBAL
}

/// The validator's storage-operation counters (spec 21 §6.4). Every probe
/// counts when it is sent, whatever comes back, a probe with no exchange
/// included; each then ends in exactly one of the other three, unless it
/// had no outcome: the read was interrupted, or the provider failed the
/// probe and the plain fetch alike.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// GETs sent to validate retained metadata or Parquet data, independent of prefix size.
    pub validate_gets: u64,
    /// Matching 206 responses in automatic mode or 304 in validate mode.
    pub validated_reuses: u64,
    /// Entries dropped because the provider showed them changed, gone,
    /// replaced after validation or unqualified.
    pub invalidated_discards: u64,
    /// Probes answered 401 or 403. The entry is dropped and the read denied.
    pub auth_failures: u64,
    /// Stored metadata served without a probe, an earlier one still counting
    /// (`lakehouse.validation_max_age`).
    pub validations_skipped: u64,
    /// Data files whose cached ranges were served without a probe, one of
    /// some process still counting (`lakehouse.data_validation_max_age`).
    pub data_checks_skipped: u64,
}

impl Counters {
    fn add(&mut self, event: Event) {
        match event {
            Event::Probe => self.validate_gets += 1,
            Event::Reuse => self.validated_reuses += 1,
            Event::Discard => self.invalidated_discards += 1,
            Event::Denial => self.auth_failures += 1,
            Event::Skip => self.validations_skipped += 1,
            #[cfg(feature = "host-integration")]
            Event::SkipData => self.data_checks_skipped += 1,
        }
    }

    #[cfg(feature = "host-integration")]
    fn since(self, reset_at: Self) -> Self {
        Self {
            validate_gets: self.validate_gets.saturating_sub(reset_at.validate_gets),
            validated_reuses: self
                .validated_reuses
                .saturating_sub(reset_at.validated_reuses),
            invalidated_discards: self
                .invalidated_discards
                .saturating_sub(reset_at.invalidated_discards),
            auth_failures: self.auth_failures.saturating_sub(reset_at.auth_failures),
            validations_skipped: self
                .validations_skipped
                .saturating_sub(reset_at.validations_skipped),
            data_checks_skipped: self
                .data_checks_skipped
                .saturating_sub(reset_at.data_checks_skipped),
        }
    }
}

/// What one probe came to, or that none was needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
    Probe,
    Reuse,
    Discard,
    Denial,
    Skip,
    #[cfg(feature = "host-integration")]
    SkipData,
}

#[derive(Default)]
struct Ledger {
    total: Counters,
    #[cfg(feature = "host-integration")]
    reset_at: Counters,
}

static LEDGER: LazyLock<Mutex<Ledger>> = LazyLock::new(Default::default);

thread_local! {
    static CAPTURE: RefCell<Option<Counters>> = const { RefCell::new(None) };
}

fn ledger() -> std::sync::MutexGuard<'static, Ledger> {
    LEDGER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Count one event of the validator on the process ledger and on this
/// thread's capture, when one is active.
pub(crate) fn record(event: Event) {
    ledger().total.add(event);
    CAPTURE.with(|capture| {
        if let Some(counters) = capture.borrow_mut().as_mut() {
            counters.add(event);
        }
    });
}

/// The validator's counters since the last diagnostic reset.
#[cfg(feature = "host-integration")]
pub fn snapshot() -> Counters {
    let ledger = ledger();
    ledger.total.since(ledger.reset_at)
}

/// Move the diagnostic reset baseline to the current totals.
#[cfg(feature = "host-integration")]
pub fn reset() {
    let mut ledger = ledger();
    ledger.reset_at = ledger.total;
}

/// Count this thread's events until the matching `end_capture`. The ledger
/// is process-global and the test harness runs tests in parallel, so an
/// exact assertion needs attribution to one thread.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn begin_capture() {
    CAPTURE.with(|capture| *capture.borrow_mut() = Some(Counters::default()));
}

/// Stop the capture started by `begin_capture` and return its counters.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn end_capture() -> Counters {
    CAPTURE.with(|capture| {
        capture
            .borrow_mut()
            .take()
            .expect("end_capture without a begin_capture")
    })
}

#[cfg(all(test, feature = "host-integration"))]
thread_local! {
    static COPIED: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Count the bytes this thread copies out of the store until the matching
/// `end_copied_capture`: the counter is process-wide and tests run in
/// parallel, so an exact comparison needs one thread's share.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn begin_copied_capture() {
    COPIED.with(|capture| capture.set(Some(0)));
}

#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn end_copied_capture() -> u64 {
    COPIED.with(|capture| {
        capture
            .take()
            .expect("end_copied_capture without a begin_copied_capture")
    })
}
