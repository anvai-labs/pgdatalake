//! Private physical Parquet descriptors. Admission always follows acquisition.
//! Keys narrow the search. Only an exact match may replace a physical parse.
use super::{BlockCache, RecencyMap};
use crate::memory::front::{self, Credit, ReleaseOnDrop};
use crate::read_profile::observe_metadata;
use crate::storage::{identity::fingerprint, StorageIo};
use parquet::file::metadata::ParquetMetaData;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum MetadataMode {
    #[default]
    Off,
    /// Retain and compare, but always parse the caller's own input.
    Shadow,
    Footer,
    /// Also retain demanded, validated page indexes and Bloom filters.
    Full,
}

#[derive(Clone, Copy, Hash, Eq, PartialEq)]
pub(crate) enum Kind {
    Offset,
    Column(parquet::basic::Type),
    Bloom,
}

#[derive(Clone, Copy, Hash, Eq, PartialEq)]
pub(crate) struct Section {
    pub group: usize,
    pub leaf: usize,
    pub start: u64,
    pub kind: Kind,
}

pub(crate) enum Physical {
    Footer(Arc<ParquetMetaData>),
    Offset(parquet::file::page_index::offset_index::OffsetIndexMetaData),
    Column(parquet::file::page_index::column_index::ColumnIndexMetaData),
    Bloom(parquet::bloom_filter::Sbbf),
}

impl Physical {
    fn heap(&self, input: usize) -> Option<usize> {
        use parquet::file::page_index::column_index::ColumnIndexMetaData as C;
        match self {
            Self::Footer(md) => Some(md.memory_size()),
            Self::Bloom(filter) => filter.num_blocks().checked_mul(64),
            Self::Offset(index) => {
                let locations = index.page_locations();
                let bytes = locations.capacity().checked_mul(size_of::<
                    parquet::file::page_index::offset_index::PageLocation,
                >())?;
                let sizes = index
                    .unencoded_byte_array_data_bytes()
                    .map_or(0, Vec::capacity);
                bytes.checked_add(sizes.checked_mul(size_of::<i64>())?)
            }
            // Fixed-width min/max, flags, counts and optional histograms.
            // Thrift encodes at least one byte per scalar, each expands
            // to at most eight. Allow four times that for vector slack.
            Self::Column(C::BOOLEAN(_) | C::INT32(_) | C::INT64(_)) => input.checked_mul(32),
            Self::Column(_) => None,
        }
    }
}

#[derive(Clone, Hash, Eq, PartialEq)]
enum Scope {
    // Range admission already partitions by authority, table, schema,
    // snapshot and object. Also separate accepted strong validators.
    Lease([u8; 32], [u8; 32]),
    // Unbound remote handles have unique names and retire on last drop.
    // Local roots have the same lifetime as their immutable block cache.
    Handle(Arc<str>, [u8; 32]),
}

#[derive(Hash, Eq, PartialEq)]
struct Key {
    identity: OpenIdentity,
    section: Option<Section>,
}

/// Only the lookup scope is invariant for an admitted reader and its
/// clones. No entry, grant, epoch or eligibility decision lives here.
#[derive(Clone, Hash, Eq, PartialEq)]
pub(crate) struct OpenIdentity {
    scope: Scope,
    len: u64,
}

impl OpenIdentity {
    pub(crate) fn new(io: &StorageIo, path: &str, len: u64) -> Option<Self> {
        observe_metadata(|work| work.identities += 1);
        let scope = match &io.data_lease {
            Some(lease) => {
                let (id, tag) = lease.descriptor_identity(path, len)?;
                Scope::Lease(id, fingerprint(&[tag]))
            }
            None => Scope::Handle(io.scope_id.clone(), fingerprint(&[path])),
        };
        Some(Self { scope, len })
    }
}

const ENTRY_OVERHEAD: usize = 2048;

impl Key {
    fn cost(&self, bytes: usize, heap: usize) -> Option<u64> {
        let scope = match &self.identity.scope {
            Scope::Handle(name, _) => name.len(),
            Scope::Lease(..) => 0,
        };
        // Include shared allocations, both recency indexes, the scope
        // directory and allocator slack even for a single entry.
        u64::try_from(
            heap.checked_add(bytes)?
                .checked_add(scope)?
                .checked_add(ENTRY_OVERHEAD)?,
        )
        .ok()
    }
}

#[derive(Default)]
pub(super) struct Charges {
    total: AtomicU64,
    footers: AtomicU64,
    limit: AtomicU64,
}

impl Charges {
    // Sections cannot displace footers. Include retired footers up to
    // the last pin, but never subtract a section that could be a hit.
    // Racing reads can only cost a parse or an extra locked lookup.
    fn room_for_section(&self) -> bool {
        self.limit
            .load(Ordering::Relaxed)
            .saturating_sub(self.footers.load(Ordering::Relaxed))
            >= ENTRY_OVERHEAD as u64
    }
}

struct Charge {
    live: Arc<Charges>,
    cost: u64,
    footer: bool,
    _credit: Option<ReleaseOnDrop>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        if self.footer {
            self.live.footers.fetch_sub(self.cost, Ordering::Relaxed);
        }
        self.live.total.fetch_sub(self.cost, Ordering::Relaxed);
    }
}

pub(crate) struct Entry {
    input: Box<[u8]>,
    pub(crate) physical: Physical,
    charge: Charge,
}

const MAX_ENTRIES: usize = 4096;

#[derive(Default)]
pub(super) struct Directory {
    mode: MetadataMode,
    epoch: u64,
    footers: RecencyMap<Key, Arc<Entry>>,
    sections: RecencyMap<Key, Arc<Entry>>,
    scopes: HashMap<Arc<str>, HashSet<Arc<Key>>>,
    resident: u64,
    resident_sections: u64,
    pub(super) live: Arc<Charges>,
}

#[derive(serde::Serialize)]
pub struct MetadataStats {
    pub entries: usize,
    /// Includes evicted entries still serving readers.
    pub charged: u64,
    pub resident: u64,
    /// Resident entries with a reader and outstanding retired entries.
    pub pinned: u64,
}

impl Directory {
    fn map(&mut self, key: &Key) -> &mut RecencyMap<Key, Arc<Entry>> {
        if key.section.is_some() {
            &mut self.sections
        } else {
            &mut self.footers
        }
    }

    fn confirm(&mut self, key: &Key, entry: &Arc<Entry>) -> bool {
        self.map(key)
            .access_if(key, |current| Arc::ptr_eq(current, entry))
            .is_some()
    }

    fn len(&self) -> usize {
        self.footers.len() + self.sections.len()
    }

    pub(super) fn charged(&self) -> u64 {
        self.live.total.load(Ordering::Relaxed)
    }

    /// Optimistic room for a miss if every eligible resident were idle.
    /// Retired readers still owe their full charge. Only a footer may
    /// displace other footers. Publication rechecks actual pins and credit.
    fn miss_budget(&self, key: &Key, cap: u64) -> u64 {
        let reclaimable = if key.section.is_some() {
            if self.footers.len() == MAX_ENTRIES {
                return 0;
            }
            self.resident_sections
        } else {
            self.resident
        };
        cap.saturating_sub(self.charged() - reclaimable)
    }

    fn unlink(&mut self, key: &Key) -> Option<Arc<Entry>> {
        let entry = self.map(key).remove(key)?;
        self.resident -= entry.charge.cost;
        if key.section.is_some() {
            self.resident_sections -= entry.charge.cost;
        }
        Some(entry)
    }

    pub(super) fn clear(&mut self) -> Self {
        let next = Self {
            mode: self.mode,
            epoch: self.epoch.wrapping_add(1),
            live: self.live.clone(),
            ..Self::default()
        };
        std::mem::replace(self, next)
    }

    pub(super) fn retire(&mut self, scope: &str) -> Vec<Arc<Entry>> {
        let mut retired = Vec::new();
        if let Some(keys) = self.scopes.remove(scope) {
            for key in keys {
                if let Some(entry) = self.unlink(&key) {
                    retired.push(entry);
                }
            }
        }
        retired
    }

    /// All three checks use the current generation and live charges,
    /// including retired pins. Count a competing publisher just once.
    fn shortfall(&mut self, key: &Key, epoch: u64, cap: u64, cost: u64) -> Option<u64> {
        if !super::enabled() || epoch != self.epoch || cost > cap {
            return None;
        }
        if self.map(key).contains_key(key) {
            observe_metadata(|work| work.duplicate_loads += 1);
            return None;
        }
        Some(self.charged().saturating_sub(cap - cost))
    }

    /// Inspect without making a reservation or disturbing either queue.
    /// The preflight discards candidates. Only the locked recheck collects
    /// victims, since a reader can pin an entry during funding.
    fn plan_admission(
        &mut self,
        key: &Key,
        epoch: u64,
        cap: u64,
        cost: u64,
        mut select: impl FnMut(&Arc<Key>),
    ) -> Option<()> {
        let mut needed = self.shortfall(key, epoch, cap, cost)?;
        if needed == 0 && self.len() < MAX_ENTRIES {
            return Some(());
        }
        if needed > self.resident {
            return None;
        }
        // Even a zero shortfall needs one idle slot at the entry limit.
        let footer_count = if key.section.is_none() {
            self.footers.len()
        } else {
            0
        };
        for (key, entry) in self
            .sections
            .oldest_first()
            .chain(self.footers.oldest_first().take(footer_count))
        {
            if Arc::strong_count(entry) != 1 {
                continue;
            }
            select(key);
            needed = needed.saturating_sub(entry.charge.cost);
            if needed == 0 {
                return Some(());
            }
        }
        None
    }

    fn evict(&mut self, key: &Key) -> Arc<Entry> {
        let entry = self.unlink(key).expect("selected under the lock");
        if let Scope::Handle(name, _) = &key.identity.scope {
            if let Some(keys) = self.scopes.get_mut(name) {
                keys.remove(key);
                if keys.is_empty() {
                    self.scopes.remove(name);
                }
            }
        }
        observe_metadata(|work| work.evictions += 1);
        entry
    }
}

pub(crate) struct Miss {
    key: Key,
    epoch: u64,
}

pub(crate) enum Lookup {
    Hit(Arc<Entry>),
    Load(Miss),
    Parse,
}

impl super::CacheInner {
    // A ceiling below the fixed charge cannot fund any descriptor.
    // Treat it like zero, including the fence for in-flight misses.
    pub(super) fn descriptor_disabled(&self) -> bool {
        self.metadata_limit() < ENTRY_OVERHEAD as u64
    }
}

impl BlockCache {
    /// Update the fast rejection hint while holding the directory lock.
    /// The configured mode survives resizing. Admission is still locked.
    pub(super) fn refresh_descriptor_mode(&self, inner: &super::CacheInner) {
        let effective = if inner.descriptor_disabled() {
            MetadataMode::Off
        } else {
            inner.metadata.mode
        };
        self.descriptor_charges
            .limit
            .store(inner.metadata_limit(), Ordering::Relaxed);
        self.descriptor_mode
            .store(effective as u8, Ordering::Relaxed);
    }

    pub(crate) fn retain_sections(&self) -> bool {
        super::enabled() && self.descriptor_mode.load(Ordering::Relaxed) == MetadataMode::Full as u8
    }

    /// A mode change retires all existing lookups. Readers keep their pins.
    pub fn set_metadata_mode(&self, mode: MetadataMode) {
        let mut inner = self.lock();
        if inner.metadata.mode != mode {
            let retired = inner.metadata.clear();
            inner.metadata.mode = mode;
            self.refresh_descriptor_mode(&inner);
            drop(inner);
            drop(retired);
            front::flush_if_due();
        }
    }

    #[must_use]
    pub fn metadata_stats(&self) -> MetadataStats {
        let inner = self.lock();
        let d = &inner.metadata;
        let charged = d.charged();
        let idle: u64 = d
            .footers
            .values()
            .chain(d.sections.values())
            .filter(|e| Arc::strong_count(e) == 1)
            .map(|e| e.charge.cost)
            .sum();
        MetadataStats {
            entries: d.len(),
            charged,
            resident: d.resident,
            pinned: charged - idle,
        }
    }

    #[cfg(test)]
    pub(crate) fn lookup_footer(
        &self,
        io: &StorageIo,
        path: &str,
        len: u64,
        bytes: &[u8],
    ) -> Lookup {
        self.lookup_descriptor(|| OpenIdentity::new(io, path, len), bytes, None)
    }

    pub(crate) fn lookup_descriptor(
        &self,
        identity: impl FnOnce() -> Option<OpenIdentity>,
        bytes: &[u8],
        section: Option<Section>,
    ) -> Lookup {
        if !super::enabled()
            || self.descriptor_mode.load(Ordering::Relaxed) == MetadataMode::Off as u8
            || (section.is_some() && !self.descriptor_charges.room_for_section())
        {
            return Lookup::Parse;
        }
        let Some(identity) = identity() else {
            observe_metadata(|work| work.bypasses += 1);
            return Lookup::Parse;
        };
        let mut inner = self.lock();
        observe_metadata(|work| work.lookup_locks += 1);
        let cap = inner.metadata_limit();
        if cap == 0 {
            return Lookup::Parse;
        }
        let d = &mut inner.metadata;
        let mode = d.mode;
        if mode == MetadataMode::Off || (section.is_some() && mode != MetadataMode::Full) {
            return Lookup::Parse;
        }
        let key = Key { identity, section };
        let Some(entry) = d.map(&key).peek(&key).cloned() else {
            // Skip sizing when the exact input and directory overhead
            // alone cannot fit. A later open can observe released pins.
            if key
                .cost(bytes.len(), 0)
                .is_none_or(|minimum| minimum > d.miss_budget(&key, cap))
            {
                return Lookup::Parse;
            }
            return Lookup::Load(Miss {
                key,
                epoch: d.epoch,
            });
        };
        drop(inner);
        if entry.input.as_ref() != bytes {
            // No mutation or replacement on inconsistent input. The ordinary
            // parser and the lease remain authoritative for this open.
            observe_metadata(|work| work.bypasses += 1);
            return Lookup::Parse;
        }
        // Do not promote an inconsistent input. Compare large footers
        // outside the lock, then confirm the exact allocation is still
        // resident. A reset can republish the same key in the meantime.
        let confirmed = super::enabled() && {
            let mut inner = self.lock();
            observe_metadata(|work| work.lookup_locks += 1);
            inner.metadata.confirm(&key, &entry)
        };
        if !confirmed {
            observe_metadata(|work| work.bypasses += 1);
            return Lookup::Parse;
        }
        if section.is_none() {
            observe_metadata(|work| work.matches += 1);
        }
        if mode == MetadataMode::Shadow {
            return Lookup::Parse;
        }
        observe_metadata(|work| match section.map(|s| s.kind) {
            None => work.hits += 1,
            Some(Kind::Offset) => work.offset_hits += 1,
            Some(Kind::Column(_)) => work.column_hits += 1,
            Some(Kind::Bloom) => work.bloom_hits += 1,
        });
        Lookup::Hit(entry)
    }

    pub(crate) fn publish_footer(
        &self,
        io: &StorageIo,
        miss: Miss,
        bytes: &[u8],
        metadata: Arc<ParquetMetaData>,
    ) -> Option<Arc<Entry>> {
        self.publish(io, miss, bytes, Physical::Footer(metadata))
    }

    pub(crate) fn publish(
        &self,
        io: &StorageIo,
        miss: Miss,
        bytes: &[u8],
        physical: Physical,
    ) -> Option<Arc<Entry>> {
        self.publish_with(io, miss, bytes, physical, front::acquire)
    }

    fn publish_with(
        &self,
        io: &StorageIo,
        miss: Miss,
        bytes: &[u8],
        physical: Physical,
        acquire: impl FnOnce(u64) -> Credit,
    ) -> Option<Arc<Entry>> {
        observe_metadata(|work| work.sizing_attempts += 1);
        let cost = miss.key.cost(bytes.len(), physical.heap(bytes.len())?)?;
        {
            let mut inner = self.lock();
            let cap = inner.metadata_limit();
            inner
                .metadata
                .plan_admission(&miss.key, miss.epoch, cap, cost, |_| {})?;
        }
        let credit = match acquire(cost) {
            Credit::Refused => return None,
            Credit::Unbudgeted => None,
            Credit::Granted(id) => Some(ReleaseOnDrop::new(id)),
        };
        // Copy only parser input. A suffix may share a much larger backing
        // allocation containing data from unrelated projected columns.
        let input = Box::from(bytes);
        observe_metadata(|work| work.input_copy_bytes += bytes.len() as u64);
        let key = Arc::new(miss.key);
        let mut inner = self.lock();
        let cap = inner.metadata_limit();
        let d = &mut inner.metadata;
        let mut victims = Vec::new();
        d.plan_admission(&key, miss.epoch, cap, cost, |k| victims.push(k.clone()))?;
        // Select and unlink under the same lock, then release allocations
        // and credits outside it.
        if !victims.is_empty() {
            let retired: Vec<_> = victims.into_iter().map(|k| d.evict(&k)).collect();
            drop(inner);
            drop(retired);
            inner = self.lock();
            let cap = inner.metadata_limit();
            let d = &mut inner.metadata;
            if d.shortfall(&key, miss.epoch, cap, cost)? != 0 || d.len() >= MAX_ENTRIES {
                return None;
            }
        }
        let d = &mut inner.metadata;
        let charge = Charge {
            live: d.live.clone(),
            cost,
            footer: key.section.is_none(),
            _credit: credit,
        };
        d.live.total.fetch_add(cost, Ordering::Relaxed);
        if charge.footer {
            d.live.footers.fetch_add(cost, Ordering::Relaxed);
        }
        let entry = Arc::new(Entry {
            input,
            physical,
            charge,
        });
        if let Scope::Handle(name, _) = &key.identity.scope {
            d.scopes
                .entry(name.clone())
                .or_default()
                .insert(key.clone());
        }
        if key.section.is_some() {
            d.resident_sections += cost;
        }
        d.map(&key).insert(key, entry.clone());
        d.resident += cost;
        inner.trim_data();
        drop(inner);
        if let Some(guard) = &io.scope_guard {
            guard.record(&self.inner);
        }
        observe_metadata(|work| work.admissions += 1);
        front::flush_if_due();
        Some(entry)
    }
}

#[cfg(test)]
mod tests;
