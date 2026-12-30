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
pub enum MetadataMode {
    #[default]
    Off,
    /// Retain and compare, but always parse the caller's own input.
    Shadow,
    Footer,
}

#[derive(Hash, Eq, PartialEq)]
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
    scope: Scope,
    len: u64,
}

impl Key {
    fn new(io: &StorageIo, path: &str, len: u64) -> Option<Self> {
        let scope = match &io.data_lease {
            Some(lease) => {
                let (id, tag) = lease.descriptor_identity(path, len)?;
                Scope::Lease(id, fingerprint(&[tag]))
            }
            None => Scope::Handle(io.scope_id.clone(), fingerprint(&[path])),
        };
        Some(Self { scope, len })
    }

    fn cost(&self, bytes: usize, heap: usize) -> Option<u64> {
        let scope = match &self.scope {
            Scope::Handle(name, _) => name.len(),
            Scope::Lease(..) => 0,
        };
        // Include shared allocations, both recency indexes, the scope
        // directory and allocator slack even for a single entry.
        u64::try_from(
            heap.checked_add(bytes)?
                .checked_add(scope)?
                .checked_add(2048)?,
        )
        .ok()
    }
}

struct Charge {
    live: Arc<AtomicU64>,
    cost: u64,
    _credit: Option<ReleaseOnDrop>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.live.fetch_sub(self.cost, Ordering::Relaxed);
    }
}

pub(crate) struct Entry {
    input: Box<[u8]>,
    pub(crate) metadata: Arc<ParquetMetaData>,
    charge: Charge,
}

#[derive(Default)]
pub(super) struct Directory {
    mode: MetadataMode,
    epoch: u64,
    entries: RecencyMap<Key, Arc<Entry>>,
    scopes: HashMap<Arc<str>, HashSet<Arc<Key>>>,
    resident: u64,
    live: Arc<AtomicU64>,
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
    pub(super) fn charged(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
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
                if let Some(entry) = self.entries.remove(&key) {
                    self.resident -= entry.charge.cost;
                    retired.push(entry);
                }
            }
        }
        retired
    }

    fn evict(&mut self) -> Option<Arc<Entry>> {
        let (key, entry) = self.entries.pop_oldest()?;
        if let Scope::Handle(name, _) = &key.scope {
            if let Some(keys) = self.scopes.get_mut(name) {
                keys.remove(&key);
                if keys.is_empty() {
                    self.scopes.remove(name);
                }
            }
        }
        self.resident -= entry.charge.cost;
        observe_metadata(|work| work.evictions += 1);
        Some(entry)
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

impl BlockCache {
    /// A mode change retires all existing lookups. Readers keep their pins.
    pub fn set_metadata_mode(&self, mode: MetadataMode) {
        let mut inner = self.lock();
        if inner.metadata.mode != mode {
            let retired = inner.metadata.clear();
            inner.metadata.mode = mode;
            self.observe_descriptors
                .store(mode != MetadataMode::Off, Ordering::Relaxed);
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
            .entries
            .values()
            .filter(|e| Arc::strong_count(e) == 1)
            .map(|e| e.charge.cost)
            .sum();
        MetadataStats {
            entries: d.entries.len(),
            charged,
            resident: d.resident,
            pinned: charged - idle,
        }
    }

    pub(crate) fn lookup_footer(
        &self,
        io: &StorageIo,
        path: &str,
        len: u64,
        bytes: &[u8],
    ) -> Lookup {
        if !self.observe_descriptors.load(Ordering::Relaxed) || !super::enabled() {
            return Lookup::Parse;
        }
        let Some(key) = Key::new(io, path, len) else {
            observe_metadata(|work| work.bypasses += 1);
            return Lookup::Parse;
        };
        let mut inner = self.lock();
        let d = &mut inner.metadata;
        let mode = d.mode;
        if mode == MetadataMode::Off {
            return Lookup::Parse;
        }
        let Some(entry) = d.entries.access(&key).cloned() else {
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
        observe_metadata(|work| work.matches += 1);
        if mode == MetadataMode::Shadow {
            return Lookup::Parse;
        }
        observe_metadata(|work| work.hits += 1);
        Lookup::Hit(entry)
    }

    pub(crate) fn publish_footer(
        &self,
        io: &StorageIo,
        miss: Miss,
        bytes: &[u8],
        metadata: Arc<ParquetMetaData>,
    ) -> Option<Arc<Entry>> {
        let cost = miss.key.cost(bytes.len(), metadata.memory_size())?;
        if cost > self.lock().max_bytes / 10 {
            return None;
        }
        let credit = match front::acquire(cost) {
            Credit::Refused => return None,
            Credit::Unbudgeted => None,
            Credit::Granted(id) => Some(ReleaseOnDrop::new(id)),
        };
        // Copy only parser input. A suffix may share a much larger backing
        // allocation containing data from unrelated projected columns.
        let input = Box::from(bytes);
        let key = Arc::new(miss.key);
        let mut inner = self.lock();
        let cap = inner.max_bytes / 10;
        let d = &mut inner.metadata;
        if !super::enabled() || miss.epoch != d.epoch || cost > cap {
            return None;
        }
        if d.entries.contains_key(&key) {
            observe_metadata(|work| work.duplicate_loads += 1);
            return None;
        }
        // No waiting for another producer or reader. Drop retired pins
        // outside the lock, then recheck the epoch and capacity.
        if d.charged() > cap - cost || d.entries.len() >= 4096 {
            let mut retired = Vec::new();
            while d.resident > cap - cost || d.entries.len() >= 4096 {
                retired.push(d.evict()?);
            }
            drop(inner);
            drop(retired);
            inner = self.lock();
            let d = &inner.metadata;
            if !super::enabled()
                || miss.epoch != d.epoch
                || d.entries.contains_key(&key)
                || d.entries.len() >= 4096
                || d.charged().checked_add(cost)? > inner.max_bytes / 10
            {
                return None;
            }
        }
        let d = &mut inner.metadata;
        let charge = Charge {
            live: d.live.clone(),
            cost,
            _credit: credit,
        };
        d.live.fetch_add(cost, Ordering::Relaxed);
        let entry = Arc::new(Entry {
            input,
            metadata,
            charge,
        });
        if let Scope::Handle(name, _) = &key.scope {
            d.scopes
                .entry(name.clone())
                .or_default()
                .insert(key.clone());
        }
        d.entries.insert(key, entry.clone());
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
