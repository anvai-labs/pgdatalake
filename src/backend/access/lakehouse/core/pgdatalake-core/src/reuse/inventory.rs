//! A host owns this budget. Entries contain pre-coverage task inventories
//! and validation evidence only. Each new grant reopens every contributor.
//! See specs/lakehouse/modules/23a-published-inventory.md.

use crate::manifest::ManifestListEntry;
use crate::scan::ScanPlan;
use crate::storage::{ObjectMetadata, StorageError, StorageIo};
use crate::{catalog::publication::sha256, ValidationProbe};
use ring::digest::{Context, SHA256};
use std::{
    cell::OnceCell,
    collections::BTreeMap,
    io::{self, Write},
    sync::{Arc, Mutex, MutexGuard},
};

type Key = [u8; 32];

/// One independent, in-process budget for published Iceberg inventories.
/// Share only within a host authorization domain. Clones share capacity.
#[derive(Clone)]
pub struct InventoryCache {
    capacity: u64,
    concurrency: usize,
    probe: ValidationProbe,
    index: Arc<Mutex<Index>>,
}

/// Owner telemetry. Provider request accounting belongs to each fresh open.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct InventoryStats {
    pub bytes: u64,
    pub entries: usize,
    pub hits: u64,
    pub fills: u64,
    pub evictions: u64,
    pub invalidations: u64,
}

#[derive(Default)]
struct Index {
    entries: BTreeMap<Key, (u64, Arc<Entry>)>,
    ages: BTreeMap<u64, Key>,
    clock: u64,
    stats: InventoryStats,
}

struct Entry {
    proofs: Box<[Proof]>,
    plan: Box<[u8]>,
    charge: u64,
}

struct Proof {
    tag: Box<str>,
    length: u64,
    prefix: [u8; 32],
}

impl InventoryCache {
    /// Maximum retained payload bytes including the validator records.
    /// Zero bypasses inventory reuse. Temporary scan work and map nodes are
    /// outside the payload budget.
    #[must_use]
    pub fn new(capacity: u64) -> Self {
        Self::new_with_probe(capacity, ValidationProbe::default())
    }

    /// Choose the conditional validation range for manifests only. A new
    /// owner and its immutable probe selection always start cold.
    #[must_use]
    pub fn new_with_probe(capacity: u64, probe: ValidationProbe) -> Self {
        Self {
            capacity,
            concurrency: 1,
            probe,
            index: Arc::default(),
        }
    }

    /// Permit overlap of at most eight short conditional reads per open.
    /// The default is serial. Other clones retain their own ceiling.
    #[must_use]
    pub fn with_validation_concurrency(mut self, width: std::num::NonZeroUsize) -> Self {
        self.concurrency = width.get().min(8);
        self
    }

    fn lock(&self) -> MutexGuard<'_, Index> {
        self.index
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[must_use]
    pub fn stats(&self) -> InventoryStats {
        self.lock().stats
    }

    pub(crate) fn enabled(&self) -> bool {
        self.capacity > 0
    }

    pub(crate) fn attempt(
        &self,
        domain: Key,
        storage: Key,
        publication: Key,
        schema: i32,
    ) -> Option<Attempt> {
        if self.capacity == 0 {
            return None;
        }
        let mut hash = Context::new(&SHA256);
        hash.update(b"published-inventory-v1");
        hash.update(&domain);
        hash.update(&storage);
        hash.update(&publication);
        hash.update(&schema.to_be_bytes());
        let key = hash.finish().as_ref().try_into().unwrap();
        Some(Attempt {
            owner: self.clone(),
            key,
            pending: OnceCell::new(),
        })
    }
}

impl Index {
    fn remove(&mut self, key: &Key) {
        if let Some((age, entry)) = self.entries.remove(key) {
            self.ages.remove(&age);
            self.stats.bytes -= entry.charge;
            self.stats.entries -= 1;
        }
    }

    fn same(&self, key: &Key, entry: &Arc<Entry>) -> bool {
        self.entries
            .get(key)
            .is_some_and(|(_, e)| Arc::ptr_eq(e, entry))
    }

    fn store(&mut self, key: Key, entry: Arc<Entry>, limit: u64) {
        if entry.charge > limit {
            return;
        }
        self.remove(&key);
        while self.stats.bytes > limit - entry.charge {
            let oldest = *self
                .ages
                .first_key_value()
                .expect("nonempty charged index")
                .1;
            self.remove(&oldest);
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
        if self.clock == u64::MAX {
            // Preserve a strict ordering even across a counter rollover.
            self.clock = 0;
            for (_, id) in std::mem::take(&mut self.ages) {
                self.clock += 1;
                self.ages.insert(self.clock, id);
                self.entries.get_mut(&id).unwrap().0 = self.clock;
            }
        }
        self.clock += 1;
        self.ages.insert(self.clock, key);
        self.stats.entries += 1;
        self.stats.bytes += entry.charge;
        self.entries.insert(key, (self.clock, entry));
    }
}

enum Pending {
    Hit(Arc<Entry>),
    Fill(Arc<Entry>),
}

/// Private to one recorded read. Never hold a shared lock while consulting
/// the catalog, the provider or the host.
pub(crate) struct Attempt {
    owner: InventoryCache,
    key: Key,
    pending: OnceCell<Pending>,
}

impl Attempt {
    /// The caller has already admitted the exact metadata, pin, schema and
    /// list digest. The index of a proof refers to that freshly decoded list.
    pub(crate) fn lookup(
        &self,
        list: &[ManifestListEntry],
        driver: &StorageIo,
        mut open: impl FnMut(&str) -> Result<(StorageIo, String), StorageError>,
    ) -> Result<Option<ScanPlan>, StorageError> {
        let candidate = self
            .owner
            .lock()
            .entries
            .get(&self.key)
            .map(|(_, e)| e.clone());
        let Some(entry) = candidate else {
            return Ok(None);
        };
        let checked = (|| {
            if entry.proofs.len() != list.len() {
                return Err(changed());
            }
            let probe = self.owner.probe;
            let checks = entry.proofs.iter().zip(list).map(|(proof, item)| {
                let scoped = open(&item.manifest_path);
                async move {
                    let (io, key) = scoped?;
                    proof.validate(&io, &key, probe).await
                }
            });
            // The just-opened list and all its children share this open's
            // interrupt. Dropping the driver cancels the bounded futures.
            driver.read(validate_all(checks, self.owner.concurrency))?;
            serde_json::from_slice(&entry.plan).map_err(|_| changed())
        })();
        match checked {
            Ok(plan) => {
                let _ = self.pending.set(Pending::Hit(entry));
                Ok(Some(plan))
            }
            Err(err) => {
                self.invalidate(&entry);
                Err(err)
            }
        }
    }

    fn invalidate(&self, entry: &Arc<Entry>) {
        let mut index = self.owner.lock();
        if index.same(&self.key, entry) {
            index.remove(&self.key);
            index.stats.invalidations = index.stats.invalidations.saturating_add(1);
        }
    }

    pub(crate) fn collect(&self) -> Collection<'_> {
        Collection {
            attempt: self,
            proofs: Vec::new(),
            remaining: self
                .owner
                .capacity
                .saturating_sub(size_of::<Entry>() as u64),
        }
    }

    // Called only after verification, fresh delete preparation, expected
    // schema, cancellation and the last grant check before stream delivery.
    pub(crate) fn commit(self) {
        let Some(pending) = self.pending.into_inner() else {
            return;
        };
        let mut index = self.owner.lock();
        match pending {
            Pending::Hit(entry) => {
                index.stats.hits = index.stats.hits.saturating_add(1);
                if index.same(&self.key, &entry) {
                    index.store(self.key, entry, self.owner.capacity);
                }
            }
            Pending::Fill(entry) => {
                // A concurrent verified winner cannot be overwritten by an
                // earlier, slower open. All entries require fresh validation.
                if !index.entries.contains_key(&self.key) {
                    index.store(self.key, entry, self.owner.capacity);
                    index.stats.fills = index.stats.fills.saturating_add(1);
                }
            }
        }
    }
}

fn changed() -> StorageError {
    StorageError::Precondition("published manifest identity could not be verified".into())
}

// Preserve list order for reported failures. No detached tasks, shared
// clients across handles, or reads that outlive the calling stream.
async fn validate_all(
    checks: impl Iterator<Item = impl std::future::Future<Output = Result<(), StorageError>>>,
    concurrency: usize,
) -> Result<(), StorageError> {
    use futures_util::{StreamExt, TryStreamExt};
    futures_util::stream::iter(checks)
        .buffered(concurrency)
        .try_for_each(|()| std::future::ready(Ok(())))
        .await
}

impl Proof {
    async fn validate(
        &self,
        io: &StorageIo,
        key: &str,
        probe: ValidationProbe,
    ) -> Result<(), StorageError> {
        let len = probe.bytes(self.length);
        let (prefix, metadata) = io.validate_prefix(key, len, &self.tag).await?;
        if prefix.len() as u64 != len
            || sha256(&prefix) != self.prefix
            || metadata.size != self.length
            || metadata.e_tag.as_deref() != Some(self.tag.as_ref())
        {
            return Err(changed());
        }
        Ok(())
    }
}

pub(crate) struct Collection<'a> {
    attempt: &'a Attempt,
    proofs: Vec<Proof>,
    remaining: u64,
}

impl Collection<'_> {
    pub(crate) fn read(&mut self, io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
        let (bytes, metadata) = io.get_bytes_with_meta(key, None)?;
        if self.remaining > 0 && self.capture(&bytes, metadata).is_none() {
            self.remaining = 0;
            self.proofs = Vec::new();
        }
        Ok(bytes)
    }

    fn capture(&mut self, bytes: &[u8], metadata: ObjectMetadata) -> Option<()> {
        let tag = metadata.e_tag.filter(|s| super::store::s3_validator(s))?;
        if metadata.size != bytes.len() as u64 {
            return None;
        }
        self.remaining = self
            .remaining
            .checked_sub((size_of::<Proof>() + tag.len()) as u64)?;
        self.proofs.push(Proof {
            tag: tag.into_boxed_str(),
            length: metadata.size,
            prefix: sha256(bytes.get(..self.attempt.owner.probe.bytes(metadata.size) as usize)?),
        });
        Some(())
    }

    pub(crate) fn stage(self, plan: &ScanPlan) {
        if self.remaining == 0 {
            return;
        }
        let mut payload = Bounded {
            bytes: Vec::new(),
            left: self.remaining,
        };
        if serde_json::to_writer(&mut payload, plan).is_err() {
            return;
        }
        // Round-trip includes every data and delete task, statistics,
        // partition binding and v3 scope. Ineligible representations bypass.
        if serde_json::from_slice::<ScanPlan>(&payload.bytes)
            .as_ref()
            .ok()
            != Some(plan)
        {
            return;
        }
        let entry = Entry {
            proofs: self.proofs.into_boxed_slice(),
            plan: payload.bytes.into_boxed_slice(),
            charge: self.attempt.owner.capacity - payload.left,
        };
        let _ = self.attempt.pending.set(Pending::Fill(Arc::new(entry)));
    }
}

struct Bounded {
    bytes: Vec<u8>,
    left: u64,
}

impl Write for Bounded {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.left = self
            .left
            .checked_sub(buf.len() as u64)
            .ok_or(io::ErrorKind::FileTooLarge)?;
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn validation_pipeline_is_bounded_and_stops_on_error() {
        use std::cell::Cell;
        for (requested, expected) in [(1, 1), (4, 4), (100, 8)] {
            let owner = InventoryCache::new(1024)
                .with_validation_concurrency(std::num::NonZeroUsize::new(requested).unwrap());
            let active = Cell::new(0usize);
            let peak = Cell::new(0usize);
            let checks = (0..29).map(|_| async {
                active.set(active.get() + 1);
                peak.set(peak.get().max(active.get()));
                tokio::task::yield_now().await;
                active.set(active.get() - 1);
                Ok(())
            });
            validate_all(checks, owner.concurrency).await.unwrap();
            assert_eq!(peak.get(), expected);
            assert_eq!(active.get(), 0);
        }
        let prepared = Cell::new(0usize);
        let checks = (0..100).map(|_| {
            prepared.set(prepared.get() + 1);
            std::future::ready(Err(StorageError::ReadInterrupted))
        });
        assert!(matches!(
            validate_all(checks, 3).await,
            Err(StorageError::ReadInterrupted)
        ));
        assert!(prepared.get() <= 3);
    }
    #[test]
    fn late_invalidation_and_admission_cannot_remove_a_newer_winner() {
        let cache = InventoryCache::new(1 << 10);
        let start = || cache.attempt([1; 32], [2; 32], [3; 32], 5).unwrap();
        let waiting = start();
        let key = waiting.key;
        let entry = || {
            Arc::new(Entry {
                plan: Box::new([]),
                proofs: Box::new([]),
                charge: 100,
            })
        };
        let prior = entry();
        cache.lock().store(key, prior.clone(), cache.capacity);
        let winner = entry();
        let slow = start();
        let late = start();
        assert!(slow.pending.set(Pending::Fill(prior.clone())).is_ok());
        assert!(late.pending.set(Pending::Hit(prior.clone())).is_ok());
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    start().invalidate(&prior);
                    cache.lock().store(key, winner.clone(), cache.capacity);
                })
                .join()
                .unwrap();
        });
        waiting.invalidate(&prior);
        slow.commit();
        late.commit();
        assert!(cache.lock().same(&key, &winner));
        assert_eq!(cache.stats().bytes, 100);
        assert_eq!(cache.stats().invalidations, 1);
    }
}
