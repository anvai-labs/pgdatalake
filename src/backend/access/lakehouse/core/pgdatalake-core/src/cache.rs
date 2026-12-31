//! Bounded byte cache for immutable Iceberg objects (spec 15 §6.2).
//! Network entries belong to one open storage handle and its clones. A
//! new handle establishes access with the provider. Eviction is capacity-based,
//! and a remote handle's entries are dropped when its last clone goes: nothing
//! can read them again, so they take no memory past the handle (2026-12-12).
//! A local profile's entries are keyed by its configured root and stay.

use crate::storage::{ObjectMetadata, StorageError, StorageIo};
pub(crate) mod descriptors;
pub use descriptors::{MetadataMode, MetadataStats};
pub(crate) mod recency;
use crate::reuse::store::Funded;
use recency::RecencyMap;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

/// Thread-safe LRU for object bytes and ranges. Keys include the storage
/// scope, caller namespace, object key and range. Oversized and empty
/// entries pass through uncached.
pub struct BlockCache {
    descriptor_mode: std::sync::atomic::AtomicU8,
    descriptor_charges: Arc<descriptors::Charges>,
    inner: Arc<Mutex<CacheInner>>,
}

/// Runtime pass-through switch (spec 15 §6.3a measurement gate). Both
/// whole-object and ranged reads bypass the map, fills and counters when
/// disabled. The Parquet reader's per-open read window is independent.
/// Disabling the cache leaves existing immutable entries intact.
static ENABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// The PostgreSQL adapter derives this gate from its block cache capacity.
pub fn set_enabled(on: bool) {
    ENABLED.store(on, std::sync::atomic::Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Wipe all entries and counters (diagnostics: measurement isolation for
/// cold-warm A/B in one backend). Safe by §6.2 — a cleared entry is a
/// miss, never a wrong answer.
pub fn clear() {
    #[cfg(feature = "host-integration")]
    crate::reuse::ranges::clear();
    let mut inner = global().lock();
    let retired = inner.metadata.clear();
    inner.reset();
    drop(inner);
    drop(retired);
    crate::memory::front::flush_all();
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct CacheKey {
    storage: Arc<str>,
    scope: String,
    key: String,
    range: Option<(u64, u64)>,
}

// A ceiling on retained descriptors, never a reservation. Data may
// borrow every byte that no live descriptor holds.
const METADATA_PERCENT: u64 = 13;

struct CacheInner {
    metadata: descriptors::Directory,
    #[cfg(test)]
    metadata_percent: u64,
    max_bytes: u64,
    map: RecencyMap<CacheKey, Funded>,
    scopes: HashMap<Arc<str>, HashSet<Arc<CacheKey>>>,
    used: u64,
    hits: u64,
    misses: u64,
    fetched: u64,
    // Tracked memory (memory plan M0): cumulative since start.
    copied: u64,
    evicted: u64,
    released: u64,
    rejected: u64,
}

impl BlockCache {
    /// Cache with the given byte capacity (LRU eviction). No invalidation
    /// API exists — by design (immutable-path law, spec 15 §6.2).
    #[must_use]
    pub fn new(max_bytes: u64) -> Self {
        let metadata = descriptors::Directory::default();
        BlockCache {
            descriptor_mode: std::sync::atomic::AtomicU8::new(MetadataMode::Off as u8),
            descriptor_charges: metadata.live.clone(),
            inner: Arc::new(Mutex::new(CacheInner {
                metadata,
                #[cfg(test)]
                metadata_percent: METADATA_PERCENT,
                max_bytes,
                map: RecencyMap::default(),
                scopes: HashMap::new(),
                used: 0,
                hits: 0,
                misses: 0,
                fetched: 0,
                copied: 0,
                evicted: 0,
                released: 0,
                rejected: 0,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, CacheInner> {
        lock_cache(&self.inner)
    }

    /// Vary only the retention ceiling on a fresh fixture cache.
    #[cfg(test)]
    pub(crate) fn set_metadata_percent_for_test(&self, percent: u64) {
        let mut inner = self.lock();
        assert!(percent <= 100 && inner.metadata.charged() == 0);
        inner.metadata_percent = percent;
        self.refresh_descriptor_mode(&inner);
    }

    /// Change the payload budget without replacing the cache that live
    /// scope guards registered. Only visit entries actually retired.
    pub fn set_max_bytes(&self, max_bytes: u64) {
        let mut inner = self.lock();
        inner.max_bytes = max_bytes;
        self.refresh_descriptor_mode(&inner);
        // A disabled directory must also fence unpublished misses. It
        // can be empty while another reader is parsing its first footer.
        if inner.descriptor_disabled() || inner.metadata.charged() > inner.metadata_limit() {
            let retired = inner.metadata.clear();
            drop(inner);
            drop(retired);
            inner = self.lock();
        }
        while inner.used > inner.data_limit() {
            let bytes = inner.remove_oldest();
            inner.released += bytes;
        }
        drop(inner);
        crate::memory::front::flush_if_due();
    }

    fn scoped_key(io: &StorageIo, scope: &str, key: &str, range: Option<(u64, u64)>) -> CacheKey {
        CacheKey {
            storage: io.scope_id.clone(),
            scope: scope.to_owned(),
            key: key.to_owned(),
            range,
        }
    }

    fn handle_only(io: &StorageIo) -> bool {
        io.data_lease
            .as_ref()
            .is_none_or(|lease| lease.handle_only())
    }

    /// Ranged GET through the cache: hit = bytes served without I/O,
    /// miss = one ranged GET then cache-fill. Byte-identity with
    /// `StorageIo::get_range` is the contract (tests delete the
    /// underlying object after a miss to PROVE the hit serves no I/O).
    ///
    /// # Errors
    ///
    /// A hit does not fail. A miss fails as [`StorageIo::get_range`] does.
    pub fn get_range(
        &self,
        io: &StorageIo,
        scope: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        self.get_range_in_window(io, scope, key, offset, len, None)
    }

    /// Only a projected reader can lend its local demand window to gap assembly.
    pub(crate) fn get_range_in_window(
        &self,
        io: &StorageIo,
        scope: &str,
        key: &str,
        offset: u64,
        len: u64,
        window: Option<&Arc<crate::memory::read::ReadBudget>>,
    ) -> Result<Vec<u8>, StorageError> {
        if !enabled() {
            return io.get_range_in_window(key, offset, len, window);
        }
        let sk = || Self::scoped_key(io, scope, key, Some((offset, len)));
        if let Some(bytes) = Self::handle_only(io).then(|| self.lookup(&sk())).flatten() {
            return Ok(bytes);
        }
        let bytes = io.get_range_in_window(key, offset, len, window)?;
        Ok(if Self::handle_only(io) {
            self.fill_read(io, sk(), bytes)
        } else {
            bytes
        })
    }

    pub(crate) async fn get_range_async(
        &self,
        io: &StorageIo,
        scope: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        if !enabled() {
            return io.get_range_async(key, offset, len).await;
        }
        let sk = || Self::scoped_key(io, scope, key, Some((offset, len)));
        if let Some(bytes) = Self::handle_only(io).then(|| self.lookup(&sk())).flatten() {
            return Ok(bytes);
        }
        let bytes = io.get_range_async(key, offset, len).await?;
        Ok(if Self::handle_only(io) {
            self.fill_read(io, sk(), bytes)
        } else {
            bytes
        })
    }

    /// `get_range_async` for a reader that also takes what the store said
    /// about the whole object (spec 23 §5). A hit made no request, so it
    /// carries no metadata: this handle's own earlier miss fetched the entry
    /// and saw that response.
    pub(crate) async fn get_range_with_meta_async(
        &self,
        io: &StorageIo,
        scope: &str,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<(Vec<u8>, Option<ObjectMetadata>), StorageError> {
        if !enabled() {
            return io
                .get_range_with_meta_async(key, offset, len)
                .await
                .map(|(bytes, meta)| (bytes, Some(meta)));
        }
        let sk = || Self::scoped_key(io, scope, key, Some((offset, len)));
        if let Some(bytes) = Self::handle_only(io).then(|| self.lookup(&sk())).flatten() {
            return Ok((bytes, None));
        }
        let (bytes, meta) = io.get_range_with_meta_async(key, offset, len).await?;
        Ok((
            if Self::handle_only(io) {
                self.fill_read(io, sk(), bytes)
            } else {
                bytes
            },
            Some(meta),
        ))
    }

    /// Whole-object variant (metadata.json, manifests, manifest lists —
    /// all immutable per path). Byte-identity with `get_bytes`.
    ///
    /// # Errors
    ///
    /// A hit does not fail. A miss, or a read with the cache off, fails as
    /// [`StorageIo::get_bytes`] does.
    pub fn get_bytes(
        &self,
        io: &StorageIo,
        scope: &str,
        key: &str,
    ) -> Result<Vec<u8>, StorageError> {
        if !enabled() {
            return io.get_bytes(key);
        }
        let sk = Self::scoped_key(io, scope, key, None);
        if let Some(bytes) = self.lookup(&sk) {
            return Ok(bytes);
        }
        let bytes = io.get_bytes(key)?;
        Ok(self.fill_read(io, sk, bytes))
    }

    /// Look ahead without copying a body, accounting a miss or refreshing
    /// an entry before the scan actually reaches it.
    #[cfg(feature = "host-integration")]
    pub(crate) fn holds_whole(&self, io: &StorageIo, key: &str) -> bool {
        self.lock()
            .map
            .contains_key(&Self::scoped_key(io, "", key, None))
    }

    /// The whole object `key` as this handle read it, when it did: what it
    /// fetched itself, or kept after the provider validated it (spec 23
    /// §6). A hit made no request. For a reader that fetches on a miss by
    /// other means (`keep_bytes` follows); the cache must be enabled.
    pub(crate) fn held_bytes(&self, io: &StorageIo, key: &str) -> Option<Vec<u8>> {
        self.lookup(&Self::scoped_key(io, "", key, None))
    }

    /// Keep whole-object bytes a handle just obtained: `fetched` from the
    /// provider, or served from the metadata store after its validation.
    /// The cache must be enabled.
    pub(crate) fn keep_bytes(&self, io: &StorageIo, key: &str, bytes: &[u8], fetched: bool) {
        if fetched {
            self.lock().fetched += bytes.len() as u64;
        }
        self.fill(io, Self::scoped_key(io, "", key, None), bytes);
    }

    fn lookup(&self, key: &CacheKey) -> Option<Vec<u8>> {
        let mut inner = self.lock();
        let Some(bytes) = inner.map.access(key).cloned() else {
            inner.misses += 1;
            return None;
        };
        inner.hits += 1;
        inner.copied += bytes.len() as u64;
        drop(inner);
        if key.range.is_some() {
            crate::storage::delivery_record(|d| {
                d.handle_hits += 1;
                d.handle_bytes += bytes.len() as u64;
            });
        }
        // Eviction can proceed during the copy. The shared payload owns
        // its credit through the last reader, even after the cache dies.
        Some(bytes.to_vec())
    }

    fn fill_read(&self, io: &StorageIo, key: CacheKey, bytes: Vec<u8>) -> Vec<u8> {
        self.lock().fetched += bytes.len() as u64;
        self.fill(io, key, &bytes);
        bytes
    }

    /// Fill an absent entry, evicting by capacity. Under the tracked
    /// budget the entry's credit is taken from the owner before the lock,
    /// and a refusal skips this optional retention (memory plan M1).
    fn fill(&self, io: &StorageIo, sk: CacheKey, bytes: &[u8]) {
        self.fill_with(io, sk, bytes, crate::memory::front::acquire);
    }

    fn fill_with(
        &self,
        io: &StorageIo,
        sk: CacheKey,
        bytes: &[u8],
        acquire: impl FnOnce(u64) -> crate::memory::front::Credit,
    ) {
        let cost = bytes.len() as u64;
        if cost == 0 || !self.lock().can_fill(&sk, cost) {
            return;
        }
        let Some(payload) = Funded::copy(bytes, acquire) else {
            self.lock().rejected += cost;
            return;
        };
        self.publish_fill(io, sk, payload);
    }

    // Isolated, synthetic two-index lifetime experiment (21e). No read
    // path can attach a validator entry to a different handle this way.
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn test_link_whole(&self, io: &StorageIo, key: &str, payload: Funded) {
        self.publish_fill(io, Self::scoped_key(io, "", key, None), payload);
    }

    fn publish_fill(&self, io: &StorageIo, sk: CacheKey, payload: Funded) {
        let cost = payload.len() as u64;
        let mut inner = self.lock();
        if !inner.can_fill(&sk, cost) {
            drop(inner);
            drop(payload);
            crate::memory::front::flush_if_due();
            return;
        }
        while cost > inner.data_limit().saturating_sub(inner.used) {
            let bytes = inner.remove_oldest();
            inner.evicted += bytes;
        }
        let sk = Arc::new(sk);
        inner
            .scopes
            .entry(sk.storage.clone())
            .or_default()
            .insert(sk.clone());
        inner.map.insert(sk, payload);
        inner.used += cost;
        // The borrow of io keeps the guard alive through registration.
        // Never hold the cache and registration locks at the same time.
        drop(inner);
        if let Some(guard) = &io.scope_guard {
            guard.record(&self.inner);
        }
        crate::memory::front::flush_if_due();
    }

    /// (hits, misses) — test/diagnostics only.
    #[must_use]
    pub fn counters(&self) -> (u64, u64) {
        let inner = self.lock();
        (inner.hits, inner.misses)
    }

    /// Cumulative BYTES fetched from real I/O (miss fills). The P0b
    /// laziness metric: a ranged parquet reader must fetch strictly less
    /// than the whole file for partial scans, and cache hits must add
    /// nothing. Test/diagnostics only.
    /// Full diagnostic snapshot (spec 15 §6.3a measurement gate): hit and
    /// miss counts, cumulative miss-fill bytes, live entry count, used
    /// bytes. Diagnostics only — never a policy input and never a store
    /// (§6.3a: the block cache IS the reader's stats surface).
    #[must_use]
    pub fn stats(&self) -> (u64, u64, u64, usize, u64) {
        let inner = self.lock();
        (
            inner.hits,
            inner.misses,
            inner.fetched,
            inner.map.len(),
            inner.used,
        )
    }

    /// Tracked memory of this cache (memory plan M0). Diagnostics only.
    #[must_use]
    pub fn memory_stats(&self) -> crate::memory::MemoryStats {
        let inner = self.lock();
        crate::memory::MemoryStats {
            charged: inner.used,
            entries: inner.map.len(),
            copied: inner.copied,
            evicted: inner.evicted,
            released: inner.released,
            rejected: inner.rejected,
            ..Default::default()
        }
    }

    #[must_use]
    pub fn fetched_bytes(&self) -> u64 {
        let inner = self.lock();
        inner.fetched
    }

    /// The entry count and the bytes kept under the storage handle `scope`.
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn scoped_entries(&self, scope: &str) -> (usize, u64) {
        let mut inner = self.lock();
        let CacheInner { scopes, map, .. } = &mut *inner;
        scopes
            .get(scope)
            .into_iter()
            .flatten()
            .fold((0, 0), |(count, bytes), key| {
                (count + 1, bytes + map.get_mut(key).unwrap().len() as u64)
            })
    }
}

use std::sync::OnceLock;

/// The per-backend global cache (spec 15 §2a C1: per-backend LRU at the
/// I/O layer). The object lives for the process, its capacity follows the GUC.
static GLOBAL: OnceLock<BlockCache> = OnceLock::new();

pub fn global_init(max_bytes: u64) {
    global().set_max_bytes(max_bytes);
}

/// The global cache, or a lazily-created default (256 MB) when
/// `global_init` was never called (Rust-only test builds, standalone
/// tooling).
pub fn global() -> &'static BlockCache {
    GLOBAL.get_or_init(|| BlockCache::new(256 * 1024 * 1024))
}

/// Lock a cache. A panic under the lock can leave the map and its byte
/// count in disagreement, so the first user after one forgets every entry:
/// a miss, never a wrong answer. Their credit goes back at the next release
/// pass and the counters go on.
fn lock_cache(cache: &Mutex<CacheInner>) -> MutexGuard<'_, CacheInner> {
    cache.lock().unwrap_or_else(|poisoned| {
        let mut inner = poisoned.into_inner();
        inner.metadata.clear();
        inner.forget_all();
        cache.clear_poison();
        inner
    })
}

impl CacheInner {
    /// Check usable room before asking the owner and again before
    /// publication. An outstanding descriptor pin reduces both limits.
    fn can_fill(&mut self, key: &CacheKey, cost: u64) -> bool {
        if cost > self.data_limit() {
            self.rejected += cost;
            return false;
        }
        !self.map.contains_key(key)
    }

    fn metadata_limit(&self) -> u64 {
        #[cfg(test)]
        let percent = self.metadata_percent;
        #[cfg(not(test))]
        let percent = METADATA_PERCENT;
        // A hundredth part of a `u64` times a percentage fits one again.
        u64::try_from(u128::from(self.max_bytes) * u128::from(percent) / 100).unwrap_or(u64::MAX)
    }

    fn data_limit(&self) -> u64 {
        self.max_bytes.saturating_sub(self.metadata.charged())
    }

    fn trim_data(&mut self) {
        while self.used > self.data_limit() {
            let bytes = self.remove_oldest();
            self.evicted += bytes;
        }
    }

    fn remove_oldest(&mut self) -> u64 {
        let (key, data) = self.map.pop_oldest().expect("nonempty cache");
        let keys = self
            .scopes
            .get_mut(&key.storage)
            .expect("live storage scope");
        keys.remove(&key);
        if keys.is_empty() {
            self.scopes.remove(&key.storage);
        }
        let bytes = data.len() as u64;
        self.used -= bytes;
        bytes
    }

    /// Forget every entry and keep the counters. Returns the bytes released.
    fn forget_all(&mut self) -> u64 {
        let released = std::mem::take(&mut self.used);
        self.scopes = HashMap::new();
        self.map = RecencyMap::default();
        self.released += released;
        released
    }

    /// Forget every entry: the hit, miss and fetched counters start over,
    /// the release is still counted. Returns the bytes released.
    fn reset(&mut self) -> u64 {
        let released = self.forget_all();
        self.hits = 0;
        self.misses = 0;
        self.fetched = 0;
        released
    }

    /// Remove every entry kept under the storage handle `scope`. The hit,
    /// miss and fetched counters stay as they are: a closed handle's bytes
    /// are unreachable, so dropping them is no read. Returns the entry
    /// count and the bytes released.
    fn forget_scope(&mut self, scope: &str) -> (usize, u64) {
        let Some(keys) = self.scopes.remove(scope) else {
            return (0, 0);
        };
        let removed = keys.len();
        let mut freed = 0;
        for key in keys {
            let data = self.map.remove(&key).expect("live scope entry");
            freed += data.len() as u64;
        }
        self.used -= freed;
        self.released += freed;
        (removed, freed)
    }
}

/// Track only caches that accepted a fill for this remote handle. A cache
/// may disappear before the last handle, and an unused handle has no effect
/// on global initialization.
pub(crate) struct ScopeGuard {
    pub(crate) admissions: crate::reuse::ranges::Admissions,
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) dropped_on: Arc<std::sync::OnceLock<std::thread::ThreadId>>,
    scope: Arc<str>,
    caches: Mutex<Vec<Weak<Mutex<CacheInner>>>>,
}

impl ScopeGuard {
    pub(crate) fn new(scope: Arc<str>) -> Self {
        Self {
            scope,
            admissions: crate::reuse::ranges::Admissions::default(),
            #[cfg(all(test, feature = "host-integration"))]
            dropped_on: Arc::default(),
            caches: Mutex::default(),
        }
    }

    fn record(&self, cache: &Arc<Mutex<CacheInner>>) {
        let mut caches = self
            .caches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let weak = Arc::downgrade(cache);
        if !caches.iter().any(|existing| existing.ptr_eq(&weak)) {
            caches.retain(|entry| entry.strong_count() != 0);
            caches.push(weak);
        }
    }
}

impl Drop for ScopeGuard {
    fn drop(&mut self) {
        #[cfg(all(test, feature = "host-integration"))]
        crate::test_fault::trip("read handle end");
        let caches = self
            .caches
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for cache in caches.iter().filter_map(Weak::upgrade) {
            let mut inner = lock_cache(&cache);
            let retired = inner.metadata.retire(&self.scope);
            inner.forget_scope(&self.scope);
            drop(inner);
            drop(retired);
        }
        crate::memory::front::flush_all();
        #[cfg(all(test, feature = "host-integration"))]
        let _ = self.dropped_on.set(std::thread::current().id());
    }
}

/// Whole-object GET through the global cache. Iceberg metadata.json /
/// manifest / manifest-list paths are immutable per snapshot — no
/// invalidation path exists. Byte-identity with `io.get_bytes`.
///
/// # Errors
///
/// A hit does not fail. A miss fails as [`StorageIo::get_bytes`] does.
pub fn cached_get_bytes(io: &StorageIo, key: &str) -> Result<Vec<u8>, StorageError> {
    global().get_bytes(io, "", key)
}

/// Ranged GET through the global cache — the ranged counterpart of
/// `cached_get_bytes` (spec 15 §6.2/§6.3a: parquet footers, column
/// chunks, page indexes and bloom filters are byte ranges of immutable
/// files, so the same no-invalidation law covers them).
///
/// # Errors
///
/// A hit does not fail. A miss fails as [`StorageIo::get_range`] does.
pub fn cached_get_range(
    io: &StorageIo,
    key: &str,
    offset: u64,
    len: u64,
) -> Result<Vec<u8>, StorageError> {
    global().get_range(io, "", key, offset, len)
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;

    fn fixture() -> (tempfile::TempDir, StorageIo) {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let loc =
            crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
        let io = StorageIo::open(&loc, None).unwrap();
        std::fs::create_dir_all(dir.path().join("data")).unwrap();
        let payload: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        io.put_bytes("data/blob.bin", payload).unwrap();
        (dir, io)
    }

    /// A remote handle's entries go with the handle (spec 15 §6.2): the
    /// last clone's drop removes what the handle filled and nothing else.
    /// A clone keeps them, and a local handle's entries, keyed by root,
    /// outlive the handle.
    #[test]
    fn a_dropped_remote_handle_takes_its_entries_and_leaves_the_rest() {
        let (dir, plain) = fixture();
        let local_scope = plain.scope_id.to_string();
        let cache = global();
        let one = StorageIo::test_remote_handle(
            Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
            "remote:test-drop-one",
        );
        let two = StorageIo::test_remote_handle(
            Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
            "remote:test-drop-two",
        );
        // filled under each handle's own identity, as its reads would, with
        // sizes that tell the three handles apart
        cache.fill(
            &one,
            BlockCache::scoped_key(&one, "", "data/blob.bin", Some((0, 400))),
            &vec![7u8; 400],
        );
        cache.fill(
            &two,
            BlockCache::scoped_key(&two, "", "data/blob.bin", Some((0, 500))),
            &vec![7u8; 500],
        );
        cache.fill(
            &plain,
            BlockCache::scoped_key(&plain, "", "data/blob.bin", Some((0, 300))),
            &vec![7u8; 300],
        );
        assert_eq!(cache.scoped_entries("remote:test-drop-one"), (1, 400));
        assert_eq!(cache.scoped_entries("remote:test-drop-two"), (1, 500));
        assert_eq!(cache.scoped_entries(&local_scope), (1, 300));

        let clone = one.clone();
        drop(one);
        assert_eq!(cache.scoped_entries("remote:test-drop-one"), (1, 400));
        drop(clone);
        assert_eq!(cache.scoped_entries("remote:test-drop-one"), (0, 0));
        assert_eq!(cache.scoped_entries("remote:test-drop-two"), (1, 500));

        drop(two);
        assert_eq!(cache.scoped_entries("remote:test-drop-two"), (0, 0));
        let local = cache.scoped_entries(&local_scope);
        drop(plain);
        assert_eq!(cache.scoped_entries(&local_scope), local);
    }

    #[test]
    fn one_handle_releases_each_live_cache_without_owning_transient_caches() {
        let (dir, _local) = fixture();
        let remote = StorageIo::test_remote_handle(
            Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
            "remote:test-many-caches",
        );
        let first = BlockCache::new(2048);
        let second = BlockCache::new(2048);
        let transient = BlockCache::new(2048);
        let weak = Arc::downgrade(&transient.inner);
        for cache in [&first, &second, &transient] {
            cache.keep_bytes(&remote, "one", b"rows", true);
            cache.keep_bytes(&remote, "two", b"rows", false);
        }
        drop(transient);
        assert!(weak.upgrade().is_none());
        drop(remote);
        for cache in [&first, &second] {
            assert_eq!((cache.stats().3, cache.stats().4), (0, 0));
            assert_eq!(cache.fetched_bytes(), 4);
        }
    }

    /// Forgetting a scope is no read: the hit, miss and fetched counters
    /// stay, and the capacity is given back.
    #[test]
    fn forgetting_a_scope_changes_no_counter_and_frees_its_bytes() {
        let cache = BlockCache::new(1 << 20);
        let (_dir, io) = fixture();
        let bytes = vec![7u8; 1000];
        let first = cache.get_range(&io, "", "data/blob.bin", 0, 1000).unwrap();
        let again = cache.get_range(&io, "", "data/blob.bin", 0, 1000).unwrap();
        assert_eq!(first, again);
        assert_eq!(cache.counters(), (1, 1));
        assert_eq!(cache.fetched_bytes(), 1000);
        cache.fill(
            &io,
            BlockCache::scoped_key(&io, "", "b", Some((0, 1000))),
            &bytes,
        );
        cache.fill(&io, BlockCache::scoped_key(&io, "", "c", None), &bytes);
        assert_eq!((cache.stats().3, cache.stats().4), (3, 3000));
        let counters = cache.counters();
        let fetched = cache.fetched_bytes();
        assert_eq!(
            cache.inner.lock().unwrap().forget_scope(&io.scope_id),
            (3, 3000)
        );
        assert_eq!(cache.counters(), counters);
        assert_eq!(cache.fetched_bytes(), fetched);
        assert_eq!((cache.stats().3, cache.stats().4), (0, 0));
        assert_eq!(
            cache.inner.lock().unwrap().forget_scope(&io.scope_id),
            (0, 0)
        );
    }

    /// Byte-identity: cached ranged reads return EXACTLY the same bytes
    /// as slicing `get_bytes` — the whole point of the cache.
    #[test]
    fn cached_range_is_byte_identical() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        let truth = io.get_bytes("data/blob.bin").unwrap();
        for (off, len) in [(0u64, 16u64), (500, 100), (900, 100), (999, 1)] {
            let got = cache
                .get_range(&io, "wh", "data/blob.bin", off, len)
                .unwrap();
            assert_eq!(
                got,
                &truth[usize::try_from(off).unwrap()..usize::try_from(off + len).unwrap()],
                "{off}+{len}"
            );
        }
        assert_eq!(cache.counters(), (0, 4));
        // every repeat is a hit with identical bytes
        for _ in 0..2 {
            let got = cache
                .get_range(&io, "wh", "data/blob.bin", 500, 100)
                .unwrap();
            assert_eq!(got, &truth[500..600]);
        }
        assert_eq!(cache.counters(), (2, 4));
    }

    /// The invalidation-free law, proven the hard way: after a miss is
    /// cached, DELETE the underlying object — cached reads still succeed
    /// (no second GET happens or could succeed). Different scopes do not
    /// share entries even for identical paths.
    #[test]
    fn hit_serves_no_io_and_scopes_never_collide() {
        let (dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        let a = cache
            .get_range(&io, "wh-a", "data/blob.bin", 0, 10)
            .unwrap();
        assert_eq!(a.len(), 10);
        // delete the object entirely
        std::fs::remove_file(dir.path().join("data/blob.bin")).unwrap();
        let b = cache
            .get_range(&io, "wh-a", "data/blob.bin", 0, 10)
            .unwrap();
        assert_eq!(b, a, "served from cache — no I/O");
        // other scope: miss -> real GET -> NotFound (scopes never collide)
        let err = cache.get_range(&io, "wh-b", "data/blob.bin", 0, 10);
        assert!(matches!(err, Err(StorageError::NotFound(_))));
    }

    #[test]
    fn reopened_remote_cache_requires_storage_authorization() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let location = crate::storage::Location::S3 {
            bucket: "fixture".into(),
            key: "table".into(),
        };
        let options = crate::storage::S3Options {
            endpoint: Some(format!("http://{addr}")),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        };
        let responder = std::thread::spawn(move || {
            for is_range in [false, true] {
                let request = server
                    .recv_timeout(std::time::Duration::from_secs(4))
                    .unwrap()
                    .expect("cold reads must consult the store");
                assert_eq!(request.method(), &tiny_http::Method::Get);
                assert!(request.url().ends_with("/table/manifest.avro"));
                let range = request.headers().iter().find(|h| h.field.equiv("Range"));
                assert_eq!(
                    range.map(|h| h.value.as_str()),
                    is_range.then_some("bytes=0-2")
                );
                let mut response = if is_range {
                    tiny_http::Response::from_string("row").with_status_code(206)
                } else {
                    tiny_http::Response::from_string("rows")
                };
                for (name, value) in [
                    ("ETag", "\"fixture\""),
                    ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
                ] {
                    response.add_header(tiny_http::Header::from_bytes(name, value).unwrap());
                }
                if is_range {
                    response.add_header(
                        tiny_http::Header::from_bytes("Content-Range", "bytes 0-2/4").unwrap(),
                    );
                }
                request.respond(response).unwrap();
            }
            for is_range in [false, true] {
                let request = server
                    .recv_timeout(std::time::Duration::from_secs(4))
                    .unwrap()
                    .expect("fresh handles must consult the store");
                assert_eq!(request.method(), &tiny_http::Method::Get);
                assert!(request.url().ends_with("/table/manifest.avro"));
                assert_eq!(
                    request.headers().iter().any(|h| h.field.equiv("Range")),
                    is_range
                );
                request.respond(tiny_http::Response::empty(403)).unwrap();
            }
        });
        let cache = BlockCache::new(1024);
        let authorized = StorageIo::open(&location, Some(&options)).unwrap();
        let key = "table/manifest.avro";
        assert_eq!(cache.get_bytes(&authorized, "", key).unwrap(), b"rows");
        assert_eq!(cache.get_range(&authorized, "", key, 0, 3).unwrap(), b"row");

        let same_handle = authorized.clone();
        assert_eq!(cache.get_bytes(&same_handle, "", key).unwrap(), b"rows");
        assert_eq!(
            cache.get_range(&same_handle, "", key, 0, 3).unwrap(),
            b"row"
        );

        // The provider revoked access without changing the configured credentials.
        let reopened = StorageIo::open(&location, Some(&options)).unwrap();
        assert!(matches!(
            cache.get_bytes(&reopened, "", key),
            Err(StorageError::ReadDenied(_))
        ));
        assert!(matches!(
            cache.get_range(&reopened, "", key, 0, 3),
            Err(StorageError::ReadDenied(_))
        ));
        responder.join().unwrap();
        assert_eq!(cache.counters(), (2, 4));
        assert_eq!(cache.fetched_bytes(), 7);
        // A denied handle cannot admit bytes or displace either immutable
        // entry. An authorized clone can still hit without another GET.
        assert_eq!(cache.scoped_entries(&reopened.scope_id), (0, 0));
        assert_eq!(cache.scoped_entries(&authorized.scope_id), (2, 7));
        assert_eq!(cache.get_bytes(&same_handle, "", key).unwrap(), b"rows");
        assert_eq!(
            cache.get_range(&same_handle, "", key, 0, 3).unwrap(),
            b"row"
        );
        drop(reopened);
        drop(authorized);
        assert_eq!((cache.stats().3, cache.stats().4), (2, 7));
        drop(same_handle);
        assert_eq!((cache.stats().3, cache.stats().4), (0, 0));
        assert_eq!(cache.counters(), (4, 4));
        assert_eq!(cache.fetched_bytes(), 7);
    }

    /// Fill both halves of the cache with the same key in different
    /// scopes. The oldest entry is the survivor. A leak in release
    /// accounting would evict it when the replacement fills the gap.
    #[test]
    fn released_scope_reuses_its_full_budget_without_evicting_a_live_neighbor() {
        let (dir, _) = fixture();
        let remote = |name| {
            StorageIo::test_remote_handle(
                Box::new(
                    object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
                ),
                name,
            )
        };
        let cache = BlockCache::new(8);
        let live = remote("remote:live");
        let old = remote("remote:old");
        let last_reader = old.clone();
        let key = "manifest";
        cache.keep_bytes(&live, key, b"live", true);
        cache.keep_bytes(&old, key, b"past", true);
        let copied = cache.held_bytes(&old, key).unwrap();
        drop(old);
        assert_eq!((cache.stats().3, cache.stats().4), (2, 8));
        drop(last_reader);
        assert_eq!((cache.stats().3, cache.stats().4), (1, 4));
        assert_eq!(copied, b"past");
        let replacement = remote("remote:replacement");
        assert!(cache.held_bytes(&replacement, key).is_none());
        cache.keep_bytes(&replacement, key, b"next", true);
        assert_eq!(cache.held_bytes(&live, key).unwrap(), b"live");
        assert_eq!(cache.held_bytes(&replacement, key).unwrap(), b"next");
        assert_eq!((cache.stats().3, cache.stats().4), (2, 8));
        drop(replacement);
        drop(live);
        assert_eq!((cache.stats().3, cache.stats().4), (0, 0));
    }

    #[test]
    fn tracked_memory_counts_copies_evictions_releases_and_rejections() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(8);
        let key = |name| BlockCache::scoped_key(&io, "", name, None);
        cache.fill(&io, key("first"), b"abcd");
        assert_eq!(cache.memory_stats().charged, 4);
        assert_eq!(cache.lookup(&key("first")).unwrap(), b"abcd");
        assert_eq!(cache.memory_stats().copied, 4);
        // Larger than the whole cache: never taken, and counted as such.
        cache.fill(&io, key("large"), b"0123456789");
        assert_eq!(cache.memory_stats().rejected, 10);
        cache.fill(&io, key("second"), b"efgh");
        // A third entry evicts the least recently used one by capacity.
        cache.fill(&io, key("third"), b"wxyz");
        assert_eq!(cache.memory_stats().evicted, 4);
        assert_eq!(cache.memory_stats().charged, 8);
        assert_eq!(cache.memory_stats().entries, 2);
        // The handle's own scope goes with the handle: released, not evicted.
        let _ = cache.inner.lock().unwrap().forget_scope(&io.scope_id);
        let stats = cache.memory_stats();
        assert_eq!((stats.charged, stats.entries, stats.released), (0, 0, 8));
        assert_eq!(stats.evicted, 4);
    }

    #[test]
    fn a_reset_releases_what_the_cache_held() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        let key = BlockCache::scoped_key(&io, "", "before", None);
        cache.fill(&io, key.clone(), b"0123456789");
        assert!(cache.lookup(&key).is_some());
        assert_eq!(cache.memory_stats().released, 0);
        assert_eq!(cache.inner.lock().unwrap().reset(), 10);
        // The hit/miss/fetched counters start over; the release is still counted.
        assert_eq!(cache.stats(), (0, 0, 0, 0, 0));
        let stats = cache.memory_stats();
        assert_eq!((stats.released, stats.charged), (10, 0));
        assert!(cache.lookup(&key).is_none());
    }

    /// A panic under the lock can leave the map and its byte count in
    /// disagreement. The next user drops the entries, a miss and never a
    /// wrong answer, and returns their credit. The counters go on.
    #[test]
    fn a_poisoned_cache_empties_once_and_returns_its_credit() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        let key = BlockCache::scoped_key(&io, "", "before", None);
        cache.fill(&io, key.clone(), b"0123456789");
        assert!(cache.lookup(&key).is_some());
        {
            let mut inner = cache.inner.lock().unwrap();
            *inner.map.get_mut(&key).unwrap() =
                Funded::copy(b"0123456789", |_| crate::memory::front::Credit::Granted(7)).unwrap();
            inner.used = 3;
        }
        let ledger = crate::reuse::ranges::instance::ledger();
        let pending = ledger.pending_count();
        crate::test_poison::poison(|| cache.inner.lock());

        assert_eq!(cache.stats(), (1, 0, 0, 0, 0));
        assert_eq!(cache.memory_stats().charged, 0);
        assert_eq!(ledger.pending_count(), pending + 1);

        // The cache works again: a later fill stays.
        cache.fill(&io, key.clone(), b"0123456789");
        assert_eq!(cache.lookup(&key).unwrap(), b"0123456789");
        cache.set_max_bytes(0);
        assert_eq!(cache.stats(), (2, 0, 0, 0, 0));
    }

    /// The last clone of a handle can go while a statement is aborting, so
    /// its end must not panic on a cache another panic left behind.
    #[test]
    fn a_handle_ends_over_a_poisoned_cache() {
        let (dir, local) = fixture();
        let cache = BlockCache::new(1 << 20);
        let io = StorageIo::test_remote_handle(
            Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
            "remote:test-poisoned-end",
        );
        cache.fill(&io, BlockCache::scoped_key(&io, "", "own", None), b"rows");
        cache.fill(
            &local,
            BlockCache::scoped_key(&local, "", "other", None),
            b"more",
        );
        crate::test_poison::poison(|| cache.inner.lock());
        drop(io);
        assert!(!cache.inner.is_poisoned());
        assert_eq!(cache.stats(), (0, 0, 0, 0, 0));
    }

    #[test]
    fn dropping_the_cache_returns_live_retention_credit() {
        let (_dir, io) = fixture();
        let ledger = crate::reuse::ranges::instance::ledger();
        let pending = ledger.pending_count();
        let cache = BlockCache::new(8);
        let key = BlockCache::scoped_key(&io, "", "live", None);
        cache.fill(&io, key.clone(), b"rows");
        *cache.lock().map.get_mut(&key).unwrap() =
            Funded::copy(b"rows", |_| crate::memory::front::Credit::Granted(123)).unwrap();
        let reader = cache.lock().map.access(&key).unwrap().clone();
        drop(cache);
        assert_eq!(ledger.pending_count(), pending);
        drop(reader);
        assert_eq!(ledger.pending_count(), pending + 1);
    }

    #[test]
    fn block_grants_skip_duplicates_and_recheck_after_funding() {
        use crate::memory::front::Credit;
        let (_dir, io) = fixture();
        let cache = BlockCache::new(8);
        let key = |name| BlockCache::scoped_key(&io, "", name, None);
        cache.fill(&io, key("a"), b"kept");
        cache.fill_with(&io, key("a"), b"late", |_| panic!("duplicate grant"));
        cache.fill_with(&io, key("big"), b"123456789", |_| panic!("oversize grant"));
        let ledger = crate::reuse::ranges::instance::ledger();
        let before = ledger.pending_count();
        cache.fill_with(&io, key("b"), b"late", |cost| {
            assert_eq!(cost, 4);
            cache.fill(&io, key("b"), b"wins");
            Credit::Granted(71)
        });
        assert_eq!(ledger.pending_count(), before + 1);
        assert_eq!(cache.held_bytes(&io, "b").unwrap(), b"wins");
        cache.fill_with(&io, key("c"), b"late", |_| {
            cache.set_max_bytes(3);
            Credit::Granted(72)
        });
        assert_eq!(ledger.pending_count(), before + 2);
        assert_eq!(cache.memory_stats().rejected, 13);
        assert_eq!(cache.memory_stats().charged, 0);
    }

    #[test]
    fn duplicate_fill_preserves_capacity_accounting() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(8);
        let first = BlockCache::scoped_key(&io, "", "first", None);
        let second = BlockCache::scoped_key(&io, "", "second", None);

        // Two misses can finish reading the same key before either fill.
        cache.fill(&io, first.clone(), b"rows");
        cache.fill(&io, first.clone(), b"rows");
        cache.fill(&io, second, b"more");

        let state = cache.inner.lock().unwrap();
        assert_eq!(state.used, 8);
        assert_eq!(state.map.len(), 2);
        assert!(state.map.contains_key(&first));
    }

    #[test]
    fn capacity_change_preserves_recency_counters_and_inflight_bounds() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(8);
        let key = |name| BlockCache::scoped_key(&io, "", name, None);
        cache.fill(&io, key("first"), b"abcd");
        cache.fill(&io, key("second"), b"efgh");
        assert!(cache.lookup(&key("first")).is_some());
        assert!(cache.lookup(&key("pending")).is_none());
        cache.set_max_bytes(4);
        assert_eq!(cache.stats(), (1, 1, 0, 1, 4));
        let stats = cache.memory_stats();
        assert_eq!((stats.released, stats.evicted), (4, 0));
        cache.fill(&io, key("pending"), b"large");
        assert_eq!(cache.lookup(&key("first")).unwrap(), b"abcd");
        cache.set_max_bytes(8);
        assert!(cache.lookup(&key("second")).is_none());
        cache.fill(&io, key("second"), b"efgh");
        assert_eq!(cache.stats(), (2, 2, 0, 2, 8));
        cache.set_max_bytes(0);
        assert_eq!(cache.stats(), (2, 2, 0, 0, 0));
        let stats = cache.memory_stats();
        assert_eq!((stats.released, stats.evicted), (12, 0));
    }

    /// Capacity law: inserting past the cap evicts LRU entries; the cap
    /// itself is respected; oversized entries are not cached (they pass
    /// through). Order: A, B cached; C evicts A (LRU); re-touch B keeps
    /// it; D evicts the LRU-est survivor.
    #[test]
    fn eviction_respects_cap_and_lru() {
        let (dir, io) = fixture();
        io.put_bytes("data/k1.bin", vec![0u8; 1000]).unwrap();
        io.put_bytes("data/k2.bin", vec![1u8; 1000]).unwrap();
        io.put_bytes("data/k3.bin", vec![2u8; 1000]).unwrap();
        // 3 x 1000-byte entries; cap = 2.5 entries -> at most 1 evicted per insert
        let cache = BlockCache::new(2500);
        cache.get_range(&io, "s", "data/k1.bin", 0, 1000).unwrap();
        cache.get_range(&io, "s", "data/k2.bin", 0, 1000).unwrap();
        cache.get_range(&io, "s", "data/k1.bin", 0, 1000).unwrap(); // touch k1
        cache.get_range(&io, "s", "data/k3.bin", 0, 1000).unwrap(); // evicts k2 (LRU)
                                                                    // k3 inserted: cap forces one eviction = k2. k1 survives (touched).
                                                                    // delete everything: only cached entries can still be read
        for k in ["k1", "k2", "k3"] {
            std::fs::remove_file(dir.path().join(format!("data/{k}.bin"))).unwrap();
        }
        assert!(
            cache.get_range(&io, "s", "data/k1.bin", 0, 1000).is_ok(),
            "k1 cached"
        );
        assert!(
            cache.get_range(&io, "s", "data/k2.bin", 0, 1000).is_err(),
            "k2 was evicted"
        );
        assert!(
            cache.get_range(&io, "s", "data/k3.bin", 0, 1000).is_ok(),
            "k3 cached"
        );
    }

    /// Whole-object path: byte-identity with `get_bytes` + hit/no-IO law.
    #[test]
    fn whole_object_cache_is_identical_and_hits() {
        let (dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        let truth = io.get_bytes("data/blob.bin").unwrap();
        let got = cache.get_bytes(&io, "wh", "data/blob.bin").unwrap();
        assert_eq!(got, truth);
        std::fs::remove_file(dir.path().join("data/blob.bin")).unwrap();
        let got2 = cache.get_bytes(&io, "wh", "data/blob.bin").unwrap();
        assert_eq!(got2, truth, "hit after object deletion");
        assert_eq!(cache.counters(), (1, 1));
    }

    /// P0b laziness metric: `fetched_bytes` counts ONLY real I/O bytes —
    /// every miss adds its payload size, every hit adds nothing, and the
    /// total is exact across mixed range/whole-object traffic.
    #[test]
    fn fetched_bytes_counts_real_io_only() {
        let (_dir, io) = fixture();
        let cache = BlockCache::new(1 << 20);
        assert_eq!(cache.fetched_bytes(), 0);
        // miss: 1000-byte object -> +1000
        cache.get_bytes(&io, "wh", "data/blob.bin").unwrap();
        assert_eq!(cache.fetched_bytes(), 1000);
        // hit: no new I/O
        cache.get_bytes(&io, "wh", "data/blob.bin").unwrap();
        assert_eq!(cache.fetched_bytes(), 1000);
        // ranged miss: +16; ranged repeat: hit, +0
        cache
            .get_range(&io, "wh", "data/blob.bin", 500, 16)
            .unwrap();
        assert_eq!(cache.fetched_bytes(), 1016);
        cache
            .get_range(&io, "wh", "data/blob.bin", 500, 16)
            .unwrap();
        assert_eq!(cache.fetched_bytes(), 1016);
    }
}
