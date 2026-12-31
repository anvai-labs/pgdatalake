//! A host owns this budget. Entries contain pre-coverage task inventories
//! and validation evidence only. Each new grant reopens every contributor.
//! See specs/lakehouse/modules/23a-published-inventory.md.

use crate::storage::{ObjectMetadata, StorageError, StorageIo};
use crate::{catalog::digest::sha256, ValidationProbe};
use ring::digest::{Context, SHA256};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    cell::OnceCell,
    collections::BTreeMap,
    io::{self, Write},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

mod cold;

type Key = [u8; 32];

/// Host-selected immutable inventory settings. Zero lifetime or capacity
/// bypasses reuse. No lifetime exempts an object from fresh validation.
#[derive(Clone, Copy, Debug, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InventoryPolicy {
    pub enabled: bool,
    pub ttl_ms: u64,
    pub max_bytes: u64,
}

impl Default for InventoryPolicy {
    fn default() -> Self {
        static DEFAULTS: std::sync::LazyLock<InventoryPolicy> = std::sync::LazyLock::new(|| {
            serde_json::from_str(include_str!("inventory_defaults.json"))
                .expect("bundled inventory policy")
        });
        *DEFAULTS
    }
}

impl InventoryPolicy {
    /// Apply one layer of preferences. Omitted fields inherit. Apply a
    /// mandatory ceiling only after merging all preference layers.
    #[must_use]
    pub fn with_overrides(
        self,
        enabled: Option<bool>,
        ttl_ms: Option<u64>,
        max_bytes: Option<u64>,
    ) -> Self {
        Self {
            enabled: enabled.unwrap_or(self.enabled),
            ttl_ms: ttl_ms.unwrap_or(self.ttl_ms),
            max_bytes: max_bytes.unwrap_or(self.max_bytes),
        }
    }

    /// More restrictive settings at any layer win. A caller cannot
    /// re-enable a disabled parent or enlarge its retention budget.
    #[must_use]
    pub fn constrained_by(self, ceiling: Self) -> Self {
        Self {
            enabled: self.enabled && ceiling.enabled,
            ttl_ms: self.ttl_ms.min(ceiling.ttl_ms),
            max_bytes: self.max_bytes.min(ceiling.max_bytes),
        }
    }

    #[must_use]
    pub fn active(self) -> bool {
        self.enabled && self.max_bytes > 0 && self.ttl_ms > 0
    }
}

/// One independent, in-process budget for published Iceberg inventories.
/// Share only within a host authorization domain. Clones share capacity.
#[derive(Clone)]
pub struct InventoryCache {
    capacity: u64,
    lifetime: Option<Duration>,
    concurrency: usize,
    cold: Option<Arc<cold::Pool>>,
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
    born: Instant,
    proofs: Box<[Proof]>,
    plan: Box<[u8]>,
    charge: u64,
}

struct Proof {
    path: Box<str>,
    tag: Box<str>,
    length: u64,
    prefix: [u8; 32],
}

impl InventoryCache {
    /// Create one budget per authorized domain. Clones share this owner.
    #[must_use]
    pub fn from_policy(policy: InventoryPolicy, probe: ValidationProbe) -> Self {
        let capacity = if policy.active() { policy.max_bytes } else { 0 };
        let mut owner = Self::new_with_probe(capacity, probe);
        owner.lifetime = Some(Duration::from_millis(policy.ttl_ms));
        owner
    }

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
            lifetime: None,
            concurrency: 1,
            cold: None,
            probe,
            index: Arc::default(),
        }
    }

    /// Permit overlap of at most eight short conditional reads per open.
    /// The default is serial. Other clones retain their own ceiling.
    #[must_use]
    pub fn with_validation_concurrency(mut self, width: std::num::NonZeroUsize) -> Self {
        self.concurrency = width.get().min(super::PG_DATALAKE_MANIFEST_VALIDATION_MAX);
        self
    }

    /// Opt into overlapping whole child reads on verified inventory misses.
    /// Configure once before cloning. Clones share up to four slots and
    /// `bytes` of declared payload for multi-read batches. Demand reads
    /// remain serial when fewer than two children fit. Zero bytes or a
    /// width of one disables lookahead. Warm validation is independent.
    #[must_use]
    pub fn with_cold_manifest_window(mut self, width: std::num::NonZeroUsize, bytes: u64) -> Self {
        self.cold = cold::Pool::new(width.get(), bytes);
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

    #[must_use]
    pub fn enabled(&self) -> bool {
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
            started: Instant::now(),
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
    started: Instant,
    owner: InventoryCache,
    key: Key,
    pending: OnceCell<Pending>,
}

impl Attempt {
    fn expired(&self, entry: &Entry, now: Instant) -> bool {
        self.owner
            .lifetime
            .is_some_and(|ttl| now.saturating_duration_since(entry.born) >= ttl)
    }

    fn candidate_at(&self, clock: impl FnOnce() -> Instant) -> Option<Arc<Entry>> {
        let mut index = self.owner.lock();
        let (_, entry) = index.entries.get(&self.key)?;
        if self.expired(entry, clock()) {
            index.remove(&self.key);
            index.stats.evictions = index.stats.evictions.saturating_add(1);
            return None;
        }
        Some(entry.clone())
    }

    pub(crate) fn cold_window(&self) -> Option<cold::Window<'_>> {
        self.owner.cold.as_ref().map(cold::Window::new)
    }

    /// The caller has admitted the exact metadata, pin and schema, and
    /// verified the list bytes against the witness in the cache domain.
    /// Reopen each retained path under this caller's authority in list order.
    /// `P` is the planner's own type, the same one it passed to `stage`.
    pub(crate) fn lookup<P: DeserializeOwned>(
        &self,
        driver: &StorageIo,
        mut open: impl FnMut(&str) -> Result<(StorageIo, String), StorageError>,
    ) -> Result<Option<P>, StorageError> {
        let Some(entry) = self.candidate_at(Instant::now) else {
            return Ok(None);
        };
        let checked = (|| {
            let probe = self.owner.probe;
            let checks = entry.proofs.iter().map(|proof| {
                let scoped = open(&proof.path);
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
        self.commit_at(Instant::now);
    }

    fn commit_at(mut self, clock: impl FnOnce() -> Instant) {
        let Some(pending) = self.pending.take() else {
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
                if !self.expired(&entry, clock()) && !index.entries.contains_key(&self.key) {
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
    use futures_util::TryStreamExt;
    super::ordered_checks(checks, concurrency)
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
    pub(crate) fn record(&mut self, path: &str, bytes: &[u8], metadata: ObjectMetadata) {
        if self.remaining > 0 && self.capture(path, bytes, metadata).is_none() {
            self.remaining = 0;
            self.proofs = Vec::new();
        }
    }

    fn capture(&mut self, path: &str, bytes: &[u8], metadata: ObjectMetadata) -> Option<()> {
        let tag = metadata.e_tag.filter(|s| super::store::s3_validator(s))?;
        if metadata.size != bytes.len() as u64 {
            return None;
        }
        self.remaining = self
            .remaining
            .checked_sub(size_of::<Proof>() as u64)?
            .checked_sub(tag.len() as u64)?
            .checked_sub(path.len() as u64)?;
        self.proofs.push(Proof {
            path: path.into(),
            tag: tag.into_boxed_str(),
            length: metadata.size,
            prefix: sha256(
                bytes
                    .get(..usize::try_from(self.attempt.owner.probe.bytes(metadata.size)).ok()?)?,
            ),
        });
        Some(())
    }

    pub(crate) fn stage<P: Serialize + DeserializeOwned + PartialEq>(self, plan: &P) {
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
        if serde_json::from_slice::<P>(&payload.bytes).as_ref().ok() != Some(plan) {
            return;
        }
        let entry = Entry {
            born: self.attempt.started,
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

    #[test]
    fn pinned_owner_policy_is_fixed_and_does_not_renew_or_admit_late_fills() {
        use std::time::{Duration, Instant};
        let policy = InventoryPolicy::default();
        assert_eq!(
            policy,
            InventoryPolicy {
                enabled: true,
                max_bytes: 32 << 20,
                ttl_ms: 10_000
            }
        );
        let caller = policy.with_overrides(Some(false), Some(45_000), None);
        let session = caller.with_overrides(Some(true), None, Some(256));
        assert_eq!(session.ttl_ms, 45_000);
        assert!(session.active());
        assert_eq!(session.constrained_by(policy).ttl_ms, 10_000);
        assert!(!session.constrained_by(caller).active());
        assert_eq!(session.constrained_by(policy).max_bytes, 256);
        let tighter = InventoryPolicy {
            enabled: false,
            ttl_ms: 123,
            max_bytes: 1024,
        };
        assert_eq!(policy.constrained_by(tighter), tighter);
        assert_eq!(tighter.constrained_by(policy), tighter);
        for disabled in [
            InventoryPolicy {
                enabled: false,
                ..policy
            },
            InventoryPolicy {
                ttl_ms: 0,
                ..policy
            },
            InventoryPolicy {
                max_bytes: 0,
                ..policy
            },
        ] {
            let owner = InventoryCache::from_policy(disabled, ValidationProbe::default());
            assert!(!owner.enabled());
            assert!(owner.attempt([1; 32], [2; 32], [3; 32], 5).is_none());
        }
        let cache = InventoryCache::from_policy(
            InventoryPolicy {
                ttl_ms: 25,
                ..policy
            },
            ValidationProbe::default(),
        );
        let start = || cache.attempt([1; 32], [2; 32], [3; 32], 5).unwrap();
        let now = Instant::now();
        let before = now + Duration::from_millis(24);
        let end = now + Duration::from_millis(25);
        let entry = Arc::new(Entry {
            born: now,
            plan: Box::new([]),
            proofs: Box::new([]),
            charge: 100,
        });
        let fill = start();
        assert!(fill.pending.set(Pending::Fill(entry.clone())).is_ok());
        fill.commit_at(|| before);
        let hit = start();
        assert!(hit.candidate_at(|| before).is_some());
        assert!(hit.pending.set(Pending::Hit(entry.clone())).is_ok());
        hit.commit_at(|| before);
        assert!(start().candidate_at(|| end).is_none());
        assert_eq!(cache.stats().bytes, 0);
        let slow = start();
        assert!(slow.pending.set(Pending::Fill(entry)).is_ok());
        slow.commit_at(|| end);
        assert_eq!(cache.stats().fills, 1);
        assert_eq!(cache.stats().entries, 0);
    }

    // The SDK can resume a truncated response and report only the first
    // response's object metadata. A proof must never combine these bodies.
    #[test]
    fn one_byte_proof_must_not_resume_after_headers() {
        use crate::storage::{Location, S3Options, S3RequestMeter};
        use std::io::{BufRead, BufReader};
        use std::net::{TcpListener, TcpStream};
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = server.local_addr().unwrap();
        let key = "table/manifest.avro";
        let location = Location::S3 {
            bucket: "fixture".into(),
            key: key.into(),
        };
        let s3 = S3Options {
            endpoint: Some(format!("http://{address}")),
            region: Some("us-east-1".into()),
            access_key_id: Some("fixture".into()),
            secret_access_key: Some("fixture".into()),
            path_style: true,
        };
        let meter = S3RequestMeter::default();
        let io = StorageIo::open_bound_s3_metered(&location, &s3, &meter).unwrap();
        let tag = "\"0123456789abcdeffedcba9876543210\"";
        let worker = std::thread::spawn(move || {
            for (total, body) in [(8192, ""), (8193, "O")] {
                let (mut stream, _) = server.accept().unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut request = String::new();
                while !request.ends_with("\r\n\r\n") {
                    if reader.read_line(&mut request).unwrap() == 0 {
                        assert_eq!(total, 8193);
                        return;
                    }
                }
                let request = request.to_ascii_lowercase();
                assert!(request.contains("range: bytes=0-0"));
                assert!(request.contains(&format!("if-match: {tag}")));
                write!(stream,"HTTP/1.1 206 Partial Content\r\nContent-Length: 1\r\nContent-Range: bytes 0-0/{total}\r\nETag: {tag}\r\nConnection: close\r\n\r\n{body}").unwrap();
            }
        });
        let proof = Proof {
            path: key.into(),
            tag: tag.into(),
            length: 8192,
            prefix: sha256(b"O"),
        };
        let result = io.read(proof.validate(&io, key, ValidationProbe::OneByte));
        // Wake an unused second accept without sending a request.
        drop(TcpStream::connect(address));
        worker.join().unwrap();
        assert!(result.is_err(), "inconsistent resumed length was hidden");
        assert_eq!(meter.snapshot().range_get.attempts(), 1);
    }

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
                born: Instant::now(),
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

    /// Equality after decoding decides, not whether decoding succeeded.
    #[test]
    fn a_plan_is_staged_only_when_its_stored_form_reads_back_equal() {
        #[derive(PartialEq, Debug, Default, serde::Serialize, serde::Deserialize)]
        struct Plan {
            files: Vec<String>,
            #[serde(skip)]
            local: bool,
        }
        let cache = InventoryCache::new(4096);
        let start = || cache.attempt([1; 32], [2; 32], [3; 32], 5).unwrap();
        let io = StorageIo::open_bound_s3(
            &crate::storage::Location::S3 {
                bucket: "fixture".into(),
                key: "list".into(),
            },
            &crate::storage::S3Options {
                endpoint: Some("http://127.0.0.1:9".into()),
                region: Some("us-east-1".into()),
                access_key_id: Some("fixture".into()),
                secret_access_key: Some("fixture".into()),
                path_style: true,
            },
        )
        .unwrap();
        let mut plan = Plan {
            files: vec!["a".into(), "b".into()],
            local: true,
        };
        let lossy = start();
        lossy.collect().stage(&plan);
        assert!(lossy.pending.get().is_none());
        lossy.commit();
        assert_eq!(cache.stats().entries, 0);

        plan.local = false;
        let kept = start();
        kept.collect().stage(&plan);
        kept.commit();
        let warm = start();
        let found = warm.lookup::<Plan>(&io, |path| panic!("no child to open: {path}"));
        assert_eq!(found.unwrap(), Some(plan));
        warm.commit();
        assert_eq!((cache.stats().fills, cache.stats().hits), (1, 1));

        // Bytes of another shape are a failed proof, and the entry goes.
        assert!(matches!(
            start().lookup::<u64>(&io, |_| unreachable!()),
            Err(StorageError::Precondition(_))
        ));
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().invalidations, 1);
    }

    #[test]
    #[cfg(feature = "host-integration")]
    fn cancelling_held_parallel_probes_releases_the_meter_and_candidate() {
        use crate::reuse::test_origin::{object_path, table_objects_with, LIST};
        use crate::storage::{Location, ReadCancellation, S3Options, S3RequestMeter};
        use std::{num::NonZeroUsize, time::Duration};
        let listener = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let s3 = S3Options {
            endpoint: Some(format!("http://{}", listener.server_addr())),
            region: Some("us-east-1".into()),
            access_key_id: Some("fixture".into()),
            secret_access_key: Some("fixture".into()),
            path_style: true,
        };
        let loc = Location::S3 {
            bucket: "fixture".into(),
            key: "table/list.avro".into(),
        };
        let (tx, rx) = std::sync::mpsc::sync_channel(2);
        let meter = S3RequestMeter::forwarding(tx);
        let token = ReadCancellation::default();
        let io = StorageIo::open_bound_s3_metered(&loc, &s3, &meter)
            .unwrap()
            .with_cancellation(token.clone());
        let list = crate::manifest::parse_manifest_list(&table_objects_with(9)[&object_path(LIST)])
            .unwrap();
        let cache =
            InventoryCache::new(4096).with_validation_concurrency(NonZeroUsize::new(2).unwrap());
        let attempt = cache.attempt([1; 32], [2; 32], [3; 32], 5).unwrap();
        let proofs = list
            .into_iter()
            .map(|entry| Proof {
                path: entry.manifest_path.into_boxed_str(),
                tag: "\"0123456789abcdeffedcba9876543210\"".into(),
                length: 8192,
                prefix: sha256(b"O"),
            })
            .collect();
        cache.lock().store(
            attempt.key,
            Arc::new(Entry {
                born: Instant::now(),
                proofs,
                plan: Box::new([]),
                charge: 128,
            }),
            cache.capacity,
        );
        let (done, finish) = std::sync::mpsc::channel();
        let responder = std::thread::spawn(move || {
            let one = listener
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .unwrap();
            let two = listener
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .unwrap();
            assert_ne!(one.url(), two.url());
            token.cancel();
            finish.recv_timeout(Duration::from_secs(2)).unwrap();
            assert!(listener
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .is_none());
        });
        let result = attempt.lookup::<serde_json::Value>(&io, |path| {
            Ok((
                io.clone(),
                path.strip_prefix("s3://fixture/").unwrap().to_string(),
            ))
        });
        done.send(()).unwrap();
        responder.join().unwrap();
        assert!(matches!(result, Err(StorageError::ReadInterrupted)));
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().hits, 0);
        let events = rx.try_iter().collect::<Vec<_>>();
        assert_eq!(events.len(), 2);
        assert!(events.iter().all(|event| event.status.is_none()
            && event.operation == crate::published_reader::S3Operation::RangeGet));
        assert!(!meter.attempts_lost());
        assert_eq!(meter.snapshot().range_get.unknown, 2);
        assert_eq!(meter.snapshot().range_get.in_flight, 0);
    }
}
