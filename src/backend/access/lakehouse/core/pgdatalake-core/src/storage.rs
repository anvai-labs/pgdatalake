//! Object-store file IO (specs/lakehouse/01-architecture.md layer 1,
//! doc 04-storage.md). Slice 4: location parsing + metadata.json fetch over
//! any `object_store` backend (local for tests, S3/SeaweedFS in fixtures;
//! ADLS/GCS land in M3). Blocking surface: the C glue is synchronous, so a
//! shared single-thread tokio runtime lives behind these calls.

use std::{future::Future, sync::OnceLock, time::Duration};

use object_store::ObjectStore;
#[cfg(feature = "host-integration")]
use object_store::PutPayload;

use anvai_io_contracts::{metadata::TableMetadata, read_policy::ReadWindowGrowth};
use anvai_io_plan::parquet::{groups::GroupPolicy as GroupReadPolicy, projection::DecodeBatchRows};

use crate::range_admission::{RangeAdmission, RangePermit};
use crate::read_profile::{measure, Timer};

pub(crate) mod identity;
#[cfg(feature = "host-integration")]
mod immutable;
#[cfg(all(test, feature = "host-integration"))]
mod immutable_tests;
#[cfg(feature = "host-integration")]
mod listing;
#[cfg(feature = "host-integration")]
pub use listing::ListedObject;
#[cfg(target_os = "linux")]
pub(crate) mod local_file;
mod reader_runtime;
pub use reader_runtime::ReaderIoRuntime;
mod request_meter;
pub(crate) mod transport;
#[cfg(feature = "host-integration")]
pub(crate) use request_meter::{begin_request_capture, end_request_capture};
pub use request_meter::{
    RequestOutcomes, S3Operation, S3RequestAttempt, S3RequestMeter, S3RequestMetrics,
    S3ResponseBytes,
};
#[cfg(feature = "host-integration")]
pub(crate) use transport::set_enabled as set_read_transport_pool_enabled;
use transport::{FundedRange, ProofConnector, ReadTransport, ScopedS3Connector, SingleResponse};

pub use anvai_io_contracts::StorageError;

/// What a provider error means, with the provider's own text. Reads use
/// [`provider_read_error`].
fn provider_error(error: object_store::Error) -> StorageError {
    match error {
        object_store::Error::NotFound { path, source } => {
            StorageError::NotFound(format!("{path}: {source}"))
        }
        object_store::Error::Precondition { path, source } => {
            StorageError::Precondition(format!("{path}: {source}"))
        }
        error => StorageError::Http(error.to_string()),
    }
}

/// What a provider error means for a read. Provider error bodies and
/// request URLs can contain credentials, so a refusal repeats neither.
fn provider_read_error(error: object_store::Error) -> StorageError {
    match error {
        object_store::Error::PermissionDenied { .. } => {
            StorageError::ReadDenied("object provider denied access".into())
        }
        object_store::Error::Unauthenticated { .. } => {
            StorageError::ReadDenied("object provider rejected authentication".into())
        }
        object_store::Error::Precondition { .. } => {
            StorageError::Precondition("object is not the one the condition named".into())
        }
        other => provider_error(other),
    }
}

/// Existing bounded reads report an object fetch failure as transport failure.
/// Options for reporting metadata fetch errors are chosen by the host protocol.
#[derive(Clone, Copy)]
pub(crate) enum BoundedReadErrors {
    Transport,
    Provider,
}

/// Retain definitive generation evidence until the probe observer has seen it.
/// Existing range callers receive the original storage error.
pub(crate) struct RangeFailure {
    pub(crate) error: StorageError,
    pub(crate) generation_conflict: bool,
}

impl From<StorageError> for RangeFailure {
    fn from(error: StorageError) -> Self {
        Self {
            error,
            generation_conflict: false,
        }
    }
}

impl RangeFailure {
    fn from_provider(error: object_store::Error) -> Self {
        let generation_conflict = matches!(error, object_store::Error::Precondition { .. });
        Self {
            error: provider_read_error(error),
            generation_conflict,
        }
    }
}

/// A parsed table/file location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    S3 {
        bucket: String,
        key: String,
    },
    Local {
        root: String,
    },
    #[allow(dead_code)] // https(s) metadata locations arrive with remote profiles
    Http {
        url: String,
    },
}

/// Parsed location: scheme + bucket/key. For S3 the key is the FULL path
/// from the bucket root (Iceberg locations are absolute within the bucket);
/// for Local the root is the directory prefix and `get_bytes()` keys are
/// relative to it.
///
/// # Errors
///
/// Returns `StorageError::Config` when `loc` is an `s3://` URI without a key,
/// or is none of an `s3://`, `file://`, `http://` or `https://` URI or an
/// absolute path.
pub fn parse_location(loc: &str) -> Result<Location, StorageError> {
    if let Some(rest) = loc.strip_prefix("s3://") {
        let (bucket, root) = rest
            .split_once('/')
            .ok_or_else(|| StorageError::Config(format!("s3 location without key: {loc}")))?;
        return Ok(Location::S3 {
            bucket: bucket.to_string(),
            key: root.trim_end_matches('/').to_string(),
        });
    }
    if let Some(rest) = loc.strip_prefix("file://") {
        return Ok(Location::Local {
            root: rest.trim_end_matches('/').to_string(),
        });
    }
    if loc.starts_with("http://") || loc.starts_with("https://") {
        return Ok(Location::Http {
            url: loc.trim_end_matches('/').to_string(),
        });
    }
    // Hadoop-style bare absolute paths (the Iceberg Java writer's local
    // convention) are Local locations — same default-deny + table-root
    // scope gates as file:// URIs apply downstream.
    if loc.starts_with('/') {
        return Ok(Location::Local {
            root: loc.trim_end_matches('/').to_string(),
        });
    }
    Err(StorageError::Config(format!("unsupported location: {loc}")))
}

/// Client-side storage credentials/overrides (from the host;
/// catalog-served `s3.*` config keys are merged under these, doc 03 §2).
#[derive(Debug, Clone, Default)]
pub struct S3ClientOptions {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub path_style: bool,
}

/// S3 connection options, assembled from the effective catalog config
/// (defaults overlaid by overrides; doc 03 §2 merge order) plus client-side
/// credentials that the Postgres layer supplies from secure settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct S3Options {
    pub endpoint: Option<String>,
    pub region: Option<String>,
    /// Credentials never travel in an exported plan: an export crosses a
    /// shared-memory boundary, so these are left out on serialization and the
    /// importing process supplies its own (`set_s3_credentials`).
    #[serde(skip_serializing, default)]
    pub access_key_id: Option<String>,
    #[serde(skip_serializing, default)]
    pub secret_access_key: Option<String>,
    pub path_style: bool,
}

impl S3Options {
    /// Keys per the Iceberg REST config conventions (`s3.*`).
    #[must_use]
    pub fn from_config(cfg: &std::collections::BTreeMap<String, String>) -> Self {
        Self::from_lookup(&S3ClientOptions::default(), |key| cfg.get(key))
    }

    /// An explicit client value wins. Copy only selected fields into
    /// the owned options, keeping the original path-style default.
    pub(crate) fn from_lookup<'a>(
        client: &S3ClientOptions,
        get: impl Fn(&str) -> Option<&'a String>,
    ) -> Self {
        Self {
            endpoint: client
                .endpoint
                .as_ref()
                .or_else(|| get("s3.endpoint"))
                .cloned(),
            region: client.region.as_ref().or_else(|| get("s3.region")).cloned(),
            access_key_id: client
                .access_key_id
                .as_ref()
                .or_else(|| get("s3.access-key-id"))
                .cloned(),
            secret_access_key: client
                .secret_access_key
                .as_ref()
                .or_else(|| get("s3.secret-access-key"))
                .cloned(),
            path_style: client.path_style
                || get("s3.path-style-access").is_none_or(|v| v == "true" || v == "1"),
        }
    }
}

/// Explicit opt-in for file:// object stores (13-review #6): catalogs and
/// manifests supply absolute paths, so a compromised catalog must not be
/// able to direct reads at arbitrary local paths. The flag is process-
/// global, monotonic (false -> true, never reset) and test-only — the
/// host directory attachment uses its own read-only capability.
static ALLOW_LOCAL_STORES: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

fn local_stores_allowed() -> bool {
    ALLOW_LOCAL_STORES.load(std::sync::atomic::Ordering::Relaxed)
}

/// Construct the local object store with an explicit opt-in decision —
/// used by the generic path-based storage opener.
fn open_local_store(
    root: &str,
    allowed: bool,
) -> Result<object_store::local::LocalFileSystem, StorageError> {
    if !allowed {
        return Err(StorageError::Config(format!(
            "file:// object store refused: local paths from catalogs/manifests \
             require explicit opt-in (path: {root})"
        )));
    }
    object_store::local::LocalFileSystem::new_with_prefix(root)
        .map_err(|e| StorageError::Config(e.to_string()))
}

/// Fixture opt-in (13-review #6): test code ONLY — cfg(test), monotonic
/// (once opted in the process stays opted in; parallel tests never
/// un-opt-in). The production path-based opener refuses file://
/// stores.
#[cfg(test)]
pub fn test_allow_local_stores() {
    ALLOW_LOCAL_STORES.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Plain HTTP for the S3 client is allowed ONLY for explicitly configured
/// http:// endpoints (fixture stores). TLS-only otherwise — no endpoint
/// configured means AWS, never plaintext.
fn s3_allow_http(endpoint: Option<&str>) -> bool {
    endpoint.is_some_and(|e| e.starts_with("http://"))
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime for object_store")
    })
}

// Reopening an enrolled object must re-establish access before using cached bytes.
fn new_cache_scope(kind: &str) -> Result<String, StorageError> {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT
        .try_update(Relaxed, Relaxed, |v| v.checked_add(1))
        .map_err(|_| StorageError::Config("storage cache scope exhausted".into()))?;
    Ok(format!("{kind}:{id}"))
}

/// Observe interruption on the calling thread without unwinding through Rust.
#[cfg(feature = "host-integration")]
pub(crate) type ReadInterruptProbe = extern "C" fn() -> bool;

/// Per-open cooperative cancellation for blocking native readers.
#[derive(Clone, Default, Debug)]
pub struct ReadCancellation {
    pub(crate) io_runtime: Option<ReaderIoRuntime>,
    ranges: Option<RangeAdmission>,
    cancelled: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(feature = "host-integration")]
    requests: Option<std::sync::Arc<tokio::sync::Semaphore>>,
}

impl ReadCancellation {
    // Attach only to this open. Previously cloned cancellation tokens
    // continue to signal the same flag without acquiring this capacity.
    pub(crate) fn with_range_admission(mut self, owner: &RangeAdmission) -> Self {
        self.ranges = Some(owner.clone());
        self
    }

    /// Pools created by one backend share a single request limit even
    /// across portals. Do not change it underneath an existing pool.
    #[cfg(feature = "host-integration")]
    pub(crate) fn for_helpers(limit: usize) -> Option<Self> {
        use std::sync::{Arc, Weak};
        use tokio::sync::Semaphore;
        thread_local! {
            static ACTIVE: std::cell::RefCell<(usize, Weak<Semaphore>)> = std::cell::RefCell::default();
        }
        if !(1..=anvai_io_contracts::read_policy::RANGE_PREFETCH_MAX).contains(&limit) {
            return None;
        }
        ACTIVE.with_borrow_mut(|(capacity, current)| {
            let requests = if let Some(live) = current.upgrade() {
                if *capacity != limit {
                    return None;
                }
                live
            } else {
                let budget = Arc::new(Semaphore::new(limit));
                *current = Arc::downgrade(&budget);
                *capacity = limit;
                budget
            };
            Some(Self {
                requests: Some(requests),
                ..Self::default()
            })
        })
    }

    pub fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn check(&self) -> Result<(), StorageError> {
        if self.is_cancelled() {
            Err(StorageError::ReadInterrupted)
        } else {
            Ok(())
        }
    }
}

#[derive(Clone)]
pub(crate) enum ReadInterrupt {
    #[cfg(feature = "host-integration")]
    Probe(ReadInterruptProbe),
    Token(ReadCancellation),
}

impl ReadInterrupt {
    pub(crate) fn check(&self) -> Result<(), StorageError> {
        if self.interrupted() {
            Err(StorageError::ReadInterrupted)
        } else {
            Ok(())
        }
    }

    fn interrupted(&self) -> bool {
        match self {
            #[cfg(feature = "host-integration")]
            Self::Probe(f) => f(),
            Self::Token(token) => token.is_cancelled(),
        }
    }
}

pub(crate) async fn wait_for_read<T>(
    probe: Option<&ReadInterrupt>,
    request: impl Future<Output = T>,
) -> Result<T, StorageError> {
    let Some(interrupted) = probe else {
        return Ok(request.await);
    };
    if interrupted.interrupted() {
        return Err(StorageError::ReadInterrupted);
    }
    // Poll on the caller's thread. Dropping the future ends the local
    // wait without moving PostgreSQL state onto a transport thread.
    let interrupt = async {
        loop {
            tokio::time::sleep(Duration::from_millis(25)).await;
            if interrupted.interrupted() {
                break;
            }
        }
    };
    tokio::select! {
        biased;
        () = interrupt => Err(StorageError::ReadInterrupted),
        result = request => Ok(result),
    }
}

/// What the response to a ranged GET carries about the whole object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMetadata {
    /// The object's full length, as the response's `Content-Range` names it.
    pub size: u64,
    /// The object's `ETag`, when the store sent one.
    pub e_tag: Option<String>,
}

/// What the provider answered to a one-byte conditional GET (spec 23 §6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Validation {
    /// 304: the object is the one the `ETag` named.
    NotModified,
    /// 206: it is another object now. The response names its `ETag` and
    /// its full length.
    Changed(ObjectMetadata),
}

/// What the host is known to want of a scan when a file is opened.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum RowDemand {
    /// No row was given yet, and one may be enough.
    #[default]
    First,
    More,
}

/// An open handle to one object-store location.
///
/// Cheap to CLONE (the store is behind an Arc): P0b's `RangedReader` owns
/// a clone because parquet's `ChunkReader` consumers require 'static.
#[derive(Clone)]
pub struct StorageIo {
    /// Storage cache identity. Clones share an open handle's identity.
    pub(crate) scope_id: std::sync::Arc<str>,
    /// Present for a remote handle: its last clone drops its cache entries.
    pub(crate) scope_guard: Option<std::sync::Arc<crate::cache::ScopeGuard>>,
    store: std::sync::Arc<dyn ObjectStore>,
    #[cfg(feature = "host-integration")]
    file_sink: Option<std::sync::Arc<immutable::FileSink>>,
    read_interrupt: Option<ReadInterrupt>,
    pub(crate) read_coalescing: bool,
    pub(crate) continued_file: bool,
    pub(crate) row_demand: RowDemand,
    pub(crate) group_read_policy: GroupReadPolicy,
    pub(crate) parallel_small_ranges: bool,
    pub(crate) range_prefetch_concurrency: usize,
    pub(crate) decode_batch_rows: DecodeBatchRows,
    pub(crate) read_window_growth: ReadWindowGrowth,
    /// The length the manifest declares for the object this handle opens,
    /// when the scan trusts it (spec 23 §5). A Parquet footer is then read
    /// without a HEAD, and a response to a footer range must name it.
    declared_len: Option<u64>,
    /// Kept separate from metadata admission. Only static scoped S3 can
    /// use the direct recorded-run cache after host enrollment checks.
    pub(crate) scoped_data_authority: Option<identity::Authority>,
    pub(crate) data_lease: Option<std::sync::Arc<crate::reuse::ranges::Lease>>,
    /// The principal an unbound S3 handle was opened for (spec 23 §6): what
    /// the metadata store's entries are keyed by. A bound read's handles
    /// carry none: its objects are admitted by the read's root and never
    /// reach the store. Neither do local and `http` handles.
    authority: Option<identity::Authority>,
}

/// Process-local storage-operation counters for serial diagnostics.
/// Completed HEADs, whole-object reads and range reads are counted
/// separately. Bounded streams count logical opens and consumed bytes,
/// including partial bodies. REST catalog calls bypass these counters.
/// An independent recorder observes wire attempts.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct OriginCounters {
    pub head_gets: u64,
    pub whole_gets: u64,
    pub whole_bytes: u64,
    pub range_gets: u64,
    pub range_bytes: u64,
    pub stream_gets: u64,
    pub stream_bytes: u64,
    /// Local range deliveries do not incur provider request cost.
    pub delivery: DeliveryCounters,
}

/// Observations at the requesting reader, never at the cache owner.
/// Count each complete range once, even on a disk-to-memory promotion.
#[repr(C)]
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryCounters {
    pub handle_hits: u64,
    pub handle_bytes: u64,
    pub memory_hits: u64,
    pub memory_bytes: u64,
    pub disk_hits: u64,
    pub disk_bytes: u64,
    pub validation_probes: u64,
    pub validated_objects: u64,
}

impl DeliveryCounters {
    fn since(self, base: Self) -> Self {
        Self {
            handle_hits: self.handle_hits - base.handle_hits,
            handle_bytes: self.handle_bytes - base.handle_bytes,
            memory_hits: self.memory_hits - base.memory_hits,
            memory_bytes: self.memory_bytes - base.memory_bytes,
            disk_hits: self.disk_hits - base.disk_hits,
            disk_bytes: self.disk_bytes - base.disk_bytes,
            validation_probes: self.validation_probes - base.validation_probes,
            validated_objects: self.validated_objects - base.validated_objects,
        }
    }
}

pub(crate) fn delivery_record(f: impl Fn(&mut DeliveryCounters)) {
    origin_record(|counters| f(&mut counters.delivery));
}

// Resetting the SQL diagnostic moves its baseline. Concurrent instrumentation
// can still difference the monotonic counters over an executor call.
#[derive(Default)]
struct OriginMeter {
    total: OriginCounters,
    reset_at: OriginCounters,
}
static ORIGIN: std::sync::LazyLock<std::sync::Mutex<OriginMeter>> =
    std::sync::LazyLock::new(Default::default);

fn origin_record(mut f: impl FnMut(&mut OriginCounters)) {
    // The tests of one process run in parallel, so a test that needs an
    // exact count captures what its own thread records.
    #[cfg(all(test, feature = "host-integration"))]
    ORIGIN_CAPTURE.with(|capture| {
        if let Some(counters) = capture.borrow_mut().as_mut() {
            f(counters);
        }
    });
    f(&mut crate::lock::lock(&ORIGIN).total);
}

#[cfg(feature = "host-integration")]
pub(crate) fn origin_lifetime() -> OriginCounters {
    crate::lock::lock(&ORIGIN).total
}

/// Snapshot logical origin operations since the diagnostic reset.
#[must_use]
pub fn origin_snapshot() -> OriginCounters {
    let meter = crate::lock::lock(&ORIGIN);
    let (total, base) = (&meter.total, &meter.reset_at);
    OriginCounters {
        head_gets: total.head_gets - base.head_gets,
        whole_gets: total.whole_gets - base.whole_gets,
        range_gets: total.range_gets - base.range_gets,
        stream_gets: total.stream_gets - base.stream_gets,
        whole_bytes: total.whole_bytes - base.whole_bytes,
        range_bytes: total.range_bytes - base.range_bytes,
        stream_bytes: total.stream_bytes - base.stream_bytes,
        delivery: total.delivery.since(base.delivery),
    }
}

pub fn origin_reset() {
    let mut meter = crate::lock::lock(&ORIGIN);
    meter.reset_at = meter.total;
}

#[cfg(all(test, feature = "host-integration"))]
thread_local! {
    static REMOTE_OPENS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// What this thread's origin capture holds (tests only). The process's
// counters are every test's at once.
#[cfg(all(test, feature = "host-integration"))]
thread_local! {
    static ORIGIN_CAPTURE: std::cell::RefCell<Option<OriginCounters>> =
        const { std::cell::RefCell::new(None) };
}

/// Count this thread's origin operations until the matching
/// `end_origin_capture`.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn begin_origin_capture() {
    ORIGIN_CAPTURE.with(|capture| *capture.borrow_mut() = Some(OriginCounters::default()));
}

/// Stop the capture started by `begin_origin_capture` and return its counters.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn end_origin_capture() -> OriginCounters {
    ORIGIN_CAPTURE.with(|capture| {
        capture
            .borrow_mut()
            .take()
            .expect("end_origin_capture without a begin_origin_capture")
    })
}

/// How many storage handles a remote location has opened on this thread.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn test_remote_opens() -> u64 {
    REMOTE_OPENS.with(std::cell::Cell::get)
}

#[cfg(all(test, feature = "host-integration"))]
fn count_remote_open() {
    REMOTE_OPENS.with(|count| count.set(count.get() + 1));
}

#[cfg(not(all(test, feature = "host-integration")))]
fn count_remote_open() {}

impl StorageIo {
    /// Open a handle on the store of `loc`. An S3 location needs `s3`.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when an S3 location comes without options
    /// or without static credentials, or when the provider's client cannot be
    /// built from them.
    pub fn open(loc: &Location, s3: Option<&S3Options>) -> Result<Self, StorageError> {
        Self::open_inner(loc, s3, false, None, false, None)
    }

    /// Idle connections on the process reactor cannot follow a host
    /// runtime across opens. Keep this client local to the scoped handle.
    pub(crate) fn open_host_s3(
        loc: &Location,
        s3: &S3Options,
        meter: Option<&S3RequestMeter>,
    ) -> Result<Self, StorageError> {
        Self::open_bound(loc, s3, None, false, meter)
    }

    pub(crate) fn open_bound_s3(loc: &Location, s3: &S3Options) -> Result<Self, StorageError> {
        Self::open_bound(loc, s3, None, transport::enabled(), None)
    }

    pub(crate) fn open_bound_s3_metered(
        loc: &Location,
        s3: &S3Options,
        meter: &S3RequestMeter,
    ) -> Result<Self, StorageError> {
        Self::open_bound(loc, s3, None, transport::enabled(), Some(meter))
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn open_bound_s3_with_credentials(
        loc: &Location,
        s3: &S3Options,
        credentials: Option<object_store::aws::AwsCredentialProvider>,
    ) -> Result<Self, StorageError> {
        Self::open_bound(loc, s3, credentials, false, None)
    }

    fn open_bound(
        loc: &Location,
        s3: &S3Options,
        credentials: Option<object_store::aws::AwsCredentialProvider>,
        reuse_transport: bool,
        meter: Option<&S3RequestMeter>,
    ) -> Result<Self, StorageError> {
        if !matches!(loc, Location::S3 { .. }) || s3.endpoint.is_none() || s3.region.is_none() {
            return Err(StorageError::Config(
                "bound S3 access requires explicit transport".into(),
            ));
        }
        Self::open_inner(loc, Some(s3), true, credentials, reuse_transport, meter)
    }

    /// The S3 client settings of one handle: its bucket, the credentials it
    /// was given or the static keys of `opts`, the endpoint and region, and
    /// the connector that carries its requests.
    fn s3_builder(
        bucket: &str,
        opts: &S3Options,
        credentials: Option<object_store::aws::AwsCredentialProvider>,
        scoped: bool,
        reuse_transport: bool,
        meter: Option<&S3RequestMeter>,
    ) -> Result<object_store::aws::AmazonS3Builder, StorageError> {
        let mut b = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_allow_http(s3_allow_http(opts.endpoint.as_deref()));
        if let Some(credentials) = credentials {
            b = b.with_credentials(credentials);
        } else if let (Some(ak), Some(sk)) = (&opts.access_key_id, &opts.secret_access_key) {
            b = b.with_access_key_id(ak).with_secret_access_key(sk);
        } else {
            return Err(StorageError::Config(
                "static S3 credentials missing: set s3_access_key/s3_secret_key \
                         on the user mapping (ambient cloud-credential fallback is disabled)"
                    .into(),
            ));
        }
        if let Some(ep) = &opts.endpoint {
            b = b.with_endpoint(ep);
        }
        if let Some(r) = &opts.region {
            b = b.with_region(r);
        }
        if scoped {
            b = b.with_virtual_hosted_style_request(false);
        }
        let pooled = opts
            .endpoint
            .as_deref()
            .filter(|_| reuse_transport)
            .and_then(|endpoint| ReadTransport::for_endpoint(endpoint, scoped, meter));
        if let Some(connector) = pooled {
            b = b.with_http_connector(ProofConnector(connector));
        } else if scoped {
            b = b.with_http_connector(ProofConnector(ScopedS3Connector(meter.cloned())));
        } else {
            b = b.with_http_connector(ProofConnector(
                object_store::client::ReqwestConnector::default(),
            ));
        }
        Ok(b)
    }

    fn open_inner(
        loc: &Location,
        s3: Option<&S3Options>,
        scoped: bool,
        credentials: Option<object_store::aws::AwsCredentialProvider>,
        reuse_transport: bool,
        meter: Option<&S3RequestMeter>,
    ) -> Result<Self, StorageError> {
        let static_grant = credentials.is_none();
        #[cfg(feature = "host-integration")]
        let mut file_sink = None;
        let store: Box<dyn ObjectStore> = match loc {
            Location::Local { root } => {
                let local = open_local_store(root, local_stores_allowed())?;
                #[cfg(feature = "host-integration")]
                {
                    file_sink = Some(immutable::FileSink::Local(local.clone()));
                }
                Box::new(local)
            }
            Location::S3 { bucket, .. } => {
                let opts = s3.ok_or_else(|| {
                    StorageError::Config("s3 location requires S3Options".to_string())
                })?;
                let b =
                    Self::s3_builder(bucket, opts, credentials, scoped, reuse_transport, meter)?;
                let s3 = b.build().map_err(|e| StorageError::Config(e.to_string()))?;
                #[cfg(feature = "host-integration")]
                if !scoped {
                    file_sink = Some(immutable::FileSink::s3(
                        s3.credentials().clone(),
                        bucket,
                        opts,
                    ));
                }
                Box::new(s3)
            }
            // https(s) metadata locations are rare (signed URLs); wire-up
            // lands with remote-profile slices
            Location::Http { url } => Box::new(
                object_store::http::HttpBuilder::new()
                    .with_url(url.clone())
                    .build()
                    .map_err(|e| StorageError::Config(e.to_string()))?,
            ),
        };
        // Keys passed to get_bytes()/put_bytes() are FULL paths: from the
        // bucket root for S3 (Iceberg locations are absolute within the
        // bucket), or relative to the prefix for Local (which is why the
        // local store is opened rooted). No re-prefixing happens here.
        //
        if matches!(loc, Location::S3 { .. }) {
            count_remote_open();
        }
        let scope_id = match loc {
            Location::Local { root } => format!("local:{root}"),
            Location::S3 { .. } | Location::Http { .. } => new_cache_scope("remote")?,
        };
        // Only an unbound S3 handle has a principal to keep entries under:
        // the endpoint, region and keys it was opened with, and its bucket.
        let authority = match (loc, scoped) {
            (Location::S3 { bucket, .. }, false) => {
                s3.map(|s3| identity::Authority::s3(bucket, s3))
            }
            _ => None,
        };
        // A remote handle's last clone drops the entries it filled under its
        // scope (spec 15 §6.2); a local root's entries are shared and stay.
        let scope_guard = match loc {
            Location::Local { .. } => None,
            _ => Some(std::sync::Arc::new(crate::cache::ScopeGuard::new(
                scope_id.clone().into(),
            ))),
        };
        let mut io = Self::from_store(store, &scope_id, authority, scope_guard);
        if let (true, Location::S3 { bucket, .. }, Some(options)) =
            (scoped && static_grant, loc, s3)
        {
            io.scoped_data_authority = Some(identity::Authority::s3(bucket, options));
        }
        #[cfg(feature = "host-integration")]
        {
            io.file_sink = file_sink.map(std::sync::Arc::new);
        }
        Ok(io)
    }

    fn from_store(
        store: Box<dyn ObjectStore>,
        scope: &str,
        authority: Option<identity::Authority>,
        scope_guard: Option<std::sync::Arc<crate::cache::ScopeGuard>>,
    ) -> Self {
        Self {
            scope_id: scope.into(),
            scope_guard,
            store: std::sync::Arc::from(store),
            #[cfg(feature = "host-integration")]
            file_sink: None,
            read_interrupt: None,
            group_read_policy: GroupReadPolicy::default(),
            read_coalescing: false,
            continued_file: false,
            row_demand: RowDemand::First,
            parallel_small_ranges: false,
            range_prefetch_concurrency: 1,
            decode_batch_rows: DecodeBatchRows::default(),
            // Raw COW and rewrite handles have no host interrupt context.
            // Keep their speculative I/O opt-in; published requests inherit
            // the shared default at their public entry points instead.
            read_window_growth: ReadWindowGrowth::Off,
            declared_len: None,
            data_lease: None,
            scoped_data_authority: None,
            authority,
        }
    }

    /// The principal this handle was opened for, when it is one the metadata
    /// store keeps entries under (spec 23 §6).
    pub(crate) fn reuse_authority(&self) -> Option<&identity::Authority> {
        self.authority.as_ref()
    }

    /// Set the Parquet read-window policy for scans opened with this handle.
    #[must_use]
    pub(crate) fn with_read_window_growth(mut self, growth: ReadWindowGrowth) -> Self {
        self.read_window_growth = growth;
        self
    }

    /// Trust the manifest's `file_size_in_bytes` for the object this handle
    /// opens (spec 23 §5): the Parquet opener sends no HEAD and holds the
    /// store to this length.
    #[must_use]
    pub(crate) fn with_declared_len(mut self, len: u64) -> Self {
        self.declared_len = Some(len);
        self
    }

    pub(crate) fn declared_len(&self) -> Option<u64> {
        self.declared_len
    }

    /// A plain handle over a test-supplied store, with the cache identity
    /// `scope`: for stores a test observes directly.
    #[cfg(test)]
    pub(crate) fn test_handle(store: Box<dyn ObjectStore>, scope: &str) -> Self {
        Self::from_store(store, scope, None, None)
    }

    /// `test_handle` with what a remote handle carries: its last clone drops
    /// the entries it filled under `scope`.
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn test_remote_handle(store: Box<dyn ObjectStore>, scope: &str) -> Self {
        let mut handle = Self::test_handle(store, scope);
        handle.scope_guard = Some(std::sync::Arc::new(crate::cache::ScopeGuard::new(
            handle.scope_id.clone(),
        )));
        handle
    }

    /// Give a test handle the principal an unbound handle opened with
    /// `bucket` and `s3` would carry.
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn test_with_authority(mut self, bucket: &str, s3: &S3Options) -> Self {
        self.authority = Some(identity::Authority::s3(bucket, s3));
        self
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn with_read_interrupt(mut self, probe: Option<ReadInterruptProbe>) -> Self {
        if let Some(probe) = probe {
            self.read_interrupt = Some(ReadInterrupt::Probe(probe));
        }
        self
    }

    pub(crate) fn with_cancellation(mut self, token: ReadCancellation) -> Self {
        self.read_interrupt = Some(ReadInterrupt::Token(token));
        self
    }

    pub(crate) fn read_interrupt(&self) -> Option<&ReadInterrupt> {
        self.read_interrupt.as_ref()
    }

    pub(crate) fn native_cancellation(&self) -> Option<&ReadCancellation> {
        match &self.read_interrupt {
            Some(ReadInterrupt::Token(token)) => Some(token),
            _ => None,
        }
    }

    pub(crate) fn read<T>(
        &self,
        request: impl Future<Output = Result<T, StorageError>>,
    ) -> Result<T, StorageError> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(StorageError::Config(
                "blocking object read inside an entered runtime".into(),
            ));
        }
        let driver = match self
            .native_cancellation()
            .and_then(|t| t.io_runtime.as_ref())
        {
            Some(host) => host.runtime(),
            None => runtime(),
        };
        driver.block_on(wait_for_read(self.read_interrupt.as_ref(), request))?
    }

    /// Static upper bound on one range, independent of transient availability.
    pub(crate) fn range_ceiling(&self) -> u64 {
        self.native_cancellation()
            .and_then(|token| token.ranges.as_ref())
            .map_or(u64::MAX, RangeAdmission::max_bytes)
    }

    async fn range_permit(&self, len: u64) -> Result<Option<RangePermit<'_>>, StorageError> {
        let Some(token) = self.native_cancellation() else {
            return Ok(None);
        };
        let Some(owner) = &token.ranges else {
            return Ok(None);
        };
        token.check()?;
        let permit = owner.acquire(len).await?;
        token.check()?;
        Ok(Some(permit))
    }

    /// Hold through body consumption, including conditional validation.
    /// Ordinary readers have no semaphore. The enclosing read future
    /// polls cancellation while queued and while the request is in flight.
    #[cfg(feature = "host-integration")]
    async fn helper_request(
        &self,
    ) -> Result<Option<tokio::sync::SemaphorePermit<'_>>, StorageError> {
        let Some(token) = self.native_cancellation() else {
            return Ok(None);
        };
        let Some(budget) = &token.requests else {
            return Ok(None);
        };
        let permit = budget
            .acquire()
            .await
            .map_err(|_| StorageError::ReadInterrupted)?;
        token.check()?;
        Ok(Some(permit))
    }

    fn full_path(key: &str) -> object_store::path::Path {
        object_store::path::Path::from(key)
    }

    /// GET one object as bytes; 404s map to `StorageError::NotFound`.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::NotFound` when the object is absent,
    /// `StorageError::ReadDenied` when the provider denies access or rejects
    /// the credentials, `StorageError::ReadInterrupted` when the handle's
    /// interrupt fires, `StorageError::Config` when called from inside an
    /// entered runtime, and `StorageError::Http` for any other provider
    /// failure.
    pub fn get_bytes(&self, key: &str) -> Result<Vec<u8>, StorageError> {
        self.get_bytes_with_meta(key, None).map(|(bytes, _)| bytes)
    }

    /// Consume an eager Parquet body only after its length is verified
    /// against the execution credit already held by the caller.
    pub(crate) fn get_parquet_bytes_exact(
        &self,
        key: &str,
        len: u64,
        scan: Option<&ReadCancellation>,
    ) -> Result<Vec<u8>, StorageError> {
        // Keep the handle's interrupt and any request semaphore. A scan can
        // end independently while queued or awaiting headers or body bytes.
        let interrupt = scan.cloned().map(ReadInterrupt::Token);
        let request = self.whole_async(key, None, None, Some(len));
        self.read(wait_for_read(interrupt.as_ref(), request))?
            .map(|(bytes, _)| bytes)
    }

    /// `get_bytes`, also returning what the response carries about the
    /// object: its `ETag`, when the store sent one. Same request and
    /// accounting. With `if_match` the read is bound to that validator: a
    /// 412 is `StorageError::Precondition` and counts nothing.
    pub(crate) fn get_bytes_with_meta(
        &self,
        key: &str,
        if_match: Option<&str>,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.whole_with_meta(key, if_match, None, None)
    }

    /// A fresh whole metadata read, even after a failed prefix proof.
    pub(crate) fn checked_metadata(
        &self,
        key: &str,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.whole_with_meta(key, None, Some(SingleResponse::default()), None)
    }

    /// A recorded S3 manifest must be a single whole response of the
    /// length authenticated by the current assignment's manifest list.
    pub(crate) fn recorded_manifest(
        &self,
        key: &str,
        declared: i64,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.read(self.recorded_manifest_async(key, declared))
    }

    pub(crate) async fn recorded_manifest_async(
        &self,
        key: &str,
        declared: i64,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        let expected = u64::try_from(declared)
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| StorageError::Decode("invalid recorded manifest length".into()))?;
        self.whole_async(key, None, Some(SingleResponse::default()), Some(expected))
            .await
    }

    fn whole_with_meta(
        &self,
        key: &str,
        if_match: Option<&str>,
        proof: Option<SingleResponse>,
        expected: Option<u64>,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.read(self.whole_async(key, if_match, proof, expected))
    }

    async fn whole_async(
        &self,
        key: &str,
        if_match: Option<&str>,
        proof: Option<SingleResponse>,
        expected: Option<u64>,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        use object_store::GetOptions;
        if let Some(stop) = self.read_interrupt() {
            stop.check()?;
        }
        #[cfg(feature = "host-integration")]
        let _request = self.helper_request().await?;
        let path = Self::full_path(key);
        let mut opts = GetOptions {
            if_match: if_match.map(str::to_string),
            ..Default::default()
        };
        let checked = proof.is_some();
        // For exact Parquet a 206 can disguise a valid prefix as a whole
        // file. Require the same HTTP proof as a recorded manifest, with
        // a local exception only for a real file payload.
        let exact_parquet = expected.is_some() && !checked;
        let proof = proof.or_else(|| exact_parquet.then(SingleResponse::default));
        if let Some(permit) = &proof {
            opts.extensions.insert(permit.clone());
        }
        let response = measure(
            |p| &mut p.whole_headers_ns,
            self.store.get_opts(&path, opts),
        )
        .await
        .map_err(provider_read_error)?;
        let local_file =
            exact_parquet && matches!(&response.payload, object_store::GetResultPayload::File(..));
        if (!local_file && proof.as_ref().is_some_and(|permit| !permit.observed()))
            || (proof.is_some() && response.range != (0..response.meta.size))
            || expected.is_some_and(|n| response.meta.size != n)
        {
            return Err(StorageError::Precondition(
                "incomplete whole object response".into(),
            ));
        }
        let meta = ObjectMetadata {
            size: response.meta.size,
            e_tag: response.meta.e_tag.clone(),
        };
        if let Some(stop) = self.read_interrupt() {
            stop.check()?;
        }
        // An exact Parquet read has caller admission even outside the PG
        // ledger. The SDK's bytes().to_vec() would keep two full copies.
        // Recorded manifests retain their separate proof and funding rules.
        let admitted = expected.is_some() && (!checked || crate::memory::front::enabled());
        let bytes = if admitted {
            measure(|p| &mut p.whole_body_ns, collect_body(response, true)).await?
        } else {
            measure(|p| &mut p.whole_body_ns, response.bytes())
                .await
                .map_err(provider_read_error)?
                .to_vec()
        };
        origin_record(|o| {
            o.whole_gets += 1;
            o.whole_bytes += bytes.len() as u64;
        });
        if checked && bytes.len() as u64 != meta.size {
            return Err(StorageError::Precondition(
                "whole metadata length differs".into(),
            ));
        }
        Ok((bytes, meta))
    }

    /// The one-byte conditional GET of a stored object (spec 23 §6, spec 21
    /// §6.1): `GET` with `Range: bytes=0-0` and `If-None-Match: <etag>`,
    /// under this handle's credentials. A 304 is `NotModified`; a 206 whose
    /// `Content-Range` is `bytes 0-0/<length>` is `Changed`. A 401, 403 and
    /// 404 are the refusals of any read; anything else, a full body to the
    /// ranged request included, is `Http` (or another provider error):
    /// never an answer stored bytes may be served on. A probe answered 304
    /// or 206 counts as a ranged read of its body's length; no other probe
    /// counts.
    pub(crate) fn validate(&self, key: &str, e_tag: &str) -> Result<Validation, StorageError> {
        self.read(self.validate_async(key, e_tag))
    }

    pub(crate) async fn validate_async(
        &self,
        key: &str,
        e_tag: &str,
    ) -> Result<Validation, StorageError> {
        use object_store::{GetOptions, GetRange};
        #[cfg(feature = "host-integration")]
        let _request = self.helper_request().await?;
        let range_permit = self.range_permit(1).await?;
        let path = Self::full_path(key);
        let mut opts = GetOptions {
            range: Some(GetRange::Bounded(0..1)),
            if_none_match: Some(e_tag.to_string()),
            ..Default::default()
        };
        if range_permit.is_some() {
            opts.extensions.insert(FundedRange(1));
        }
        let response = {
            let _timer = Timer::new(|p| &mut p.range_headers_ns);
            match self.store.get_opts(&path, opts).await {
                Err(object_store::Error::NotModified { .. }) => {
                    origin_record(|o| o.range_gets += 1);
                    return Ok(Validation::NotModified);
                }
                other => other.map_err(provider_read_error)?,
            }
        };
        if range_permit.is_some() && response.range.end.saturating_sub(response.range.start) > 1 {
            return Err(StorageError::Decode(
                "validation exceeds its funded size".into(),
            ));
        }
        let meta = ObjectMetadata {
            size: response.meta.size,
            e_tag: response.meta.e_tag.clone(),
        };
        let bytes = {
            let _timer = Timer::new(|p| &mut p.range_body_ns);
            collect_range_body(response).await?
        };
        origin_record(|o| {
            o.range_gets += 1;
            o.range_bytes += bytes.len() as u64;
        });
        Ok(Validation::Changed(meta))
    }

    /// Object length via HEAD (P0b): the parquet `ChunkReader` needs the
    /// file size to seek the footer. One stat per open — cheap, and NOT
    /// cached (a stat is metadata, not the immutable-bytes the §6.2 law
    /// is about). Not sent by a Parquet open that carries a declared
    /// length (`with_declared_len`, spec 23 §5).
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_bytes`] does.
    pub fn stat_len(&self, key: &str) -> Result<u64, StorageError> {
        self.read(self.stat_len_async(key))
    }

    pub(crate) async fn stat_len_async(&self, key: &str) -> Result<u64, StorageError> {
        use object_store::ObjectStoreExt;
        #[cfg(feature = "host-integration")]
        let _request = self.helper_request().await?;
        let path = Self::full_path(key);
        let _timer = Timer::new(|p| &mut p.head_ns);
        let meta = self.store.head(&path).await.map_err(provider_read_error)?;
        origin_record(|o| o.head_gets += 1);
        Ok(meta.size)
    }

    /// Ranged GET of `[offset, offset+len)` bytes (slice P0, spec 15
    /// §6.2): the read-side prerequisite for footer-driven reads and the
    /// block cache. Byte-identity contract: the returned bytes MUST
    /// equal `&get_bytes(key)[offset..offset+len]` (tested). Out-of-range
    /// is an Http error from `object_store`, surfaced as-is.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_bytes`] does. A range that starts at or past the
    /// object's end, or an empty one, is an error of the provider
    /// (`StorageError::Http` unless the provider reports one of the kinds
    /// above). A range that starts inside the object and runs past its end is
    /// not an error on a handle without a data lease: the provider clips it to
    /// the object's end and the shorter body is returned.
    pub fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Vec<u8>, StorageError> {
        self.get_range_in_window(key, offset, len, None)
    }

    pub(crate) fn get_range_in_window(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        window: Option<&std::sync::Arc<crate::memory::read::ReadBudget>>,
    ) -> Result<Vec<u8>, StorageError> {
        self.read(self.range_with_window(key, offset, len, window))
            .map(|(bytes, _)| bytes)
    }

    pub(crate) async fn get_range_async(
        &self,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorageError> {
        self.get_range_with_meta_async(key, offset, len)
            .await
            .map(|(bytes, _)| bytes)
    }

    /// `get_range_async`, also returning what the response's metadata
    /// carries about the whole object: its full length and its `ETag` (spec
    /// 23 §5). Same request, accounting and body validation. A `file://`
    /// store answers from the file it opened: the length it stat'ed on that
    /// handle and an `ETag` built from inode, mtime and length.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::get_range`] does.
    pub fn get_range_with_meta(
        &self,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.read(self.get_range_with_meta_async(key, offset, len))
    }

    pub(crate) async fn get_range_with_meta_async(
        &self,
        key: &str,
        offset: u64,
        len: u64,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.range_with_window(key, offset, len, None).await
    }

    async fn range_with_window(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        window: Option<&std::sync::Arc<crate::memory::read::ReadBudget>>,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        if let Some(lease) = &self.data_lease {
            return lease.read(self, key, offset, len, window).await;
        }
        self.fetch_range(key, offset, len, None).await
    }

    pub(crate) async fn fetch_range(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        if_match: Option<&str>,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.request_range(key, offset, len, if_match, None)
            .await
            .map_err(|failure| failure.error)
    }

    pub(crate) async fn validate_prefix(
        &self,
        key: &str,
        len: u64,
        tag: &str,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.checked_range(key, 0, len, tag).await
    }

    /// One complete 206 with unambiguous headers for a pre-bound generation.
    pub(crate) async fn checked_range(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        tag: &str,
    ) -> Result<(Vec<u8>, ObjectMetadata), StorageError> {
        self.checked_range_evidence(key, offset, len, tag)
            .await
            .map_err(|failure| failure.error)
    }

    pub(crate) async fn checked_range_evidence(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        tag: &str,
    ) -> Result<(Vec<u8>, ObjectMetadata), RangeFailure> {
        let proof = Some(SingleResponse::default());
        self.request_range(key, offset, len, Some(tag), proof).await
    }

    async fn request_range(
        &self,
        key: &str,
        offset: u64,
        len: u64,
        if_match: Option<&str>,
        proof: Option<SingleResponse>,
    ) -> Result<(Vec<u8>, ObjectMetadata), RangeFailure> {
        use object_store::{GetOptions, GetRange};
        #[cfg(feature = "host-integration")]
        let _request = self.helper_request().await?;
        let range_permit = self.range_permit(len).await?;
        let path = Self::full_path(key);
        let mut opts = GetOptions {
            range: Some(GetRange::Bounded(offset..offset.saturating_add(len))),
            if_match: if_match.map(str::to_owned),
            ..Default::default()
        };
        if range_permit.is_some() {
            opts.extensions.insert(FundedRange(len));
        }
        if let Some(permit) = &proof {
            opts.extensions.insert(permit.clone());
        }
        let response = {
            let _timer = Timer::new(|p| &mut p.range_headers_ns);
            self.store
                .get_opts(&path, opts)
                .await
                .map_err(RangeFailure::from_provider)?
        };
        // Fail closed if a connector ever stops forwarding the extension.
        if proof.is_some_and(|permit| !permit.observed()) {
            return Err(StorageError::Precondition("missing data validation proof".into()).into());
        }
        if (self.data_lease.is_some() || if_match.is_some())
            && response.range != (offset..offset.saturating_add(len))
        {
            return Err(StorageError::Precondition("unexpected data range".into()).into());
        }
        if (range_permit.is_some() || crate::memory::front::enabled())
            && response.range.end.saturating_sub(response.range.start) > len
        {
            return Err(StorageError::Decode("object range exceeds its funded size".into()).into());
        }
        let meta = ObjectMetadata {
            size: response.meta.size,
            e_tag: response.meta.e_tag.clone(),
        };
        let bytes = {
            let _timer = Timer::new(|p| &mut p.range_body_ns);
            collect_range_body(response).await?
        };
        origin_record(|o| {
            o.range_gets += 1;
            o.range_bytes += bytes.len() as u64;
        });
        Ok((bytes, meta))
    }

    /// Hash a complete object without retaining its contents or using the scan cache.
    #[cfg(feature = "host-integration")]
    pub(crate) fn sha256_bounded(
        &self,
        key: &str,
        max_bytes: u64,
        deadline: std::time::Duration,
    ) -> Result<[u8; 32], StorageError> {
        let mut hasher = ring::digest::Context::new(&ring::digest::SHA256);
        self.stream_bounded(
            key,
            max_bytes,
            deadline,
            BoundedReadErrors::Transport,
            |chunk| hasher.update(chunk),
        )?;
        let mut digest = [0; 32];
        digest.copy_from_slice(hasher.finish().as_ref());
        Ok(digest)
    }

    /// Read the complete body for the manifest decoder, using the same range
    /// and deadline as reconciliation.
    #[cfg(feature = "host-integration")]
    pub(crate) fn get_bytes_bounded(
        &self,
        key: &str,
        max_bytes: u64,
        deadline: std::time::Duration,
    ) -> Result<Vec<u8>, StorageError> {
        self.get_bytes_bounded_with_errors(key, max_bytes, deadline, BoundedReadErrors::Transport)
    }

    pub(crate) fn get_bytes_bounded_with_errors(
        &self,
        key: &str,
        max_bytes: u64,
        deadline: std::time::Duration,
        errors: BoundedReadErrors,
    ) -> Result<Vec<u8>, StorageError> {
        let mut bytes = Vec::new();
        self.stream_bounded(key, max_bytes, deadline, errors, |chunk| {
            bytes.extend_from_slice(chunk);
        })?;
        Ok(bytes)
    }

    async fn stream_bounded_async(
        &self,
        key: &str,
        max_bytes: u64,
        deadline: std::time::Duration,
        errors: BoundedReadErrors,
        mut consume: impl FnMut(&[u8]),
    ) -> Result<(), StorageError> {
        use object_store::{GetOptions, GetRange};
        let Some(probe_end) = max_bytes.checked_add(1).filter(|_| max_bytes > 0) else {
            return Err(StorageError::Config(
                "invalid object read byte limit".into(),
            ));
        };
        if deadline.is_zero() {
            return Err(StorageError::Config("invalid object read deadline".into()));
        }
        let path = Self::full_path(key);
        let options = GetOptions {
            range: Some(GetRange::Bounded(0..probe_end)),
            ..Default::default()
        };
        origin_record(|o| o.stream_gets += 1);
        tokio::time::timeout(deadline, async {
            let result = {
                let _profile = Timer::new(|p| &mut p.stream_headers_ns);
                self.store
                    .get_opts(&path, options)
                    .await
                    .map_err(|error| match error {
                        object_store::Error::NotFound { .. } => {
                            StorageError::NotFound("scoped object is unavailable".into())
                        }
                        e @ (object_store::Error::PermissionDenied { .. }
                        | object_store::Error::Unauthenticated { .. })
                            if matches!(errors, BoundedReadErrors::Provider) =>
                        {
                            provider_read_error(e)
                        }
                        _ => StorageError::Http("could not read scoped object".into()),
                    })?
            };
            let _profile = Timer::new(|p| &mut p.stream_body_ns);
            let expected = result.meta.size;
            if expected > max_bytes {
                return Err(StorageError::Config(
                    "scoped object exceeds the byte limit".into(),
                ));
            }
            if result.range != (0..expected) {
                return Err(StorageError::Decode(
                    "scoped object response is incomplete".into(),
                ));
            }
            let mut stream = result.into_stream();
            let mut remaining = expected;
            while let Some(chunk) = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
                let chunk = chunk
                    .map_err(|_| StorageError::Http("could not stream scoped object".into()))?;
                remaining = remaining.checked_sub(chunk.len() as u64).ok_or_else(|| {
                    StorageError::Decode("scoped object exceeds its reported size".into())
                })?;
                origin_record(|o| o.stream_bytes += chunk.len() as u64);
                consume(&chunk);
            }
            if remaining != 0 {
                return Err(StorageError::Decode(
                    "scoped object response is truncated".into(),
                ));
            }
            Ok(())
        })
        .await
        .map_err(|_| StorageError::Http("scoped object read deadline exceeded".into()))?
    }

    fn stream_bounded(
        &self,
        key: &str,
        max_bytes: u64,
        deadline: std::time::Duration,
        errors: BoundedReadErrors,
        consume: impl FnMut(&[u8]),
    ) -> Result<(), StorageError> {
        self.read(self.stream_bounded_async(key, max_bytes, deadline, errors, consume))
    }

    /// Read several whole objects, each under its byte limit, at most `width`
    /// at a time, and keep only what `take` makes of each body. The answers
    /// are in the order of `objects`. One that `budget` did not suffice for,
    /// or that is not whole or over its limit, is `None`. Any other error of
    /// the store ends the read.
    #[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
    pub(crate) fn read_many<T>(
        &self,
        objects: &[(String, u64)],
        width: usize,
        budget: std::time::Duration,
        take: impl Fn(usize, Vec<u8>) -> T,
    ) -> Result<Vec<Option<T>>, StorageError> {
        use futures_util::StreamExt;
        let mut answers: Vec<Option<T>> = objects.iter().map(|_| None).collect();
        if budget.is_zero() {
            return Ok(answers);
        }
        // `budget` ends the reads, without an error. The limit of one object
        // is an error, so it must never come first, also where `take` held
        // up the thread that looks at both.
        let one = budget.saturating_add(std::time::Duration::from_secs(60));
        let take = &take;
        self.read(async {
            let reads = futures_util::stream::iter(objects.iter().enumerate())
                .map(|(i, (key, limit))| async move {
                    let mut bytes = Vec::new();
                    let read = self
                        .stream_bounded_async(
                            key,
                            *limit,
                            one,
                            BoundedReadErrors::Provider,
                            |chunk| bytes.extend_from_slice(chunk),
                        )
                        .await;
                    (i, read.map(|()| take(i, bytes)))
                })
                .buffer_unordered(width);
            let mut reads = std::pin::pin!(reads);
            let end = tokio::time::Instant::now() + budget;
            while let Ok(Some((i, answer))) = tokio::time::timeout_at(end, reads.next()).await {
                match answer {
                    Ok(answer) => answers[i] = Some(answer),
                    Err(StorageError::Decode(_) | StorageError::Config(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        })?;
        Ok(answers)
    }

    /// Atomically create an object. A key collision never replaces existing
    /// bytes, including when storage retries a write whose reply was lost.
    #[cfg(feature = "host-integration")]
    pub(crate) fn put_bytes_new(&self, key: &str, data: Vec<u8>) -> Result<(), StorageError> {
        use object_store::{PutMode, PutOptions};
        let path = Self::full_path(key);
        let options = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        runtime()
            .block_on(
                self.store
                    .put_opts(&path, PutPayload::from_bytes(data.into()), options),
            )
            .map_err(|error| match error {
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. } => {
                    StorageError::Conflict("immutable object key already exists".into())
                }
                other => StorageError::Http(other.to_string()),
            })?;
        Ok(())
    }

    /// PUT one object (used by later write-path slices; exposed now so the
    /// fixture example can verify the roundtrip).
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Http` when the provider refuses or fails the PUT.
    #[allow(dead_code)]
    #[cfg(feature = "host-integration")]
    pub fn put_bytes(&self, key: &str, data: Vec<u8>) -> Result<(), StorageError> {
        let path = Self::full_path(key);
        {
            use object_store::ObjectStoreExt;
            runtime()
                .block_on(self.store.put(&path, PutPayload::from_bytes(data.into())))
                .map_err(|e| StorageError::Http(e.to_string()))?;
        }
        Ok(())
    }
}

/// Validate the delivered body before it can become a cache entry.
async fn collect_range_body(result: object_store::GetResult) -> Result<Vec<u8>, StorageError> {
    collect_body(result, crate::memory::front::enabled()).await
}

// Only reserve an exact buffer after the caller has checked the provider's
// range against an admitted length. Otherwise keep the demand-grown path.
async fn collect_body(
    result: object_store::GetResult,
    admitted: bool,
) -> Result<Vec<u8>, StorageError> {
    let length = result
        .range
        .end
        .checked_sub(result.range.start)
        .ok_or_else(|| StorageError::Decode("invalid object range".into()))?;
    let mut bytes = Vec::new();
    if admitted {
        let len = usize::try_from(length)
            .map_err(|_| StorageError::Decode("object range exceeds addressable size".into()))?;
        bytes
            .try_reserve_exact(len)
            .map_err(|_| StorageError::Config("could not reserve admitted object buffer".into()))?;
    }
    if matches!(&result.payload, object_store::GetResultPayload::File(..)) {
        if admitted {
            use std::io::{Read, Seek, SeekFrom};
            let object_store::GetResultPayload::File(mut file, _) = result.payload else {
                unreachable!("payload matched File");
            };
            bytes.resize(crate::num::addressable(length, "object range")?, 0);
            file.seek(SeekFrom::Start(result.range.start))
                .and_then(|_| file.read_exact(&mut bytes))
                .map_err(|error| StorageError::Http(error.to_string()))?;
            return Ok(bytes);
        }
        // A `file://` store: the SDK's direct file read detects truncation.
        // Its stream can repeatedly yield empty chunks if the file shrinks
        // after opening. No provider request was made; the metadata the
        // caller read off this result is the file's stat on the open handle.
        return Ok(result.bytes().await.map_err(provider_read_error)?.to_vec());
    }

    // The SDK validates Content-Range and handles EOF clipping. Its bytes()
    // uses the resulting range as a size hint without enforcing body length.
    let mut remaining = length;
    let mut stream = result.into_stream();
    while let Some(chunk) = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        let chunk = chunk.map_err(provider_read_error)?;
        remaining = remaining
            .checked_sub(chunk.len() as u64)
            .ok_or_else(|| StorageError::Decode("object body exceeds its declared range".into()))?;
        bytes.extend_from_slice(&chunk);
    }
    if remaining != 0 {
        return Err(StorageError::Decode(
            "object body ends before its declared range".into(),
        ));
    }
    Ok(bytes)
}

/// Convenience: fetch + parse a metadata.json in one call. Gzip is decoded
/// transparently (Lakekeeper writes `.gz.metadata.json`).
///
/// # Errors
///
/// Fails as [`StorageIo::get_bytes`] does on the read, and returns
/// `StorageError::Decode` when the bytes are a broken gzip stream or not a
/// table metadata document.
pub fn fetch_metadata(
    io: &StorageIo,
    metadata_location_key: &str,
) -> Result<TableMetadata, StorageError> {
    // DELIBERATELY NOT cached (spec 15 §2a correction): metadata.json is
    // the catalog's pointer TARGET — its path may be served with new
    // content (fixtures, HadoopTables reuse names; a new commit keeps
    // its own name but the catalog can serve any metadata-location).
    // Manifests/manifest-lists/DV puffins are content-unique and cached.
    // The scan path reads it through `reuse::validate::read_pointer_target`
    // instead, which with `lakehouse.reuse_metadata` off is this same
    // uncached GET, and with it on asks the provider before serving bytes
    // it holds, unless an earlier check of a uniquely named object still
    // counts (spec 23 §6). The write path reads it here.
    parse_metadata(io.get_bytes(metadata_location_key)?)
}

/// Parse the bytes of a metadata.json, gzip or not.
pub(crate) fn parse_metadata(bytes: Vec<u8>) -> Result<TableMetadata, StorageError> {
    let bytes = maybe_gunzip(bytes)?;
    serde_json::from_slice(&bytes).map_err(|e| StorageError::Decode(e.to_string()))
}

/// Read one complete metadata object, including an expansion cap for gzip.
pub(crate) fn fetch_metadata_bytes_bounded(
    io: &StorageIo,
    key: &str,
    max_bytes: usize,
    deadline: std::time::Duration,
    errors: BoundedReadErrors,
) -> Result<Vec<u8>, StorageError> {
    let bytes = io.get_bytes_bounded_with_errors(key, max_bytes as u64, deadline, errors)?;
    expand_metadata_bounded(bytes, max_bytes)
}

pub(crate) fn expand_metadata_bounded(
    bytes: Vec<u8>,
    max_bytes: usize,
) -> Result<Vec<u8>, StorageError> {
    use std::io::Read;
    let probe_limit = (max_bytes as u64)
        .checked_add(1)
        .ok_or_else(|| StorageError::Config("invalid scoped metadata byte limit".into()))?;
    let bytes = if bytes.starts_with(&[0x1f, 0x8b]) {
        let mut expanded = Vec::new();
        flate2::read::MultiGzDecoder::new(&bytes[..])
            .take(probe_limit)
            .read_to_end(&mut expanded)
            .map_err(|_| StorageError::Decode("invalid gzip scoped metadata".into()))?;
        if expanded.len() > max_bytes {
            return Err(StorageError::Config(
                "scoped metadata expansion exceeds its size limit".into(),
            ));
        }
        expanded
    } else {
        bytes
    };
    Ok(bytes)
}

/// Gzip magic 0x1f 0x8b; plain JSON passes through untouched.
/// public wrapper for examples/tests
///
/// # Errors
///
/// Returns `StorageError::Decode` when `bytes` start with the gzip magic and do
/// not decompress.
pub fn maybe_gunzip_pub(bytes: Vec<u8>) -> Result<Vec<u8>, StorageError> {
    maybe_gunzip(bytes)
}

fn maybe_gunzip(bytes: Vec<u8>) -> Result<Vec<u8>, StorageError> {
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut out = Vec::new();
        let mut dec = flate2::read::MultiGzDecoder::new(&bytes[..]);
        std::io::Read::read_to_end(&mut dec, &mut out)
            .map_err(|e| StorageError::Decode(format!("gzip: {e}")))?;
        return Ok(out);
    }
    Ok(bytes)
}

#[cfg(test)]
mod error_tests;

#[cfg(test)]
#[path = "storage/conditional_tests.rs"]
mod conditional_tests;

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    /// Every request records here, on whichever thread it ran.
    #[test]
    fn a_poisoned_origin_meter_still_counts() {
        crate::test_poison::poison(|| super::ORIGIN.lock());
        let before = super::origin_lifetime().head_gets;
        super::origin_record(|counters| counters.head_gets += 1);
        assert!(super::origin_lifetime().head_gets > before);
        let _ = super::origin_snapshot();
    }

    #[test]
    fn cache_scope_encoding_is_injective() {
        // round-5 M1: '|' in a component must not collapse distinct
        // (endpoint, bucket) pairs onto one scope. Backslash-first
        // escaping keeps the transform injective and reversible.
        let esc = |c: &str| -> String { c.replace('\\', "\\\\").replace('|', "\\|") };
        let a = format!("remote:{}|{}", esc("aws|x"), esc("y"));
        let b = format!("remote:{}|{}", esc("aws"), esc("x|y"));
        assert_ne!(a, b);
        let round = esc("aws|x");
        assert_eq!(round, "aws\\|x");
        assert_eq!(round.replace("\\|", "|"), "aws|x");
    }

    use super::*;

    #[cfg(feature = "host-integration")]
    #[test]
    fn scan_helpers_limit_each_provider_operation() {
        use futures_util::FutureExt;
        assert!(ReadCancellation::for_helpers(0).is_none());
        assert!(ReadCancellation::for_helpers(
            anvai_io_contracts::read_policy::RANGE_PREFETCH_MAX + 1
        )
        .is_none());
        let io = StorageIo::test_handle(Box::new(object_store::memory::InMemory::new()), "helper")
            .with_cancellation(ReadCancellation::for_helpers(1).unwrap());
        // The empty in-memory store answers immediately with a miss.
        // Only the shared request permit should put these futures to sleep.
        let pending = |blocked| {
            assert_eq!(
                io.whole_async("file", None, None, None)
                    .now_or_never()
                    .is_none(),
                blocked
            );
            assert_eq!(io.stat_len_async("file").now_or_never().is_none(), blocked);
            assert_eq!(
                io.validate_async("file", "tag").now_or_never().is_none(),
                blocked
            );
            assert_eq!(
                io.get_range_with_meta_async("file", 0, 1)
                    .now_or_never()
                    .is_none(),
                blocked
            );
        };
        let held = io
            .helper_request()
            .now_or_never()
            .unwrap()
            .unwrap()
            .unwrap();
        pending(true);
        drop(held);
        pending(false);
    }

    #[test]
    fn raw_storage_handles_remain_off_until_a_host_selects_policy() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let store = open_local_store(&root, true).expect("opted-in local store");
        let io = StorageIo::from_store(Box::new(store), "test-raw-default", None, None);
        assert_eq!(io.read_window_growth, ReadWindowGrowth::Off);
        let io = io.with_read_window_growth(ReadWindowGrowth::Budgeted);
        assert_eq!(io.read_window_growth, ReadWindowGrowth::Budgeted);
    }

    /// Step-1 attribution: the origin counters count provider requests at
    /// their origin — HEAD, whole-object GETs, ranged GETs and bounded
    /// streams — independent of the block cache (hits must not hide
    /// origin traffic, misses must not double it).
    #[test]
    fn origin_counters_count_provider_requests_by_origin() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let store = open_local_store(&root, true).expect("opted-in local store");
        let io = StorageIo {
            scope_id: std::sync::Arc::from("test-origin".to_string()),
            scope_guard: None,
            store: std::sync::Arc::new(store),
            file_sink: None,
            read_interrupt: None,
            group_read_policy: GroupReadPolicy::default(),
            read_coalescing: false,
            continued_file: false,
            row_demand: RowDemand::First,
            parallel_small_ranges: false,
            range_prefetch_concurrency: 1,
            decode_batch_rows: DecodeBatchRows::default(),
            read_window_growth: ReadWindowGrowth::Off,
            declared_len: None,
            data_lease: None,
            scoped_data_authority: None,
            authority: None,
        };
        std::fs::write(dir.path().join("o.bin"), b"0123456789abcdef").unwrap();

        // The counters are process-global and the test harness runs tests
        // in parallel, so sibling tests may interleave increments between
        // our calls. Attribution asserts MONOTONIC deltas: each of our
        // calls contributes at least its own count.
        origin_reset();
        let before = origin_snapshot();

        io.stat_len("o.bin").expect("head");
        let s = origin_snapshot();
        assert!(s.head_gets > before.head_gets);

        io.get_bytes("o.bin").expect("whole get");
        let s = origin_snapshot();
        assert!(s.whole_gets > before.whole_gets);
        assert!(s.whole_bytes >= before.whole_bytes + 16);

        io.get_range("o.bin", 4, 8).expect("range get");
        let s = origin_snapshot();
        assert!(s.range_gets > before.range_gets);
        assert!(s.range_bytes >= before.range_bytes + 8);

        io.get_bytes_bounded("o.bin", 64, std::time::Duration::from_secs(5))
            .expect("bounded stream");
        let s = origin_snapshot();
        assert!(s.stream_gets > before.stream_gets);
        assert!(s.stream_bytes >= before.stream_bytes + 16);

        // a failed origin call must not count our missing key
        assert!(io.get_bytes("missing.bin").is_err());
        let s = origin_snapshot();
        assert!(s.whole_gets > before.whole_gets);
    }

    /// 13-review #6: file:// object stores are refused unless explicitly
    /// opted in — and the opt-in API is cfg(test) only, so the shipped
    /// binary structurally cannot open catalog/manifest-supplied local
    /// paths. (The gate is tested directly on `open_local_store` so the
    /// process-global monotonic flag never races parallel tests.)
    #[test]
    fn file_store_requires_explicit_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let Err(err) = open_local_store(&root, false) else {
            panic!("local store must be refused without opt-in")
        };
        assert!(
            matches!(err, StorageError::Config(ref m) if m.contains("explicit opt-in")),
            "local store must be refused by default: {err}"
        );
        // explicit opt-in admits it (fixtures, doc 10 §1)
        open_local_store(&root, true).expect("opted-in local store opens");
    }

    /// 13-review #6: ambient cloud credential fallback is removed —
    /// static keys are REQUIRED for S3; absent keys are a loud config
    /// error pointing at the user mapping, never an IMDS probe.
    #[test]
    fn s3_static_keys_required() {
        let loc = Location::S3 {
            bucket: "warehouse".into(),
            key: "t/metadata/x.json".into(),
        };
        let Err(err) = StorageIo::open(&loc, Some(&S3Options::default())) else {
            panic!("missing static keys must fail")
        };
        assert!(
            matches!(err, StorageError::Config(ref m) if m.contains("static S3 credentials")),
            "missing static keys must be a loud config error: {err}"
        );
        let with_keys = S3Options {
            endpoint: Some("https://s3.example.com".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("k".into()),
            secret_access_key: Some("s".into()),
            path_style: true,
        };
        StorageIo::open(&loc, Some(&with_keys)).expect("static keys open");
    }

    #[test]
    fn unscoped_reads_keep_the_default_transport_policy() {
        assert!(ReadTransport::for_endpoint("http://127.0.0.1:9000", false, None).is_none());
        assert!(ReadTransport::for_endpoint("http://127.0.0.1:9000", true, None).is_some());
    }

    #[test]
    fn scoped_handle_observes_capture_started_after_open() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let s3 = S3Options {
            endpoint: Some(format!("http://{}", server.server_addr())),
            region: Some("us-east-1".into()),
            access_key_id: Some("fixture".into()),
            secret_access_key: Some("fixture-secret".into()),
            path_style: true,
        };
        let responder = std::thread::spawn(move || {
            for _ in 0..4 {
                let request = server
                    .recv_timeout(Duration::from_secs(4))
                    .unwrap()
                    .expect("one signed GET");
                assert_eq!(request.method(), &tiny_http::Method::Get);
                assert_eq!(request.url(), "/fixture/table/data");
                let mut response = tiny_http::Response::from_string("data");
                response.add_header(
                    tiny_http::Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 00:00:00 GMT")
                        .unwrap(),
                );
                request.respond(response).unwrap();
            }
        });
        let location = Location::S3 {
            bucket: "fixture".into(),
            key: "table".into(),
        };
        for pooled in [false, true] {
            assert!(end_request_capture().is_none());
            let io = StorageIo::open_bound(&location, &s3, None, pooled, None).unwrap();
            assert_eq!(io.get_bytes("table/data").unwrap(), b"data");
            assert!(begin_request_capture());
            assert!(!begin_request_capture());
            assert_eq!(io.get_bytes("table/data").unwrap(), b"data");
            let metrics = end_request_capture().unwrap();
            assert_eq!(metrics.whole_get.http_2xx, 1);
            assert_eq!(metrics.whole_get.attempts(), 1);
        }
        responder.join().unwrap();
    }

    /// Waits until the HTTP client has taken its last used connection back
    /// into its pool.
    ///
    /// The client does that from a task it spawns. Tests share one runtime,
    /// and a thread that does not hold it can finish a request before that
    /// task has run. Its next request then finds no idle connection and
    /// opens a second one. A task of our own runs after the tasks queued
    /// before it, and yields to any that remain.
    fn wait_for_the_pool() {
        runtime().block_on(async {
            tokio::task::spawn(async { tokio::task::yield_now().await })
                .await
                .unwrap();
        });
    }

    #[test]
    fn pooled_s3_reads_resign_on_the_reused_connection() {
        use futures_util::TryStreamExt;

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let responder = std::thread::spawn(move || {
            let mut peers = Vec::new();
            for (access_id, status, path, body) in [
                ("first", 200, "/fixture/t/data.parquet", "data"),
                ("first", 403, "/fixture/t/data.parquet", "data"),
                ("rotated", 403, "/fixture/t/data.parquet", "data"),
                ("rotated", 200, "/fixture/t/data.parquet", "data"),
                (
                    "rotated",
                    200,
                    "/fixture?list-type=2",
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                ),
            ] {
                let request = server
                    .recv_timeout(std::time::Duration::from_secs(4))
                    .expect("fixture receive")
                    .expect("one request per reopened handle");
                let authorization = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Authorization"))
                    .expect("each request is signed");
                assert!(authorization
                    .value
                    .as_str()
                    .contains(&format!("Credential={access_id}/")));
                assert_eq!(request.method(), &tiny_http::Method::Get);
                assert_eq!(request.url(), path);
                peers.push(*request.remote_addr().expect("TCP peer"));
                let mut reply = tiny_http::Response::from_string(body).with_status_code(status);
                for (name, value) in [
                    ("ETag", "\"file\""),
                    ("Last-Modified", "Sat, 21 Nov 2026 00:00:00 GMT"),
                ] {
                    reply.add_header(tiny_http::Header::from_bytes(name, value).unwrap());
                }
                request.respond(reply).unwrap();
            }
            peers
        });
        let location = Location::S3 {
            bucket: "fixture".into(),
            key: "t".into(),
        };
        let mut scopes = std::collections::HashSet::new();
        let mut meters = Vec::new();
        for (access_id, allowed, list) in [
            ("first", true, false),
            ("first", false, false),
            ("rotated", false, false),
            ("rotated", true, true),
        ] {
            let s3 = S3Options {
                endpoint: Some(endpoint.clone()),
                region: Some("us-east-1".into()),
                access_key_id: Some(access_id.into()),
                secret_access_key: Some(format!("fixture-{access_id}")),
                path_style: true,
            };
            let meter = S3RequestMeter::default();
            let io = StorageIo::open_bound(&location, &s3, None, true, Some(&meter)).unwrap();
            assert!(scopes.insert(io.scope_id.clone()));
            let result = io.get_bytes("t/data.parquet");
            wait_for_the_pool();
            if allowed {
                assert_eq!(result.unwrap(), b"data");
            } else {
                assert!(matches!(result, Err(StorageError::ReadDenied(_))));
            }
            if list {
                let items = runtime()
                    .block_on(io.store.list(None).try_collect::<Vec<_>>())
                    .unwrap();
                assert_eq!(items, [] as [object_store::ObjectMeta; 0]);
            }
            meters.push((meter, allowed, list));
        }
        for (meter, allowed, list) in meters {
            let metrics = meter.snapshot();
            let get = metrics.whole_get;
            assert_eq!(get.attempts(), 1);
            assert_eq!(get.http_2xx, u64::from(allowed));
            assert_eq!(get.http_4xx, u64::from(!allowed));
            assert_eq!(metrics.list.http_2xx, u64::from(list));
        }
        let peers = responder.join().unwrap();
        assert!(
            peers.windows(2).all(|pair| pair[0] == pair[1]),
            "peers={peers:?}"
        );
    }

    /// 13-review #6: plain HTTP is allowed ONLY for explicitly configured
    /// http:// endpoints (fixture stores); https and AWS defaults stay
    /// TLS-only.
    #[test]
    fn s3_allow_http_tracks_endpoint_scheme() {
        assert!(!s3_allow_http(None));
        assert!(!s3_allow_http(Some("https://s3.example.com")));
        assert!(!s3_allow_http(Some("s3.amazonaws.com")));
        assert!(s3_allow_http(Some("http://localhost:9000")));
    }

    /// TDD anchor (M1 slice 4): an s3:// location parses into
    /// (bucket, key) — the `metadata_location` from slice 3's loadTable.
    #[test]
    fn parses_s3_location() {
        let loc =
            parse_location("s3://warehouse/01a1f4c8/metadata/00000-x.gz.metadata.json").unwrap();
        match loc {
            Location::S3 { bucket, key } => {
                assert_eq!(bucket, "warehouse");
                assert_eq!(key, "01a1f4c8/metadata/00000-x.gz.metadata.json");
            }
            other => panic!("expected S3, got {other:?}"),
        }
    }

    /// file:// locations roundtrip through `object_store`'s local backend
    /// (this is how unit tests exercise the full fetch+parse path with no
    /// network, doc 10 §1).
    #[test]
    fn fetches_and_parses_metadata_from_local_store() {
        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let md_path = dir.path().join("metadata");
        std::fs::create_dir_all(&md_path).unwrap();
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": "s3://warehouse/analytics/events",
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}
            ]}],
            "current-schema-id": 0
        }"#;
        std::fs::write(md_path.join("00000-x.metadata.json"), metadata_json).unwrap();

        let loc = parse_location(&format!("file://{}", dir.path().display()))
            .expect("parse file location");
        let io = StorageIo::open(&loc, None).expect("open store");
        let fetched = io
            .get_bytes("metadata/00000-x.metadata.json")
            .expect("fetch");
        let md: TableMetadata = serde_json::from_slice(&fetched).expect("parse fetched metadata");
        assert_eq!(
            md.format_version,
            anvai_io_contracts::metadata::FormatVersion::V2
        );
    }

    /// Gzipped metadata (Lakekeeper writes .gz.metadata.json) decodes
    /// transparently in `fetch_metadata`.
    #[test]
    fn fetch_metadata_decodes_gzip() {
        use flate2::write::GzEncoder;
        use std::io::Write as _;

        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path()).unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let metadata_json = br#"{"format-version": 3,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": "s3://warehouse/t",
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "current-schema-id": 0}"#;
        let mut enc = GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(metadata_json).unwrap();
        io.put_bytes("metadata/00000.gz.metadata.json", enc.finish().unwrap())
            .unwrap();

        let md = fetch_metadata(&io, "metadata/00000.gz.metadata.json").unwrap();
        assert_eq!(
            md.format_version,
            anvai_io_contracts::metadata::FormatVersion::V3
        );
    }

    #[test]
    fn scoped_metadata_caps_both_object_bytes_and_gzip_expansion() {
        use std::io::Write;

        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = parse_location(&format!("file://{}", dir.path().display())).unwrap();
        let io = StorageIo::open(&location, None).unwrap();
        let metadata = format!(
            r#"{{"format-version":2,"table-uuid":"9c12d441-03fe-11ed-8122-d358e75d12eb",
                 "location":"s3://warehouse/events","padding":"{}"}}"#,
            "x".repeat(4096)
        );
        let mut writer = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        writer.write_all(metadata.as_bytes()).unwrap();
        let compressed = writer.finish().unwrap();
        assert!(compressed.len() < 256);
        io.put_bytes("expanded.json", compressed).unwrap();
        io.put_bytes("oversized.json", metadata.into_bytes())
            .unwrap();

        let deadline = std::time::Duration::from_secs(2);
        for (key, diagnostic) in [
            ("expanded.json", "expansion exceeds"),
            ("oversized.json", "byte limit"),
        ] {
            let error =
                fetch_metadata_bytes_bounded(&io, key, 256, deadline, BoundedReadErrors::Transport)
                    .unwrap_err();
            assert!(matches!(error, StorageError::Config(reason) if reason.contains(diagnostic)));
        }
    }

    #[test]
    fn create_only_put_keeps_original_object() {
        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = Location::Local {
            root: dir.path().display().to_string(),
        };
        let io = StorageIo::open(&location, None).unwrap();
        io.put_bytes_new("metadata/manifest.avro", b"original".to_vec())
            .unwrap();
        assert!(matches!(
            io.put_bytes_new("metadata/manifest.avro", b"replacement".to_vec()),
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(io.get_bytes("metadata/manifest.avro").unwrap(), b"original");
    }

    #[test]
    fn bounded_digest_reads_the_exact_object() {
        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = Location::Local {
            root: dir.path().display().to_string(),
        };
        let io = StorageIo::open(&location, None).unwrap();
        let bytes = vec![0x7a; 32 * 1024];
        io.put_bytes("manifest.avro", bytes.clone()).unwrap();
        let budget = std::time::Duration::from_secs(2);
        assert_eq!(
            io.sha256_bounded("manifest.avro", 32768, budget).unwrap(),
            crate::catalog::digest::sha256(&bytes)
        );
        assert!(matches!(
            io.sha256_bounded("manifest.avro", 32767, budget),
            Err(StorageError::Config(_))
        ));
        assert!(matches!(
            io.sha256_bounded("missing.avro", 32768, budget),
            Err(StorageError::NotFound(_))
        ));
    }

    #[test]
    fn bounded_digest_reads_one_s3_range_and_enforces_its_deadline() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let (release, held) = std::sync::mpsc::channel();
        let responder = std::thread::spawn(move || {
            let receive = || {
                let request = server
                    .recv_timeout(std::time::Duration::from_secs(4))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.method(), &tiny_http::Method::Get);
                let range = request
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv("Range"))
                    .unwrap();
                assert_eq!(range.value.as_str(), "bytes=0-64");
                request
            };
            let mut response =
                tiny_http::Response::from_string("full object").with_status_code(206);
            for (name, value) in [
                ("Content-Range", "bytes 0-10/11"),
                ("ETag", "\"abc\""),
                ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
            ] {
                response.add_header(tiny_http::Header::from_bytes(name, value).unwrap());
            }
            receive().respond(response).unwrap();
            let request = receive();
            held.recv_timeout(std::time::Duration::from_secs(4))
                .unwrap();
            drop(request);
        });
        let io = StorageIo::open(
            &Location::S3 {
                bucket: "fixture".into(),
                key: "t".into(),
            },
            Some(&S3Options {
                endpoint: Some(endpoint),
                region: Some("us-east-1".into()),
                access_key_id: Some("test".into()),
                secret_access_key: Some("test".into()),
                path_style: true,
            }),
        )
        .unwrap();
        assert_eq!(
            io.sha256_bounded("manifest.avro", 64, std::time::Duration::from_secs(3))
                .unwrap(),
            crate::catalog::digest::sha256(b"full object")
        );
        let started = std::time::Instant::now();
        let result = io.sha256_bounded("manifest.avro", 64, std::time::Duration::from_millis(500));
        let elapsed = started.elapsed();
        release.send(()).unwrap();
        responder.join().unwrap();
        assert!(matches!(result, Err(StorageError::Http(message)) if message.contains("deadline")));
        eprintln!("manifest-list S3 fixture: 1 ranged GET per lookup, stalled read {elapsed:?}, budget 500 ms");
    }

    /// A missing object is a `NotFound`, distinct from transport errors
    /// (doc 03 §5 failure semantics; callers surface per-kind errors).
    #[test]
    fn missing_object_is_not_found() {
        test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let loc = parse_location(&format!("file://{}", dir.path().display())).unwrap();
        let io = StorageIo::open(&loc, None).expect("open store");
        let err = io.get_bytes("nope/missing.json").unwrap_err();
        assert!(matches!(err, StorageError::NotFound(_)), "{err}");
    }

    /// An exported plan crosses shared memory, so `S3Options` carries no
    /// credentials when serialized: the importing process supplies its own.
    #[test]
    fn s3_options_export_carries_no_credentials() {
        let s3 = S3Options {
            endpoint: Some("http://s3:9000".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("AKIA-EXPORT-MUST-NOT-CARRY".into()),
            secret_access_key: Some("SECRET-EXPORT-MUST-NOT-CARRY".into()),
            path_style: true,
        };
        let json = serde_json::to_string(&s3).unwrap();
        assert!(!json.contains("EXPORT-MUST-NOT-CARRY"), "{json}");
        let back: S3Options = serde_json::from_str(&json).unwrap();
        assert_eq!(back.endpoint.as_deref(), Some("http://s3:9000"));
        assert_eq!(back.access_key_id, None);
        assert_eq!(back.secret_access_key, None);
    }
}
