//! Blocking Rust reader for enrolled Iceberg v2 and v3 snapshots. Each scan establishes its
//! own authority, and the first read of every object reaches the provider: through a handle
//! of its own, or through a clone of the scan's one handle under the statement scope (spec
//! 23 §4). Hosts supply their transport fields and evaluate residual predicates.

mod admission;
pub mod catalog_run;
mod join_build;
// Only Linux reads a local table.
#[cfg(all(test, target_os = "linux"))]
mod late_tests;
#[cfg(all(test, target_os = "linux"))]
mod position_delete_tests;
pub(crate) mod pruning;
pub use join_build::{IntegerBuildEvent, PartitionedIntegerBuild};
pub(crate) use pruning::IntegerBuildDomain;
pub use pruning::{IntegerComparison, IntegerCondition, IntegerPredicate, IntegerSet};
pub mod finite;
#[cfg(target_os = "linux")]
pub mod local_run;
pub mod run;
pub mod s3_run;
pub mod workers;

use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    ops::Range,
    sync::Arc,
};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use crate::catalog::metadata::{FormatVersion, IcebergType, Schema as IcebergSchema};
use crate::late_coverage::LateCoverage;
pub use crate::late_coverage::{KeyOrder, NO_CUTOFF, TOP_KEYS_MAX};
use crate::parquet::ParquetRows;
pub use crate::parquet::{
    DecodeBatchRows, PgDatalakeReduction as MembershipReduction,
    PgDatalakeReductionDecline as MembershipDecline, ReadWindowGrowth,
};
pub use crate::range_admission::{RangeAdmission, RangeStats};
use crate::read_binding::{checked_endpoint, PgDatalakeReadStatus};
use crate::read_binding::{
    PreparedReadPlan, ReadBinding, ReadError, ReadTaskOptions, TaskOpenError,
};
pub use crate::read_controls::ReadProfileV1;
pub use crate::read_parallel::FileOpenStats;
use crate::read_parallel::{FileOpenQueue, Lookahead};
pub use crate::read_policy::{ReadPolicy, ReadPreferences};
pub use crate::read_tile::{ReadTileCoverage, ReadTileLimits};
pub use crate::retained_batch::port::{Credit, CreditClass, CreditUnavailable, HostGrant};
use crate::retained_batch::RetainedBatchBudget;
pub use crate::retained_batch::{
    ReaderAdmission, RetainedBatch, RetainedBatchError, VisibleBatchStats,
};
use crate::storage::S3ClientOptions;
use crate::storage::{BoundedReadErrors, ReadInterrupt, StorageError};
pub use crate::storage::{
    ReadCancellation, ReaderIoRuntime, S3Operation, S3RequestAttempt, S3RequestMeter,
    S3RequestMetrics, S3ResponseBytes,
};
use crate::visit_order::{task_at, VisitOrder};

/// Locally trusted binding. The host authenticates its caller and chooses the enrolled
/// routes, root and credentials applicable to that caller.
pub struct PublishedTable {
    binding: ReadBinding,
    storage_endpoint: String,
    catalog_identity: [u8; 32],
}

/// Enrollment supplied by the operator. The catalog and object endpoints are fixed together.
pub struct PublishedTableConfig {
    pub table_uuid: String,
    pub storage_root: String,
    pub catalog_prefix: String,
    pub signing_region: String,
    pub catalog_endpoint: String,
    pub storage_endpoint: String,
}

/// Host-selected static grant for one open of this table.
pub struct StorageCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
}

/// One exact-pin request. IDs name the selected snapshot's fields in output order.
/// Include every field needed by host-side residuals, even when it is hidden from end users.
pub struct VisibleScanRequest<'a> {
    pub snapshot_id: i64,
    pub field_ids: &'a [i64],
    pub max_outstanding_batches: usize,
    pub max_retained_bytes: usize,
    /// Cancels admission. `PublishedTable::open` also uses it for serial pulls.
    pub cancellation: ReadCancellation,
    pub read_window_growth: ReadWindowGrowth,
}

impl<'a> VisibleScanRequest<'a> {
    #[must_use]
    pub fn new(
        snapshot_id: i64,
        field_ids: &'a [i64],
        max_outstanding_batches: usize,
        max_retained_bytes: usize,
    ) -> Self {
        Self {
            snapshot_id,
            field_ids,
            max_outstanding_batches,
            max_retained_bytes,
            cancellation: ReadCancellation::default(),
            read_window_growth: ReadWindowGrowth::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum VisibleReadError {
    PermissionDenied(String),
    BindingChanged(String),
    PinUnavailable(String),
    CatalogNotFound(String),
    Unavailable(String),
    Unsupported(String),
    Storage(StorageError),
    Resource(RetainedBatchError),
}

impl fmt::Display for VisibleReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PermissionDenied(detail)
            | Self::BindingChanged(detail)
            | Self::PinUnavailable(detail)
            | Self::CatalogNotFound(detail)
            | Self::Unavailable(detail)
            | Self::Unsupported(detail) => f.write_str(detail),
            Self::Storage(error) => error.fmt(f),
            Self::Resource(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for VisibleReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::Resource(error) => Some(error),
            _ => None,
        }
    }
}

impl From<ReadError> for VisibleReadError {
    fn from(error: ReadError) -> Self {
        use PgDatalakeReadStatus as Status;
        match error.0 {
            Status::ReadDenied => Self::PermissionDenied(error.1),
            Status::ReadChangedBinding => Self::BindingChanged(error.1),
            Status::ReadPinUnavailable => Self::PinUnavailable(error.1),
            Status::ReadCatalogNotFound => Self::CatalogNotFound(error.1),
            Status::ReadUnsupported => Self::Unsupported(error.1),
            // The published reader keeps its own error surface; these three
            // stay distinguishable on the ReadError path that crosses the
            // ABI, and collapse to Unavailable only here.
            Status::ReadObservationFailed
            | Status::ReadObjectAbsent
            | Status::ReadObjectVersionMismatch
            | Status::ReadOk
            | Status::ReadUnavailable => Self::Unavailable(error.1),
        }
    }
}
impl From<StorageError> for VisibleReadError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}
impl From<RetainedBatchError> for VisibleReadError {
    fn from(error: RetainedBatchError) -> Self {
        match error {
            RetainedBatchError::HostUnavailable => Self::Unavailable(error.to_string()),
            _ => Self::Resource(error),
        }
    }
}

fn require_blocking_thread() -> Result<(), VisibleReadError> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(VisibleReadError::Unsupported(
            "call the blocking reader outside an entered Tokio runtime".into(),
        ));
    }
    Ok(())
}

impl PublishedTable {
    /// Measure signed object HTTP attempts across admission, delete loading and
    /// tile reads. Use a distinct meter for each independently attributed scan.
    #[must_use]
    pub fn with_request_meter(&self, meter: S3RequestMeter) -> Self {
        Self {
            binding: self.binding.clone().with_request_meter(meter),
            storage_endpoint: self.storage_endpoint.clone(),
            catalog_identity: self.catalog_identity,
        }
    }

    /// Construct a binding from host-approved configuration. The catalog response cannot
    /// override these endpoints or vend broader storage credentials.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when the storage endpoint or the
    /// catalog endpoint is not one the bound read profile accepts (HTTPS, or
    /// HTTP on loopback), or when the table UUID, the catalog prefix, the
    /// signing region or the storage root is not valid. Returns
    /// `VisibleReadError::Unavailable` when `catalog_token` is a signing
    /// credential and not a bearer token, or when the catalog's HTTP client
    /// cannot be created.
    ///
    /// # Panics
    ///
    /// Does not panic: the `unwrap` converts a SHA-256 digest, always 32 bytes
    /// long, to a 32-byte array.
    pub fn new(
        config: PublishedTableConfig,
        catalog_token: String,
    ) -> Result<Self, VisibleReadError> {
        let storage_endpoint = checked_endpoint(&config.storage_endpoint, true)?;
        let mut identity = ring::digest::Context::new(&ring::digest::SHA256);
        run::hash_fields(
            &mut identity,
            &[
                &config.catalog_endpoint,
                &config.catalog_prefix,
                &catalog_token,
            ],
        );
        let binding = ReadBinding::new(
            &config.table_uuid,
            config.storage_root,
            config.catalog_prefix,
            config.signing_region,
            &config.catalog_endpoint,
            catalog_token,
        )?;
        Ok(Self {
            binding,
            storage_endpoint,
            catalog_identity: identity.finish().as_ref().try_into().unwrap(),
        })
    }

    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        token: &ReadCancellation,
    ) -> Result<crate::read_binding::BoundReadObservation, VisibleReadError> {
        self.observe_with_errors(
            namespace,
            table,
            credentials,
            token,
            BoundedReadErrors::Transport,
            false,
        )
    }

    fn observe_with_errors(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        token: &ReadCancellation,
        errors: BoundedReadErrors,
        retain_identity: bool,
    ) -> Result<crate::read_binding::BoundReadObservation, VisibleReadError> {
        require_blocking_thread()?;
        token.check()?;
        let storage = S3ClientOptions {
            endpoint: Some(self.storage_endpoint.clone()),
            access_key_id: Some(credentials.access_key_id),
            secret_access_key: Some(credentials.secret_access_key),
            ..Default::default()
        };
        let observed = self.binding.observe_with_interrupt(
            namespace,
            table,
            storage,
            Some(ReadInterrupt::Token(token.clone())),
            errors,
            retain_identity,
        );
        token.check()?;
        Ok(observed?)
    }

    /// Resolve the exact pin and prepare delete membership. Data objects open on demand.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::prepare`] does, and returns `VisibleReadError::Storage`
    /// when the read is cancelled before the stream opens.
    pub fn open(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
    ) -> Result<VisibleBatchStream, VisibleReadError> {
        let token = request.cancellation.clone();
        self.prepare(namespace, table, credentials, request)?
            .open_all(token)
    }

    /// Prepare a probe for a strict i64 inner equijoin. The trusted host supplies
    /// every authorized, post-filter build batch for this join edge and still
    /// executes the exact join. An iterator error aborts the scan. Supply ordinary
    /// `prepare` when the build is incomplete or its domain cannot be shared.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::prepare_partitioned_integer_join`] does; an error of
    /// `build` is returned unchanged.
    pub fn prepare_integer_join(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
        probe_field_id: i64,
        build: impl IntoIterator<Item = Result<Int64Array, VisibleReadError>>,
    ) -> Result<PublishedReadPlan, VisibleReadError> {
        // Adapt a trusted single producer lazily, after probe admission.
        let events = std::iter::once(build)
            .flatten()
            .map(|batch| batch.map(|keys| IntegerBuildEvent::Batch { partition: 0, keys }))
            .chain(std::iter::once(Ok(IntegerBuildEvent::Complete(0))));
        self.prepare_partitioned_integer_join(
            namespace,
            table,
            credentials,
            request,
            PartitionedIntegerBuild {
                probe_field_id,
                partitions: std::num::NonZeroU16::MIN,
                events,
            },
        )
    }

    /// Prepare one pinned probe using a complete set of authorized partitions.
    /// Only a successful end of the entire event stream can admit a bound.
    /// The host still evaluates the exact join and owns the producer queues.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::prepare_pruned`] does. Also returns
    /// `VisibleReadError::Unsupported` when the join key is not in the
    /// projection, or when a build event names an unknown partition or follows
    /// the completion of its partition, `VisibleReadError::Unavailable` when
    /// the events end before every partition completed, a
    /// `StorageError::Config` in `VisibleReadError::Storage` when the join key
    /// is not a `long` field of the selected schema, and an error of the
    /// events unchanged.
    pub fn prepare_partitioned_integer_join(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
        build: PartitionedIntegerBuild<
            impl IntoIterator<Item = Result<IntegerBuildEvent, VisibleReadError>>,
        >,
    ) -> Result<PublishedReadPlan, VisibleReadError> {
        let probe_field_id = build.probe_field_id;
        require_blocking_thread()?;
        if !request.field_ids.contains(&probe_field_id) {
            return Err(VisibleReadError::Unsupported(
                "join key missing from transport projection".into(),
            ));
        }
        let token = request.cancellation;
        token.check()?;
        if request.max_outstanding_batches == 0 {
            return Err(VisibleReadError::Unsupported(
                "a stream needs at least one batch slot".into(),
            ));
        }
        let observed = self.observe(namespace, table, credentials, &token)?;
        let plan = observed.plan_for_host(request.snapshot_id, &token)?;
        let domain = build.reduce(&token)?;
        token.check()?;
        plan.prepare_visible(
            (request.field_ids, None),
            request.max_outstanding_batches,
            request.max_retained_bytes,
            &token,
            ReadPreferences {
                window_growth: Some(request.read_window_growth),
                ..Default::default()
            },
            Some(pruning::Coverage::Join(probe_field_id, &domain)),
        )
    }

    /// Resolve the pin, validate the transport schema and load delete state once.
    /// The plan can issue independent tiles over its data-file inventory.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::prepare_pruned`] does.
    pub fn prepare(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
    ) -> Result<PublishedReadPlan, VisibleReadError> {
        self.prepare_pruned(namespace, table, credentials, request, &[])
    }

    /// Prepare one admitted scan with optional conjunctive hints. They leave
    /// out files, row groups, pages and single rows. Keep every referenced field
    /// in the transport projection: a hint on another field, or one that does
    /// not bind, turns off all of them. The host must recheck the full original
    /// predicate on every returned batch: a row with NULL can still come, and so
    /// can one that the reader cannot judge. An invalid value of a row that is
    /// left out raises no error.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when called inside an entered
    /// Tokio runtime, when the request has no batch slot, or when the table or
    /// the projection is outside the bound read profile. Returns
    /// `VisibleReadError::PermissionDenied` when the catalog refuses the
    /// request, or the store refuses the read of the manifest list or a
    /// manifest (a refused read of the metadata is a
    /// `VisibleReadError::Unavailable`), `VisibleReadError::CatalogNotFound` when the
    /// catalog has no such table, `VisibleReadError::BindingChanged` when the
    /// table's UUID or location is not the enrolled one, and
    /// `VisibleReadError::PinUnavailable` when the requested snapshot is absent
    /// from the table. Returns `VisibleReadError::Unavailable` for every other
    /// failure to observe the catalog or to read or decode the metadata, the
    /// manifest list or a manifest. Returns `VisibleReadError::Storage` when
    /// the read is cancelled (`StorageError::ReadInterrupted`), when a delete
    /// object cannot be read or decoded, whatever the reason, or when the
    /// hints cannot be applied to the plan. Does not return
    /// `VisibleReadError::Resource`: the retention budget is created here and
    /// first charged when a stream retains a batch.
    pub fn prepare_pruned(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
        hints: &[IntegerPredicate],
    ) -> Result<PublishedReadPlan, VisibleReadError> {
        require_blocking_thread()?;
        let token = request.cancellation;
        token.check()?;
        if request.max_outstanding_batches == 0 {
            return Err(VisibleReadError::Unsupported(
                "a stream needs at least one batch slot".into(),
            ));
        }
        let observed = self.observe(namespace, table, credentials, &token)?;
        observed
            .plan_for_host(request.snapshot_id, &token)?
            .prepare_visible(
                (request.field_ids, None),
                request.max_outstanding_batches,
                request.max_retained_bytes,
                &token,
                ReadPreferences {
                    window_growth: Some(request.read_window_growth),
                    ..Default::default()
                },
                Some(pruning::Coverage::Filter(hints)),
            )
    }
}

/// Scan-local coverage. File counts belong to the prepared plan. Group counts
/// below belong to the files opened by a particular stream, including early close.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JoinPruningStats {
    pub build_non_null_keys: u64,
    pub files_considered: usize,
    pub files_selected: usize,
}

/// Data tasks before and after a nonempty integer filter offer. A bound
/// predicate can select every file. A declined offer always keeps them all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct FilterPruningStats {
    pub bound: bool,
    pub files_considered: usize,
    pub files_selected: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum CoverageStats {
    None,
    Join(JoinPruningStats),
    Filter(FilterPruningStats),
}

/// An admitted snapshot, projection and retained-output budget for one host query.
/// Re-admit the table when starting a new query or when the grant changes.
#[derive(Clone)]
pub struct PublishedReadPlan {
    ranges: Option<RangeAdmission>,
    plan: Arc<PreparedReadPlan>,
    format_version: FormatVersion,
    schema: SchemaRef,
    budget: Arc<RetainedBatchBudget>,
    preferences: ReadPreferences,
    file_open_concurrency: usize,
    coverage: CoverageStats,
    /// The fields of all hints, also of those that did not bind.
    filtered: Vec<i64>,
}

impl PublishedReadPlan {
    /// Share a process-local range ceiling across this plan and its future
    /// file tiles. The host supplies the same owner to other participating plans.
    #[must_use]
    pub fn with_range_admission(mut self, owner: &RangeAdmission) -> Self {
        self.ranges = Some(owner.clone());
        self
    }

    /// Overlay only the specified preferences for this read.
    #[must_use]
    pub fn with_read_preferences(mut self, values: ReadPreferences) -> Self {
        self.preferences = self.preferences.with_overrides(values);
        self
    }

    /// Per-file settings for this interruptible read, before demand and admission checks.
    #[must_use]
    pub fn read_policy(&self) -> ReadPolicy {
        self.preferences.resolve(true)
    }

    /// Select the physical batch target before splitting a plan into scan tiles.
    #[must_use]
    pub fn with_decode_batch_rows(mut self, rows: DecodeBatchRows) -> Self {
        self.preferences.decode_batch_rows = Some(rows);
        self
    }

    pub(crate) fn new(
        plan: PreparedReadPlan,
        format_version: FormatVersion,
        schema: SchemaRef,
        budget: RetainedBatchBudget,
        preferences: ReadPreferences,
        (coverage, filtered): (CoverageStats, Vec<i64>),
    ) -> Self {
        Self {
            plan: Arc::new(plan),
            ranges: None,
            format_version,
            schema,
            budget: Arc::new(budget),
            preferences,
            file_open_concurrency: 1,
            coverage,
            filtered,
        }
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[must_use]
    pub fn snapshot_id(&self) -> i64 {
        self.plan.plan().snapshot_id
    }

    /// Return a uniform storage family from the admitted file inventory.
    /// Empty and mixed plans have no single family. Hosts still verify
    /// account, route and region before applying a cloud tariff.
    #[must_use]
    pub fn storage_family(&self) -> Option<crate::read_pricing::StorageFamily> {
        use crate::read_pricing::StorageFamily;
        let plan = self.plan.plan();
        let mut families = plan
            .tasks
            .iter()
            .chain(&plan.delete_tasks)
            .map(|task| StorageFamily::from_location(&task.entry.data_file.file_path));
        let first = families.next()?;
        families.all(|family| family == first).then_some(first)
    }

    /// Counts from a completed join build and its admitted probe inventory.
    #[must_use]
    pub fn join_pruning_stats(&self) -> Option<JoinPruningStats> {
        match self.coverage {
            CoverageStats::Join(stats) => Some(stats),
            _ => None,
        }
    }

    /// Count once per plan, even when opening multiple tiles. No report
    /// for an empty filter or a join probe.
    #[must_use]
    pub fn filter_pruning_stats(&self) -> Option<FilterPruningStats> {
        match self.coverage {
            CoverageStats::Filter(stats) => Some(stats),
            _ => None,
        }
    }

    /// Request concurrent file opens on continued demand within a tile.
    /// One selects the serial path. The reader caps each wave at 32 files.
    #[must_use]
    pub fn with_file_open_concurrency(mut self, width: usize) -> Self {
        self.file_open_concurrency = width;
        self
    }

    /// Configure continued row-group reads for all streams opened from this plan.
    #[must_use]
    pub fn with_group_reads(mut self, gap_bytes: i32, threshold_bps: i32) -> Self {
        self.preferences.group_gap_bytes = Some(gap_bytes);
        self.preferences.whole_group_threshold_bps = Some(threshold_bps);
        self
    }

    /// Derive one disjoint covering of the plan without reading objects. Hosts
    /// distribute the yielded tiles once each and assemble any required ordering.
    pub fn tiles(&self, limits: ReadTileLimits) -> impl Iterator<Item = PublishedReadTile> + '_ {
        crate::read_tile::tiles(&self.plan.plan().tasks, limits).map(|coverage| PublishedReadTile {
            coverage,
            read: self.clone(),
        })
    }

    pub(crate) fn open_all(
        self,
        cancellation: ReadCancellation,
    ) -> Result<VisibleBatchStream, VisibleReadError> {
        let end = self.plan.plan().tasks.len();
        self.open_range(0..end, cancellation)
    }

    fn open_range(
        self,
        tasks: Range<usize>,
        cancellation: ReadCancellation,
    ) -> Result<VisibleBatchStream, VisibleReadError> {
        require_blocking_thread()?;
        cancellation.check()?;
        let cancellation = match &self.ranges {
            Some(owner) => cancellation.with_range_admission(owner),
            None => cancellation,
        };
        Ok(VisibleBatchStream::new(self, tasks, cancellation))
    }
}

/// An owned assignment tied to the plan that admitted its files. It can be
/// moved to a blocking worker. Its contents are opened only on pull.
pub struct PublishedReadTile {
    coverage: ReadTileCoverage,
    read: PublishedReadPlan,
}

impl PublishedReadTile {
    #[must_use]
    pub fn coverage(&self) -> &ReadTileCoverage {
        &self.coverage
    }

    /// Consume this assignment and use the supplied token for its data reads.
    /// Other tiles use their own tokens or a shared token chosen by the host.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when called inside an entered
    /// Tokio runtime, and `VisibleReadError::Storage` when `cancellation` is
    /// already set.
    pub fn open(
        self,
        cancellation: ReadCancellation,
    ) -> Result<VisibleBatchStream, VisibleReadError> {
        self.read.open_range(self.coverage.tasks, cancellation)
    }
}

enum TransportBinding<'a> {
    Missing,
    Pinned(&'a crate::catalog::metadata::Field),
    Projected(usize),
}

fn transport_bindings<'a, I: Copy + Into<i64>>(
    schema: &'a IcebergSchema,
    ids: &[I],
) -> BTreeMap<i64, TransportBinding<'a>> {
    if ids.len() >= schema.fields.len() {
        return schema
            .fields
            .iter()
            .map(|field| (field.id, TransportBinding::Pinned(field)))
            .collect();
    }

    // Index the smaller input. Bind only requested IDs, then report errors
    // in projection order even if an earlier field is missing from the pin.
    let mut by_id = BTreeMap::new();
    if ids.is_empty() {
        return by_id;
    }
    for &id in ids {
        by_id.insert(id.into(), TransportBinding::Missing);
    }
    for field in &schema.fields {
        if let Some(binding) = by_id.get_mut(&field.id) {
            *binding = TransportBinding::Pinned(field);
        }
    }
    by_id
}

// Recorded inputs use i32 and direct requests use i64. Widen on lookup
// so admission needs no separate projection vector for the recorded route.
pub(crate) fn transport_schema<I: Copy + Into<i64>>(
    schema: &IcebergSchema,
    ids: &[I],
) -> Result<SchemaRef, VisibleReadError> {
    let mut by_id = transport_bindings(schema, ids);
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(ids.len());
    for &id in ids {
        let id = id.into();
        if id <= 0 || i32::try_from(id).is_err() {
            return Err(VisibleReadError::Unsupported(format!(
                "invalid transport field ID {id}"
            )));
        }
        let missing = || {
            VisibleReadError::Unsupported(format!(
                "transport field ID {id} is absent from the selected schema"
            ))
        };
        let binding = by_id.get_mut(&id).ok_or_else(missing)?;
        // Reuse only within this projection. A new scan must resolve its
        // own pinned name, type and requiredness for the same ID.
        let field = match *binding {
            TransportBinding::Missing => return Err(missing()),
            TransportBinding::Projected(i) => {
                fields.push(fields[i].clone());
                continue;
            }
            TransportBinding::Pinned(field) => field,
        };
        let ty = match field.r#type {
            IcebergType::Boolean => DataType::Boolean,
            IcebergType::Int => DataType::Int32,
            IcebergType::Long => DataType::Int64,
            IcebergType::String => DataType::Utf8,
            IcebergType::Date => DataType::Date32,
            // Validate the original u32 values before narrowing either one.
            IcebergType::Decimal { precision, scale }
                if let Some(decimal) = decimal128(precision, scale) =>
            {
                decimal
            }
            _ => {
                return Err(VisibleReadError::Unsupported(format!(
                    "unsupported owned transport type for field ID {id}"
                )))
            }
        };
        *binding = TransportBinding::Projected(fields.len());
        fields.push(Arc::new(
            Field::new(&field.name, ty, !field.required).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_owned(),
                id.to_string(),
            )])),
        ));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The Arrow type of a decimal that Arrow's 128 bits hold.
fn decimal128(precision: u32, scale: u32) -> Option<DataType> {
    if !(1..=38).contains(&precision) || scale > precision {
        return None;
    }
    Some(DataType::Decimal128(
        u8::try_from(precision).ok()?,
        i8::try_from(scale).ok()?,
    ))
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    use serde_json::json;

    fn schema(decimal: &str) -> IcebergSchema {
        serde_json::from_value(json!({
            "type":"struct", "schema-id": 3, "fields":[
                {"id":7, "name":"amount", "type":decimal, "required":false},
                {"id":19, "name":"sold", "type":"date", "required":true}
            ]
        }))
        .unwrap()
    }

    #[test]
    fn visible_date_decimal_follow_snapshot_field_ids_and_projected_order() {
        let fields = transport_schema(&schema("decimal(38, 9)"), &[19, 7]).unwrap();
        assert_eq!(fields.field(0).data_type(), &DataType::Date32);
        assert!(!fields.field(0).is_nullable());
        assert_eq!(fields.field(1).data_type(), &DataType::Decimal128(38, 9));
        assert!(fields.field(1).is_nullable());
        assert_eq!(fields.field(1).metadata()["PARQUET:field_id"], "7");
        for (text, p, s) in [("decimal(1,0)", 1, 0), ("decimal(38,38)", 38, 38)] {
            let sch = transport_schema(&schema(text), &[7]).unwrap();
            assert_eq!(sch.field(0).data_type(), &DataType::Decimal128(p, s));
        }
    }

    #[test]
    fn transport_lookup_is_bounded_by_both_projection_and_schema() {
        let mut pinned = schema("timestamp");
        for id in 20..1026 {
            let mut extra = pinned.fields[1].clone();
            extra.id = id;
            extra.name = format!("date_{id}");
            pinned.fields.push(extra);
        }

        let ids = [1025, 19, 1025];
        let bindings = transport_bindings(&pinned, &ids);
        assert_eq!(bindings.len(), 2);
        assert!(transport_bindings::<i64>(&pinned, &[]).is_empty());
        let fields = transport_schema(&pinned, &ids).unwrap();
        assert_eq!(fields.field(0).name(), "date_1025");
        assert_eq!(fields.field(1).name(), "sold");
        assert!(Arc::ptr_eq(&fields.fields()[0], &fields.fields()[2]));

        let short = schema("timestamp");
        let wide: Vec<_> = (1..=1024).collect();
        assert_eq!(transport_bindings(&short, &wide).len(), 2);
        for (ids, first) in [
            (
                [19, 7, 1, 0],
                "unsupported owned transport type for field ID 7",
            ),
            (
                [19, 1, 0, 7],
                "transport field ID 1 is absent from the selected schema",
            ),
            ([19, 0, 7, 1], "invalid transport field ID 0"),
        ] {
            for current in [&pinned, &short] {
                assert!(matches!(
                    transport_schema(current, &ids),
                    Err(VisibleReadError::Unsupported(reason)) if reason == first
                ));
            }
        }
    }

    #[test]
    fn repeated_transport_ids_share_fields_within_one_projection() {
        let pinned = schema("decimal(38, 9)");
        let fields = transport_schema(&pinned, &[19, 7, 19, 7]).unwrap();
        let projected = fields.fields();
        assert_eq!(projected.len(), 4);
        assert_eq!(projected[0].name(), "sold");
        assert!(!projected[0].is_nullable());
        assert_eq!(projected[1].name(), "amount");
        assert!(projected[1].is_nullable());
        assert_eq!(projected[0].metadata()["PARQUET:field_id"], "19");
        assert_eq!(projected[1].metadata()["PARQUET:field_id"], "7");
        assert!(Arc::ptr_eq(&projected[0], &projected[2]));
        assert!(Arc::ptr_eq(&projected[1], &projected[3]));

        let other = transport_schema(&pinned, &[7]).unwrap();
        assert_eq!(projected[1], other.fields()[0]);
        assert!(!Arc::ptr_eq(&projected[1], &other.fields()[0]));
        assert!(transport_schema::<i64>(&pinned, &[])
            .unwrap()
            .fields()
            .is_empty());
        assert!(matches!(
            transport_schema(&pinned, &[19, 19, 0, 8]),
            Err(VisibleReadError::Unsupported(reason)) if reason == "invalid transport field ID 0"
        ));
    }

    #[test]
    fn transport_borrows_recorded_and_direct_id_slices() {
        let mut pinned = schema("decimal(38, 9)");
        pinned.fields[0].id = i64::from(i32::MAX);
        let recorded = [19_i32, i32::MAX, 19];
        let direct = recorded.map(i64::from);
        for width in 0..=recorded.len() {
            let fields = transport_schema(&pinned, &recorded[..width]).unwrap();
            assert_eq!(fields, transport_schema(&pinned, &direct[..width]).unwrap());
        }
        // A direct ID with the low bits of a valid field must not alias it.
        let oversized = (1_i64 << 32) + 19;
        assert!(matches!(
            transport_schema(&pinned, &[oversized]),
            Err(VisibleReadError::Unsupported(reason)) if reason == format!("invalid transport field ID {oversized}")
        ));
    }

    #[test]
    fn visible_date_decimal_refuse_invalid_widths_before_decode() {
        for text in [
            "decimal(0,0)",
            "decimal(2,3)",
            "decimal(39,0)",
            "decimal(257,256)",
            "decimal(4294967295,0)",
            "timestamp",
        ] {
            assert!(
                matches!(
                    transport_schema(&schema(text), &[7]),
                    Err(VisibleReadError::Unsupported(_))
                ),
                "accepted {text}"
            );
        }
    }
}

struct Scan {
    plan: Arc<PreparedReadPlan>,
    tasks: Range<usize>,
    preferences: ReadPreferences,
    opened_task: bool,
    // Both are consulted only at the next open, which requires EOF of the
    // current file. A file that held no row proves neither.
    delivered_batch: bool,
    /// Some file gave rows, even if none of them was left.
    read_file: bool,
    file: Option<ParquetRows>,
    /// The hints of the plan for single rows. The host rechecks every row.
    row_predicate: Option<crate::scan::ScanPredicate>,
    late: LateCoverage,
    /// How the positions in `tasks` map to tasks, once a top N asks for its
    /// best files first.
    order: Option<VisitOrder>,
    /// The fields that the host filters or orders by, as far as it told.
    filtered: Vec<i64>,
    /// Each pair of key and value that the host asked a reduction for.
    asked: Vec<(i64, i64)>,
    /// The key and the value, while a reduction is in force.
    membership: Option<(String, String)>,
    /// What the reduction did with the files before the open one.
    reduced: MembershipReduction,
}

impl Scan {
    fn reduction(&self) -> MembershipReduction {
        let mut total = self.reduced;
        if let Some(file) = &self.file {
            total.add(file.reduction());
        }
        total
    }

    /// The name of a field that a late condition may use, and whether it is a
    /// date.
    fn late_field(&self, id: i64) -> Option<(&IcebergSchema, &str, bool)> {
        let schema = self.plan.schema();
        let field = schema.fields.iter().find(|field| field.id == id)?;
        (self.plan.permits_join_coverage(&field.name)).then_some((
            schema,
            &field.name,
            field.r#type == IcebergType::Date,
        ))
    }
}

/// A file counts as read even if none of its rows was left. The host has asked
/// for more rows only after it got some.
fn file_options(
    file_read: bool,
    delivered: bool,
    preferences: ReadPreferences,
    token: &ReadCancellation,
) -> ReadTaskOptions<'_> {
    ReadTaskOptions {
        cancellation: Some(token),
        preferences,
        continued_file: file_read,
        rows_given: delivered,
        ..Default::default()
    }
}

#[test]
fn a_file_is_told_whether_a_batch_was_delivered() {
    let token = ReadCancellation::default();
    for (file_read, delivered) in [(false, false), (true, false), (true, true)] {
        let options = file_options(file_read, delivered, ReadPreferences::default(), &token);
        assert_eq!(options.continued_file, file_read);
        assert_eq!(options.rows_given, delivered);
    }
}

/// Footer coverage across files actually opened by this stream.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RowGroupStats {
    #[serde(rename = "examined")]
    pub considered: u64,
    pub pruned: u64,
}

/// Pull-based snapshot for an embedded host's telemetry sink. Counts are local to
/// one stream and contain no query text, locators, credentials, or key values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ReaderScanObservation {
    pub groups: RowGroupStats,
    pub file_open_queue: FileOpenStats,
}

/// Why a stream does not reduce its rows, though the host asked: see
/// [`VisibleBatchStream::reduce_membership`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MembershipRefusal {
    /// The stream does not read exactly these two fields, or cannot tell one of
    /// them for certain in every file.
    Fields,
    /// A field is neither an `int` nor a `long`.
    FieldType,
    /// The host asked for both directions, and one reduction cannot serve both.
    SecondPair,
    /// The host filters or orders by another field than the key.
    Filter,
    /// The call came after the first pull.
    Started,
}

/// What became of a call of [`VisibleBatchStream::reduce_membership`]. Just one
/// of the two is set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct MembershipOutcome {
    /// Why the reduction leaves out no row. Filters of the host still can.
    pub refused: Option<MembershipRefusal>,
    /// What the accepted reduction did. All zero if no batch came.
    #[serde(flatten)]
    pub counts: Option<MembershipReduction>,
}

/// Serial pull stream. Successful EOF and errors are terminal. Dropping the stream
/// closes the current task. Returned batches keep their output buffers independently.
pub struct VisibleBatchStream {
    format_version: FormatVersion,
    schema: SchemaRef,
    scan: Option<Scan>,
    terminal_error: Option<VisibleReadError>,
    budget: Arc<RetainedBatchBudget>,
    cancellation: ReadCancellation,
    file_open: FileOpenQueue,
    group_counts: RowGroupStats,
    files_skipped: u64,
    /// Once the scan has ended, what its reduction did, if it had one.
    reduced: Option<MembershipReduction>,
    /// Why the last call for a reduction, or the reduction itself, came to nothing.
    reduction_refused: Option<MembershipRefusal>,
    /// Shared with the scan, which ends before the stream does.
    rows_skipped: Arc<AtomicU64>,
}

impl VisibleBatchStream {
    fn new(read: PublishedReadPlan, tasks: Range<usize>, cancellation: ReadCancellation) -> Self {
        let late = LateCoverage::default();
        Self {
            rows_skipped: late.rows_skipped(),
            format_version: read.format_version,
            schema: read.schema,
            scan: Some(Scan {
                row_predicate: read.plan.row_condition(),
                filtered: read.filtered,
                plan: read.plan,
                tasks,
                file: None,
                late,
                order: None,
                asked: Vec::new(),
                membership: None,
                reduced: MembershipReduction::default(),
                preferences: read.preferences,
                opened_task: false,
                delivered_batch: false,
                read_file: false,
            }),
            terminal_error: None,
            budget: read.budget,
            cancellation,
            file_open: FileOpenQueue::new(read.file_open_concurrency),
            group_counts: RowGroupStats::default(),
            files_skipped: 0,
            reduced: None,
            reduction_refused: None,
        }
    }

    /// Enable bounded overlap of already-demanded small ranges on subsequent task
    /// opens. Set this before the first pull to apply it to every task.
    #[must_use]
    pub fn with_parallel_small_ranges(mut self, enabled: bool) -> Self {
        if let Some(scan) = &mut self.scan {
            scan.preferences.parallel_small_ranges = Some(enabled);
        }
        self
    }

    /// Set the maximum number of concurrent bounded Parquet range-window GETs
    /// per open file after continuation (clamped to `1..=PG_DATALAKE_RANGE_PREFETCH_MAX`).
    #[must_use]
    pub fn with_range_prefetch_concurrency(mut self, concurrency: usize) -> Self {
        if let Some(scan) = &mut self.scan {
            scan.preferences.range_prefetch_concurrency = Some(concurrency);
        }
        self
    }

    /// Only rows whose field lies in `lo..=hi` still matter to the host, on top
    /// of what earlier calls said: `lo` and `hi` are integers, or days since
    /// 1970 for a date. From the next file on, the stream leaves out files, row
    /// groups and pages whose statistics show no such row. It still returns
    /// rows outside the range, so the host decides each row itself. A row left
    /// out raises no error either: do not use this where the query must see
    /// one.
    ///
    /// Returns false, and changes nothing, for a field that takes no range, an
    /// inverted range, days outside 32 bits or a stream that has ended.
    ///
    /// Also returns false once a row was offered with [`Self::offer_top`]. If
    /// the query has this condition, that offer was wrong and rows of the result
    /// may already be missing: the host has to read again.
    ///
    /// One exception: on a stream with a [reduction](Self::reduce_membership), a
    /// call for another field than its key ends the reduction, even if the call
    /// is refused. After the first pull it ends the stream, and the next pull returns
    /// an error.
    pub fn narrow_to_range(&mut self, field_id: i64, lo: i64, hi: i64) -> bool {
        self.with_late(field_id, |late, schema, name, is_date| {
            late.add_range(schema, name, (lo, hi), is_date)
        })
    }

    /// As [`Self::narrow_to_range`], for an integer field that has to equal one
    /// of `keys`: every key of a complete join build. A date takes no keys, and
    /// an empty set is refused.
    /// It acts on a reduction in the same way.
    pub fn narrow_to_keys(&mut self, field_id: i64, keys: &[i64]) -> bool {
        self.with_late(field_id, |late, schema, name, _| {
            late.add_keys(schema, name, keys)
        })
    }

    /// The host wants the `bound` best rows by an integer or date field. Once it
    /// has offered that many with [`Self::offer_top`], the stream leaves out
    /// what lies strictly beyond the worst of them, beside what its ranges and
    /// keys rule out: whole files, row groups and pages from the next file on,
    /// and single rows from the next pull on, if the field is among those read.
    /// The host sees no error for a row left out. Rows that tie with the worst
    /// still come. The stream reads the files with the best keys
    /// first, by their manifest entries. The host still sorts the rows it kept:
    /// they arrive in no order.
    ///
    /// Call this before the first pull. Another call before it replaces this
    /// one. Returns false when the stream can have no cutoff: also for a bound
    /// of zero or above [`TOP_KEYS_MAX`]. A refused call changes nothing.
    ///
    /// One exception: on a stream with a [reduction](Self::reduce_membership), a
    /// call for another field than its key ends the reduction, even if the call
    /// is refused.
    pub fn start_top(&mut self, field_id: i64, bound: usize, order: KeyOrder) -> bool {
        // An open file would keep the cutoff of another order.
        if self.scan.as_ref().is_none_or(|scan| scan.opened_task) {
            return false;
        }
        let started = self.with_late(field_id, |late, schema, name, is_date| {
            late.start_top(schema, name, is_date, bound, order)
        });
        if let Some(scan) = self.scan.as_mut().filter(|_| started) {
            scan.order = scan.late_field(field_id).and_then(|(schema, name, _)| {
                let tasks = &scan.plan.plan().tasks;
                VisitOrder::by_key(tasks, scan.tasks.clone(), schema, name, order)
            });
        }
        started
    }

    /// Count rows of this stream that the host keeps: their keys, and how many
    /// have NULL as key. Offer a row once, and only if it passed every condition
    /// of the query. Otherwise rows of the result are left out. So a host that
    /// also joins must know the whole build before its first offer. Tiles of one
    /// plan share a cutoff only through [`Self::share_cutoff`]. Returns false
    /// without a started top, and for a date key outside 32 bits, which ends it.
    pub fn offer_top(&mut self, keys: &[i64], nulls: usize) -> bool {
        (self.scan.as_mut()).is_some_and(|scan| scan.late.offer_top(keys, nulls))
    }

    /// Use the tightest cutoff of all streams that feed one sort, from the next
    /// pull on, and return it with this stream's own included. Each has started
    /// the same top, and the sort gets every row that any of them offered, or
    /// the whole read fails. They can run on other threads or in other
    /// processes: the host keeps one atomic word, [`NO_CUTOFF`] at first, gives
    /// its value here before a pull and lowers it to the result with a fetch
    /// minimum. A word is for one read. Without a started top it comes back
    /// unchanged.
    pub fn share_cutoff(&mut self, word: u64) -> u64 {
        (self.scan.as_mut()).map_or(word, |scan| scan.late.share_cutoff(word))
    }

    /// The host only asks which keys have more than one distinct value, as in
    /// `GROUP BY key HAVING count(DISTINCT value) > 1`. The stream may then leave
    /// out rows that repeat a key's value: each batch keeps the first row of a
    /// key and the first with another value. So the keys with two values are the
    /// same over all rows and over those returned, in every set of batches and
    /// tiles. A count of rows, a sum or any other use of them is not.
    ///
    /// The host answers for that, and for three more things: it joins and
    /// filters on nothing beyond the key, leaves NULL values out of its count,
    /// and adds or hides no rows between batches of the stream. A row left out
    /// raises no error either. A batch that cannot be reduced safely or cheaply
    /// comes whole.
    ///
    /// Call this before the first pull. The stream must read exactly these two
    /// fields, each an `int` or a `long`, and have no hint, late condition or top N
    /// on another field than the key, whether it applied or not. Otherwise this
    /// returns false and changes nothing, so an earlier call that was accepted
    /// holds. One stream answers one question: before the first pull, a call with
    /// the two fields exchanged also returns false, and ends the reduction for
    /// both. After it, the accepted reduction goes on, and the rows cannot answer
    /// the other question. It is off unless a host asks.
    pub fn reduce_membership(&mut self, key_field: i64, value_field: i64) -> bool {
        let refusal = self.start_reduction(key_field, value_field).err();
        self.reduction_refused = refusal;
        refusal.is_none()
    }

    fn start_reduction(
        &mut self,
        key_field: i64,
        value_field: i64,
    ) -> Result<(), MembershipRefusal> {
        let scan = (self.scan.as_mut().filter(|scan| !scan.opened_task))
            .ok_or(MembershipRefusal::Started)?;
        let name = |id| {
            let (_, name, _) = scan.late_field(id).ok_or(MembershipRefusal::Fields)?;
            let (_, field) =
                (self.schema.column_with_name(name)).ok_or(MembershipRefusal::Fields)?;
            match field.data_type() {
                DataType::Int32 | DataType::Int64 => Ok(name.to_owned()),
                _ => Err(MembershipRefusal::FieldType),
            }
        };
        let (key, value) = (name(key_field)?, name(value_field)?);
        if key == value || self.schema.fields().len() != 2 {
            return Err(MembershipRefusal::Fields);
        }
        // One reduction drops rows that the other direction needs. That holds
        // too if only the first call was refused.
        if !scan.asked.contains(&(key_field, value_field)) {
            scan.asked.push((key_field, value_field));
        }
        if scan.asked.len() > 1 {
            scan.membership = None;
            return Err(MembershipRefusal::SecondPair);
        }
        // All rows of a key pass a filter on the key, or none does. Any other
        // filter of the host could drop just the rows that a reduction keeps.
        if scan.filtered.iter().any(|&field| field != key_field) {
            return Err(MembershipRefusal::Filter);
        }
        scan.membership = Some((key, value));
        Ok(())
    }

    /// What [`Self::reduce_membership`] did so far. All zero without it.
    #[must_use]
    pub fn membership_reduction(&self) -> MembershipReduction {
        (self.scan.as_ref()).map_or_else(|| self.reduced.unwrap_or_default(), Scan::reduction)
    }

    /// What became of [`Self::reduce_membership`]. `None` if the host never
    /// asked. While a reduction is in force, and after the stream has ended with
    /// one, this has its counts. Otherwise it says why the reduction leaves out
    /// no row: the last call was refused, or has ended the one before it, or a
    /// filter on another field has.
    #[must_use]
    pub fn membership_outcome(&self) -> Option<MembershipOutcome> {
        let counts = match &self.scan {
            Some(scan) => scan.membership.is_some().then(|| scan.reduction()),
            None => self.reduced,
        };
        let refused = self.reduction_refused.filter(|_| counts.is_none());
        (counts.is_some() || refused.is_some()).then_some(MembershipOutcome { refused, counts })
    }

    /// Files left out by the conditions above. None of their rows was read. The
    /// footer of one may have been read ahead, before the condition was known.
    #[must_use]
    pub fn files_skipped_late(&self) -> u64 {
        self.files_skipped
    }

    /// Rows left out of batches because of a cutoff that [`Self::offer_top`]
    /// found. A key outside the projection leaves out none.
    #[must_use]
    pub fn rows_skipped_late(&self) -> u64 {
        self.rows_skipped.load(Ordering::Relaxed)
    }

    fn with_late(
        &mut self,
        field_id: i64,
        change: impl FnOnce(&mut LateCoverage, &IcebergSchema, &str, bool) -> bool,
    ) -> bool {
        let Some(scan) = &mut self.scan else {
            return false;
        };
        // Also if the stream cannot use it: the host applies it anyway.
        scan.filtered.push(field_id);
        let on_key = |(key, _): &(String, String)| {
            (scan.plan.schema().fields.iter()).any(|f| f.id == field_id && f.name == *key)
        };
        if scan.membership.as_ref().is_some_and(|pair| !on_key(pair)) {
            if scan.opened_task {
                // Rows that this filter needs are gone already.
                self.file_open.reset();
                self.reduced = scan.membership.is_some().then(|| scan.reduction());
                self.scan = None;
                self.terminal_error = Some(VisibleReadError::Unsupported(
                    "a reduced stream cannot take a filter on another field than the key".into(),
                ));
                return false;
            }
            scan.membership = None;
            self.reduction_refused = Some(MembershipRefusal::Filter);
        }
        let mut late = std::mem::take(&mut scan.late);
        let changed = scan
            .late_field(field_id)
            .is_some_and(|(schema, name, is_date)| change(&mut late, schema, name, is_date));
        scan.late = late;
        changed
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Format version of the admitted table metadata, including when the
    /// selected pin retains files written before a table upgrade.
    #[must_use]
    pub fn format_version(&self) -> u32 {
        self.format_version.number().into()
    }

    #[must_use]
    /// Shared by all streams opened from the same tiled plan.
    pub fn stats(&self) -> VisibleBatchStats {
        self.budget.stats()
    }

    #[must_use]
    pub fn file_open_stats(&self) -> FileOpenStats {
        self.file_open.stats()
    }

    /// Footer coverage, available after EOF or early close of the last file.
    #[must_use]
    pub fn row_group_stats(&self) -> RowGroupStats {
        self.group_counts
    }

    /// Snapshot the physical counters without allocation, I/O, or a global sink.
    /// A host with capture disabled can simply omit this call.
    #[must_use]
    pub fn observation(&self) -> ReaderScanObservation {
        ReaderScanObservation {
            groups: self.row_group_stats(),
            file_open_queue: self.file_open_stats(),
        }
    }

    /// Return the next nonempty visible batch. A retention failure ends this stream.
    /// One call can read many files if their rows are deleted or left out. Only
    /// a [`ReadCancellation`] stops it during that time.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when called inside an entered
    /// Tokio runtime, `VisibleReadError::Storage` when a data file cannot be
    /// opened, read or decoded or the read is cancelled, and
    /// `VisibleReadError::Resource` or `VisibleReadError::Unavailable` when no
    /// batch slot is free or the batch cannot be retained. The stream then
    /// ends, and every later call returns the same error.
    pub fn next_batch(&mut self) -> Result<Option<RetainedBatch>, VisibleReadError> {
        self.next_batch_while(&mut || Ok(()))
    }

    /// As [`Self::next_batch`], and ask `allowed` after each file or batch
    /// that had no row to give. Its error ends the stream.
    fn next_batch_while(
        &mut self,
        allowed: &mut dyn FnMut() -> Result<(), VisibleReadError>,
    ) -> Result<Option<RetainedBatch>, VisibleReadError> {
        let Some(scan) = &mut self.scan else {
            return match &self.terminal_error {
                Some(error) => Err(error.clone()),
                None => Ok(None),
            };
        };
        let result = Self::pull(
            scan,
            &self.schema,
            &self.budget,
            &self.cancellation,
            &mut self.file_open,
            (&mut self.group_counts, &mut self.files_skipped),
            allowed,
        );
        if !matches!(result, Ok(Some(_))) {
            self.file_open.reset();
            self.reduced = scan.membership.is_some().then(|| scan.reduction());
            self.scan = None;
            self.terminal_error = result.as_ref().err().cloned();
        }
        result
    }

    fn pull(
        scan: &mut Scan,
        schema: &SchemaRef,
        budget: &RetainedBatchBudget,
        token: &ReadCancellation,
        file_open: &mut FileOpenQueue,
        (group_counts, files_skipped): (&mut RowGroupStats, &mut u64),
        allowed: &mut dyn FnMut() -> Result<(), VisibleReadError>,
    ) -> Result<Option<RetainedBatch>, VisibleReadError> {
        require_blocking_thread()?;
        token.check()?;
        if scan.file.is_none() && scan.tasks.is_empty() {
            return Ok(None);
        }
        budget.check_batch_slot()?;
        // The host has offered what it took from the last batch.
        scan.late.install_cutoff(scan.plan.schema());
        // This call has opened a file and not asked since.
        let mut ask = false;
        loop {
            token.check()?;
            if let Some(file) = &mut scan.file {
                match file.next_visible_batch(schema)? {
                    Some(batch) if batch.num_rows() > 0 => {
                        token.check()?;
                        let retained = budget.retain(batch)?;
                        scan.delivered_batch = true;
                        return Ok(Some(retained));
                    }
                    Some(_) => {
                        ask = false;
                        allowed()?;
                        continue;
                    }
                    None => {
                        scan.read_file |= file.read_rows;
                        scan.reduced = scan.reduction();
                        scan.file = None;
                    }
                }
            }
            let Some(position) = scan.tasks.next() else {
                return Ok(None);
            };
            let task = task_at(scan.order.as_ref(), position);
            let late = scan.late.hint();
            if !scan.plan.join_keeps_task(task, late.map(Arc::as_ref)) {
                *files_skipped += 1;
                continue;
            }
            if std::mem::replace(&mut ask, true) {
                allowed()?;
            }
            let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            let mut file = scan
                .plan
                .open_task_with_lookahead(
                    task as u64,
                    &names,
                    ReadTaskOptions {
                        join_predicate: late,
                        row_predicate: scan.row_predicate.as_ref(),
                        cutoff: Some(scan.late.rows()),
                        ..file_options(
                            scan.read_file,
                            scan.delivered_batch,
                            scan.preferences,
                            token,
                        )
                    },
                    scan.opened_task.then_some(Lookahead {
                        queue: &mut *file_open,
                        position,
                        end: scan.tasks.end,
                        order: scan.order.as_ref(),
                    }),
                )
                .map_err(|err| match err {
                    TaskOpenError::Storage(error) => VisibleReadError::Storage(error),
                    TaskOpenError::IndexOutOfRange(_) => {
                        VisibleReadError::Storage(StorageError::Decode(err.to_string()))
                    }
                })?;
            group_counts.considered += file.row_groups_total as u64;
            group_counts.pruned += file.row_groups_pruned as u64;
            if let Some((key, value)) = &scan.membership {
                // A file that declines is read in full.
                let _ = file.reduce_membership(key, value);
            }
            scan.opened_task = true;
            scan.file = Some(file);
        }
    }
}
