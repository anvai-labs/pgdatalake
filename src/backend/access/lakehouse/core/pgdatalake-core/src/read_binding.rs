//! One explicitly enrolled, exact-pin Iceberg read over REST and S3.

// Only the disposable backend probe opts into the test admission below.
// Keep optimized release artifacts with debug assertions off ineligible.
#[cfg(all(pgdatalake_backend_fixture, not(debug_assertions)))]
compile_error!("the backend fixture requires debug assertions");

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    time::Duration,
};

use crate::catalog::metadata::{FormatVersion, IcebergType, Schema, Snapshot, TableMetadata};
use crate::catalog::rest::{RestError, ScopedCatalogReader};
use crate::parquet::{AbsentFields, IcebergFields, ScopedFieldMode};
use crate::scan::{ScanPlan, ScanPredicate};
use crate::storage::{
    fetch_metadata_bytes_bounded, BoundedReadErrors, Location, ReadCancellation, ReadInterrupt,
    S3Options, S3RequestMeter, StorageError, StorageIo,
};

pub(crate) const SCOPED_METADATA_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const SCOPED_METADATA_DEADLINE: Duration = Duration::from_secs(4);

mod read_task;
#[cfg(feature = "host-integration")]
use crate::{catalog::metadata::SnapshotSelector, storage::ReadInterruptProbe};
#[cfg(feature = "host-integration")]
pub(crate) use read_task::PlanExport;
pub(crate) use read_task::{PreparedReadPlan, ReadTaskOptions};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
#[cfg_attr(
    not(feature = "host-integration"),
    expect(
        clippy::enum_variant_names,
        reason = "Keep C status names identical in both builds. Only the host exports this enum."
    )
)]
pub enum PgDatalakeReadStatus {
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(
            dead_code,
            reason = "Reserve the C success discriminant. Only host calls construct it."
        )
    )]
    ReadOk,
    ReadDenied,
    ReadChangedBinding,
    ReadPinUnavailable,
    ReadUnsupported,
    ReadUnavailable,
    // Append new outcomes so the existing C status discriminants stay stable.
    ReadCatalogNotFound,
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(dead_code, reason = "Only the host's observation path constructs it.")
    )]
    ReadObservationFailed,
    ReadObjectAbsent,
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(
            dead_code,
            reason = "Reserved for a provider 412; the storage layer does not separate one yet."
        )
    )]
    ReadObjectVersionMismatch,
}

#[derive(Debug)]
pub(crate) struct ReadError(pub PgDatalakeReadStatus, pub String);

impl ReadError {
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self(PgDatalakeReadStatus::ReadUnsupported, message.into())
    }
}

impl From<StorageError> for ReadError {
    fn from(error: StorageError) -> Self {
        let status = match error {
            StorageError::ReadDenied(_) => PgDatalakeReadStatus::ReadDenied,
            StorageError::NotFound(_) => PgDatalakeReadStatus::ReadObjectAbsent,
            // `Precondition` also carries local integrity and transport
            // failures, so it cannot mean a refused version proof here; it
            // stays an unknown object state until the storage layer separates
            // a provider 412 from the rest.
            _ => PgDatalakeReadStatus::ReadUnavailable,
        };
        Self(status, error.to_string())
    }
}

/// The metadata object is the observation itself, so its absence is an
/// observation failure, never a lost held object. Every other outcome keeps
/// the status it earned: a denied read, a missing catalog table and an
/// unusable metadata document are not the same event.
#[cfg_attr(
    not(feature = "host-integration"),
    expect(
        dead_code,
        reason = "Only the host's observation path remaps an absent metadata object."
    )
)]
pub(crate) fn observation_error(error: ReadError) -> ReadError {
    match error.0 {
        PgDatalakeReadStatus::ReadObjectAbsent => {
            ReadError(PgDatalakeReadStatus::ReadObservationFailed, error.1)
        }
        _ => error,
    }
}

impl From<RestError> for ReadError {
    fn from(error: RestError) -> Self {
        let status = match error {
            RestError::NotFound(_) => PgDatalakeReadStatus::ReadCatalogNotFound,
            RestError::Denied(_) => PgDatalakeReadStatus::ReadDenied,
            _ => PgDatalakeReadStatus::ReadUnavailable,
        };
        Self(status, error.to_string())
    }
}

#[derive(Debug)]
pub(crate) enum TaskOpenError {
    IndexOutOfRange(u64),
    Storage(StorageError),
}

impl fmt::Display for TaskOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IndexOutOfRange(index) => write!(f, "task {index} out of range"),
            Self::Storage(error) => error.fmt(f),
        }
    }
}

impl From<StorageError> for TaskOpenError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

pub(crate) fn valid_component(component: &str) -> bool {
    canonical_component(component, false)
}

fn canonical_component(component: &str, allow_equals: bool) -> bool {
    !matches!(component, "" | "." | "..")
        && component.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'.' | b'-' | b'_')
                || (allow_equals && byte == b'=')
        })
}

pub(crate) fn valid_path(path: &str) -> bool {
    path.split('/').all(valid_component)
}

#[derive(Clone)]
enum ReadBackend {
    S3 {
        bucket: String,
        prefix: String,
    },
    #[cfg(target_os = "linux")]
    Directory(Arc<std::fs::File>),
}

/// The transport is selected by the host. Catalog and plan-import paths can
/// construct only the S3 variant. A local root requires an open directory.
#[derive(Clone)]
pub(crate) struct ScopedReadRoot {
    interrupt: Option<ReadInterrupt>,
    request_meter: Option<S3RequestMeter>,
    uri: String,
    backend: ReadBackend,
}

impl ScopedReadRoot {
    pub(crate) fn with_request_meter(mut self, meter: S3RequestMeter) -> Self {
        self.request_meter = Some(meter);
        self
    }

    /// Canonical table URI under which Iceberg objects were published.
    pub(crate) fn uri(&self) -> &str {
        &self.uri
    }

    pub(crate) fn parse_s3(uri: String) -> Result<Self, ReadError> {
        let Some((bucket, prefix)) = uri.strip_prefix("s3://").and_then(|s| s.split_once('/'))
        else {
            return Err(ReadError::unsupported(
                "expected a canonical s3:// table root",
            ));
        };
        let valid_bucket = (3..=63).contains(&bucket.len())
            && bucket.as_bytes()[0].is_ascii_alphanumeric()
            && bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
            && !bucket.contains("..")
            && bucket.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            });
        if !valid_bucket || !valid_path(prefix) {
            return Err(ReadError::unsupported(
                "expected a canonical s3:// table root",
            ));
        }
        Ok(Self {
            interrupt: None,
            request_meter: None,
            backend: ReadBackend::S3 {
                bucket: bucket.to_owned(),
                prefix: format!("{prefix}/"),
            },
            uri,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn local(uri: String, directory: std::fs::File) -> Result<Self, ReadError> {
        if !uri.strip_prefix("file:///").is_some_and(valid_path)
            || !directory.metadata().is_ok_and(|m| m.is_dir())
        {
            return Err(ReadError::unsupported(
                "expected a canonical file URI and an enrolled directory handle",
            ));
        }
        Ok(Self {
            uri,
            backend: ReadBackend::Directory(Arc::new(directory)),
            interrupt: None,
            request_meter: None,
        })
    }

    fn relative_path<'a>(&self, uri: &'a str) -> Result<&'a str, StorageError> {
        uri.strip_prefix(&self.uri)
            .and_then(|tail| tail.strip_prefix('/'))
            // Equality signs are literal S3 key bytes. Iceberg partition
            // values come from manifests and are never parsed from this key.
            .filter(|tail| tail.split('/').all(|part| canonical_component(part, true)))
            .ok_or_else(|| {
                StorageError::ReadDenied("object is outside the approved table root".into())
            })
    }

    pub(crate) fn check_object(&self, uri: &str) -> Result<(), StorageError> {
        self.relative_path(uri).map(|_| ())
    }

    /// Open `uri` through a handle of its own.
    pub(crate) fn open(
        &self,
        uri: &str,
        s3: &S3Options,
    ) -> Result<(StorageIo, String), StorageError> {
        self.open_through(uri, s3, None)
    }

    pub(crate) fn object_location(&self, uri: &str) -> Result<Location, StorageError> {
        match &self.backend {
            ReadBackend::S3 { bucket, prefix } => Ok(Location::S3 {
                bucket: bucket.clone(),
                key: format!("{}{}", prefix, self.relative_path(uri)?),
            }),
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(_) => Err(StorageError::Config(
                "S3 transport requires an enrolled S3 root".into(),
            )),
        }
    }

    /// A statement may reuse a bound handle after the root check. Metered
    /// roots retain independent request accounting (spec 23 §4, module 06b).
    #[cfg(feature = "host-integration")]
    pub(crate) fn scan_handle(
        &self,
        uri: &str,
        table_uuid: uuid::Uuid,
        snapshot_id: i64,
        s3: &S3Options,
    ) -> Result<StorageIo, StorageError> {
        let open = || self.open_handle(uri, s3);
        if self.request_meter.is_some() {
            return open();
        }
        // Only an S3 root scans through a shared handle (see `scoped`); a
        // directory root never reaches this through a plan.
        let bucket = match &self.backend {
            ReadBackend::S3 { bucket, .. } => bucket,
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(_) => return open(),
        };
        self.check_object(uri)?;
        crate::reuse::scope::statement_handle(
            crate::reuse::scope::bound_handle_key(table_uuid, snapshot_id, &self.uri, bucket, s3),
            open,
        )?
        .map_or_else(open, Ok)
    }

    /// One handle for reading the objects under this root (spec 23 §4): a
    /// scan that shares opens it once, and every object it opens is then read
    /// through a clone. It carries the root's request meter and no interrupt;
    /// each open attaches its own.
    pub(crate) fn open_handle(&self, uri: &str, s3: &S3Options) -> Result<StorageIo, StorageError> {
        let location = self.object_location(uri)?;
        if matches!(&self.interrupt, Some(ReadInterrupt::Token(token)) if token.io_runtime.is_some())
        {
            return StorageIo::open_host_s3(&location, s3, self.request_meter.as_ref());
        }
        match &self.request_meter {
            Some(meter) => StorageIo::open_bound_s3_metered(&location, s3, meter),
            None => StorageIo::open_bound_s3(&location, s3),
        }
    }

    /// `open`, reading through a clone of `shared` when the scan has one
    /// handle (spec 23 §4) instead of a handle of its own. Everything else
    /// is per open: the root-scoping check, the admission check, and the
    /// interrupt attached to the returned clone.
    pub(crate) fn open_through(
        &self,
        uri: &str,
        s3: &S3Options,
        shared: Option<&StorageIo>,
    ) -> Result<(StorageIo, String), StorageError> {
        let relative = self.relative_path(uri)?;
        if let Some(interrupt) = &self.interrupt {
            interrupt.check()?;
        }
        let (io, key) = match &self.backend {
            ReadBackend::S3 { prefix, .. } => {
                let io = match shared {
                    Some(handle) => handle.clone(),
                    None => self.open_handle(uri, s3)?,
                };
                (io, format!("{prefix}{relative}"))
            }
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(directory) => {
                crate::storage::local_file::open(directory, relative)?
            }
        };
        let io = match &self.interrupt {
            Some(ReadInterrupt::Token(token)) => io.with_cancellation(token.clone()),
            #[cfg(feature = "host-integration")]
            Some(ReadInterrupt::Probe(probe)) => io.with_read_interrupt(Some(*probe)),
            None => io,
        };
        Ok((io, key))
    }
}

/// Both routes come from local operator configuration. Restrict cleartext
/// to the same-machine fixture profile. Storage endpoints are origins.
pub(crate) fn checked_endpoint(value: &str, storage: bool) -> Result<String, ReadError> {
    let value = value.trim_end_matches('/');
    let parse_error = || ReadError::unsupported("invalid endpoint for the bound read profile");
    let url = reqwest::Url::parse(value).map_err(|_| parse_error())?;
    let loopback = match url.host_str() {
        Some(host) => host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    };
    if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (storage && url.path() != "/")
    {
        return Err(parse_error());
    }
    Ok(value.to_owned())
}

#[derive(Clone)]
pub(crate) struct ReadBinding {
    root: ScopedReadRoot,
    table_uuid: uuid::Uuid,
    catalog_prefix: String,
    region: String,
    catalog: Arc<ScopedCatalogReader>,
}

/// One metadata observation fetched from the enrolled route and storage root.
/// Selection can inspect metadata before consuming the observation to plan an
/// exact scan. Raw metadata alone cannot open a scoped reader.
pub(crate) struct BoundReadObservation {
    publication: Option<[u8; 32]>,
    root: ScopedReadRoot,
    metadata: TableMetadata,
    s3: S3Options,
}

pub(crate) struct BoundSnapshotPlan {
    // Replay is an admission property even when no data cache is configured.
    #[cfg(all(any(test, pgdatalake_backend_fixture), feature = "host-integration"))]
    recorded: bool,
    format_version: FormatVersion,
    plan: ScanPlan,
    s3: S3Options,
    schema: Schema,
    root: ScopedReadRoot,
    /// What the scan's remaining objects open under: the scan's one handle
    /// when the statement shares (spec 23 §4), else a handle per object.
    authority: crate::reuse::authority::ReadAuthority,
    field_mode: ScopedFieldMode,
    /// IDs of optional additions and historical keys that may read NULL.
    absent: AbsentFields,
    /// Historical fields needed only to evaluate equality deletes.
    dropped: IcebergFields,
    predicate: Option<ScanPredicate>,
}

impl BoundSnapshotPlan {
    pub(crate) fn matches_storage(&self, endpoint: &str, region: &str) -> bool {
        self.s3.endpoint.as_deref() == Some(endpoint) && self.s3.region.as_deref() == Some(region)
    }

    pub(crate) fn data_uris(&self) -> impl ExactSizeIterator<Item = &str> {
        self.plan
            .tasks
            .iter()
            .map(|task| task.entry.data_file.file_path.as_str())
    }

    /// The authorized metadata only. Keep the scoped read handle private.
    #[cfg(feature = "host-integration")]
    pub(crate) fn into_inventory(self) -> ScanPlan {
        self.plan
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn inventory(&self) -> &ScanPlan {
        &self.plan
    }

    /// A maintenance reader selects a task in this immutable plan. Keep
    /// object keys, credentials and the storage handle behind the binding.
    #[cfg(feature = "host-integration")]
    pub(crate) fn open_delete_vector(
        &self,
        index: usize,
    ) -> Result<crate::puffin::PuffinDvReader, StorageError> {
        let file = self
            .plan
            .delete_tasks
            .get(index)
            .map(|task| &task.entry.data_file)
            .filter(|file| file.file_format.eq_ignore_ascii_case("puffin"))
            .ok_or_else(|| StorageError::Config("expected a planned Puffin delete".into()))?;
        let descriptor = crate::scan::DeletionVectorDescriptor::read(file)?;
        let (io, key) = self
            .authority
            .open(&file.file_path, Some(&self.s3), Some(&self.root))?;
        // Maintenance still verifies the old vector's file size with HEAD.
        crate::puffin::PuffinDvReader::open(io, key, descriptor.file_size, false)
    }

    pub(crate) fn prepare_visible(
        mut self,
        field_ids: &[i64],
        max_batches: usize,
        max_bytes: usize,
        cancellation: &ReadCancellation,
        preferences: crate::read_policy::ReadPreferences,
        coverage: Option<crate::published_reader::pruning::Coverage<'_>>,
    ) -> Result<crate::published_reader::PublishedReadPlan, crate::published_reader::VisibleReadError>
    {
        use crate::published_reader::{
            pruning::{bind, Coverage},
            transport_schema, CoverageStats, FilterPruningStats, PublishedReadPlan,
            VisibleReadError,
        };
        cancellation.check()?;
        if self.predicate.is_some() || max_batches == 0 {
            return Err(VisibleReadError::Unsupported(
                "owned streams require an unfiltered plan and at least one batch slot".into(),
            ));
        }
        let schema = transport_schema(&self.schema, field_ids)?;
        self.root.interrupt = Some(ReadInterrupt::Token(cancellation.clone()));
        let format_version = self.format_version;
        let mut plan = PreparedReadPlan::scoped_for_owned(self)?;
        let coverage = match coverage {
            Some(Coverage::Join(field, domain)) => {
                CoverageStats::Join(plan.restrict_integer_join(field, domain, cancellation)?)
            }
            Some(Coverage::Filter([])) | None => CoverageStats::None,
            Some(Coverage::Filter(terms)) => {
                let files_considered = plan.plan().tasks.len();
                let hint = if terms.iter().all(|term| field_ids.contains(&term.field_id)) {
                    bind(plan.schema(), terms)
                } else {
                    None
                };
                let bound = hint.is_some();
                if let Some(hint) = hint {
                    plan.restrict_coverage(hint, cancellation)?;
                }
                CoverageStats::Filter(FilterPruningStats {
                    bound,
                    files_considered,
                    files_selected: plan.plan().tasks.len(),
                })
            }
        };
        cancellation.check()?;
        Ok(PublishedReadPlan::new(
            plan,
            format_version,
            schema,
            crate::retained_batch::RetainedBatchBudget::new(max_batches, max_bytes),
            preferences,
            coverage,
        ))
    }

    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn into_visible_stream(
        self,
        field_ids: &[i64],
        max_batches: usize,
        max_bytes: usize,
        cancellation: ReadCancellation,
        growth: crate::parquet::ReadWindowGrowth,
    ) -> Result<
        crate::published_reader::VisibleBatchStream,
        crate::published_reader::VisibleReadError,
    > {
        self.prepare_visible(
            field_ids,
            max_batches,
            max_bytes,
            &cancellation,
            crate::read_policy::ReadPreferences {
                window_growth: Some(growth),
                ..Default::default()
            },
            None,
        )?
        .open_all(cancellation)
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn prepare_managed(self) -> Result<PreparedReadPlan, ReadError> {
        if self.format_version == FormatVersion::V3
            && self.plan.delete_tasks.iter().any(|task| {
                !task
                    .entry
                    .data_file
                    .file_format
                    .eq_ignore_ascii_case("puffin")
            })
        {
            return Err(ReadError::unsupported(
                "managed v3 reads require Puffin deletion vectors for delete files",
            ));
        }
        #[cfg(any(test, pgdatalake_backend_fixture))]
        if !self.recorded {
            let mut read = self.prepare()?;
            read.direct_managed = true;
            return Ok(read);
        }
        self.prepare()
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn prepare(self) -> Result<PreparedReadPlan, ReadError> {
        Ok(PreparedReadPlan::scoped(self)?)
    }
}

fn fields_by_id(schema: &Schema) -> Result<BTreeMap<i64, (&IcebergType, bool)>, ReadError> {
    let mut names = BTreeSet::new();
    let mut fields = BTreeMap::new();
    for field in &schema.fields {
        if field.name.is_empty()
            || field.name.contains('\0')
            || !names.insert(&field.name)
            || fields
                .insert(field.id, (&field.r#type, field.required))
                .is_some()
        {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadUnavailable,
                "enrolled schema has ambiguous logical field names or IDs".into(),
            ));
        }
    }
    Ok(fields)
}

/// Schema admission is independent of manifest access. Keep the historical
/// schemas in ascending ID order until we know which equality keys are needed.
#[derive(Debug)]
struct SnapshotSchema<'a> {
    selected: &'a Schema,
    absent: AbsentFields,
    historical: Vec<&'a Schema>,
}

fn snapshot_schema<'a>(
    md: &'a TableMetadata,
    snapshot: &Snapshot,
) -> Result<SnapshotSchema<'a>, ReadError> {
    let mut schemas = BTreeMap::new();
    for schema in &md.schemas {
        if md.format_version == FormatVersion::V3 {
            for field in &schema.fields {
                // The top 200 field IDs belong to Iceberg metadata columns.
                if !(1..=2_147_483_447).contains(&field.id)
                    || !matches!(
                        field.r#type,
                        IcebergType::Boolean
                            | IcebergType::Int
                            | IcebergType::Long
                            | IcebergType::String
                    )
                {
                    return Err(ReadError::unsupported(
                        "scoped v3 reads require user fields of type boolean, int, long or string",
                    ));
                }
                if field.initial_default.is_some() {
                    return Err(ReadError::unsupported(
                        "scoped v3 reads cannot materialize initial defaults for historical files",
                    ));
                }
            }
        }
        if schemas.insert(schema.schema_id, schema).is_some() {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadUnavailable,
                "enrolled table has duplicate schema IDs".into(),
            ));
        }
    }
    let current = schemas.get(&md.current_schema_id).copied().ok_or_else(|| {
        ReadError(
            PgDatalakeReadStatus::ReadUnavailable,
            "enrolled table has no unique current schema".into(),
        )
    })?;
    let selected = if schemas.len() == 1 && snapshot.schema_id.is_none() {
        current
    } else {
        snapshot
            .schema_id
            .and_then(|id| schemas.get(&id).copied())
            .ok_or_else(|| {
                ReadError::unsupported("bound reads require a known snapshot schema ID")
            })?
    };
    let mut admitted = SnapshotSchema {
        selected,
        absent: AbsentFields::new(),
        historical: Vec::new(),
    };
    let expected = fields_by_id(selected)?;
    if schemas.len() > 1 {
        if expected.is_empty()
            || expected.iter().any(|(id, (ty, _))| {
                *id <= 0
                    || i32::try_from(*id).is_err()
                    || !matches!(
                        ty,
                        IcebergType::Boolean
                            | IcebergType::Int
                            | IcebergType::Long
                            | IcebergType::String
                    )
            })
        {
            return Err(ReadError::unsupported(
                "evolved bound reads require supported top-level fields",
            ));
        }
        // A catalog may restore a lower schema ID after a drop. Retained
        // ancestors supply evidence of files written under a higher ID.
        let ancestors = ancestor_schema_ids(md, snapshot)?;
        for &historical in schemas.values() {
            let earlier = historical.schema_id < selected.schema_id
                || (historical.schema_id != selected.schema_id
                    && ancestors.contains(&historical.schema_id));
            if earlier {
                admitted.historical.push(historical);
            }
            let found = fields_by_id(historical)?;
            for (id, (ty, required)) in &expected {
                match found.get(id) {
                    Some((other_type, other_required))
                        if *other_type == *ty && *other_required == *required => {}
                    Some(_) => return Err(ReadError::unsupported(
                        "evolved bound reads require a field's type and requiredness to be stable",
                    )),
                    None if earlier => {
                        // A default in any retained schema prevents us from
                        // interpreting a missing value as NULL.
                        if *required
                            || schemas.values().any(|schema| {
                                schema
                                    .fields
                                    .iter()
                                    .any(|other| other.id == *id && other.initial_default.is_some())
                            })
                        {
                            return Err(ReadError::unsupported(
                                "evolved bound reads require an added field to be optional and without an initial default",
                            ));
                        }
                        admitted.absent.insert(*id);
                    }
                    None => {}
                }
            }
        }
    }
    Ok(admitted)
}

/// A pin may be on any branch. Only its own parent chain can establish
/// additional schema history. An expired ancestor ends the known chain.
fn ancestor_schema_ids(
    md: &TableMetadata,
    snapshot: &Snapshot,
) -> Result<BTreeSet<i64>, ReadError> {
    use PgDatalakeReadStatus::ReadUnavailable;

    let mut snapshots = BTreeMap::new();
    for seen in &md.snapshots {
        if snapshots.insert(seen.snapshot_id, seen).is_some() {
            return Err(ReadError(ReadUnavailable, "duplicate snapshot ID".into()));
        }
    }
    let mut ids = BTreeSet::new();
    let mut next = snapshot.parent_snapshot_id;
    let mut remaining = snapshots.len();
    while let Some(parent) = next.and_then(|id| snapshots.get(&id)) {
        if remaining == 0 {
            return Err(ReadError(ReadUnavailable, "cyclic snapshot lineage".into()));
        }
        remaining -= 1;
        ids.extend(parent.schema_id);
        next = parent.parent_snapshot_id;
    }
    Ok(ids)
}

/// Resolve only historical keys needed by manifest equality deletes.
/// The delete evaluator addresses columns by name, so the latest spelling
/// by schema ID must identify one key and cannot name a projected column.
fn dropped_fields(
    admitted: &SnapshotSchema<'_>,
    mut referenced: BTreeSet<i64>,
) -> Result<IcebergFields, ReadError> {
    for field in &admitted.selected.fields {
        referenced.remove(&field.id);
    }
    let mut fields = IcebergFields::new();
    if referenced.is_empty() {
        return Ok(fields);
    }
    let mut keys = BTreeMap::new();
    for schema in &admitted.historical {
        for field in &schema.fields {
            if !referenced.contains(&field.id) {
                continue;
            }
            if field.id <= 0
                || i32::try_from(field.id).is_err()
                || !matches!(
                    field.r#type,
                    IcebergType::Boolean
                        | IcebergType::Int
                        | IcebergType::Long
                        | IcebergType::String
                )
            {
                return Err(ReadError::unsupported(
                    "a dropped equality key must have a valid ID and supported type",
                ));
            }
            if field.initial_default.is_some() {
                return Err(ReadError::unsupported(
                    "a dropped equality key must be without an initial default",
                ));
            }
            if let Some(previous) = keys.insert(field.id, field) {
                if previous.r#type != field.r#type || previous.required != field.required {
                    return Err(ReadError::unsupported(
                        "a dropped equality key must keep one type and requiredness",
                    ));
                }
            }
        }
    }
    // Resolve the entire delete inventory before the loader can open the
    // first payload. A retained higher-ID schema outside this ancestry
    // cannot establish the identity of a dropped key.
    if let Some(id) = referenced.iter().find(|id| !keys.contains_key(id)) {
        return Err(ReadError::unsupported(format!(
            "equality_id {id} is absent from the pinned schema and applicable history"
        )));
    }
    for (id, field) in keys {
        if admitted
            .selected
            .fields
            .iter()
            .any(|visible| visible.name == field.name)
            || fields.contains_key(&field.name)
        {
            return Err(ReadError::unsupported(
                "a dropped equality key has the name of another field",
            ));
        }
        fields.insert(field.name.clone(), (id, field.r#type.clone()));
    }
    Ok(fields)
}

/// The exact pin must be reachable from the current main branch. An expired
/// ancestor can terminate a retained chain before the requested pin.
fn check_main_lineage(md: &TableMetadata, pin: i64) -> Result<(), ReadError> {
    use PgDatalakeReadStatus::{ReadPinUnavailable, ReadUnavailable};
    if md.refs.get("main").is_some_and(|main| {
        main.kind != "branch" || Some(main.snapshot_id) != md.current_snapshot_id
    }) {
        return Err(ReadError(ReadUnavailable, "inconsistent main ref".into()));
    }
    let mut parents = BTreeMap::new();
    for s in &md.snapshots {
        if parents
            .insert(s.snapshot_id, s.parent_snapshot_id)
            .is_some()
        {
            return Err(ReadError(ReadUnavailable, "duplicate snapshot ID".into()));
        }
    }
    let mut next = md.current_snapshot_id;
    if next.is_some_and(|id| !parents.contains_key(&id)) {
        return Err(ReadError(
            ReadUnavailable,
            "main head is absent from metadata".into(),
        ));
    }
    let mut retained = false;
    let mut remaining = parents.len();
    while let Some(id) = next {
        let Some(parent) = parents.get(&id) else {
            break;
        };
        if remaining == 0 {
            return Err(ReadError(ReadUnavailable, "cyclic snapshot lineage".into()));
        }
        retained |= id == pin;
        remaining -= 1;
        next = *parent;
    }
    if retained {
        Ok(())
    } else {
        Err(ReadError(
            ReadPinUnavailable,
            "snapshot is outside retained main ancestry".into(),
        ))
    }
}

impl BoundReadObservation {
    /// Preserve native cancellation when scoped storage errors cross the PostgreSQL status boundary.
    pub(crate) fn plan_for_host(
        self,
        snapshot_id: i64,
        token: &ReadCancellation,
    ) -> Result<BoundSnapshotPlan, crate::published_reader::VisibleReadError> {
        let plan = self.plan_snapshot(snapshot_id, None);
        token.check()?;
        Ok(plan?)
    }

    pub(crate) fn from_catalog_pointer(
        mut root: ScopedReadRoot,
        metadata_location: &str,
        table_uuid: uuid::Uuid,
        s3: S3Options,
        interrupt: Option<ReadInterrupt>,
        errors: BoundedReadErrors,
        retain_identity: bool,
    ) -> Result<Self, ReadError> {
        root.interrupt = interrupt;
        let (io, key) = root.open(metadata_location, &s3)?;
        let bytes = fetch_metadata_bytes_bounded(
            &io,
            &key,
            SCOPED_METADATA_BYTES,
            SCOPED_METADATA_DEADLINE,
            errors,
        )?;
        let metadata = parse_published_metadata(&bytes)?;
        if metadata.table_uuid != table_uuid || metadata.location != root.uri {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadChangedBinding,
                "catalog table UUID or location differs from the enrolled binding".into(),
            ));
        }
        // Bind both the catalog pointer and the complete observed metadata,
        // including fields outside the reader's typed projection.
        let publication = retain_identity.then(|| {
            let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
            hash.update(&metadata_location.len().to_be_bytes());
            hash.update(metadata_location.as_bytes());
            hash.update(&bytes);
            hash.finish().as_ref().try_into().unwrap()
        });
        Ok(Self {
            publication,
            root,
            metadata,
            s3,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn observe_local(
        mut root: ScopedReadRoot,
        uri: &str,
        uuid: uuid::Uuid,
        digest: &str,
        token: &ReadCancellation,
    ) -> Result<Self, ReadError> {
        use crate::catalog::digest::{hex_digest, sha256};
        let s3 = S3Options::default();
        root.interrupt = Some(ReadInterrupt::Token(token.clone()));
        let (io, key) = root.open(uri, &s3)?;
        let bytes = io.get_bytes_bounded_with_errors(
            &key,
            SCOPED_METADATA_BYTES as u64,
            SCOPED_METADATA_DEADLINE,
            BoundedReadErrors::Provider,
        )?;
        if hex_digest(sha256(&bytes)) != digest {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadChangedBinding,
                "stored metadata digest differs".into(),
            ));
        }
        let bytes = crate::storage::expand_metadata_bounded(bytes, SCOPED_METADATA_BYTES)?;
        let metadata = parse_published_metadata(&bytes)?;
        if metadata.table_uuid != uuid || metadata.location != root.uri() {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadChangedBinding,
                "static table UUID or published root differs".into(),
            ));
        }
        Ok(Self {
            root,
            metadata,
            s3,
            publication: None,
        })
    }

    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub(crate) fn inventory(
        &self,
        cache: &crate::InventoryCache,
        domain: [u8; 32],
        pin: i64,
        schema: i32,
    ) -> Option<crate::reuse::inventory::Attempt> {
        let bucket = match &self.root.backend {
            ReadBackend::S3 { bucket, .. } => bucket,
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(_) => return None,
        };
        let storage = crate::reuse::identity::bound_handle_key(
            self.metadata.table_uuid,
            pin,
            self.root.uri(),
            bucket,
            &self.s3,
        );
        cache.attempt(domain, storage, self.publication?, schema)
    }

    pub(crate) fn plan_snapshot(
        self,
        snapshot_id: i64,
        predicate: Option<&ScanPredicate>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        self.plan_checked(snapshot_id, predicate, None, None)
    }

    pub(crate) fn plan_recorded(
        self,
        snapshot_id: i64,
        schema_id: i32,
        manifest_sha256: Option<&str>,
        inventory: Option<&crate::reuse::inventory::Attempt>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        check_main_lineage(self.metadata(), snapshot_id)?;
        self.plan_checked(
            snapshot_id,
            None,
            Some((schema_id, manifest_sha256)),
            inventory,
        )
    }

    fn plan_checked(
        self,
        snapshot_id: i64,
        predicate: Option<&ScanPredicate>,
        recorded: Option<(i32, Option<&str>)>,
        inventory: Option<&crate::reuse::inventory::Attempt>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        let md = self.metadata();
        let mut matches = md
            .snapshots
            .iter()
            .filter(|snapshot| snapshot.snapshot_id == snapshot_id);
        let snapshot = matches.next().ok_or_else(|| {
            ReadError(
                PgDatalakeReadStatus::ReadPinUnavailable,
                "requested snapshot is absent from the enrolled table".into(),
            )
        })?;
        if matches.next().is_some() {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadUnavailable,
                "enrolled table has duplicate entries for the requested snapshot ID".into(),
            ));
        }
        let admitted = snapshot_schema(md, snapshot)?;
        let schema = admitted.selected;
        if recorded.is_some_and(|(id, _)| i64::from(id) != schema.schema_id) {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadChangedBinding,
                "recorded schema differs from selected snapshot".into(),
            ));
        }
        // v3 always binds by physical ID, including files retained by an upgrade.
        let field_mode = if md.format_version == FormatVersion::V3 || md.schemas.len() > 1 {
            ScopedFieldMode::Evolved
        } else if md.properties.contains_key("schema.name-mapping.default") {
            ScopedFieldMode::StableWithNameMapping
        } else {
            ScopedFieldMode::Stable
        };
        // Both admitted formats use manifest lists. A new metadata layout
        // must supply its own pinned task inventory at this boundary.
        //
        // The scan takes the setting here, when it is prepared, never when a
        // file opens: its files open later, outside any executor statement
        // for a published reader. Under the statement scope (spec 23 §4) the
        // scan acquires one handle for its first object and reads every other
        // object through a clone of it. The observation that admitted it
        // read the metadata through a handle of its own and is not part of it.
        #[cfg(feature = "host-integration")]
        let share = crate::reuse::scope::scan_shares();
        #[cfg(not(feature = "host-integration"))]
        let share = true;
        let authority = if matches!(self.root.backend, ReadBackend::S3 { .. }) && share {
            // Each recorded host open is a new grant and must validate
            // its own data pins, even inside an active SQL statement.
            #[cfg(feature = "host-integration")]
            let handle = if recorded.is_some() {
                self.root.open_handle(&snapshot.manifest_list, &self.s3)?
            } else {
                self.root.scan_handle(
                    &snapshot.manifest_list,
                    md.table_uuid,
                    snapshot.snapshot_id,
                    &self.s3,
                )?
            };
            #[cfg(not(feature = "host-integration"))]
            let handle = self.root.open_handle(&snapshot.manifest_list, &self.s3)?;
            crate::reuse::authority::ReadAuthority::Scan {
                handle: handle.into(),
            }
        } else {
            crate::reuse::authority::ReadAuthority::PerOpen
        };
        let plan = match md.format_version {
            FormatVersion::V2 | FormatVersion::V3 => crate::scan::plan_snapshot(
                md,
                snapshot,
                Some(schema),
                Some(&self.s3),
                predicate,
                crate::scan::SnapshotScope::Bound {
                    root: &self.root,
                    manifest_sha256: recorded.and_then(|(_, hash)| hash),
                    inventory,
                },
                &authority,
            ),
        }
        .map_err(|error| match error {
            StorageError::Precondition(message) if recorded.is_some() => {
                ReadError(PgDatalakeReadStatus::ReadChangedBinding, message)
            }
            other => ReadError::from(other),
        })?;
        plan.validate_scoped_content(md.format_version, &self.root)?;
        let referenced = plan
            .delete_tasks
            .iter()
            .map(|task| &task.entry.data_file)
            .filter(|file| file.content == crate::manifest::DataContent::EqualityDeletes)
            .filter_map(|file| file.equality_ids.as_ref())
            .flatten()
            .map(|id| i64::from(*id))
            .collect();
        let dropped = dropped_fields(&admitted, referenced)?;
        let mut absent = admitted.absent;
        absent.extend(dropped.values().map(|(id, _)| *id));
        let schema = schema.clone();
        let format_version = md.format_version;
        Ok(BoundSnapshotPlan {
            #[cfg(all(any(test, pgdatalake_backend_fixture), feature = "host-integration"))]
            recorded: recorded.is_some(),
            format_version,
            plan,
            s3: self.s3,
            schema,
            root: self.root,
            authority,
            field_mode,
            absent,
            dropped,
            predicate: predicate.cloned(),
        })
    }
}

impl ReadBinding {
    pub(crate) fn table_uuid(&self) -> uuid::Uuid {
        self.table_uuid
    }

    pub(crate) fn with_request_meter(mut self, meter: S3RequestMeter) -> Self {
        self.root = self.root.with_request_meter(meter);
        self
    }

    pub(crate) fn new(
        table_uuid: &str,
        root: String,
        catalog_prefix: String,
        region: String,
        endpoint: &str,
        token: String,
    ) -> Result<Self, ReadError> {
        let uuid = uuid::Uuid::parse_str(table_uuid)
            .map_err(|_| ReadError::unsupported("expected a canonical table UUID"))?;
        if uuid.to_string() != table_uuid
            || (!catalog_prefix.is_empty() && !valid_path(&catalog_prefix))
            || region.is_empty()
            || !region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(ReadError::unsupported(
                "invalid table UUID, catalog prefix or S3 signing region",
            ));
        }
        Ok(Self {
            root: ScopedReadRoot::parse_s3(root)?,
            table_uuid: uuid,
            catalog_prefix,
            region,
            catalog: Arc::new(ScopedCatalogReader::new(
                &checked_endpoint(endpoint, false)?,
                token,
            )?),
        })
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn scan(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::storage::S3ClientOptions,
        predicate: Option<&ScanPredicate>,
        selector: Option<&SnapshotSelector>,
        interrupt: Option<ReadInterruptProbe>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        let Some(SnapshotSelector::Id { value }) = selector else {
            return Err(ReadError::unsupported(
                "bound reads require an explicit snapshot ID",
            ));
        };
        // The observation is one step with its own outcome: a missing
        // metadata object is not a lost held object, on this path any more
        // than on the managed one.
        self.observe(namespace, table, client, interrupt)
            .map_err(observation_error)?
            .plan_snapshot(*value, predicate)
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::storage::S3ClientOptions,
        interrupt: Option<ReadInterruptProbe>,
    ) -> Result<BoundReadObservation, ReadError> {
        self.observe_with_interrupt(
            namespace,
            table,
            client,
            interrupt.map(ReadInterrupt::Probe),
            BoundedReadErrors::Transport,
            false,
        )
    }

    pub(crate) fn observe_with_interrupt(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::storage::S3ClientOptions,
        interrupt: Option<ReadInterrupt>,
        errors: BoundedReadErrors,
        retain_identity: bool,
    ) -> Result<BoundReadObservation, ReadError> {
        // Names form URL path segments. Refuse dot segments before URL handling.
        if namespace.is_empty()
            || namespace
                .iter()
                .any(|part| matches!(*part, "" | "." | ".."))
            || matches!(table, "" | "." | "..")
        {
            return Err(ReadError::unsupported(
                "bound reads require a table namespace and name",
            ));
        }
        let (Some(s3_endpoint), Some(access_key_id), Some(secret_access_key)) = (
            client.endpoint,
            client.access_key_id,
            client.secret_access_key,
        ) else {
            return Err(ReadError::unsupported(
                "bound reads require a configured S3 endpoint and mapped static S3 credentials",
            ));
        };
        let s3 = S3Options {
            endpoint: Some(checked_endpoint(&s3_endpoint, true)?),
            region: Some(self.region.clone()),
            access_key_id: Some(access_key_id),
            secret_access_key: Some(secret_access_key),
            path_style: true,
        };

        // The operator provides the exact route. Fetching configuration could
        // accept delegated storage credentials or change the route or profile.
        let prefix = (!self.catalog_prefix.is_empty()).then_some(self.catalog_prefix.as_str());
        let metadata_location = self.catalog.load_metadata_location(
            namespace,
            table,
            prefix,
            SCOPED_METADATA_BYTES,
            SCOPED_METADATA_DEADLINE,
            interrupt.as_ref(),
        )?;

        BoundReadObservation::from_catalog_pointer(
            self.root.clone(),
            &metadata_location,
            self.table_uuid,
            s3,
            interrupt,
            errors,
            retain_identity,
        )
    }
}

/// Supported formats share the typed metadata decoder on the normal path.
/// A future format may change the remainder of the document. Inspect only
/// its version on failure, without reinterpreting it as an older layout.
fn parse_published_metadata(bytes: &[u8]) -> Result<TableMetadata, ReadError> {
    #[derive(serde::Deserialize)]
    struct VersionTag {
        #[serde(rename = "format-version")]
        version: u32,
    }
    serde_json::from_slice(bytes).map_err(|_| {
        if let Ok(tag) = serde_json::from_slice::<VersionTag>(bytes) {
            if FormatVersion::from_number(tag.version).is_none() {
                return ReadError::unsupported(format!(
                    "unsupported Iceberg table format-version {}",
                    tag.version
                ));
            }
        }
        ReadError::from(StorageError::Decode("invalid scoped metadata JSON".into()))
    })
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;

    #[test]
    fn storage_outcomes_distinguish_absent_and_version_mismatch() {
        let absent: ReadError = StorageError::NotFound("gone".into()).into();
        assert_eq!(absent.0, PgDatalakeReadStatus::ReadObjectAbsent);
        // A precondition failure is not yet a version mismatch: the storage
        // layer uses the same variant for local integrity and transport.
        let precondition: ReadError = StorageError::Precondition("412".into()).into();
        assert_eq!(precondition.0, PgDatalakeReadStatus::ReadUnavailable);
        let denied: ReadError = StorageError::ReadDenied("403".into()).into();
        assert_eq!(denied.0, PgDatalakeReadStatus::ReadDenied);
        let unknown: ReadError = StorageError::Http("503".into()).into();
        assert_eq!(unknown.0, PgDatalakeReadStatus::ReadUnavailable);
    }

    #[test]
    fn an_observation_failure_is_not_a_lost_object() {
        let absent = ReadError(PgDatalakeReadStatus::ReadObjectAbsent, "gone".into());
        assert_eq!(
            observation_error(absent).0,
            PgDatalakeReadStatus::ReadObservationFailed
        );
        let denied = ReadError(PgDatalakeReadStatus::ReadDenied, "403".into());
        assert_eq!(
            observation_error(denied).0,
            PgDatalakeReadStatus::ReadDenied
        );
        let missing = ReadError(PgDatalakeReadStatus::ReadCatalogNotFound, "no table".into());
        assert_eq!(
            observation_error(missing).0,
            PgDatalakeReadStatus::ReadCatalogNotFound
        );
        let unusable = ReadError(PgDatalakeReadStatus::ReadUnavailable, "bad metadata".into());
        assert_eq!(
            observation_error(unusable).0,
            PgDatalakeReadStatus::ReadUnavailable
        );
    }

    #[test]
    fn a_bound_scan_keeps_a_failed_observation_from_a_lost_object() {
        use serde_json::json;
        use tiny_http::{Header, Response, Server};

        const UUID: &str = "2a830328-da37-4b0b-a867-78912e62c620";
        const ROOT: &str = "s3://warehouse/ns/events";
        const PIN: i64 = 9_007_199_254_740_993;
        // What the origin withholds, what a bound scan reports for it, and
        // whether the observation succeeded and planning began.
        for (without, expected, planned) in [
            (
                "metadata object",
                PgDatalakeReadStatus::ReadObservationFailed,
                false,
            ),
            (
                "manifest list",
                PgDatalakeReadStatus::ReadObjectAbsent,
                true,
            ),
        ] {
            let server = Server::http("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", server.server_addr().to_ip().unwrap());
            let worker = std::thread::spawn(move || {
                let recv = || {
                    server
                        .recv_timeout(Duration::from_secs(3))
                        .unwrap()
                        .unwrap()
                };
                let header = |name: &str, value: &str| Header::from_bytes(name, value).unwrap();
                let catalog = recv();
                assert_eq!(catalog.url(), "/v1/site/namespaces/ns/tables/events");
                catalog
                    .respond(Response::from_string(
                        json!({"metadata-location": format!("{ROOT}/metadata/current.json")})
                            .to_string(),
                    ))
                    .unwrap();
                let object = recv();
                assert_eq!(object.url(), "/warehouse/ns/events/metadata/current.json");
                let withheld = || Response::from_string("NoSuchKey").with_status_code(404);
                if planned {
                    let metadata = json!({
                        "format-version": 2,
                        "table-uuid": UUID,
                        "location": ROOT,
                        "schemas": [
                            {"type": "struct", "schema-id": 0, "fields": [
                                {"id": 1, "name": "id", "required": true, "type": "long"}
                            ]}
                        ],
                        "current-schema-id": 0,
                        "current-snapshot-id": PIN,
                        "snapshots": [
                            {"snapshot-id": PIN, "schema-id": 0, "timestamp-ms": 1000,
                             "manifest-list": format!("{ROOT}/metadata/retained.avro")}
                        ]
                    })
                    .to_string();
                    let content_range =
                        format!("bytes 0-{}/{}", metadata.len() - 1, metadata.len());
                    object
                        .respond(
                            Response::from_string(metadata)
                                .with_status_code(206)
                                .with_header(header("Content-Range", &content_range))
                                .with_header(header("ETag", r#""fixture""#))
                                .with_header(header(
                                    "Last-Modified",
                                    "Mon, 01 Jan 2024 00:00:00 GMT",
                                )),
                        )
                        .unwrap();
                    let manifest = recv();
                    assert_eq!(
                        manifest.url(),
                        "/warehouse/ns/events/metadata/retained.avro"
                    );
                    manifest.respond(withheld()).unwrap();
                } else {
                    object.respond(withheld()).unwrap();
                }
                // A failed observation opens nothing else, and a refused plan
                // retries nothing.
                assert!(server
                    .recv_timeout(Duration::from_millis(200))
                    .unwrap()
                    .is_none());
            });

            let binding = ReadBinding::new(
                UUID,
                ROOT.into(),
                "site".into(),
                "us-east-1".into(),
                &endpoint,
                "fixture".into(),
            )
            .unwrap();
            let selector = SnapshotSelector::Id { value: PIN };
            let Err(error) = binding.scan(
                &["ns"],
                "events",
                crate::storage::S3ClientOptions {
                    endpoint: Some(endpoint),
                    access_key_id: Some("test-key".into()),
                    secret_access_key: Some("test-secret".into()),
                    ..Default::default()
                },
                None,
                Some(&selector),
                None,
            ) else {
                panic!("a bound scan over an origin without its {without} must fail");
            };
            assert_eq!(error.0, expected, "without the {without}");
            worker.join().unwrap();
        }
    }

    #[test]
    fn v3_rejects_unimplemented_schema_semantics_before_manifest_io() {
        use serde_json::json;

        let field = json!({"id": 7, "name": "score", "type": "long", "required": false});
        for (key, value) in [
            ("initial-default", json!(42)),
            ("id", json!(2_147_483_540_i64)),
            ("type", json!("variant")),
        ] {
            let mut field = field.clone();
            field[key] = value;
            let metadata: TableMetadata = serde_json::from_value(json!({
                "format-version": 3, "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
                "location": "s3://warehouse/ns/events",
                "schemas": [{"schema-id": 0, "type": "struct", "fields": [field]}],
                "current-schema-id": 0,
                "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1, "schema-id": 0,
                               "manifest-list": "s3://warehouse/ns/events/list.avro"}]
            }))
            .unwrap();
            let result = snapshot_schema(&metadata, &metadata.snapshots[0]);
            assert!(
                matches!(
                    result,
                    Err(ReadError(PgDatalakeReadStatus::ReadUnsupported, _))
                ),
                "{key}: {result:?}"
            );
        }
    }

    #[test]
    fn catalog_refusals_preserve_their_outcomes_without_storage_access() {
        for (code, expected) in [
            (404, PgDatalakeReadStatus::ReadCatalogNotFound),
            (503, PgDatalakeReadStatus::ReadUnavailable),
            (401, PgDatalakeReadStatus::ReadDenied),
            (403, PgDatalakeReadStatus::ReadDenied),
        ] {
            let fixture = tiny_http::Server::http("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", fixture.server_addr().to_ip().unwrap());
            let worker = std::thread::spawn(move || {
                let request = fixture
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.url(), "/v1/namespaces/ns/tables/events");
                request.respond(tiny_http::Response::from_string(
                    r#"{"metadata-location":"s3://warehouse/ns/events/metadata/current.json"}"#,
                ).with_status_code(code)).unwrap();
                assert!(fixture
                    .recv_timeout(Duration::from_millis(100))
                    .unwrap()
                    .is_none());
            });
            let binding = ReadBinding::new(
                "2a830328-da37-4b0b-a867-78912e62c620",
                "s3://warehouse/ns/events".into(),
                String::new(),
                "us-east-1".into(),
                &endpoint,
                "fixture".into(),
            )
            .unwrap();
            let Err(error) = binding.observe(
                &["ns"],
                "events",
                crate::storage::S3ClientOptions {
                    endpoint: Some(endpoint),
                    access_key_id: Some("fixture".into()),
                    secret_access_key: Some("fixture".into()),
                    ..Default::default()
                },
                None,
            ) else {
                panic!("catalog HTTP {code} must refuse the read before S3");
            };
            worker.join().unwrap();
            assert_eq!(error.0, expected, "catalog HTTP {code}");
        }
    }

    #[test]
    fn catalog_run_pin_requires_retained_main_ancestry() {
        let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2, "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "location": "s3://warehouse/ns/events", "schemas": [], "current-schema-id": 0,
            "current-snapshot-id": 12, "refs": {"main": {"type":"branch","snapshot-id":12}},
            "snapshots": [
                {"snapshot-id":10,"timestamp-ms":1,"manifest-list":"parent"},
                {"snapshot-id":12,"parent-snapshot-id":10,"timestamp-ms":2,"manifest-list":"main"},
                {"snapshot-id":13,"parent-snapshot-id":10,"timestamp-ms":2,"manifest-list":"audit"}
            ]
        }))
        .unwrap();
        assert!(check_main_lineage(&metadata, 10).is_ok());
        for pin in [13, 99] {
            assert!(matches!(
                check_main_lineage(&metadata, pin),
                Err(ReadError(PgDatalakeReadStatus::ReadPinUnavailable, _))
            ));
        }
        metadata.refs.get_mut("main").unwrap().snapshot_id = 13;
        assert!(matches!(
            check_main_lineage(&metadata, 13),
            Err(ReadError(PgDatalakeReadStatus::ReadUnavailable, _))
        ));
        metadata.refs.clear();
        metadata.snapshots[1].parent_snapshot_id = Some(12);
        for pin in [12, 10] {
            assert!(matches!(
                check_main_lineage(&metadata, pin),
                Err(ReadError(PgDatalakeReadStatus::ReadUnavailable, _))
            ));
        }
        metadata.snapshots[1].parent_snapshot_id = Some(9);
        assert!(check_main_lineage(&metadata, 12).is_ok());
        assert!(matches!(
            check_main_lineage(&metadata, 10),
            Err(ReadError(PgDatalakeReadStatus::ReadPinUnavailable, _))
        ));
    }

    #[test]
    fn one_approved_observation_plans_its_exact_retained_pin() {
        use serde_json::json;
        use tiny_http::{Header, Response, Server};

        const UUID: &str = "2a830328-da37-4b0b-a867-78912e62c620";
        const ROOT: &str = "s3://warehouse/ns/events";
        const PIN: i64 = 9_007_199_254_740_993;
        let server = Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr().to_ip().unwrap());
        let worker = std::thread::spawn(move || {
            let recv = || {
                server
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap()
                    .unwrap()
            };
            let header = |name: &str, value: &str| Header::from_bytes(name, value).unwrap();
            let catalog = recv();
            assert_eq!(catalog.url(), "/v1/site/namespaces/ns/tables/events");
            catalog
                .respond(Response::from_string(
                    json!({"metadata-location": format!("{ROOT}/metadata/current.json"),
                           "metadata": {"location": "s3://foreign/unsafe"}})
                    .to_string(),
                ))
                .unwrap();
            let object = recv();
            assert_eq!(object.url(), "/warehouse/ns/events/metadata/current.json");
            assert!(object
                .headers()
                .iter()
                .any(|field| field.field.equiv("Range")));
            let metadata = json!({
                "format-version": 2,
                "table-uuid": UUID,
                "location": ROOT,
                "schemas": [
                    {"type": "struct", "schema-id": 0, "fields": [
                        {"id": 1, "name": "old_id", "required": true, "type": "long"},
                        {"id": 2, "name": "label", "required": false, "type": "string"}
                    ]},
                    {"type": "struct", "schema-id": 1, "fields": [
                        {"id": 2, "name": "label", "required": false, "type": "string"},
                        {"id": 1, "name": "new_id", "required": true, "type": "long"}
                    ]}
                ],
                "current-schema-id": 1,
                "current-snapshot-id": PIN+1,
                "snapshots": [
                    {"snapshot-id": PIN, "schema-id": 0, "timestamp-ms": 1000, "manifest-list": format!("{ROOT}/metadata/retained.avro")},
                    {"snapshot-id": PIN+1, "schema-id": 1, "timestamp-ms": 1001, "manifest-list": format!("{ROOT}/metadata/current.avro")}
                ]
            })
            .to_string();
            let content_range = format!("bytes 0-{}/{}", metadata.len() - 1, metadata.len());
            let etag = header("ETag", r#""fixture""#);
            let modified = header("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT");
            object
                .respond(
                    Response::from_string(metadata)
                        .with_status_code(206)
                        .with_header(header("Content-Range", &content_range))
                        .with_header(etag.clone())
                        .with_header(modified.clone()),
                )
                .unwrap();
            let manifest = recv();
            assert_eq!(
                manifest.url(),
                "/warehouse/ns/events/metadata/retained.avro"
            );
            manifest
                .respond(
                    Response::from_data(
                        crate::snapshot_write::build_manifest_list_bytes(&[]).unwrap(),
                    )
                    .with_header(etag)
                    .with_header(modified),
                )
                .unwrap();
        });

        let binding = ReadBinding::new(
            UUID,
            ROOT.into(),
            "site".into(),
            "us-east-1".into(),
            &endpoint,
            "fixture".into(),
        )
        .unwrap();
        let observation = binding
            .observe(
                &["ns"],
                "events",
                crate::storage::S3ClientOptions {
                    endpoint: Some(endpoint),
                    access_key_id: Some("test-key".into()),
                    secret_access_key: Some("test-secret".into()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(observation.metadata().current_snapshot_id, Some(PIN + 1));
        let planned = observation.plan_snapshot(PIN, None).unwrap();
        assert_eq!(planned.plan.snapshot_id, PIN);
        assert_eq!(planned.plan.schema_id, 0);
        assert_eq!(planned.schema.fields[0].name, "old_id");
        assert_eq!(planned.schema.fields[1].name, "label");
        assert!(planned.plan.tasks.is_empty() && planned.plan.delete_tasks.is_empty());
        let prepared = planned.prepare().unwrap();
        let Err(error) = prepared.open_task(0, &["old_id"], ReadTaskOptions::default()) else {
            panic!("an admitted empty snapshot cannot open a data task");
        };
        assert_eq!(error.to_string(), "task 0 out of range");
        worker.join().unwrap();
    }

    #[test]
    fn incompatible_pin_schema_is_refused_before_opening_a_manifest() {
        use serde_json::json;

        const ROOT: &str = "s3://warehouse/ns/events";
        for schema_id in [Some(0), None, Some(1)] {
            let metadata = serde_json::from_value(json!({
                "format-version": 2,
                "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
                "location": ROOT,
                "schemas": [
                    {"type": "struct", "schema-id": 0, "fields": []},
                    {"type": "struct", "schema-id": 1, "fields": []}
                ],
                "current-schema-id": 1,
                "current-snapshot-id": 42,
                "snapshots": [{
                    "snapshot-id": 42, "timestamp-ms": 1000, "schema-id": schema_id,
                    "manifest-list": "s3://warehouse/ns/other/untouchable.avro"
                }]
            }))
            .unwrap();
            let observation = BoundReadObservation {
                publication: None,
                root: ScopedReadRoot::parse_s3(ROOT.into()).unwrap(),
                metadata,
                s3: S3Options::default(),
            };
            let Err(error) = observation.plan_snapshot(42, None) else {
                panic!("historical pin without a compatible schema was accepted");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{error:?}");
        }
    }

    // These fixture builders embed their arguments in the returned JSON.
    #[allow(clippy::needless_pass_by_value)]
    fn pin_metadata(schemas: serde_json::Value, selected: i64) -> TableMetadata {
        serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "location": "s3://warehouse/ns/events",
            "schemas": schemas,
            "current-schema-id": 1,
            "current-snapshot-id": 42,
            "snapshots": [{
                "snapshot-id": 42, "timestamp-ms": 1000, "schema-id": selected,
                "manifest-list": "s3://warehouse/ns/events/metadata/untouchable.avro"
            }]
        }))
        .unwrap()
    }
    #[allow(clippy::needless_pass_by_value)]
    fn schema(id: i64, fields: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"type": "struct", "schema-id": id, "fields": fields})
    }
    fn id() -> serde_json::Value {
        serde_json::json!({"id": 1, "name": "id", "required": true, "type": "long"})
    }

    /// Module 06b, a bound read of a table that evolved (spec 05 §4). A
    /// field an earlier schema lacks was added by the snapshot's time: it
    /// is admitted when optional and without an initial default, and is the
    /// one a file written before it may lack; required or defaulted so, it
    /// is refused. A field only a later schema has was added after the
    /// snapshot and does not concern it. A snapshot whose schema dropped a
    /// field is admitted, the field carried for the deletes keyed on it
    /// (`bound_reads_admit_a_table_that_dropped_a_field`); a field whose
    /// type or requiredness differs between two schemas is refused.
    #[test]
    fn bound_reads_admit_a_table_that_added_optional_fields() {
        use serde_json::json;

        fn label(required: bool) -> serde_json::Value {
            json!({"id": 2, "name": "label", "required": required, "type": "string"})
        }
        fn label_as_long() -> serde_json::Value {
            json!({"id": 2, "name": "label", "required": false, "type": "long"})
        }
        fn extra(required: bool, default: Option<&str>) -> serde_json::Value {
            json!({"id": 3, "name": "extra", "required": required, "type": "string",
                   "initial-default": default})
        }
        let earlier = json!([id(), label(false)]);
        let optional = json!([id(), label(false), extra(false, None)]);

        // the files written under the earlier schema lack field 3 and read
        // NULL for it
        let md = pin_metadata(
            json!([schema(0, earlier.clone()), schema(1, optional.clone())]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let admitted = snapshot_schema(&md, snapshot).expect("an added optional field is admitted");
        assert_eq!(admitted.selected.schema_id, 1);
        assert_eq!(admitted.absent, BTreeSet::from([3]));

        // the earlier snapshot is admitted as well, and has nothing to lack
        let md = pin_metadata(json!([schema(0, earlier.clone()), schema(1, optional)]), 0);
        let snapshot = &md.snapshots[0];
        let admitted = snapshot_schema(&md, snapshot).expect("the earlier snapshot is admitted");
        assert_eq!(admitted.selected.schema_id, 0);
        assert!(admitted.absent.is_empty());

        // a field only a later schema has was added after this snapshot:
        // the earlier snapshot is admitted whatever that addition is
        for later in [
            json!([id(), label(false), extra(true, None)]),
            json!([id(), label(false), extra(false, Some("x"))]),
        ] {
            let md = pin_metadata(json!([schema(0, earlier.clone()), schema(1, later)]), 0);
            let snapshot = &md.snapshots[0];
            let admitted = snapshot_schema(&md, snapshot)
                .expect("a later addition does not concern this snapshot");
            assert_eq!(admitted.selected.schema_id, 0);
            assert!(admitted.absent.is_empty());
        }

        // an addition the snapshot's schema has must be optional and
        // without an initial default
        for addition in [extra(true, None), extra(false, Some("x"))] {
            let md = pin_metadata(
                json!([
                    schema(0, earlier.clone()),
                    schema(1, json!([id(), label(false), addition]))
                ]),
                1,
            );
            let snapshot = &md.snapshots[0];
            let Err(error) = snapshot_schema(&md, snapshot) else {
                panic!("a required or defaulted addition was admitted");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{error:?}");
            assert!(
                error.1.contains("optional and without an initial default"),
                "{error:?}"
            );
        }

        // a default any retained schema carried for the added field refuses
        // it: the files written before it would read NULL where that
        // default stood
        let md = pin_metadata(
            json!([
                schema(0, earlier.clone()),
                schema(1, json!([id(), label(false), extra(false, None)])),
                schema(2, json!([id(), label(false), extra(false, Some("x"))]))
            ]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let Err(error) = snapshot_schema(&md, snapshot) else {
            panic!("an added field a later schema defaulted was admitted");
        };
        assert!(
            error.1.contains("optional and without an initial default"),
            "{error:?}"
        );

        // a snapshot whose schema dropped a field an earlier schema has is
        // admitted: the plan carries the dropped field for the equality
        // deletes keyed on it (bound_reads_admit_a_table_that_dropped_a_field)
        let md = pin_metadata(
            json!([
                schema(0, json!([id(), label(false), extra(false, None)])),
                schema(1, earlier.clone())
            ]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let admitted = snapshot_schema(&md, snapshot).expect("a dropped field is admitted");
        assert_eq!(admitted.selected.schema_id, 1);
        assert_eq!(
            all_dropped(&admitted).unwrap(),
            BTreeMap::from([(
                "extra".to_owned(),
                (3, crate::catalog::metadata::IcebergType::String)
            )])
        );
        assert!(
            admitted.absent.is_empty(),
            "the dropped field is not one a file written before an addition lacks"
        );

        // a field two schemas disagree on is refused for either snapshot
        for (earlier, later) in [
            (
                earlier.clone(),
                json!([id(), label(true), extra(false, None)]),
            ),
            (
                json!([id(), label_as_long()]),
                json!([id(), label(false), extra(false, None)]),
            ),
        ] {
            for selected in [0, 1] {
                let md = pin_metadata(
                    json!([schema(0, earlier.clone()), schema(1, later.clone())]),
                    selected,
                );
                let snapshot = &md.snapshots[0];
                let Err(error) = snapshot_schema(&md, snapshot) else {
                    panic!("a changed field was admitted (schema {selected})");
                };
                assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{error:?}");
                assert!(
                    error
                        .1
                        .contains("a field's type and requiredness to be stable"),
                    "{error:?}"
                );
            }
        }
    }

    /// The dropped fields carried when an equality delete is keyed on
    /// every one of them: the admission's whole rule, for each.
    fn all_dropped(admitted: &SnapshotSchema<'_>) -> Result<IcebergFields, ReadError> {
        let referenced = admitted
            .historical
            .iter()
            .flat_map(|schema| schema.fields.iter().map(|field| field.id))
            .collect();
        dropped_fields(admitted, referenced)
    }

    /// A dropped field needs an unambiguous name, stable type and
    /// requiredness, and no initial default only when a delete uses it.
    #[test]
    fn bound_reads_admit_a_table_that_dropped_a_field() {
        use crate::catalog::metadata::IcebergType;
        use serde_json::json;

        fn field(id: i64, name: &str, ty: &str, default: Option<&str>) -> serde_json::Value {
            json!({"id": id, "name": name, "required": false, "type": ty,
                   "initial-default": default})
        }
        let tag = |default: Option<&str>| field(3, "tag", "string", default);
        let dropped = |schemas: serde_json::Value, selected: i64| {
            let md = pin_metadata(schemas, selected);
            let snapshot = &md.snapshots[0];
            let admitted = snapshot_schema(&md, snapshot).expect("the schema is admitted");
            all_dropped(&admitted).unwrap()
        };
        let refused = |schemas: serde_json::Value, selected: i64, message: &str| {
            let md = pin_metadata(schemas, selected);
            let snapshot = &md.snapshots[0];
            let admitted = snapshot_schema(&md, snapshot)
                .expect("the snapshot's own fields are admitted; the dropped ones decide");
            let Err(error) = all_dropped(&admitted) else {
                panic!("a dropped field was admitted where {message} was owed");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{error:?}");
            assert!(error.1.contains(message), "{error:?}");
        };

        // dropped: admitted, carried by its name for the deletes keyed on it
        let md = pin_metadata(
            json!([
                schema(0, json!([id(), tag(None)])),
                schema(1, json!([id()]))
            ]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let admitted = snapshot_schema(&md, snapshot).expect("a dropped field is admitted");
        assert_eq!(
            all_dropped(&admitted).unwrap(),
            BTreeMap::from([("tag".to_owned(), (3, IcebergType::String))])
        );
        assert!(admitted.absent.is_empty());

        // the snapshot before the drop is not concerned by it
        assert!(dropped(
            json!([
                schema(0, json!([id(), tag(None)])),
                schema(1, json!([id()]))
            ]),
            0
        )
        .is_empty());

        // a required field drops as well: nothing projects it
        let required_tag = json!({"id": 3, "name": "tag", "required": true, "type": "string",
                                  "initial-default": null});
        assert_eq!(
            dropped(
                json!([
                    schema(0, json!([id(), required_tag])),
                    schema(1, json!([id()]))
                ]),
                1
            ),
            BTreeMap::from([("tag".to_owned(), (3, IcebergType::String))])
        );

        // the name is the one the last earlier schema gave the field
        assert_eq!(
            dropped(
                json!([
                    schema(0, json!([id(), field(3, "tag", "string", None)])),
                    schema(1, json!([id(), field(3, "label", "string", None)])),
                    schema(2, json!([id()]))
                ]),
                2,
            ),
            BTreeMap::from([("label".to_owned(), (3, IcebergType::String))])
        );

        // every type this reader carries a key column for
        for ty in ["boolean", "int", "long"] {
            assert_eq!(
                dropped(
                    json!([
                        schema(0, json!([id(), field(3, "tag", ty, None)])),
                        schema(1, json!([id()]))
                    ]),
                    1,
                )
                .len(),
                1,
                "{ty}"
            );
        }

        // a name the snapshot's schema uses again cannot tell the delete's key
        // from the new field
        refused(
            json!([
                schema(0, json!([id(), field(3, "tag", "string", None)])),
                schema(1, json!([id(), field(4, "tag", "string", None)]))
            ]),
            1,
            "name of another field",
        );
        // nor can two dropped fields under one name
        refused(
            json!([
                schema(0, json!([id(), field(3, "tag", "string", None)])),
                schema(1, json!([id(), field(5, "tag", "string", None)])),
                schema(2, json!([id()]))
            ]),
            2,
            "name of another field",
        );
        // a defaulted field would read its default where this reader reads NULL
        refused(
            json!([
                schema(0, json!([id(), tag(Some("x"))])),
                schema(1, json!([id()]))
            ]),
            1,
            "without an initial default",
        );
        refused(
            json!([
                schema(0, json!([id(), tag(None)])),
                schema(1, json!([id(), tag(Some("x"))])),
                schema(2, json!([id()]))
            ]),
            2,
            "without an initial default",
        );
        // a field two earlier schemas typed differently
        refused(
            json!([
                schema(0, json!([id(), field(3, "tag", "string", None)])),
                schema(1, json!([id(), field(3, "tag", "long", None)])),
                schema(2, json!([id()]))
            ]),
            2,
            "keep one type",
        );
        refused(
            json!([
                schema(0, json!([id(), required_tag])),
                schema(1, json!([id(), tag(None)])),
                schema(2, json!([id()]))
            ]),
            2,
            "requiredness",
        );
        // a type this reader carries no key column for
        refused(
            json!([
                schema(0, json!([id(), field(3, "tag", "date", None)])),
                schema(1, json!([id()]))
            ]),
            1,
            "supported type",
        );

        // the rules are a delete's: a dropped field no equality delete is
        // keyed on is carried by no one, whatever its type, default or name
        let md = pin_metadata(
            json!([
                schema(0, json!([id(), field(3, "tag", "date", Some("x"))])),
                schema(1, json!([id(), field(4, "tag", "string", None)]))
            ]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let admitted =
            snapshot_schema(&md, snapshot).expect("the snapshot's own fields are admitted");
        assert!(
            dropped_fields(&admitted, BTreeSet::new())
                .unwrap()
                .is_empty(),
            "nothing is carried for a delete that names nothing"
        );
    }

    /// A catalog may reuse the original schema ID after a drop. Only the
    /// pin's ancestors distinguish this case from the original snapshot.
    #[test]
    fn the_schemas_in_play_are_the_ones_the_lineage_records() {
        use crate::catalog::metadata::IcebergType;
        use serde_json::json;

        fn field(id: i64, name: &str, required: bool, ty: &str) -> serde_json::Value {
            json!({"id": id, "name": name, "required": required, "type": ty,
                   "initial-default": null})
        }
        let metadata = |schemas: serde_json::Value,
                        snapshots: &[(i64, i64, Option<i64>)],
                        current: i64|
         -> TableMetadata {
            let snapshots: Vec<serde_json::Value> = snapshots
                .iter()
                .map(|(id, schema_id, parent)| {
                    let mut snapshot = json!({
                        "snapshot-id": id, "timestamp-ms": 1000, "schema-id": schema_id,
                        "manifest-list": "s3://warehouse/ns/events/metadata/untouchable.avro"
                    });
                    if let Some(parent) = parent {
                        snapshot["parent-snapshot-id"] = json!(parent);
                    }
                    snapshot
                })
                .collect();
            serde_json::from_value(json!({
                "format-version": 2,
                "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
                "location": "s3://warehouse/ns/events",
                "schemas": schemas,
                "current-schema-id": current,
                "current-snapshot-id": snapshots.last().unwrap()["snapshot-id"],
                "snapshots": snapshots
            }))
            .unwrap()
        };
        let plans = |md: &TableMetadata, pinned: i64| {
            let snapshot = md
                .snapshots
                .iter()
                .find(|snapshot| snapshot.snapshot_id == pinned)
                .expect("the pinned snapshot");
            let admitted = snapshot_schema(md, snapshot).expect("the snapshot is admitted");
            let dropped = all_dropped(&admitted).unwrap();
            let absent = admitted.absent;
            (admitted.selected.schema_id, dropped, absent)
        };
        let with_tag = schema(1, json!([id(), field(3, "tag", false, "string")]));
        let tag: IcebergFields = BTreeMap::from([("tag".to_owned(), (3, IcebergType::String))]);

        // dropped, with the dropped column's schema ABOVE the snapshot's own
        let md = metadata(
            json!([schema(0, json!([id()])), with_tag.clone()]),
            &[(1, 0, None), (2, 1, Some(1)), (3, 0, Some(2))],
            0,
        );
        let (schema_id, dropped, absent) = plans(&md, 3);
        assert_eq!(
            (schema_id, dropped.clone(), absent.clone()),
            (0, tag.clone(), BTreeSet::new())
        );
        let (schema_id, dropped, absent) = plans(&md, 2);
        assert_eq!(schema_id, 1);
        assert!(dropped.is_empty());
        assert_eq!(
            absent,
            BTreeSet::from([3]),
            "the first file lacks the added column"
        );
        let (_, dropped, absent) = plans(&md, 1);
        assert!(
            dropped.is_empty() && absent.is_empty(),
            "the first snapshot saw one schema"
        );

        // restored: the column was dropped, a file was written without it,
        // and the catalog set the current schema back to the one that has it
        let restored = json!([
            schema(0, json!([id(), field(2, "note", false, "string")])),
            schema(1, json!([id(), field(3, "tag", false, "string")])),
        ]);
        let md = metadata(
            restored.clone(),
            &[(1, 0, None), (2, 1, Some(1)), (3, 0, Some(2))],
            0,
        );
        let (schema_id, dropped, absent) = plans(&md, 3);
        assert_eq!(schema_id, 0);
        assert_eq!(
            absent,
            BTreeSet::from([2]),
            "the file written while the column was dropped lacks it"
        );
        assert_eq!(dropped, tag, "and carries the column that replaced it");
        let (_, dropped, absent) = plans(&md, 2);
        assert_eq!(absent, BTreeSet::from([3]));
        assert_eq!(
            dropped,
            BTreeMap::from([("note".to_owned(), (2, IcebergType::String))])
        );
        // a required column is not restored for a bound read: a file lacks it
        let mut required = restored.clone();
        required[0]["fields"][1]["required"] = json!(true);
        let md = metadata(
            required,
            &[(1, 0, None), (2, 1, Some(1)), (3, 0, Some(2))],
            0,
        );
        let snapshot = &md.snapshots[2];
        let Err(error) = snapshot_schema(&md, snapshot) else {
            panic!("a required column a file lacks was admitted");
        };
        assert!(
            error.1.contains("optional and without an initial default"),
            "{error:?}"
        );

        // a schema outside the lineage and above the snapshot's own: no file
        // of the snapshot was written under it
        let md = metadata(
            json!([schema(0, json!([id()])), with_tag.clone()]),
            &[(1, 0, None)],
            1,
        );
        assert_eq!(plans(&md, 1), (0, IcebergFields::new(), BTreeSet::new()));

        // an expired lineage falls back on the lower IDs: nothing is known
        // to be in play for the lowest schema
        let md = metadata(
            json!([schema(0, json!([id()])), with_tag.clone()]),
            &[(3, 0, Some(99))],
            0,
        );
        assert_eq!(plans(&md, 3), (0, IcebergFields::new(), BTreeSet::new()));

        // Ambiguous ancestry cannot justify treating missing fields as NULL.
        let md = metadata(
            json!([schema(0, json!([id()])), with_tag.clone()]),
            &[(1, 0, None), (1, 1, None), (2, 0, Some(1))],
            0,
        );
        assert!(matches!(
            snapshot_schema(&md, &md.snapshots[2]),
            Err(ReadError(PgDatalakeReadStatus::ReadUnavailable, _))
        ));
        let md = metadata(
            json!([schema(0, json!([id()])), with_tag]),
            &[(1, 0, Some(2)), (2, 1, Some(1))],
            0,
        );
        assert!(matches!(
            snapshot_schema(&md, &md.snapshots[0]),
            Err(ReadError(PgDatalakeReadStatus::ReadUnavailable, _))
        ));
    }

    #[test]
    fn duplicate_snapshot_pin_is_refused_before_manifest_planning() {
        use serde_json::json;

        const ROOT: &str = "s3://warehouse/ns/events";
        let metadata = serde_json::from_value(json!({
            "format-version": 2,
            "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "location": ROOT,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "old_id", "required": true, "type": "long"}
                ]},
                {"type": "struct", "schema-id": 1, "fields": [
                    {"id": 1, "name": "new_id", "required": true, "type": "long"}
                ]}
            ],
            "current-schema-id": 1,
            "current-snapshot-id": 42,
            "snapshots": [
                {"snapshot-id": 42, "schema-id": 0, "timestamp-ms": 1000,
                 "manifest-list": "s3://warehouse/ns/other/first.avro"},
                {"snapshot-id": 42, "schema-id": 1, "timestamp-ms": 1001,
                 "manifest-list": "s3://warehouse/ns/other/second.avro"}
            ]
        }))
        .unwrap();
        let observation = BoundReadObservation {
            publication: None,
            root: ScopedReadRoot::parse_s3(ROOT.into()).unwrap(),
            metadata,
            s3: S3Options::default(),
        };
        let Err(error) = observation.plan_snapshot(42, None) else {
            panic!("an ambiguous snapshot pin was accepted");
        };
        assert_eq!(error.0, PgDatalakeReadStatus::ReadUnavailable, "{error:?}");
    }

    #[test]
    fn ambiguous_logical_fields_are_refused_before_manifest_planning() {
        use serde_json::json;

        const ROOT: &str = "s3://warehouse/ns/events";
        for (other_name, other_id) in [("key", 2), ("other", 1)] {
            let metadata = serde_json::from_value(json!({
                "format-version": 2,
                "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
                "location": ROOT,
                "schemas": [{"type": "struct", "schema-id": 1, "fields": [
                    {"id": 1, "name": "key", "required": true, "type": "long"},
                    {"id": other_id, "name": other_name, "required": true, "type": "long"}
                ]}],
                "current-schema-id": 1,
                "current-snapshot-id": 42,
                "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1000, "schema-id": 1,
                    "manifest-list": "s3://warehouse/ns/other/untouchable.avro"}]
            }))
            .unwrap();
            let observation = BoundReadObservation {
                publication: None,
                root: ScopedReadRoot::parse_s3(ROOT.into()).unwrap(),
                metadata,
                s3: S3Options::default(),
            };
            let Err(error) = observation.plan_snapshot(42, None) else {
                panic!("ambiguous logical column identity was accepted");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnavailable, "{error:?}");
        }
    }

    #[test]
    fn bound_storage_paths_have_one_canonical_identity() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/catalog/orders".to_owned()).unwrap();
        assert_eq!(
            root.relative_path("s3://bucket/catalog/orders/metadata/abc.avro")
                .unwrap(),
            "metadata/abc.avro"
        );
        for uri in [
            "s3://other/catalog/orders/metadata/abc.avro",
            "s3://bucket/catalog/orders-old/abc.avro",
            "s3://bucket/catalog/orders",
            "s3://bucket/catalog/orders/../abc.avro",
            "s3://bucket/catalog/orders//abc.avro",
            "s3://bucket/catalog/orders/metadata%2fabc.avro",
            "s3://bucket/catalog/orders/metadata/abc.avro?x=1",
        ] {
            assert!(matches!(
                root.check_object(uri),
                Err(StorageError::ReadDenied(_))
            ));
        }
    }

    #[test]
    fn scoped_reads_preserve_literal_partition_directories() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/warehouse/events".into()).unwrap();
        for relative in [
            "data/grp=20/file.parquet",
            "data/year=2026/month=12/file.parquet",
            "data/label=/file.parquet",
            "data/label=a=b/file=1.parquet",
        ] {
            let uri = format!("{}/{relative}", root.uri());
            let Location::S3 { bucket, key, .. } = root.object_location(&uri).unwrap() else {
                panic!("expected an S3 object");
            };
            assert_eq!(bucket, "bucket");
            assert_eq!(key, format!("warehouse/events/{relative}"));
        }
        assert!(!valid_path("warehouse/grp=20"));
        assert!(ScopedReadRoot::parse_s3("s3://bucket/warehouse/grp=20".into()).is_err());
        for relative in [
            "data/grp=20/",
            "data/grp=20//file.parquet",
            "data/grp=2%30/file.parquet",
        ] {
            assert!(matches!(
                root.check_object(&format!("{}/{relative}", root.uri())),
                Err(StorageError::ReadDenied(_))
            ));
        }
    }

    /// Module 06b (2026-12-12): inside a statement that shares, a root's scan
    /// handle is the statement's for that table, snapshot, root and
    /// credentials. Another snapshot, other credentials, another root, a
    /// statement with the setting off and a root that reports to a request
    /// meter each open a handle of their own.
    #[test]
    fn a_statement_shares_a_bound_handle_only_for_the_same_pinned_table() {
        use crate::reuse::scope::{self, ReuseScope};
        const ROOT: &str = "s3://warehouse/ns/events";
        let options = |secret: &str| S3Options {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some(secret.into()),
            path_style: true,
        };
        let (s3, other) = (options("test"), options("other"));
        let list = format!("{ROOT}/metadata/list.avro");
        let root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let table = uuid::Uuid::parse_str("01a1f6c8-92f2-7275-9b16-36b22be8bb48").unwrap();
        let scan_handle = |root: &ScopedReadRoot, snapshot: i64, s3: &S3Options| {
            root.scan_handle(&list, table, snapshot, s3).unwrap()
        };

        scope::set_mode(ReuseScope::Statement);
        scope::enter(1);
        let before = crate::storage::test_remote_opens();
        let one = scan_handle(&root, 7, &s3);
        assert_eq!(
            scan_handle(&root, 7, &s3).scope_id,
            one.scope_id,
            "the statement's handle for the table at the snapshot"
        );
        assert!(matches!(
            root.scan_handle("s3://warehouse/ns/other/metadata/list.avro", table, 7, &s3),
            Err(StorageError::ReadDenied(_))
        ));
        assert_eq!(crate::storage::test_remote_opens() - before, 1);
        assert_ne!(
            root.scan_handle(&list, uuid::Uuid::nil(), 7, &s3)
                .unwrap()
                .scope_id,
            one.scope_id,
            "another table"
        );
        assert_ne!(
            scan_handle(&root, 8, &s3).scope_id,
            one.scope_id,
            "another snapshot"
        );
        assert_ne!(
            scan_handle(&root, 7, &other).scope_id,
            one.scope_id,
            "other credentials"
        );
        let sibling = ScopedReadRoot::parse_s3("s3://warehouse/ns/other".into()).unwrap();
        assert_ne!(
            sibling
                .scan_handle("s3://warehouse/ns/other/metadata/list.avro", table, 7, &s3)
                .unwrap()
                .scope_id,
            one.scope_id,
            "another root"
        );
        let shared = crate::storage::test_remote_opens() - before;
        scope::leave(1);

        // Nothing survives the statement (R2), and a root with a request
        // meter keeps a handle of its own so its counts stay its own.
        assert_ne!(scan_handle(&root, 7, &s3).scope_id, one.scope_id);
        assert_eq!(crate::storage::test_remote_opens() - before, shared + 1);
        scope::enter(2);
        let mut metered = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        metered.request_meter = Some(S3RequestMeter::default());
        let (a, b) = (scan_handle(&metered, 7, &s3), scan_handle(&metered, 7, &s3));
        assert_ne!(a.scope_id, b.scope_id, "a metered root opens its own");
        scope::leave(2);
    }

    /// Spec 23 §4, seam: a scan's one handle serves every in-root object
    /// through clones that share its storage scope and carry no interrupt of
    /// their own, while each open is still checked against the root and the
    /// root's interrupt before it reads.
    #[test]
    fn a_scans_one_handle_serves_each_object_through_a_clone() {
        const ROOT: &str = "s3://warehouse/ns/events";
        let s3 = S3Options {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        };
        let list = format!("{ROOT}/metadata/list.avro");
        let manifest = format!("{ROOT}/metadata/manifest.avro");

        let before = crate::storage::test_remote_opens();
        let mut root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let handle = root.open_handle(&list, &s3).unwrap();
        assert!(handle.read_interrupt().is_none());
        let (list_io, list_key) = root.open_through(&list, &s3, Some(&handle)).unwrap();
        let (manifest_io, manifest_key) = root.open_through(&manifest, &s3, Some(&handle)).unwrap();
        assert_eq!(
            (list_key.as_str(), manifest_key.as_str()),
            (
                "ns/events/metadata/list.avro",
                "ns/events/metadata/manifest.avro"
            )
        );
        assert_eq!(list_io.scope_id, handle.scope_id);
        assert_eq!(manifest_io.scope_id, handle.scope_id);
        assert!(list_io.read_interrupt().is_none());
        assert!(manifest_io.read_interrupt().is_none());
        assert_eq!(
            crate::storage::test_remote_opens() - before,
            1,
            "the scan's handle, and none per object"
        );

        // Each open attaches its own token to its own clone; the scan's
        // handle and the next open never see it.
        let token = ReadCancellation::default();
        let held = handle.clone().with_cancellation(token.clone());
        token.cancel();
        assert!(matches!(
            held.read_interrupt(),
            Some(ReadInterrupt::Token(_))
        ));
        let (sibling, _) = root.open_through(&list, &s3, Some(&handle)).unwrap();
        assert!(sibling.read_interrupt().is_none());

        // Per open: the root-scoping check, then the root's interrupt. A
        // refused open reads nothing through the scan's handle.
        assert!(matches!(
            root.open_through("s3://warehouse/ns/other/file.parquet", &s3, Some(&handle)),
            Err(StorageError::ReadDenied(_))
        ));
        root.interrupt = Some(ReadInterrupt::Token(token));
        assert!(matches!(
            root.open_through(&list, &s3, Some(&handle)),
            Err(StorageError::ReadInterrupted)
        ));
        // An admitted open attaches the root's interrupt to its own clone:
        // the clone observes the admission, the scan's handle observes it not.
        let admission = ReadCancellation::default();
        root.interrupt = Some(ReadInterrupt::Token(admission.clone()));
        let admitted = root.open_through(&manifest, &s3, Some(&handle)).unwrap().0;
        admission.cancel();
        assert!(matches!(
            admitted.read_interrupt().unwrap().check(),
            Err(StorageError::ReadInterrupted)
        ));
        assert!(handle.read_interrupt().is_none());
        assert_eq!(crate::storage::test_remote_opens() - before, 1);

        // Without the scan's handle, every object opens one of its own.
        root.interrupt = None;
        let (one, _) = root.open_through(&list, &s3, None).unwrap();
        let (two, _) = root.open_through(&manifest, &s3, None).unwrap();
        assert_ne!(one.scope_id, two.scope_id);
        assert_ne!(one.scope_id, handle.scope_id);
        assert_eq!(crate::storage::test_remote_opens() - before, 3);
    }

    /// Spec 23 §4, seam: the route a sharing scan's plan uses,
    /// `ReadAuthority::Scan`, is the checked one. An object outside the root
    /// is refused before the handle is used, and the root's interrupt, when
    /// raised, stops an in-root open; neither opens a handle nor reads.
    #[test]
    fn a_scans_authority_keeps_the_per_open_checks() {
        use crate::reuse::authority::ReadAuthority;

        const ROOT: &str = "s3://warehouse/ns/events";
        let s3 = S3Options {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        };
        let manifest = format!("{ROOT}/metadata/manifest.avro");
        let mut root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let authority = ReadAuthority::Scan {
            handle: root.open_handle(&manifest, &s3).unwrap().into(),
        };
        // Copying an assignment shares the template. Its root and
        // interrupt checks still run on each open.
        let sibling = authority.clone();
        let (ReadAuthority::Scan { handle }, ReadAuthority::Scan { handle: other }) =
            (&authority, &sibling)
        else {
            panic!("expected scan authority");
        };
        assert!(std::sync::Arc::ptr_eq(handle, other));
        let before = crate::storage::test_remote_opens();
        assert!(matches!(
            authority.open(
                "s3://warehouse/ns/other/file.parquet",
                Some(&s3),
                Some(&root)
            ),
            Err(StorageError::ReadDenied(_))
        ));
        let token = ReadCancellation::default();
        token.cancel();
        root.interrupt = Some(ReadInterrupt::Token(token));
        assert!(matches!(
            authority.open(&manifest, Some(&s3), Some(&root)),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(
            crate::storage::test_remote_opens() - before,
            0,
            "a refused open opens nothing"
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
mod local_attach_tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn directory_grant_pins_root_and_regular_files_across_path_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let enrolled = temp.path().join("orders");
        fs::create_dir(&enrolled).unwrap();
        fs::write(enrolled.join("part"), b"original").unwrap();
        let uri = "file:///warehouse/orders";
        let root = ScopedReadRoot::local(uri.into(), fs::File::open(&enrolled).unwrap()).unwrap();
        fs::rename(&enrolled, temp.path().join("retained")).unwrap();
        fs::create_dir(&enrolled).unwrap();
        fs::write(enrolled.join("part"), b"replacement").unwrap();
        let opts = S3Options::default();
        let (io, key) = root.open(&format!("{uri}/part"), &opts).unwrap();
        let retained = temp.path().join("retained/part");
        fs::remove_file(&retained).unwrap();
        symlink(enrolled.join("part"), &retained).unwrap();
        assert_eq!(io.get_range(&key, 0, 8).unwrap(), b"original");
        symlink(&enrolled, temp.path().join("retained/link")).unwrap();
        for object in [
            format!("{uri}/part"),
            format!("{uri}/link/part"),
            format!("{uri}/../orders/part"),
            format!("{uri}-other/part"),
            "s3://warehouse/orders/part".into(),
        ] {
            assert!(
                matches!(root.open(&object, &opts), Err(StorageError::ReadDenied(_))),
                "{object}"
            );
        }
    }
}
