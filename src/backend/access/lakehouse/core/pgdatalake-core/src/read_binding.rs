//! One explicitly enrolled, exact-pin Iceberg read over REST and S3.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
    time::Duration,
};

use crate::catalog::metadata::{
    FormatVersion, IcebergType, Schema, Snapshot, SnapshotSelector, TableMetadata,
};
use crate::catalog::rest::{RestError, ScopedCatalogReader};
use crate::parquet::{AbsentFields, ScopedFieldMode};
use crate::scan::{ScanPlan, ScanPredicate};
use crate::storage::{
    fetch_metadata_bytes_bounded, BoundedReadErrors, Location, ReadCancellation, ReadInterrupt,
    ReadInterruptProbe, S3Options, S3RequestMeter, StorageError, StorageIo,
};

pub(crate) const SCOPED_METADATA_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const SCOPED_METADATA_DEADLINE: Duration = Duration::from_secs(4);

mod read_task;
pub(crate) use read_task::{PlanExport, PreparedReadPlan, ReadTaskOptions};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub enum PgDatalakeReadStatus {
    ReadOk,
    ReadDenied,
    ReadChangedBinding,
    ReadPinUnavailable,
    ReadUnsupported,
    ReadUnavailable,
    // Append new outcomes so the existing C status discriminants stay stable.
    ReadCatalogNotFound,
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
            _ => PgDatalakeReadStatus::ReadUnavailable,
        };
        Self(status, error.to_string())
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

    /// One handle for reading the objects under this root (spec 23 §4): a
    /// scan that shares opens it once, and every object it opens is then read
    /// through a clone. It carries the root's request meter and no interrupt;
    /// each open attaches its own.
    pub(crate) fn open_handle(&self, uri: &str, s3: &S3Options) -> Result<StorageIo, StorageError> {
        let location = self.object_location(uri)?;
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
    root: ScopedReadRoot,
    metadata: TableMetadata,
    s3: S3Options,
}

pub(crate) struct BoundSnapshotPlan {
    format_version: FormatVersion,
    plan: ScanPlan,
    s3: S3Options,
    schema: Schema,
    root: ScopedReadRoot,
    /// What the scan's remaining objects open under: the scan's one handle
    /// when the statement shares (spec 23 §4), else a handle per object.
    authority: crate::reuse::authority::ReadAuthority,
    field_mode: ScopedFieldMode,
    /// The expected field IDs a file may lack and read NULL: those the
    /// table's retained schemas added after some of them were current.
    absent: AbsentFields,
    predicate: Option<ScanPredicate>,
}

impl BoundSnapshotPlan {
    /// The caller obtains this inventory only through scoped exact-pin planning.
    pub(crate) fn prepare_file_deletion(
        &self,
        captured: &crate::managed_delete::CapturedFilePositions<'_>,
        cancellation: &crate::storage::ReadCancellation,
    ) -> Result<
        crate::managed_delete::PreparedFileDeletion,
        crate::published_reader::VisibleReadError,
    > {
        crate::managed_delete::prepare_from_plan(&self.plan, captured, cancellation, |uri| {
            self.authority.open(uri, Some(&self.s3), Some(&self.root))
        })
    }

    pub(crate) fn prepare_visible(
        mut self,
        field_ids: &[i64],
        max_batches: usize,
        max_bytes: usize,
        cancellation: &ReadCancellation,
        growth: crate::parquet::ReadWindowGrowth,
        join: Option<(i64, crate::published_reader::IntegerBuildRange)>,
    ) -> Result<crate::published_reader::PublishedReadPlan, crate::published_reader::VisibleReadError>
    {
        use crate::published_reader::{transport_schema, PublishedReadPlan, VisibleReadError};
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
        let join_stats = join
            .map(|(field, domain)| plan.restrict_integer_join(field, domain, cancellation))
            .transpose()?;
        cancellation.check()?;
        Ok(PublishedReadPlan::new(
            plan,
            format_version,
            schema,
            crate::retained_batch::RetainedBatchBudget::new(max_batches, max_bytes),
            growth,
            join_stats,
        ))
    }

    #[cfg(test)]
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
            growth,
            None,
        )?
        .open_all(cancellation)
    }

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
        self.prepare()
    }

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

fn snapshot_schema<'a>(
    md: &'a TableMetadata,
    snapshot: &Snapshot,
) -> Result<&'a Schema, ReadError> {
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
    if schemas.len() == 1 && snapshot.schema_id.is_none() {
        fields_by_id(current)?;
        return Ok(current);
    }
    let selected = snapshot
        .schema_id
        .and_then(|id| schemas.get(&id).copied())
        .ok_or_else(|| ReadError::unsupported("bound reads require a known snapshot schema ID"))?;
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
        // Any file in this snapshot may have been written with another
        // schema. A rename or reorder preserves every physical key. Schema
        // IDs grow with time, so a field one schema has and another lacks
        // was added or dropped between them, and which one is which is
        // told by their order. A field an EARLIER schema lacks was added
        // by this snapshot's time: the files written before it lack it and
        // read NULL for it, so it must be optional and without an initial
        // default. A field only a LATER schema has was added after this
        // snapshot, and none of its files carries it. A field an earlier
        // schema has and this one lacks was dropped, and is refused: the
        // files written before the drop still carry it, and a delete keyed
        // on it could not be resolved. A field two schemas share keeps its
        // ID, type and requiredness.
        for historical in schemas.values() {
            let found = fields_by_id(historical)?;
            let earlier = historical.schema_id < selected.schema_id;
            for (id, (ty, required)) in &expected {
                match found.get(id) {
                    Some((other_type, other_required))
                        if *other_type == *ty && *other_required == *required => {}
                    Some(_) => return Err(ReadError::unsupported(
                        "evolved bound reads require a field's type and requiredness to be stable",
                    )),
                    None if earlier => {
                        let field = selected
                            .fields
                            .iter()
                            .find(|field| field.id == *id)
                            .expect("fields_by_id kept every field");
                        // a default any retained schema carried for the
                        // field counts too: the format lets a default be
                        // set at the field's addition and never changed,
                        // and a NULL read where that default stood would
                        // be a wrong value
                        let defaulted = field.initial_default.is_some()
                            || schemas.values().any(|schema| {
                                schema
                                    .fields
                                    .iter()
                                    .any(|other| other.id == *id && other.initial_default.is_some())
                            });
                        if field.required || defaulted {
                            return Err(ReadError::unsupported(
                                "evolved bound reads require an added field to be optional and without an initial default",
                            ));
                        }
                    }
                    None => {}
                }
            }
            if earlier && found.keys().any(|id| !expected.contains_key(id)) {
                return Err(ReadError::unsupported(
                    "evolved bound reads cannot read a snapshot whose schema dropped a field",
                ));
            }
        }
    }
    Ok(selected)
}

/// The expected field IDs a file of this snapshot may lack (module 06b):
/// those optional, without an initial default and of a type the reader
/// carries, which a schema EARLIER than the snapshot's does not have. Their
/// rows read NULL from a file written under such a schema (the scoped reads
/// of [`crate::parquet`]). Empty for a table with one schema, and for a
/// snapshot that predates every change.
fn absent_fields(md: &TableMetadata, selected: &Schema) -> Result<AbsentFields, ReadError> {
    let mut absent = AbsentFields::new();
    for schema in &md.schemas {
        if schema.schema_id >= selected.schema_id {
            continue;
        }
        let found = fields_by_id(schema)?;
        for field in &selected.fields {
            if !found.contains_key(&field.id)
                && !field.required
                && field.initial_default.is_none()
                && crate::writer::arrow_type(&field.r#type).is_ok()
            {
                absent.insert(field.id);
            }
        }
    }
    Ok(absent)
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

    #[cfg(target_os = "linux")]
    pub(crate) fn observe_local(
        mut root: ScopedReadRoot,
        uri: &str,
        uuid: uuid::Uuid,
        digest: &str,
        token: &ReadCancellation,
    ) -> Result<Self, ReadError> {
        use crate::catalog::publication::{hex_digest, sha256};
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
        Ok(Self { root, metadata, s3 })
    }

    pub(crate) fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub(crate) fn plan_snapshot(
        self,
        snapshot_id: i64,
        predicate: Option<&ScanPredicate>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        self.plan_checked(snapshot_id, predicate, None)
    }

    pub(crate) fn plan_recorded(
        self,
        snapshot_id: i64,
        schema_id: i32,
        manifest_sha256: Option<&str>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        check_main_lineage(self.metadata(), snapshot_id)?;
        self.plan_checked(snapshot_id, None, Some((schema_id, manifest_sha256)))
    }

    fn plan_checked(
        self,
        snapshot_id: i64,
        predicate: Option<&ScanPredicate>,
        recorded: Option<(i32, Option<&str>)>,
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
        let schema = snapshot_schema(md, snapshot)?;
        let absent = absent_fields(md, schema)?;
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
        // scan opens one handle for its first object and reads every other
        // object through a clone of it. The observation that admitted it
        // read the metadata through a handle of its own and is not part of it.
        let authority = if matches!(self.root.backend, ReadBackend::S3 { .. })
            && crate::reuse::scope::scan_shares()
        {
            crate::reuse::authority::ReadAuthority::Scan {
                handle: self.root.open_handle(&snapshot.manifest_list, &self.s3)?,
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
                Some(crate::scan::SnapshotScope {
                    root: &self.root,
                    manifest_sha256: recorded.and_then(|(_, hash)| hash),
                }),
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
        let schema = schema.clone();
        let format_version = md.format_version;
        Ok(BoundSnapshotPlan {
            format_version,
            plan,
            s3: self.s3,
            schema,
            root: self.root,
            authority,
            field_mode,
            absent,
            predicate: predicate.cloned(),
        })
    }
}

impl ReadBinding {
    pub(crate) fn table_uuid(&self) -> uuid::Uuid {
        self.table_uuid
    }

    pub(crate) fn with_request_meter(mut self, meter: S3RequestMeter) -> Self {
        self.root.request_meter = Some(meter);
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

    pub(crate) fn scan(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::session::S3ClientOptions,
        predicate: Option<&ScanPredicate>,
        selector: Option<&SnapshotSelector>,
        interrupt: Option<ReadInterruptProbe>,
    ) -> Result<BoundSnapshotPlan, ReadError> {
        let Some(SnapshotSelector::Id { value }) = selector else {
            return Err(ReadError::unsupported(
                "bound reads require an explicit snapshot ID",
            ));
        };
        self.observe(namespace, table, client, interrupt)?
            .plan_snapshot(*value, predicate)
    }

    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::session::S3ClientOptions,
        interrupt: Option<ReadInterruptProbe>,
    ) -> Result<BoundReadObservation, ReadError> {
        self.observe_with_interrupt(
            namespace,
            table,
            client,
            interrupt.map(ReadInterrupt::Probe),
            BoundedReadErrors::Transport,
        )
    }

    pub(crate) fn observe_with_interrupt(
        &self,
        namespace: &[&str],
        table: &str,
        client: crate::session::S3ClientOptions,
        interrupt: Option<ReadInterrupt>,
        errors: BoundedReadErrors,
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

        let mut root = self.root.clone();
        root.interrupt = interrupt;
        let (io, key) = root.open(&metadata_location, &s3)?;
        let bytes = fetch_metadata_bytes_bounded(
            &io,
            &key,
            SCOPED_METADATA_BYTES,
            SCOPED_METADATA_DEADLINE,
            errors,
        )?;
        let metadata = parse_published_metadata(&bytes)?;
        if metadata.table_uuid != self.table_uuid || metadata.location != self.root.uri {
            return Err(ReadError(
                PgDatalakeReadStatus::ReadChangedBinding,
                "catalog table UUID or location differs from the enrolled binding".into(),
            ));
        }
        Ok(BoundReadObservation { root, metadata, s3 })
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

#[cfg(test)]
mod tests {
    use super::*;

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
                crate::session::S3ClientOptions {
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
                crate::session::S3ClientOptions {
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

    /// Module 06b, a bound read of a table that evolved (spec 05 §4). A
    /// field an earlier schema lacks was added by the snapshot's time: it
    /// is admitted when optional and without an initial default, and is the
    /// one a file written before it may lack; required or defaulted so, it
    /// is refused. A field only a later schema has was added after the
    /// snapshot and does not concern it. A snapshot whose schema dropped a
    /// field, and a field whose type or requiredness differs between two
    /// schemas, are refused.
    #[test]
    fn bound_reads_admit_a_table_that_added_optional_fields() {
        use serde_json::json;

        // fixture builders: the value is embedded in the JSON they return
        #[allow(clippy::needless_pass_by_value)]
        fn metadata(schemas: serde_json::Value, selected: i64) -> TableMetadata {
            serde_json::from_value(json!({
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
            json!({"type": "struct", "schema-id": id, "fields": fields})
        }
        fn id() -> serde_json::Value {
            json!({"id": 1, "name": "id", "required": true, "type": "long"})
        }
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
        let md = metadata(
            json!([schema(0, earlier.clone()), schema(1, optional.clone())]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let selected = snapshot_schema(&md, snapshot).expect("an added optional field is admitted");
        assert_eq!(selected.schema_id, 1);
        assert_eq!(absent_fields(&md, selected).unwrap(), BTreeSet::from([3]));

        // the earlier snapshot is admitted as well, and has nothing to lack
        let md = metadata(json!([schema(0, earlier.clone()), schema(1, optional)]), 0);
        let snapshot = &md.snapshots[0];
        let selected = snapshot_schema(&md, snapshot).expect("the earlier snapshot is admitted");
        assert_eq!(selected.schema_id, 0);
        assert!(absent_fields(&md, selected).unwrap().is_empty());

        // a field only a later schema has was added after this snapshot:
        // the earlier snapshot is admitted whatever that addition is
        for later in [
            json!([id(), label(false), extra(true, None)]),
            json!([id(), label(false), extra(false, Some("x"))]),
        ] {
            let md = metadata(json!([schema(0, earlier.clone()), schema(1, later)]), 0);
            let snapshot = &md.snapshots[0];
            let selected = snapshot_schema(&md, snapshot)
                .expect("a later addition does not concern this snapshot");
            assert_eq!(selected.schema_id, 0);
            assert!(absent_fields(&md, selected).unwrap().is_empty());
        }

        // an addition the snapshot's schema has must be optional and
        // without an initial default
        for addition in [extra(true, None), extra(false, Some("x"))] {
            let md = metadata(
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
        let md = metadata(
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
        // refused: files written before the drop carry it, and a delete
        // keyed on it could not be resolved
        let md = metadata(
            json!([
                schema(0, json!([id(), label(false), extra(false, None)])),
                schema(1, earlier.clone())
            ]),
            1,
        );
        let snapshot = &md.snapshots[0];
        let Err(error) = snapshot_schema(&md, snapshot) else {
            panic!("a snapshot whose schema dropped a field was admitted");
        };
        assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{error:?}");
        assert!(error.1.contains("dropped a field"), "{error:?}");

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
                let md = metadata(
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
            handle: root.open_handle(&manifest, &s3).unwrap(),
        };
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
