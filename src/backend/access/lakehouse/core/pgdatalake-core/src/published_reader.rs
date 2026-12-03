//! Blocking Rust reader for enrolled Iceberg v2 and v3 snapshots. Each open establishes its
//! own authority. Hosts supply their transport fields and evaluate residual predicates.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::Arc,
};

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use crate::catalog::metadata::{FormatVersion, IcebergType, Schema as IcebergSchema};
use crate::parquet::ParquetRows;
pub use crate::parquet::ReadWindowGrowth;
use crate::read_binding::{checked_endpoint, PgDatalakeReadStatus};
use crate::read_binding::{
    PreparedReadPlan, ReadBinding, ReadError, ReadTaskOptions, TaskOpenError,
};
use crate::retained_batch::RetainedBatchBudget;
pub use crate::retained_batch::{RetainedBatch, RetainedBatchError, VisibleBatchStats};
use crate::session::S3ClientOptions;
pub use crate::storage::ReadCancellation;
use crate::storage::{ReadInterrupt, StorageError};

/// Locally trusted binding. The host authenticates its caller and chooses the enrolled
/// routes, root and credentials applicable to that caller.
pub struct PublishedTable {
    binding: ReadBinding,
    storage_endpoint: String,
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
            read_window_growth: ReadWindowGrowth::Off,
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
            Status::ReadOk | Status::ReadUnavailable => Self::Unavailable(error.1),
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
        Self::Resource(error)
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
    /// Construct a binding from host-approved configuration. The catalog response cannot
    /// override these endpoints or vend broader storage credentials.
    pub fn new(
        config: PublishedTableConfig,
        catalog_token: String,
    ) -> Result<Self, VisibleReadError> {
        let storage_endpoint = checked_endpoint(&config.storage_endpoint, true)?;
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
        })
    }

    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        token: &ReadCancellation,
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
        );
        token.check()?;
        Ok(observed?)
    }

    /// Resolve the exact pin and prepare delete membership. Data objects open on demand.
    pub fn open(
        &self,
        namespace: &[&str],
        table: &str,
        credentials: StorageCredentials,
        request: VisibleScanRequest<'_>,
    ) -> Result<VisibleBatchStream, VisibleReadError> {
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
            .into_visible_stream(
                request.field_ids,
                request.max_outstanding_batches,
                request.max_retained_bytes,
                token,
                request.read_window_growth,
            )
    }
}

pub(crate) fn transport_schema(
    schema: &IcebergSchema,
    ids: &[i64],
) -> Result<SchemaRef, VisibleReadError> {
    let by_id: BTreeMap<_, _> = schema
        .fields
        .iter()
        .map(|field| (field.id, field))
        .collect();
    let mut fields = Vec::with_capacity(ids.len());
    for id in ids {
        if *id <= 0 || i32::try_from(*id).is_err() {
            return Err(VisibleReadError::Unsupported(format!(
                "invalid transport field ID {id}"
            )));
        }
        let field = by_id.get(id).ok_or_else(|| {
            VisibleReadError::Unsupported(format!(
                "transport field ID {id} is absent from the selected schema"
            ))
        })?;
        let ty = match field.r#type {
            IcebergType::Boolean => DataType::Boolean,
            IcebergType::Int => DataType::Int32,
            IcebergType::Long => DataType::Int64,
            IcebergType::String => DataType::Utf8,
            _ => {
                return Err(VisibleReadError::Unsupported(format!(
                    "unsupported owned transport type for field ID {id}"
                )))
            }
        };
        fields.push(
            Field::new(&field.name, ty, !field.required).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_owned(),
                id.to_string(),
            )])),
        );
    }
    Ok(Arc::new(Schema::new(fields)))
}

struct Scan {
    plan: PreparedReadPlan,
    next_task: usize,
    growth: ReadWindowGrowth,
    parallel_small_ranges: bool,
    file: Option<ParquetRows>,
}

/// Serial pull stream. Successful EOF and errors are terminal. Dropping the stream
/// closes the current task. Returned batches keep their output buffers independently.
pub struct VisibleBatchStream {
    format_version: FormatVersion,
    schema: SchemaRef,
    scan: Option<Scan>,
    terminal_error: Option<VisibleReadError>,
    budget: RetainedBatchBudget,
    cancellation: ReadCancellation,
}

impl VisibleBatchStream {
    pub(crate) fn new(
        plan: PreparedReadPlan,
        format_version: FormatVersion,
        schema: SchemaRef,
        budget: RetainedBatchBudget,
        cancellation: ReadCancellation,
        growth: ReadWindowGrowth,
    ) -> Self {
        Self {
            format_version,
            schema,
            scan: Some(Scan {
                plan,
                next_task: 0,
                file: None,
                growth,
                parallel_small_ranges: false,
            }),
            terminal_error: None,
            budget,
            cancellation,
        }
    }

    /// Enable bounded overlap of already-demanded small ranges on subsequent task
    /// opens. Set this before the first pull to apply it to every task.
    #[must_use]
    pub fn with_parallel_small_ranges(mut self, enabled: bool) -> Self {
        if let Some(scan) = &mut self.scan {
            scan.parallel_small_ranges = enabled;
        }
        self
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
    pub fn stats(&self) -> VisibleBatchStats {
        self.budget.stats()
    }

    /// Return the next nonempty visible batch. A retention failure ends this stream.
    pub fn next_batch(&mut self) -> Result<Option<RetainedBatch>, VisibleReadError> {
        let Some(scan) = &mut self.scan else {
            return match &self.terminal_error {
                Some(error) => Err(error.clone()),
                None => Ok(None),
            };
        };
        let result = Self::pull(scan, &self.schema, &self.budget, &self.cancellation);
        if !matches!(result, Ok(Some(_))) {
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
    ) -> Result<Option<RetainedBatch>, VisibleReadError> {
        require_blocking_thread()?;
        token.check()?;
        if scan.file.is_none() && scan.next_task == scan.plan.plan().tasks.len() {
            return Ok(None);
        }
        budget.check_batch_slot()?;
        loop {
            token.check()?;
            if let Some(file) = &mut scan.file {
                match file.next_visible_batch(schema)? {
                    Some(batch) if batch.num_rows() > 0 => {
                        token.check()?;
                        return Ok(Some(budget.retain(batch)?));
                    }
                    Some(_) => continue,
                    None => scan.file = None,
                }
            }
            if scan.next_task == scan.plan.plan().tasks.len() {
                return Ok(None);
            }
            let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            let file = scan
                .plan
                .open_task(
                    scan.next_task as u64,
                    &names,
                    ReadTaskOptions {
                        window_growth: scan.growth,
                        parallel_small_ranges: scan.parallel_small_ranges,
                        ..Default::default()
                    },
                )
                .map_err(|err| match err {
                    TaskOpenError::Storage(error) => VisibleReadError::Storage(error),
                    TaskOpenError::IndexOutOfRange(_) => {
                        VisibleReadError::Storage(StorageError::Decode(err.to_string()))
                    }
                })?;
            scan.next_task += 1;
            scan.file = Some(file);
        }
    }
}
