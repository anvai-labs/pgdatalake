//! Reopen a committed main-branch run over the direct REST/S3 reader.

use super::{
    PublishedTable, ReadCancellation, ReadWindowGrowth, RetainedBatch, StorageCredentials,
    VisibleBatchStream, VisibleReadError,
};
use crate::catalog::run_input::{
    MetadataIdentity, ResolutionSource, RunRecord, RunRequest, SnapshotPin,
};

/// Immutable host enrollment for a direct whole-table grant. The table contains
/// the enrolled UUID, catalog route, object endpoint and permitted storage root.
pub struct CatalogRunBinding<'a> {
    pub table: &'a PublishedTable,
    pub namespace: &'a [&'a str],
    pub table_name: &'a str,
    pub installation: &'a str,
    pub authority: &'a str,
    pub profile: &'a str,
    pub binding_id: &'a str,
    pub generation: i64,
    pub reference: &'a str,
}

/// The host recovered this record from its trusted run store. For a new named
/// release it verifies the publisher manifest before committing the first winner.
#[derive(Clone, Copy)]
pub struct RecordedRun<'a> {
    pub request: &'a RunRequest,
    pub record: &'a RunRecord,
    pub run_id: &'a str,
    pub alias: &'a str,
}

pub struct RunReadLimits {
    pub max_outstanding_batches: usize,
    pub max_retained_bytes: usize,
    pub cancellation: ReadCancellation,
}

/// Current access at the enrolled identity and route for the effective caller.
/// A governed grant requires a separate provider plan.
pub enum CatalogRunAccess {
    Direct { generation: i64 },
    Governed,
}

impl CatalogRunBinding<'_> {
    /// The host checks the effective principal's current grant for this entire
    /// enrollment (including generation, pinned routes and storage credentials).
    /// A change or expiry returns an error. Hosts may signal cancellation during I/O.
    pub fn open<'a>(
        &'a self,
        run: RecordedRun<'_>,
        credentials: StorageCredentials,
        limits: RunReadLimits,
        mut authorize: impl FnMut(&Self) -> Result<CatalogRunAccess, VisibleReadError> + 'a,
    ) -> Result<CatalogRunStream<'a>, VisibleReadError> {
        run.record
            .verify_assignment(run.request, self.installation, run.run_id)
            .map_err(|e| VisibleReadError::BindingChanged(e.to_string()))?;
        let input = run
            .record
            .inputs()
            .get(run.alias)
            .ok_or_else(|| VisibleReadError::BindingChanged("unassigned input alias".into()))?;
        if input.authority != self.authority
            || input.profile != self.profile
            || input.binding_id != self.binding_id
            || input.generation != self.generation
            || input.reference != self.reference
            || input.table_uuid != self.table.binding.table_uuid()
        {
            return Err(VisibleReadError::BindingChanged(
                "record differs from host enrollment".into(),
            ));
        }
        let (
            ResolutionSource::Catalog,
            "main",
            SnapshotPin::Id(pin),
            Some(schema_id),
            Some(MetadataIdentity::ManifestListSha256(witness)),
        ) = (
            input.resolved_by,
            self.reference,
            input.snapshot_id,
            input.schema_id,
            input.metadata_identity.as_ref(),
        )
        else {
            return Err(VisibleReadError::Unsupported(
                "catalog replay requires a main snapshot and its manifest list digest".into(),
            ));
        };
        if limits.max_outstanding_batches == 0 {
            return Err(VisibleReadError::Unsupported(
                "a stream needs at least one batch slot".into(),
            ));
        }
        let io_token = limits.cancellation;
        let grant_token = io_token.clone();
        let mut check = move || {
            grant_token.check()?;
            match authorize(self)? {
                CatalogRunAccess::Direct { generation } if generation == self.generation => Ok(()),
                CatalogRunAccess::Direct { .. } => Err(VisibleReadError::BindingChanged(
                    "current grant generation differs".into(),
                )),
                CatalogRunAccess::Governed => Err(VisibleReadError::Unsupported(
                    "grant requires governed execution".into(),
                )),
            }
        };
        check()?;
        let observed = self.table.observe_with_errors(
            self.namespace,
            self.table_name,
            credentials,
            &io_token,
            crate::storage::BoundedReadErrors::Provider,
        )?;
        check()?;
        let plan = observed.plan_recorded(pin, schema_id, witness);
        check()?;
        let fields: Vec<i64> = input.field_ids.iter().copied().map(i64::from).collect();
        let scan = plan?
            .prepare_visible(
                &fields,
                limits.max_outstanding_batches,
                limits.max_retained_bytes,
                &io_token,
                ReadWindowGrowth::Off,
                None,
            )?
            .open_all(io_token)?;
        check()?;
        Ok(CatalogRunStream {
            stream: Some(scan),
            check: Box::new(check),
            error: None,
        })
    }
}

/// A serial worker stream. Refused pulls discard the scan and never deliver a
/// pending batch. A batch already handed to the host retains its Arrow ownership.
pub struct CatalogRunStream<'a> {
    stream: Option<VisibleBatchStream>,
    check: Box<dyn FnMut() -> Result<(), VisibleReadError> + 'a>,
    error: Option<VisibleReadError>,
}

impl CatalogRunStream<'_> {
    pub fn next_batch(&mut self) -> Result<Option<RetainedBatch>, VisibleReadError> {
        let Some(stream) = &mut self.stream else {
            return self.error.clone().map_or(Ok(None), Err);
        };
        let result = (|| {
            (self.check)()?;
            let batch = stream.next_batch()?;
            (self.check)()?;
            Ok(batch)
        })();
        if !matches!(&result, Ok(Some(_))) {
            self.stream = None;
            self.error = result.as_ref().err().cloned();
        }
        result
    }
}
