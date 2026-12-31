//! Reopen a committed main-branch run over the direct REST/S3 reader.
use super::run::{open_recorded, RunEnrollment};
pub use super::run::{
    RecordedRun, RunAccess as CatalogRunAccess, RunReadLimits, RunStream as CatalogRunStream,
};
use super::{PublishedTable, StorageCredentials, VisibleReadError};
use crate::catalog::run_input::{MetadataIdentity, ResolutionSource};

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

impl CatalogRunBinding<'_> {
    /// The host checks the effective principal's current grant for this entire
    /// enrollment (including generation, pinned routes and storage credentials).
    /// A change or expiry returns an error. Hosts may signal cancellation during I/O.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::BindingChanged` when the record is not the
    /// assignment of this request, run and enrollment, or the current grant has
    /// another generation, and the error of `authorize` unchanged. Returns
    /// `VisibleReadError::Unsupported` when the input was not resolved by a
    /// catalog with a manifest list digest, is not a retained `main` snapshot
    /// with its schema, or the grant requires governed execution. Returns
    /// `VisibleReadError::BindingChanged` also when the manifest list read is
    /// not of the recorded digest. Otherwise fails as
    /// [`PublishedTable::prepare`] does for the recorded snapshot, except that
    /// a refused read of the metadata is `VisibleReadError::PermissionDenied`
    /// here.
    pub fn open<'a>(
        &'a self,
        run: RecordedRun<'_>,
        credentials: StorageCredentials,
        limits: impl Into<super::run::RunReadOptions>,
        mut authorize: impl FnMut(&Self) -> Result<CatalogRunAccess, VisibleReadError> + 'a,
    ) -> Result<CatalogRunStream<'a>, VisibleReadError> {
        let input = run.assigned(&RunEnrollment {
            installation: self.installation,
            authority: self.authority,
            profile: self.profile,
            binding_id: self.binding_id,
            generation: self.generation,
            reference: self.reference,
            table_uuid: self.table.binding.table_uuid(),
        })?;
        let (ResolutionSource::Catalog, Some(MetadataIdentity::ManifestListSha256(witness))) =
            (input.resolved_by, input.metadata_identity.as_ref())
        else {
            return Err(VisibleReadError::Unsupported(
                "catalog replay requires a main snapshot and its manifest list digest".into(),
            ));
        };
        let options = limits.into();
        let retain_identity = options.inventory_cache.is_some();
        open_recorded(
            input,
            options,
            self.generation,
            move || authorize(self),
            |token, _| {
                self.table.observe_with_errors(
                    self.namespace,
                    self.table_name,
                    credentials,
                    token,
                    crate::storage::BoundedReadErrors::Provider,
                    retain_identity,
                )
            },
            Some(super::run::CatalogReplay {
                installation: self.installation,
                witness,
                route: super::run::CatalogRoute::Rest(self),
            }),
        )
    }
}
