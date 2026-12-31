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
    /// Propagates errors from `authorize` and cancellation checks. A refused
    /// metadata read returns `VisibleReadError::PermissionDenied`.
    ///
    /// * `VisibleReadError::Unsupported` for a governed grant, a record without
    ///   catalog evidence, a `main` snapshot ID or schema ID, a zero batch limit,
    ///   or validators outside the configured limits.
    /// * `VisibleReadError::PinUnavailable` when the recorded snapshot is no
    ///   longer reachable through retained main history.
    /// * `VisibleReadError::BindingChanged` for a mismatched assignment,
    ///   enrollment, grant generation, recorded schema, expected projection
    ///   or manifest list digest, or missing or mismatched required data
    ///   validators.
    /// * `VisibleReadError::Unavailable` when admission has no free stream slot.
    ///
    /// Snapshot preparation can also fail as in [`PublishedTable::prepare`].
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
