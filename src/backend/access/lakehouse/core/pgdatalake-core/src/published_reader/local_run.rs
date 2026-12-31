//! Exact static attachment for immutable, publisher-retained files on Linux.
use super::run::{open_recorded, RecordedRun, RunAccess, RunEnrollment, RunStream};
use super::VisibleReadError;
use crate::catalog::run_input::{MetadataIdentity, ResolutionSource};
use crate::read_binding::{BoundReadObservation, ScopedReadRoot};

/// A trusted host maps the canonical published table URI to a directory it
/// already opened for this principal. Serialized requests cannot make this map.
pub struct LocalPublishedTable {
    root: ScopedReadRoot,
}

impl LocalPublishedTable {
    /// Bind `published_root`, a canonical `file:///` URI, to the directory the
    /// host opened for it.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when `published_root` is not a
    /// canonical file URI or `directory` is not a directory handle.
    pub fn new(directory: std::fs::File, published_root: String) -> Result<Self, VisibleReadError> {
        Ok(Self {
            root: ScopedReadRoot::local(published_root, directory)?,
        })
    }
}

/// The host selects the exact metadata URI and digest from a trusted
/// enrollment or authenticated release. All object references use the same root.
pub struct LocalRunBinding<'a> {
    pub table: &'a LocalPublishedTable,
    pub enrollment: RunEnrollment<'a>,
    pub metadata_uri: &'a str,
    pub metadata_sha256: &'a str,
}

impl LocalRunBinding<'_> {
    /// Open the recorded run on the bound directory. `authorize` gives the
    /// principal's current grant and is asked again during the read.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::open_with_table`] does.
    pub fn open<'a>(
        &'a self,
        run: RecordedRun<'_>,
        limits: impl Into<super::run::RunReadOptions>,
        mut authorize: impl FnMut(&Self) -> Result<RunAccess, VisibleReadError> + 'a,
    ) -> Result<RunStream<'a>, VisibleReadError> {
        Self::open_with_table(
            &self.enrollment,
            run,
            self.metadata_uri,
            self.metadata_sha256,
            limits,
            move || authorize(self),
            || {
                Ok(LocalPublishedTable {
                    root: self.table.root.clone(),
                })
            },
        )
    }

    /// A path-based host must defer directory acquisition until the assignment
    /// and current direct grant have passed the same checks as a bound handle.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when called inside an entered
    /// Tokio runtime, when the input was not resolved from static metadata with
    /// its SHA-256, when it is not a retained `main` snapshot with its schema,
    /// or when the grant requires governed execution. Returns
    /// `VisibleReadError::BindingChanged` when the record is not the assignment
    /// of this request, run and enrollment, when its digest is not
    /// `metadata_sha256`, when the stored metadata, its table UUID or its root
    /// differs, or when the current grant has another generation. Returns the
    /// error of `authorize` or `acquire` unchanged. A metadata file, a manifest
    /// list or a manifest that cannot be read or decoded is not a
    /// `VisibleReadError::Storage`: it surfaces as
    /// `VisibleReadError::Unavailable`, `VisibleReadError::PermissionDenied` or
    /// `VisibleReadError::BindingChanged`, as the read status of the failure
    /// converts; a metadata file of an unknown format version is a
    /// `VisibleReadError::Unsupported`. Returns `VisibleReadError::Storage`
    /// when the read is cancelled or a delete object cannot be read or decoded.
    pub fn open_with_table<'a>(
        enrollment: &RunEnrollment<'_>,
        run: RecordedRun<'_>,
        metadata_uri: &str,
        metadata_sha256: &str,
        limits: impl Into<super::run::RunReadOptions>,
        authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
        acquire: impl FnOnce() -> Result<LocalPublishedTable, VisibleReadError>,
    ) -> Result<RunStream<'a>, VisibleReadError> {
        super::require_blocking_thread()?;
        let input = run.assigned(enrollment)?;
        let (ResolutionSource::StaticMetadata, Some(MetadataIdentity::Sha256(hash))) =
            (input.resolved_by, input.metadata_identity.as_ref())
        else {
            return Err(VisibleReadError::Unsupported(
                "local replay requires an exact main snapshot and stored metadata digest".into(),
            ));
        };
        if hash != metadata_sha256 {
            return Err(VisibleReadError::BindingChanged(
                "record differs from enrolled metadata digest".into(),
            ));
        }
        open_recorded(
            input,
            limits.into(),
            enrollment.generation,
            authorize,
            |token, check_grant| {
                let table = acquire()?;
                check_grant()?;
                Ok(BoundReadObservation::observe_local(
                    table.root,
                    metadata_uri,
                    enrollment.table_uuid,
                    hash,
                    token,
                )?)
            },
            None,
        )
    }
}
