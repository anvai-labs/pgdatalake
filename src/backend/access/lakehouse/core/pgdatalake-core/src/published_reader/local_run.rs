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
