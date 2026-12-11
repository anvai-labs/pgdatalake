//! Exact static attachment for immutable, publisher-retained files on Linux.
use super::run::{open_recorded, RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunStream};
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
        limits: RunReadLimits,
        mut authorize: impl FnMut(&Self) -> Result<RunAccess, VisibleReadError> + 'a,
    ) -> Result<RunStream<'a>, VisibleReadError> {
        super::require_blocking_thread()?;
        let input = run.assigned(&self.enrollment)?;
        let (ResolutionSource::StaticMetadata, Some(MetadataIdentity::Sha256(hash))) =
            (input.resolved_by, input.metadata_identity.as_ref())
        else {
            return Err(VisibleReadError::Unsupported(
                "local replay requires an exact main snapshot and stored metadata digest".into(),
            ));
        };
        if hash != self.metadata_sha256 {
            return Err(VisibleReadError::BindingChanged(
                "record differs from enrolled metadata digest".into(),
            ));
        }
        open_recorded(
            input,
            limits,
            self.enrollment.generation,
            move || authorize(self),
            |token, _| {
                Ok(BoundReadObservation::observe_local(
                    self.table.root.clone(),
                    self.metadata_uri,
                    self.enrollment.table_uuid,
                    hash,
                    token,
                )?)
            },
            None,
        )
    }
}
