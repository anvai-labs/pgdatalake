//! Direct whole-table reads for native catalogs that resolve an S3 metadata pointer.
use super::run::{open_recorded, RecordedRun, RunAccess, RunEnrollment, RunStream};
use super::{StorageCredentials, VisibleReadError};
use crate::catalog::run_input::{MetadataIdentity, ResolutionSource};
use crate::read_binding::{checked_endpoint, BoundReadObservation, ScopedReadRoot};
use crate::storage::{BoundedReadErrors, ReadInterrupt, S3Options};

/// Host-owned object storage route. Catalog responses supply only a pointer.
pub struct S3PublishedTable {
    root: ScopedReadRoot,
    endpoint: String,
    region: String,
}

impl S3PublishedTable {
    pub fn new(
        published_root: String,
        endpoint: &str,
        region: String,
    ) -> Result<Self, VisibleReadError> {
        if region.is_empty() {
            return Err(VisibleReadError::Unsupported(
                "missing signing region".into(),
            ));
        }
        Ok(Self {
            root: ScopedReadRoot::parse_s3(published_root)?,
            endpoint: checked_endpoint(endpoint, true)?,
            region,
        })
    }

    /// Verify a committed run first, then call the host's enrolled resolver
    /// once. Each read remains scoped to the original storage authority.
    pub fn open<'a>(
        &self,
        enrollment: &RunEnrollment<'_>,
        run: RecordedRun<'_>,
        credentials: StorageCredentials,
        limits: impl Into<super::run::RunReadOptions>,
        authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
        resolve_metadata: impl FnOnce() -> Result<String, VisibleReadError>,
    ) -> Result<RunStream<'a>, VisibleReadError> {
        super::require_blocking_thread()?;
        let input = run.assigned(enrollment)?;
        let (ResolutionSource::Catalog, Some(MetadataIdentity::ManifestListSha256(witness))) =
            (input.resolved_by, input.metadata_identity.as_ref())
        else {
            return Err(VisibleReadError::Unsupported(
                "catalog replay requires a manifest list digest".into(),
            ));
        };
        open_recorded(
            input,
            limits.into(),
            enrollment.generation,
            authorize,
            |token, check_grant| {
                let uri = resolve_metadata()?;
                check_grant()?;
                let options = S3Options {
                    endpoint: Some(self.endpoint.clone()),
                    region: Some(self.region.clone()),
                    access_key_id: Some(credentials.access_key_id),
                    secret_access_key: Some(credentials.secret_access_key),
                    path_style: true,
                };
                Ok(BoundReadObservation::from_catalog_pointer(
                    self.root.clone(),
                    &uri,
                    enrollment.table_uuid,
                    options,
                    Some(ReadInterrupt::Token(token.clone())),
                    BoundedReadErrors::Provider,
                )?)
            },
            Some(super::run::CatalogReplay {
                installation: enrollment.installation,
                witness,
                rest: None,
            }),
        )
    }
}
