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
    catalog_identity: Option<[u8; 32]>,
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
            catalog_identity: None,
        })
    }

    /// Attribute this open's metadata, validation, delete and data requests.
    /// Give each independently metered open its own counter.
    #[must_use]
    pub fn with_request_meter(mut self, meter: crate::storage::S3RequestMeter) -> Self {
        self.root = self.root.with_request_meter(meter);
        self
    }

    /// Partition cached data by the host's enrolled native catalog path
    /// (for example, endpoint, catalog ID, database and table). Without
    /// a resolver identity, native reads bypass cross-open range retention.
    #[must_use]
    pub fn with_catalog_identity(mut self, components: &[&str]) -> Self {
        if components.is_empty() || components.iter().any(|field| field.is_empty()) {
            self.catalog_identity = None;
            return self;
        }
        let mut identity = ring::digest::Context::new(&ring::digest::SHA256);
        super::run::hash_fields(&mut identity, components);
        self.catalog_identity = Some(identity.finish().as_ref().try_into().unwrap());
        self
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
        let options = limits.into();
        let retain_identity = options.inventory_cache.is_some() && self.catalog_identity.is_some();
        open_recorded(
            input,
            options,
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
                    retain_identity,
                )?)
            },
            Some(super::run::CatalogReplay {
                installation: enrollment.installation,
                witness,
                route: super::run::CatalogRoute::Native(self.catalog_identity),
            }),
        )
    }
}
