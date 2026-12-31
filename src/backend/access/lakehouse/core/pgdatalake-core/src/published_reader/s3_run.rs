//! Direct whole-table reads for native catalogs that resolve an S3 metadata pointer.
use super::run::{
    open_recorded, RecordedRun, RunAccess, RunEnrollment, RunStream, S3DataValidators,
};
use super::{StorageCredentials, VisibleReadError};
use crate::catalog::run_input::{
    MetadataIdentity, ResolutionSource, RunInput, RunRequest, Selection, SnapshotPin,
};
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
    /// A table under `published_root`, an `s3://` URI, read through `endpoint`
    /// and signed for `region`.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when `region` is empty, when
    /// `published_root` is not a canonical `s3://` table root, or when
    /// `endpoint` is not one the bound read profile accepts.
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
    ///
    /// # Panics
    ///
    /// Does not panic: the `unwrap` converts a SHA-256 digest, always 32 bytes
    /// long, to a 32-byte array.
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

    fn catalog_input<'a>(
        enrollment: &RunEnrollment<'_>,
        run: RecordedRun<'a>,
    ) -> Result<(&'a RunInput, &'a str), VisibleReadError> {
        let input = run.assigned(enrollment)?;
        let (ResolutionSource::Catalog, Some(MetadataIdentity::ManifestListSha256(witness))) =
            (input.resolved_by, input.metadata_identity.as_ref())
        else {
            return Err(VisibleReadError::Unsupported(
                "catalog replay requires a manifest list digest".into(),
            ));
        };
        Ok((input, witness))
    }

    /// Validate the unresolved intent before contacting a direct catalog.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when this table has no catalog
    /// identity, when the enrollment is not on `main`, when the request does
    /// not select exactly one current or exact input, or when that input is not
    /// a nonempty catalog input with a compatible witness. Returns
    /// `VisibleReadError::BindingChanged` when `alias` is not in the request or
    /// its input differs from the enrollment.
    pub fn check_single_request(
        &self,
        enrollment: &RunEnrollment<'_>,
        request: &RunRequest,
        alias: &str,
    ) -> Result<(), VisibleReadError> {
        if self.catalog_identity.is_none()
            || enrollment.reference != "main"
            || request.inputs().len() != 1
            || !matches!(
                request.selection(),
                Selection::Current {} | Selection::Exact {}
            )
        {
            return Err(VisibleReadError::Unsupported(
                "expected one exact or current input on an identified main catalog route".into(),
            ));
        }
        let input = request
            .inputs()
            .get(alias)
            .ok_or_else(|| VisibleReadError::BindingChanged("unassigned input alias".into()))?;
        enrollment.check(input)?;
        if input.resolved_by != ResolutionSource::Catalog
            || input.snapshot_id == SnapshotPin::Empty
            || !matches!(
                input.metadata_identity,
                None | Some(MetadataIdentity::ManifestListSha256(_))
            )
        {
            return Err(VisibleReadError::Unsupported(
                "expected a nonempty catalog input with compatible witness".into(),
            ));
        }
        Ok(())
    }

    /// Offline preflight for a host committing a single direct catalog selection.
    /// The host authenticates the proof. Only open verifies live grant and inventory.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::check_single_request`] does. Returns
    /// `VisibleReadError::BindingChanged` when the record is not the assignment
    /// of this request, run and enrollment, when `proof` belongs to another
    /// publication or route, or when one of its validators is not a valid S3
    /// validator. Returns `VisibleReadError::Unsupported` when the record
    /// carries no manifest list digest, and `VisibleReadError::Storage` when a
    /// file of `proof` lies outside the published root.
    pub fn check_single_candidate(
        &self,
        enrollment: &RunEnrollment<'_>,
        run: RecordedRun<'_>,
        proof: &S3DataValidators,
    ) -> Result<(), VisibleReadError> {
        self.check_single_request(enrollment, run.request, run.alias)?;
        let (input, witness) = Self::catalog_input(enrollment, run)?;
        proof.check_publication(
            input,
            enrollment.installation,
            witness,
            proof.storage_endpoint == self.endpoint && proof.signing_region == self.region,
        )?;
        for (uri, tag) in &proof.files {
            self.root.check_object(uri)?;
            if !crate::reuse::store::s3_validator(tag) {
                return Err(VisibleReadError::BindingChanged(
                    "invalid data validator".into(),
                ));
            }
        }
        Ok(())
    }

    /// Verify a committed run first, then call the host's enrolled resolver
    /// once. Each read remains scoped to the original storage authority.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when called inside an entered
    /// Tokio runtime, when the record carries no manifest list digest or is not
    /// a retained `main` snapshot with its schema, when the grant requires
    /// governed execution, or when required data validators come without a
    /// catalog identity. Returns `VisibleReadError::BindingChanged` when the
    /// record is not the assignment of this request, run and enrollment, when
    /// the current grant has another generation, or when the metadata that
    /// `resolve_metadata` names is of another table or publication. Returns the
    /// error of `authorize` or `resolve_metadata` unchanged. A metadata file, a
    /// manifest list or a manifest that cannot be read or decoded is not a
    /// `VisibleReadError::Storage`: it surfaces as
    /// `VisibleReadError::Unavailable`, `VisibleReadError::PermissionDenied` or
    /// `VisibleReadError::BindingChanged`, as the read status of the failure
    /// converts; a metadata file of an unknown format version is a
    /// `VisibleReadError::Unsupported`. Returns `VisibleReadError::Storage`
    /// when the read is cancelled or a delete object cannot be read or decoded.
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
        let (input, witness) = Self::catalog_input(enrollment, run)?;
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
