//! Scoped REST and S3 transport for an independently admitted v2 append.

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{collections::HashSet, sync::Arc};

use object_store::aws::{AwsCredential, AwsCredentialProvider};
use uuid::Uuid;

use crate::catalog::commit::{
    validate_staged_base, wants_encryption, CommitCatalog as _, ENCRYPTION_KEY,
};
use crate::catalog::metadata::{FormatVersion, IcebergType, Snapshot, TableMetadata};
use crate::catalog::publication::{
    hex_digest, main_ancestry, scoped_manifest_location, sha256, AuthorizedPublication,
    BoundMemberStamps, PublicationIdentity, PublicationLookup, INPUT_DIGEST_KEY, LEDGER_ID_KEY,
    OPERATION_ID_KEY,
};
use crate::catalog::rest::{RestCatalog, RestError, TokenProvider};
use crate::catalog::types::LoadTableResult;
use crate::publication_claim::{
    CapturedMember, ClaimState, PublicationBindingIdentity, PublicationCatalog, PublicationChain,
    PublicationClaim, SendPreparation, MAX_PUBLICATION_MEMBERS,
};
use crate::read_binding::{checked_endpoint, valid_component, valid_path, ScopedReadRoot};
use crate::snapshot_write::{write_table_snapshot, NewDataFile, SnapshotParams};
use crate::storage::{parse_location, Location, S3Options, StorageError, StorageIo};
use crate::writer::emission::{Emission, Encoded, WritePolicy};
use crate::writer::{parse_row_json, WriteColumn};

/// Immutable target facts provided by trusted enrollment, independently of
/// the catalog response. Each worker gets the original descriptor on replay.
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
pub struct PublicationTarget {
    pub binding: PublicationBindingIdentity,
    pub table_uuid: Uuid,
    pub table_root: String,
    pub schema_id: i64,
    pub spec_id: i32,
    pub ref_name: String,
    pub catalog_endpoint: String,
    pub catalog_prefix: String,
    pub namespace: Vec<String>,
    pub table_name: String,
    pub object_endpoint: String,
    pub s3_region: String,
}

/// The operator resolves separate authority for an admitted send and for
/// read-only verification of the binding that was retained with an intent.
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub enum PublicationPurpose {
    Send,
    Lookup,
}

/// An independently resolved, in-memory credential bundle for one target.
/// The resolver sets the earliest expiry of the two credentials and grant.
pub struct PublicationCredentials {
    pub target: PublicationTarget,
    pub purpose: PublicationPurpose,
    pub expires_at: SystemTime,
    pub catalog_bearer: String,
    pub objects: AwsCredential,
}

struct PublicationBearer {
    value: String,
    expires_at: SystemTime,
}

impl TokenProvider for PublicationBearer {
    fn token(&self) -> Result<String, RestError> {
        if SystemTime::now() >= self.expires_at {
            return Err(RestError::Http(
                "publication catalog credential expired".into(),
            ));
        }
        Ok(self.value.clone())
    }
}

struct PublicationS3Credentials {
    credential: Arc<AwsCredential>,
    expires_at: SystemTime,
}

impl std::fmt::Debug for PublicationS3Credentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PublicationS3Credentials")
    }
}

#[async_trait::async_trait]
impl object_store::CredentialProvider for PublicationS3Credentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        if SystemTime::now() >= self.expires_at {
            return Err(object_store::Error::Generic {
                store: "scoped S3",
                source: "publication storage credential expired".into(),
            });
        }
        Ok(self.credential.clone())
    }
}

/// Resource limits for one admitted append. The SQL scheduler must also
/// bound the members it claims and reads from the ledger.
pub struct PublicationLimits {
    pub captured_bytes: usize,
    pub captured_rows: usize,
    pub manifest_bytes: u64,
    pub manifest_timeout: Duration,
}

pub struct ScopedPublisher {
    target: PublicationTarget,
    root: ScopedReadRoot,
    catalog: RestCatalog,
    objects: S3Options,
    s3_credentials: AwsCredentialProvider,
    purpose: PublicationPurpose,
    expires_at: SystemTime,
    columns: Vec<(String, IcebergType)>,
    limits: PublicationLimits,
    write_options: Option<String>,
}

fn canonical_endpoint(endpoint: &str, storage: bool) -> Result<String, StorageError> {
    let invalid = || StorageError::Config("invalid endpoint for the publication binding".into());
    let checked = checked_endpoint(endpoint, storage).map_err(|_| invalid())?;
    let url = reqwest::Url::parse(&checked).map_err(|_| invalid())?;
    let path = url.path().strip_prefix('/').unwrap_or(url.path());
    if url.as_str().trim_end_matches('/') != checked || (!path.is_empty() && !valid_path(path)) {
        return Err(invalid());
    }
    Ok(checked)
}

impl ScopedPublisher {
    /// Credentials are resolved independently for the immutable descriptor.
    /// The caller supplies the source PostgreSQL column order and types.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::ReadDenied` when `credentials` were resolved for
    /// another target or purpose or have expired. Returns
    /// `StorageError::Config` when the target, the credentials or the limits
    /// are malformed, when the storage root is not a canonical S3 root, when
    /// the catalog or object endpoint is not canonical, or when the catalog
    /// client cannot be created.
    pub fn new(
        target: PublicationTarget,
        purpose: PublicationPurpose,
        credentials: PublicationCredentials,
        columns: Vec<(String, IcebergType)>,
        limits: PublicationLimits,
    ) -> Result<Self, StorageError> {
        if target != credentials.target
            || purpose != credentials.purpose
            || SystemTime::now() >= credentials.expires_at
        {
            return Err(StorageError::ReadDenied(
                "publication credentials differ from the approved target or purpose, or have expired".into(),
            ));
        }
        if target.binding.binding_generation <= 0
            || target.table_uuid.is_nil()
            || target.binding.authority_id.is_nil()
            || target.binding.binding_id.is_nil()
            || target.binding.incarnation_id.is_nil()
            || target.schema_id < 0
            || target.spec_id < 0
            || target.ref_name != "main"
            || (!target.catalog_prefix.is_empty() && !valid_path(&target.catalog_prefix))
            || target.namespace.is_empty()
            || target.namespace.iter().any(|part| !valid_component(part))
            || !valid_component(&target.table_name)
            || target.s3_region.is_empty()
            || !target
                .s3_region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            || credentials.catalog_bearer.is_empty()
            || !credentials
                .catalog_bearer
                .bytes()
                .all(|byte| byte.is_ascii_graphic())
            || credentials.objects.key_id.is_empty()
            || credentials.objects.secret_key.is_empty()
            || credentials.objects.token.as_ref().is_some_and(|token| {
                token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic())
            })
            || (purpose == PublicationPurpose::Send
                && (columns.is_empty() || limits.captured_bytes == 0 || limits.captured_rows == 0))
            || limits.manifest_bytes == 0
            || limits.manifest_bytes == u64::MAX
            || limits.manifest_timeout.is_zero()
        {
            return Err(StorageError::Config(
                "invalid target, credentials or limits for scoped publication".into(),
            ));
        }
        let root = ScopedReadRoot::parse_s3(target.table_root.clone())
            .map_err(|_| StorageError::Config("publication requires a canonical S3 root".into()))?;
        let mut catalog = RestCatalog::new_scoped(
            &canonical_endpoint(&target.catalog_endpoint, false)?,
            Box::new(PublicationBearer {
                value: credentials.catalog_bearer,
                expires_at: credentials.expires_at,
            }),
        )
        .map_err(|error| StorageError::Config(error.to_string()))?;
        if !target.catalog_prefix.is_empty() {
            catalog = catalog.with_prefix(&target.catalog_prefix);
        }
        let objects = S3Options {
            endpoint: Some(canonical_endpoint(&target.object_endpoint, true)?),
            region: Some(target.s3_region.clone()),
            ..S3Options::default()
        };
        Ok(Self {
            target,
            root,
            catalog,
            objects,
            s3_credentials: Arc::new(PublicationS3Credentials {
                credential: Arc::new(credentials.objects),
                expires_at: credentials.expires_at,
            }),
            purpose,
            expires_at: credentials.expires_at,
            columns,
            limits,
            write_options: Some("{}".into()),
        })
    }

    /// The table's writer options (05d), as every other writer of the host
    /// gets them. Without this call its Iceberg properties and the fixed
    /// defaults decide.
    #[must_use]
    pub(crate) fn with_write_options(mut self, json: Option<&str>) -> Self {
        self.write_options = json.map(Into::into);
        self
    }

    fn open_object(&self, location: &Location) -> Result<StorageIo, StorageError> {
        StorageIo::open_bound_s3_with_credentials(
            location,
            &self.objects,
            Some(self.s3_credentials.clone()),
        )
    }

    fn open_scoped_object(&self, uri: &str) -> Result<(StorageIo, String), StorageError> {
        let location = self.root.object_location(uri)?;
        let Location::S3 { key, .. } = &location else {
            unreachable!("validated S3 root");
        };
        Ok((self.open_object(&location)?, key.clone()))
    }

    fn check_claim(&self, claim: &PublicationClaim) -> Result<(), RestError> {
        if claim.binding != Some(self.target.binding)
            || claim.identity.table_uuid != self.target.table_uuid
        {
            return Err(RestError::Conflict(
                "claim differs from the enrolled publication binding".into(),
            ));
        }
        Ok(())
    }

    fn check_send_lease(&self) -> Result<(), StorageError> {
        if self.purpose != PublicationPurpose::Send || SystemTime::now() >= self.expires_at {
            return Err(StorageError::ReadDenied(
                "publication preparation requires current send credentials".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn check_member_budget(
        &self,
        members: &[CapturedMember],
    ) -> Result<(), StorageError> {
        let over_budget = || {
            StorageError::Config("captured publication exceeds the configured batch limits".into())
        };
        if members.is_empty() || members.len() > MAX_PUBLICATION_MEMBERS {
            return Err(over_budget());
        }
        let mut bytes = 0usize;
        let mut row_count = 0usize;
        for member in members {
            bytes = bytes.saturating_add(member.payload.len());
            let rows = usize::try_from(member.row_count)
                .ok()
                .filter(|&rows| rows != 0)
                .ok_or_else(|| StorageError::Decode("invalid captured segment row count".into()))?;
            row_count = row_count.saturating_add(rows);
        }
        if row_count > self.limits.captured_rows || bytes > self.limits.captured_bytes {
            return Err(over_budget());
        }
        Ok(())
    }

    fn namespace(&self) -> Vec<&str> {
        self.target.namespace.iter().map(String::as_str).collect()
    }

    fn load(&self) -> Result<LoadTableResult, RestError> {
        self.catalog
            .load_table(&self.namespace(), &self.target.table_name)
    }

    fn target_metadata(&self, loaded: LoadTableResult) -> Result<TableMetadata, RestError> {
        if !scoped_manifest_location(&self.target.table_root, &loaded.metadata_location) {
            return Err(RestError::Decode(
                "catalog metadata location is outside the enrolled metadata root".into(),
            ));
        }
        let metadata = loaded.metadata.ok_or_else(|| {
            RestError::Decode("scoped publication requires in-band table metadata".into())
        })?;
        if metadata.table_uuid != self.target.table_uuid
            || metadata.location != self.target.table_root
            || metadata.format_version != FormatVersion::V2
        {
            return Err(RestError::Conflict(
                "catalog table identity differs from the enrolled publication binding".into(),
            ));
        }
        Ok(metadata)
    }

    /// Encode the members as the table's write policy says. Nothing is stored
    /// before every row and the policy have passed.
    fn encode(
        &self,
        base: &TableMetadata,
        policy: WritePolicy,
        members: &[CapturedMember],
    ) -> Result<Vec<Encoded>, StorageError> {
        let schema = base.current_schema().expect("validated staged base");
        let mismatch = || {
            StorageError::Config(
                "captured column layout differs from the enrolled Iceberg schema".into(),
            )
        };
        if schema.fields.len() != self.columns.len() {
            return Err(mismatch());
        }
        let mut field_ids = HashSet::new();
        let mut columns = Vec::with_capacity(self.columns.len());
        let mut required = Vec::with_capacity(self.columns.len());
        for (name, ty) in &self.columns {
            let field = schema
                .fields
                .iter()
                .find(|field| &field.name == name)
                .filter(|field| field.r#type == *ty && field.id > 0 && field_ids.insert(field.id))
                .ok_or_else(mismatch)?;
            required.push(field.required);
            columns.push(WriteColumn {
                name: name.clone(),
                ty: ty.clone(),
                field_id: Some(field.id),
            });
        }

        let mut writer = Emission::new(columns.clone())?;
        writer.policy = policy;
        writer.required_ids = schema
            .fields
            .iter()
            .filter(|field| field.required)
            .map(|field| field.id)
            .collect();
        let mut files = Vec::new();
        for member in members {
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&member.payload)
                .map_err(|_| StorageError::Decode("invalid captured segment JSON".into()))?;
            if usize::try_from(member.row_count) != Ok(rows.len()) {
                return Err(StorageError::Decode(
                    "captured segment row count differs from the payload".into(),
                ));
            }
            for row in rows {
                let cells = parse_row_json(&columns, &row)?;
                if cells.iter().zip(&required).any(|(cell, required)| {
                    *required && matches!(cell, crate::parquet::CellValue::Null)
                }) {
                    return Err(StorageError::Decode(
                        "captured row contains a null for a required Iceberg field".into(),
                    ));
                }
                files.extend(writer.push(&cells).map_err(StorageError::Config)?);
            }
        }
        files.extend(writer.finish().map_err(StorageError::Config)?);
        // The snapshot marks every member as published, so a row that no file
        // holds would be lost.
        let captured: i64 = members.iter().map(|m| i64::from(m.row_count)).sum();
        let written: i64 = files
            .iter()
            .map(|file| crate::num::recorded(file.rows, "written row count"))
            .sum::<Result<_, _>>()?;
        if written != captured {
            return Err(StorageError::Decode(format!(
                "the files hold {written} of {captured} captured rows"
            )));
        }
        Ok(files)
    }
}

fn storage_error(error: RestError) -> StorageError {
    match error {
        RestError::Conflict(message) => StorageError::Conflict(message),
        other => StorageError::Config(other.to_string()),
    }
}

/// What `main`'s ancestry holds for an unsent claim
/// (04b, "A lost tail on a bound table").
#[derive(Debug, PartialEq, Eq)]
enum CarrierOnMain {
    /// Nothing above what the ledger knows needs judging.
    Clear,
    /// A carrier whose input digest is the claim's: it already holds exactly
    /// these members.
    Carried(Snapshot),
    /// A carrier the bound transport stamped holds rows this ledger cannot
    /// attribute.
    Refused { snapshot: i64 },
    /// A carrier this ledger stamped holds some or all of the claim's
    /// members beside others: a cut a lost tail left (04b, stage 3). The
    /// listed members are already in the lake at that carrier.
    Adopted { snapshot: i64, carried: Vec<i64> },
}

/// Judge `main` for an unsent claim. The dispatcher's walk starts at the
/// head and stops at the first snapshot this ledger verified in this
/// lineage, or at the enrollment anchor, whichever it meets first. Only a
/// carrier the bound transport stamped is judged, because that is what a
/// lost tail orphans: one whose `pgdatalake.input-sha256` is the claim's
/// input digest already holds exactly these members (the tail took the
/// claim or its attempt), and any other holds rows this ledger cannot
/// attribute. A carrier another writer left is passed over, as the send
/// builds on it today.
///
/// Stage 3 judges a carrier of another input digest member by member when
/// the job names the ledger and the carrier carries this ledger's stamps: a
/// member the carrier lists with its own digest is already in the lake. A
/// carrier holding none of the claim's members is passed over. One without
/// the stamps, with another ledger's, or with malformed lists, is refused:
/// there is nothing to judge it by.
fn carrier_on_main(
    identity: &PublicationIdentity,
    md: &TableMetadata,
    chain: &PublicationChain,
    stamps: Option<&BoundMemberStamps>,
) -> CarrierOnMain {
    let digest = hex_digest(identity.input_digest);
    for snapshot in main_ancestry(md) {
        let id = snapshot.snapshot_id;
        if chain.verified.contains(&id) || chain.anchor == Some(id) {
            return CarrierOnMain::Clear;
        }
        let summary = &snapshot.summary;
        if !summary.contains_key(OPERATION_ID_KEY)
            || !summary.contains_key(INPUT_DIGEST_KEY)
            || summary.contains_key(LEDGER_ID_KEY)
        {
            continue;
        }
        if summary.get(INPUT_DIGEST_KEY) == Some(&digest) {
            return CarrierOnMain::Carried(snapshot.clone());
        }
        let refused = || CarrierOnMain::Refused { snapshot: id };
        let Some(stamps) = stamps else {
            return refused();
        };
        let Some(carrier_stamps) = BoundMemberStamps::parse(summary) else {
            return refused();
        };
        if carrier_stamps.ledger_id != stamps.ledger_id {
            return refused();
        }
        let carried: Vec<i64> = stamps
            .segment_ids
            .iter()
            .zip(&stamps.segment_digests)
            .filter(|(member, stamp)| carrier_stamps.carries(**member, stamp))
            .map(|(member, _)| *member)
            .collect();
        if carried.is_empty() {
            continue;
        }
        return CarrierOnMain::Adopted {
            snapshot: id,
            carried,
        };
    }
    CarrierOnMain::Clear
}

impl ScopedPublisher {
    /// The stamps of a claim that names its ledger, one per member (04b
    /// stage 2); none for a claim that names no ledger.
    fn member_stamps(
        claim: &PublicationClaim,
        members: &[CapturedMember],
    ) -> Result<Option<BoundMemberStamps>, StorageError> {
        Ok(match claim.ledger_id.as_deref() {
            None => None,
            Some(ledger) => {
                let inputs: Vec<(i64, i32, [u8; 32])> = members
                    .iter()
                    .map(|member| (member.segment_id, member.row_count, sha256(&member.payload)))
                    .collect();
                Some(
                    BoundMemberStamps::from_members(ledger, &inputs).ok_or_else(|| {
                        StorageError::Conflict(
                            "a stamped publication holds 1 to 256 ascending members".into(),
                        )
                    })?,
                )
            }
        })
    }

    /// The manifests the base's list carries, read within the manifest
    /// limits; denied when the list or one of them lies outside the enrolled
    /// table.
    fn carried_manifests(
        &self,
        base: &TableMetadata,
    ) -> Result<Vec<crate::manifest::ManifestListEntry>, StorageError> {
        let Some(snapshot) = base.current_snapshot() else {
            return Ok(Vec::new());
        };
        let path = &snapshot.manifest_list;
        if !scoped_manifest_location(&self.target.table_root, path) {
            return Err(StorageError::ReadDenied(
                "base manifest list is outside the enrolled table".into(),
            ));
        }
        let (io, key) = self.open_scoped_object(path)?;
        let manifests = crate::manifest::parse_manifest_list(&io.get_bytes_bounded(
            &key,
            self.limits.manifest_bytes,
            self.limits.manifest_timeout,
        )?)?;
        if manifests.iter().any(|manifest| {
            !scoped_manifest_location(&self.target.table_root, &manifest.manifest_path)
        }) {
            return Err(StorageError::ReadDenied(
                "carried manifest is outside the enrolled table".into(),
            ));
        }
        Ok(manifests)
    }

    /// Stores each encoded file as a new object under the table's data
    /// directory, in order, and describes it for the manifest.
    fn put_data_files(
        io: &StorageIo,
        bucket: &str,
        key: &str,
        encoded: Vec<Encoded>,
    ) -> Result<Vec<NewDataFile>, StorageError> {
        let mut files = Vec::with_capacity(encoded.len());
        for (seq, file) in encoded.into_iter().enumerate() {
            let object = format!("{key}/data/{}-{}-{seq}.parquet", file.rows, Uuid::new_v4());
            // The admitted batch bounds the file, and this handle only takes
            // bytes: its credentials are the binding's.
            let mut bytes = Vec::with_capacity(file.bytes);
            std::io::Read::read_to_end(&mut &file.spool, &mut bytes)
                .map_err(|error| StorageError::Config(format!("Parquet spool: {error}")))?;
            io.put_bytes_new(&object, bytes)?;
            files.push(NewDataFile {
                file_path: format!("s3://{bucket}/{object}"),
                record_count: crate::num::recorded(file.rows, "data file row count")?,
                file_size_in_bytes: crate::num::recorded(file.bytes, "data file size")?,
                column_sizes: file.stats.column_sizes,
                value_counts: file.stats.value_counts,
                null_value_counts: file.stats.null_value_counts,
                lower_bounds: file.stats.lower_bounds,
                upper_bounds: file.stats.upper_bounds,
                sort_order_id: None,
            });
        }
        Ok(files)
    }

    /// How the files of this table are written, or why they cannot be.
    fn write_policy(&self, base: &TableMetadata) -> Result<WritePolicy, String> {
        match &self.write_options {
            _ if wants_encryption(base) => Err(format!(
                "the table sets {ENCRYPTION_KEY}, and this writer does not encrypt files"
            )),
            Some(options) => WritePolicy::resolve(options, &base.properties),
            None => Err("the table's writer options cannot be used".into()),
        }
    }
}

impl PublicationCatalog for ScopedPublisher {
    fn prepare(
        &self,
        claim: &PublicationClaim,
        members: &[CapturedMember],
    ) -> Result<SendPreparation, StorageError> {
        self.check_send_lease()?;
        if claim.generation <= 0
            || claim.identity.operation_id.is_nil()
            || !matches!(claim.state, ClaimState::Unsent)
        {
            return Err(StorageError::Conflict(
                "publication preparation requires an unsent claim with a valid owner".into(),
            ));
        }
        self.check_claim(claim).map_err(storage_error)?;
        self.check_member_budget(members)?;
        // 04b stage 2: a job from 0.3 names its ledger, and the proposal
        // carries one stamp per member. The members were matched to the
        // claim's input digest before this call, so each stamp is bound to
        // the claim. A stamped claim holds at most 256 members.
        let stamps = Self::member_stamps(claim, members)?;

        let base = self
            .target_metadata(self.load().map_err(storage_error)?)
            .map_err(storage_error)?;
        let spec_id = validate_staged_base(&base, self.target.table_uuid).map_err(storage_error)?;
        if base.current_schema_id != self.target.schema_id || spec_id != self.target.spec_id {
            return Err(StorageError::Conflict(
                "publication schema or spec changed".into(),
            ));
        }

        // 04b, "A lost tail on a bound table": judge what main already holds
        // before any object is written. A job from an installation below 0.2
        // carries no chain and is not judged.
        if let Some(chain) = &claim.chain {
            match carrier_on_main(&claim.identity, &base, chain, stamps.as_ref()) {
                CarrierOnMain::Clear => {}
                CarrierOnMain::Adopted { snapshot, carried } => {
                    return Ok(SendPreparation::Adopted { snapshot, carried });
                }
                CarrierOnMain::Carried(carrier) => {
                    return self
                        .catalog
                        .rebuild_staged_append(
                            &self.namespace(),
                            &self.target.table_name,
                            &base,
                            &carrier,
                            claim.identity,
                        )
                        .map(SendPreparation::Carried)
                        .map_err(storage_error);
                }
                CarrierOnMain::Refused { snapshot } => {
                    return Ok(SendPreparation::Refused { snapshot });
                }
            }
        }

        // Resolved only now: a claim that main already holds needs no file
        // (05d), so options that cannot be followed must not stop it.
        let policy = match self.write_policy(&base) {
            Ok(policy) => policy,
            Err(reason) => return Ok(SendPreparation::Unwritable { reason }),
        };
        let encoded = self.encode(&base, policy, members)?;
        let carried_manifests = self.carried_manifests(&base)?;

        let location = parse_location(&self.target.table_root)?;
        let Location::S3 { bucket, key } = &location else {
            unreachable!("validated S3 root");
        };
        let io = self.open_object(&location)?;
        let files = Self::put_data_files(&io, bucket, key, encoded)?;
        let snapshot_id = ((Uuid::new_v4().as_u128() >> 64) as i64) & i64::MAX;
        let written = write_table_snapshot(
            &io,
            &self.target.table_root,
            &files,
            SnapshotParams {
                snapshot_id,
                timestamp_ms: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |elapsed| {
                        i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
                    }),
                parent_snapshot_id: base.current_snapshot_id,
                last_sequence_number: base.last_sequence_number,
                schema_id: Some(base.current_schema_id),
                partition_spec_id: spec_id,
                carried_manifests,
                deleted_files: Vec::new(),
            },
            &base,
            Some(self.limits.manifest_bytes),
            None,
        )?;
        self.check_send_lease()?;
        let mut snapshot = written.snapshot;
        if let Some(stamps) = &stamps {
            stamps.stamp(&mut snapshot);
        }
        self.catalog
            .prepare_staged_append(
                &self.namespace(),
                &self.target.table_name,
                &base,
                snapshot,
                claim.identity,
                written.manifest_list_digest,
            )
            .map(SendPreparation::Ready)
            .map_err(storage_error)
    }

    fn lookup(
        &self,
        claim: &PublicationClaim,
        intent: AuthorizedPublication<'_>,
    ) -> Result<PublicationLookup, RestError> {
        if self.purpose != PublicationPurpose::Lookup {
            return Err(RestError::Http(
                "publication lookup requires separate read credentials".into(),
            ));
        }
        self.check_claim(claim)?;
        if intent.identity.operation_id != claim.identity.operation_id
            || intent.identity.input_digest != claim.identity.input_digest
            || intent.identity.table_uuid != self.target.table_uuid
        {
            return Ok(PublicationLookup::Unresolved);
        }
        let Some(retained) = intent.decode() else {
            return Ok(PublicationLookup::Unresolved);
        };
        if !retained.matches_schema_and_spec(self.target.schema_id, self.target.spec_id) {
            return Ok(PublicationLookup::Unresolved);
        }
        let loaded = match self.load() {
            Err(RestError::NotFound(_)) => return Ok(PublicationLookup::Unresolved),
            result => result?,
        };
        let base = self.target_metadata(loaded)?;
        match retained.verify(&base, |path| {
            let (io, key) = self
                .open_scoped_object(path)
                .map_err(storage_error_to_rest)?;
            io.sha256_bounded(
                &key,
                self.limits.manifest_bytes,
                self.limits.manifest_timeout,
            )
            .map_err(storage_error_to_rest)
        }) {
            Err(RestError::NotFound(_)) => Ok(PublicationLookup::Unresolved),
            result => result,
        }
    }
}

fn storage_error_to_rest(error: StorageError) -> RestError {
    match error {
        StorageError::NotFound(_) => {
            RestError::NotFound("retained manifest list is unavailable".into())
        }
        StorageError::ReadDenied(message) | StorageError::Decode(message) => {
            RestError::Decode(message)
        }
        _ => RestError::Http("scoped manifest-list verification failed".into()),
    }
}

#[cfg(test)]
mod tests;
