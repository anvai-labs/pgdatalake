//! Assignment, grant checks and batch delivery shared by published-run resolvers.
mod sidecar;

use super::{
    KeyOrder, ReadCancellation, ReadPolicy, ReadPreferences, ReadWindowGrowth, ReaderAdmission,
    RetainedBatch, VisibleBatchStream, VisibleReadError,
};
use crate::catalog::run_input::{RunInput, RunRecord, RunRequest, SnapshotPin};
use crate::read_binding::BoundReadObservation;
use crate::reuse::ranges::RecordedData;
use crate::{InventoryCache, ReaderCache};
use ring::digest::{Context, SHA256};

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

/// Trusted host evidence for all live Parquet data files in one recorded
/// S3 publication. The host must authenticate the mapping independently of
/// the current objects, scoped to the enrolled installation, catalog and
/// storage authority. A fresh HEAD cannot establish historical identity.
/// Metadata and delete files still require the immutable-source contract.
#[derive(Clone)]
pub struct S3DataValidators {
    pub installation: String,
    pub authority: String,
    pub profile: String,
    pub binding_id: String,
    pub generation: i64,
    /// Enrolled storage endpoint without a trailing slash.
    pub storage_endpoint: String,
    pub signing_region: String,
    pub table_uuid: uuid::Uuid,
    pub snapshot_id: i64,
    pub schema_id: i32,
    pub manifest_list_sha256: String,
    /// Full Iceberg data URI to a strong, quoted S3 `ETag`.
    pub files: std::collections::BTreeMap<String, String>,
}

/// Per-open limits on a required, independently authenticated S3 proof.
/// The host must separately limit input decoding before constructing the map.
#[derive(Clone, Copy, Debug)]
pub struct S3DataValidatorLimits {
    /// Also bounds the number of borrowed paths requested for unordered comparison.
    pub max_files: usize,
    /// Sum of all owned string capacities, including identity fields, URIs and tags.
    /// Map nodes and allocator overhead are outside this byte count.
    pub max_string_bytes: usize,
}

impl S3DataValidatorLimits {
    fn admit(self, evidence: Option<&S3DataValidators>) -> Result<(), VisibleReadError> {
        let proof = evidence.ok_or_else(|| {
            VisibleReadError::BindingChanged("required published data validators are absent".into())
        })?;
        self.check_map(proof)
    }

    fn check_files(self, count: usize) -> Result<(), VisibleReadError> {
        if count > self.max_files {
            return Err(VisibleReadError::Unsupported(
                "published data validators exceed the file limit".into(),
            ));
        }
        Ok(())
    }

    fn check_map(self, proof: &S3DataValidators) -> Result<(), VisibleReadError> {
        self.check_files(proof.files.len())?;
        let mut remaining = self.max_string_bytes;
        for field in proof.strings() {
            remaining = remaining
                .checked_sub(field.capacity())
                .ok_or_else(string_limit)?;
        }
        Ok(())
    }
}

fn string_limit() -> VisibleReadError {
    VisibleReadError::Unsupported("published data validators exceed the string budget".into())
}

impl S3DataValidators {
    // The order here is part of the v1 persistence contract.
    fn identity(&self) -> [&String; 7] {
        [
            &self.installation,
            &self.authority,
            &self.profile,
            &self.binding_id,
            &self.storage_endpoint,
            &self.signing_region,
            &self.manifest_list_sha256,
        ]
    }

    fn strings(&self) -> impl Iterator<Item = &String> {
        self.identity()
            .into_iter()
            .chain(self.files.iter().flat_map(|(uri, tag)| [uri, tag]))
    }
}

/// Per-attempt scan options. Coverage is independent of the immutable
/// assignment and never replaces the host's exact predicate.
pub struct RunReadOptions {
    limits: RunReadLimits,
    hints: Vec<super::IntegerPredicate>,
    expected_schema: Option<super::SchemaRef>,
    preferences: ReadPreferences,
    admission: Option<ReaderAdmission>,
    reader_cache: Option<ReaderCache>,
    required_validators: Option<S3DataValidatorLimits>,
    data_validators: Option<S3DataValidators>,
    pub(super) inventory_cache: Option<InventoryCache>,
}

impl S3DataValidators {
    fn verify(
        &self,
        input: &RunInput,
        catalog: &CatalogReplay<'_>,
        plan: &crate::read_binding::BoundSnapshotPlan,
    ) -> Result<(), VisibleReadError> {
        self.check_publication(
            input,
            catalog.installation,
            catalog.witness,
            plan.matches_storage(&self.storage_endpoint, &self.signing_region),
        )?;
        // Each task must consume a distinct key before any pruning. A
        // count plus membership accepts tasks [a,a] with proof [a,b].
        if self.files.len() != plan.data_uris().len()
            || !self.covers_live_uris(plan)?
            || !self
                .files
                .values()
                .all(|tag| crate::reuse::store::s3_validator(tag))
        {
            return Err(VisibleReadError::BindingChanged(
                "missing or invalid published data validator".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn check_publication(
        &self,
        input: &RunInput,
        installation: &str,
        witness: &str,
        storage_matches: bool,
    ) -> Result<(), VisibleReadError> {
        if self.installation != installation
            || self.authority != input.authority
            || self.profile != input.profile
            || self.binding_id != input.binding_id
            || self.generation != input.generation
            || !storage_matches
            || self.table_uuid != input.table_uuid
            || SnapshotPin::Id(self.snapshot_id) != input.snapshot_id
            || Some(self.schema_id) != input.schema_id
            || self.manifest_list_sha256 != witness
        {
            return Err(VisibleReadError::BindingChanged(
                "data validators belong to a different publication".into(),
            ));
        }
        Ok(())
    }

    fn covers_live_uris(
        &self,
        plan: &crate::read_binding::BoundSnapshotPlan,
    ) -> Result<bool, VisibleReadError> {
        let expected = self.files.keys().map(String::as_str);
        if plan.data_uris().eq(expected.clone()) {
            return Ok(true);
        }
        // Manifests need not be ordered. Sort borrowed paths only on the
        // slow path. Preserve the task order and the per-open proof map.
        let mut paths = Vec::new();
        paths.try_reserve_exact(self.files.len()).map_err(|_| {
            VisibleReadError::Unavailable("cannot allocate data validator index".into())
        })?;
        paths.extend(plan.data_uris());
        paths.sort_unstable();
        Ok(paths.into_iter().eq(expected))
    }
}

impl RunReadOptions {
    /// Select the object runtime only for this open. Grant checks, catalog
    /// resolution and decoding remain synchronous on the host worker.
    #[must_use]
    pub fn with_io_runtime(mut self, host: &super::ReaderIoRuntime) -> Self {
        self.limits.cancellation.io_runtime = Some(host.clone());
        self
    }

    /// Overlay only the specified preferences for this read.
    #[must_use]
    pub fn with_read_preferences(mut self, values: ReadPreferences) -> Self {
        self.preferences = self.preferences.with_overrides(values);
        self
    }

    /// Per-file settings for this interruptible read, before demand and admission checks.
    #[must_use]
    pub fn read_policy(&self) -> ReadPolicy {
        self.preferences.resolve(true)
    }

    /// Configure this open only. Existing retention and grant checks still apply.
    #[must_use]
    pub fn with_decode_batch_rows(mut self, rows: super::DecodeBatchRows) -> Self {
        self.preferences.decode_batch_rows = Some(rows);
        self
    }

    /// Require bounded evidence even when a retry could not recover the map.
    /// Set this from trusted enrollment on every attempt, independently of
    /// [`Self::with_data_validators`]. Either builder may be called first.
    #[must_use]
    pub fn require_data_validators(mut self, limits: S3DataValidatorLimits) -> Self {
        self.required_validators = Some(limits);
        self
    }

    /// Require the supplied generation on every data file, including
    /// cold reads, independent of whether this attempt retains ranges.
    /// Requires REST or a native S3 catalog with an explicit identity.
    #[must_use]
    pub fn with_data_validators(mut self, validators: S3DataValidators) -> Self {
        self.data_validators = Some(validators);
        self
    }

    /// Allow validated reuse of the unpruned inventory on recorded S3
    /// opens. Each open still proves the grant, metadata and every object.
    #[must_use]
    pub fn with_inventory_cache(mut self, cache: &InventoryCache) -> Self {
        self.inventory_cache = cache.enabled().then(|| cache.clone());
        self
    }

    /// Share active stream and retained Arrow limits across recorded opens.
    /// Each attempt still enforces its own limits and cancellation token.
    #[must_use]
    pub fn with_admission(mut self, owner: &ReaderAdmission) -> Self {
        self.admission = Some(owner.clone());
        self
    }

    /// Reuse validated Parquet data ranges across recorded direct S3 opens.
    /// Share a handle only within one host authorization domain. Each open
    /// still checks the assignment, grant, snapshot, deletes and object.
    /// Local directory reads use the operating system page cache.
    #[must_use]
    pub fn with_reader_cache(mut self, cache: &ReaderCache) -> Self {
        self.reader_cache = Some(cache.clone());
        self
    }

    /// Set the per-attempt IO policy without changing enrollment or evidence.
    #[must_use]
    pub fn with_read_window_growth(mut self, growth: ReadWindowGrowth) -> Self {
        self.preferences.window_growth = Some(growth);
        self
    }

    /// Require the verified host projection even when pruning yields no batches.
    #[must_use]
    pub fn with_expected_schema(mut self, schema: super::SchemaRef) -> Self {
        self.expected_schema = Some(schema);
        self
    }
}

impl RunReadLimits {
    /// Narrow coverage by the host's necessary integer conjuncts. The full
    /// predicate must be applied even when no usable statistics are present.
    #[must_use]
    pub fn with_integer_pruning(self, hints: Vec<super::IntegerPredicate>) -> RunReadOptions {
        RunReadOptions {
            limits: self,
            hints,
            expected_schema: None,
            preferences: ReadPreferences::default(),
            admission: None,
            reader_cache: None,
            required_validators: None,
            data_validators: None,
            inventory_cache: None,
        }
    }
}

impl From<RunReadLimits> for RunReadOptions {
    fn from(limits: RunReadLimits) -> Self {
        limits.with_integer_pruning(Vec::new())
    }
}

/// Current access at the enrolled identity and route for the effective caller.
/// A governed grant requires a separate provider plan.
pub enum RunAccess {
    Direct { generation: i64 },
    Governed,
}

/// Host-owned identity shared by catalog and directory-backed workers.
pub struct RunEnrollment<'a> {
    pub installation: &'a str,
    pub authority: &'a str,
    pub profile: &'a str,
    pub binding_id: &'a str,
    pub generation: i64,
    pub reference: &'a str,
    pub table_uuid: uuid::Uuid,
}

impl RunEnrollment<'_> {
    pub(super) fn check(&self, input: &RunInput) -> Result<(), VisibleReadError> {
        if input.authority != self.authority
            || input.profile != self.profile
            || input.binding_id != self.binding_id
            || input.generation != self.generation
            || input.reference != self.reference
            || input.table_uuid != self.table_uuid
        {
            return Err(VisibleReadError::BindingChanged(
                "record differs from host enrollment".into(),
            ));
        }
        Ok(())
    }
}

impl<'a> RecordedRun<'a> {
    pub(super) fn assigned(
        self,
        enrollment: &RunEnrollment<'_>,
    ) -> Result<&'a RunInput, VisibleReadError> {
        self.record
            .verify_assignment(self.request, enrollment.installation, self.run_id)
            .map_err(|e| VisibleReadError::BindingChanged(e.to_string()))?;
        let input = self
            .record
            .inputs()
            .get(self.alias)
            .ok_or_else(|| VisibleReadError::BindingChanged("unassigned input alias".into()))?;
        enrollment.check(input)?;
        Ok(input)
    }
}

/// Directory runs have no catalog witness and cannot authorize a data lease.
pub(super) struct CatalogReplay<'a> {
    pub installation: &'a str,
    pub witness: &'a str,
    pub route: CatalogRoute<'a>,
}

pub(super) enum CatalogRoute<'a> {
    Native(Option<[u8; 32]>),
    Rest(&'a super::catalog_run::CatalogRunBinding<'a>),
}

// Length prefixes distinguish arbitrary host strings, including embedded NULs.
pub(super) fn hash_fields(hash: &mut Context, fields: &[&str]) {
    for field in fields {
        hash.update(&field.len().to_be_bytes());
        hash.update(field.as_bytes());
    }
}

impl CatalogReplay<'_> {
    fn cache_domain(&self, input: &RunInput, root: &str) -> Option<[u8; 32]> {
        let mut hash = Context::new(&SHA256);
        hash.update(b"recorded-s3");
        hash.update(&input.generation.to_be_bytes());
        hash_fields(
            &mut hash,
            &[
                self.installation,
                &input.authority,
                &input.profile,
                &input.binding_id,
                &input.reference,
                root,
                self.witness,
            ],
        );
        match &self.route {
            CatalogRoute::Native(identity) => {
                hash.update(b"native");
                hash.update(identity.as_ref()?);
            }
            CatalogRoute::Rest(binding) => {
                hash.update(b"rest");
                hash.update(&binding.table.catalog_identity);
                hash_fields(&mut hash, binding.namespace);
                hash_fields(&mut hash, &[binding.table_name]);
            }
        }
        Some(hash.finish().as_ref().try_into().unwrap())
    }
}

/// Hands a newly prepared, still private plan its recorded cache and its
/// admission owner.
fn admit_prepared(
    mut prepared: super::PublishedReadPlan,
    recorded: Option<RecordedData>,
    admission: Option<ReaderAdmission>,
) -> Result<super::PublishedReadPlan, VisibleReadError> {
    // Install only on the newly admitted private plan, before the first
    // data task and after ordinary delete loading and projection checks.
    if let Some(data) = recorded {
        let plan = std::sync::Arc::get_mut(&mut prepared.plan).ok_or_else(|| {
            VisibleReadError::Unsupported("recorded plan was shared before admission".into())
        })?;
        plan.set_recorded_cache(data)?;
    }
    if let Some(owner) = admission {
        if let Some(ranges) = owner.range_admission() {
            prepared = prepared.with_range_admission(ranges);
        }
        std::sync::Arc::get_mut(&mut prepared.budget)
            .ok_or_else(|| {
                VisibleReadError::Unsupported("recorded budget was shared before admission".into())
            })?
            .attach(&owner);
    }
    Ok(prepared)
}

/// What the plan may reuse of recorded data: the owner's cache under its
/// domain, with the validators of the files once they are verified against
/// the publication.
fn recorded_data(
    input: &RunInput,
    catalog: Option<CatalogReplay<'_>>,
    domain: Option<[u8; 32]>,
    reader_cache: Option<ReaderCache>,
    data_validators: Option<S3DataValidators>,
    plan: &crate::read_binding::BoundSnapshotPlan,
) -> Result<Option<RecordedData>, VisibleReadError> {
    Ok(match data_validators {
        Some(validators) => {
            let (catalog, domain) = catalog.zip(domain).ok_or_else(|| {
                VisibleReadError::Unsupported(
                    "data validators require an identified S3 catalog route".into(),
                )
            })?;
            validators.verify(input, &catalog, plan)?;
            Some(RecordedData {
                // A disabled owner retains nothing. The generation check still runs.
                owner: reader_cache.unwrap_or_else(|| ReaderCache::new(0, 0)),
                domain,
                validators: Some(validators.files),
            })
        }
        None => reader_cache
            .zip(domain)
            .map(|(owner, domain)| RecordedData {
                owner,
                domain,
                validators: None,
            }),
    })
}

/// The check a recorded stream repeats at every step: the read is not
/// cancelled and the live grant is direct and of the recorded generation. A
/// refusal revokes the validation grant of the cache.
fn live_grant_check<'a>(
    grant_token: ReadCancellation,
    generation: i64,
    mut authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
    validation_grant: Option<crate::ValidationGrant>,
) -> impl FnMut() -> Result<(), VisibleReadError> + 'a {
    move || {
        grant_token.check()?;
        authorize()
            .and_then(|access| match access {
                RunAccess::Direct {
                    generation: current,
                } if generation == current => Ok(()),
                RunAccess::Direct { .. } => Err(VisibleReadError::BindingChanged(
                    "current grant generation differs".into(),
                )),
                RunAccess::Governed => Err(VisibleReadError::Unsupported(
                    "grant requires governed execution".into(),
                )),
            })
            .inspect_err(|_| {
                if let Some(grant) = &validation_grant {
                    grant.revoke();
                }
            })?;
        grant_token.check().map_err(VisibleReadError::from)
    }
}

pub(super) fn open_recorded<'a>(
    input: &RunInput,
    options: RunReadOptions,
    generation: i64,
    authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
    observe: impl FnOnce(
        &ReadCancellation,
        &mut dyn FnMut() -> Result<(), VisibleReadError>,
    ) -> Result<BoundReadObservation, VisibleReadError>,
    catalog: Option<CatalogReplay<'_>>,
) -> Result<RunStream<'a>, VisibleReadError> {
    super::require_blocking_thread()?;
    let RunReadOptions {
        limits,
        hints,
        expected_schema,
        preferences,
        admission,
        reader_cache,
        required_validators,
        data_validators,
        inventory_cache,
    } = options;
    let ("main", SnapshotPin::Id(pin), Some(schema_id)) =
        (input.reference.as_str(), input.snapshot_id, input.schema_id)
    else {
        return Err(VisibleReadError::Unsupported(
            "recorded replay requires a retained main snapshot and its schema".into(),
        ));
    };
    if limits.max_outstanding_batches == 0 {
        return Err(VisibleReadError::Unsupported(
            "a stream needs at least one batch slot".into(),
        ));
    }
    let io_token = limits.cancellation;
    let validation_grant = reader_cache
        .as_ref()
        .and_then(ReaderCache::validation_grant)
        .cloned();
    let mut check = live_grant_check(io_token.clone(), generation, authorize, validation_grant);
    check()?;
    // A supplied map binds the read even without a separate limits policy.
    // Reject incompatible routes before reserving a stream or resolving metadata.
    if (required_validators.is_some() || data_validators.is_some())
        && !matches!(
            catalog.as_ref().map(|c| &c.route),
            Some(CatalogRoute::Native(Some(_)) | CatalogRoute::Rest(_))
        )
    {
        return Err(VisibleReadError::Unsupported(
            "required data validators need an identified S3 catalog route".into(),
        ));
    }
    if let Some(budget) = required_validators {
        budget.admit(data_validators.as_ref())?;
        check()?;
    }
    let permit = admission
        .as_ref()
        .map(|owner| {
            owner.try_open().ok_or_else(|| {
                VisibleReadError::Unavailable("recorded reader stream limit reached".into())
            })
        })
        .transpose()?;
    let observed = observe(&io_token, &mut check);
    // A local observation can wrap an interrupted storage read in a generic error.
    io_token.check()?;
    let observed = observed?;
    check()?;
    let domain = catalog
        .as_ref()
        .filter(|_| {
            reader_cache.is_some() || inventory_cache.is_some() || data_validators.is_some()
        })
        .and_then(|replay| replay.cache_domain(input, &observed.metadata().location));
    let attempt = inventory_cache
        .zip(domain)
        .and_then(|(owner, domain)| observed.inventory(&owner, domain, pin, schema_id));
    let witness = catalog.as_ref().map(|replay| replay.witness);
    let plan = observed.plan_recorded(pin, schema_id, witness, attempt.as_ref());
    check()?;
    let plan = plan?;
    let recorded = recorded_data(input, catalog, domain, reader_cache, data_validators, &plan)?;
    let prepared = plan.prepare_visible(
        (&input.field_ids, expected_schema.as_ref()),
        limits.max_outstanding_batches,
        limits.max_retained_bytes,
        &io_token,
        preferences,
        Some(super::pruning::Coverage::Filter(&hints)),
    );
    // Recheck the live grant before reporting a projection mismatch or
    // publishing the result of a successful preparation.
    if expected_schema.is_some()
        && matches!(&prepared, Ok(_) | Err(VisibleReadError::BindingChanged(_)))
    {
        check()?;
    }
    let prepared = prepared?;
    let prepared = admit_prepared(prepared, recorded, admission)?;
    let filter = prepared.filter_pruning_stats();
    let scan = prepared.open_all(io_token)?;
    check()?;
    if let Some(attempt) = attempt {
        attempt.commit();
    }
    Ok(RunStream::new(scan, filter, permit, check))
}

/// What the conditions told to a [`RunStream`] during the read left out.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct LateConditionStats {
    /// Selected files of which no row was read.
    pub files_skipped: u64,
    /// Rows that a cutoff left out of decoded batches. Not those of skipped
    /// files, row groups and pages.
    pub rows_skipped: u64,
}

/// Physical coverage for one recorded open consumed through authorized EOF.
/// File selection and row-group exclusions do not measure provider requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct CompletedRunObservation {
    /// What the filter of the open selected, before any late condition.
    pub filter: Option<super::FilterPruningStats>,
    pub scan: super::ReaderScanObservation,
    /// `None` when the run took no late condition. Otherwise rows of the pin
    /// can be missing even if both counts are zero: a row group that such a
    /// condition left out counts as pruned in `scan`, and a page nowhere.
    pub late: Option<LateConditionStats>,
    /// `None` if the host did not call [`RunStream::reduce_membership`]. With
    /// counts, rows of the pin can be missing, and nothing else says so. With a
    /// refusal, the reduction left out none.
    pub membership: Option<super::MembershipOutcome>,
}

/// A serial worker stream. Refused pulls discard the scan and never deliver a
/// pending batch. A batch already handed to the host retains its Arrow ownership.
pub struct RunStream<'a> {
    stream: Option<VisibleBatchStream>,
    filter: Option<super::FilterPruningStats>,
    /// Present once the stream took a late condition, and counted at its end.
    late: Option<LateConditionStats>,
    /// Filled at the end.
    membership: Option<super::MembershipOutcome>,
    completed: Option<super::ReaderScanObservation>,
    permit: Option<crate::retained_batch::StreamPermit>,
    check: Box<dyn FnMut() -> Result<(), VisibleReadError> + 'a>,
    error: Option<VisibleReadError>,
}

impl<'a> RunStream<'a> {
    fn new(
        stream: VisibleBatchStream,
        filter: Option<super::FilterPruningStats>,
        permit: Option<crate::retained_batch::StreamPermit>,
        check: impl FnMut() -> Result<(), VisibleReadError> + 'a,
    ) -> Self {
        Self {
            stream: Some(stream),
            filter,
            late: None,
            membership: None,
            completed: None,
            permit,
            check: Box::new(check),
            error: None,
        }
    }

    /// Available only after a successful end-of-stream pull, including the
    /// last grant check. Inspecting the counts never reopens the reader.
    #[must_use]
    pub fn completed_observation(&self) -> Option<CompletedRunObservation> {
        self.completed.map(|scan| CompletedRunObservation {
            filter: self.filter,
            scan,
            late: self.late,
            membership: self.membership,
        })
    }

    fn narrow(&mut self, tell: impl FnOnce(&mut VisibleBatchStream) -> bool) -> bool {
        let taken = self.stream.as_mut().is_some_and(tell);
        if taken {
            self.late.get_or_insert_default();
        }
        taken
    }

    /// Only rows whose field lies in `lo..=hi` still matter to the host: see
    /// [`VisibleBatchStream::narrow_to_range`]. This and the next three methods
    /// read nothing and ask for no grant. The next pull does both, as without
    /// them. They change nothing of the recorded input either: each attempt
    /// has to tell its own conditions again.
    #[must_use = "a refused condition does not apply"]
    pub fn narrow_to_range(&mut self, field_id: i64, lo: i64, hi: i64) -> bool {
        self.narrow(|stream| stream.narrow_to_range(field_id, lo, hi))
    }

    /// Only rows whose integer field equals one of `keys` still matter: see
    /// [`VisibleBatchStream::narrow_to_keys`].
    #[must_use = "a refused condition does not apply"]
    pub fn narrow_to_keys(&mut self, field_id: i64, keys: &[i64]) -> bool {
        self.narrow(|stream| stream.narrow_to_keys(field_id, keys))
    }

    /// The host wants the `bound` best rows by this field, and calls this
    /// before the first pull: see [`VisibleBatchStream::start_top`].
    #[must_use = "a refused condition does not apply"]
    pub fn start_top(&mut self, field_id: i64, bound: usize, order: KeyOrder) -> bool {
        self.narrow(|stream| stream.start_top(field_id, bound, order))
    }

    /// Count rows that the host keeps, each once and only after it passed
    /// every condition of the query: see [`VisibleBatchStream::offer_top`].
    #[must_use = "a refused offer does not count"]
    pub fn offer_top(&mut self, keys: &[i64], nulls: usize) -> bool {
        self.narrow(|stream| stream.offer_top(keys, nulls))
    }

    /// The host only asks which keys have more than one distinct value, and
    /// calls this before the first pull: see
    /// [`VisibleBatchStream::reduce_membership`]. False starts no reduction, but
    /// one accepted earlier can still hold. The completed observation tells
    /// which. A late condition on another field ends the reduction, and after
    /// the first pull also the run.
    pub fn reduce_membership(&mut self, key_field: i64, value_field: i64) -> bool {
        (self.stream.as_mut())
            .is_some_and(|stream| stream.reduce_membership(key_field, value_field))
    }

    /// Why the run has failed. A refused late condition can end it: see
    /// [`VisibleBatchStream::narrow_to_range`]. The next pull returns the same
    /// error, unless the check of the grant or cancellation fails before it.
    #[must_use]
    pub fn failure(&self) -> Option<&VisibleReadError> {
        let stream = self.stream.as_ref();
        (self.error.as_ref()).or_else(|| stream?.terminal_error.as_ref())
    }

    /// The next nonempty batch, or `None` at the end. The current grant is
    /// checked before and after each pull. A pull that passes files or batches
    /// without a row to give also checks it after each of them.
    ///
    /// # Errors
    ///
    /// Returns the error of the grant check or of
    /// [`VisibleBatchStream::next_batch`], and `VisibleReadError::Unsupported`
    /// when called inside an entered Tokio runtime. The stream then ends, and
    /// every later call returns the same error.
    pub fn next_batch(&mut self) -> Result<Option<RetainedBatch>, VisibleReadError> {
        let Some(stream) = &mut self.stream else {
            return self.error.clone().map_or(Ok(None), Err);
        };
        let result = (|| {
            super::require_blocking_thread()?;
            (self.check)()?;
            let batch = stream.next_batch_while(&mut *self.check)?;
            (self.check)()?;
            Ok(batch)
        })();
        if !matches!(&result, Ok(Some(_))) {
            if result.is_ok() {
                self.completed = Some(stream.observation());
                self.membership = stream.membership_outcome();
                if let Some(late) = &mut self.late {
                    late.files_skipped = stream.files_skipped_late();
                    late.rows_skipped = stream.rows_skipped_late();
                }
            }
            self.stream = None;
            self.permit = None;
            self.error = result.as_ref().err().cloned();
        }
        result
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;

    #[test]
    fn inherits_window_policy_without_overwriting_explicit_off() {
        let direct = super::super::VisibleScanRequest::new(1, &[1], 1, 4096);
        let recorded = || {
            RunReadOptions::from(RunReadLimits {
                max_outstanding_batches: 1,
                max_retained_bytes: 4096,
                cancellation: ReadCancellation::default(),
            })
        };
        assert_eq!(ReadWindowGrowth::default(), ReadWindowGrowth::Budgeted);
        assert_eq!(direct.read_window_growth, ReadWindowGrowth::default());
        assert_eq!(
            recorded().read_policy().window_growth,
            direct.read_window_growth
        );
        for policy in [
            ReadWindowGrowth::Off,
            ReadWindowGrowth::On,
            ReadWindowGrowth::Auto,
            ReadWindowGrowth::Budgeted,
            ReadWindowGrowth::Bulk,
        ] {
            assert_eq!(
                recorded()
                    .with_read_window_growth(policy)
                    .read_policy()
                    .window_growth,
                policy
            );
            assert_eq!(
                recorded().read_policy().window_growth,
                direct.read_window_growth
            );
        }
    }
}
