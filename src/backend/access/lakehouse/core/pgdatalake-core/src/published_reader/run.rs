//! Assignment, grant checks and batch delivery shared by published-run resolvers.
use super::{
    ReadCancellation, ReadWindowGrowth, RetainedBatch, VisibleBatchStream, VisibleReadError,
};
use crate::catalog::run_input::{RunInput, RunRecord, RunRequest, SnapshotPin};
use crate::read_binding::BoundReadObservation;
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

/// Per-attempt scan options. Coverage is independent of the immutable
/// assignment and never replaces the host's exact predicate.
pub struct RunReadOptions {
    limits: RunReadLimits,
    hints: Vec<super::IntegerPredicate>,
    expected_schema: Option<super::SchemaRef>,
    growth: ReadWindowGrowth,
    reader_cache: Option<ReaderCache>,
    pub(super) inventory_cache: Option<InventoryCache>,
}

impl RunReadOptions {
    /// Allow validated reuse of the unpruned inventory on recorded S3
    /// opens. Each open still proves the grant, metadata and every object.
    #[must_use]
    pub fn with_inventory_cache(mut self, cache: &InventoryCache) -> Self {
        self.inventory_cache = cache.enabled().then(|| cache.clone());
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
        self.growth = growth;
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
            growth: ReadWindowGrowth::Off,
            reader_cache: None,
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
        if input.authority != enrollment.authority
            || input.profile != enrollment.profile
            || input.binding_id != enrollment.binding_id
            || input.generation != enrollment.generation
            || input.reference != enrollment.reference
            || input.table_uuid != enrollment.table_uuid
        {
            return Err(VisibleReadError::BindingChanged(
                "record differs from host enrollment".into(),
            ));
        }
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

pub(super) fn open_recorded<'a>(
    input: &RunInput,
    options: RunReadOptions,
    generation: i64,
    mut authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
    observe: impl FnOnce(
        &ReadCancellation,
        &mut dyn FnMut() -> Result<(), VisibleReadError>,
    ) -> Result<BoundReadObservation, VisibleReadError>,
    catalog: Option<CatalogReplay<'_>>,
) -> Result<RunStream<'a>, VisibleReadError> {
    let RunReadOptions {
        limits,
        hints,
        expected_schema,
        growth,
        reader_cache,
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
    let grant_token = io_token.clone();
    let mut check = move || {
        grant_token.check()?;
        match authorize()? {
            RunAccess::Direct {
                generation: current,
            } if generation == current => grant_token.check().map_err(VisibleReadError::from),
            RunAccess::Direct { .. } => Err(VisibleReadError::BindingChanged(
                "current grant generation differs".into(),
            )),
            RunAccess::Governed => Err(VisibleReadError::Unsupported(
                "grant requires governed execution".into(),
            )),
        }
    };
    check()?;
    let observed = observe(&io_token, &mut check);
    // A local observation can wrap an interrupted storage read in a generic error.
    io_token.check()?;
    let observed = observed?;
    check()?;
    let domain = catalog
        .as_ref()
        .filter(|_| reader_cache.is_some() || inventory_cache.is_some())
        .and_then(|replay| replay.cache_domain(input, &observed.metadata().location));
    let cache = reader_cache.zip(domain);
    let attempt = inventory_cache
        .zip(domain)
        .and_then(|(owner, domain)| observed.inventory(&owner, domain, pin, schema_id));
    let plan = observed.plan_recorded(
        pin,
        schema_id,
        catalog.map(|replay| replay.witness),
        attempt.as_ref(),
    );
    check()?;
    let fields: Vec<i64> = input.field_ids.iter().copied().map(i64::from).collect();
    let mut prepared = plan?.prepare_visible(
        &fields,
        limits.max_outstanding_batches,
        limits.max_retained_bytes,
        &io_token,
        growth,
        Some(super::pruning::Coverage::Filter(&hints)),
    )?;
    if let Some(expected) = expected_schema {
        check()?;
        if prepared.schema() != &expected {
            return Err(VisibleReadError::BindingChanged(
                "published projection changed".into(),
            ));
        }
    }
    // Install only on the newly admitted private plan, before the first
    // data task and after ordinary delete loading and projection checks.
    if let Some((cache, domain)) = cache {
        if let Some(plan) = std::sync::Arc::get_mut(&mut prepared.plan) {
            plan.set_recorded_cache(cache, domain);
        }
    }
    let scan = prepared.open_all(io_token)?;
    check()?;
    if let Some(attempt) = attempt {
        attempt.commit();
    }
    Ok(RunStream {
        stream: Some(scan),
        check: Box::new(check),
        error: None,
    })
}

/// A serial worker stream. Refused pulls discard the scan and never deliver a
/// pending batch. A batch already handed to the host retains its Arrow ownership.
pub struct RunStream<'a> {
    stream: Option<VisibleBatchStream>,
    check: Box<dyn FnMut() -> Result<(), VisibleReadError> + 'a>,
    error: Option<VisibleReadError>,
}

impl RunStream<'_> {
    pub fn next_batch(&mut self) -> Result<Option<RetainedBatch>, VisibleReadError> {
        let Some(stream) = &mut self.stream else {
            return self.error.clone().map_or(Ok(None), Err);
        };
        let result = (|| {
            (self.check)()?;
            let batch = stream.next_batch()?;
            (self.check)()?;
            Ok(batch)
        })();
        if !matches!(&result, Ok(Some(_))) {
            self.stream = None;
            self.error = result.as_ref().err().cloned();
        }
        result
    }
}
