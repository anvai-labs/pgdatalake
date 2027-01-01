//! Python host for the public published-run reader.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod late;
mod release;

use std::{cell::RefCell, fs::File, path::PathBuf};

use arrow_pyarrow::ToPyArrow;
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        local_run::{LocalPublishedTable, LocalRunBinding},
        run::{
            RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions, RunStream,
            S3DataValidatorLimits, S3DataValidators,
        },
        s3_run::S3PublishedTable,
        IntegerComparison, IntegerCondition, IntegerPredicate, IntegerSet, RangeAdmission,
        ReadCancellation, ReadProfileV1, ReaderAdmission as CoreAdmission, RetainedBatch,
        StorageCredentials, VisibleReadError,
    },
    storage::StorageError,
};
use pyo3::{
    exceptions::{
        PyFileNotFoundError, PyPermissionError, PyRuntimeError, PyTypeError, PyValueError,
    },
    prelude::*,
    types::PyBool,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ValidatorLimits {
    max_files: usize,
    max_string_bytes: usize,
}

impl ValidatorLimits {
    fn limits(&self) -> S3DataValidatorLimits {
        S3DataValidatorLimits {
            max_files: self.max_files,
            max_string_bytes: self.max_string_bytes,
        }
    }
}

#[pyfunction]
fn validator_wire_limit(max_files: usize, max_string_bytes: usize) -> usize {
    S3DataValidatorLimits {
        max_files,
        max_string_bytes,
    }
    .max_sidecar_bytes()
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum PruningTerm {
    Comparison {
        field_id: i64,
        op: IntegerComparison,
        value: i64,
    },
    In {
        field_id: i64,
        values: IntegerSet,
    },
}

impl PruningTerm {
    fn predicate(&self) -> IntegerPredicate {
        match self {
            Self::Comparison {
                field_id,
                op,
                value,
            } => IntegerPredicate {
                field_id: *field_id,
                test: IntegerCondition::Compare(*op, *value),
            },
            Self::In { field_id, values } => IntegerPredicate {
                field_id: *field_id,
                test: IntegerCondition::In(values.clone()),
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    #[serde(default)]
    integer_pruning: Vec<PruningTerm>,
    #[serde(default)]
    observe: bool,
    validator_limits: Option<ValidatorLimits>,
    installation: String,
    authority: String,
    profile: String,
    binding_id: String,
    generation: i64,
    table_uuid: uuid::Uuid,
    reference: String,
    run_id: String,
    alias: String,
    published_root: String,
    native_catalog: Option<[String; 4]>,
    max_batches: usize,
    max_bytes: usize,
    #[serde(default)]
    read_preferences: ReadProfileV1,
}

impl Host {
    fn s3_table(&self, endpoint: &str, region: String) -> PyResult<S3PublishedTable> {
        let mut table = S3PublishedTable::new(self.published_root.clone(), endpoint, region)
            .map_err(|e| scan_error(&e))?;
        if let Some(identity) = &self.native_catalog {
            table = table.with_catalog_identity(&identity.each_ref().map(String::as_str));
        }
        Ok(table)
    }

    fn recover(&self, digest: &[u8], bytes: &[u8]) -> PyResult<S3DataValidators> {
        let policy = self
            .validator_limits
            .as_ref()
            .ok_or_else(|| PyValueError::new_err("missing validator policy"))?;
        let pin = digest
            .try_into()
            .map_err(|_| PyValueError::new_err("expected a SHA-256 digest"))?;
        S3DataValidators::recover_sidecar(bytes, pin, policy.limits()).map_err(|e| scan_error(&e))
    }

    fn enrollment(&self) -> RunEnrollment<'_> {
        RunEnrollment {
            installation: &self.installation,
            authority: &self.authority,
            profile: &self.profile,
            binding_id: &self.binding_id,
            generation: self.generation,
            table_uuid: self.table_uuid,
            reference: &self.reference,
        }
    }
}

fn scan_error(e: &VisibleReadError) -> PyErr {
    let detail = e.to_string();
    match e {
        VisibleReadError::PermissionDenied(_)
        | VisibleReadError::Storage(StorageError::ReadDenied(_)) => {
            PyPermissionError::new_err(detail)
        }
        VisibleReadError::BindingChanged(_) | VisibleReadError::Unsupported(_) => {
            PyValueError::new_err(detail)
        }
        VisibleReadError::PinUnavailable(_)
        | VisibleReadError::CatalogNotFound(_)
        | VisibleReadError::Storage(StorageError::NotFound(_)) => {
            PyFileNotFoundError::new_err(detail)
        }
        _ => PyRuntimeError::new_err(detail),
    }
}

// Data buffers hold their native reservation across the Arrow C interface.
// A count-only batch has no buffers. Keep its reservation until PyArrow drops it.
#[pyclass]
struct CountBatchLease {
    batch: Option<RetainedBatch>,
}

#[pymethods]
impl CountBatchLease {
    fn __call__(&mut self) {
        self.batch.take();
    }
}

/// Host-issued permission for one effective principal and grant generation.
#[pyclass(frozen)]
struct ValidationGrant(pgdatalake_core::ValidationGrant);

#[pymethods]
impl ValidationGrant {
    #[new]
    fn new(remaining_seconds: u32) -> Self {
        let expires = std::time::Instant::now()
            + std::time::Duration::from_secs(u64::from(remaining_seconds));
        Self(pgdatalake_core::ValidationGrant::new(expires))
    }

    fn revoke(&self) {
        self.0.revoke();
    }
}

/// Host-owned budget for validated data ranges across recorded S3 scans.
#[pyclass(frozen)]
struct ReaderCache(pgdatalake_core::ReaderCache);

#[pymethods]
impl ReaderCache {
    #[new]
    #[pyo3(signature = (memory_bytes, disk_bytes=0, *, range_validation_prefix=false, validation_age_shadow=false, validation_max_age=None))]
    fn new(
        memory_bytes: u64,
        disk_bytes: u64,
        range_validation_prefix: bool,
        validation_age_shadow: bool,
        validation_max_age: Option<u32>,
    ) -> Self {
        let age = pgdatalake_core::ValidationMaxAge::resolve(validation_max_age, None);
        let cache = pgdatalake_core::ReaderCache::new_with_probe(
            memory_bytes,
            disk_bytes,
            pgdatalake_core::ValidationProbe::from_prefix(range_validation_prefix),
        )
        .with_validation_max_age(age);
        Self(if validation_age_shadow {
            cache
                .with_validation_age_shadow(pgdatalake_core::ValidationAgeShadow::with_max_age(age))
        } else {
            cache
        })
    }

    #[getter]
    fn validation_max_age(&self) -> u32 {
        self.0.validation_max_age().seconds()
    }

    /// An invocation may override the host default without changing sibling views.
    fn with_validation_max_age(&self, seconds: u32) -> Self {
        Self(
            self.0
                .with_validation_max_age(pgdatalake_core::ValidationMaxAge::resolve(
                    None,
                    Some(seconds),
                )),
        )
    }

    /// Attach an expiring grant, supplied by the host after checking the caller.
    fn with_validation_grant(&self, grant: &ValidationGrant) -> Self {
        Self(self.0.with_validation_grant(&grant.0))
    }

    /// Aggregate observations for this owner, or None when the study is disabled.
    fn validation_age_stats(&self) -> Option<std::collections::BTreeMap<&'static str, u64>> {
        let s = self.0.validation_age_stats()?;
        let (hits, conflicts) = self.0.validation_selected_stats()?;
        Some(std::collections::BTreeMap::from([
            ("version", 1),
            ("probes", s.probes),
            ("failures", s.failures),
            ("inconclusive", s.inconclusive),
            ("hits_configured", hits),
            ("conflicts_configured", conflicts),
            ("hits_300s", s.hits_300s),
            ("hits_600s", s.hits_600s),
            ("conflicts_300s", s.conflicts_300s),
            ("conflicts_600s", s.conflicts_600s),
            ("overlaps", s.overlaps),
            ("capacity_resets", s.capacity_resets),
        ]))
    }
}

/// Portable preferences, independent of any reader or authorization.
#[pyclass(frozen)]
struct InventoryPolicy(pgdatalake_core::InventoryPolicy);

#[pymethods]
impl InventoryPolicy {
    #[new]
    #[pyo3(signature = (*, enabled=None, ttl_ms=None, max_bytes=None))]
    fn new(enabled: Option<bool>, ttl_ms: Option<u64>, max_bytes: Option<u64>) -> Self {
        Self(pgdatalake_core::InventoryPolicy::default().with_overrides(enabled, ttl_ms, max_bytes))
    }

    #[pyo3(signature = (*, enabled=None, ttl_ms=None, max_bytes=None))]
    fn with_overrides(
        &self,
        enabled: Option<bool>,
        ttl_ms: Option<u64>,
        max_bytes: Option<u64>,
    ) -> Self {
        Self(self.0.with_overrides(enabled, ttl_ms, max_bytes))
    }

    #[getter]
    fn enabled(&self) -> bool {
        self.0.enabled
    }

    #[getter]
    fn ttl_ms(&self) -> u64 {
        self.0.ttl_ms
    }

    #[getter]
    fn max_bytes(&self) -> u64 {
        self.0.max_bytes
    }
}

/// Host-owned inventory. Omitted options inherit the native policy.
#[pyclass(frozen)]
struct InventoryCache(
    pgdatalake_core::InventoryCache,
    pgdatalake_core::InventoryPolicy,
);

#[pymethods]
impl InventoryCache {
    #[new]
    #[pyo3(signature = (*, defaults=None, enabled=None, ttl_ms=None, max_bytes=None, ceiling=None))]
    fn new(
        defaults: Option<&InventoryPolicy>,
        enabled: Option<bool>,
        ttl_ms: Option<u64>,
        max_bytes: Option<u64>,
        ceiling: Option<&InventoryPolicy>,
    ) -> Self {
        let mut policy = defaults
            .map_or_default(|p| p.0)
            .with_overrides(enabled, ttl_ms, max_bytes);
        if let Some(limit) = ceiling {
            policy = policy.constrained_by(limit.0);
        }
        Self(
            pgdatalake_core::InventoryCache::from_policy(
                policy,
                pgdatalake_core::ValidationProbe::default(),
            ),
            policy,
        )
    }

    #[getter]
    fn policy(&self) -> InventoryPolicy {
        InventoryPolicy(self.1)
    }

    #[getter]
    fn enabled(&self) -> bool {
        self.0.enabled()
    }

    #[getter]
    fn hits(&self) -> u64 {
        self.0.stats().hits
    }

    #[getter]
    fn fills(&self) -> u64 {
        self.0.stats().fills
    }
}

/// Process-local capacity shared across recorded scans.
#[pyclass(frozen)]
struct ReaderAdmission(CoreAdmission);

#[pymethods]
impl ReaderAdmission {
    #[new]
    #[pyo3(signature=(max_streams,max_batches,max_bytes,*,max_range_requests=None,max_range_bytes=None))]
    fn new(
        max_streams: usize,
        max_batches: usize,
        max_bytes: usize,
        max_range_requests: Option<&Bound<'_, PyAny>>,
        max_range_bytes: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let owner = CoreAdmission::new(max_streams, max_batches, max_bytes);
        let invalid = || {
            PyValueError::new_err(
                "provide valid positive max_range_requests and max_range_bytes together",
            )
        };
        let number = |value: &Bound<'_, PyAny>| {
            if value.is_instance_of::<PyBool>() {
                return Err(invalid());
            }
            value.extract::<usize>().map_err(|_| invalid())
        };
        match (max_range_requests, max_range_bytes) {
            (None, None) => Ok(Self(owner)),
            (Some(slots), Some(bytes)) => {
                let ranges =
                    RangeAdmission::new(number(slots)?, number(bytes)?).ok_or_else(invalid)?;
                Ok(Self(owner.with_range_admission(&ranges)))
            }
            _ => Err(invalid()),
        }
    }

    #[getter]
    fn range_requests_admitted(&self) -> Option<u64> {
        self.0.range_admission().map(|owner| owner.stats().admitted)
    }

    #[getter]
    fn peak_range_requests(&self) -> Option<usize> {
        self.0
            .range_admission()
            .map(|owner| owner.stats().peak_requests)
    }

    #[getter]
    fn peak_range_bytes(&self) -> Option<usize> {
        self.0
            .range_admission()
            .map(|owner| owner.stats().peak_bytes)
    }

    #[getter]
    fn active_streams(&self) -> usize {
        self.0.active_streams()
    }

    #[getter]
    fn retained_batches(&self) -> usize {
        self.0.retained_batches()
    }

    #[getter]
    fn retained_bytes(&self) -> usize {
        self.0.retained_bytes()
    }
}

/// Cooperative cancellation for a single attempt. Create a fresh token to retry.
#[pyclass(frozen, name = "ReadCancellation")]
struct Cancellation(ReadCancellation);

#[pymethods]
impl Cancellation {
    #[new]
    fn new() -> Self {
        Self(ReadCancellation::default())
    }

    fn cancel(&self) {
        self.0.cancel();
    }
}

type Controls<'py> = (
    Option<PyRef<'py, ReaderAdmission>>,
    Option<PyRef<'py, Cancellation>>,
    Option<PyRef<'py, InventoryCache>>,
    Option<Py<late::LateFilters>>,
);

#[pyclass(frozen)]
struct Worker {
    admission: Option<CoreAdmission>,
    cancellation: ReadCancellation,
    reader_cache: Option<pgdatalake_core::ReaderCache>,
    inventory_cache: Option<pgdatalake_core::InventoryCache>,
    late_filters: Option<Py<late::LateFilters>>,
    host: Host,
    request: RunRequest,
    record: RunRecord,
    authorize: Py<PyAny>,
    on_batch: Py<PyAny>,
}

impl Worker {
    fn assignment(&self) -> RecordedRun<'_> {
        RecordedRun {
            request: &self.request,
            record: &self.record,
            run_id: &self.host.run_id,
            alias: &self.host.alias,
        }
    }

    fn options(&self) -> RunReadOptions {
        let mut options = RunReadLimits {
            max_outstanding_batches: self.host.max_batches,
            max_retained_bytes: self.host.max_bytes,
            cancellation: self.cancellation.clone(),
        }
        .with_integer_pruning(
            self.host
                .integer_pruning
                .iter()
                .map(PruningTerm::predicate)
                .collect(),
        )
        .with_read_preferences(self.host.read_preferences.preferences());
        if let Some(owner) = &self.admission {
            options = options.with_admission(owner);
        }
        match &self.host.validator_limits {
            Some(policy) => options.require_data_validators(policy.limits()),
            None => options,
        }
    }

    fn grant(&self, error: &RefCell<Option<PyErr>>) -> Result<RunAccess, VisibleReadError> {
        match Python::attach(|py| {
            let result = self.authorize.call0(py)?;
            if result.bind(py).is_instance_of::<PyBool>() {
                return Err(PyTypeError::new_err("expected a grant generation or None"));
            }
            result.extract::<Option<i64>>(py)
        }) {
            Ok(Some(generation)) => Ok(RunAccess::Direct { generation }),
            Ok(None) => Err(VisibleReadError::PermissionDenied(
                "host denied direct access".into(),
            )),
            Err(e) => {
                error.replace(Some(e));
                Err(VisibleReadError::PermissionDenied(
                    "host grant check failed".into(),
                ))
            }
        }
    }

    /// The late filters of this scan, checked before any grant or I/O.
    fn claim_late(&self) -> PyResult<Option<late::LateScan<'_>>> {
        let Some(filters) = &self.late_filters else {
            return Ok(None);
        };
        let input = (self.record.inputs())
            .get(&self.host.alias)
            .ok_or_else(|| PyValueError::new_err("unassigned input alias"))?;
        filters.get().claim(&input.field_ids).map(Some)
    }

    fn deliver(
        &self,
        opened: Result<RunStream<'_>, VisibleReadError>,
        late: Option<&late::LateScan<'_>>,
        callback_error: &RefCell<Option<PyErr>>,
    ) -> PyResult<Option<String>> {
        let map_error = |e| callback_error.take().unwrap_or_else(|| scan_error(&e));
        let mut stream = opened.map_err(&map_error)?;
        loop {
            if let Some(late) = late {
                late.tell(&mut stream)?;
            }
            let Some(batch) = stream.next_batch().map_err(&map_error)? else {
                break;
            };
            Python::attach(|py| {
                let output = batch.record_batch().to_pyarrow(py)?;
                if batch.record_batch().num_columns() == 0 {
                    let lease = Py::new(py, CountBatchLease { batch: Some(batch) })?;
                    py.import("weakref")?
                        .call_method1("finalize", (&output, lease))?;
                }
                let consume = || self.on_batch.call1(py, (output,));
                match late {
                    Some(late) => late.during_batch(consume),
                    None => consume(),
                }
            })?;
        }
        if !self.host.observe {
            return Ok(None);
        }
        let observation = stream
            .completed_observation()
            .ok_or_else(|| PyRuntimeError::new_err("missing authorized EOF observation"))?;
        serde_json::to_string(&observation)
            .map(Some)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

#[pymethods]
impl Worker {
    #[new]
    #[pyo3(signature = (config, request, record, authorize, on_batch, reader_cache=None, controls=None))]
    fn new(
        config: &str,
        request: &[u8],
        record: &[u8],
        authorize: Py<PyAny>,
        on_batch: Py<PyAny>,
        reader_cache: Option<&ReaderCache>,
        controls: Option<Controls<'_>>,
    ) -> PyResult<Self> {
        let (admission, cancellation, inventory_cache, late_filters) = controls.unwrap_or_default();
        Ok(Self {
            admission: admission.map(|owner| owner.0.clone()),
            cancellation: cancellation.map_or_default(|token| token.0.clone()),
            inventory_cache: inventory_cache.map(|owner| owner.0.clone()),
            late_filters,
            reader_cache: reader_cache.map(|cache| cache.0.clone()),
            host: serde_json::from_str(config).map_err(|e| PyValueError::new_err(e.to_string()))?,
            request: RunRequest::decode(request)
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
            record: RunRecord::decode(record).map_err(|e| PyValueError::new_err(e.to_string()))?,
            authorize,
            on_batch,
        })
    }

    fn scan_local(
        &self,
        py: Python<'_>,
        directory: PathBuf,
        metadata_uri: &str,
        metadata_sha256: &str,
    ) -> PyResult<Option<String>> {
        let late = self.claim_late()?;
        py.detach(|| {
            let errors = RefCell::new(None);
            let opened = LocalRunBinding::open_with_table(
                &self.host.enrollment(),
                self.assignment(),
                metadata_uri,
                metadata_sha256,
                self.options(),
                || self.grant(&errors),
                || {
                    let directory = File::open(directory).map_err(|error| {
                        errors.replace(Some(error.into()));
                        VisibleReadError::Unavailable("host directory open failed".into())
                    })?;
                    LocalPublishedTable::new(directory, self.host.published_root.clone())
                },
            );
            self.deliver(opened, late.as_ref(), &errors)
        })
    }

    fn scan_s3(
        &self,
        py: Python<'_>,
        endpoint: &str,
        region: String,
        credentials: (String, String),
        resolve: Py<PyAny>,
        evidence: Option<(&[u8], &[u8])>,
    ) -> PyResult<Option<String>> {
        let late = self.claim_late()?;
        py.detach(|| {
            let table = self.host.s3_table(endpoint, region)?;
            let errors = RefCell::new(None);
            let mut options = self.options();
            if let Some((digest, bytes)) = evidence {
                let proof = self.host.recover(digest, bytes)?;
                options = options.with_data_validators(proof);
            }
            let (access_key_id, secret_access_key) = credentials;
            if let Some(cache) = &self.inventory_cache {
                options = options.with_inventory_cache(cache);
            }
            if let Some(cache) = &self.reader_cache {
                options = options.with_reader_cache(cache);
            }
            let opened = table.open(
                &self.host.enrollment(),
                self.assignment(),
                StorageCredentials {
                    access_key_id,
                    secret_access_key,
                },
                options,
                || self.grant(&errors),
                || {
                    Python::attach(|py| resolve.into_bound(py).call0()?.extract::<String>())
                        .map_err(|e| {
                            errors.replace(Some(e));
                            VisibleReadError::Unavailable("catalog lookup failed".into())
                        })
                },
            );
            self.deliver(opened, late.as_ref(), &errors)
        })
    }
}

#[pyfunction]
#[pyo3(signature = (config, request, endpoint, region, candidate=None))]
fn check_glue_selection(
    config: &str,
    request: &[u8],
    endpoint: &str,
    region: String,
    candidate: Option<(&[u8], &[u8], &[u8])>,
) -> PyResult<()> {
    let host: Host = serde_json::from_str(config)
        .map_err(|_| PyValueError::new_err("invalid Glue enrollment"))?;
    let table = host.s3_table(endpoint, region)?;
    let request = RunRequest::decode(request).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let Some((record, digest, sidecar)) = candidate else {
        return table
            .check_single_request(&host.enrollment(), &request, &host.alias)
            .map_err(|e| scan_error(&e));
    };
    let run = RecordedRun {
        request: &request,
        record: &RunRecord::decode(record).map_err(|e| PyValueError::new_err(e.to_string()))?,
        run_id: &host.run_id,
        alias: &host.alias,
    };
    table
        .check_single_candidate(&host.enrollment(), run, &host.recover(digest, sidecar)?)
        .map_err(|e| scan_error(&e))
}

#[pyfunction]
fn read_capabilities() -> String {
    ReadProfileV1::capabilities().to_string()
}

#[pyfunction]
fn read_preference_preview(settings: &str) -> PyResult<String> {
    let intent: ReadProfileV1 =
        serde_json::from_str(settings).map_err(|e| PyValueError::new_err(e.to_string()))?;
    serde_json::to_string(&intent.resolved(true))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

#[pymodule(name = "_native")]
fn native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(read_capabilities, module)?)?;
    module.add_function(wrap_pyfunction!(read_preference_preview, module)?)?;
    module.add_function(wrap_pyfunction!(check_glue_selection, module)?)?;
    module.add_function(wrap_pyfunction!(validator_wire_limit, module)?)?;
    module.add_class::<release::ReleasePin>()?;
    module.add_class::<ReaderAdmission>()?;
    module.add_class::<Cancellation>()?;
    module.add_class::<late::LateFilters>()?;
    module.add_class::<ReaderCache>()?;
    module.add_class::<ValidationGrant>()?;
    module.add_class::<InventoryPolicy>()?;
    module.add_class::<InventoryCache>()?;
    module.add_class::<Worker>()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_inherits_reader_window_and_batch_defaults() {
        use pgdatalake_core::published_reader::{
            DecodeBatchRows, ReadPreferences, ReadWindowGrowth,
        };
        let mut wire = serde_json::json!({
            "installation": "installation", "authority": "publisher",
            "profile": "local", "binding_id": "orders", "generation": 7,
            "table_uuid": "ed26c8ba-5767-494e-aac6-d06a615d65b6",
            "reference": "snapshot", "run_id": "run", "alias": "orders",
            "published_root": "file:///published/orders",
            "max_batches": 16, "max_bytes": 65536
        });
        let host: Host = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            host.read_preferences
                .preferences()
                .resolve(true)
                .window_growth,
            ReadWindowGrowth::default()
        );
        assert_eq!(
            host.read_preferences
                .preferences()
                .resolve(true)
                .window_growth,
            ReadWindowGrowth::Budgeted
        );
        assert_eq!(
            host.read_preferences
                .preferences()
                .resolve(true)
                .decode_batch_rows,
            DecodeBatchRows::default()
        );
        assert_eq!(
            host.read_preferences.preferences(),
            ReadPreferences::default()
        );
        wire["read_preferences"] = serde_json::json!({"version":1,"window_growth":"bulk","parallel_small_ranges":true,"group_gap_bytes":0,"range_prefetch_concurrency":3,"whole_group_threshold_bps":9525,"coalescing":false,"decode_batch_rows":4096});
        for (name, policy) in [
            ("off", ReadWindowGrowth::Off),
            ("on", ReadWindowGrowth::On),
            ("auto", ReadWindowGrowth::Auto),
            ("budgeted", ReadWindowGrowth::Budgeted),
            ("bulk", ReadWindowGrowth::Bulk),
        ] {
            wire["read_preferences"]["window_growth"] = serde_json::json!(name);
            let host: Host = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(
                host.read_preferences
                    .preferences()
                    .resolve(true)
                    .window_growth,
                policy
            );
            let p = host.read_preferences.preferences();
            assert_eq!(p.parallel_small_ranges, Some(true));
            assert_eq!(p.group_gap_bytes, Some(0));
            assert_eq!(p.range_prefetch_concurrency, Some(3));
            assert_eq!(p.whole_group_threshold_bps, Some(9525));
            assert_eq!(p.coalescing, Some(false));
            assert_eq!(p.decode_batch_rows, DecodeBatchRows::new(4096));
        }
        for (field, value) in [
            ("read_window_growth", serde_json::json!("off")),
            ("decode_batch_rows", serde_json::json!(2048)),
        ] {
            let mut old = wire.clone();
            old[field] = value;
            assert!(serde_json::from_value::<Host>(old).is_err());
        }
        wire["read_preferences"]["window_growth"] = serde_json::json!(null);
        assert!(serde_json::from_value::<Host>(wire).is_err());
    }

    #[test]
    fn accepts_only_unambiguous_bounded_integer_terms() {
        let accepts = |wire: &str| serde_json::from_str::<PruningTerm>(wire).is_ok();
        assert!(accepts(r#"{"field_id":7,"values":[30,10,30]}"#));
        assert!(accepts(r#"{"field_id":7,"op":"gt","value":20}"#));
        for bad in [
            r#"{"field_id":7,"values":[]}"#,
            r#"{"field_id":7,"values":[null]}"#,
            r#"{"field_id":7,"values":[true]}"#,
            r#"{"field_id":7,"values":[9223372036854775808]}"#,
            r#"{"field_id":7,"op":"eq","value":20,"values":[10]}"#,
            r#"{"field_id":7,"op":"not_in","values":[10]}"#,
        ] {
            assert!(!accepts(bad), "{bad}");
        }
        let oversized = serde_json::json!({"field_id": 7, "values": vec![1; 65]});
        assert!(!accepts(&oversized.to_string()));
    }
}
