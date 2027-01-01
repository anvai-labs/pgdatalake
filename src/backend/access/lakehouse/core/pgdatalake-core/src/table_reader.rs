//! The tables of one catalog as a read finds them: the configuration, the
//! load-table answer, the metadata at its pointer, and the plan of a scan
//! (specs/lakehouse/03-catalog.md §2, 23-reader-reuse.md §4).
//!
//! [`TableReader`] knows the order in which a walk looks for each of them:
//! the statement, the planning cycle, the answers the backend kept, the
//! catalog. It also knows when what it found must be dropped and asked for
//! once more. It names no host module. The host's `CatalogClient`
//! (`session.rs`) adds the writes, and a planning cycle's batch
//! (`catalog_batch.rs`) hands its answers over through [`PendingLookup`].

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use crate::catalog::metadata::SnapshotSelector;
use crate::catalog::rest::{RestCatalog, RestError, TokenProvider};
use crate::catalog::types::{CatalogConfig, LoadTableResult};
use crate::reuse::authority::ReadAuthority;
use crate::reuse::scope::TableObservation;
use crate::reuse::{config_cache, scope, table_answers};
use crate::scan::{ScanPlan, ScanPredicate};
use crate::storage::{S3ClientOptions, S3Options, StorageError};

/// The options a session's reads use. They need the catalog's answer, which
/// the storage module that owns [`S3ClientOptions`] does not know.
trait MergeCatalogConfig {
    fn merged(&self, catalog_cfg: &CatalogConfig) -> S3Options;
}

impl MergeCatalogConfig for S3ClientOptions {
    fn merged(&self, catalog_cfg: &CatalogConfig) -> S3Options {
        S3Options::from_lookup(self, |key| catalog_cfg.value(key))
    }
}

/// Reads the tables of one catalog and warehouse with one bearer token and
/// one set of storage options.
pub(crate) struct TableReader {
    rest: RestCatalog,
    warehouse: String,
    s3_client: S3ClientOptions,
    /// Binds this client to one catalog and bearer token, so a statement can
    /// tell which scans may share. `None` for a token provider, whose token
    /// is not known here: such a client shares nothing.
    statement_key: Option<[u8; 32]>,
}

/// One table's load-table answer, with the storage options its catalog
/// configuration merged, and where it came from.
pub(crate) struct LoadedTable {
    pub(crate) answer: LoadTableResult,
    pub(crate) s3: S3Options,
    /// Just before the request that gave it was sent.
    at: Instant,
    /// Whether the backend had kept it.
    kept: bool,
}

impl LoadedTable {
    /// The source for the statement that made this load itself.
    fn source(&self) -> scope::PointerSource {
        if self.kept {
            scope::PointerSource::Kept(self.at)
        } else {
            scope::PointerSource::Asked
        }
    }

    /// The source for the statement whose planning made this load.
    fn planned_source(&self) -> scope::PointerSource {
        if self.kept {
            scope::PointerSource::Kept(self.at)
        } else {
            scope::PointerSource::Planned(self.at)
        }
    }
}

/// What [`TableReader::plan_statistics`] ends with.
pub(crate) enum StatisticsWalk<K> {
    /// What the caller already held for the pointer.
    Known(K),
    Planned(Box<PlannedWalk>),
}

/// A table planned for its statistics, and the pointer it was read at.
pub(crate) struct PlannedWalk {
    pub(crate) pointer: String,
    pub(crate) observation: Arc<TableObservation>,
    pub(crate) plan: ScanPlan,
}

/// One table a batch is about to look up (spec 23 §4, "Concurrent table
/// lookups"): what it is asked under, noted before the request is sent.
pub(crate) struct PendingLookup {
    key: [u8; 32],
    config: Arc<CatalogConfig>,
    s3: S3Options,
    /// Whether this lookup asked for the configuration itself, as the first
    /// walk through a catalog would.
    fresh_config: bool,
    asked: table_answers::Asked,
}

impl PendingLookup {
    /// Keep the catalog's answer, a refusal included, for the walk of this
    /// planning cycle that reaches the table.
    pub(crate) fn keep(&self, answer: Result<LoadTableResult, RestError>) {
        if answer.is_err() {
            // whether or not a walk reaches the table (spec 23 §6)
            crate::reuse::metadata_age::end_all();
        }
        scope::remember_batched_load(
            self.key,
            scope::BatchedLoad {
                answer,
                config: self.config.clone(),
                s3: self.s3.clone(),
                fresh_config: self.fresh_config,
                asked: self.asked,
            },
        );
    }
}

impl TableReader {
    pub(crate) fn new(
        endpoint: &str,
        warehouse: &str,
        token: &str,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, StorageError> {
        #[cfg(test)]
        crate::test_fault::trip("catalog client");
        // One catalog endpoint, warehouse and token. The config response and
        // the table routes are the warehouse's: nothing is shared across
        // warehouses.
        let statement_key = Some(scope::fingerprint(&["catalog", endpoint, warehouse, token]));
        // A statement's second scan through the same warehouse of this
        // catalog takes the client the first one made: same route prefix,
        // same HTTP pool.
        let rest = if let Some(rest) = statement_key.and_then(|key| scope::catalog(&key)) {
            rest
        } else {
            // a bearer token, or the signing credential a caller sent in
            // its place
            let rest = crate::catalog::credential::authorizer(token)
                .and_then(|auth| RestCatalog::with_authorizer(endpoint, auth))
                .map_err(|e| StorageError::Config(e.to_string()))?;
            // the route a configuration this backend kept names is the one
            // the response would
            match statement_key.and_then(|key| config_cache::prefix(&key)) {
                Some(prefix) => rest.with_prefix(&prefix),
                None => rest,
            }
        };
        Ok(Self {
            rest,
            warehouse: warehouse.to_string(),
            s3_client: s3_client.clone(),
            statement_key,
        })
    }

    pub(crate) fn with_provider(
        endpoint: &str,
        warehouse: &str,
        tokens: Box<dyn TokenProvider>,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            rest: RestCatalog::new(endpoint, tokens)
                .map_err(|e| StorageError::Config(e.to_string()))?,
            warehouse: warehouse.to_string(),
            s3_client: s3_client.clone(),
            statement_key: None,
        })
    }

    /// config -> loadTable -> metadata -> plan. Returns the plan plus the
    /// effective storage options (needed later to open task files).
    pub(crate) fn scan_table(
        &self,
        namespace: &[&str],
        table: &str,
        predicate: Option<&ScanPredicate>,
        selector: Option<&SnapshotSelector>,
    ) -> Result<(ScanPlan, S3Options, crate::catalog::metadata::Schema), StorageError> {
        let (plan, s3, schema, _authority) =
            self.scan_table_observed(namespace, table, predicate, selector)?;
        Ok((plan, s3, schema))
    }

    /// `scan_table`, and the storage authority the scan's files open under.
    /// Inside a statement's scope (spec 23 §4) the second scan of a table
    /// plans from the observation the first one left there.
    fn scan_table_observed(
        &self,
        namespace: &[&str],
        table: &str,
        predicate: Option<&ScanPredicate>,
        selector: Option<&SnapshotSelector>,
    ) -> Result<
        (
            ScanPlan,
            S3Options,
            crate::catalog::metadata::Schema,
            ReadAuthority,
        ),
        StorageError,
    > {
        // Outside the executor this scope ends with the call.
        let _scope = scope::implicit();
        let (observation, plan) = self.observe_and_plan(
            namespace,
            table,
            names_snapshot(selector),
            &[],
            |observation| observation.plan(selector, predicate),
        )?;
        let schema = observation.schema()?;
        Ok((
            plan,
            observation.s3().clone(),
            schema,
            observation.authority().clone(),
        ))
    }

    /// Observe the table and `plan` a scan of it: where every scan begins.
    ///
    /// A plan from an answer the backend had kept can fail where one from
    /// the catalog's answer would not: another engine has expired the
    /// manifests it names, or committed the snapshot or the column the scan
    /// asks for. Then, and when the observed schema has no column of one of
    /// the names in `columns`, the kept answer is dropped and the table is
    /// loaded and planned once more. So is a table that cannot be planned at
    /// the pointer the planning cycle was given: it may have been replaced
    /// since, and the stored `metadata.json` need not show it (spec 23 §6).
    /// A plan from an answer to the statement's own request is final.
    ///
    /// When an earlier scan of the statement already took the observation,
    /// only a scan of a snapshot named by its id (`pinned`,
    /// [`names_snapshot`]) is planned again, and the statement's observation
    /// stays. Any other scan, one of a tag or a time included, would read another snapshot than the earlier one did,
    /// so its error stands; the answer is dropped all the same, and the
    /// statement succeeds when it is run again.
    pub(crate) fn observe_and_plan<P>(
        &self,
        namespace: &[&str],
        table: &str,
        pinned: bool,
        columns: &[String],
        plan: impl Fn(&TableObservation) -> Result<P, StorageError>,
    ) -> Result<(Arc<TableObservation>, P), StorageError> {
        let key = self.observation_key(namespace, table);
        let shared = key
            .as_ref()
            .is_some_and(|key| scope::observation(key).is_some() || scope::answer(key).is_some());
        let observation = self.observe(namespace, table)?;
        let first = plan(&observation);
        let outdated = match &first {
            Ok(_) => observation.kept() && !observation.has_columns(columns),
            // the host cancelled the read: nothing about the answer
            Err(StorageError::ReadInterrupted) => false,
            Err(_) => !observation.asked(),
        };
        if !outdated {
            return first.map(|plan| (observation, plan));
        }
        if let Some(key) = key.as_ref() {
            table_answers::forget(key);
        }
        if shared && !pinned {
            return first.map(|plan| (observation, plan));
        }
        let keep = key.filter(|_| !shared);
        let (_, observation) = self.load_observed(namespace, table, keep)?;
        let plan = plan(&observation)?;
        Ok((observation, plan))
    }

    /// The table's load-table answer with the storage options its config
    /// merged: the load-table request every walk pays, and the configuration
    /// request of a walk that finds none where it looks.
    fn load(&self, namespace: &[&str], table: &str) -> Result<LoadedTable, StorageError> {
        // The backend's answer for this table, while it is young enough and
        // no write of this instance has moved the epoch since (spec 23 §4,
        // "Table answers across statements"): no request at all.
        let observed = self.observation_key(namespace, table);
        if let Some((pointer, s3, at)) = observed.as_ref().and_then(table_answers::answer) {
            return Ok(LoadedTable {
                answer: table_answers::as_load(pointer),
                s3,
                at,
                kept: true,
            });
        }
        let (config, asked) = self.lent_config()?;
        let noted = self.asking();
        match self.rest.load_table(namespace, table) {
            Ok(lt) => {
                let s3 = self.s3_client.merged(&config);
                if let Some(observed) = observed {
                    if let Some(identity) = self.table_identity(namespace, table) {
                        table_answers::remember(observed, identity, &lt, &config, &s3, noted);
                    }
                }
                Ok(LoadedTable {
                    answer: lt,
                    s3,
                    at: noted.at(),
                    kept: false,
                })
            }
            Err(error) => {
                if let Some(observed) = observed.as_ref() {
                    table_answers::forget(observed);
                }
                self.after_failed_load(namespace, table, &error, asked)
            }
        }
    }

    /// `load`, and the metadata at its pointer read as `observe_loaded`
    /// reads it, keeping the observation under `keep`. An answer the backend
    /// kept whose pointer cannot be read any more (expired metadata, a
    /// dropped table) is dropped, and the table is loaded again at once.
    fn load_observed(
        &self,
        namespace: &[&str],
        table: &str,
        keep: Option<[u8; 32]>,
    ) -> Result<(LoadedTable, Arc<TableObservation>), StorageError> {
        let loaded = self.load(namespace, table)?;
        let error = match Self::observe_loaded(
            &loaded.answer.metadata_location,
            &loaded.s3,
            keep,
            loaded.source(),
        ) {
            Ok(observation) => return Ok((loaded, observation)),
            Err(error) => error,
        };
        // a pointer that cannot be read is never kept; one that was kept is
        // asked for again, one the catalog just gave is not
        if let Some(observed) = self.observation_key(namespace, table) {
            table_answers::forget(&observed);
        }
        if !loaded.kept {
            return Err(error);
        }
        let loaded = self.load(namespace, table)?;
        let observation = Self::observe_loaded(
            &loaded.answer.metadata_location,
            &loaded.s3,
            keep,
            loaded.source(),
        )?;
        Ok((loaded, observation))
    }

    /// What a walk does when the catalog refused or did not know its table:
    /// `asked` says whether the configuration it loaded under was asked for in
    /// this walk, or, for an answer a batch received (`crate::catalog_batch`),
    /// in this planning cycle. Then the answer is the catalog's own; otherwise
    /// a 404 may be a route the catalog moved, and the walk asks again.
    pub(crate) fn after_failed_load(
        &self,
        namespace: &[&str],
        table: &str,
        error: &RestError,
        asked: bool,
    ) -> Result<LoadedTable, StorageError> {
        let key = self.statement_key;
        // a refused or missing table: whatever this backend learned of the
        // catalog is not trusted by the next statement, and no check of
        // stored metadata counts any more (spec 23 §6)
        Self::forget(key);
        crate::reuse::metadata_age::end_all();
        // The config was lent or kept, not asked for now, and the catalog
        // does not know the route: it may have moved the route since. Ask
        // once more and load again; a second answer is the catalog's. A
        // refusal, a timeout or a failing catalog is not retried: asking
        // again would only double the wait.
        let moved = !asked && matches!(error, RestError::NotFound(_));
        if !moved {
            return Err(StorageError::Config(error.to_string()));
        }
        let Ok(config) = self.fetch_and_keep(key) else {
            return Err(StorageError::Config(error.to_string()));
        };
        self.share(key, &config);
        let at = Instant::now();
        match self.rest.load_table(namespace, table) {
            Ok(answer) => Ok(LoadedTable {
                answer,
                s3: self.s3_client.merged(&config),
                at,
                kept: false,
            }),
            Err(error) => {
                Self::forget(key);
                Err(StorageError::Config(error.to_string()))
            }
        }
    }

    /// The catalog configuration a walk merges, and whether it was asked for
    /// now. The statement's scopes lend the config the first scan through
    /// this catalog fetched; else the backend's memory of it serves (spec 23
    /// §4); else it is fetched, and kept when it may be. Either way it is
    /// lent to the walks that follow.
    pub(crate) fn lent_config(&self) -> Result<(Arc<CatalogConfig>, bool), StorageError> {
        let key = self.statement_key;
        let (config, asked) = match key.and_then(|catalog| scope::config(&catalog)) {
            Some(config) => (config, false),
            None => match key.and_then(|catalog| config_cache::config(&catalog)) {
                Some(config) => (config, false),
                None => (self.fetch_and_keep(key)?, true),
            },
        };
        self.share(key, &config);
        Ok((config, asked))
    }

    /// This client's catalog, for a batch of table lookups
    /// (`crate::catalog_batch`).
    pub(crate) fn catalog(&self) -> &RestCatalog {
        &self.rest
    }

    /// This client's storage options merged over the catalog's `config`, as
    /// a walk merges them.
    pub(crate) fn merged_storage(&self, config: &CatalogConfig) -> S3Options {
        self.s3_client.merged(config)
    }

    /// The warehouse whose configuration and tables this reader asks for.
    pub(crate) fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// A write's own load-table request answered `pointer`. A kept answer
    /// that names another one serves no scan any more (spec 23 §4).
    pub(crate) fn saw_pointer(&self, namespace: &[&str], table: &str, pointer: &str) {
        if let Some(identity) = self.table_identity(namespace, table) {
            table_answers::seen(&identity, pointer);
        }
    }

    /// Lend the config, with this client, to the walks that follow in the
    /// statement or the planning cycle.
    fn share(&self, key: Option<[u8; 32]>, config: &Arc<CatalogConfig>) {
        if let Some(catalog) = key {
            scope::remember_config(catalog, config.clone(), self.rest.clone());
        }
    }

    fn forget(key: Option<[u8; 32]>) {
        if let Some(catalog) = key {
            config_cache::forget(&catalog);
        }
    }

    /// `GET /v1/config`, kept for the backend when it may be (spec 23 §4).
    fn fetch_and_keep(&self, key: Option<[u8; 32]>) -> Result<Arc<CatalogConfig>, StorageError> {
        let config = self
            .rest
            .fetch_config(Some(&self.warehouse))
            .map(Arc::new)
            .map_err(|e| StorageError::Config(e.to_string()))?;
        if let Some(catalog) = key {
            config_cache::remember(catalog, config.clone());
        }
        Ok(config)
    }

    /// The table as this statement observed it, from a load already made:
    /// metadata.json read at the load's metadata pointer, as `fetch_metadata`
    /// reads it.
    fn observe_loaded(
        metadata_location: &str,
        s3: &S3Options,
        key: Option<[u8; 32]>,
        source: scope::PointerSource,
    ) -> Result<Arc<TableObservation>, StorageError> {
        let (io, location, authority) = scope::storage_handle(metadata_location, s3)?;
        // metadata.json, the pointer's target (spec 23 §6): with the setting
        // off a GET on every read, as `fetch_metadata` reads it; with
        // `lakehouse.reuse_metadata = validate` the provider is asked, for
        // one byte, before bytes an earlier statement stored are served,
        // unless an earlier check of them still counts.
        let bytes = crate::reuse::validate::read_pointer_target(&io, &location)?;
        let md = crate::storage::parse_metadata(bytes)?;
        let observation =
            Arc::new(TableObservation::new(md, s3.clone(), authority).with_source(source));
        if let Some(key) = key {
            scope::remember_observation(key, metadata_location, Arc::clone(&observation));
        }
        Ok(observation)
    }

    /// The table as this statement observed it: from the scope when an
    /// earlier scan left it there, else from a walk that leaves it there. A
    /// statement that does not share reads the metadata again, at the pointer
    /// its earlier scan used.
    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
    ) -> Result<Arc<TableObservation>, StorageError> {
        let key = self.observation_key(namespace, table);
        if let Some(observation) = key.as_ref().and_then(scope::observation) {
            return Ok(observation);
        }
        if let Some(answer) = key.as_ref().and_then(scope::answer) {
            return Self::observe_loaded(&answer.pointer, &answer.s3, None, answer.source);
        }
        // The statement's first scan of the table: the load-table answer
        // its own planning cycle received, when the host handed it over
        // (spec 23 §4); the metadata is read here all the same. A pointer
        // that cannot be read any more is asked for afresh.
        if let Some(planned) = key.as_ref().and_then(scope::take_plan_load) {
            if let Ok(observation) =
                Self::observe_loaded(&planned.pointer, &planned.s3, key, planned.source)
            {
                return Ok(observation);
            }
            // No check of stored metadata counts any more (spec 23 §6), and
            // the backend's own copy may still name the same pointer.
            crate::reuse::metadata_age::end_all();
            if let Some(key) = key.as_ref().filter(|_| planned.source.is_kept()) {
                table_answers::forget(key);
            }
        }
        self.load_observed(namespace, table, key)
            .map(|(_, observation)| observation)
    }

    /// What a lookup notes before its load-table request, for the answer it
    /// may keep (spec 23 §4).
    pub(crate) fn asking(&self) -> table_answers::Asked {
        table_answers::asking(self.statement_key.as_ref())
    }

    /// The table under its catalog and token, without the storage
    /// credentials: the same for every set of credentials that reads it.
    /// None for a client that shares nothing (a token provider).
    fn table_identity(&self, namespace: &[&str], table: &str) -> Option<[u8; 32]> {
        self.statement_key.map(|catalog| {
            let mut hex = String::with_capacity(2 * catalog.len());
            for byte in catalog {
                let _ = write!(hex, "{byte:02x}");
            }
            scope::fingerprint(&[&hex, &namespace.join("\x1f"), table])
        })
    }

    /// The key an observation of `namespace.table` is kept under: one
    /// catalog and token, one set of storage credentials, and one table.
    /// None for a client that shares nothing (a token provider).
    pub(crate) fn observation_key(&self, namespace: &[&str], table: &str) -> Option<[u8; 32]> {
        let s3 = &self.s3_client;
        self.statement_key.map(|catalog| {
            let mut hex = String::with_capacity(2 * catalog.len());
            for byte in catalog {
                let _ = write!(hex, "{byte:02x}");
            }
            scope::fingerprint(&[
                &hex,
                s3.endpoint.as_deref().unwrap_or(""),
                s3.region.as_deref().unwrap_or(""),
                s3.access_key_id.as_deref().unwrap_or(""),
                s3.secret_access_key.as_deref().unwrap_or(""),
                &namespace.join("\x1f"),
                table,
            ])
        })
    }

    /// Plan the walk behind a table's planner statistics (module 06d), from
    /// the first answer there is: the one a batch received for this planning
    /// cycle, the one the backend kept, or the catalog's now. The statement
    /// that runs the plan may start from that answer.
    ///
    /// `known` says what the caller already holds for the answer's pointer
    /// and, where the answer names one, table UUID. If it holds something, no
    /// object is read. A kept answer that cannot be planned from is dropped,
    /// and the table is loaded and planned once more; one the catalog has
    /// just given is final.
    pub(crate) fn plan_statistics<K>(
        &self,
        namespace: &[&str],
        table: &str,
        selector: Option<&SnapshotSelector>,
        known: impl FnOnce(&str, Option<uuid::Uuid>) -> Option<K>,
    ) -> Result<StatisticsWalk<K>, StorageError> {
        // Outside the executor this scope ends with the call.
        let _scope = scope::implicit();
        // The planning cycle may hold this table's answer already: a batch
        // asked the catalog for all of the statement's tables at once
        // (`crate::catalog_batch`). Taken once, refusal or 404 included,
        // which the walk then treats as its own request's answer.
        let batched = self
            .observation_key(namespace, table)
            .and_then(|observed| scope::take_batched_load(&observed));
        let loaded = match batched {
            Some(batched) => match batched.answer {
                Ok(lt) => {
                    if let Some(observed) = self.observation_key(namespace, table) {
                        if let Some(identity) = self.table_identity(namespace, table) {
                            table_answers::remember(
                                observed,
                                identity,
                                &lt,
                                &batched.config,
                                &batched.s3,
                                batched.asked,
                            );
                        }
                    }
                    LoadedTable {
                        answer: lt,
                        s3: batched.s3,
                        at: batched.asked.at(),
                        kept: false,
                    }
                }
                // Another walk of this cycle has renewed the configuration
                // since the batch asked (it followed a moved route): this
                // walk loads under the new one, as it would have.
                Err(_)
                    if self
                        .statement_key
                        .and_then(|catalog| scope::config(&catalog))
                        .is_some_and(|now| now != batched.config) =>
                {
                    self.load(namespace, table)?
                }
                Err(error) => {
                    self.after_failed_load(namespace, table, &error, batched.fresh_config)?
                }
            },
            None => self.load(namespace, table)?,
        };
        // The statement that runs this plan may start from this answer: the
        // pointer and the storage options. It reads the metadata itself, so
        // the answer's copy of the metadata is not kept.
        if let Some(observed) = self.observation_key(namespace, table) {
            scope::remember_plan_load(
                observed,
                loaded.answer.metadata_location.clone(),
                loaded.s3.clone(),
                loaded.planned_source(),
            );
        }
        // A catalog that carries the metadata in its answer names the table
        // here; one that does not leaves the pointer to decide.
        let table_uuid = loaded.answer.metadata.as_ref().map(|m| m.table_uuid);
        if let Some(known) = known(&loaded.answer.metadata_location, table_uuid) {
            return Ok(StatisticsWalk::Known(known));
        }
        // A kept answer whose pointer cannot be read any more, or whose
        // metadata does not have the snapshot the selector names: drop it
        // and walk the table afresh. A pointer the catalog has just given
        // that cannot be read fails the walk, and is not kept either.
        let first = Self::observe_loaded(
            &loaded.answer.metadata_location,
            &loaded.s3,
            None,
            loaded.source(),
        )
        .and_then(|observation| {
            let plan = observation.plan(selector, None)?;
            Ok((observation, plan))
        });
        let (loaded, observation, plan) = match first {
            Ok((observation, plan)) => (loaded, observation, plan),
            Err(error) => {
                if let Some(observed) = self.observation_key(namespace, table) {
                    table_answers::forget(&observed);
                }
                if !loaded.kept {
                    return Err(error);
                }
                let (loaded, observation) = self.load_observed(namespace, table, None)?;
                if let Some(observed) = self.observation_key(namespace, table) {
                    scope::remember_plan_load(
                        observed,
                        loaded.answer.metadata_location.clone(),
                        loaded.s3.clone(),
                        loaded.planned_source(),
                    );
                }
                let plan = observation.plan(selector, None)?;
                (loaded, observation, plan)
            }
        };
        Ok(StatisticsWalk::Planned(Box::new(PlannedWalk {
            pointer: loaded.answer.metadata_location,
            observation,
            plan,
        })))
    }

    /// The scan of the plan this cycle makes will read `list`, the manifest
    /// list of a snapshot at `pointer`: note it with the table's answer.
    pub(crate) fn note_list(&self, namespace: &[&str], table: &str, pointer: &str, list: &str) {
        if let Some(observed) = self.observation_key(namespace, table) {
            scope::note_plan_list(&observed, pointer, list);
        }
    }

    /// Whether a batch of lookups would leave its answers anywhere now: a
    /// sharing planning cycle is open and no statement is running.
    pub(crate) fn batch_open() -> bool {
        scope::batch_open()
    }

    /// The key a batch would keep this table's answer under, or `None` when
    /// it must leave the table to its walk: a client that shares nothing, or
    /// a table the cycle or the backend already holds an answer for.
    pub(crate) fn batch_key(&self, namespace: &[&str], table: &str) -> Option<[u8; 32]> {
        self.observation_key(namespace, table).filter(|key| {
            !self.rest.is_scoped() && !scope::planned_or_batched(key) && !table_answers::holds(key)
        })
    }

    /// Prepare the lookup of the table under `key` ([`Self::batch_key`]). The
    /// first one through a catalog fetches its configuration and lends it to
    /// the next.
    pub(crate) fn pending_lookup(&self, key: [u8; 32]) -> Result<PendingLookup, StorageError> {
        let (config, fresh_config) = self.lent_config()?;
        Ok(PendingLookup {
            key,
            s3: self.merged_storage(&config),
            config,
            fresh_config,
            asked: self.asking(),
        })
    }
}

/// Planning a table a statement observed. The observation itself is what
/// the statement keeps (`reuse::scope`).
impl TableObservation {
    /// The manifest list of `snapshot`; empty when the metadata names none.
    pub(crate) fn manifest_list(&self, snapshot: i64) -> String {
        self.metadata()
            .snapshots
            .iter()
            .find(|s| s.snapshot_id == snapshot)
            .map_or_else(String::new, |s| s.manifest_list.clone())
    }

    /// Plan a scan of the observed table. A selector resolves inside the
    /// observation: it names a snapshot the same metadata version lists.
    pub(crate) fn plan(
        &self,
        selector: Option<&SnapshotSelector>,
        predicate: Option<&ScanPredicate>,
    ) -> Result<ScanPlan, StorageError> {
        crate::scan::plan_observed(
            self.metadata(),
            selector,
            Some(self.s3()),
            predicate,
            self.authority(),
        )
    }

    /// Only the current call may poll the host. Never leave its callback
    /// on the statement handle retained by the observation.
    pub(crate) fn plan_interruptible(
        &self,
        selector: Option<&SnapshotSelector>,
        predicate: Option<&ScanPredicate>,
        interrupt: Option<crate::storage::ReadInterruptProbe>,
    ) -> Result<ScanPlan, StorageError> {
        let ReadAuthority::Shared { handle, bucket } = self.authority() else {
            return self.plan(selector, predicate);
        };
        if interrupt.is_none() || !crate::reuse::validate::window::enabled() {
            return self.plan(selector, predicate);
        }
        let driver = ReadAuthority::Shared {
            handle: Arc::new(handle.as_ref().clone().with_read_interrupt(interrupt)),
            bucket: bucket.clone(),
        };
        crate::scan::plan_observed(
            self.metadata(),
            selector,
            Some(self.s3()),
            predicate,
            &driver,
        )
    }
}

/// Whether `selector` names one snapshot whatever metadata resolves it: by
/// its id. A timestamp, a tag or a branch names another one once the table
/// has moved.
pub(crate) fn names_snapshot(selector: Option<&SnapshotSelector>) -> bool {
    matches!(selector, Some(SnapshotSelector::Id { .. }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reuse::test_origin::{
        table_objects, Origin, DEFAULT_KEY, DEFAULT_WAREHOUSE, METADATA,
    };

    #[test]
    fn catalog_storage_options_only_take_the_winning_values() {
        let config: CatalogConfig = serde_json::from_str(r#"{
            "defaults":{"s3.region":"default","s3.endpoint":"initial","s3.path-style-access":"true","s3.access-key-id":"base"},
            "overrides":{"s3.endpoint":"changed","s3.path-style-access":"false","s3.access-key-id":"changed","s3.secret-access-key":"catalog"}
        }"#).unwrap();
        let client = S3ClientOptions::default();
        let mut flat = config.defaults.clone();
        flat.extend(config.overrides.clone());
        assert_eq!(client.merged(&config), S3Options::from_config(&flat));
        let client = S3ClientOptions {
            path_style: true,
            access_key_id: Some("client".into()),
            secret_access_key: Some("fixture".into()),
            ..client
        };
        let result = client.merged(&config);
        assert!(result.path_style);
        assert_eq!(result.endpoint.as_deref(), Some("changed"));
        assert_eq!(result.region.as_deref(), Some("default"));
        assert_eq!(result.access_key_id.as_deref(), Some("client"));
        assert_eq!(result.secret_access_key.as_deref(), Some("fixture"));
    }

    /// With no statement running, a statistics walk still has one scope from
    /// its first request to its plan: metadata and manifests are read
    /// through one handle, and the scope ends with the walk.
    #[test]
    fn a_statistics_walk_outside_a_statement_reads_through_one_handle() {
        scope::set_mode(scope::ReuseScope::Statement);
        let origin = Origin::start(table_objects(), METADATA);
        let reader = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret");
        let walk = reader
            .plan_statistics(&["analytics"], "events", None, |_, _| None::<()>)
            .unwrap();
        let StatisticsWalk::Planned(walk) = walk else {
            panic!("the caller held nothing")
        };
        assert_eq!(walk.pointer, METADATA);
        assert!(matches!(
            walk.observation.authority(),
            ReadAuthority::Shared { .. }
        ));
        // the walk lent its configuration to its own scope, and to no other
        let catalog = reader.statement_key.unwrap();
        assert!(scope::config(&catalog).is_none(), "the scope has ended");
    }

    /// Two principals never share an observation: each storage option that
    /// decides what may be read is part of its key, as are the table and its
    /// namespace.
    #[test]
    fn an_observation_is_kept_for_one_principal_and_one_table() {
        let key = |change: fn(&mut S3ClientOptions), namespace: &str, table: &str| {
            let mut s3 = S3ClientOptions {
                endpoint: Some("http://store".into()),
                region: Some("us-east-1".into()),
                access_key_id: Some("key".into()),
                secret_access_key: Some("secret".into()),
                path_style: true,
            };
            change(&mut s3);
            TableReader::new("http://catalog", "wh", "token", &s3)
                .unwrap()
                .observation_key(&[namespace], table)
                .unwrap()
        };
        let keys = std::collections::BTreeSet::from([
            key(|_| (), "ns", "t"),
            key(|s3| s3.endpoint = Some("http://other".into()), "ns", "t"),
            key(|s3| s3.region = Some("eu-west-1".into()), "ns", "t"),
            key(|s3| s3.access_key_id = Some("other".into()), "ns", "t"),
            key(|s3| s3.secret_access_key = Some("other".into()), "ns", "t"),
            key(|_| (), "other", "t"),
            key(|_| (), "ns", "other"),
        ]);
        assert_eq!(keys.len(), 7);
        assert!(keys.contains(&key(|_| (), "ns", "t")));
    }
}
