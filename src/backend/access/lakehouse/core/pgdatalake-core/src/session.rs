//! Catalog scan session: the one-call orchestrator the FFI/FDW face uses —
//! config -> loadTable -> metadata fetch -> `plan_scan` (specs/lakehouse/
//! 03-catalog.md, 06-execution.md). Slice 9.

//! Catalog scan session: the one-call orchestrator the FFI/FDW face uses
//! (specs/lakehouse/03-catalog.md §2, doc 06 §2). Slice 9.
//!
//! Holds one REST catalog handle + storage credentials for the warehouse's
//! object store; `scan_table()` walks config -> loadTable -> metadata fetch
//! -> `plan_scan`. Credentialed `OAuth2` providers plug in via `TokenProvider`
//! (slice 2); the FFI face (ffi.rs) wraps this with panic-free boundaries.

use crate::catalog::rest::{RestCatalog, StaticToken, TokenProvider};
use std::fmt::Write as _;
use std::sync::Arc;

use crate::catalog::commit::CommitCatalog as _;
use crate::catalog::publication::{REWRITE_KEY, REWRITE_LIST, REWRITE_OUTPUTS};
use crate::catalog::types::CatalogConfig;
use crate::reuse::authority::ReadAuthority;
use crate::reuse::{config_cache, scope, table_answers};
use crate::scan::{ScanPlan, ScanPredicate};
use crate::storage::S3Options;

// Keep the original import path for integration clients.
pub use crate::storage::S3ClientOptions;

/// The options a session's reads use. They need the catalog's answer, which
/// the storage module that owns [`S3ClientOptions`] does not know.
trait MergeCatalogConfig {
    fn merged(&self, catalog_cfg: &CatalogConfig) -> S3Options;
}

impl MergeCatalogConfig for S3ClientOptions {
    fn merged(&self, catalog_cfg: &CatalogConfig) -> S3Options {
        // catalog config first (defaults + overrides), client settings win
        let mut effective = catalog_cfg.defaults.clone();
        effective.extend(catalog_cfg.overrides.clone());
        let mut opts = S3Options::from_config(&effective);
        if let Some(ep) = &self.endpoint {
            opts.endpoint = Some(ep.clone());
        }
        if let Some(r) = &self.region {
            opts.region = Some(r.clone());
        }
        if let Some(k) = &self.access_key_id {
            opts.access_key_id = Some(k.clone());
        }
        if let Some(sec) = &self.secret_access_key {
            opts.secret_access_key = Some(sec.clone());
        }
        if self.path_style {
            opts.path_style = true;
        }
        opts
    }
}

/// Everything an append commit needs about the target table, resolved at
/// open time (doc 07 §2: requirements come from THIS base; conflict =>
/// retry re-pins).
pub struct TableWriteState {
    pub properties: std::collections::BTreeMap<String, String>,
    pub table_uuid: uuid::Uuid,
    pub base_snapshot_id: Option<i64>,
    pub last_sequence_number: Option<i64>,
    /// manifest-list key of the BASE snapshot (blocker #1: appends carry
    /// its live manifests forward)
    pub base_manifest_list: Option<String>,
    pub location: String,
    pub schema_id: Option<i64>,
    pub partition_spec_id: i32,
    pub s3: S3Options,
    pub field_ids: std::collections::BTreeMap<String, i64>,
    pub required_ids: std::collections::BTreeSet<i64>,
}

impl TableWriteState {
    fn refreshed_head(
        &self,
        md: &crate::catalog::metadata::TableMetadata,
    ) -> Result<Option<i64>, &'static str> {
        if md.table_uuid != self.table_uuid || md.location != self.location {
            return Err("write table identity changed");
        }
        md.write_head()
    }
}

pub struct CatalogClient {
    rest: RestCatalog,
    warehouse: String,
    s3_client: S3ClientOptions,
    /// Binds this client to one catalog and bearer token, so a statement can
    /// tell which scans may share. `None` for a token provider, whose token
    /// is not known here: such a client shares nothing.
    statement_key: Option<[u8; 32]>,
}

/// Commit knobs for [`CatalogClient::commit_append_marked`]: the bounded
/// re-plan budget and, for a legacy publish, the operation marker (spec 15
/// §4.3.1).
#[derive(Clone, Copy, Debug)]
pub struct MarkedCommit<'a> {
    pub retries: u32,
    pub marker: Option<&'a crate::catalog::publication::LegacyMarker>,
}

/// Only the dedicated maintenance path can request a replace summary.
#[derive(Clone, Copy)]
pub(crate) enum CommitIntent<'a> {
    Write(MarkedCommit<'a>),
    Replace {
        base: &'a crate::catalog::metadata::TableMetadata,
        operation: &'a str,
        input_bytes: i64,
        output_digest: &'a str,
    },
}

/// How a marked append ended (spec 15 §4.3.1). `AlreadyCommitted` and
/// `Overlap` are only produced when a marker was supplied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AppendOutcome {
    /// A new snapshot `snapshot_id` was committed; metadata at the location.
    Committed(String, i64),
    /// The base already carried this exact operation as `snapshot_id`; nothing
    /// was committed. Finalize against it.
    AlreadyCommitted(i64),
    /// The base carried some of this set's segments as `snapshot_id` under
    /// another operation; restart with a fresh selection.
    Overlap(i64),
}

impl CatalogClient {
    pub fn new(
        endpoint: &str,
        warehouse: &str,
        token: &str,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, crate::storage::StorageError> {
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
            let rest = RestCatalog::new(endpoint, Box::new(StaticToken(token.to_string())))
                .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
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

    pub fn with_provider(
        endpoint: &str,
        warehouse: &str,
        tokens: Box<dyn TokenProvider>,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, crate::storage::StorageError> {
        Ok(Self {
            rest: RestCatalog::new(endpoint, tokens)
                .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?,
            warehouse: warehouse.to_string(),
            s3_client: s3_client.clone(),
            statement_key: None,
        })
    }

    /// Open write state for a managed append (M2 slice 27b): config ->
    /// loadTable -> metadata.json, resolving the table's identity (uuid,
    /// base snapshot, location, partition spec) and the current schema's
    /// field-ids by column name (the manifest metric maps are keyed by
    /// field id, so the write schema must map onto the table's schema).
    pub fn write_table_open(
        &self,
        namespace: &[&str],
        table: &str,
        columns: &[(String, crate::catalog::metadata::IcebergType)],
    ) -> Result<TableWriteState, crate::storage::StorageError> {
        let cfg = self
            .rest
            .fetch_config(Some(&self.warehouse))
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        let lt = self
            .rest
            .load_table(namespace, table)
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        // A write's fresh answer that moved past a kept one (another engine
        // committed): no scan of this instance plans from the kept one again,
        // so a copy-on-write statement retried after its conflict reads the
        // write's base (spec 23 §4).
        if let Some(identity) = self.table_identity(namespace, table) {
            table_answers::seen(&identity, &lt.metadata_location);
        }
        let s3 = self.s3_client.merged(&cfg);
        let (io, key) = crate::scan::open_for(&lt.metadata_location, Some(&s3))?;
        let md = crate::storage::fetch_metadata(&io, &key)?;
        // writer capability gates (13-implementation-review blocker #2:
        // "Initially allow only write formats and unpartitioned schemas
        // the writer can actually emit")
        match md.format_version {
            crate::catalog::metadata::FormatVersion::V2 => {}
            crate::catalog::metadata::FormatVersion::V3 => {
                return Err(crate::storage::StorageError::Config(format!(
                    "write path: table {table} is format-version V3; this writer emits v2"
                )));
            }
        }
        if let Some(spec) = md
            .default_partition_spec_id
            .and_then(|id| md.partition_spec(id))
        {
            if !spec.fields.is_empty() {
                return Err(crate::storage::StorageError::Config(format!(
                    "write path: table {table} is partitioned; this writer emits unpartitioned tables only"
                )));
            }
        }
        let schema = md.current_schema().ok_or_else(|| {
            crate::storage::StorageError::Config(format!(
                "write path: table {table} has no current schema"
            ))
        })?;
        let mut field_ids = std::collections::BTreeMap::new();
        for (name, local) in columns {
            let field = schema
                .fields
                .iter()
                .find(|f| &f.name == name)
                .ok_or_else(|| {
                    crate::storage::StorageError::Config(format!(
                        "write path: column {name} is not in table {table}'s schema"
                    ))
                })?;
            // The data file carries the LOCAL type under the table's field
            // id. A different type in the table's current schema would make a
            // file Iceberg may refuse to read, so the two must be equal:
            // decimal precision and scale, the timestamp variants and fixed
            // lengths included (module 05b §7 item 8, both write faces).
            if field.r#type != *local {
                return Err(crate::storage::StorageError::Config(format!(
                    "write path: column {name} of table {table} has type {:?} in its current schema; the definition writes {:?}",
                    field.r#type, local
                )));
            }
            field_ids.insert(name.clone(), field.id);
        }
        let base_snapshot_id = md
            .write_head()
            .map_err(|e| crate::storage::StorageError::Config(e.into()))?;
        let base_manifest_list = md.current_snapshot().map(|snap| snap.manifest_list.clone());
        Ok(TableWriteState {
            properties: md.properties.clone(),
            table_uuid: md.table_uuid,
            base_snapshot_id,
            last_sequence_number: md.last_sequence_number,
            base_manifest_list,
            location: md.location.clone(),
            schema_id: Some(md.current_schema_id),
            partition_spec_id: md.default_partition_spec_id.unwrap_or(0),
            s3,
            field_ids,
            required_ids: schema
                .fields
                .iter()
                .filter(|f| f.required)
                .map(|f| f.id)
                .collect(),
        })
    }

    /// Build one staged append from a verified writer pin and create-only
    /// data files. The worker authorizes the returned bytes separately.
    pub fn prepare_staged_append(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        new_files: &[crate::snapshot_write::NewDataFile],
        identity: crate::catalog::publication::PublicationIdentity,
        manifest_budget: (u64, std::time::Duration),
    ) -> Result<crate::catalog::commit::PreparedPublication, crate::storage::StorageError> {
        use crate::catalog::commit::validate_staged_base;
        use crate::catalog::publication::{scoped_manifest_location, scoped_object_location};
        use crate::catalog::rest::RestError;
        use crate::snapshot_write::{write_table_snapshot, SnapshotParams};
        use crate::storage::{StorageError, StorageIo};

        let (max_bytes, timeout) = manifest_budget;
        if new_files.is_empty() || max_bytes == 0 || max_bytes == u64::MAX || timeout.is_zero() {
            return Err(StorageError::Config(
                "staged append requires files and a manifest budget".into(),
            ));
        }
        let mut file_paths = std::collections::HashSet::with_capacity(new_files.len());
        for file in new_files {
            if !scoped_object_location(&st.location, &file.file_path, "/data/")
                || !file_paths.insert(&file.file_path)
                || file.record_count <= 0
                || file.file_size_in_bytes <= 0
            {
                return Err(StorageError::Config(
                    "invalid staged append data file".into(),
                ));
            }
        }

        let map_error = |error| match error {
            RestError::Conflict(message) => StorageError::Conflict(message),
            other => StorageError::Config(other.to_string()),
        };
        let prefix = self.rest.current_prefix();
        let loaded = self
            .rest
            .load_table_at_prefix(namespace, table, prefix.as_deref())
            .map_err(map_error)?;

        let base = loaded.metadata.ok_or_else(|| {
            StorageError::Config("staged append requires in-band table metadata".into())
        })?;
        let spec_id = validate_staged_base(&base, identity.table_uuid).map_err(map_error)?;
        let base_list = base
            .current_snapshot()
            .map(|snapshot| snapshot.manifest_list.as_str());
        if st.table_uuid != base.table_uuid
            || st.location.trim_end_matches('/') != base.location.trim_end_matches('/')
            || st.base_snapshot_id != base.scan_head()
            || st.last_sequence_number != base.last_sequence_number
            || st.base_manifest_list.as_deref() != base_list
            || st.schema_id != Some(base.current_schema_id)
            || st.partition_spec_id != spec_id
        {
            return Err(StorageError::Conflict(
                "staged append writer pin changed".into(),
            ));
        }
        let carried_manifests = if let Some(path) = base_list {
            if !scoped_manifest_location(&st.location, path) {
                return Err(StorageError::Decode(
                    "base manifest list is outside the bound table".into(),
                ));
            }
            let (io, key) = crate::scan::open_for(path, Some(&st.s3))?;
            let manifests = crate::manifest::parse_manifest_list(
                &io.get_bytes_bounded(&key, max_bytes, timeout)?,
            )?;
            if manifests
                .iter()
                .any(|manifest| !scoped_manifest_location(&st.location, &manifest.manifest_path))
            {
                return Err(StorageError::Decode(
                    "carried manifest is outside the bound table".into(),
                ));
            }
            manifests
        } else {
            Vec::new()
        };
        let location = crate::storage::parse_location(&st.location)?;
        let io = StorageIo::open(&location, Some(&st.s3))?;
        let snapshot_id = ((uuid::Uuid::new_v4().as_u128() >> 64) as i64) & i64::MAX;
        let written = write_table_snapshot(
            &io,
            &st.location,
            new_files,
            SnapshotParams {
                snapshot_id,
                timestamp_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_millis() as i64),
                parent_snapshot_id: st.base_snapshot_id,
                last_sequence_number: st.last_sequence_number,
                schema_id: st.schema_id,
                partition_spec_id: spec_id,
                carried_manifests,
                deleted_files: Vec::new(),
            },
            &base,
            Some(max_bytes),
        )?;
        let prepared = self
            .rest
            .prepare_staged_append(
                namespace,
                table,
                &base,
                written.snapshot,
                identity,
                written.manifest_list_digest,
            )
            .map_err(map_error)?;
        if prepared.route_prefix() != prefix.as_deref() {
            return Err(StorageError::Conflict(
                "catalog route changed during staged preparation".into(),
            ));
        }
        Ok(prepared)
    }

    /// Flush + assemble + COMMIT an append snapshot (doc 07 §2 steps 1-3,
    /// rebuilt per 13-implementation-review blocker #2): EVERY attempt
    /// reloads metadata, binds the requirement to the ORIGINAL table
    /// uuid (a replacement table aborts, never gets adopted), re-derives
    /// parent/sequence/carried manifests from the fresh base, assembles
    /// a fresh snapshot with a collision-resistant id, and never replays
    /// stale requirements. Fatal assembly errors abort without retry.
    /// `deleted` (M2 slice 28 COW): files this snapshot removes, emitted
    /// as DELETED manifest entries. An overwrite requires the original
    /// delete-free base and checks target file liveness. A ref conflict
    /// returns to PostgreSQL so the caller can restart the transaction.
    pub fn commit_append(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        new_files: &[crate::snapshot_write::NewDataFile],
        deleted: &[crate::snapshot_write::DeletedDataFile],
        retries: u32,
    ) -> Result<(String, i64), crate::storage::StorageError> {
        match self.commit_append_marked(
            st,
            namespace,
            table,
            new_files,
            deleted,
            MarkedCommit {
                retries,
                marker: None,
            },
        )? {
            AppendOutcome::Committed(loc, snap) => Ok((loc, snap)),
            AppendOutcome::AlreadyCommitted(_) | AppendOutcome::Overlap(_) => {
                Err(crate::storage::StorageError::Config(
                    "unmarked append reported an operation outcome".into(),
                ))
            }
        }
    }

    /// Spec 15 §4.3.1 rule 1: the carriers of `ledger_id` in `main`'s
    /// ancestry that list any requested segment, oldest first, with their
    /// digests and full segment lists, from one table load. The caller
    /// decides by content which of them are ours.
    pub fn ledger_carriers(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        seg_ids: &[i64],
        ledger_id: &str,
    ) -> Result<Vec<crate::catalog::publication::LedgerCarrier>, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        Ok(crate::catalog::publication::ledger_carriers(
            &md, seg_ids, ledger_id,
        ))
    }

    /// Spec 15 §4.3.1 rule 4: exactly one carrier of the marker in `main`'s
    /// ancestry; returns its snapshot id.
    pub fn verify_marker(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        marker: &crate::catalog::publication::LegacyMarker,
    ) -> Result<i64, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        crate::catalog::publication::verify_marker(&md, marker)
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))
    }

    /// Module 03, "the published base": the newest of `ids` by `main`'s
    /// ancestry, from one table load; 0 when none of them is in it.
    pub fn newest_snapshot(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        ids: &[i64],
    ) -> Result<i64, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        Ok(crate::catalog::publication::newest_snapshot(&md, ids))
    }

    /// Spec 15 §4.3.2 (#201): is this table a certified publication target
    /// (a snapshot on `main`'s ancestry stamped by the bound transport)?
    pub fn certified_transport_target(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
    ) -> Result<bool, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        Ok(crate::catalog::publication::certified_transport_carrier(
            &md,
        ))
    }

    /// One table load with the metadata.json fallback, as the commit's own
    /// closure resolves it.
    pub(crate) fn resolve_metadata(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
    ) -> Result<crate::catalog::metadata::TableMetadata, crate::storage::StorageError> {
        #[cfg(test)]
        crate::test_fault::trip("resolve metadata");
        self.resolve_write_view(st, namespace, table, false)
    }

    // Use the pointer and inline metadata from one catalog observation.
    // A second load could see a different source than the CAS assertion.
    fn stored_write_view(
        st: &TableWriteState,
        lt: &crate::catalog::types::LoadTableResult,
    ) -> Result<crate::catalog::metadata::TableMetadata, crate::storage::StorageError> {
        let (io, key) = crate::scan::open_for(&lt.metadata_location, Some(&st.s3))?;
        let mut stored = crate::storage::fetch_metadata(&io, &key)?;
        if let Some(inline) = &lt.metadata {
            // Lakekeeper can enumerate identical history in different orders.
            // Keep duplicates so write_head still rejects ambiguous histories.
            let mut view = inline.clone();
            stored.snapshots.sort_unstable_by_key(|s| s.snapshot_id);
            view.snapshots.sort_unstable_by_key(|s| s.snapshot_id);
            if view != stored {
                return Err(crate::storage::StorageError::Conflict(
                    "catalog and stored replacement metadata disagree".into(),
                ));
            }
        }
        Ok(stored)
    }

    /// Replacement must verify the immutable object ordinary scans open
    /// before advancing a local pointer based on inline catalog metadata.
    pub(crate) fn resolve_write_view(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        verify_object: bool,
    ) -> Result<crate::catalog::metadata::TableMetadata, crate::storage::StorageError> {
        use crate::catalog::rest::RestError;
        let map = |e: RestError| match e {
            RestError::Conflict(m) => crate::storage::StorageError::Conflict(m),
            RestError::CommitStateUnknown(m) => crate::storage::StorageError::CommitStateUnknown(m),
            RestError::CertifiedTarget(m) => crate::storage::StorageError::CertifiedTarget(m),
            other => crate::storage::StorageError::Config(other.to_string()),
        };
        let lt = self.rest.load_table(namespace, table).map_err(map)?;
        let md = match lt.metadata {
            Some(inline) if !verify_object => inline,
            _ => Self::stored_write_view(st, &lt)?,
        };
        // Reconciliation can flip a ledger without entering commit_files.
        // Validate each fresh view before any marker or ancestry lookup.
        st.refreshed_head(&md)
            .map_err(|e| crate::storage::StorageError::Conflict(e.into()))?;
        Ok(md)
    }

    /// `commit_append` with an operation marker (spec 15 §4.3.1): the
    /// snapshot summary carries the marker, and EVERY attempt inspects the
    /// freshly loaded base its assertion is derived from — the first
    /// included — so an earlier attempt of the same set that landed between
    /// this publisher's rule-1 lookup and this load is found before a second
    /// copy can commit on top of it.
    pub fn commit_append_marked(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        new_files: &[crate::snapshot_write::NewDataFile],
        deleted: &[crate::snapshot_write::DeletedDataFile],
        commit: MarkedCommit<'_>,
    ) -> Result<AppendOutcome, crate::storage::StorageError> {
        self.commit_files(
            st,
            namespace,
            table,
            new_files,
            deleted,
            CommitIntent::Write(commit),
        )
    }

    pub(crate) fn commit_files(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        new_files: &[crate::snapshot_write::NewDataFile],
        deleted: &[crate::snapshot_write::DeletedDataFile],
        intent: CommitIntent<'_>,
    ) -> Result<AppendOutcome, crate::storage::StorageError> {
        use crate::catalog::commit::{TableRequirement, TableUpdate};
        use crate::catalog::rest::RestError;
        use crate::storage::StorageError;

        let (retries, marker) = match intent {
            CommitIntent::Write(c) => (c.retries, c.marker),
            CommitIntent::Replace { .. } => {
                if deleted.len() <= new_files.len() || new_files.is_empty() {
                    return Err(StorageError::Config(
                        "binpack must reduce the file count".into(),
                    ));
                }
                (0, None)
            }
        };
        let loc = crate::storage::parse_location(&st.location)?;
        let io = crate::storage::StorageIo::open(&loc, Some(&st.s3))?;

        let mut last_generated_snapshot_id = 0i64;
        let resp = self
            .rest
            .commit_with_retry(
                namespace,
                table,
                |lt| {
                    // the FRESH base is authoritative per attempt; a
                    // table replaced under us has a different uuid and
                    // the requirement fails server-side (never adopted)
                    let md_owned;
                    let md = match lt.metadata.as_ref() {
                        Some(inline) if !matches!(intent, CommitIntent::Replace { .. }) => inline,
                        _ => {
                            md_owned = Self::stored_write_view(st, lt).map_err(|e| match e {
                                StorageError::Conflict(m) => RestError::Conflict(m),
                                other => RestError::Http(other.to_string()),
                            })?;
                            &md_owned
                        }
                    };
                    let parent = st.refreshed_head(md).map_err(|e| RestError::Conflict(e.into()))?;
                    // Never reinterpret a prepared selection. Even a catalog
                    // reusing a schema, spec or snapshot ID must not change
                    // the definition behind it between selection and POST.
                    if let CommitIntent::Replace { base, .. } = intent {
                        if md != base {
                            return Err(RestError::Conflict("replacement base changed".into()));
                        }
                    }
                    // spec 15 §4.3.1 rule 3: EVERY attempt inspects the base
                    // its assertion is derived from — the first included. A
                    // lost-reply attempt can land between this publisher's
                    // rule-1 lookup and this load without any Conflict; the
                    // base check is what finds it.
                    if let Some(marker) = marker {
                        // spec 15 §4.3.2: the certified-target refusal on
                        // the SAME fresh base — a bound publish can land
                        // between the publisher's own check and this
                        // commit's Conflict replan, and the replan must not
                        // commit a legacy carrier above it
                        if crate::catalog::publication::certified_transport_carrier(md) {
                            return Err(RestError::CertifiedTarget(
                                "a snapshot stamped by the bound transport is on main; \
                                 a legacy publish here would stop every certified read \
                                 of the table at the last certified pin below it"
                                    .into(),
                            ));
                        }
                        crate::catalog::publication::check_marker_on_base(md, marker)?;
                    }
                    let base_seq = md.last_sequence_number;
                    if !deleted.is_empty()
                        && (parent != st.base_snapshot_id
                            || md.format_version != crate::catalog::metadata::FormatVersion::V2
                            || Some(md.current_schema_id) != st.schema_id
                            || md.default_partition_spec_id.unwrap_or(0) != st.partition_spec_id)
                    {
                        return Err(RestError::Conflict(
                            "copy-on-write source snapshot or table definition changed".into(),
                        ));
                    }
                    let base_list = md.current_snapshot().map(|snap| snap.manifest_list.clone());

                    // blocker #1: carry the fresh base's live manifests
                    let carried = match &base_list {
                        Some(path) => {
                            let (cio, ckey) =
                                crate::scan::open_for(path, Some(&st.s3)).map_err(|e| {
                                    RestError::Http(e.to_string())
                                })?;
                            crate::manifest::parse_manifest_list(&cio.get_bytes(&ckey).map_err(
                                |e| RestError::Http(e.to_string()),
                            )?)
                            .map_err(|e| RestError::Http(e.to_string()))?
                        }
                        None => Vec::new(),
                    };

                    // slice 28: lost-update protection — every deleted
                    // path must still be LIVE in the fresh base (plan_scan
                    // applies the cross-manifest DELETED exclusion, so a
                    // path another writer already removed is absent here)
                    if !deleted.is_empty() {
                        let plan = if matches!(intent, CommitIntent::Replace { .. }) {
                            let snapshot = md.current_snapshot().ok_or_else(||
                                RestError::Conflict("replacement head missing".into()))?;
                            crate::scan::plan_snapshot(
                                md, snapshot, md.current_schema(), Some(&st.s3), None,
                                crate::scan::SnapshotScope::Replacement,
                                &ReadAuthority::PerOpen,
                            )
                        } else {
                            crate::scan::plan_scan(md, None, Some(&st.s3), None)
                        }.map_err(|e| match e {
                            StorageError::Conflict(m) => RestError::Conflict(m),
                            other => RestError::Http(other.to_string()),
                        })?;
                        if plan.relies_on_legacy_mask {
                            return Err(RestError::Conflict(
                                "copy-on-write cannot replace a legacy cross-manifest deletion".into()
                            ));
                        }
                        if !plan.delete_tasks.is_empty() {
                            return Err(RestError::Conflict(
                                "copy-on-write snapshot contains Iceberg deletes".into()
                            ));
                        }
                        let live: std::collections::HashSet<&str> = plan
                            .tasks
                            .iter()
                            .map(|t| t.entry.data_file.file_path.as_str())
                            .collect();
                        for d in deleted {
                            if !live.contains(d.file_path.as_str()) {
                                return Err(RestError::Conflict(format!(
                                    "overwrite conflict: file {} is no longer live in the table's current snapshot (a concurrent writer removed or rewrote it); aborting to avoid a lost update",
                                    d.file_path
                                )));
                            }
                        }
                    }

                    // collision-resistant positive id (entropy + time),
                    // NOT sequence-derived (two writers can share a seq)
                    let snapshot_id = {
                        let u = uuid::Uuid::new_v4().as_u128();
                        let ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(1, |d| d.as_millis() as i64);
                        ((ms << 20) | ((u >> 44) as i64 & 0xF_FFFF)) & i64::MAX
                    };

                    let mut written = crate::snapshot_write::write_table_snapshot(
                        &io,
                        &st.location,
                        new_files,
                        crate::snapshot_write::SnapshotParams {
                            snapshot_id,
                            timestamp_ms: std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map_or(0, |d| d.as_millis() as i64),
                            parent_snapshot_id: parent,
                            last_sequence_number: base_seq,
                            schema_id: st.schema_id,
                            partition_spec_id: st.partition_spec_id,
                            carried_manifests: carried,
                            deleted_files: deleted.to_vec(),
                        },
                        md, None,
                    )
                    .map_err(|e| RestError::Http(e.to_string()))?;
                    if let Some(marker) = marker {
                        marker.stamp(&mut written.snapshot);
                    }
                    if let CommitIntent::Replace {operation, input_bytes, output_digest, ..} = intent {
                        let summary = &mut written.snapshot.summary;
                        summary.insert("operation".into(), "replace".into());
                        summary.insert(REWRITE_KEY.into(), operation.into());
                        summary.insert(REWRITE_OUTPUTS.into(), output_digest.into());
                        summary.insert(REWRITE_LIST.into(),
                            crate::catalog::publication::hex_digest(written.manifest_list_digest));
                        summary.insert("removed-files-size".into(),input_bytes.to_string());
                    }
                    last_generated_snapshot_id = snapshot_id;

                    let updates = vec![
                        TableUpdate::AddSnapshot {
                            snapshot: written.snapshot.clone(),
                        },
                        TableUpdate::advance_main(md, snapshot_id),
                    ];
                    let mut requirements = vec![
                        TableRequirement::AssertTableUUID { uuid: st.table_uuid },
                        TableRequirement::AssertRefSnapshotId {
                            r#ref: "main".into(),
                            snapshot_id: parent,
                        },
                    ];
                    // The schema and default-spec ids are asserted on APPENDS
                    // too (module 05b §8): the files were built from the
                    // schema and the unpartitioned spec resolved at open, and
                    // a table whose current schema or default spec moved in
                    // between must not take them without a reload. The
                    // reloaded base re-plans an append; an append that still
                    // disagrees after the retries is a 40001 at the caller.
                    requirements.push(TableRequirement::AssertCurrentSchemaId {
                        current_schema_id: md.current_schema_id,
                    });
                    requirements.push(TableRequirement::AssertDefaultSpecId {
                        default_spec_id: i64::from(st.partition_spec_id),
                    });
                    Ok((requirements, updates))
                },
                if deleted.is_empty() { retries } else { 0 },
                std::time::Duration::from_millis(50),
            );
        let resp = match resp {
            Ok(resp) => resp,
            Err(RestError::AlreadyCommitted(id)) => {
                return Ok(AppendOutcome::AlreadyCommitted(id));
            }
            Err(RestError::SegmentOverlap(id)) => return Ok(AppendOutcome::Overlap(id)),
            Err(e) => {
                return Err(match e {
                    RestError::Conflict(m) => StorageError::Conflict(m),
                    RestError::CommitStateUnknown(m) => StorageError::CommitStateUnknown(m),
                    RestError::CertifiedTarget(m) => StorageError::CertifiedTarget(m),
                    other => StorageError::Config(other.to_string()),
                });
            }
        };
        Ok(AppendOutcome::Committed(
            resp.metadata_location,
            last_generated_snapshot_id,
        ))
    }

    /// Create the remote Iceberg table (managed CREATE, slice 27c):
    /// namespace created if missing, then createTable with a schema built
    /// from the column list (field ids 1..n, all optional columns —
    /// Postgres-side constraints are enforced locally). Returns the
    /// metadata-location the server generated.
    pub fn create_table(
        &self,
        namespace: &[&str],
        table: &str,
        columns: &[(String, crate::catalog::metadata::IcebergType)],
    ) -> Result<String, crate::storage::StorageError> {
        use crate::catalog::metadata::{Field, IcebergTypeMarker, Schema};
        let cfg = self
            .rest
            .fetch_config(Some(&self.warehouse))
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        let _ = cfg;
        // namespace upsert (REST: create + tolerate already-exists 409)
        if let Err(e) = self.rest.create_namespace(namespace) {
            match e {
                crate::catalog::rest::RestError::Conflict(_) => {}
                other => return Err(crate::storage::StorageError::Config(other.to_string())),
            }
        }
        let fields = columns
            .iter()
            .enumerate()
            .map(|(i, (name, ty))| Field {
                id: (i + 1) as i64,
                name: name.clone(),
                required: false,
                r#type: ty.clone(),
                doc: None,
                initial_default: None,
                write_default: None,
            })
            .collect();
        let schema = Schema {
            struct_type: IcebergTypeMarker::Struct,
            identifier_field_ids: Vec::new(),
            schema_id: 0,
            fields,
        };
        let resp: super::catalog::types::LoadTableResult = self
            .rest
            .create_table(namespace, table, &schema)
            .map_err(|e| match e {
                crate::catalog::rest::RestError::Conflict(m) => {
                    crate::storage::StorageError::Conflict(m)
                }
                other => crate::storage::StorageError::Config(other.to_string()),
            })?;
        Ok(resp.metadata_location)
    }

    /// config -> loadTable -> metadata -> plan. Returns the plan plus the
    /// config -> loadTable -> metadata -> plan. Returns the plan plus the
    /// effective storage options (needed later to open task files).
    pub fn scan_table(
        &self,
        namespace: &[&str],
        table: &str,
        predicate: Option<&ScanPredicate>,
        selector: Option<&crate::catalog::metadata::SnapshotSelector>,
    ) -> Result<(ScanPlan, S3Options, crate::catalog::metadata::Schema), crate::storage::StorageError>
    {
        let (plan, s3, schema, _authority) =
            self.scan_table_observed(namespace, table, predicate, selector)?;
        Ok((plan, s3, schema))
    }

    /// `scan_table`, and the storage authority the scan's files open under.
    /// Inside a statement's scope (spec 23 §4) the second scan of a table
    /// plans from the observation the first one left there.
    pub(crate) fn scan_table_observed(
        &self,
        namespace: &[&str],
        table: &str,
        predicate: Option<&ScanPredicate>,
        selector: Option<&crate::catalog::metadata::SnapshotSelector>,
    ) -> Result<
        (
            ScanPlan,
            S3Options,
            crate::catalog::metadata::Schema,
            ReadAuthority,
        ),
        crate::storage::StorageError,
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
        plan: impl Fn(&scope::TableObservation) -> Result<P, crate::storage::StorageError>,
    ) -> Result<(Arc<scope::TableObservation>, P), crate::storage::StorageError> {
        let key = self.observation_key(namespace, table);
        let shared = key.as_ref().and_then(scope::observation).is_some();
        let observation = self.observe(namespace, table)?;
        let first = plan(&observation);
        let outdated = match &first {
            Ok(_) => observation.kept() && !observation.has_columns(columns),
            // the host cancelled the read: nothing about the answer
            Err(crate::storage::StorageError::ReadInterrupted) => false,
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
        let (_, _, observation) = self.load_observed(namespace, table, keep)?;
        let plan = plan(&observation)?;
        Ok((observation, plan))
    }

    /// The table's load-table answer with the storage options its config
    /// merged: the load-table request every walk pays, and the configuration
    /// request of a walk that finds none where it looks.
    fn load(
        &self,
        namespace: &[&str],
        table: &str,
    ) -> Result<(crate::catalog::types::LoadTableResult, S3Options), crate::storage::StorageError>
    {
        // The backend's answer for this table, while it is young enough and
        // no write of this instance has moved the epoch since (spec 23 §4,
        // "Table answers across statements"): no request at all.
        let observed = self.observation_key(namespace, table);
        if let Some((pointer, s3)) = observed.as_ref().and_then(table_answers::answer) {
            return Ok((table_answers::as_load(pointer), s3));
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
                Ok((lt, s3))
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
    ) -> Result<
        (
            crate::catalog::types::LoadTableResult,
            S3Options,
            Arc<scope::TableObservation>,
        ),
        crate::storage::StorageError,
    > {
        let observed = self.observation_key(namespace, table);
        let kept = observed.as_ref().is_some_and(table_answers::holds);
        let (lt, s3) = self.load(namespace, table)?;
        let source = Self::kept_or_asked(kept);
        match Self::observe_loaded(&lt.metadata_location, &s3, keep, source) {
            Ok(observation) => Ok((lt, s3, observation)),
            Err(error) => {
                // a pointer that cannot be read is never kept; one that was
                // kept is asked for again, one the catalog just gave is not
                if let Some(observed) = observed.as_ref() {
                    table_answers::forget(observed);
                }
                if !kept {
                    return Err(error);
                }
                let (lt, s3) = self.load(namespace, table)?;
                let observation = Self::observe_loaded(
                    &lt.metadata_location,
                    &s3,
                    keep,
                    scope::PointerSource::Asked,
                )?;
                Ok((lt, s3, observation))
            }
        }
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
        error: &crate::catalog::rest::RestError,
        asked: bool,
    ) -> Result<(crate::catalog::types::LoadTableResult, S3Options), crate::storage::StorageError>
    {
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
        let moved = !asked && matches!(error, crate::catalog::rest::RestError::NotFound(_));
        if !moved {
            return Err(crate::storage::StorageError::Config(error.to_string()));
        }
        let Ok(config) = self.fetch_and_keep(key) else {
            return Err(crate::storage::StorageError::Config(error.to_string()));
        };
        self.share(key, &config);
        match self.rest.load_table(namespace, table) {
            Ok(lt) => Ok((lt, self.s3_client.merged(&config))),
            Err(error) => {
                Self::forget(key);
                Err(crate::storage::StorageError::Config(error.to_string()))
            }
        }
    }

    /// The catalog configuration a walk merges, and whether it was asked for
    /// now. The statement's scopes lend the config the first scan through
    /// this catalog fetched; else the backend's memory of it serves (spec 23
    /// §4); else it is fetched, and kept when it may be. Either way it is
    /// lent to the walks that follow.
    pub(crate) fn lent_config(
        &self,
    ) -> Result<(CatalogConfig, bool), crate::storage::StorageError> {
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

    /// Lend the config, with this client, to the walks that follow in the
    /// statement or the planning cycle.
    fn share(&self, key: Option<[u8; 32]>, config: &CatalogConfig) {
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
    fn fetch_and_keep(
        &self,
        key: Option<[u8; 32]>,
    ) -> Result<CatalogConfig, crate::storage::StorageError> {
        let config = self
            .rest
            .fetch_config(Some(&self.warehouse))
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        if let Some(catalog) = key {
            config_cache::remember(catalog, config.clone());
        }
        Ok(config)
    }

    /// The source of a load's pointer: the answer the backend had `kept`, or
    /// the catalog's.
    fn kept_or_asked(kept: bool) -> scope::PointerSource {
        if kept {
            scope::PointerSource::Kept
        } else {
            scope::PointerSource::Asked
        }
    }

    /// The table as this statement observed it, from a load already made:
    /// metadata.json read at the load's metadata pointer, as `fetch_metadata`
    /// reads it.
    fn observe_loaded(
        metadata_location: &str,
        s3: &S3Options,
        key: Option<[u8; 32]>,
        source: scope::PointerSource,
    ) -> Result<Arc<scope::TableObservation>, crate::storage::StorageError> {
        let (io, location, authority) = scope::storage_handle(metadata_location, s3)?;
        // metadata.json, the pointer's target (spec 23 §6): with the setting
        // off a GET on every read, as `fetch_metadata` reads it; with
        // `lakehouse.reuse_metadata = validate` the provider is asked, for
        // one byte, before bytes an earlier statement stored are served,
        // unless an earlier check of them still counts.
        let bytes = crate::reuse::validate::read_pointer_target(&io, &location)?;
        let md = crate::storage::parse_metadata(bytes)?;
        let observation =
            Arc::new(scope::TableObservation::new(md, s3.clone(), authority).with_source(source));
        if let Some(key) = key {
            scope::remember_observation(key, Arc::clone(&observation));
        }
        Ok(observation)
    }

    /// The table as this statement observed it: from the scope when an
    /// earlier scan left it there, else from a walk that leaves it there.
    pub(crate) fn observe(
        &self,
        namespace: &[&str],
        table: &str,
    ) -> Result<Arc<scope::TableObservation>, crate::storage::StorageError> {
        let key = self.observation_key(namespace, table);
        if let Some(observation) = key.as_ref().and_then(scope::observation) {
            return Ok(observation);
        }
        // The statement's first scan of the table: the load-table answer
        // its own planning cycle received, when the host handed it over
        // (spec 23 §4); the metadata is read here all the same. A pointer
        // that cannot be read any more is asked for afresh.
        if let Some(planned) = key.as_ref().and_then(scope::take_plan_load) {
            let source = if planned.kept {
                scope::PointerSource::Kept
            } else {
                scope::PointerSource::Planned
            };
            if let Ok(observation) =
                Self::observe_loaded(&planned.pointer, &planned.s3, key, source)
            {
                return Ok(observation);
            }
            // No check of stored metadata counts any more (spec 23 §6), and
            // the backend's own copy may still name the same pointer.
            crate::reuse::metadata_age::end_all();
            if let Some(key) = key.as_ref().filter(|_| planned.kept) {
                table_answers::forget(key);
            }
        }
        self.load_observed(namespace, table, key)
            .map(|(_, _, observation)| observation)
    }

    /// What a lookup notes before its load-table request, for the answer it
    /// may keep (spec 23 §4).
    pub(crate) fn asking(&self) -> table_answers::Asked {
        table_answers::asking(self.statement_key.as_ref())
    }

    /// The table under its catalog and token, without the storage
    /// credentials: the same for every set of credentials that reads it.
    /// None for a client that shares nothing (a token provider).
    pub(crate) fn table_identity(&self, namespace: &[&str], table: &str) -> Option<[u8; 32]> {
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

    /// The table's planner statistics for the snapshot `selector` names
    /// (module 06d). The second element says whether they came from the
    /// memo, which costs the catalog requests of `load` and nothing else: the
    /// memo serves only while the catalog answers the pointer they were
    /// composed at, and names the same table wherever its answer names one.
    /// Otherwise a walk reads metadata and the manifests, composes the
    /// statistics, and remembers them under `key`.
    ///
    /// An inventory the reader cannot admit is refused as unsupported, and
    /// nothing is remembered for it: the scan's own rule (`ScanPlan::
    /// validate_task_readers`) applies before a manifest-only count may be
    /// consumed (module 02f).
    pub(crate) fn stats_head(
        &self,
        namespace: &[&str],
        table: &str,
        selector: Option<&crate::catalog::metadata::SnapshotSelector>,
        key: [u8; 32],
    ) -> Result<(crate::stats_head::TableStats, bool), crate::read_binding::ReadError> {
        // Outside the executor this scope ends with the call.
        let _scope = scope::implicit();
        // The planning cycle may hold this table's answer already: a batch
        // asked the catalog for all of the statement's tables at once
        // (`crate::catalog_batch`). Taken once, refusal or 404 included,
        // which the walk then treats as its own request's answer.
        let batched = self
            .observation_key(namespace, table)
            .and_then(|observed| scope::take_batched_load(&observed));
        // whether the answer below is one the backend kept, not one the
        // catalog gives now
        let was_kept = batched.is_none()
            && self
                .observation_key(namespace, table)
                .is_some_and(|observed| table_answers::holds(&observed));
        let (lt, s3) = match batched {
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
                    (lt, batched.s3)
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
            scope::remember_plan_load(observed, lt.metadata_location.clone(), s3.clone(), was_kept);
        }
        // A catalog that carries the metadata in its answer names the table
        // here; one that does not leaves the pointer to decide.
        let table_uuid = lt.metadata.as_ref().map(|m| m.table_uuid);
        if let Some(stats) = crate::stats_head::lookup(&key, &lt.metadata_location, table_uuid) {
            return Ok((stats, true));
        }
        // A kept answer whose pointer cannot be read any more, or whose
        // metadata does not have the snapshot the selector names: drop it
        // and walk the table afresh. A pointer the catalog has just given
        // that cannot be read fails the walk, and is not kept either.
        let first = Self::observe_loaded(
            &lt.metadata_location,
            &s3,
            None,
            Self::kept_or_asked(was_kept),
        )
        .and_then(|observation| {
            let plan = observation.plan(selector, None)?;
            Ok((observation, plan))
        });
        let (lt, observation, plan) = match first {
            Ok((observation, plan)) => (lt, observation, plan),
            Err(error) => {
                if let Some(observed) = self.observation_key(namespace, table) {
                    table_answers::forget(&observed);
                }
                if !was_kept {
                    return Err(error.into());
                }
                let (lt, s3, observation) = self.load_observed(namespace, table, None)?;
                if let Some(observed) = self.observation_key(namespace, table) {
                    scope::remember_plan_load(observed, lt.metadata_location.clone(), s3, false);
                }
                let plan = observation.plan(selector, None)?;
                (lt, observation, plan)
            }
        };
        plan.validate_task_readers(false)?;
        let schema = observation.schema()?;
        let stats = crate::stats_head::compose(
            &plan,
            &schema,
            lt.metadata_location.clone(),
            observation.table_uuid(),
        );
        crate::stats_head::remember(&key, stats.clone());
        Ok((stats, false))
    }
}

/// Whether `selector` names one snapshot whatever metadata resolves it: by
/// its id. A timestamp, a tag or a branch names another one once the table
/// has moved.
pub(crate) fn names_snapshot(
    selector: Option<&crate::catalog::metadata::SnapshotSelector>,
) -> bool {
    matches!(
        selector,
        Some(crate::catalog::metadata::SnapshotSelector::Id { .. })
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// TDD anchor (M1 slice 9): one client call walks the whole pipeline
    /// against an in-process mock catalog serving config + loadTable, with
    /// the metadata on a local store — no network beyond the loopback mock
    /// (doc 10 §1).
    #[test]
    fn prepares_real_manifests_without_publishing_or_rebasing() {
        use crate::catalog::metadata::{PartitionSpec, SnapshotRef, TableMetadata};
        use crate::catalog::publication::PublicationIdentity;
        use crate::snapshot_write::{write_snapshot, NewDataFile, SnapshotParams};

        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let loc = crate::storage::parse_location(&location).unwrap();
        let io = crate::storage::StorageIo::open(&loc, None).unwrap();
        let mut batch = crate::writer::BatchWriter::new(vec![crate::writer::WriteColumn {
            name: "id".into(),
            ty: crate::catalog::metadata::IcebergType::Long,
            field_id: Some(1),
        }])
        .unwrap();
        let mut files = Vec::new();
        for id in [10, 20] {
            batch.push(&[crate::parquet::CellValue::Int64(id)]).unwrap();
            let written = batch.write_file(&io, "data", files.len()).unwrap();
            files.push(NewDataFile {
                file_path: format!("{location}/{}", written.key),
                record_count: written.record_count,
                file_size_in_bytes: written.file_size_in_bytes,
                ..Default::default()
            });
        }
        let base = write_snapshot(
            &io,
            &location,
            &files[..1],
            SnapshotParams {
                snapshot_id: 100,
                timestamp_ms: 1,
                parent_snapshot_id: None,
                last_sequence_number: None,
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: vec![],
                deleted_files: vec![],
            },
        )
        .unwrap()
        .snapshot;
        let mut metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2, "table-uuid": uuid::Uuid::from_u128(1), "location": location,
            "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "current-snapshot-id": 100, "last-sequence-number": 1,
        }))
        .unwrap();
        metadata.partition_specs.push(PartitionSpec {
            spec_id: 0,
            fields: vec![],
        });
        metadata.default_partition_spec_id = Some(0);
        metadata.refs.insert(
            "main".into(),
            SnapshotRef {
                snapshot_id: 100,
                kind: "branch".into(),
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        );
        metadata.snapshots.push(base.clone());
        let mut st = TableWriteState {
            properties: std::collections::BTreeMap::new(),
            table_uuid: metadata.table_uuid,
            base_snapshot_id: Some(100),
            last_sequence_number: Some(1),
            base_manifest_list: Some(base.manifest_list.clone()),
            location: location.clone(),
            schema_id: Some(0),
            partition_spec_id: 0,
            s3: S3Options::default(),
            field_ids: std::collections::BTreeMap::new(),
            required_ids: std::collections::BTreeSet::new(),
        };
        let identity = PublicationIdentity {
            operation_id: uuid::Uuid::from_u128(2),
            table_uuid: metadata.table_uuid,
            input_digest: [7; 32],
        };
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let worker = std::thread::spawn(move || {
            let body =
                serde_json::json!({"metadata-location": "", "metadata": metadata}).to_string();
            for _ in 0..3 {
                let req = server
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap()
                    .unwrap();
                assert_eq!(req.method(), &tiny_http::Method::Get);
                req.respond(tiny_http::Response::from_string(body.clone()))
                    .unwrap();
            }
        });
        let client = CatalogClient::new(&endpoint, "", "", &S3ClientOptions::default()).unwrap();
        let budget = (1 << 20, std::time::Duration::from_secs(3));
        let prepared = client
            .prepare_staged_append(&st, &["ns"], "t", &files[1..], identity, budget)
            .unwrap();
        let wire: serde_json::Value = serde_json::from_slice(prepared.request_body()).unwrap();
        let manifest = wire["updates"][0]["snapshot"]["manifest-list"]
            .as_str()
            .unwrap();
        let persisted = io
            .get_bytes(manifest.strip_prefix(&format!("{location}/")).unwrap())
            .unwrap();
        let carried = crate::manifest::parse_manifest_list(&persisted).unwrap();
        assert_eq!(carried.len(), 2);
        assert_eq!(carried[0].added_snapshot_id, 100);
        assert_eq!(carried[1].added_snapshot_id, prepared.snapshot_id());
        assert_eq!(prepared.expected_parent(), Some(100));

        let metadata_dir = dir.path().join("metadata");
        let before = std::fs::read_dir(&metadata_dir).unwrap().count();
        let base_bytes = io
            .get_bytes(
                base.manifest_list
                    .strip_prefix(&format!("{location}/"))
                    .unwrap(),
            )
            .unwrap()
            .len() as u64;
        assert!(matches!(
            client.prepare_staged_append(&st, &["ns"], "t", &files[1..], identity,
                (base_bytes, budget.1)),
            Err(crate::storage::StorageError::Config(message))
                if message.contains("prepared manifest list exceeds")
        ));
        assert_eq!(std::fs::read_dir(&metadata_dir).unwrap().count(), before);

        st.base_snapshot_id = Some(99);
        assert!(matches!(
            client.prepare_staged_append(&st, &["ns"], "t", &files[1..], identity, budget),
            Err(crate::storage::StorageError::Conflict(_))
        ));
        assert_eq!(std::fs::read_dir(metadata_dir).unwrap().count(), before);
        worker.join().unwrap();
    }

    #[test]
    fn scan_table_walks_config_loadtable_metadata_plan() {
        use apache_avro::{Schema as AvroSchema, Writer};

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        // empty manifest list (fresh table) keeps the fixture tiny
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let writer = Writer::new(&schema, Vec::new());
        std::fs::write(
            dir.path().join("metadata").join("mn-list.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();

        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "file://{}/metadata/mn-list.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            dir.path().display(),
        );
        let md_file = dir.path().join("metadata").join("00000-x.metadata.json");
        std::fs::write(&md_file, metadata_json).unwrap();

        // mock catalog: GET /v1/config (with warehouse param) then loadTable
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let body = r#"{"defaults": {"prefix": "pfx"}, "overrides": {}}"#;
            let resp = tiny_http::Response::from_string(body).with_header(
                tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                    .unwrap(),
            );
            let _ = req.respond(resp);
            let req = server.recv().unwrap();
            assert!(req
                .url()
                .starts_with("/v1/pfx/namespaces/analytics/tables/events"));
            let body = format!(
                r#"{{"metadata-location": "file://{}",
                    "config": {{"s3.endpoint": "http://s3:9000"}}}}"#,
                md_file.display()
            );
            let resp = tiny_http::Response::from_string(body).with_header(
                tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                    .unwrap(),
            );
            let _ = req.respond(resp);
        });

        let client = CatalogClient::new(
            &format!("http://{addr}"),
            "smoke",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let (plan, _s3, _schema) = client
            .scan_table(&["analytics"], "events", None, None)
            .expect("scan");
        assert_eq!(plan.snapshot_id, 42);
        assert_eq!(plan.tasks.len(), 0, "fresh table: empty manifest list");
    }

    /// A legacy session can scan an empty v3 table. The scan fixtures exercise
    /// deletion-vector application on populated tables.
    #[test]
    fn v3_tables_scan_after_gate_lift() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();
        let location = format!("file://{}", dir.path().display());
        let metadata_json = format!(
            r#"{{
                "format-version": 3,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "{location}",
                "last-sequence-number": 1,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": []
            }}"#
        );
        let md_file = dir.path().join("metadata").join("00001.metadata.json");
        std::fs::write(&md_file, metadata_json).unwrap();

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let md_path = md_file.clone();
        std::thread::spawn(move || {
            let req = server.recv().unwrap(); // config
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let req = server.recv().unwrap(); // loadTable
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "file://{}", "config": {{}}}}"#,
                md_path.display()
            )));
        });

        let client = CatalogClient::new(
            &format!("http://{addr}"),
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let (plan, _s3, _schema) = client
            .scan_table(&["analytics"], "t", None, None)
            .expect("v3 table scans after the gate lift");
        assert_eq!(plan.tasks.len(), 0, "empty v3 table: no tasks");
    }

    /// Unreachable catalogs error with the endpoint in the message (the C
    /// glue maps this to a connection-failure ereport).
    #[test]
    fn unreachable_catalog_errors_clearly() {
        let client = CatalogClient::new(
            "http://127.0.0.1:9", // nothing listens here
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let err = client.scan_table(&["ns"], "t", None, None).unwrap_err();
        assert_ne!(err.to_string(), "");
    }

    // ---- slice 28: overwrite commits (COW UPDATE/DELETE) ----

    /// Local-store fixture: one manifest (optionally holding one ADDED
    /// data file of 3 rows) + a manifest-list, under `dir`. Returns the
    /// table location and the data file's URI.
    fn overwrite_fixture(dir: &std::path::Path, with_data_file: bool) -> (String, String) {
        use crate::snapshot_write::{build_manifest_bytes, build_manifest_list_bytes, NewDataFile};
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.display());
        let data_path = format!("{location}/data/000-0.parquet");
        let added: Vec<NewDataFile> = if with_data_file {
            vec![NewDataFile {
                file_path: data_path.clone(),
                record_count: 3,
                file_size_in_bytes: 4096,
                ..Default::default()
            }]
        } else {
            Vec::new()
        };
        let manifest_bytes = build_manifest_bytes(&added, &[], 42, 1).unwrap();
        std::fs::create_dir_all(dir.join("metadata")).unwrap();
        std::fs::write(dir.join("metadata").join("m0.avro"), &manifest_bytes).unwrap();
        let list_bytes = build_manifest_list_bytes(&[crate::manifest::ManifestListEntry {
            manifest_path: format!("{location}/metadata/m0.avro"),
            manifest_length: manifest_bytes.len() as i64,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 42,
            added_files_count: Some(1),
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: Some(3),
            existing_rows_count: None,
            deleted_rows_count: None,
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        }])
        .unwrap();
        std::fs::write(dir.join("metadata").join("snap.avro"), list_bytes).unwrap();
        (location, data_path)
    }

    fn overwrite_metadata_file(dir: &std::path::Path, location: &str) -> String {
        metadata_file_with_fields(
            dir,
            location,
            r#"{"id": 1, "name": "id", "required": true, "type": "long"}"#,
        )
    }

    /// A v2 metadata document whose schema is `fields` (JSON), served from a
    /// local file the mock catalog points at.
    fn metadata_file_with_fields(dir: &std::path::Path, location: &str, fields: &str) -> String {
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "{location}",
                "last-sequence-number": 1,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [{fields}]}}],
                "current-schema-id": 0,
                "snapshots": [{{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                                "manifest-list": "{location}/metadata/snap.avro",
                                "summary": {{"operation": "append"}}}}],
                "current-snapshot-id": 42
            }}"#
        );
        let md_file = dir.join("metadata").join("00001-abc.metadata.json");
        std::fs::write(&md_file, metadata_json).unwrap();
        format!("file://{}", md_file.display())
    }

    /// An APPEND commit also asserts the base's current schema id and the
    /// default spec id the files were written for: the request carries
    /// assert-current-schema-id (from the fresh base) and
    /// assert-default-spec-id (from the open-time state) beside the uuid and
    /// the main-ref pin.
    #[test]
    fn commit_append_asserts_schema_and_spec_ids() {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let md_loc = overwrite_metadata_file(dir.path(), &location);

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap(); // config
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap(); // loadTable (write_table_open)
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap(); // loadTable (commit_append)
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            let mut req = server.recv().unwrap(); // commit — CAPTURE the body
            let mut body = String::new();
            req.as_reader().read_to_string(&mut body).unwrap();
            let next_loc = md_loc.replace("00001-abc", "00002-x");
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "{next_loc}", "config": {{}}}}"#
            )));
            body
        });
        let client = CatalogClient::new(
            &format!("http://{addr}"),
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let st = client
            .write_table_open(&["analytics"], "events", &[])
            .expect("write_table_open");
        // one new file beside the fixture's: an empty commit is a no-op the
        // writer refuses before any request
        let new_file = crate::snapshot_write::NewDataFile {
            file_path: data_path.replace("000-0", "001-1"),
            record_count: 3,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        client
            .commit_append(&st, &["analytics"], "events", &[new_file], &[], 3)
            .expect("append commit");

        let body = handle.join().unwrap();
        let request: serde_json::Value = serde_json::from_str(&body).unwrap();
        let requirements = request["requirements"].as_array().unwrap();
        assert!(
            requirements.contains(
                &serde_json::json!({"type":"assert-current-schema-id", "current-schema-id":0})
            ),
            "an append must assert the base's current schema id: {body}"
        );
        assert!(
            requirements.contains(
                &serde_json::json!({"type":"assert-default-spec-id", "default-spec-id":0})
            ),
            "an append must assert the default spec id its files were written for: {body}"
        );
        assert!(
            body.contains(r#""operation":"append""#) || body.contains(r#""operation": "append""#),
            "commit body must say append: {body}"
        );
    }

    /// `commit_append` with a deleted file emits an overwrite snapshot:
    /// the commit request carries operation=overwrite and the deleted
    /// path as a DELETED manifest entry, and the commit succeeds.
    #[test]
    fn commit_append_overwrite_emits_deleted_entries() {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let md_loc = overwrite_metadata_file(dir.path(), &location);

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap(); // config
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap(); // loadTable (write_table_open)
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap(); // loadTable (commit_append)
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            let mut req = server.recv().unwrap(); // commit — CAPTURE the body
            let mut body = String::new();
            req.as_reader().read_to_string(&mut body).unwrap();
            // the response parser opens metadata-location: keep it local+real
            let next_loc = md_loc.replace("00001-abc", "00002-x");
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "{next_loc}", "config": {{}}}}"#
            )));
            body
        });

        let client = CatalogClient::new(
            &format!("http://{addr}"),
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let st = client
            .write_table_open(
                &["analytics"],
                "events",
                &[("id".into(), crate::catalog::metadata::IcebergType::Long)],
            )
            .unwrap();
        let deleted = vec![crate::snapshot_write::DeletedDataFile {
            file_path: data_path.clone(),
            record_count: 3,
            file_size_in_bytes: 4096,
        }];
        let (new_loc, _snap) = client
            .commit_append(&st, &["analytics"], "events", &[], &deleted, 3)
            .expect("overwrite commit");
        assert!(new_loc.contains("00002-x.metadata.json"));

        let body = handle.join().unwrap();
        let request: serde_json::Value = serde_json::from_str(&body).unwrap();
        let requirements = request["requirements"].as_array().unwrap();
        assert!(requirements.contains(
            &serde_json::json!({"type":"assert-current-schema-id", "current-schema-id":0})
        ));
        assert!(requirements
            .contains(&serde_json::json!({"type":"assert-default-spec-id", "default-spec-id":0})));
        assert!(
            body.contains(r#""operation":"overwrite""#)
                || body.contains(r#""operation": "overwrite""#),
            "commit body must say overwrite: {body}"
        );
        // the DELETED entry itself lives in the manifest avro the commit
        // wrote; verify it parses back with the deleted path + counts
        let snap_id: i64 = {
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            v["updates"][0]["snapshot"]["snapshot-id"].as_i64().unwrap()
        };
        let list_file = std::fs::read_dir(dir.path().join("metadata"))
            .unwrap()
            .filter_map(std::result::Result::ok)
            .map(|e| e.path())
            .find(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with(&format!("snap-{snap_id}-")))
            })
            .expect("commit's manifest-list written to the store");
        let list =
            crate::manifest::parse_manifest_list(&std::fs::read(&list_file).unwrap()).unwrap();
        // the carried manifest is REWRITTEN in place (deleted entry flips
        // there); a deletion-only commit writes no new data manifest
        assert_eq!(list.len(), 1, "rewritten carried manifest only: {list:?}");
        assert_eq!(list[0].deleted_files_count, Some(1));
        let manifest_rel = list[0]
            .manifest_path
            .trim_start_matches(&format!("{location}/"));
        let entries =
            crate::manifest::parse_manifest(&std::fs::read(dir.path().join(manifest_rel)).unwrap())
                .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].status,
            crate::manifest::ManifestEntryStatus::Deleted
        );
        assert_eq!(entries[0].data_file.file_path, data_path);
        assert_eq!(entries[0].data_file.record_count, 3);
        assert_eq!(entries[0].data_file.file_size_in_bytes, 4096);
    }

    /// Lost-update protection: if the deleted file is NOT live in the
    /// fresh base (a concurrent writer removed/rewrote it), the commit
    /// aborts BEFORE any commit request is sent.
    #[test]
    fn overwrite_aborts_when_deleted_file_not_live() {
        let dir = tempfile::tempdir().unwrap();
        // fixture WITHOUT the data file: the base's live set is empty
        let (location, _data_path) = overwrite_fixture(dir.path(), false);
        let md_loc = overwrite_metadata_file(dir.path(), &location);

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap(); // config
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap(); // loadTable (write_table_open)
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap(); // loadTable (commit_append)
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            // NO commit request may arrive
            if let Ok(Some(extra)) = server.recv_timeout(std::time::Duration::from_secs(1)) {
                panic!(
                    "commit must abort before any commit request; got {}",
                    extra.url()
                );
            }
        });

        let client = CatalogClient::new(
            &format!("http://{addr}"),
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap();
        let st = client
            .write_table_open(
                &["analytics"],
                "events",
                &[("id".into(), crate::catalog::metadata::IcebergType::Long)],
            )
            .unwrap();
        let deleted = vec![crate::snapshot_write::DeletedDataFile {
            file_path: format!("{location}/data/000-0.parquet"),
            record_count: 3,
            file_size_in_bytes: 4096,
        }];
        let err = client
            .commit_append(&st, &["analytics"], "events", &[], &deleted, 3)
            .expect_err("must abort");
        let msg = err.to_string();
        assert!(
            msg.contains("no longer live") || msg.contains("conflict"),
            "abort must name the conflict: {msg}"
        );
        handle.join().unwrap();
    }

    fn check_rejected_overwrite(source_snapshot: i64, expected_posts: usize) {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let metadata = overwrite_metadata_file(dir.path(), &location);
        let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr());
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            let mut posts = 0;
            for req in listener.incoming_requests() {
                let response = if req.method() == &tiny_http::Method::Post {
                    posts += 1;
                    tiny_http::Response::from_string(
                        r#"{"error":{"type":"CommitFailedException","message":"stale ref"}}"#,
                    )
                    .with_status_code(409)
                } else if req.url().contains("/v1/config") {
                    tiny_http::Response::from_string(r#"{"defaults":{},"overrides":{}}"#)
                } else {
                    tiny_http::Response::from_string(
                        serde_json::json!({"metadata-location": metadata}).to_string(),
                    )
                };
                req.respond(response).unwrap();
            }
            posts
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        let mut state = client.write_table_open(&["ns"], "t", &[]).unwrap();
        state.base_snapshot_id = Some(source_snapshot);
        let deleted = [crate::snapshot_write::DeletedDataFile {
            file_path: data_path,
            record_count: 3,
            file_size_in_bytes: 4096,
        }];
        let result = client.commit_append(&state, &["ns"], "t", &[], &deleted, 3);
        server.unblock();
        assert_eq!(worker.join().unwrap(), expected_posts);
        assert!(matches!(
            result,
            Err(crate::storage::StorageError::Conflict(_))
        ));
    }

    /// The write session opens only for columns whose local type equals the
    /// table's current field type: a data file carries the local type under
    /// the table's field id, and a mismatch is a file Iceberg may refuse to
    /// read. Equal types (decimal precision and scale included) open; a
    /// narrower or different type is refused with both types named.
    #[test]
    fn write_table_open_refuses_a_type_the_table_does_not_have() {
        use crate::catalog::metadata::IcebergType;
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let metadata = overwrite_metadata_file(dir.path(), &location);
        let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr());
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            for req in listener.incoming_requests() {
                let response = if req.url().contains("/v1/config") {
                    tiny_http::Response::from_string(r#"{"defaults":{},"overrides":{}}"#)
                } else {
                    tiny_http::Response::from_string(
                        serde_json::json!({"metadata-location": metadata}).to_string(),
                    )
                };
                req.respond(response).unwrap();
            }
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        // the fixture's schema is `id long`
        let opened =
            client.write_table_open(&["ns"], "t", &[("id".to_string(), IcebergType::Long)]);
        if let Err(e) = &opened {
            panic!("an equal type must open the write session: {e}");
        }
        let narrowed =
            client.write_table_open(&["ns"], "t", &[("id".to_string(), IcebergType::Int)]);
        server.unblock();
        worker.join().unwrap();
        let msg = match narrowed {
            Err(crate::storage::StorageError::Config(m)) => m,
            Err(other) => panic!("expected a Config refusal, got {other}"),
            Ok(_) => panic!("a narrowed type opened a write session"),
        };
        assert!(
            msg.contains("column id of table t has type Long in its current schema; the definition writes Int"),
            "{msg}"
        );
    }

    /// `IMPORT FOREIGN SCHEMA` maps a `fixed(n)` field to `bytea`, whose local
    /// Iceberg type is `binary`; the writer emits `BYTE_ARRAY` for it, which a
    /// fixed-length field may not accept, so the strict rule refuses even the
    /// import-produced definition and names both types. A local `fixed(n)`
    /// type opens.
    #[test]
    fn write_table_open_refuses_binary_for_a_fixed_field() {
        use crate::catalog::metadata::IcebergType;
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let metadata = metadata_file_with_fields(
            dir.path(),
            &location,
            r#"{"id": 1, "name": "f", "required": false, "type": "fixed[16]"}"#,
        );
        let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr());
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            for req in listener.incoming_requests() {
                let response = if req.url().contains("/v1/config") {
                    tiny_http::Response::from_string(r#"{"defaults":{},"overrides":{}}"#)
                } else {
                    tiny_http::Response::from_string(
                        serde_json::json!({"metadata-location": metadata}).to_string(),
                    )
                };
                req.respond(response).unwrap();
            }
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        let imported =
            client.write_table_open(&["ns"], "t", &[("f".to_string(), IcebergType::Binary)]);
        let exact =
            client.write_table_open(&["ns"], "t", &[("f".to_string(), IcebergType::Fixed(16))]);
        server.unblock();
        worker.join().unwrap();
        assert!(
            exact.is_ok(),
            "a fixed(16) local type must open the write session"
        );
        let msg = match imported {
            Err(crate::storage::StorageError::Config(m)) => m,
            Err(other) => panic!("expected a Config refusal, got {other}"),
            Ok(_) => panic!("binary opened a write session for a fixed(16) field"),
        };
        assert!(
            msg.contains("column f of table t has type Fixed(16) in its current schema; the definition writes Binary"),
            "{msg}"
        );
    }

    #[test]
    fn overwrite_requires_its_original_base_even_when_file_survives() {
        // Snapshot 42 still contains the source file selected at snapshot 41.
        check_rejected_overwrite(41, 0);
    }

    #[test]
    fn overwrite_does_not_resubmit_on_catalog_cas_conflict() {
        // The base still matches during planning. The conflict occurs at POST.
        check_rejected_overwrite(42, 1);
    }

    // ---------------------------------------------------------------- §4.3.1
    /// A metadata file whose `main` (here: the current snapshot) carries a
    /// second snapshot with `carrier_summary` on top of the fixture's base.
    fn marker_metadata_file(
        dir: &std::path::Path,
        location: &str,
        carrier_summary: &serde_json::Value,
    ) -> String {
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
                "location": "{location}",
                "last-sequence-number": 2,
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "{location}/metadata/snap.avro",
                      "summary": {{"operation": "append"}}}},
                    {{"snapshot-id": 43, "timestamp-ms": 1712345679000,
                      "parent-snapshot-id": 42,
                      "manifest-list": "{location}/metadata/snap43.avro",
                      "summary": {carrier_summary}}}
                ],
                "current-snapshot-id": 43
            }}"#
        );
        let md_file = dir.join("metadata").join("00001-abc.metadata.json");
        std::fs::write(&md_file, metadata_json).unwrap();
        // the carrier's manifest list: the base's, so a commit that goes
        // ahead on top of it can read it
        std::fs::copy(
            dir.join("metadata").join("snap.avro"),
            dir.join("metadata").join("snap43.avro"),
        )
        .unwrap();
        format!("file://{}", md_file.display())
    }

    fn marker_client(addr: &str) -> CatalogClient {
        CatalogClient::new(
            &format!("http://{addr}"),
            "wh",
            "",
            &S3ClientOptions::default(),
        )
        .unwrap()
    }

    /// config → loadTable(open) → loadTable(commit attempt) are answered with
    /// `md_loc`; returns whether ANY further request (a commit POST) arrived.
    fn serve_marker_base(
        server: tiny_http::Server,
        md_loc: String,
    ) -> std::thread::JoinHandle<bool> {
        std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            server
                .recv_timeout(std::time::Duration::from_millis(750))
                .ok()
                .flatten()
                .is_some()
        })
    }

    fn marker_table_open(client: &CatalogClient) -> TableWriteState {
        client
            .write_table_open(
                &["analytics"],
                "events",
                &[("id".into(), crate::catalog::metadata::IcebergType::Long)],
            )
            .unwrap()
    }

    /// Spec 15 §4.3.1 rule 2: a marked append stamps the operation id, the
    /// input digest and the segment ids on the snapshot it commits.
    #[test]
    fn marked_append_stamps_the_operation_marker() {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let md_loc = overwrite_metadata_file(dir.path(), &location);
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            let mut req = server.recv().unwrap();
            let mut body = String::new();
            req.as_reader().read_to_string(&mut body).unwrap();
            let next_loc = md_loc.replace("00001-abc", "00002-x");
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "{next_loc}", "config": {{}}}}"#
            )));
            body
        });
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [7; 32],
            vec![2, 1],
            "ledger-a".into(),
        );
        let new_file = crate::snapshot_write::NewDataFile {
            file_path: data_path.clone(),
            record_count: 3,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let outcome = client
            .commit_append_marked(
                &st,
                &["analytics"],
                "events",
                &[new_file],
                &[],
                MarkedCommit {
                    retries: 1,
                    marker: Some(&marker),
                },
            )
            .unwrap();
        let AppendOutcome::Committed(_, snapshot_id) = outcome else {
            panic!("expected a fresh commit, got {outcome:?}");
        };
        let body = handle.join().unwrap();
        let request: serde_json::Value = serde_json::from_str(&body).unwrap();
        let summary = &request["updates"][0]["snapshot"]["summary"];
        assert_eq!(
            summary["pgdatalake.operation-id"],
            marker.operation_id.to_string()
        );
        assert_eq!(
            summary["pgdatalake.input-sha256"],
            crate::catalog::publication::hex_digest([7; 32])
        );
        assert_eq!(summary["pgdatalake.segment-ids"], "1,2");
        assert_eq!(summary["pgdatalake.ledger-id"], "ledger-a");
        assert_eq!(
            request["updates"][0]["snapshot"]["snapshot-id"],
            snapshot_id
        );
    }

    /// Spec 15 §4.3.1 rule 3, the blocker case: the base the assertion would
    /// be derived from already carries this exact operation — found on the
    /// FIRST attempt, with no Conflict and no commit POST.
    #[test]
    fn marked_append_finds_its_own_carrier_before_committing() {
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [9; 32],
            vec![1, 2],
            "ledger-a".into(),
        );
        let digest = crate::catalog::publication::hex_digest([9; 32]);
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({
                "operation": "append",
                "pgdatalake.operation-id": marker.operation_id.to_string(),
                "pgdatalake.input-sha256": digest,
                "pgdatalake.segment-ids": "1,2",
                "pgdatalake.ledger-id": "ledger-a",
            }),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_handle = serve_marker_base(server, md_loc);
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let outcome = client
            .commit_append_marked(
                &st,
                &["analytics"],
                "events",
                &[],
                &[],
                MarkedCommit {
                    retries: 1,
                    marker: Some(&marker),
                },
            )
            .unwrap();
        assert_eq!(outcome, AppendOutcome::AlreadyCommitted(43));
        let saw_post = server_handle.join().unwrap();
        assert!(
            !saw_post,
            "no commit POST may be made once the carrier is found"
        );
    }

    /// Rule 3: a concurrent publisher covered part of the set — the base
    /// carries one of our segment ids under another operation.
    #[test]
    fn marked_append_reports_overlap_and_makes_no_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [9; 32],
            vec![1, 2],
            "ledger-a".into(),
        );
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({
                "operation": "append",
                "pgdatalake.operation-id": uuid::Uuid::from_u128(77).to_string(),
                "pgdatalake.input-sha256": crate::catalog::publication::hex_digest([1; 32]),
                "pgdatalake.segment-ids": "2,9",
                "pgdatalake.ledger-id": "ledger-a",
            }),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_handle = serve_marker_base(server, md_loc);
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let outcome = client
            .commit_append_marked(
                &st,
                &["analytics"],
                "events",
                &[],
                &[],
                MarkedCommit {
                    retries: 1,
                    marker: Some(&marker),
                },
            )
            .unwrap();
        assert_eq!(outcome, AppendOutcome::Overlap(43));
        assert!(!server_handle.join().unwrap());
    }

    /// Spec 15 §4.3.2: a bound-transport carrier on the freshly loaded
    /// base refuses the marked commit — the per-attempt half of the refusal,
    /// which closes the Conflict-replan window — and no POST is made.
    #[test]
    fn marked_append_refuses_a_certified_target_on_its_base() {
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [9; 32],
            vec![1, 2],
            "ledger-a".into(),
        );
        // stamped the way the bound transport stamps: both digest keys, no
        // ledger id — NOT a legacy carrier, whatever ids it lists
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({
                "operation": "append",
                "pgdatalake.operation-id": uuid::Uuid::from_u128(77).to_string(),
                "pgdatalake.input-sha256": crate::catalog::publication::hex_digest([1; 32]),
            }),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_handle = serve_marker_base(server, md_loc);
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let outcome = client.commit_append_marked(
            &st,
            &["analytics"],
            "events",
            &[],
            &[],
            MarkedCommit {
                retries: 2,
                marker: Some(&marker),
            },
        );
        let message = outcome
            .expect_err("a certified target on the base must refuse the commit")
            .to_string();
        assert!(
            message.contains("the table carries certified publications"),
            "{message}"
        );
        assert!(!server_handle.join().unwrap());
    }

    /// Rule 3: an operation id match WITHOUT the input digest is unresolved
    /// — refused, never adopted, never re-committed.
    #[test]
    fn marked_append_refuses_an_id_only_match() {
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [9; 32],
            vec![1, 2],
            "ledger-a".into(),
        );
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({
                "operation": "append",
                "pgdatalake.operation-id": marker.operation_id.to_string(),
                "pgdatalake.input-sha256": crate::catalog::publication::hex_digest([3; 32]),
                "pgdatalake.segment-ids": "1,2",
                "pgdatalake.ledger-id": "ledger-a",
            }),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_handle = serve_marker_base(server, md_loc);
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let outcome = client.commit_append_marked(
            &st,
            &["analytics"],
            "events",
            &[],
            &[],
            MarkedCommit {
                retries: 1,
                marker: Some(&marker),
            },
        );
        let message = outcome
            .expect_err("an id-only match must be refused")
            .to_string();
        assert!(
            message.contains("without the matching input digest"),
            "{message}"
        );
        assert!(!server_handle.join().unwrap());
    }

    /// The ledger scopes the marker: another ledger's carrier that lists
    /// one of OUR segment ids (ids are ledger-local) is not ours — no
    /// Overlap, no `AlreadyCommitted` — so this ledger commits its own
    /// snapshot, carrying its own ledger id.
    #[test]
    fn another_ledgers_carrier_with_overlapping_ids_is_not_ours() {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let marker = crate::catalog::publication::LegacyMarker::from_digest(
            [9; 32],
            vec![1, 2],
            "ledger-a".into(),
        );
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({
                "operation": "append",
                "pgdatalake.operation-id": marker.operation_id.to_string(),
                "pgdatalake.input-sha256": crate::catalog::publication::hex_digest([9; 32]),
                "pgdatalake.segment-ids": "1,2",
                "pgdatalake.ledger-id": "ledger-b",
            }),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            let mut req = server.recv().unwrap(); // the commit POST goes ahead
            let mut body = String::new();
            req.as_reader().read_to_string(&mut body).unwrap();
            let next_loc = md_loc.replace("00001-abc", "00002-x");
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "{next_loc}", "config": {{}}}}"#
            )));
            body
        });
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let new_file = crate::snapshot_write::NewDataFile {
            file_path: data_path.clone(),
            record_count: 3,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let outcome = client
            .commit_append_marked(
                &st,
                &["analytics"],
                "events",
                &[new_file],
                &[],
                MarkedCommit {
                    retries: 1,
                    marker: Some(&marker),
                },
            )
            .unwrap();
        assert!(
            matches!(outcome, AppendOutcome::Committed(_, _)),
            "{outcome:?}"
        );
        let body = handle.join().unwrap();
        assert!(
            body.contains(r#""pgdatalake.ledger-id":"ledger-a""#),
            "{body}"
        );
    }

    /// An unmarked append is untouched by the marker machinery: no keys on
    /// the snapshot, the tuple return, and the plain outcome mapping.
    #[test]
    fn unmarked_append_commits_without_marker_keys() {
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let md_loc = overwrite_metadata_file(dir.path(), &location);
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
            let resp_body = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body.clone()));
            let req = server.recv().unwrap();
            let _ = req.respond(tiny_http::Response::from_string(resp_body));
            let mut req = server.recv().unwrap();
            let mut body = String::new();
            req.as_reader().read_to_string(&mut body).unwrap();
            let next_loc = md_loc.replace("00001-abc", "00002-x");
            let _ = req.respond(tiny_http::Response::from_string(format!(
                r#"{{"metadata-location": "{next_loc}", "config": {{}}}}"#
            )));
            body
        });
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let new_file = crate::snapshot_write::NewDataFile {
            file_path: data_path.clone(),
            record_count: 3,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let (new_loc, _snap) = client
            .commit_append(&st, &["analytics"], "events", &[new_file], &[], 1)
            .unwrap();
        assert!(new_loc.contains("00002-x.metadata.json"));
        let body = handle.join().unwrap();
        assert!(
            !body.contains("pgdatalake."),
            "unmarked commits carry no marker keys: {body}"
        );
    }
}
