//! The host's client of one catalog (specs/lakehouse/03-catalog.md §2):
//! table creation, appends, copy-on-write commits and planner statistics.
//!
//! Finding, loading and planning a table is the Reader's `table_reader`,
//! which holds the REST handle and the storage options. Credentialed
//! `OAuth2` providers plug in via `TokenProvider`; the FFI face (ffi.rs)
//! wraps this with panic-free boundaries.

use crate::catalog::commit::CommitCatalog as _;
use crate::catalog::publication::{REWRITE_KEY, REWRITE_LIST, REWRITE_OUTPUTS};
use crate::catalog::rest::TokenProvider;
use crate::scan::{ScanPlan, ScanPredicate};
use crate::storage::S3Options;
use crate::table_reader::{StatisticsWalk, TableReader};

// Keep the original import path for integration clients.
pub use crate::storage::S3ClientOptions;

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
    /// The columns of the table that the definition lacks. A file written anew
    /// from the definition would lose their values.
    pub(crate) undeclared: Vec<String>,
    /// How a read finds the table's columns in its files. A statement that
    /// copies rows of such a file finds them in the same way.
    pub(crate) read_columns: std::collections::BTreeMap<String, crate::parquet::SchemaColumn>,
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

/// The host's client of one catalog: the writes, over the Reader's
/// `TableReader`, which finds, loads and plans tables.
pub struct CatalogClient {
    tables: TableReader,
}

/// Commit knobs for [`CatalogClient::commit_append_marked`]: the bounded
/// re-plan budget and, for a legacy publish, the operation marker (spec 15
/// §4.3.1).
#[derive(Clone, Copy, Debug)]
pub struct MarkedCommit<'a> {
    pub retries: u32,
    pub marker: Option<&'a crate::catalog::publication::LegacyMarker>,
    pub reserved: Option<Reserved>,
}

/// The id of a snapshot not committed yet, and the only parent it may have.
/// The caller records the id before it commits.
#[derive(Clone, Copy, Debug)]
pub struct Reserved {
    pub id: i64,
    pub parent: i64,
}

/// A collision-resistant positive snapshot id (entropy + time), NOT
/// sequence-derived (two writers can share a seq).
fn new_snapshot_id() -> i64 {
    let u = uuid::Uuid::new_v4().as_u128();
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    ((ms << 20) | ((u >> 44) & 0xF_FFFF) as i64) & i64::MAX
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
        /// The default sort order the outputs follow. A sorted rewrite may
        /// keep or raise the file count, which a binpack must lower.
        sort_order: Option<i64>,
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
    /// A session on the catalog at `endpoint` for `warehouse`, authorized by
    /// `token`.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when `token` is a malformed signing
    /// credential or the catalog's HTTP client cannot be created.
    pub fn new(
        endpoint: &str,
        warehouse: &str,
        token: &str,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, crate::storage::StorageError> {
        TableReader::new(endpoint, warehouse, token, s3_client).map(|tables| Self { tables })
    }

    /// A session on the catalog at `endpoint` for `warehouse`, with bearer
    /// tokens from `tokens`.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when the catalog's HTTP client cannot be
    /// created.
    pub fn with_provider(
        endpoint: &str,
        warehouse: &str,
        tokens: Box<dyn TokenProvider>,
        s3_client: &S3ClientOptions,
    ) -> Result<Self, crate::storage::StorageError> {
        TableReader::with_provider(endpoint, warehouse, tokens, s3_client)
            .map(|tables| Self { tables })
    }

    /// Plan a scan of the table's snapshot that `selector` names. Returns the
    /// plan, the effective storage options (needed later to open task files)
    /// and the schema.
    ///
    /// # Errors
    ///
    /// Returns the `StorageError` of the first step that fails: the catalog's
    /// configuration or table load, the selection of a snapshot by `selector`,
    /// the read or decoding of the metadata, the manifest list or a manifest,
    /// or the resolution of the table's current schema.
    pub fn scan_table(
        &self,
        namespace: &[&str],
        table: &str,
        predicate: Option<&ScanPredicate>,
        selector: Option<&crate::catalog::metadata::SnapshotSelector>,
    ) -> Result<(ScanPlan, S3Options, crate::catalog::metadata::Schema), crate::storage::StorageError>
    {
        self.tables
            .scan_table(namespace, table, predicate, selector)
    }

    /// Open write state for a managed append (M2 slice 27b): config ->
    /// loadTable -> metadata.json, resolving the table's identity (uuid,
    /// base snapshot, location, partition spec) and the current schema's
    /// field-ids by column name (the manifest metric maps are keyed by
    /// field id, so the write schema must map onto the table's schema).
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when the catalog's configuration or the
    /// table cannot be loaded, when the table has no current schema, or when a
    /// column of `columns` is absent from that schema or has another type in
    /// it. Returns `StorageError::UnsupportedTable` when the table is format
    /// version 3, partitioned or to be encrypted, or when `columns` lacks a
    /// column that it requires. Returns the storage error unchanged when the
    /// metadata file cannot be opened, read or decoded.
    pub fn write_table_open(
        &self,
        namespace: &[&str],
        table: &str,
        columns: &[(String, crate::catalog::metadata::IcebergType)],
    ) -> Result<TableWriteState, crate::storage::StorageError> {
        let cfg = self
            .tables
            .catalog()
            .fetch_config(Some(self.tables.warehouse()))
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        let lt = self
            .tables
            .catalog()
            .load_table(namespace, table)
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        // A write's fresh answer that moved past a kept one (another engine
        // committed): no scan of this instance plans from the kept one again,
        // so a copy-on-write statement retried after its conflict reads the
        // write's base (spec 23 §4).
        self.tables
            .saw_pointer(namespace, table, &lt.metadata_location);
        let s3 = self.tables.merged_storage(&cfg);
        let (io, key) = crate::scan::open_for(&lt.metadata_location, Some(&s3))?;
        let md = crate::storage::fetch_metadata(&io, &key)?;
        // writer capability gates (13-implementation-review blocker #2:
        // "Initially allow only write formats and unpartitioned schemas
        // the writer can actually emit")
        match md.format_version {
            crate::catalog::metadata::FormatVersion::V2 => {}
            crate::catalog::metadata::FormatVersion::V3 => {
                return Err(crate::storage::StorageError::UnsupportedTable(format!(
                    "write path: table {table} is format-version V3; this writer emits v2"
                )));
            }
        }
        if let Some(spec) = md
            .default_partition_spec_id
            .and_then(|id| md.partition_spec(id))
        {
            if !spec.fields.is_empty() {
                return Err(crate::storage::StorageError::UnsupportedTable(format!(
                    "write path: table {table} is partitioned; this writer emits unpartitioned tables only"
                )));
            }
        }
        if crate::catalog::commit::wants_encryption(&md) {
            return Err(crate::storage::StorageError::UnsupportedTable(format!(
                "write path: table {table} sets {}; this writer does not encrypt files",
                crate::catalog::commit::ENCRYPTION_KEY
            )));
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
        // By name: a column that was dropped and added again under its name
        // counts as declared. Its old values are not in the table any more.
        let declared: std::collections::BTreeSet<i64> = field_ids.values().copied().collect();
        let undeclared = || schema.fields.iter().filter(|f| !declared.contains(&f.id));
        // Every file has to hold a required column. One without it makes each
        // later read of the column fail.
        if let Some(field) = undeclared().find(|f| f.required) {
            return Err(crate::storage::StorageError::UnsupportedTable(format!(
                "write path: table {table} has the required column {}, which the definition lacks",
                field.name
            )));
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
            undeclared: undeclared().map(|f| f.name.clone()).collect(),
            read_columns: crate::read_binding::column_schema_map(schema),
        })
    }

    /// Refuses a staged append without files or a usable manifest budget, and
    /// a file outside the table's data directory, repeated, or without rows
    /// or bytes.
    fn check_staged_inputs(
        st: &TableWriteState,
        new_files: &[crate::snapshot_write::NewDataFile],
        (max_bytes, timeout): (u64, std::time::Duration),
    ) -> Result<(), crate::storage::StorageError> {
        use crate::catalog::publication::scoped_object_location;
        use crate::storage::StorageError;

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
        Ok(())
    }

    /// The manifests of the base's list, read within the budget; refused
    /// when the list or one of them lies outside the bound table.
    fn staged_carried_manifests(
        st: &TableWriteState,
        base_list: Option<&str>,
        (max_bytes, timeout): (u64, std::time::Duration),
    ) -> Result<Vec<crate::manifest::ManifestListEntry>, crate::storage::StorageError> {
        use crate::catalog::publication::scoped_manifest_location;
        use crate::storage::StorageError;

        let Some(path) = base_list else {
            return Ok(Vec::new());
        };
        if !scoped_manifest_location(&st.location, path) {
            return Err(StorageError::Decode(
                "base manifest list is outside the bound table".into(),
            ));
        }
        let (io, key) = crate::scan::open_for(path, Some(&st.s3))?;
        let manifests =
            crate::manifest::parse_manifest_list(&io.get_bytes_bounded(&key, max_bytes, timeout)?)?;
        if manifests
            .iter()
            .any(|manifest| !scoped_manifest_location(&st.location, &manifest.manifest_path))
        {
            return Err(StorageError::Decode(
                "carried manifest is outside the bound table".into(),
            ));
        }
        Ok(manifests)
    }

    /// Build one staged append from a verified writer pin and create-only
    /// data files. The worker authorizes the returned bytes separately.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when `new_files` is empty, when the
    /// manifest budget is zero or unbounded, when a data file is outside the
    /// table's data directory, repeated or without rows or bytes, or when the
    /// catalog cannot load the table with its metadata. Returns
    /// `StorageError::Conflict` when the table is no longer the one `st` and
    /// `identity` pin, when the base's write head does not resolve or is not
    /// the snapshot of a `main` branch (a table with no snapshot and no ref
    /// passes this check), or when the catalog's route changed during
    /// preparation. Returns
    /// `StorageError::Decode` when the base manifest list or a carried manifest
    /// is outside the bound table. Returns the storage error unchanged when a
    /// manifest cannot be read within the budget or written.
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
        use crate::catalog::rest::RestError;
        use crate::snapshot_write::{write_table_snapshot, SnapshotParams};
        use crate::storage::{StorageError, StorageIo};

        let (max_bytes, _) = manifest_budget;
        Self::check_staged_inputs(st, new_files, manifest_budget)?;

        let map_error = |error| match error {
            RestError::Conflict(message) => StorageError::Conflict(message),
            other => StorageError::Config(other.to_string()),
        };
        let prefix = self.tables.catalog().current_prefix();
        let loaded = self
            .tables
            .catalog()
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
        let carried_manifests = Self::staged_carried_manifests(st, base_list, manifest_budget)?;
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
                    .map_or(0, |elapsed| {
                        i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
                    }),
                parent_snapshot_id: st.base_snapshot_id,
                last_sequence_number: st.last_sequence_number,
                schema_id: st.schema_id,
                partition_spec_id: spec_id,
                carried_manifests,
                deleted_files: Vec::new(),
            },
            &base,
            Some(max_bytes),
            None,
        )?;
        let prepared = self
            .tables
            .catalog()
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
    ///
    /// # Errors
    ///
    /// Fails as [`Self::commit_append_marked`] does for a commit without a
    /// marker: `StorageError::CertifiedTarget` is never returned. Without a
    /// marker the outcomes that name an operation cannot occur either; one of
    /// them would be a `StorageError::Config`.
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
                reserved: None,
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
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Conflict` when the fresh metadata is not the
    /// table `st` was opened on (another UUID or location) or has no
    /// resolvable write head, and `StorageError::Config` when the catalog
    /// cannot load the table. The metadata is the copy in the catalog's
    /// answer; only when the answer carries none is the stored copy read, and
    /// then its storage error is returned unchanged when it cannot be opened,
    /// read or decoded. The two copies are not compared here.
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
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when no snapshot in `main`'s ancestry
    /// carries the marker's operation, when more than one does, or when the
    /// carrier's input digest differs. Fails on the table load as
    /// [`Self::ledger_carriers`] does.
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

    /// Module 03, "the published base": the newest of `landed` and `base` by
    /// `main`'s ancestry, from one table load; 0 when one of `landed` is not
    /// in it.
    ///
    /// # Errors
    ///
    /// Fails on the table load as [`Self::ledger_carriers`] does.
    pub fn newest_snapshot(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        landed: &[i64],
        base: i64,
    ) -> Result<i64, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        Ok(crate::catalog::publication::newest_snapshot(
            &md, landed, base,
        ))
    }

    /// An id for the next snapshot if `parent` is the head of `main` now.
    ///
    /// # Errors
    ///
    /// Fails on the table load as [`Self::ledger_carriers`] does. A head other
    /// than `parent` is `Ok(None)`.
    pub fn reserve_snapshot(
        &self,
        st: &TableWriteState,
        namespace: &[&str],
        table: &str,
        parent: i64,
    ) -> Result<Option<Reserved>, crate::storage::StorageError> {
        let md = self.resolve_metadata(st, namespace, table)?;
        Ok((md.scan_head() == Some(parent)).then(|| Reserved {
            id: new_snapshot_id(),
            parent,
        }))
    }

    /// Spec 15 §4.3.2 (#201): is this table a certified publication target
    /// (a snapshot on `main`'s ancestry stamped by the bound transport)?
    ///
    /// # Errors
    ///
    /// Fails on the table load as [`Self::ledger_carriers`] does.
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
        let lt = self
            .tables
            .catalog()
            .load_table(namespace, table)
            .map_err(map)?;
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
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Conflict` when the table was replaced or moved in
    /// a way the commit cannot follow, or when the catalog still refuses the
    /// commit after the retries of `commit`. Returns
    /// `StorageError::CommitStateUnknown` when the catalog's answer does not
    /// show whether the commit landed, and `StorageError::CertifiedTarget` when
    /// `commit` carries a marker and a snapshot stamped by the bound transport
    /// is on `main`; without a marker that check is not made. Returns
    /// `StorageError::Config` for every other catalog error and for a manifest
    /// that cannot be read, built or written; an append whose table has another
    /// current schema or a partitioned spec by the time the snapshot is
    /// assembled is refused there and is a `StorageError::Config` too, not a
    /// conflict. Returns the storage error unchanged when the table's location
    /// cannot be opened.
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

    /// Refuses a legacy publish above a snapshot of the bound transport,
    /// then judges the marker against the base (spec 15 §4.3.1 and §4.3.2).
    fn check_marked_base(
        md: &crate::catalog::metadata::TableMetadata,
        marker: &crate::catalog::publication::LegacyMarker,
    ) -> Result<(), crate::catalog::rest::RestError> {
        use crate::catalog::rest::RestError;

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
        crate::catalog::publication::check_marker_on_base(md, marker)
    }

    /// What a commit builds on: the manifests of the base's list for an
    /// append, or the walk that finds the files an overwrite deletes.
    fn carried_or_overwrite<'a>(
        st: &TableWriteState,
        md: &crate::catalog::metadata::TableMetadata,
        io: &crate::storage::StorageIo,
        deleted: &'a [crate::snapshot_write::DeletedDataFile],
        replacement: bool,
    ) -> Result<
        (
            Vec<crate::manifest::ManifestListEntry>,
            Option<crate::snapshot_write::Overwrite<'a>>,
        ),
        crate::catalog::rest::RestError,
    > {
        use crate::catalog::rest::RestError;
        use crate::storage::StorageError;

        Ok(if deleted.is_empty() {
            let carried = match md.current_snapshot() {
                Some(snapshot) => {
                    let (cio, ckey) = crate::scan::open_for(&snapshot.manifest_list, Some(&st.s3))
                        .map_err(|e| RestError::Http(e.to_string()))?;
                    crate::manifest::parse_manifest_list(
                        &cio.get_bytes(&ckey)
                            .map_err(|e| RestError::Http(e.to_string()))?,
                    )
                    .map_err(|e| RestError::Http(e.to_string()))?
                }
                None => Vec::new(),
            };
            (carried, None)
        } else {
            let walk =
                crate::snapshot_write::Overwrite::plan(md, io, Some(&st.s3), deleted, replacement)
                    .map_err(|e| match e {
                        StorageError::Conflict(m) => RestError::Conflict(m),
                        other => RestError::Http(other.to_string()),
                    })?;
            (Vec::new(), Some(walk))
        })
    }

    /// Records a maintenance rewrite in the summary of its snapshot.
    fn stamp_replacement(
        written: &mut crate::snapshot_write::WrittenSnapshot,
        intent: CommitIntent<'_>,
    ) {
        if let CommitIntent::Replace {
            operation,
            input_bytes,
            output_digest,
            ..
        } = intent
        {
            let summary = &mut written.snapshot.summary;
            summary.insert("operation".into(), "replace".into());
            summary.insert(REWRITE_KEY.into(), operation.into());
            summary.insert(REWRITE_OUTPUTS.into(), output_digest.into());
            summary.insert(
                REWRITE_LIST.into(),
                crate::catalog::publication::hex_digest(written.manifest_list_digest),
            );
            summary.insert("removed-files-size".into(), input_bytes.to_string());
        }
    }

    /// What must still hold of the table for the snapshot to be added.
    fn write_requirements(
        st: &TableWriteState,
        md: &crate::catalog::metadata::TableMetadata,
        parent: Option<i64>,
    ) -> Vec<crate::catalog::commit::TableRequirement> {
        use crate::catalog::commit::TableRequirement;

        let mut requirements = vec![
            TableRequirement::AssertTableUUID {
                uuid: st.table_uuid,
            },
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
        requirements
    }

    /// The parent this attempt commits on, once the fresh base has passed
    /// every check the intent asks of it: the reserved parent, the base a
    /// replacement selected from, the marker, and for a copy-on-write commit
    /// the source snapshot and the definition its files were read under.
    fn attempt_parent(
        st: &TableWriteState,
        md: &crate::catalog::metadata::TableMetadata,
        intent: CommitIntent<'_>,
        copy_on_write: bool,
    ) -> Result<Option<i64>, crate::catalog::rest::RestError> {
        use crate::catalog::rest::RestError;

        let (marker, reserved) = match intent {
            CommitIntent::Write(c) => (c.marker, c.reserved),
            CommitIntent::Replace { .. } => (None, None),
        };
        let parent = st
            .refreshed_head(md)
            .map_err(|e| RestError::Conflict(e.into()))?;
        if reserved.is_some_and(|r| parent != Some(r.parent)) {
            return Err(RestError::Conflict(
                "another writer moved the table after this commit was prepared".into(),
            ));
        }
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
            Self::check_marked_base(md, marker)?;
        }
        // Set since the writer opened the table, which refuses it.
        if crate::catalog::commit::wants_encryption(md) {
            return Err(RestError::Conflict(
                "the table is to be encrypted since this write began".into(),
            ));
        }
        if copy_on_write
            && (parent != st.base_snapshot_id
                || md.format_version != crate::catalog::metadata::FormatVersion::V2
                || Some(md.current_schema_id) != st.schema_id
                || md.default_partition_spec_id.unwrap_or(0) != st.partition_spec_id)
        {
            return Err(RestError::Conflict(
                "copy-on-write source snapshot or table definition changed".into(),
            ));
        }
        Ok(parent)
    }

    /// How the commit ended, as its caller reads it.
    fn commit_outcome(
        landed: Result<(String, i64), crate::catalog::rest::RestError>,
    ) -> Result<AppendOutcome, crate::storage::StorageError> {
        use crate::catalog::rest::RestError;
        use crate::storage::StorageError;

        match landed {
            Ok((location, id)) => Ok(AppendOutcome::Committed(location, id)),
            Err(RestError::AlreadyCommitted(id)) => Ok(AppendOutcome::AlreadyCommitted(id)),
            Err(RestError::SegmentOverlap(id)) => Ok(AppendOutcome::Overlap(id)),
            Err(e) => Err(match e {
                RestError::Conflict(m) => StorageError::Conflict(m),
                RestError::CommitStateUnknown(m) => StorageError::CommitStateUnknown(m),
                RestError::CertifiedTarget(m) => StorageError::CertifiedTarget(m),
                other => StorageError::Config(other.to_string()),
            }),
        }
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

        let (retries, marker, reserved) = match intent {
            CommitIntent::Write(c) => (c.retries, c.marker, c.reserved),
            CommitIntent::Replace { sort_order, .. } => {
                if sort_order.is_some() {
                    if deleted.is_empty() || new_files.is_empty() {
                        return Err(StorageError::Config(
                            "a sorted rewrite needs inputs and outputs".into(),
                        ));
                    }
                } else if deleted.len() <= new_files.len() || new_files.is_empty() {
                    return Err(StorageError::Config(
                        "binpack must reduce the file count".into(),
                    ));
                }
                (0, None, None)
            }
        };
        let loc = crate::storage::parse_location(&st.location)?;
        let io = crate::storage::StorageIo::open(&loc, Some(&st.s3))?;

        let landed = self.tables.catalog().commit_with_retry(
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
                let parent = Self::attempt_parent(st, md, intent, !deleted.is_empty())?;
                let base_seq = md.last_sequence_number;
                // Carry exactly the list checked for liveness. A retry
                // has its own fresh base and no evidence from this one.
                let (carried, overwrite) = Self::carried_or_overwrite(
                    st,
                    md,
                    &io,
                    deleted,
                    matches!(intent, CommitIntent::Replace { .. }),
                )?;

                let snapshot_id = reserved.map_or_else(new_snapshot_id, |r| r.id);

                let mut written = crate::snapshot_write::write_table_snapshot(
                    &io,
                    &st.location,
                    new_files,
                    crate::snapshot_write::SnapshotParams {
                        snapshot_id,
                        timestamp_ms: std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX)),
                        parent_snapshot_id: parent,
                        last_sequence_number: base_seq,
                        schema_id: st.schema_id,
                        partition_spec_id: st.partition_spec_id,
                        carried_manifests: carried,
                        deleted_files: deleted.to_vec(),
                    },
                    md,
                    None,
                    overwrite,
                )
                .map_err(|e| RestError::Http(e.to_string()))?;
                if let Some(marker) = marker {
                    marker.stamp(&mut written.snapshot);
                }
                Self::stamp_replacement(&mut written, intent);
                let updates = vec![
                    TableUpdate::AddSnapshot {
                        snapshot: written.snapshot.clone(),
                    },
                    TableUpdate::advance_main(md, snapshot_id),
                ];
                let mut requirements = Self::write_requirements(st, md, parent);
                if let CommitIntent::Replace {
                    sort_order: Some(id),
                    ..
                } = intent
                {
                    requirements.push(TableRequirement::AssertDefaultSortOrderId {
                        default_sort_order_id: id,
                    });
                }
                Ok((requirements, updates))
            },
            if deleted.is_empty() && reserved.is_none() {
                retries
            } else {
                0
            },
            std::time::Duration::from_millis(50),
        );
        Self::commit_outcome(landed)
    }

    /// Create the remote Iceberg table (managed CREATE, slice 27c):
    /// namespace created if missing, then createTable with a schema built
    /// from the column list (field ids 1..n, all optional columns —
    /// Postgres-side constraints are enforced locally). Returns the
    /// metadata-location the server generated.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Conflict` when the table already exists. Returns
    /// `StorageError::Config` when the catalog's configuration cannot be
    /// loaded, when the namespace cannot be created for a reason other than
    /// existing, or when the catalog refuses the table or answers without a
    /// decodable result.
    pub fn create_table(
        &self,
        namespace: &[&str],
        table: &str,
        columns: &[(String, crate::catalog::metadata::IcebergType)],
    ) -> Result<String, crate::storage::StorageError> {
        use crate::catalog::metadata::{Field, IcebergTypeMarker, Schema};
        let cfg = self
            .tables
            .catalog()
            .fetch_config(Some(self.tables.warehouse()))
            .map_err(|e| crate::storage::StorageError::Config(e.to_string()))?;
        let _ = cfg;
        // namespace upsert (REST: create + tolerate already-exists 409)
        if let Err(e) = self.tables.catalog().create_namespace(namespace) {
            match e {
                crate::catalog::rest::RestError::Conflict(_) => {}
                other => return Err(crate::storage::StorageError::Config(other.to_string())),
            }
        }
        let fields = columns
            .iter()
            .zip(1_i64..)
            .map(|((name, ty), id)| Field {
                id,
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
            .tables
            .catalog()
            .create_table(namespace, table, &schema)
            .map_err(|e| match e {
                crate::catalog::rest::RestError::Conflict(m) => {
                    crate::storage::StorageError::Conflict(m)
                }
                other => crate::storage::StorageError::Config(other.to_string()),
            })?;
        Ok(resp.metadata_location)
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
        let known =
            |pointer: &str, table_uuid| crate::stats_head::lookup(&key, pointer, table_uuid);
        let walk = match self
            .tables
            .plan_statistics(namespace, table, selector, known)?
        {
            StatisticsWalk::Known(stats) => {
                self.tables.note_list(
                    namespace,
                    table,
                    &stats.metadata_location,
                    &stats.manifest_list,
                );
                return Ok((stats, true));
            }
            StatisticsWalk::Planned(walk) => walk,
        };
        walk.plan.validate_task_readers(false)?;
        let schema = walk.observation.schema()?;
        let stats = crate::stats_head::compose(
            &walk.plan,
            &schema,
            walk.pointer,
            walk.observation.table_uuid(),
            walk.observation.manifest_list(walk.plan.snapshot_id),
        );
        self.tables.note_list(
            namespace,
            table,
            &stats.metadata_location,
            &stats.manifest_list,
        );
        crate::stats_head::remember(&key, stats.clone());
        Ok((stats, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A table with one committed file, a second file written and not yet
    /// committed, and the pin of a writer on it.
    struct StagedTable {
        dir: tempfile::TempDir,
        location: String,
        io: crate::storage::StorageIo,
        files: Vec<crate::snapshot_write::NewDataFile>,
        base: crate::catalog::metadata::Snapshot,
        metadata: crate::catalog::metadata::TableMetadata,
        st: TableWriteState,
        identity: crate::catalog::publication::PublicationIdentity,
    }

    /// The metadata of a v2 unpartitioned table whose `main` is at `base`.
    fn staged_metadata(
        location: &str,
        base: &crate::catalog::metadata::Snapshot,
    ) -> crate::catalog::metadata::TableMetadata {
        use crate::catalog::metadata::{PartitionSpec, SnapshotRef, TableMetadata};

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
        metadata
    }

    fn staged_table() -> StagedTable {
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
        let metadata = staged_metadata(&location, &base);
        let st = TableWriteState {
            properties: std::collections::BTreeMap::new(),
            table_uuid: metadata.table_uuid,
            base_snapshot_id: Some(100),
            last_sequence_number: Some(1),
            undeclared: Vec::new(),
            base_manifest_list: Some(base.manifest_list.clone()),
            location: location.clone(),
            schema_id: Some(0),
            partition_spec_id: 0,
            s3: S3Options::default(),
            field_ids: std::collections::BTreeMap::new(),
            required_ids: std::collections::BTreeSet::new(),
            read_columns: std::collections::BTreeMap::new(),
        };
        let identity = PublicationIdentity {
            operation_id: uuid::Uuid::from_u128(2),
            table_uuid: metadata.table_uuid,
            input_digest: [7; 32],
        };
        StagedTable {
            dir,
            location,
            io,
            files,
            base,
            metadata,
            st,
            identity,
        }
    }

    /// A catalog that answers `loads` table loads with `metadata` in band.
    fn serve_loads(
        metadata: crate::catalog::metadata::TableMetadata,
        loads: usize,
    ) -> (String, std::thread::JoinHandle<()>) {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let worker = std::thread::spawn(move || {
            let body =
                serde_json::json!({"metadata-location": "", "metadata": metadata}).to_string();
            for _ in 0..loads {
                let req = server
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap()
                    .unwrap();
                assert_eq!(req.method(), &tiny_http::Method::Get);
                req.respond(tiny_http::Response::from_string(body.clone()))
                    .unwrap();
            }
        });
        (endpoint, worker)
    }

    /// TDD anchor (M1 slice 9): one client call walks the whole pipeline
    /// against an in-process mock catalog serving config + loadTable, with
    /// the metadata on a local store — no network beyond the loopback mock
    /// (doc 10 §1).
    #[test]
    fn prepares_real_manifests_without_publishing_or_rebasing() {
        let StagedTable {
            dir,
            location,
            io,
            files,
            base,
            metadata,
            mut st,
            identity,
        } = staged_table();
        let (endpoint, worker) = serve_loads(metadata, 3);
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

    /// The inputs are judged before the catalog is asked: the client here has
    /// no catalog to ask, so each refusal can only be the one named.
    #[test]
    fn a_staged_append_refuses_its_inputs_before_it_asks_the_catalog() {
        use crate::snapshot_write::NewDataFile;
        use crate::storage::StorageError;
        use std::time::Duration;

        let StagedTable {
            dir: _dir,
            location,
            files,
            st,
            identity,
            ..
        } = staged_table();
        let client =
            CatalogClient::new("http://127.0.0.1:1", "", "", &S3ClientOptions::default()).unwrap();
        let second = Duration::from_secs(1);
        let refusal = |files: &[NewDataFile], budget| match client.prepare_staged_append(
            &st,
            &["ns"],
            "t",
            files,
            identity,
            budget,
        ) {
            Err(StorageError::Config(message)) => message,
            Err(other) => panic!("expected a refused input, got {other:?}"),
            Ok(_) => panic!("a refused input was prepared"),
        };
        let unfunded = "staged append requires files and a manifest budget";
        assert_eq!(refusal(&[], (1 << 20, second)), unfunded);
        assert_eq!(refusal(&files[1..], (0, second)), unfunded);
        assert_eq!(refusal(&files[1..], (u64::MAX, second)), unfunded);
        assert_eq!(refusal(&files[1..], (1 << 20, Duration::ZERO)), unfunded);

        let good = files[1].clone();
        let invalid = "invalid staged append data file";
        let elsewhere = NewDataFile {
            file_path: format!("{location}/metadata/a.parquet"),
            ..good.clone()
        };
        let no_rows = NewDataFile {
            record_count: 0,
            ..good.clone()
        };
        let no_bytes = NewDataFile {
            file_size_in_bytes: 0,
            ..good.clone()
        };
        assert_eq!(refusal(&[elsewhere], (1 << 20, second)), invalid);
        assert_eq!(
            refusal(&[good.clone(), good.clone()], (1 << 20, second)),
            invalid
        );
        assert_eq!(refusal(&[no_rows], (1 << 20, second)), invalid);
        assert_eq!(refusal(&[no_bytes], (1 << 20, second)), invalid);
        // A bad file is refused even behind a good one.
        assert_eq!(
            refusal(
                &[
                    good.clone(),
                    NewDataFile {
                        record_count: -1,
                        ..good
                    }
                ],
                (1 << 20, second)
            ),
            invalid
        );
    }

    /// A base whose manifest list, or one manifest that list carries, lies
    /// outside the table is refused, and nothing is written for it.
    #[test]
    fn a_staged_append_refuses_manifests_outside_its_table() {
        use crate::storage::StorageError;

        let StagedTable {
            dir,
            location,
            io,
            files,
            base,
            metadata,
            mut st,
            identity,
        } = staged_table();
        let budget = (1 << 20, std::time::Duration::from_secs(3));
        let metadata_dir = dir.path().join("metadata");

        // The list names a manifest of another table.
        let key = base
            .manifest_list
            .strip_prefix(&format!("{location}/"))
            .unwrap();
        let mut entries =
            crate::manifest::parse_manifest_list(&io.get_bytes(key).unwrap()).unwrap();
        entries[0].manifest_path = "file:///another/metadata/m0.avro".into();
        let foreign = crate::manifest::encode::build_manifest_list_bytes(&entries).unwrap();
        std::fs::write(metadata_dir.join("snap-foreign.avro"), foreign).unwrap();
        let mut carrying = metadata.clone();
        carrying.snapshots[0].manifest_list = format!("{location}/metadata/snap-foreign.avro");
        st.base_manifest_list = Some(carrying.snapshots[0].manifest_list.clone());
        let before = std::fs::read_dir(&metadata_dir).unwrap().count();
        let (endpoint, worker) = serve_loads(carrying, 1);
        let client = CatalogClient::new(&endpoint, "", "", &S3ClientOptions::default()).unwrap();
        match client.prepare_staged_append(&st, &["ns"], "t", &files[1..], identity, budget) {
            Err(StorageError::Decode(message)) => {
                assert_eq!(message, "carried manifest is outside the bound table");
            }
            Err(other) => panic!("expected a refused manifest, got {other:?}"),
            Ok(_) => panic!("a foreign manifest was carried"),
        }
        worker.join().unwrap();
        assert_eq!(std::fs::read_dir(&metadata_dir).unwrap().count(), before);

        // The list itself is another table's.
        let mut outside = metadata;
        outside.snapshots[0].manifest_list = "file:///another/metadata/snap-1.avro".into();
        st.base_manifest_list = Some(outside.snapshots[0].manifest_list.clone());
        let (endpoint, worker) = serve_loads(outside, 1);
        let client = CatalogClient::new(&endpoint, "", "", &S3ClientOptions::default()).unwrap();
        match client.prepare_staged_append(&st, &["ns"], "t", &files[1..], identity, budget) {
            Err(StorageError::Decode(message)) => {
                assert_eq!(message, "base manifest list is outside the bound table");
            }
            Err(other) => panic!("expected a refused manifest list, got {other:?}"),
            Ok(_) => panic!("a foreign manifest list was carried"),
        }
        worker.join().unwrap();
        assert_eq!(std::fs::read_dir(&metadata_dir).unwrap().count(), before);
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
            manifest_length: i64::try_from(manifest_bytes.len()).unwrap(),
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
            .write_table_open(
                &["analytics"],
                "events",
                &[(
                    "id".to_string(),
                    crate::catalog::metadata::IcebergType::Long,
                )],
            )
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
        crate::storage::begin_origin_capture();
        let (new_loc, _snap) = client
            .commit_append(&st, &["analytics"], "events", &[], &deleted, 3)
            .expect("overwrite commit");
        // One fresh metadata file, its list and the sole carried manifest.
        assert_eq!(crate::storage::end_origin_capture().whole_gets, 3);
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
        let inline: serde_json::Value =
            serde_json::from_slice(&std::fs::read(metadata.trim_start_matches("file://")).unwrap())
                .unwrap();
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
                        serde_json::json!({"metadata-location": metadata, "metadata": inline})
                            .to_string(),
                    )
                };
                req.respond(response).unwrap();
            }
            posts
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        let mut state = client
            .write_table_open(
                &["ns"],
                "t",
                &[(
                    "id".to_string(),
                    crate::catalog::metadata::IcebergType::Long,
                )],
            )
            .unwrap();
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

    /// A catalog that answers every load with this pointer, and a client of it.
    fn pointer_catalog(
        metadata: String,
    ) -> (
        std::sync::Arc<tiny_http::Server>,
        std::thread::JoinHandle<()>,
        CatalogClient,
    ) {
        let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr());
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            for req in listener.incoming_requests() {
                let response = if req.url().contains("/v1/config") {
                    r#"{"defaults":{},"overrides":{}}"#.to_string()
                } else {
                    serde_json::json!({"metadata-location": metadata}).to_string()
                };
                req.respond(tiny_http::Response::from_string(response))
                    .unwrap();
            }
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        (server, worker, client)
    }

    /// A table of format version 3, a partitioned one, one to be encrypted and
    /// one with a required column that the definition lacks are not errors of
    /// the transport: the refusal has its own variant, also when a column is
    /// wrong too. An unpartitioned v2 table opens, and so does one whose other
    /// columns may be NULL.
    #[test]
    fn write_table_open_types_the_refusal_of_an_unsupported_table() {
        use crate::catalog::metadata::IcebergType;
        use crate::storage::StorageError;
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let metadata = overwrite_metadata_file(dir.path(), &location);
        let path = metadata.strip_prefix("file://").unwrap();
        let plain: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let mut v3 = plain.clone();
        v3["format-version"] = 3.into();
        v3["next-row-id"] = 0.into();
        let mut partitioned = plain.clone();
        partitioned["default-spec-id"] = 1.into();
        partitioned["partition-specs"] = serde_json::json!([
            {"spec-id": 0, "fields": []},
            {"spec-id": 1, "fields": [
                {"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"}]}
        ]);
        // partitioned once, and no longer: the default spec decides
        let mut reverted = partitioned.clone();
        reverted["default-spec-id"] = 0.into();
        let mut encrypted = plain.clone();
        encrypted["properties"] = serde_json::json!({"encryption.key-id": "key"});
        let with = |field: serde_json::Value| {
            let mut wider = plain.clone();
            let fields = wider["schemas"][0]["fields"].as_array_mut().unwrap();
            fields.push(field);
            wider
        };
        let added = |required: bool| {
            with(serde_json::json!({"id": 7, "name": "w", "required": required, "type": "long"}))
        };
        // no file without the struct has to hold the field in it
        let inside = with(
            serde_json::json!({"id": 7, "name": "s", "required": false, "type":
            {"type": "struct", "fields": [{"id": 8, "name": "a", "required": true, "type": "long"}]}}),
        );
        let (server, worker, client) = pointer_catalog(metadata.clone());
        let open = |document: &serde_json::Value, ty: IcebergType| {
            std::fs::write(path, document.to_string()).unwrap();
            client
                .write_table_open(&["ns"], "t", &[("id".to_string(), ty)])
                .map(|_| ())
        };
        let outcomes = [
            (open(&v3, IcebergType::Long), "is format-version V3"),
            (open(&v3, IcebergType::Int), "is format-version V3"),
            (open(&partitioned, IcebergType::Long), "is partitioned"),
            (
                open(&encrypted, IcebergType::Long),
                "table t sets encryption.key-id",
            ),
            (
                open(&added(true), IcebergType::Long),
                "table t has the required column w, which the definition lacks",
            ),
        ];
        let supported = [
            open(&plain, IcebergType::Long),
            open(&reverted, IcebergType::Long),
            open(&added(false), IcebergType::Long),
            open(&inside, IcebergType::Long),
        ];
        server.unblock();
        worker.join().unwrap();
        for (outcome, words) in outcomes {
            match outcome {
                Err(StorageError::UnsupportedTable(m)) => assert!(m.contains(words), "{m}"),
                other => panic!("expected an unsupported table ({words}), got {other:?}"),
            }
        }
        for outcome in supported {
            outcome.expect("an unpartitioned v2 table opens");
        }
    }

    /// The commit refuses a table that another engine set to be encrypted since
    /// the open.
    #[test]
    fn a_commit_refuses_a_table_to_be_encrypted_since_its_open() {
        use crate::catalog::metadata::IcebergType;
        use crate::storage::StorageError;
        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let metadata = overwrite_metadata_file(dir.path(), &location);
        let path = metadata.strip_prefix("file://").unwrap();
        let mut document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let (server, worker, client) = pointer_catalog(metadata.clone());
        let state = client
            .write_table_open(&["ns"], "t", &[("id".to_string(), IcebergType::Long)])
            .unwrap();
        document["properties"] = serde_json::json!({"encryption.key-id": "key"});
        std::fs::write(path, document.to_string()).unwrap();
        let file = crate::snapshot_write::NewDataFile {
            file_path: data_path.replace("000-0", "001-1"),
            record_count: 3,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let late = client.commit_append(&state, &["ns"], "t", &[file], &[], 0);
        server.unblock();
        worker.join().unwrap();
        assert!(
            matches!(&late, Err(StorageError::Conflict(m)) if m.contains("encrypted since")),
            "{late:?}"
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

    /// A maintenance rewrite must reduce the file count, which is judged
    /// before the catalog is asked, and must still stand on the base it
    /// selected its files from; neither refusal sends a commit.
    #[test]
    fn a_replacement_is_refused_unless_it_shrinks_the_table_it_selected_from() {
        use crate::storage::StorageError;

        let dir = tempfile::tempdir().unwrap();
        let (location, data_path) = overwrite_fixture(dir.path(), true);
        let metadata = overwrite_metadata_file(dir.path(), &location);
        let stored = std::fs::read(metadata.trim_start_matches("file://")).unwrap();
        let inline: serde_json::Value = serde_json::from_slice(&stored).unwrap();
        let mut moved: crate::catalog::metadata::TableMetadata =
            serde_json::from_slice(&stored).unwrap();
        moved.last_sequence_number = Some(moved.last_sequence_number.unwrap_or(0) + 1);
        let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let endpoint = format!("http://{}", server.server_addr());
        let listener = server.clone();
        let worker = std::thread::spawn(move || {
            let mut posts = 0;
            for req in listener.incoming_requests() {
                let response = if req.method() == &tiny_http::Method::Post {
                    posts += 1;
                    tiny_http::Response::from_string("{}").with_status_code(500)
                } else if req.url().contains("/v1/config") {
                    tiny_http::Response::from_string(r#"{"defaults":{},"overrides":{}}"#)
                } else {
                    tiny_http::Response::from_string(
                        serde_json::json!({"metadata-location": metadata, "metadata": inline})
                            .to_string(),
                    )
                };
                req.respond(response).unwrap();
            }
            posts
        });
        let client = CatalogClient::new(&endpoint, "wh", "", &S3ClientOptions::default()).unwrap();
        let state = client
            .write_table_open(
                &["ns"],
                "t",
                &[(
                    "id".to_string(),
                    crate::catalog::metadata::IcebergType::Long,
                )],
            )
            .unwrap();
        let source = |path: &str| crate::snapshot_write::DeletedDataFile {
            file_path: path.into(),
            record_count: 3,
            file_size_in_bytes: 4096,
        };
        let output = crate::snapshot_write::NewDataFile {
            file_path: format!("{location}/data/packed.parquet"),
            record_count: 6,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let replace = |new: &[crate::snapshot_write::NewDataFile],
                       deleted: &[crate::snapshot_write::DeletedDataFile],
                       sort_order: Option<i64>| {
            client.commit_files(
                &state,
                &["ns"],
                "t",
                new,
                deleted,
                CommitIntent::Replace {
                    base: &moved,
                    operation: "binpack",
                    input_bytes: 8192,
                    output_digest: "00",
                    sort_order,
                },
            )
        };
        let sources = [
            source(&data_path),
            source(&format!("{location}/data/other.parquet")),
        ];
        for (new, deleted) in [
            (std::slice::from_ref(&output), &sources[..1]),
            (&[][..], &sources[..]),
        ] {
            let refused = replace(new, deleted, None);
            assert!(
                matches!(&refused, Err(StorageError::Config(m)) if m == "binpack must reduce the file count"),
                "{refused:?}"
            );
        }
        // A sort may keep the file count, but not come out empty.
        let refused = replace(&[], &sources, Some(1));
        assert!(
            matches!(&refused, Err(StorageError::Config(m)) if m.contains("inputs and outputs")),
            "{refused:?}"
        );
        for (deleted, sort_order) in [(&sources[..], None), (&sources[..1], Some(1))] {
            let refused = replace(std::slice::from_ref(&output), deleted, sort_order);
            assert!(
                matches!(&refused, Err(StorageError::Conflict(m)) if m == "replacement base changed"),
                "{refused:?}"
            );
        }
        server.unblock();
        assert_eq!(worker.join().unwrap(), 0);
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
                    reserved: None,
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
                    reserved: None,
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
                    reserved: None,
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
                reserved: None,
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

    /// A reserved id is for a direct child of its parent. When the head has
    /// moved, nothing is reserved, and a commit with an older reservation is
    /// refused before a request, whatever retries it may have.
    #[test]
    fn a_reserved_snapshot_has_only_its_parent() {
        let dir = tempfile::tempdir().unwrap();
        let (location, _data_path) = overwrite_fixture(dir.path(), true);
        let md_loc = marker_metadata_file(
            dir.path(),
            &location,
            &serde_json::json!({"operation": "append"}),
        );
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        // the configuration, then four loads: open, two reservations, commit
        let server_handle = std::thread::spawn(move || {
            let config = r#"{"defaults": {}, "overrides": {}}"#.to_owned();
            let load = format!(r#"{{"metadata-location": "{md_loc}", "config": {{}}}}"#);
            for answer in [&config, &load, &load, &load, &load] {
                let req = server.recv().unwrap();
                let _ = req.respond(tiny_http::Response::from_string(answer.clone()));
            }
            server
                .recv_timeout(std::time::Duration::from_millis(750))
                .ok()
                .flatten()
                .is_some()
        });
        let client = marker_client(&addr);
        let st = marker_table_open(&client);
        let reserve = |parent| {
            client
                .reserve_snapshot(&st, &["analytics"], "events", parent)
                .unwrap()
        };
        assert!(reserve(41).is_none());
        let reserved = reserve(43).unwrap();
        assert!(reserved.id > 0 && reserved.id != 43 && reserved.parent == 43);
        let outcome = client.commit_append_marked(
            &st,
            &["analytics"],
            "events",
            &[],
            &[],
            MarkedCommit {
                retries: 2,
                marker: None,
                reserved: Some(Reserved { id: 44, parent: 41 }),
            },
        );
        assert!(
            matches!(&outcome, Err(crate::storage::StorageError::Conflict(m))
                if m.contains("after this commit was prepared")),
            "{outcome:?}"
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
                reserved: None,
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
                    reserved: None,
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
