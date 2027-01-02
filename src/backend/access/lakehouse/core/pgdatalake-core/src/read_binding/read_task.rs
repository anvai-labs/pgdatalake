//! Prepare projected data tasks from a selected snapshot and its read authority.

#[cfg(feature = "host-integration")]
use super::ReadError;
use super::{BoundSnapshotPlan, ScopedReadRoot, TaskOpenError};
use crate::catalog::metadata::{IcebergType, Schema};
use crate::late_coverage::RowCutoff;
use crate::manifest::{DataContent, DataFile};
#[cfg(feature = "host-integration")]
use crate::memory::front;
use crate::parquet::{
    Absence, AbsentFields, CellValue, FilePredicates, GuardedRowGroups, IcebergFields,
    LoadedDeletes, ParquetRows, ReadWindowGrowth, SchemaColumn, ScopedFieldMode, ScopedFields,
};
use crate::read_parallel::{skip_file_head, Lookahead};
use crate::reuse::authority::ReadAuthority;
use crate::row_file::RowFileReader;
use crate::scan::{load_row_deletes_with_root, ScanPlan, ScanPredicate};
#[cfg(feature = "host-integration")]
use crate::storage::ReadInterruptProbe;
use crate::storage::{ReadCancellation, RowDemand, S3Options, StorageError, StorageIo};
use crate::visit_order::task_at;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

struct TaskScope {
    /// Only the recorded-run reader sets this. Never exported to SQL workers.
    recorded_cache: Option<crate::reuse::ranges::RecordedData>,
    root: ScopedReadRoot,
    field_mode: ScopedFieldMode,
}

/// Only an admitted scope supplies these maps. Legacy plans keep empty
/// headers in the inventory and allocate no map nodes.
#[derive(Default)]
struct FieldMaps {
    fields: IcebergFields,
    /// The expected field IDs a file may lack: those the table's admission
    /// found a retained schema without (module 06b), and those the
    /// snapshot's schema dropped. Empty for a table that did not evolve by
    /// adding or dropping fields.
    absent: AbsentFields,
    /// The fields the snapshot's schema dropped (module 06b): in `fields`,
    /// so that an equality delete keyed on one resolves by ID in the files
    /// written before the drop, and never projected.
    dropped: IcebergFields,
}

/// One admission determines the files, schema, deletes and prepared predicates.
/// Late join hints travel separately with each file open.
/// Keep the root, credentials and cancellation state outside the shared data.
struct ReadInventory {
    plan: ScanPlan,
    schema: Schema,
    // For name-based reads, None means no history proof was supplied.
    #[cfg(feature = "host-integration")]
    ambiguous_field_ids: Option<Box<[i64]>>,
    maps: FieldMaps,
    deletes: LoadedDeletes,
    predicate: Option<ScanPredicate>,
    // A mixed cut must validate every file, even if its footer has IDs.
    task_only: bool,
    guarded_row_groups: Option<ScanPredicate>,
    // Never enter manifest, row group or page planning. Decode all decimals first.
    decimal_batch_mask: Option<Box<ScanPredicate>>,
}

impl ReadInventory {
    fn add_task_predicate(&mut self, hint: ScanPredicate) {
        self.predicate = Some(match self.predicate.take() {
            Some(existing) => ScanPredicate::And(vec![existing, hint]),
            None => hint,
        });
    }
}

/// The file inventory and delete membership for one authorized scan.
/// Task indexes refer only to this plan; each open has its own decoder and windows.
pub(crate) struct PreparedReadPlan {
    // Only tests set this, to admit a bound read. An ordinary managed scan
    // is admitted by `helper_refusal` without it (module 06m).
    // Never export eligibility to workers.
    #[cfg(feature = "host-integration")]
    pub(super) direct_managed: bool,
    // A helper needs its own root. Standalone tiles already share the entire
    // prepared plan and need no extra allocation for the inventory.
    #[cfg(feature = "host-integration")]
    inventory: Arc<ReadInventory>,
    #[cfg(not(feature = "host-integration"))]
    inventory: ReadInventory,
    scope: Option<TaskScope>,
    s3: S3Options,
    /// What the plan's files open under: a handle per object, the statement's
    /// handle for a legacy scan planned inside a scope, or the bound scan's
    /// own handle (spec 23 §4).
    authority: ReadAuthority,
    /// Whether this scan's opens trust the manifest's file sizes and send no
    /// HEAD (spec 23 §5). Read from `lakehouse.skip_file_head` once, here,
    /// before any file is opened.
    skip_file_head: bool,
    // Local only. Never serialized for parallel workers.
    #[cfg(feature = "host-integration")]
    static_data_grant: bool,
    // Capture the host's client at admission, before any asynchronous opens.
    #[cfg(feature = "host-integration")]
    instance: Option<crate::reuse::ranges::Client>,
    /// Which earlier checks of the data files count (spec 23 §6). Taken with
    /// `instance`, on the thread that prepares the scan; a worker and a
    /// helper read under the leader's.
    #[cfg(feature = "host-integration")]
    data_age: Option<crate::reuse::data_age::DataAge>,
    /// Where a helper's read keeps ranges: with the backend that lent it.
    #[cfg(feature = "host-integration")]
    range_host: Option<crate::reuse::ranges::Host>,
}

/// Serializable form of a prepared read: everything a parallel worker needs
/// to open the planned files WITHOUT a catalog request.  The leader exports
/// it once the scan is planned; a worker reassembles a `PreparedReadPlan`
/// from it (`from_export`), so workers consume the leader's authorized,
/// immutable task list and delete membership instead of re-loading the table
/// (spec 02-iceberg-reader "Reopening parallel admission requires the
/// leader's immutable task list").
#[derive(serde::Serialize, serde::Deserialize)]
#[cfg(feature = "host-integration")]
pub(crate) struct PlanExport {
    plan: ScanPlan,
    schema: Schema,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ambiguous_field_ids: Option<Box<[i64]>>,
    s3: S3Options,
    predicate: Option<ScanPredicate>,
    #[serde(default)]
    task_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guarded_row_groups: Option<ScanPredicate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decimal_batch_mask: Option<Box<ScanPredicate>>,
    field_mode: Option<ScopedFieldMode>,
    root_uri: Option<String>,
    /// The scope's may-be-absent field IDs, empty without a scope.
    #[serde(default)]
    absent: AbsentFields,
    /// The fields the snapshot's schema dropped, empty without a scope.
    #[serde(default)]
    dropped: IcebergFields,
    deletes: LoadedDeletes,
    /// The leader's plan-time `lakehouse.skip_file_head` (spec 23 §5): a
    /// worker opens the files exactly as the leader planned them, instead of
    /// re-reading the setting in its own process.
    skip_file_head: bool,
    /// The leader's static unbound S3 bucket is a routing hint only.
    /// Workers must obtain their own mapping, handle and admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    worker_bucket: Option<String>,
    /// The leader's rule for earlier checks of the data files (spec 23 §6),
    /// used only with the worker's own admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_age: Option<crate::reuse::data_age::DataAge>,
}

#[derive(Clone, Copy)]
pub(crate) struct ReadTaskOptions<'a> {
    #[cfg(feature = "host-integration")]
    pub(crate) interrupt: Option<ReadInterruptProbe>,
    pub(crate) cancellation: Option<&'a ReadCancellation>,
    pub(crate) preferences: crate::read_policy::ReadPreferences,
    pub(crate) continued_file: bool,
    pub(crate) rows_given: bool,
    pub(crate) join_predicate: Option<&'a Arc<ScanPredicate>>,
    /// A condition on single rows, for a host that rechecks each row it gets.
    pub(crate) row_predicate: Option<&'a ScanPredicate>,
    /// Where the file finds the cutoff of a top N for its rows.
    pub(crate) cutoff: Option<&'a Arc<RowCutoff>>,
    /// The manifest entry holds none of the key pairs of a join.
    pub(crate) paired_out: bool,
    /// Columns that the host takes as the file stores them: it has bytes for a
    /// string, or for values of a fixed width.
    pub(crate) as_stored: &'a [String],
}

impl Default for ReadTaskOptions<'_> {
    fn default() -> Self {
        Self {
            #[cfg(feature = "host-integration")]
            interrupt: None,
            cancellation: None,
            // Internal/raw tasks never inherit the published window default.
            preferences: crate::read_policy::ReadPreferences {
                window_growth: Some(ReadWindowGrowth::Off),
                ..Default::default()
            },
            continued_file: false,
            rows_given: false,
            join_predicate: None,
            row_predicate: None,
            cutoff: None,
            paired_out: false,
            as_stored: &[],
        }
    }
}

impl PreparedReadPlan {
    pub(super) fn scoped(bound: BoundSnapshotPlan) -> Result<Self, StorageError> {
        let BoundSnapshotPlan {
            plan,
            schema,
            s3,
            predicate,
            root,
            authority,
            field_mode,
            absent,
            dropped,
            format_version: _,
            #[cfg(all(any(test, pgdatalake_backend_fixture), feature = "host-integration"))]
                recorded: _,
        } = bound;
        let scope = TaskScope::bind(root, field_mode, &schema, absent, dropped);
        Self::prepare(plan, schema, s3, predicate, Some(scope), authority)
    }

    /// Delete loading used the admission interrupt. Each owned cursor supplies
    /// its own token when it subsequently opens a data file.
    pub(super) fn scoped_for_owned(bound: BoundSnapshotPlan) -> Result<Self, StorageError> {
        let mut prepared = Self::scoped(bound)?;
        if let Some(scope) = &mut prepared.scope {
            scope.root.interrupt = None;
        }
        Ok(prepared)
    }

    /// A task's file size in the manifest, 0 when it has none.
    #[cfg(feature = "host-integration")]
    pub(crate) fn task_bytes(&self, task: u64) -> u64 {
        usize::try_from(task)
            .ok()
            .and_then(|task| self.plan().tasks.get(task))
            .and_then(|task| u64::try_from(task.entry.data_file.file_size_in_bytes).ok())
            .unwrap_or(0)
    }

    /// Why helpers may not decode this read, or `None` when they may.
    /// Check the original admission before any host input preparation.
    ///
    /// An ordinary read opens each file on its own or through a clone of the
    /// statement's handle, and a helper does the same, through the same
    /// caches. A bound root stays refused outside the fixtures, and a
    /// statement handle under one would silently switch to independent
    /// object opens.
    #[cfg(feature = "host-integration")]
    pub(crate) fn helper_refusal(&self) -> Option<&'static std::ffi::CStr> {
        let permitted = match &self.scope {
            None => !matches!(self.authority, ReadAuthority::Scan { .. }),
            Some(scope) => {
                self.direct_managed
                    && !self.static_data_grant
                    && !matches!(self.authority, ReadAuthority::Shared { .. })
                    && scope.recorded_cache.is_none()
                    && !matches!(
                        scope.root.interrupt,
                        Some(crate::storage::ReadInterrupt::Token(_))
                    )
            }
        };
        (!permitted).then_some(c"bound read")
    }

    /// A bound root checks for interrupts before the task can attach its
    /// token. Replace the admission probe here, while still on the admitting
    /// thread. An ordinary read has no root: each open attaches the token.
    #[cfg(feature = "host-integration")]
    pub(crate) fn helper_read(&self, token: &ReadCancellation) -> Option<Self> {
        use crate::storage::ReadInterrupt;

        if self.helper_refusal().is_some() {
            return None;
        }
        // Keep the caller available for serial fallback. The two roots can
        // be interrupted independently while indexing the same files.
        let scope = self.scope.as_ref().map(|scope| {
            let mut root = scope.root.clone();
            root.interrupt = Some(ReadInterrupt::Token(token.clone()));
            TaskScope {
                recorded_cache: None,
                root,
                field_mode: scope.field_mode,
            }
        });
        Some(Self {
            direct_managed: false,
            inventory: Arc::clone(&self.inventory),
            scope,
            s3: self.s3.clone(),
            authority: self.authority.clone(),
            skip_file_head: self.skip_file_head,
            // The caches decide by the statement's handle, which a helper
            // clones. A bound root was refused above if it had the grant.
            static_data_grant: self.static_data_grant,
            instance: self.instance.clone(),
            data_age: self.data_age,
            range_host: Some(crate::reuse::ranges::Host::current()),
        })
    }

    pub(crate) fn set_recorded_cache(
        &mut self,
        data: crate::reuse::ranges::RecordedData,
    ) -> Result<(), StorageError> {
        let scope = self
            .scope
            .as_mut()
            .ok_or_else(|| StorageError::Config("missing recorded read scope".into()))?;
        scope.recorded_cache = Some(data);
        Ok(())
    }

    /// Whether a file open carries the table's per-column schema (spec 05
    /// §4): always on the unscoped path, and on a scoped read only when its
    /// admission named fields a file may lack.
    fn reads_column_schema(&self) -> bool {
        self.scope.is_none() || !self.inventory.maps.absent.is_empty()
    }
}

#[cfg(feature = "host-integration")]
impl PreparedReadPlan {
    /// `legacy`, under the storage authority the table was observed with.
    pub(crate) fn legacy_under(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
        authority: ReadAuthority,
    ) -> Result<Self, ReadError> {
        plan.validate_task_readers(false)?;
        Ok(Self::prepare(plan, schema, s3, predicate, None, authority)?)
    }

    /// Only the caller with the original connection options can opt in.
    pub(crate) fn with_static_data_grant(mut self, explicit: bool) -> Self {
        self.static_data_grant = explicit
            && self.scope.is_none()
            && matches!(self.authority, ReadAuthority::Shared { .. });
        self.set_instance();
        self
    }

    fn exclusive_inventory(
        inventory: &mut Arc<ReadInventory>,
    ) -> Result<&mut ReadInventory, StorageError> {
        Arc::get_mut(inventory)
            .ok_or_else(|| StorageError::Config("cannot modify a shared read inventory".into()))
    }

    /// Bind late pruning and exact aggregates to the same schema history
    /// before releasing the table observation.
    pub(crate) fn with_schema_history(mut self, retained: &[Schema]) -> Result<Self, StorageError> {
        let inventory = Self::exclusive_inventory(&mut self.inventory)?;
        // Planning with a predicate has made this comparison already.
        let planned = inventory.plan.field_conflicts.take();
        inventory.ambiguous_field_ids = planned
            .or_else(|| crate::stat_bounds::field_conflicts(&inventory.schema, retained))
            .map(|conflicts| conflicts.all);
        Ok(self)
    }

    pub(crate) fn with_guarded_row_groups(
        mut self,
        predicate: Option<ScanPredicate>,
    ) -> Result<Self, StorageError> {
        // PostgreSQL evaluates the shared predicate on rows from retained
        // groups. The reader uses it only to limit physical coverage.
        Self::exclusive_inventory(&mut self.inventory)?.guarded_row_groups =
            predicate.map(|p| ScanPredicate::PruningOnly(Box::new(p)));
        Ok(self)
    }

    pub(crate) fn instance_eligible(&self) -> bool {
        use crate::storage::{parse_location, Location};
        let ReadAuthority::Shared { bucket, .. } = &self.authority else {
            return false;
        };
        self.static_data_grant
            && self.skip_file_head
            && self.plan().tasks.iter().any(|task| {
                let file = &task.entry.data_file;
                file.file_size_in_bytes >= 8
                    && file.file_format.eq_ignore_ascii_case("parquet")
                    && matches!(parse_location(&file.file_path),
                    Ok(Location::S3 {bucket: seen,key}) if seen == *bucket && !key.is_empty())
            })
    }

    pub(crate) fn set_instance(&mut self) {
        self.instance = if self.static_data_grant {
            crate::reuse::ranges::current_client()
        } else {
            None
        };
        self.data_age = self
            .instance
            .as_ref()
            .filter(|client| client.available())
            .and_then(|_| crate::reuse::data_age::permit());
    }

    /// Serialize this prepared read for parallel workers.  The object-store
    /// credentials in `s3` are NOT part of it (`S3Options` skips them): an
    /// export lives in shared memory, so each importing process supplies its
    /// own with `set_s3_credentials`.
    pub(crate) fn to_export(&self) -> PlanExport {
        PlanExport {
            plan: self.plan().clone(),
            schema: self.schema().clone(),
            ambiguous_field_ids: self.inventory.ambiguous_field_ids.clone(),
            s3: self.s3.clone(),
            predicate: self.inventory.predicate.clone(),
            task_only: self.inventory.task_only,
            guarded_row_groups: self.inventory.guarded_row_groups.clone(),
            decimal_batch_mask: self.inventory.decimal_batch_mask.clone(),
            field_mode: self.scope.as_ref().map(|s| s.field_mode),
            root_uri: self.scope.as_ref().map(|s| s.root.uri().to_string()),
            absent: self.inventory.maps.absent.clone(),
            dropped: self.inventory.maps.dropped.clone(),
            deletes: self.inventory.deletes.clone(),
            skip_file_head: self.skip_file_head,
            worker_bucket: match &self.authority {
                ReadAuthority::Shared { bucket, .. } if self.static_data_grant => {
                    Some(bucket.clone())
                }
                _ => None,
            },
            data_age: self.data_age,
        }
    }

    /// Supply this process's own object-store credentials to an imported
    /// read (they are deliberately absent from the export).
    pub(crate) fn set_s3_credentials(
        &mut self,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
    ) {
        self.s3.access_key_id = access_key_id;
        self.s3.secret_access_key = secret_access_key;
    }

    /// Only the `PostgreSQL` worker entry point supplies fresh credentials.
    /// A hint cannot confer a grant or override local policy. The ordinary
    /// per-object open remains the fallback for all ineligible imports.
    pub(crate) fn from_worker_export(
        mut export: PlanExport,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
    ) -> Result<Self, String> {
        let bucket = export.worker_bucket.take();
        let data_age = export.data_age.take();
        let mut read = Self::from_export(export)?;
        read.set_s3_credentials(access_key_id, secret_access_key);
        if let Some(bucket) = bucket.filter(|_| crate::reuse::ranges::instance_enabled()) {
            if let Some(authority) = read.worker_authority(&bucket) {
                read.authority = authority;
                read = read.with_static_data_grant(true);
                read.data_age = data_age;
            }
        }
        Ok(read)
    }

    fn worker_authority(&self, bucket: &str) -> Option<ReadAuthority> {
        use crate::reuse::scope;
        use crate::storage::{parse_location, Location};
        if self.scope.is_some()
            || !scope::sharing_now()
            || bucket.is_empty()
            || self.s3.endpoint.as_deref().is_none_or(str::is_empty)
            || self.s3.access_key_id.as_deref().is_none_or(str::is_empty)
            || self
                .s3
                .secret_access_key
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return None;
        }
        let first = &self.plan().tasks.first()?.entry.data_file.file_path;
        if !self.plan().tasks.iter().all(|task| {
            matches!(parse_location(&task.entry.data_file.file_path),
                Ok(Location::S3 { bucket: seen, key }) if seen == bucket && !key.is_empty())
        }) {
            return None;
        }
        // Reuse only the worker's own statement handle for this identity.
        // Without an executor scope, sharing ends with this imported scan.
        let _scope = scope::implicit();
        let (_, _, authority) = scope::storage_handle(first, &self.s3).ok()?;
        Some(authority)
    }

    /// Reassemble the admitted inventory and delete membership without I/O.
    /// All imports begin with per-object opens and no inherited authority.
    pub(crate) fn from_export(e: PlanExport) -> Result<Self, String> {
        // A scoped export must rebuild its scope exactly: dropping it would
        // turn a corrupted plan into an unscoped read in the importing
        // process, and an incomplete pair is not a scope anyone authorized.
        let (scope, maps) = match (e.root_uri.as_deref(), e.field_mode) {
            (Some(uri), Some(mode)) => {
                let root = ScopedReadRoot::parse_s3(uri.to_string()).map_err(|_| {
                    "plan import: the exported storage root is not a valid scope".to_string()
                })?;
                Some(TaskScope::bind(root, mode, &e.schema, e.absent, e.dropped))
            }
            (None, None) => None,
            _ => return Err("plan import: the exported scope is incomplete".into()),
        }
        .unzip();
        e.plan
            .validate_task_readers(scope.is_some())
            .map_err(|e| e.1)?;
        Ok(Self {
            inventory: Arc::new(ReadInventory {
                plan: e.plan,
                schema: e.schema,
                ambiguous_field_ids: e.ambiguous_field_ids,
                maps: maps.unwrap_or_default(),
                deletes: e.deletes,
                predicate: e.predicate,
                task_only: e.task_only,
                guarded_row_groups: e.guarded_row_groups,
                decimal_batch_mask: e.decimal_batch_mask,
            }),
            scope,
            s3: e.s3,
            authority: ReadAuthority::PerOpen,
            static_data_grant: false,
            #[cfg(feature = "host-integration")]
            direct_managed: false,
            instance: None,
            #[cfg(feature = "host-integration")]
            data_age: None,
            #[cfg(feature = "host-integration")]
            range_host: None,
            skip_file_head: e.skip_file_head,
        })
    }
}

impl PreparedReadPlan {
    fn prepare(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
        scope: Option<(TaskScope, FieldMaps)>,
        authority: ReadAuthority,
    ) -> Result<Self, StorageError> {
        let skip_file_head = skip_file_head();
        let (scope, maps) = scope.unzip();
        let maps = maps.unwrap_or_default();
        let delete_schema =
            (!maps.dropped.is_empty()).then(|| delete_key_schema(&schema, &maps.dropped));
        let deletes = load_row_deletes_with_root(
            &plan,
            Some(&s3),
            delete_schema.as_ref().unwrap_or(&schema),
            scope.as_ref().map(|scope| (&scope.root, scope.field_mode)),
            &authority,
            skip_file_head,
        )?;
        let inventory = ReadInventory {
            plan,
            schema,
            #[cfg(feature = "host-integration")]
            ambiguous_field_ids: None,
            maps,
            deletes,
            predicate,
            task_only: false,
            guarded_row_groups: None,
            decimal_batch_mask: None,
        };
        #[cfg(feature = "host-integration")]
        let inventory = Arc::new(inventory);
        Ok(Self {
            inventory,
            scope,
            s3,
            #[cfg(feature = "host-integration")]
            static_data_grant: false,
            #[cfg(feature = "host-integration")]
            direct_managed: false,
            #[cfg(feature = "host-integration")]
            instance: None,
            #[cfg(feature = "host-integration")]
            data_age: None,
            #[cfg(feature = "host-integration")]
            range_host: None,
            authority,
            skip_file_head,
        })
    }

    /// The handle for one data file, held to the length the manifest
    /// declares for it when this scan sends no HEAD (spec 23 §5).
    fn declare_len(&self, file: &DataFile, io: StorageIo) -> Result<StorageIo, StorageError> {
        if !self.skip_file_head {
            return Ok(io);
        }
        let len = u64::try_from(file.file_size_in_bytes).map_err(|_| {
            StorageError::Decode(format!(
                "manifest file size {} for {} is not a byte length",
                file.file_size_in_bytes, file.file_path
            ))
        })?;
        Ok(io.with_declared_len(len))
    }

    /// Called before tiles are issued and after the complete snapshot and its
    /// deletes passed admission. Only the data inventory is narrowed.
    pub(crate) fn restrict_integer_join(
        &mut self,
        field_id: i64,
        domain: &crate::published_reader::IntegerBuildDomain,
        cancellation: &crate::storage::ReadCancellation,
    ) -> Result<crate::published_reader::JoinPruningStats, StorageError> {
        let field = self
            .schema()
            .fields
            .iter()
            .find(|f| f.id == field_id && f.r#type == crate::catalog::metadata::IcebergType::Long)
            .ok_or_else(|| {
                StorageError::Config("join bound requires a matching Iceberg long field".into())
            })?;
        let before = self.plan().tasks.len();
        if let Some(hint) = domain.pruning_predicate(&field.name) {
            self.restrict_coverage(hint, cancellation)?;
        }
        Ok(crate::published_reader::JoinPruningStats {
            build_non_null_keys: domain.keys,
            files_considered: before,
            files_selected: self.plan().tasks.len(),
        })
    }

    /// Whether the schemas leave open that a name in a file without field IDs
    /// means another field than the manifest's evidence. A bound read by
    /// physical ID leaves nothing open. With a single schema it can read by
    /// name, and only a table's first schema shows that none was removed.
    fn names_unproved(&self) -> bool {
        match &self.scope {
            Some(scope) => {
                scope.field_mode != ScopedFieldMode::Evolved && self.schema().schema_id != 0
            }
            #[cfg(feature = "host-integration")]
            None => (self.inventory.ambiguous_field_ids.as_ref()).is_none_or(|ids| !ids.is_empty()),
            #[cfg(not(feature = "host-integration"))]
            None => false,
        }
    }

    /// Whether the manifest rules out a task that planning had to keep. It
    /// holds only for a file whose own field IDs prove its columns, and for a
    /// schema that uses each name and each ID once. `options` bring the late
    /// ranges and pairs of a join.
    fn rules_out(&self, index: usize, options: &ReadTaskOptions<'_>) -> bool {
        let fields = &self.schema().fields;
        let unique = |fields: &[crate::catalog::metadata::Field]| {
            let names: BTreeSet<_> = fields.iter().map(|field| &field.name).collect();
            let ids: BTreeSet<_> = fields.iter().map(|field| field.id).collect();
            names.len() == fields.len() && ids.len() == fields.len()
        };
        let join = options.join_predicate.map(Arc::as_ref);
        let mut hints = self.inventory.predicate.iter().chain(join);
        !self.inventory.task_only
            && self.names_unproved()
            && (options.paired_out
                || hints.any(|hint| !self.plan().may_match(index, self.schema(), hint)))
            && unique(fields)
    }

    /// Apply coverage only to an admitted, private plan before issuing tiles.
    pub(crate) fn restrict_coverage(
        &mut self,
        hint: ScanPredicate,
        cancellation: &ReadCancellation,
    ) -> Result<(), StorageError> {
        let by_name = self.names_unproved();
        // Never renumber another active plan's tasks or clone the inventory
        // on a late filter. Coverage is decided before issuing tiles.
        #[cfg(feature = "host-integration")]
        let inventory = Self::exclusive_inventory(&mut self.inventory)?;
        #[cfg(not(feature = "host-integration"))]
        let inventory = &mut self.inventory;
        if by_name {
            // Each open decides once the file shows its field IDs.
            inventory.add_task_predicate(hint);
            return Ok(());
        }
        let plan = &mut inventory.plan;
        let before = plan.tasks.len();
        let mut selected = 0;
        let mut rows: i64 = 0;
        for index in 0..before {
            if index % 128 == 0 {
                cancellation.check()?;
            }
            let file = &plan.tasks[index].entry.data_file;
            if plan.may_match(index, &inventory.schema, &hint) {
                rows = rows.checked_add(file.record_count).ok_or_else(|| {
                    StorageError::Config("selected file row count overflow".into())
                })?;
                plan.tasks.swap(selected, index);
                selected += 1;
            }
        }
        plan.tasks.truncate(selected);
        plan.data_files = selected;
        plan.total_rows = rows;
        plan.files_after_pruning -= before - plan.data_files;
        inventory.add_task_predicate(hint);
        Ok(())
    }

    /// Attach a reader predicate before issuing tasks. Keep every task and
    /// its original file index, including files with disjoint manifest bounds.
    #[cfg(feature = "host-integration")]
    pub(crate) fn add_task_predicate(&mut self, hint: ScanPredicate) -> Result<(), StorageError> {
        let inventory = Self::exclusive_inventory(&mut self.inventory)?;
        inventory.task_only = true;
        inventory.add_task_predicate(hint);
        Ok(())
    }

    /// The predicate can be applied only to the decoded batch that
    /// established conversion safety. Leave the task inventory intact.
    #[cfg(feature = "host-integration")]
    pub(crate) fn set_decimal_batch_mask(
        &mut self,
        hint: ScanPredicate,
    ) -> Result<(), StorageError> {
        Self::exclusive_inventory(&mut self.inventory)?.decimal_batch_mask = Some(Box::new(hint));
        Ok(())
    }

    pub(crate) fn plan(&self) -> &ScanPlan {
        &self.inventory.plan
    }

    /// Scoped admission binds evolved files by physical ID. A legacy worker
    /// without history evidence cannot prove the name it reads describes the
    /// ID used for manifest metrics.
    pub(crate) fn metric_field(&self, name: &str) -> Option<&crate::catalog::metadata::Field> {
        let fields = &self.schema().fields;
        let field = fields.iter().find(|f| f.name == name)?;
        let unproved = match &self.scope {
            Some(_) => self.names_unproved(),
            #[cfg(feature = "host-integration")]
            None => (self.inventory.ambiguous_field_ids.as_ref()?).contains(&field.id),
            // This build keeps no history evidence outside a scope.
            #[cfg(not(feature = "host-integration"))]
            None => true,
        };
        if unproved {
            return None;
        }
        (fields
            .iter()
            .filter(|f| f.name == name || f.id == field.id)
            .count()
            == 1)
            .then_some(field)
    }

    /// No scalar or paired join coverage before decimal validation. The name
    /// need not be proved: until it is, only an open applies the range.
    pub(crate) fn permits_join_coverage(&self, name: &str) -> bool {
        let fields = &self.schema().fields;
        let Some(field) = fields.iter().find(|f| f.name == name) else {
            return false;
        };
        let same = |f: &&crate::catalog::metadata::Field| f.name == name || f.id == field.id;
        !self.inventory.task_only
            && self.inventory.decimal_batch_mask.is_none()
            && fields.iter().filter(same).count() == 1
    }

    /// The coverage hints, as a condition on single rows.
    pub(crate) fn row_condition(&self) -> Option<ScanPredicate> {
        (self.inventory.predicate.as_ref()).map(anvai_io_contracts::predicate::row_condition)
    }

    /// Evaluate a late join hint without changing physical task indexes. A
    /// range on a column that is not proved leaves the file to its open.
    pub(crate) fn join_keeps_task(&self, index: usize, hint: Option<&ScanPredicate>) -> bool {
        match hint {
            None => true,
            Some(ScanPredicate::And(parts)) => {
                (parts.iter()).all(|part| self.join_keeps_task(index, Some(part)))
            }
            Some(part) => {
                let proved = |name: &str| self.metric_field(name).is_some();
                !crate::scan::fields_all(part, &proved)
                    || self.plan().may_match(index, self.schema(), part)
            }
        }
    }

    pub(crate) fn same_file_format(&self, first: usize, next: usize) -> bool {
        self.plan().tasks[first]
            .entry
            .data_file
            .file_format
            .eq_ignore_ascii_case(&self.plan().tasks[next].entry.data_file.file_format)
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn is_scoped(&self) -> bool {
        self.scope.is_some()
    }

    pub(crate) fn schema(&self) -> &Schema {
        &self.inventory.schema
    }

    /// Require every logical field to be validated at file open before the
    /// host uses a narrowed descriptor. The caller has checked the cut's
    /// overlay state and matched its complete row descriptor to the pin.
    #[cfg(feature = "host-integration")]
    pub(crate) fn enable_full_schema_projection(&mut self) -> bool {
        let Some(scope) = &mut self.scope else {
            return false;
        };
        if !self.inventory.plan.delete_tasks.is_empty() || !self.inventory.maps.absent.is_empty() {
            return false;
        }
        match scope.field_mode {
            ScopedFieldMode::Stable => scope.field_mode = ScopedFieldMode::StableFullSchema,
            // ID-based binding already checks every field on this admitted pin.
            ScopedFieldMode::StableFullSchema | ScopedFieldMode::Evolved => {}
            ScopedFieldMode::StableWithNameMapping => return false,
        }
        true
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn manifest_count_safe(&self) -> bool {
        self.plan().delete_tasks.is_empty()
            && self
                .scope
                .as_ref()
                .is_none_or(|scope| scope.field_mode == ScopedFieldMode::Stable)
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn v3_position_is_live(&self, task_index: u64, position: u64) -> bool {
        let Some(task) = usize::try_from(task_index)
            .ok()
            .and_then(|index| self.plan().tasks.get(index))
        else {
            return false;
        };
        let file = &task.entry.data_file;
        u64::try_from(file.record_count).is_ok_and(|rows| position < rows)
            && self.inventory.deletes.v3_position_is_live(
                &file.file_path,
                task.sequence_number,
                position,
            )
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn open_task(
        &self,
        task_index: u64,
        projection: &[&str],
        options: ReadTaskOptions<'_>,
    ) -> Result<ParquetRows, TaskOpenError> {
        self.open_task_with_lookahead(task_index, projection, options, None)
    }

    /// The deletes of one file. Where its footer can still rule it out, the
    /// open reports what cannot be applied.
    fn task_deletes(
        &self,
        task: &crate::scan::ScanTask,
        ruled_out: bool,
    ) -> Result<crate::parquet::RowDeletes, StorageError> {
        let path = &task.entry.data_file.file_path;
        let loaded = &self.inventory.deletes;
        match loaded.for_task(path, task.sequence_number, task.partitioned) {
            Err(StorageError::Config(reason)) if ruled_out => {
                Ok(crate::parquet::RowDeletes::refused(reason))
            }
            deletes => deletes,
        }
    }

    pub(crate) fn open_task_with_lookahead(
        &self,
        task_index: u64,
        projection: &[&str],
        options: ReadTaskOptions<'_>,
        lookahead: Option<Lookahead<'_>>,
    ) -> Result<ParquetRows, TaskOpenError> {
        let mut rows = self.open_file(task_index, projection, options, lookahead)?;
        rows.follow_cutoff(options.cutoff);
        rows.take_as_bytes(options.as_stored)?;
        Ok(rows)
    }

    /// Whether the table has a string of this name, or had one that its
    /// equality deletes still need.
    fn holds_text(&self, name: &str) -> bool {
        let string = |ty: &IcebergType| *ty == IcebergType::String;
        let mut fields = self.schema().fields.iter();
        let dropped = self.inventory.maps.dropped.get(name);
        fields.any(|field| field.name == name && string(&field.r#type))
            || dropped.is_some_and(|(_, ty)| string(ty))
    }

    fn open_file(
        &self,
        task_index: u64,
        projection: &[&str],
        options: ReadTaskOptions<'_>,
        lookahead: Option<Lookahead<'_>>,
    ) -> Result<ParquetRows, TaskOpenError> {
        let plan = self.plan();
        let invalid = || TaskOpenError::IndexOutOfRange(task_index);
        let index = usize::try_from(task_index).map_err(|_| invalid())?;
        let task = plan.tasks.get(index).ok_or_else(invalid)?;
        let file = &task.entry.data_file;
        let scope = self.scope.as_ref();
        if let Some(token) = options.cancellation {
            token.check()?;
        }
        self.refuse_dropped_columns(projection)?;
        let maps = &self.inventory.maps;
        let ruled_out = self.rules_out(index, &options);
        let deletes = self.task_deletes(task, ruled_out)?;

        let fields = scope.map(|scope| ScopedFields {
            fields: &maps.fields,
            mode: scope.field_mode,
            absent: &maps.absent,
        });
        let predicate = FilePredicates::new(
            self.inventory.predicate.as_ref(),
            options.join_predicate.map(Arc::as_ref),
        )
        .with_rows(options.row_predicate)
        .with_decimal_batch_mask(self.inventory.decimal_batch_mask.as_deref())
        .with_ruled_out(ruled_out.then_some(&self.schema().fields[..]));
        let open = |index: usize| {
            let file = &plan.tasks[index].entry.data_file;
            let root = scope.map(|scope| &scope.root);
            let (io, key) = self.authority.open(&file.file_path, Some(&self.s3), root)?;
            let io = configure_io(self.declare_len(file, interrupt_io(io, options))?, options);
            Ok((io, key))
        };

        // Schema evolution on the unscoped path, and on a scoped read whose
        // admission found absent fields (spec 05 §4): the table's schema,
        // column by column -- what a file lacking the column reads for it.
        let needs_columns = self.reads_column_schema();
        // Declare the debit first so the map drops before its refund.
        // Both builders copy every schema name, even for required or
        // unprojected fields. A scoped map also copies private delete keys.
        #[cfg(feature = "host-integration")]
        let _column_map_credit = self.column_map_credit(needs_columns)?;
        let schema_columns: BTreeMap<String, SchemaColumn>;
        let columns = if needs_columns {
            schema_columns = match scope {
                Some(_) => scoped_column_schema(self.schema(), &maps.dropped),
                None => column_schema_map(self.schema()),
            };
            Some(&schema_columns)
        } else {
            None
        };
        let text = |name: &str| {
            self.holds_text(name) && !options.as_stored.iter().any(|stored| stored == name)
        };
        match RowFileReader::resolve(&file.file_format, DataContent::Data)
            .map_err(StorageError::Decode)?
        {
            RowFileReader::Parquet => {
                let guarded =
                    self.inventory
                        .guarded_row_groups
                        .as_ref()
                        .map(|predicate| GuardedRowGroups {
                            predicate,
                            schema: self.schema(),
                        });
                let read = crate::parquet::FileRead {
                    projection,
                    deletes,
                    predicate,
                    binding: fields,
                    columns,
                    guarded,
                    text: Some(&text),
                };
                // Speculative footers would bypass the recorded data lease.
                // Start its pin at the first demanded read of each file.
                if let Some(ahead) = lookahead.filter(|_| {
                    !crate::memory::front::enabled()
                        && scope.is_some_and(|s| s.recorded_cache.is_none())
                }) {
                    // The queue reads Parquet footers. Stop a speculative wave at
                    // the first task with a different physical encoding,
                    // or the first that the late conditions leave out: the
                    // stream will not open it.
                    let join = options.join_predicate.map(Arc::as_ref);
                    let order = ahead.order;
                    let wanted = |position| {
                        let next = task_at(order, position);
                        self.same_file_format(index, next) && self.join_keeps_task(next, join)
                    };
                    if let Some(mut footer) = ahead.queue.take(
                        ahead.position,
                        ahead.end.min(plan.tasks.len()),
                        wanted,
                        |position| open(task_at(order, position)),
                    )? {
                        footer.io = configure_io(footer.io, options);
                        return Ok(ParquetRows::open_with_footer(footer, read)?);
                    }
                }
                let (mut io, key) = open(index)?;
                self.bind_ranges(&mut io, &key, file)?;
                Ok(ParquetRows::open_with_guarded_row_groups(&io, &key, read)?)
            }
        }
    }
}

impl PreparedReadPlan {
    /// What a helper reserves for the strings a column map copies: every
    /// schema name, the private delete keys and the string defaults.
    #[cfg(feature = "host-integration")]
    fn column_map_credit(
        &self,
        needs_columns: bool,
    ) -> Result<front::ExecutionPermit, TaskOpenError> {
        let maps = &self.inventory.maps;
        Ok(if needs_columns && front::on_helper() && front::enabled() {
            let names = self
                .schema()
                .fields
                .iter()
                .map(|field| &field.name)
                .chain(maps.dropped.keys());
            let defaults = self
                .schema()
                .fields
                .iter()
                .filter(|field| {
                    !field.required && field.r#type == crate::catalog::metadata::IcebergType::String
                })
                .filter_map(|field| field.initial_default.as_ref()?.as_str());
            let bytes = names
                .map(String::as_str)
                .chain(defaults)
                .try_fold(0_u64, |total, text| {
                    total.checked_add(u64::try_from(text.len()).ok()?)
                })
                .ok_or_else(|| {
                    StorageError::MemoryBudgetExhausted(
                        "helper column map strings too large".into(),
                    )
                })?;
            front::ExecutionPermit::take(bytes)?
        } else {
            front::ExecutionPermit::Free
        })
    }

    /// Refuses a projection that names a column the pinned schema dropped.
    fn refuse_dropped_columns(&self, projection: &[&str]) -> Result<(), TaskOpenError> {
        // Historical key fields are private to the delete evaluator. A
        // caller can supply its own column names, even on a worker.
        let maps = &self.inventory.maps;
        if !maps.dropped.is_empty() {
            if let Some(name) = projection
                .iter()
                .find(|name| maps.dropped.contains_key(**name))
            {
                return Err(StorageError::Decode(format!(
                    "column {name:?} is absent from the pinned schema"
                ))
                .into());
            }
        }
        Ok(())
    }

    /// Binds the handle of one data file to the range cache it may use: the
    /// recorded data of a scoped read, or the cache of the instance for a
    /// statement handle under a static grant.
    fn bind_ranges(
        &self,
        io: &mut StorageIo,
        key: &str,
        file: &DataFile,
    ) -> Result<(), StorageError> {
        let plan = self.plan();
        let scope = self.scope.as_ref();
        match scope.and_then(|s| s.recorded_cache.as_ref()) {
            Some(data) => {
                crate::reuse::ranges::bind_embedded(
                    io,
                    &self.s3,
                    key,
                    (plan.table_uuid, plan.snapshot_id, plan.schema_id),
                    data,
                    &file.file_path,
                )?;
            }
            #[cfg(feature = "host-integration")]
            None if self.static_data_grant && self.authority.owns_statement_handle(io) => {
                crate::reuse::ranges::bind(
                    io,
                    &self.s3,
                    key,
                    (plan.table_uuid, plan.snapshot_id, plan.schema_id),
                    self.instance.clone(),
                    self.range_host
                        .clone()
                        .unwrap_or_else(crate::reuse::ranges::Host::current),
                    self.data_age,
                )?;
            }
            None => {}
        }
        Ok(())
    }
}

impl TaskScope {
    /// The leader and workers bind the same physical IDs, including private
    /// keys that the selected schema omits. Only the maps enter the inventory.
    fn bind(
        root: ScopedReadRoot,
        field_mode: ScopedFieldMode,
        schema: &Schema,
        absent: AbsentFields,
        dropped: IcebergFields,
    ) -> (Self, FieldMaps) {
        let fields = schema
            .fields
            .iter()
            .map(|field| (field.name.clone(), (field.id, field.r#type.clone())))
            .chain(
                dropped
                    .iter()
                    .map(|(name, field)| (name.clone(), field.clone())),
            )
            .collect();
        (
            Self {
                recorded_cache: None,
                root,
                field_mode,
            },
            FieldMaps {
                fields,
                absent,
                dropped,
            },
        )
    }
}

/// The column map of a scoped read: the snapshot's schema, and the fields
/// it dropped as columns a file may lack (module 06b) — never projected,
/// they meet an equality delete keyed on them with NULL where a file lacks
/// them. Only a NULL key matches that component.
fn scoped_column_schema(
    schema: &Schema,
    dropped: &IcebergFields,
) -> BTreeMap<String, SchemaColumn> {
    let mut columns = column_schema_map(schema);
    columns.extend(dropped.iter().map(|(name, (id, ty))| {
        (
            name.clone(),
            SchemaColumn {
                id: *id,
                absent: crate::physical_type::arrow_type(ty).map(Absence::Null),
            },
        )
    }));
    columns
}

/// The schema the delete loader names an equality delete's key columns
/// by: the snapshot's schema, and the fields it dropped as optional fields
/// without a default (module 06b) — a key on a dropped field resolves by
/// its ID in a file that carries it and reads NULL in one that lacks it.
fn delete_key_schema(schema: &Schema, dropped: &IcebergFields) -> Schema {
    let mut extended = schema.clone();
    extended
        .fields
        .extend(
            dropped
                .iter()
                .map(|(name, (id, ty))| crate::catalog::metadata::Field {
                    id: *id,
                    name: name.clone(),
                    required: false,
                    r#type: ty.clone(),
                    doc: None,
                    initial_default: None,
                    write_default: None,
                }),
        );
    extended
}

/// The table's schema as a read needs it per column (spec 05 §4): the
/// column's field ID, and what a file that lacks the column reads for it --
/// nothing for a required column; the schema's initial default when it has
/// one this reader carries; else NULL of the reader's type when the reader
/// has the type. Nothing is the schema-drift error ([`logical_field_index`]).
pub(crate) fn column_schema_map(schema: &Schema) -> BTreeMap<String, SchemaColumn> {
    schema
        .fields
        .iter()
        .map(|field| {
            let absent = if field.required {
                None
            } else if let Some(default) = &field.initial_default {
                materialize_default(&field.r#type, default)
                    .zip(crate::physical_type::arrow_type(&field.r#type))
                    .map(|(value, ty)| Absence::Default(ty, value))
            } else {
                crate::physical_type::arrow_type(&field.r#type).map(Absence::Null)
            };
            (
                field.name.clone(),
                SchemaColumn {
                    id: field.id,
                    absent,
                },
            )
        })
        .collect()
}

/// The value an Iceberg `initial-default` names for a field of type `ty`
/// (spec 05 §4): the value of the rows in files written before the field
/// was added. The metadata carries a JSON value -- a number or a string
/// for the numeric types, as the writers spell either. `None` for a type
/// this reader does not carry a default for (every other type: the date
/// and time types, decimal, fixed, binary, uuid, and the nested, variant
/// and unknown types), and for a value that is not of the field's type --
/// an integer spelled as a float, or one the column's type cannot hold:
/// such a default is no default, and the column a file lacks stays the
/// schema-drift error.
fn materialize_default(
    ty: &crate::catalog::metadata::IcebergType,
    json: &serde_json::Value,
) -> Option<CellValue> {
    use crate::catalog::metadata::IcebergType as IT;
    let number = || match json {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.parse::<f64>().ok(),
        _ => None,
    };
    let integer = || match json {
        serde_json::Value::Number(n) => n.as_i64(),
        serde_json::Value::String(s) => s.parse::<i64>().ok(),
        _ => None,
    };
    match ty {
        IT::Boolean => json.as_bool().map(CellValue::Bool),
        IT::Int => integer()
            .filter(|v| i32::try_from(*v).is_ok())
            .map(CellValue::Int64),
        IT::Long => integer().map(CellValue::Int64),
        IT::Float => number()
            .filter(|f| f.is_finite() && crate::num::f32_from_f64(*f).is_finite())
            .map(CellValue::Float64),
        IT::Double => number().filter(|f| f.is_finite()).map(CellValue::Float64),
        IT::String => json.as_str().map(|s| CellValue::Str(s.to_owned())),
        _ => None,
    }
}

fn interrupt_io(io: StorageIo, options: ReadTaskOptions<'_>) -> StorageIo {
    match options.cancellation {
        Some(token) => io.with_cancellation(token.clone()),
        #[cfg(feature = "host-integration")]
        None => io.with_read_interrupt(options.interrupt),
        #[cfg(not(feature = "host-integration"))]
        None => io,
    }
}

fn configure_io(mut io: StorageIo, options: ReadTaskOptions<'_>) -> StorageIo {
    let interruptible = io.read_interrupt().is_some();
    let policy = options.preferences.resolve(interruptible);
    io.decode_batch_rows = policy.decode_batch_rows;
    io = io.with_read_window_growth(policy.window_growth);
    io.read_coalescing = policy.coalescing;
    io.continued_file = interruptible && options.continued_file;
    if options.rows_given {
        io.row_demand = RowDemand::More;
    }
    io.group_read_policy = policy.group;
    io.parallel_small_ranges = policy.parallel_small_ranges;
    io.range_prefetch_concurrency = policy.range_prefetch_concurrency;
    io
}

#[test]
fn read_policy_uses_the_file_interrupt_and_live_demand() {
    let token = ReadCancellation::default();
    let preferences = crate::read_policy::ReadPreferences {
        window_growth: Some(ReadWindowGrowth::Bulk),
        decode_batch_rows: crate::parquet::DecodeBatchRows::new(4096),
        group_gap_bytes: Some(1024),
        whole_group_threshold_bps: Some(4500),
        range_prefetch_concurrency: Some(99),
        parallel_small_ranges: Some(true),
        ..Default::default()
    };
    for (cancellation, continued_file) in
        [(None, true), (Some(&token), false), (Some(&token), true)]
    {
        let options = ReadTaskOptions {
            cancellation,
            preferences,
            continued_file,
            rows_given: continued_file,
            ..Default::default()
        };
        let io = StorageIo::test_handle(
            Box::new(object_store::memory::InMemory::new()),
            "read-policy",
        );
        let io = configure_io(interrupt_io(io, options), options);
        let expected = preferences.resolve(cancellation.is_some());
        assert_eq!(io.continued_file, cancellation.is_some() && continued_file);
        assert_eq!(io.row_demand == RowDemand::More, continued_file);
        assert_eq!(io.read_window_growth, expected.window_growth);
        assert_eq!(io.decode_batch_rows, expected.decode_batch_rows);
        assert_eq!(io.read_coalescing, expected.coalescing);
        assert_eq!(io.group_read_policy, expected.group);
        assert_eq!(io.parallel_small_ranges, expected.parallel_small_ranges);
        assert_eq!(
            io.range_prefetch_concurrency,
            expected.range_prefetch_concurrency
        );
    }
}

#[cfg(all(test, feature = "host-integration"))]
mod v3_position_tests {
    use super::*;
    use crate::scan::ScanPlan;
    use std::collections::BTreeSet;

    const PLAIN: &str = "s3://warehouse/ns/events/data/a.parquet";
    const VECTORED: &str = "s3://warehouse/ns/events/data/b.parquet";

    fn task(path: &str, rows: i64, sequence: i64) -> serde_json::Value {
        serde_json::json!({
            "entry": {
                "status": "Added",
                "snapshot_id": 1,
                "sequence_number": sequence,
                "file_sequence_number": sequence,
                "data_file": {
                    "content": "Data",
                    "file_path": path,
                    "file_format": "PARQUET",
                    "partition": null,
                    "record_count": rows,
                    "file_size_in_bytes": 1,
                    "referenced_data_file": null,
                    "content_offset": null,
                    "content_size_in_bytes": null,
                    "column_sizes": {},
                    "value_counts": {},
                    "null_value_counts": {},
                    "nan_value_counts": {},
                    "lower_bounds": {},
                    "upper_bounds": {},
                    "key_metadata": null,
                    "split_offsets": null,
                    "equality_ids": null,
                    "sort_order_id": null
                }
            },
            "sequence_number": sequence,
            "partition_spec_id": 0,
            "partitioned": false
        })
    }

    /// A scoped v3 plan of two three-row files at sequence 1: `a.parquet`
    /// carries no deletion vector, the vector of `b.parquet` masks position 1.
    fn plan() -> PreparedReadPlan {
        let plan: ScanPlan = serde_json::from_value(serde_json::json!({
            "table_uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "schema_id": 0,
            "default_spec_id": 0,
            "snapshot_id": 1,
            "tasks": [task(PLAIN, 3, 1), task(VECTORED, 3, 1)],
            "delete_tasks": [],
            "total_rows": 6,
            "data_files": 2,
            "files_before_pruning": 2,
            "files_after_pruning": 2,
            "scoped_v3_data": null
        }))
        .unwrap();
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": []
        }))
        .unwrap();
        let mut deletes = LoadedDeletes {
            scoped_v3: true,
            ..LoadedDeletes::default()
        };
        deletes
            .deletion_vectors
            .insert(VECTORED.into(), (1, std::sync::Arc::new([1].into())));
        PreparedReadPlan {
            inventory: Arc::new(ReadInventory {
                plan,
                schema,
                ambiguous_field_ids: None,
                maps: FieldMaps::default(),
                deletes,
                predicate: None,
                task_only: false,
                guarded_row_groups: None,
                decimal_batch_mask: None,
            }),
            scope: None,
            s3: S3Options::default(),
            authority: ReadAuthority::PerOpen,
            static_data_grant: false,
            #[cfg(all(test, feature = "host-integration"))]
            direct_managed: false,
            instance: None,
            #[cfg(feature = "host-integration")]
            data_age: None,
            #[cfg(feature = "host-integration")]
            range_host: None,
            skip_file_head: false,
        }
    }

    fn scoped_plan(absent: AbsentFields) -> PreparedReadPlan {
        scoped_plan_with_drops(absent, BTreeMap::new())
    }

    fn scoped_plan_with_drops(absent: AbsentFields, dropped: IcebergFields) -> PreparedReadPlan {
        let mut prepared = plan();
        let inventory = Arc::get_mut(&mut prepared.inventory).unwrap();
        inventory.schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "long", "required": true}
            ]
        }))
        .unwrap();
        let (scope, maps) = TaskScope::bind(
            ScopedReadRoot::parse_s3("s3://warehouse/ns/events".into()).unwrap(),
            ScopedFieldMode::Evolved,
            &inventory.schema,
            absent,
            dropped,
        );
        inventory.maps = maps;
        prepared.scope = Some(scope);
        prepared
    }

    #[test]
    fn helper_map_funds_names_and_string_defaults_before_file_resolution() {
        use crate::memory::read::ReadBudget;

        let mut prepared = plan();
        let inventory = Arc::get_mut(&mut prepared.inventory).unwrap();
        inventory.schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "note", "type": "string", "required": false,
                 "initial-default": "été"},
                {"id": 2, "name": "clé", "type": "string", "required": true,
                 "initial-default": "ignored"},
                {"id": 3, "name": "grade", "type": "long", "required": false,
                 "initial-default": "17"},
                {"id": 4, "name": "city", "type": "string", "required": false,
                 "initial-default": "東京"}
            ]
        }))
        .unwrap();
        // Bypass plan validation to stop after building the column map,
        // before opening storage. Task zero has no applicable deletes.
        let tasks = &mut inventory.plan.tasks;
        tasks[0].entry.data_file.file_format = "ORC".into();
        let read = prepared.helper_read(&ReadCancellation::default()).unwrap();
        std::thread::spawn(move || {
            let open = || read.open_task(0, &[], ReadTaskOptions::default());
            let names = "note".len() + "clé".len() + "grade".len() + "city".len();
            let bytes = (names + "été".len() + "東京".len()) as u64;
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));

            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(
                    open(),
                    Err(TaskOpenError::Storage(StorageError::MemoryBudgetExhausted(
                        _
                    )))
                ),
                "file resolution began one UTF-8 column map byte short"
            );
            drop(held);
            assert_eq!(credit.free(), bytes);
            assert!(matches!(
                open(),
                Err(TaskOpenError::Storage(StorageError::Decode(message)))
                    if message.contains("unsupported Iceberg row file format (ORC)")
            ));
            assert_eq!(credit.free(), bytes);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_map_funds_scoped_names_only_when_needed_and_after_projection_checks() {
        use crate::catalog::metadata::IcebergType;
        use crate::memory::read::ReadBudget;

        let helper = |mut prepared: PreparedReadPlan| {
            prepared.direct_managed = true;
            let inventory = Arc::get_mut(&mut prepared.inventory).unwrap();
            inventory.plan.tasks[0].entry.data_file.file_format = "ORC".into();
            prepared.helper_read(&ReadCancellation::default()).unwrap()
        };
        let unchanged = helper(scoped_plan(BTreeSet::new()));
        let evolved = helper(scoped_plan_with_drops(
            BTreeSet::from([3]),
            BTreeMap::from([("privé".into(), (3, IcebergType::Long))]),
        ));
        std::thread::spawn(move || {
            let bytes = ("id".len() + "privé".len()) as u64;
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            let all = front::ExecutionPermit::take(bytes).unwrap();
            assert!(matches!(
                unchanged.open_task(0, &[], ReadTaskOptions::default()),
                Err(TaskOpenError::Storage(StorageError::Decode(message)))
                    if message.contains("unsupported Iceberg row file format (ORC)")
            ));
            assert!(matches!(
                evolved.open_task(0, &["privé"], ReadTaskOptions::default()),
                Err(TaskOpenError::Storage(StorageError::Decode(message)))
                    if message == "column \"privé\" is absent from the pinned schema"
            ));
            drop(all);
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(
                    evolved.open_task(0, &[], ReadTaskOptions::default()),
                    Err(TaskOpenError::Storage(StorageError::MemoryBudgetExhausted(
                        _
                    )))
                ),
                "file resolution began one scoped name byte short"
            );
            drop(held);
            assert_eq!(credit.free(), bytes);
            assert!(matches!(
                evolved.open_task(0, &[], ReadTaskOptions::default()),
                Err(TaskOpenError::Storage(StorageError::Decode(message)))
                    if message.contains("unsupported Iceberg row file format (ORC)")
            ));
            assert_eq!(credit.free(), bytes);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_map_overlaps_parquet_open_and_refunds_before_pull() {
        use crate::memory::read::ReadBudget;
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.parquet");
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut prepared = plan();
        let inventory = Arc::get_mut(&mut prepared.inventory).unwrap();
        inventory.schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "long", "required": false},
                {"id": 2, "name": "tag", "type": "string", "required": false,
                 "initial-default": "été"}
            ]
        }))
        .unwrap();
        let tasks = &mut inventory.plan.tasks;
        tasks[0].entry.data_file.file_path = format!("file://{}", path.display());
        let read = prepared.helper_read(&ReadCancellation::default()).unwrap();
        std::thread::spawn(move || {
            crate::storage::test_allow_local_stores();
            let open = || read.open_task(0, &[], ReadTaskOptions::default());
            // A zero-column read needs one logical name, one mask entry
            // and the original group list while the map still owns both
            // column names and the default for tag.
            let scratch = size_of::<&str>() + size_of::<bool>() + size_of::<usize>();
            let extra = (scratch + "id".len() + "tag".len() + "été".len()) as u64;
            let total = front::MINIMUM_WINDOW + extra;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(
                    open(),
                    Err(TaskOpenError::Storage(StorageError::MemoryBudgetExhausted(
                        _
                    )))
                ),
                "Parquet opened one overlapping column map byte short"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            let mut rows = open().unwrap();
            assert_eq!(credit.free(), extra);
            assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [0, 1, 2]);
            drop(rows);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helper_predicates_require_exclusive_attachment_even_without_pruning() {
        let mut read = scoped_plan(AbsentFields::default());
        read.direct_managed = true;
        let tasks = read.plan().clone();
        let base = ScanPredicate::NotNull { field: "id".into() };
        let hint = ScanPredicate::Ge {
            field: "id".into(),
            value: 2.into(),
        };
        read.add_task_predicate(base.clone()).unwrap();
        let helper = read.helper_read(&ReadCancellation::default()).unwrap();
        assert!(matches!(
            read.add_task_predicate(hint.clone()),
            Err(StorageError::Config(_))
        ));
        assert_eq!(
            read.to_export().predicate,
            helper.to_export().predicate,
            "changed a prepared predicate during a helper read"
        );
        drop(helper);
        read.add_task_predicate(hint.clone()).unwrap();
        assert_eq!(
            read.to_export().predicate,
            Some(ScanPredicate::And(vec![base, hint]))
        );
        assert_eq!(read.plan(), &tasks);
    }

    /// Whether the task check skips the first file by a range beyond its
    /// bounds. Otherwise its open decides, from the footer.
    fn range_skips_first_file(read: &PreparedReadPlan) -> bool {
        let hint = ScanPredicate::Ge {
            field: "id".into(),
            value: 10.into(),
        };
        assert!(read.permits_join_coverage("id"));
        let skipped = !read.join_keeps_task(0, Some(&hint));
        let range = Arc::new(hint.clone());
        let options = |join, paired_out| ReadTaskOptions {
            join_predicate: join,
            paired_out,
            ..Default::default()
        };
        assert_eq!(read.rules_out(0, &options(Some(&range), false)), !skipped);
        assert_eq!(read.rules_out(0, &options(None, true)), !skipped);
        assert!(!read.rules_out(0, &options(None, false)));
        // One proved part of a conjunction would be enough.
        let both = ScanPredicate::And(vec![hint.clone(), hint]);
        assert_eq!(read.join_keeps_task(0, Some(&both)), !skipped);
        skipped
    }

    #[test]
    fn a_file_that_may_be_ruled_out_defers_deletes_it_cannot_apply() {
        let mut read = plan();
        let inventory = Arc::get_mut(&mut read.inventory).unwrap();
        inventory
            .deletes
            .equality
            .push(crate::parquet::EqDeleteMatch {
                columns: vec!["id".into()],
                values: vec![crate::parquet::CellValue::Int64(7)],
                sequence_number: 9,
            });
        let mut task = read.plan().tasks[0].clone();
        task.partitioned = true;
        assert!(read.task_deletes(&task, false).is_err());
        assert!(read.task_deletes(&task, true).is_ok());
    }

    #[test]
    fn late_coverage_needs_field_identity_on_every_worker() {
        let bounded = |mut read: PreparedReadPlan| {
            let inventory = Arc::get_mut(&mut read.inventory).unwrap();
            let file = &mut inventory.plan.tasks[0].entry.data_file;
            file.lower_bounds.insert(1, 5_i64.to_le_bytes().to_vec());
            file.upper_bounds.insert(1, 5_i64.to_le_bytes().to_vec());
            read
        };
        let scoped = bounded(scoped_plan(AbsentFields::new()));
        let mut export = scoped.to_export();
        // Evolved bound reads resolve physical IDs and need no name history.
        let evolved = PreparedReadPlan::from_export(scoped.to_export()).unwrap();
        assert!(range_skips_first_file(&evolved));
        export.root_uri = None;
        export.field_mode = None;
        let import =
            |wire| PreparedReadPlan::from_export(serde_json::from_value(wire).unwrap()).unwrap();
        let wire = serde_json::to_value(export).unwrap();
        assert!(wire.get("ambiguous_field_ids").is_none());
        let unproved = import(wire);
        assert!(!range_skips_first_file(&unproved));

        let history = [unproved.schema().clone()];
        let stable = unproved.with_schema_history(&history).unwrap();
        let wire = serde_json::to_value(stable.to_export()).unwrap();
        assert_eq!(wire["ambiguous_field_ids"], serde_json::json!([]));
        assert!(range_skips_first_file(&import(wire)));
        // One schema other than the first does not show what came before it.
        // A bound read may then use its metrics only where it goes by ID.
        for (schema_id, mode, skips) in [
            (0, ScopedFieldMode::Stable, true),
            (1, ScopedFieldMode::Stable, false),
            (1, ScopedFieldMode::StableFullSchema, false),
            (1, ScopedFieldMode::Evolved, true),
        ] {
            let mut bound = bounded(scoped_plan(AbsentFields::default()));
            bound.scope.as_mut().unwrap().field_mode = mode;
            let inventory = Arc::get_mut(&mut bound.inventory).unwrap();
            inventory.schema.schema_id = schema_id;
            assert_eq!(range_skips_first_file(&bound), skips, "{schema_id}");
        }
        // A mixed v2 predicate can restrict rows only after the file has
        // passed the full projection check. A worker inherits that limit.
        let mut mixed = bounded(scoped_plan(AbsentFields::new()));
        mixed.scope.as_mut().unwrap().field_mode = ScopedFieldMode::StableFullSchema;
        Arc::get_mut(&mut mixed.inventory).unwrap().schema.schema_id = 1;
        let filter = ScanPredicate::Ge {
            field: "id".into(),
            value: 10.into(),
        };
        mixed.add_task_predicate(filter).unwrap();
        let worker = import(serde_json::to_value(mixed.to_export()).unwrap());
        for read in [&mixed, &worker] {
            assert!(read.names_unproved());
            assert!(!read.permits_join_coverage("id"));
            assert!(!read.rules_out(0, &ReadTaskOptions::default()));
        }
        for (id, name) in [(1, "other"), (2, "id")] {
            let mut duplicate = stable.to_export();
            let mut field = duplicate.schema.fields[0].clone();
            field.id = id;
            field.name = name.into();
            duplicate.schema.fields.push(field);
            // Neither does a pair of keys decide at the open.
            duplicate.ambiguous_field_ids = None;
            let duplicate = PreparedReadPlan::from_export(duplicate).unwrap();
            assert!(!duplicate.permits_join_coverage("id"));
            let paired = ReadTaskOptions {
                paired_out: true,
                ..Default::default()
            };
            assert!(duplicate.names_unproved() && !duplicate.rules_out(0, &paired));
        }
    }

    #[test]
    fn decimal_mask_never_becomes_a_storage_predicate() {
        let mut read = scoped_plan(AbsentFields::default());
        let inventory = Arc::get_mut(&mut read.inventory).unwrap();
        inventory.deletes = LoadedDeletes::default();
        inventory.schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "long", "required": true},
                {"id": 2, "name": "amount", "type": "decimal(4,2)", "required": false}
            ]
        }))
        .unwrap();
        let mut read = PreparedReadPlan::from_export(read.to_export()).unwrap();
        assert!(read.enable_full_schema_projection());
        let hint = ScanPredicate::NotNull {
            field: "amount".into(),
        };
        let tasks = read.plan().clone();
        read.set_decimal_batch_mask(hint.clone()).unwrap();
        let wire = serde_json::to_value(read.to_export()).unwrap();
        let worker = PreparedReadPlan::from_export(serde_json::from_value(wire).unwrap()).unwrap();
        for plan in [&read, &worker] {
            let inv = &plan.inventory;
            assert_eq!(plan.plan(), &tasks);
            assert!(inv.predicate.is_none() && inv.guarded_row_groups.is_none());
            assert!(!plan.permits_join_coverage("id"));
            assert_eq!(inv.decimal_batch_mask.as_deref(), Some(&hint));
        }
    }

    #[test]
    fn helper_predicates_share_only_within_one_admission() {
        let base = ScanPredicate::NotNull { field: "id".into() };
        let guard = ScanPredicate::Ge {
            field: "id".into(),
            value: 7.into(),
        };
        let mut export = scoped_plan(AbsentFields::default()).to_export();
        export.predicate = Some(base.clone());
        let mut original = PreparedReadPlan::from_export(export)
            .unwrap()
            .with_guarded_row_groups(Some(guard.clone()))
            .unwrap();
        original.direct_managed = true;
        let helper = original.helper_read(&ReadCancellation::default()).unwrap();
        let wire = serde_json::to_value(original.to_export()).unwrap();
        let imported =
            PreparedReadPlan::from_export(serde_json::from_value(wire.clone()).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(imported.to_export()).unwrap(), wire);

        let roots = &original.inventory;
        assert_eq!(roots.predicate.as_ref(), Some(&base));
        assert_eq!(
            roots.guarded_row_groups,
            Some(ScanPredicate::PruningOnly(Box::new(guard)))
        );
        for (own, shared, separate) in [
            (
                &roots.predicate,
                &helper.inventory.predicate,
                &imported.inventory.predicate,
            ),
            (
                &roots.guarded_row_groups,
                &helper.inventory.guarded_row_groups,
                &imported.inventory.guarded_row_groups,
            ),
        ] {
            let root = own.as_ref().unwrap();
            assert!(
                std::ptr::eq(root, shared.as_ref().unwrap()),
                "helper copied a prepared predicate"
            );
            assert!(!std::ptr::eq(root, separate.as_ref().unwrap()));
        }
        // Clearing or replacing a guard must not mutate another plan.
        for replacement in [None, Some(base.clone())] {
            let late = original.helper_read(&ReadCancellation::default()).unwrap();
            assert!(matches!(
                late.with_guarded_row_groups(replacement),
                Err(StorageError::Config(_))
            ));
            assert_eq!(serde_json::to_value(helper.to_export()).unwrap(), wire);
        }
        drop(helper);
        let changed = original
            .with_guarded_row_groups(Some(base.clone()))
            .unwrap();
        assert_eq!(
            changed.inventory.guarded_row_groups,
            Some(ScanPredicate::PruningOnly(Box::new(base)))
        );
        let cleared = changed.with_guarded_row_groups(None).unwrap();
        let mut legacy = wire;
        legacy
            .as_object_mut()
            .unwrap()
            .remove("guarded_row_groups")
            .unwrap();
        assert_eq!(serde_json::to_value(cleared.to_export()).unwrap(), legacy);
        let restored =
            PreparedReadPlan::from_export(serde_json::from_value(legacy.clone()).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(restored.to_export()).unwrap(), legacy);
    }

    #[test]
    fn helper_schemas_are_shared_only_within_one_admission() {
        let prepare = || {
            let schema = serde_json::from_value(serde_json::json!({
                "type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "type": "long", "required": true},
                    {"id": 2, "name": "note", "type": "string", "required": false,
                     "initial-default": "été"},
                    {"id": 3, "name": "details", "required": false,
                     "type": {"type": "struct", "fields": [
                         {"id": 4, "name": "city", "type": "string", "required": false}
                     ]}}
                ]
            }))
            .unwrap();
            PreparedReadPlan::legacy_under(
                plan().plan().clone(),
                schema,
                S3Options::default(),
                None,
                ReadAuthority::PerOpen,
            )
            .unwrap()
        };
        let original = prepare();
        let other = prepare();
        let first = original.helper_read(&ReadCancellation::default()).unwrap();
        let second = original.helper_read(&ReadCancellation::default()).unwrap();
        let export = original.to_export();
        let wire = serde_json::to_vec(&export).unwrap();
        let imported =
            PreparedReadPlan::from_export(serde_json::from_slice(&wire).unwrap()).unwrap();
        for helper in [&first, &second] {
            assert!(std::ptr::eq(original.schema(), helper.schema()));
        }
        for independent in [other.schema(), &export.schema, imported.schema()] {
            assert_eq!(original.schema(), independent);
            assert_ne!(
                original.schema().fields.as_ptr(),
                independent.fields.as_ptr()
            );
        }
        drop(original);
        drop(first);
        assert_eq!(second.schema(), imported.schema());
        assert_eq!(serde_json::to_vec(&second.to_export()).unwrap(), wire);
    }

    #[test]
    fn helper_field_maps_are_shared_only_within_one_admission() {
        use crate::catalog::metadata::IcebergType;

        let prepare = || {
            let mut read = scoped_plan_with_drops(
                BTreeSet::from([3]),
                BTreeMap::from([("privé".into(), (3, IcebergType::Long))]),
            );
            read.direct_managed = true;
            read
        };
        let leader = prepare();
        let independent = prepare();
        let first = leader.helper_read(&ReadCancellation::default()).unwrap();
        let second = leader.helper_read(&ReadCancellation::default()).unwrap();
        let export = leader.to_export();
        let wire = serde_json::to_vec(&export).unwrap();
        let worker = PreparedReadPlan::from_export(serde_json::from_slice(&wire).unwrap()).unwrap();
        let original = &leader.inventory.maps;
        for helper in [&first, &second] {
            let shared = &helper.inventory.maps;
            assert!(std::ptr::eq(original, shared));
            assert!(!std::ptr::eq(
                leader.scope.as_ref().unwrap(),
                helper.scope.as_ref().unwrap(),
            ));
        }
        for other in [&independent, &worker] {
            let separate = &other.inventory.maps;
            assert!(!std::ptr::eq(original, separate));
        }
        drop(leader);
        drop(first);
        assert_eq!(serde_json::to_vec(&second.to_export()).unwrap(), wire);
        for read in [&second, &worker] {
            assert!(matches!(
                read.open_task(0, &["privé"], ReadTaskOptions::default()),
                Err(TaskOpenError::Storage(StorageError::Decode(message)))
                    if message == "column \"privé\" is absent from the pinned schema"
            ));
        }
    }

    #[test]
    fn worker_field_maps_require_a_complete_scope() {
        use crate::catalog::metadata::IcebergType;

        let leader = scoped_plan_with_drops(
            BTreeSet::from([3]),
            BTreeMap::from([("grade".into(), (3, IcebergType::Long))]),
        );
        for drop_root in [true, false] {
            let mut export = leader.to_export();
            if drop_root {
                export.root_uri = None;
            } else {
                export.field_mode = None;
            }
            assert!(matches!(
                PreparedReadPlan::from_export(export),
                Err(message) if message == "plan import: the exported scope is incomplete"
            ));
        }

        // A legacy plan cannot acquire a binding from stray map entries.
        let mut export = plan().to_export();
        let scoped = leader.to_export();
        export.dropped = scoped.dropped;
        export.absent = scoped.absent;
        let legacy = PreparedReadPlan::from_export(export).unwrap();
        assert!(!legacy.is_scoped());
        assert!(legacy.inventory.maps.fields.is_empty());
        let exported = legacy.to_export();
        assert!(exported.absent.is_empty());
        assert!(exported.dropped.is_empty());
    }

    #[test]
    fn helper_snapshots_share_inventory_and_delete_membership_only_with_their_admission() {
        let mut original = scoped_plan(AbsentFields::default());
        original.direct_managed = true;
        let other = scoped_plan(AbsentFields::default());
        let lifetime = Arc::downgrade(&original.inventory);
        let first = original.helper_read(&ReadCancellation::default()).unwrap();
        let second = original.helper_read(&ReadCancellation::default()).unwrap();
        for helper in [&first, &second] {
            assert!(Arc::ptr_eq(&original.inventory, &helper.inventory));
            assert!(!Arc::ptr_eq(&other.inventory, &helper.inventory));
            assert!(helper.helper_read(&ReadCancellation::default()).is_none());
        }
        let wire = serde_json::to_vec(&original.to_export()).unwrap();
        let imported =
            PreparedReadPlan::from_export(serde_json::from_slice(&wire).unwrap()).unwrap();
        assert_eq!(imported.plan(), original.plan());
        assert!(!Arc::ptr_eq(&imported.inventory, &original.inventory));
        assert!(imported.helper_read(&ReadCancellation::default()).is_none());
        drop(original);
        assert!(!first.v3_position_is_live(1, 1));
        drop(first);
        assert!(second.v3_position_is_live(1, 2));
        assert!(!second.v3_position_is_live(1, 1));
        drop(second);
        assert!(lifetime.upgrade().is_none());
        assert!(!imported.v3_position_is_live(1, 1));
        assert!(imported.v3_position_is_live(1, 2));
    }

    fn worker_range_leader() -> PreparedReadPlan {
        worker_range_leader_at("http://127.0.0.1:9000".into(), false)
    }

    fn worker_range_leader_at(endpoint: String, path_style: bool) -> PreparedReadPlan {
        let mut leader = plan();
        Arc::get_mut(&mut leader.inventory).unwrap().deletes = LoadedDeletes::default();
        leader.s3 = S3Options {
            endpoint: Some(endpoint),
            path_style,
            access_key_id: Some("leader-key".into()),
            secret_access_key: Some("leader-secret".into()),
            ..Default::default()
        };
        let _scope = crate::reuse::scope::implicit();
        leader.authority = crate::reuse::scope::storage_handle(PLAIN, &leader.s3)
            .unwrap()
            .2;
        leader.with_static_data_grant(true)
    }

    #[test]
    fn statement_handle_release_with_idle_scan_helpers() {
        check_statement_handle_release(None);
    }

    #[test]
    fn statement_handle_release_with_a_cancelled_helper_read() {
        let origin = tiny_http::Server::http("127.0.0.1:0").unwrap();
        check_statement_handle_release(Some(&origin));
    }

    fn check_statement_handle_release(origin: Option<&tiny_http::Server>) {
        use crate::cache::BlockCache;
        use crate::scan_helpers::{HelperPlan, Limits, ScanPool};
        use std::thread;

        enum Last {
            Statement,
            Pool,
            OtherThread,
        }

        let caller = thread::current().id();
        for last in [Last::Statement, Last::Pool, Last::OtherThread] {
            let statement = crate::reuse::scope::implicit();
            let read = if let Some(server) = origin {
                let endpoint = format!("http://{}", server.server_addr());
                let mut read = worker_range_leader_at(endpoint, true).with_static_data_grant(false);
                // Ask for the footer directly, without a preceding HEAD.
                read.skip_file_head = true;
                let tasks = &mut Arc::get_mut(&mut read.inventory).unwrap().plan.tasks;
                tasks[0].entry.data_file.file_size_in_bytes = 4096;
                read
            } else {
                worker_range_leader()
            };
            let ReadAuthority::Shared { handle, .. } = &read.authority else {
                panic!("expected a shared statement handle");
            };
            let cache = BlockCache::new(32);
            let scope = Arc::clone(&handle.scope_id);
            let guard = handle.scope_guard.as_ref().unwrap();
            let ended = Arc::clone(&guard.dropped_on);
            let owners = Arc::downgrade(guard);
            cache.keep_bytes(handle, "key", b"abc", false);
            let still_live = || {
                assert_eq!(ended.get(), None);
                assert_eq!(cache.scoped_entries(&scope), (1, 3));
            };

            let token = ReadCancellation::default();
            let plan =
                HelperPlan::new(&read, vec![], ReadTaskOptions::default(), token.clone()).unwrap();
            let limits = Limits {
                workers: 2,
                batches: 2,
                bytes: 1024,
                execution_bytes: 0,
                caller_bytes: 0,
            };
            let mut pool = ScanPool::start(plan, limits).unwrap();
            let mut check_pool = || {
                if let Some(server) = origin {
                    cancel_held_open(&mut pool, server, || {
                        still_live();
                        owners.strong_count()
                    });
                    assert!(token.is_cancelled());
                }
                assert_eq!(pool.work().batches, [0, 0]);
            };
            let expected = match last {
                Last::Statement => {
                    drop(read);
                    check_pool();
                    drop(pool);
                    still_live();
                    drop(statement);
                    caller
                }
                Last::Pool => {
                    drop((read, statement));
                    check_pool();
                    still_live();
                    drop(pool);
                    caller
                }
                Last::OtherThread => {
                    // Control: an escaped clone moves cleanup to its last owner.
                    let escaped = Arc::clone(handle);
                    drop(read);
                    check_pool();
                    drop((pool, statement));
                    still_live();
                    let worker = thread::spawn(move || drop(escaped));
                    let id = worker.thread().id();
                    worker.join().unwrap();
                    assert_ne!(id, caller);
                    id
                }
            };
            assert_eq!(ended.get(), Some(&expected));
            assert_eq!(cache.scoped_entries(&scope), (0, 0));
        }
    }

    fn cancel_held_open(
        pool: &mut crate::scan_helpers::ScanPool,
        server: &tiny_http::Server,
        live_handles: impl Fn() -> usize,
    ) {
        use crate::scan_helpers::{Pull, UnitError};
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        const TIMEOUT: Duration = Duration::from_secs(10);
        assert!(matches!(
            pool.next_interruptible(|| false),
            Ok(Pull::Open(1))
        ));
        assert!(server.try_recv().unwrap().is_none());
        let before = live_handles();
        std::thread::scope(|scope| {
            let start = Instant::now();
            let mut release = None;
            let result = pool.open(1, || {
                let Some(get) = server.try_recv().unwrap() else {
                    assert!(start.elapsed() < TIMEOUT, "helper did not reach the origin");
                    return false;
                };
                assert_eq!(get.method(), &tiny_http::Method::Get);
                assert_eq!(get.url(), "/warehouse/ns/events/data/a.parquet");
                assert!(get.headers().iter().any(|h| h.field.equiv("Range")));
                assert!(get.headers().iter().any(|h| {
                    h.field.equiv("Authorization")
                        && h.value.as_str().contains("Credential=leader-key/")
                }));
                assert!(
                    live_handles() > before,
                    "worker did not borrow the statement handle"
                );

                // Bound a broken join. Unwinding also releases the request.
                let (done, wait) = mpsc::channel();
                release = Some(done);
                scope.spawn(move || {
                    let outcome = wait.recv_timeout(TIMEOUT);
                    let _ = get.respond(tiny_http::Response::empty(404));
                    assert_ne!(outcome, Err(mpsc::RecvTimeoutError::Timeout));
                });
                true
            });
            assert!(matches!(result, Err(UnitError::Cancelled)), "{result:?}");
            assert_eq!(live_handles(), before);
            assert!(matches!(pool.next_interruptible(|| false), Ok(Pull::End)));
            release.expect("missing GET").send(()).unwrap();
        });
        assert!(server.try_recv().unwrap().is_none());
    }

    #[test]
    fn an_ordinary_read_lends_helpers_its_statement_handle_and_caches() {
        use crate::reuse::ranges::Host;
        use crate::storage::test_remote_opens;
        let mut read = worker_range_leader();
        // The client a scan captures when the instance cache is on.
        crate::reuse::ranges::instance::attach_catalog(
            Some("helper-test".into()),
            [1, 2, 3, 4],
            [b"route"; 4],
        );
        read.set_instance();
        crate::reuse::ranges::instance::attach_catalog(None, [0; 4], [b""; 4]);
        assert_eq!(read.helper_refusal(), None);

        let token = ReadCancellation::default();
        let helper = read.helper_read(&token).unwrap();
        assert!(Arc::ptr_eq(&read.inventory, &helper.inventory));
        assert!(helper.static_data_grant);
        assert!(helper.instance.as_ref().unwrap().available());
        // The ranges go to the pool of the thread that lends the read.
        let lent = helper.range_host.clone().unwrap();
        assert!(lent.same_pool(&Host::current()));
        // A read without the grant lends none either.
        let plain = worker_range_leader().with_static_data_grant(false);
        assert!(!plain.helper_read(&token).unwrap().static_data_grant);
        std::thread::spawn(move || {
            assert!(!lent.same_pool(&Host::current()));
            let before = test_remote_opens();
            let (io, _) = helper
                .authority
                .open(PLAIN, Some(&helper.s3), None)
                .unwrap();
            assert!(read.authority.owns_statement_handle(&io));
            assert_eq!(test_remote_opens(), before);
            // The caller's handle keeps its own interrupt, which is none.
            assert!(io.read_interrupt().is_none());
            token.cancel();
            let options = ReadTaskOptions {
                cancellation: Some(&token),
                ..Default::default()
            };
            assert!(matches!(
                interrupt_io(io, options).read_interrupt().unwrap().check(),
                Err(StorageError::ReadInterrupted)
            ));
        })
        .join()
        .unwrap();
    }

    #[test]
    fn helpers_refuse_a_bound_read_and_a_scan_handle_without_its_root() {
        assert_eq!(plan().helper_refusal(), None, "an open per object");
        let bound = scoped_plan(AbsentFields::default());
        assert_eq!(bound.helper_refusal(), Some(c"bound read"));
        let mut rootless = worker_range_leader();
        let ReadAuthority::Shared { handle, .. } = rootless.authority else {
            panic!("no statement handle");
        };
        rootless.authority = ReadAuthority::Scan { handle };
        rootless.instance = None;
        assert_eq!(rootless.helper_refusal(), Some(c"bound read"));
    }

    #[test]
    fn helper_admission_never_substitutes_statement_authority_for_a_bound_root() {
        let leader = worker_range_leader();
        assert!(matches!(leader.authority, ReadAuthority::Shared { .. }));
        let mut read = scoped_plan(AbsentFields::default());
        read.direct_managed = true;
        read.authority = leader.authority;
        read.s3 = leader.s3;
        // This combination cannot be made by a normal bound admission.
        // Refuse it before falling through to a per-object open.
        assert!(
            read.helper_read(&ReadCancellation::default()).is_none(),
            "mixed statement and bound authority entered the helper"
        );
    }

    #[test]
    fn helper_clone_keeps_the_scan_handle_and_checks_each_open() {
        use crate::storage::test_remote_opens;
        let mut read = scoped_plan(AbsentFields::default());
        read.direct_managed = true;
        read.s3 = S3Options {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        };
        let handle = Arc::new(
            read.scope
                .as_ref()
                .unwrap()
                .root
                .open_handle(PLAIN, &read.s3)
                .unwrap(),
        );
        read.authority = ReadAuthority::Scan {
            handle: Arc::clone(&handle),
        };
        let token = ReadCancellation::default();
        let first = read.helper_read(&token).unwrap();
        let sibling = read.helper_read(&ReadCancellation::default()).unwrap();
        drop(read);
        std::thread::spawn(move || {
            let before = test_remote_opens();
            let open = |plan: &PreparedReadPlan, uri: &str| {
                let ReadAuthority::Scan { handle: used } = &plan.authority else {
                    panic!("lost scan authority");
                };
                assert!(Arc::ptr_eq(used, &handle));
                let root = &plan.scope.as_ref().unwrap().root;
                plan.authority.open(uri, Some(&plan.s3), Some(root))
            };
            assert!(matches!(
                open(&first, "s3://warehouse/ns/other/data/x.parquet"),
                Err(StorageError::ReadDenied(_))
            ));
            assert!(matches!(
                open(&first, "s3://other/ns/events/data/a.parquet"),
                Err(StorageError::ReadDenied(_))
            ));
            let (io, _) = open(&first, PLAIN).unwrap();
            token.cancel();
            assert!(matches!(
                io.read_interrupt().unwrap().check(),
                Err(StorageError::ReadInterrupted)
            ));
            assert!(matches!(
                open(&first, PLAIN),
                Err(StorageError::ReadInterrupted)
            ));
            let (other, _) = open(&sibling, VECTORED).unwrap();
            other.read_interrupt().unwrap().check().unwrap();
            assert!(handle.read_interrupt().is_none());
            assert_eq!(test_remote_opens(), before);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn worker_range_hint_exports_only_the_eligible_bucket() {
        let leader = worker_range_leader();
        let wire = serde_json::to_string(&leader.to_export()).unwrap();
        assert!(!wire.contains("leader-key") && !wire.contains("leader-secret"));
        let value: serde_json::Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(value["worker_bucket"], "warehouse");
        let normal = PreparedReadPlan::from_export(serde_json::from_str(&wire).unwrap()).unwrap();
        assert!(matches!(normal.authority, ReadAuthority::PerOpen));
        assert!(!normal.static_data_grant);
        for other in [
            leader.with_static_data_grant(false),
            scoped_plan(AbsentFields::default()),
            plan().with_static_data_grant(true),
        ] {
            let value = serde_json::to_value(other.to_export()).unwrap();
            assert!(value.get("worker_bucket").is_none());
        }
    }

    /// A worker always asks on its own account; it takes the leader's rule,
    /// and only together with its own admission.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_worker_and_a_helper_read_under_the_leaders_rule_for_data_checks() {
        use crate::reuse::ranges::instance::attach_catalog;
        use crate::reuse::{data_age, scope};
        let attach = |address: &str| attach_catalog(Some(address.into()), [1, 2, 3, 4], [b"r"; 4]);
        let prepared = |writes| {
            scope::enter_as(1, writes);
            let leader = worker_range_leader();
            scope::leave(1);
            leader
        };
        let import = |leader: &PreparedReadPlan, plain: bool| {
            let wire = serde_json::to_vec(&leader.to_export()).unwrap();
            let export: PlanExport = serde_json::from_slice(&wire).unwrap();
            scope::enter_as(2, true);
            let read = if plain {
                PreparedReadPlan::from_export(export)
            } else {
                PreparedReadPlan::from_worker_export(export, Some("k".into()), Some("s".into()))
            };
            scope::leave(2);
            read.unwrap()
        };
        attach("owner");
        assert_eq!(prepared(false).data_age, None, "off");
        assert!(!serde_json::to_string(&prepared(false).to_export())
            .unwrap()
            .contains("data_age"));

        data_age::set_max_age(std::time::Duration::from_secs(300));
        let leader = prepared(false);
        assert!(leader.data_age.unwrap().takes());
        let helper = leader.helper_read(&ReadCancellation::default()).unwrap();
        assert_eq!(helper.data_age, leader.data_age);
        let write = prepared(true);
        assert!(!write.data_age.unwrap().takes());
        // The worker's own setting is not asked.
        data_age::set_max_age(std::time::Duration::ZERO);
        assert_eq!(import(&leader, false).data_age, leader.data_age);
        assert_eq!(import(&leader, true).data_age, None);
        data_age::set_max_age(std::time::Duration::from_secs(300));
        assert_eq!(import(&write, false).data_age, write.data_age);
        // No owner to ask: no record.
        attach("");
        assert_eq!(import(&leader, false).data_age, None);
        assert_eq!(prepared(false).data_age, None);
        data_age::set_max_age(std::time::Duration::ZERO);
        attach_catalog(None, [0; 4], [b""; 4]);
    }

    #[test]
    fn worker_range_admission_requires_local_identity_and_statement_sharing() {
        use crate::reuse::scope::{self, ReuseScope};
        let leader = worker_range_leader();
        let export = || {
            let wire = serde_json::to_vec(&leader.to_export()).unwrap();
            serde_json::from_slice::<PlanExport>(&wire).unwrap()
        };
        let key = || Some("worker-key".into());
        let secret = || Some("worker-secret".into());
        let import = |export, key, secret| {
            PreparedReadPlan::from_worker_export(export, key, secret).unwrap()
        };
        let detached = import(export(), key(), secret());
        crate::reuse::ranges::instance::attach_catalog(
            Some("worker-test".into()),
            [1, 2, 3, 4],
            [b"route"; 4],
        );
        scope::enter(1);
        let worker = import(export(), key(), secret());
        assert!(worker.static_data_grant);
        let (io, _) = worker
            .authority
            .open(PLAIN, Some(&worker.s3), None)
            .unwrap();
        assert!(worker.authority.owns_statement_handle(&io));
        assert!(!leader.authority.owns_statement_handle(&io));
        assert_eq!(worker.s3.access_key_id, key());
        assert_eq!(worker.s3.secret_access_key, secret());
        let same = import(export(), key(), secret());
        assert!(same.authority.owns_statement_handle(&io));
        let rotated = import(export(), key(), Some("rotated".into()));
        assert!(!rotated.authority.owns_statement_handle(&io));
        scope::leave(1);

        let mut mixed = export();
        mixed.plan.tasks[1].entry.data_file.file_path = "s3://warehouse2/b.parquet".into();
        let mut bound = scoped_plan(AbsentFields::default()).to_export();
        bound.worker_bucket = Some("warehouse".into());
        bound.s3 = leader.s3.clone();
        let mut legacy = export();
        legacy.worker_bucket = None;
        let mut ambient = export();
        ambient.s3.endpoint = None;
        scope::set_mode(ReuseScope::Off);
        scope::enter(2);
        scope::set_mode(ReuseScope::Statement);
        let disabled = import(export(), key(), secret());
        scope::leave(2);
        for other in [
            disabled,
            detached,
            import(legacy, key(), secret()),
            import(mixed, key(), secret()),
            import(bound, key(), secret()),
            import(ambient, key(), secret()),
            import(leader.to_export(), None, secret()),
            import(leader.to_export(), key(), Some(String::new())),
        ] {
            assert!(matches!(other.authority, ReadAuthority::PerOpen));
            assert!(!other.static_data_grant);
            assert!(other.instance.is_none());
        }
        crate::reuse::ranges::instance::attach_catalog(None, [0; 4], [b""; 4]);
        assert!(
            worker.instance.is_some(),
            "scan retained its admitted client"
        );
    }

    /// A file missing a dropped field reads NULL for that component of
    /// an equality delete. Only a NULL key matches that component.
    #[test]
    fn a_dropped_field_is_a_column_a_file_may_lack() {
        use crate::catalog::metadata::{Field, IcebergType, Schema};
        let schema = Schema {
            struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
            identifier_field_ids: Vec::new(),
            schema_id: 2,
            fields: vec![Field {
                id: 1,
                name: "id".into(),
                required: true,
                r#type: IcebergType::Long,
                doc: None,
                initial_default: None,
                write_default: None,
            }],
        };
        let dropped = BTreeMap::from([
            ("grade".to_owned(), (3, IcebergType::Long)),
            ("tag".to_owned(), (4, IcebergType::String)),
        ]);
        let columns = scoped_column_schema(&schema, &dropped);
        assert_eq!(columns.len(), 3);
        for (name, id, ty) in [
            ("grade", 3, arrow::datatypes::DataType::Int64),
            ("tag", 4, arrow::datatypes::DataType::Utf8),
        ] {
            assert_eq!(columns[name].id, id, "{name}");
            assert_eq!(
                columns[name].absent,
                Some(Absence::Null(ty)),
                "{name}: NULL where a file lacks it"
            );
        }
        assert_eq!(
            columns["id"].absent, None,
            "a required column stays the error"
        );
        assert_eq!(
            column_schema_map(&schema).len(),
            1,
            "the snapshot's own map names no dropped field"
        );

        // and it is by that name that the delete loader finds the key
        let keys = delete_key_schema(&schema, &dropped);
        assert_eq!(keys.fields.len(), 3);
        for (id, name, ty) in [
            (3, "grade", IcebergType::Long),
            (4, "tag", IcebergType::String),
        ] {
            let field = keys
                .fields
                .iter()
                .find(|field| field.id == id)
                .expect("the dropped field");
            assert_eq!(field.name, name);
            assert_eq!(field.r#type, ty);
            assert!(!field.required && field.initial_default.is_none());
        }
    }

    /// Module 06b: the scope carries the dropped fields — by name, in the
    /// expected set, and among the IDs a file may lack — and an export hands
    /// the same three to a parallel worker; an export written before the
    /// slice carries none.
    #[test]
    fn a_scope_carries_the_dropped_fields_through_an_export() {
        use crate::catalog::metadata::IcebergType;
        let long = IcebergType::Long;
        let prepared = scoped_plan_with_drops(
            BTreeSet::from([3]),
            BTreeMap::from([("grade".to_owned(), (3, long.clone()))]),
        );
        let exported = serde_json::to_value(prepared.to_export()).unwrap();

        let mut older = exported.clone();
        assert_eq!(
            older.as_object_mut().unwrap().remove("dropped"),
            Some(serde_json::json!({"grade": [3, "long"]})),
            "the export names the dropped field"
        );
        let imported =
            PreparedReadPlan::from_export(serde_json::from_value(older).unwrap()).unwrap();
        assert!(imported.is_scoped());
        let maps = &imported.inventory.maps;
        assert!(
            maps.dropped.is_empty(),
            "an older export carries no dropped field"
        );
        assert!(!maps.fields.contains_key("grade"));

        let imported =
            PreparedReadPlan::from_export(serde_json::from_value(exported).unwrap()).unwrap();
        assert!(imported.is_scoped());
        let maps = &imported.inventory.maps;
        assert_eq!(maps.dropped["grade"], (3, long.clone()));
        assert_eq!(maps.fields["grade"], (3, long));
        assert!(maps.absent.contains(&3));
    }

    /// Spec 05 §4: an Iceberg `initial-default` becomes the value the rows
    /// of files written before the field read, for every type the reader
    /// carries a default for and in either spelling the writers use; a
    /// type it does not, or a value that is not of the field's type, is
    /// no default — the column stays the schema-drift error.
    #[test]
    fn an_initial_default_becomes_the_value_of_the_rows_that_predate_it() {
        use crate::catalog::metadata::IcebergType as IT;
        use serde_json::json;
        for (ty, spellings, expected) in [
            (IT::Boolean, vec![json!(true)], CellValue::Bool(true)),
            (IT::Int, vec![json!(7), json!("7")], CellValue::Int64(7)),
            (IT::Long, vec![json!(-9), json!("-9")], CellValue::Int64(-9)),
            (
                IT::Float,
                vec![json!(0.5), json!("0.5")],
                CellValue::Float64(0.5),
            ),
            (
                IT::Double,
                vec![json!(2.25), json!("2.25")],
                CellValue::Float64(2.25),
            ),
            (IT::Float, vec![json!(3e38)], CellValue::Float64(3e38)),
            (IT::Double, vec![json!(1e39)], CellValue::Float64(1e39)),
            (
                IT::String,
                vec![json!("none")],
                CellValue::Str("none".into()),
            ),
        ] {
            for spelling in spellings {
                assert_eq!(
                    materialize_default(&ty, &spelling),
                    Some(expected.clone()),
                    "{ty:?} as {spelling}"
                );
            }
        }
        // not carried: every other type, a value of another type, a
        // non-finite float, a value the column's type cannot hold (an int
        // default beyond 32 bits, a float default beyond single precision),
        // an integer spelled as a float
        for (ty, spelling) in [
            (IT::Int, json!(7_000_000_000_i64)),
            (IT::Int, json!("7000000000")),
            (IT::Float, json!(1e39)),
            (IT::Int, json!(7.0)),
            (IT::Long, json!(7.0)),
            (IT::Int, json!("7.0")),
            (IT::Date, json!(19700)),
            (IT::Time, json!(36_000_000)),
            (IT::Timestamp, json!(1_704_067_200_000_i64)),
            (IT::Timestamptz, json!(1_704_067_200_000_i64)),
            (IT::TimestampNanos, json!(1_704_067_200_000_000_000_i64)),
            (IT::TimestamptzNanos, json!(1_704_067_200_000_000_000_i64)),
            (
                IT::Decimal {
                    precision: 10,
                    scale: 2,
                },
                json!(1.5),
            ),
            (IT::String, json!(7)),
            (IT::Long, json!("seven")),
            (IT::Double, json!("NaN")),
            (IT::Boolean, json!("true")),
            (IT::Uuid, json!("00000000-0000-0000-0000-000000000000")),
            (IT::Fixed(16), json!(1)),
            (IT::Binary, json!(1)),
            (IT::Variant, json!({})),
            (IT::Unknown, json!(1)),
            (IT::Struct(vec![]), json!({})),
            (
                IT::List(crate::catalog::metadata::ListType {
                    element_id: 1,
                    element_required: true,
                    element: Box::new(IT::String),
                }),
                json!(["a"]),
            ),
            (
                IT::Map(crate::catalog::metadata::MapType {
                    key_id: 1,
                    key: Box::new(IT::String),
                    value_id: 2,
                    value_required: true,
                    value: Box::new(IT::String),
                }),
                json!({}),
            ),
        ] {
            assert_eq!(
                materialize_default(&ty, &spelling),
                None,
                "{ty:?} as {spelling}"
            );
        }
    }

    /// Spec 05 §4: the column map gives a required column nothing (the
    /// schema-drift error where a file lacks it, whatever its default), an
    /// optional column without a default NULL of the reader's type, and a
    /// column with a carried default that default -- and a column whose
    /// default this reader does not carry nothing.
    #[test]
    fn the_column_map_names_what_a_file_lacking_a_column_reads() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "long", "required": true},
                {"id": 2, "name": "note", "type": "string", "required": false},
                {"id": 3, "name": "grade", "type": "long", "required": false,
                 "initial-default": 7},
                {"id": 4, "name": "stamp", "type": "timestamp", "required": false,
                 "initial-default": "2024-01-01T00:00:00"},
                {"id": 5, "name": "flag", "type": "boolean", "required": true,
                 "initial-default": true}
            ]
        }))
        .unwrap();
        let map = column_schema_map(&schema);
        assert_eq!(map["id"].absent, None);
        assert_eq!(map["note"].id, 2);
        assert_eq!(
            map["note"].absent,
            Some(Absence::Null(arrow::datatypes::DataType::Utf8))
        );
        assert_eq!(
            map["grade"].absent,
            Some(Absence::Default(
                arrow::datatypes::DataType::Int64,
                CellValue::Int64(7)
            ))
        );
        assert_eq!(
            map["stamp"].absent, None,
            "a default this reader does not carry"
        );
        assert_eq!(
            map["flag"].absent, None,
            "a required column, whatever its default"
        );
    }

    /// Module 06b: the absent fields the admission named survive the export
    /// a parallel worker reassembles the read from, and decide which reads
    /// carry the per-column schema.
    #[test]
    fn an_export_carries_the_absent_fields_and_an_import_rebuilds_them() {
        let absent = BTreeSet::from([3]);
        let exported = scoped_plan(absent.clone()).to_export();
        assert_eq!(exported.absent, absent);
        let imported = PreparedReadPlan::from_export(exported).unwrap();
        let scope = imported
            .scope
            .as_ref()
            .expect("the scope survived the export");
        assert!(matches!(scope.field_mode, ScopedFieldMode::Evolved));
        assert_eq!(imported.inventory.maps.absent, absent);
        assert!(imported.reads_column_schema());

        // an export from before the field existed names nothing: the
        // stricter direction, a file may lack no expected ID
        let mut json = serde_json::to_value(scoped_plan(absent).to_export()).unwrap();
        json.as_object_mut().unwrap().remove("absent");
        let imported =
            PreparedReadPlan::from_export(serde_json::from_value(json).unwrap()).unwrap();
        assert!(imported.is_scoped());
        assert!(imported.inventory.maps.absent.is_empty());
        assert!(!imported.reads_column_schema());

        // unscoped reads always carry the column schema
        assert!(plan().reads_column_schema());
    }

    #[test]
    fn a_position_the_vector_does_not_mask_is_live() {
        let plan = plan();
        assert!(plan.v3_position_is_live(1, 0));
        assert!(plan.v3_position_is_live(1, 2));
    }

    #[test]
    fn a_masked_position_is_not_live() {
        assert!(!plan().v3_position_is_live(1, 1));
    }

    #[test]
    fn a_position_at_or_beyond_the_row_count_is_not_live() {
        let plan = plan();
        for task_index in [0, 1] {
            for position in [3, 4, u64::MAX] {
                assert!(!plan.v3_position_is_live(task_index, position));
            }
        }
    }

    /// No vector, nothing masked: every in-bounds position of the file is
    /// live under the pinned snapshot.
    #[test]
    fn a_file_without_a_vector_keeps_its_positions_live() {
        let plan = plan();
        for position in 0..3 {
            assert!(plan.v3_position_is_live(0, position));
        }
    }

    /// The vector is looked up by the task's own file: position 1 is masked
    /// in `b.parquet` alone.
    #[test]
    fn a_position_of_another_file_is_judged_by_its_own_vector() {
        let plan = plan();
        assert!(plan.v3_position_is_live(0, 1));
        assert!(!plan.v3_position_is_live(1, 1));
    }

    /// The vector applies to the file of its own sequence and to files of an
    /// earlier one: a task at sequence 2 is not masked by a vector of
    /// sequence 1.
    #[test]
    fn a_vector_applies_only_to_files_at_or_before_its_sequence() {
        let plan = plan();
        assert!(!plan.v3_position_is_live(1, 1));
        let mut later = plan;
        Arc::get_mut(&mut later.inventory).unwrap().plan.tasks[1].sequence_number = 2;
        assert!(later.v3_position_is_live(1, 1));
    }

    #[test]
    fn a_task_index_outside_the_plan_is_not_live() {
        let plan = plan();
        for task_index in [2, u64::MAX] {
            assert!(!plan.v3_position_is_live(task_index, 0));
        }
    }

    /// The proof exists for a scoped v3 plan with deletion vectors alone
    /// (the FFI contract): any other delete profile answers false, even for
    /// a position no vector masks.
    #[test]
    fn other_delete_profiles_prove_nothing() {
        let mut unscoped = plan();
        Arc::get_mut(&mut unscoped.inventory)
            .unwrap()
            .deletes
            .scoped_v3 = false;
        assert!(!unscoped.v3_position_is_live(1, 0));
        assert!(!unscoped.v3_position_is_live(0, 0));

        let mut positioned = plan();
        Arc::get_mut(&mut positioned.inventory)
            .unwrap()
            .deletes
            .positions_by_file
            .insert(
                "s3://warehouse/ns/events/data/c.parquet".into(),
                [(1, [0u64].into_iter().collect())].into_iter().collect(),
            );
        assert!(!positioned.v3_position_is_live(1, 0));

        let mut equalized = plan();
        Arc::get_mut(&mut equalized.inventory)
            .unwrap()
            .deletes
            .equality
            .push(crate::parquet::EqDeleteMatch {
                columns: vec!["id".into()],
                values: vec![crate::parquet::CellValue::Int64(7)],
                sequence_number: 1,
            });
        assert!(!equalized.v3_position_is_live(1, 0));
    }
}
