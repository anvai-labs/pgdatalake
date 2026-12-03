//! Prepare projected data tasks from a selected snapshot and its read authority.

use super::{BoundSnapshotPlan, S3ReadRoot, TaskOpenError};
use crate::catalog::metadata::Schema;
use crate::manifest::DataFile;
use crate::parquet::{
    GroupReadPolicy, IcebergFields, LoadedDeletes, ParquetRows, ReadWindowGrowth, ScopedFieldMode,
    ScopedFields,
};
use crate::read_parallel::{skip_file_head, FileOpenQueue};
use crate::reuse::authority::ReadAuthority;
use crate::scan::{load_row_deletes_with_root, ScanPlan, ScanPredicate};
use crate::storage::{ReadCancellation, ReadInterruptProbe, S3Options, StorageError, StorageIo};

struct TaskScope {
    root: S3ReadRoot,
    field_mode: ScopedFieldMode,
    fields: IcebergFields,
}

/// The file inventory and delete membership for one authorized scan.
/// Task indexes refer only to this plan; each open has its own decoder and windows.
pub(crate) struct PreparedReadPlan {
    plan: ScanPlan,
    schema: Schema,
    scope: Option<TaskScope>,
    s3: S3Options,
    predicate: Option<ScanPredicate>,
    deletes: LoadedDeletes,
    /// What the plan's files open under: a handle per object, the statement's
    /// handle for a legacy scan planned inside a scope, or the bound scan's
    /// own handle (spec 23 §4).
    authority: ReadAuthority,
    /// Whether this scan's opens trust the manifest's file sizes and send no
    /// HEAD (spec 23 §5). Read from `lakehouse.skip_file_head` once, here,
    /// before any file is opened.
    skip_file_head: bool,
}

/// Serializable form of a prepared read: everything a parallel worker needs
/// to open the planned files WITHOUT a catalog request.  The leader exports
/// it once the scan is planned; a worker reassembles a `PreparedReadPlan`
/// from it (`from_export`), so workers consume the leader's authorized,
/// immutable task list and delete membership instead of re-loading the table
/// (spec 02-iceberg-reader "Reopening parallel admission requires the
/// leader's immutable task list").
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct PlanExport {
    plan: ScanPlan,
    schema: Schema,
    s3: S3Options,
    predicate: Option<ScanPredicate>,
    field_mode: Option<ScopedFieldMode>,
    root_uri: Option<String>,
    deletes: LoadedDeletes,
    /// The leader's plan-time `lakehouse.skip_file_head` (spec 23 §5): a
    /// worker opens the files exactly as the leader planned them, instead of
    /// re-reading the setting in its own process.
    skip_file_head: bool,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadTaskOptions<'a> {
    pub(crate) interrupt: Option<ReadInterruptProbe>,
    pub(crate) cancellation: Option<&'a ReadCancellation>,
    pub(crate) coalescing: bool,
    pub(crate) continued_file: bool,
    pub(crate) group_read_policy: GroupReadPolicy,
    pub(crate) parallel_small_ranges: bool,
    pub(crate) window_growth: ReadWindowGrowth,
    pub(crate) join_predicate: Option<&'a ScanPredicate>,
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
            format_version: _,
        } = bound;
        let fields = schema
            .fields
            .iter()
            .map(|field| (field.name.clone(), (field.id, field.r#type.clone())))
            .collect();
        Self::prepare(
            plan,
            schema,
            s3,
            predicate,
            Some(TaskScope {
                root,
                field_mode,
                fields,
            }),
            authority,
        )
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

    /// `legacy`, under the storage authority the table was observed with.
    pub(crate) fn legacy_under(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
        authority: ReadAuthority,
    ) -> Result<Self, StorageError> {
        Self::prepare(plan, schema, s3, predicate, None, authority)
    }

    /// Serialize this prepared read for parallel workers.  The object-store
    /// credentials in `s3` are NOT part of it (`S3Options` skips them): an
    /// export lives in shared memory, so each importing process supplies its
    /// own with `set_s3_credentials`.
    pub(crate) fn to_export(&self) -> PlanExport {
        PlanExport {
            plan: self.plan.clone(),
            schema: self.schema.clone(),
            s3: self.s3.clone(),
            predicate: self.predicate.clone(),
            field_mode: self.scope.as_ref().map(|s| s.field_mode),
            root_uri: self.scope.as_ref().map(|s| s.root.uri().to_string()),
            deletes: self.deletes.clone(),
            skip_file_head: self.skip_file_head,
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

    /// Reassemble a prepared read from a leader's export.  No I/O: the delete
    /// membership the leader already loaded (and admitted) is reused.  The
    /// read opens per object (`ReadAuthority::PerOpen`): a parallel worker
    /// is not the statement that planned the read, so it joins no statement
    /// scope and inherits no provider handle — the export carries none, and
    /// each open is admitted on its own (spec 23 §4 R1).  Workers claim whole
    /// tasks, so nothing they read repeats across processes anyway.
    pub(crate) fn from_export(e: PlanExport) -> Result<Self, String> {
        // A scoped export must rebuild its scope exactly: dropping it would
        // turn a corrupted plan into an unscoped read in the importing
        // process, and an incomplete pair is not a scope anyone authorized.
        let scope = match (e.root_uri.as_deref(), e.field_mode) {
            (Some(uri), Some(mode)) => {
                let root = S3ReadRoot::parse(uri.to_string()).map_err(|_| {
                    "plan import: the exported storage root is not a valid scope".to_string()
                })?;
                Some(TaskScope {
                    root,
                    field_mode: mode,
                    fields: e
                        .schema
                        .fields
                        .iter()
                        .map(|field| (field.name.clone(), (field.id, field.r#type.clone())))
                        .collect(),
                })
            }
            (None, None) => None,
            _ => return Err("plan import: the exported scope is incomplete".into()),
        };
        Ok(Self {
            plan: e.plan,
            schema: e.schema,
            scope,
            s3: e.s3,
            predicate: e.predicate,
            deletes: e.deletes,
            authority: ReadAuthority::PerOpen,
            skip_file_head: e.skip_file_head,
        })
    }

    fn prepare(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
        scope: Option<TaskScope>,
        authority: ReadAuthority,
    ) -> Result<Self, StorageError> {
        let skip_file_head = skip_file_head();
        let deletes = load_row_deletes_with_root(
            &plan,
            Some(&s3),
            &schema,
            scope.as_ref().map(|scope| (&scope.root, scope.field_mode)),
            &authority,
            skip_file_head,
        )?;
        Ok(Self {
            plan,
            schema,
            scope,
            s3,
            predicate,
            deletes,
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
        domain: crate::published_reader::IntegerBuildRange,
        cancellation: &crate::storage::ReadCancellation,
    ) -> Result<crate::published_reader::JoinPruningStats, StorageError> {
        let field = self
            .schema
            .fields
            .iter()
            .find(|f| f.id == field_id && f.r#type == crate::catalog::metadata::IcebergType::Long)
            .ok_or_else(|| {
                StorageError::Config("join bound requires a matching Iceberg long field".into())
            })?;
        let before = self.plan.tasks.len();
        if let Some(hint) = domain.pruning_predicate(&field.name) {
            let mut selected = 0;
            let mut rows: i64 = 0;
            for index in 0..before {
                if index % 128 == 0 {
                    cancellation.check()?;
                }
                let file = &self.plan.tasks[index].entry.data_file;
                if crate::scan::bounds_keep(file, &self.schema, &hint) {
                    rows = rows.checked_add(file.record_count).ok_or_else(|| {
                        StorageError::Config("selected file row count overflow".into())
                    })?;
                    self.plan.tasks.swap(selected, index);
                    selected += 1;
                }
            }
            self.plan.tasks.truncate(selected);
            self.plan.data_files = selected;
            self.plan.total_rows = rows;
            self.plan.files_after_pruning -= before - self.plan.data_files;
            self.predicate = Some(match self.predicate.take() {
                Some(existing) => ScanPredicate::And(vec![existing, hint]),
                None => hint,
            });
        }
        Ok(crate::published_reader::JoinPruningStats {
            build_non_null_keys: domain.keys,
            files_considered: before,
            files_selected: self.plan.tasks.len(),
        })
    }

    pub(crate) fn plan(&self) -> &ScanPlan {
        &self.plan
    }

    pub(crate) fn is_scoped(&self) -> bool {
        self.scope.is_some()
    }

    pub(crate) fn schema(&self) -> &Schema {
        &self.schema
    }

    pub(crate) fn manifest_count_safe(&self) -> bool {
        self.plan.delete_tasks.is_empty()
            && self
                .scope
                .as_ref()
                .is_none_or(|scope| scope.field_mode == ScopedFieldMode::Stable)
    }

    pub(crate) fn v3_position_is_live(&self, task_index: u64, position: u64) -> bool {
        let Some(task) = usize::try_from(task_index)
            .ok()
            .and_then(|index| self.plan.tasks.get(index))
        else {
            return false;
        };
        let file = &task.entry.data_file;
        u64::try_from(file.record_count).is_ok_and(|rows| position < rows)
            && self
                .deletes
                .v3_position_is_live(&file.file_path, task.sequence_number, position)
    }

    pub(crate) fn open_task(
        &self,
        task_index: u64,
        projection: &[&str],
        options: ReadTaskOptions<'_>,
    ) -> Result<ParquetRows, TaskOpenError> {
        self.open_task_with_lookahead(task_index, projection, options, None)
    }

    pub(crate) fn open_task_with_lookahead(
        &self,
        task_index: u64,
        projection: &[&str],
        options: ReadTaskOptions<'_>,
        lookahead: Option<(&mut FileOpenQueue, usize)>,
    ) -> Result<ParquetRows, TaskOpenError> {
        let invalid = || TaskOpenError::IndexOutOfRange(task_index);
        let index = usize::try_from(task_index).map_err(|_| invalid())?;
        let task = self.plan.tasks.get(index).ok_or_else(invalid)?;
        let file = &task.entry.data_file;
        let scope = self.scope.as_ref();
        if let Some(token) = options.cancellation {
            token.check()?;
        }
        let deletes =
            self.deletes
                .for_task(&file.file_path, task.sequence_number, task.partitioned)?;

        let fields = scope.map(|scope| ScopedFields {
            fields: &scope.fields,
            mode: scope.field_mode,
        });
        let combined;
        let predicate = match (&self.predicate, options.join_predicate) {
            (Some(base), Some(hint)) => {
                combined = ScanPredicate::And(vec![base.clone(), hint.clone()]);
                Some(&combined)
            }
            (base, hint) => base.as_ref().or(hint),
        };
        let open = |index: usize| {
            let file = &self.plan.tasks[index].entry.data_file;
            let root = scope.map(|scope| &scope.root);
            let (io, key) = self.authority.open(&file.file_path, Some(&self.s3), root)?;
            let io = self.declare_len(file, interrupt_io(io, options))?;
            Ok((io, key))
        };

        if let Some((queue, end)) = lookahead.filter(|_| scope.is_some()) {
            if let Some(mut footer) = queue.take(index, end.min(self.plan.tasks.len()), open)? {
                footer.io = configure_io(footer.io, options);
                return Ok(ParquetRows::open_with_footer(
                    footer, projection, deletes, predicate, fields,
                )?);
            }
        }

        // Empty projection still needs the same visibility checks as any other scan.
        let (io, key) = open(index)?;
        let io = configure_io(io, options);
        Ok(ParquetRows::open_with_field_ids(
            &io, &key, projection, deletes, predicate, fields,
        )?)
    }
}

fn interrupt_io(io: StorageIo, options: ReadTaskOptions<'_>) -> StorageIo {
    match options.cancellation {
        Some(token) => io.with_cancellation(token.clone()),
        None => io.with_read_interrupt(options.interrupt),
    }
}

fn configure_io(mut io: StorageIo, options: ReadTaskOptions<'_>) -> StorageIo {
    let interruptible = io.read_interrupt().is_some();
    io = io.with_read_window_growth(if interruptible {
        options.window_growth
    } else {
        ReadWindowGrowth::Off
    });
    io.read_coalescing = interruptible && options.coalescing;
    io.continued_file = interruptible && options.continued_file;
    io.group_read_policy = if interruptible {
        options.group_read_policy
    } else {
        GroupReadPolicy::default()
    };
    io.parallel_small_ranges = interruptible && options.parallel_small_ranges;
    io
}
