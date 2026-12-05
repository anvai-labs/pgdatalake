//! Prepare projected data tasks from a selected snapshot and its read authority.

use super::{BoundSnapshotPlan, S3ReadRoot, TaskOpenError};
use crate::catalog::metadata::Schema;
use crate::parquet::{
    IcebergFields, LoadedDeletes, ParquetRows, ReadWindowGrowth, ScopedFieldMode, ScopedFields,
};
use crate::read_parallel::FileOpenQueue;
use crate::scan::{load_row_deletes_with_root, open_read_object, ScanPlan, ScanPredicate};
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
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadTaskOptions<'a> {
    pub(crate) interrupt: Option<ReadInterruptProbe>,
    pub(crate) cancellation: Option<&'a ReadCancellation>,
    pub(crate) coalescing: bool,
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

    pub(crate) fn legacy(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
    ) -> Result<Self, StorageError> {
        Self::prepare(plan, schema, s3, predicate, None)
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
    /// membership the leader already loaded (and admitted) is reused.
    pub(crate) fn from_export(e: PlanExport) -> Self {
        let scope = match (e.root_uri, e.field_mode) {
            (Some(uri), Some(mode)) => match S3ReadRoot::parse(uri) {
                Ok(root) => Some(TaskScope {
                    root,
                    field_mode: mode,
                    fields: e
                        .schema
                        .fields
                        .iter()
                        .map(|field| (field.name.clone(), (field.id, field.r#type.clone())))
                        .collect(),
                }),
                Err(_) => None,
            },
            _ => None,
        };
        Self {
            plan: e.plan,
            schema: e.schema,
            scope,
            s3: e.s3,
            predicate: e.predicate,
            deletes: e.deletes,
        }
    }

    fn prepare(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
        scope: Option<TaskScope>,
    ) -> Result<Self, StorageError> {
        let deletes = load_row_deletes_with_root(
            &plan,
            Some(&s3),
            &schema,
            scope.as_ref().map(|scope| (&scope.root, scope.field_mode)),
        )?;
        Ok(Self {
            plan,
            schema,
            scope,
            s3,
            predicate,
            deletes,
        })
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
            let path = &self.plan.tasks[index].entry.data_file.file_path;
            let (io, key) = open_read_object(path, Some(&self.s3), scope.map(|scope| &scope.root))?;
            Ok((interrupt_io(io, options), key))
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
    io.parallel_small_ranges = interruptible && options.parallel_small_ranges;
    io
}
