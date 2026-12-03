//! Prepare projected data tasks from a selected snapshot and its read authority.

use super::{BoundSnapshotPlan, S3ReadRoot, TaskOpenError};
use crate::catalog::metadata::Schema;
use crate::parquet::{
    IcebergFields, LoadedDeletes, ParquetRows, ReadWindowGrowth, ScopedFieldMode, ScopedFields,
};
use crate::scan::{load_row_deletes_with_root, open_read_object, ScanPlan, ScanPredicate};
use crate::storage::{ReadInterruptProbe, S3Options, StorageError};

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

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadTaskOptions {
    pub(crate) interrupt: Option<ReadInterruptProbe>,
    pub(crate) coalescing: bool,
    pub(crate) window_growth: ReadWindowGrowth,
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

    pub(crate) fn legacy(
        plan: ScanPlan,
        schema: Schema,
        s3: S3Options,
        predicate: Option<ScanPredicate>,
    ) -> Result<Self, StorageError> {
        Self::prepare(plan, schema, s3, predicate, None)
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

    pub(crate) fn plan(&self) -> &ScanPlan {
        &self.plan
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
        options: ReadTaskOptions,
    ) -> Result<ParquetRows, TaskOpenError> {
        let task = usize::try_from(task_index)
            .ok()
            .and_then(|index| self.plan.tasks.get(index))
            .ok_or(TaskOpenError::IndexOutOfRange(task_index))?;
        let file = &task.entry.data_file;
        let scope = self.scope.as_ref();
        let (io, key) = open_read_object(&file.file_path, Some(&self.s3), scope.map(|s| &s.root))?;
        let interruptible = options.interrupt.is_some()
            || scope.is_some_and(|scope| scope.root.interrupt.is_some());
        let mut io = io
            .with_read_interrupt(options.interrupt)
            .with_read_window_growth(if interruptible {
                options.window_growth
            } else {
                ReadWindowGrowth::Off
            });
        io.read_coalescing = interruptible && options.coalescing;

        let deletes =
            self.deletes
                .for_task(&file.file_path, task.sequence_number, task.partitioned)?;

        // Empty projection still needs the same visibility checks as any other scan.
        Ok(ParquetRows::open_with_field_ids(
            &io,
            &key,
            projection,
            deletes,
            self.predicate.as_ref(),
            scope.map(|scope| ScopedFields {
                fields: &scope.fields,
                mode: scope.field_mode,
            }),
        )?)
    }
}
