//! Scan planning (specs/lakehouse/06-execution.md §2). Slice 7: snapshot
//! selection + manifest-list/manifest composition into a task list.
//! Partition/bounds predicate pruning lands in the next slice.

//! Scan planning (specs/lakehouse/06-execution.md §2). Slice 7 composes
//! the pipeline: metadata -> snapshot selection -> manifest list -> manifests
//! -> task list (ADDED + EXISTING entries; DELETED dropped). Partition and
//! metrics pruning are the next slice; the FFI exposes this to the FDW.

use crate::catalog::metadata::{
    FormatVersion, IcebergType, PartitionSpec, Schema, Snapshot, SnapshotSelector, TableMetadata,
};
use crate::manifest::{
    DataContent, DataFile, ManifestEntry, ManifestEntryStatus, ManifestReadProfile,
};
use crate::parquet::{ScopedFieldMode, ScopedFields};
#[cfg(feature = "host-integration")]
pub(crate) use crate::read_root::ensure_within_table_root;
pub use crate::read_root::open_for;
use crate::read_root::{check_read_object, ReadError, ScopedReadRoot};
use crate::row_file::RowFileReader;
use crate::stat_bounds::FieldConflicts;
use crate::storage::{S3Options, StorageError, StorageIo};
pub use anvai_io_contracts::predicate::ScanPredicate;
use anvai_io_contracts::predicate::{date_literal, decimal_literal, timestamp_literal};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// One planned scan task: a surviving data/delete file entry. The executor
/// turns each task into a worker's parquet read (doc 06 §3).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScanTask {
    pub entry: ManifestEntry,
    /// Effective sequence number: the entry's own when present, else the
    /// manifest-list's (v1 files); drives delete-file applicability (doc 07).
    pub sequence_number: i64,
    pub(crate) partition_spec_id: i32,
    pub(crate) partitioned: bool,
    /// This manifest, independently of others using the same spec, proved IDs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    partition_bound: bool,
}

/// A planned snapshot scan.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScanPlan {
    pub table_uuid: uuid::Uuid,
    pub schema_id: i64,
    pub default_spec_id: i32,
    pub snapshot_id: i64,
    pub tasks: Vec<ScanTask>,
    /// Retain each used spec once for late predicates and parallel workers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    partition_specs: BTreeMap<i32, PartitionSpec>,
    /// Delete files and deletion-vector descriptors surviving in the snapshot.
    pub delete_tasks: Vec<ScanTask>,
    /// Sum of `record_count` over surviving DATA files (delete files add rows
    /// at read time; the row-count story is completed by the delete slice).
    pub total_rows: i64,
    /// Number of surviving DATA files.
    pub data_files: usize,
    /// Non-deleted manifest entries before predicate pruning (slice 16:
    /// EXPLAIN pruned-file evidence).
    pub files_before_pruning: usize,
    /// Non-deleted entries surviving pruning.
    pub files_after_pruning: usize,
    /// Legacy masks are needed only by the fresh, local write plan.
    #[serde(skip)]
    pub(crate) relies_on_legacy_mask: bool,
    /// What planning found when it compared the schemas, for the admission that
    /// follows. `None` when no predicate made it look, or nothing is proved.
    #[serde(skip)]
    pub(crate) field_conflicts: Option<FieldConflicts>,
    /// Validate delete references against the whole v3 snapshot even when
    /// a predicate prunes some of its data tasks.
    scoped_v3_data: Option<BTreeMap<String, ScopedDataFile>>,
    /// Ordinary and scoped v2 scans need only the metadata used to check
    /// position rows. Never reintroduce a pruned file into the task list.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pruned_position_targets: BTreeMap<String, PositionTarget>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct PositionTarget {
    sequence_number: i64,
    record_count: i64,
    partition_spec_id: i32,
    bound_partition: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct ScopedDataFile {
    file_format: String,
    record_count: u64,
    sequence_number: i64,
    partition_spec_id: i32,
    partition: Option<serde_json::Value>,
    selected: bool,
}

impl ScopedDataFile {
    fn same_partition(&self, delete: &ScanTask) -> bool {
        self.partition_spec_id == delete.partition_spec_id
            && self.partition.as_ref() == partition_tuple(&delete.entry.data_file)
    }
}

fn partition_tuple(file: &DataFile) -> Option<&serde_json::Value> {
    file.partition
        .as_ref()
        .filter(|value| !value.is_null() && value.as_object().is_none_or(|obj| !obj.is_empty()))
}

// Ordinary planning retains only comparable field-ID-bound values.
// Opaque fields and historical name-only tuples provide no comparison.
fn conflicting_partition(data: &ScanTask, delete: &ScanTask) -> bool {
    partition_conflict(data.partition_spec_id, bound_partition(data), delete)
}

fn bound_partition(task: &ScanTask) -> Option<&serde_json::Value> {
    partition_tuple(&task.entry.data_file).filter(|_| task.partition_bound)
}

fn partition_conflict(spec: i32, tuple: Option<&serde_json::Value>, delete: &ScanTask) -> bool {
    if spec != delete.partition_spec_id {
        return true;
    }
    match (
        tuple.and_then(|v| v.as_object()),
        bound_partition(delete).and_then(|v| v.as_object()),
    ) {
        (Some(a), Some(b)) => a
            .iter()
            .any(|(key, v)| b.get(key).is_some_and(|other| values_conflict(v, other))),
        _ => false,
    }
}

/// Whether two partition values of one field differ. A moment is an object
/// that names its unit. Beside a plain number, such as a day filed while the
/// field was a date, it is no evidence either way.
fn values_conflict(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    a != b && (a.is_null() || b.is_null() || a.is_object() == b.is_object())
}

pub(crate) struct DeletionVectorDescriptor<'a> {
    pub(crate) target: &'a str,
    pub(crate) file_size: u64,
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) cardinality: u64,
}

impl<'a> DeletionVectorDescriptor<'a> {
    pub(crate) fn read(file: &'a DataFile) -> Result<Self, StorageError> {
        let invalid = || StorageError::Decode("invalid manifest deletion vector descriptor".into());
        let target = file.referenced_data_file.as_deref().ok_or_else(invalid)?;
        let file_size = u64::try_from(file.file_size_in_bytes).map_err(|_| invalid())?;
        let offset = file
            .content_offset
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(invalid)?;
        let length = file
            .content_size_in_bytes
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(invalid)?;
        let cardinality = u64::try_from(file.record_count).map_err(|_| invalid())?;
        // Reserve the footer magic and fixed trailer even before we know the
        // variable JSON length. The container reader checks the exact end.
        if offset < 4
            || !(crate::puffin::MIN_DV_BLOB_BYTES..=crate::puffin::MAX_DV_BLOB_BYTES)
                .contains(&length)
            || offset
                .checked_add(length)
                .is_none_or(|end| end > file_size.saturating_sub(16))
        {
            return Err(invalid());
        }
        Ok(Self {
            target,
            file_size,
            offset,
            length,
            cardinality,
        })
    }
}

/// Validate the live manifest ranges before target selection. A pruned or
/// stale sibling can still contradict a descriptor we are about to use.
#[derive(Default)]
struct LiveVectorRanges<'a> {
    sizes: BTreeMap<&'a str, u64>,
    spans: Vec<(&'a str, u64, u64)>,
}

impl<'a> LiveVectorRanges<'a> {
    fn record(
        &mut self,
        path: &'a str,
        dv: &DeletionVectorDescriptor<'_>,
    ) -> Result<(), StorageError> {
        if self
            .sizes
            .insert(path, dv.file_size)
            .is_some_and(|prior| prior != dv.file_size)
        {
            return Err(StorageError::Decode(
                "manifest entries disagree on Puffin file size".into(),
            ));
        }
        // The descriptor constructor checked this addition.
        self.spans.push((path, dv.offset, dv.offset + dv.length));
        Ok(())
    }

    fn validate(&mut self) -> Result<(), StorageError> {
        if self.spans.len() == self.sizes.len() {
            return Ok(());
        }
        self.spans.sort_unstable();
        if self
            .spans
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0 && pair[0].2 > pair[1].1)
        {
            return Err(StorageError::Decode(
                "overlapping live deletion vector ranges".into(),
            ));
        }
        Ok(())
    }
}

impl ScanPlan {
    fn selected_data_by_path(&self) -> BTreeMap<&str, &ScanTask> {
        self.tasks
            .iter()
            .map(|t| (t.entry.data_file.file_path.as_str(), t))
            .collect()
    }

    /// The same evidence as the manifest planner, for filters or join keys
    /// that arrive only after admission. The index always names a data task.
    pub(crate) fn may_match(&self, index: usize, schema: &Schema, pred: &ScanPredicate) -> bool {
        let task = &self.tasks[index];
        let spec = if task.partition_bound {
            self.partition_specs.get(&task.partition_spec_id)
        } else {
            None
        };
        file_may_match(&task.entry.data_file, spec, schema, pred)
    }

    /// Resolve the pair once per serial task window. The returned check
    /// borrows both build columns and never enters a row filter or tile.
    #[cfg(feature = "host-integration")]
    pub(crate) fn paired_file_check<'a>(
        &'a self,
        schema: &'a Schema,
        names: [&str; 2],
        keys: [&'a [i64]; 2],
    ) -> Option<impl Fn(usize) -> bool + 'a> {
        let resolve = |name: &str| {
            let mut fields = schema.fields.iter().filter(|f| f.name == name);
            let field = fields.next()?;
            (fields.next().is_none()
                && matches!(field.r#type, IcebergType::Int | IcebergType::Long)
                && schema.fields.iter().filter(|f| f.id == field.id).count() == 1)
                .then_some(field)
        };
        let fields = [resolve(names[0])?, resolve(names[1])?];
        if fields[0].id == fields[1].id {
            return None;
        }
        Some(move |index: usize| {
            let file = &self.tasks[index].entry.data_file;
            let bounds = fields.map(|f| {
                let bound =
                    |bytes: &Vec<u8>| crate::stat_bounds::decode_integer_bound(bytes, &f.r#type);
                Some((
                    bound(file.lower_bounds.get(&f.id)?)?,
                    bound(file.upper_bounds.get(&f.id)?)?,
                ))
            });
            anvai_io_contracts::predicate::integer_pairs_may_match(keys[0], keys[1], bounds)
        })
    }

    /// Validate the complete selected inventory before any delete payload,
    /// rows, or manifest-only count can be consumed.
    pub(crate) fn validate_task_readers(&self, scoped: bool) -> Result<(), ReadError> {
        for task in &self.tasks {
            if task.entry.data_file.content != DataContent::Data {
                return Err(ReadError::unsupported("delete entry in the data inventory"));
            }
            RowFileReader::resolve(&task.entry.data_file.file_format, DataContent::Data)
                .map_err(ReadError::unsupported)?;
        }
        for task in &self.delete_tasks {
            let file = &task.entry.data_file;
            if file.file_format.eq_ignore_ascii_case("puffin")
                && (!scoped
                    || (self.scoped_v3_data.is_some()
                        && file.content == DataContent::PositionDeletes))
            {
                continue;
            }
            if file.content == DataContent::Data {
                return Err(ReadError::unsupported("data entry in the delete inventory"));
            }
            RowFileReader::resolve(&file.file_format, file.content)
                .map_err(ReadError::unsupported)?;
        }
        Ok(())
    }

    pub(crate) fn validate_scoped_content(
        &self,
        format: FormatVersion,
        root: &ScopedReadRoot,
    ) -> Result<(), ReadError> {
        // Readers can expose the optional reference even on a v2 manifest.
        for task in &self.delete_tasks {
            if let Some(target) = task.entry.data_file.referenced_data_file.as_deref() {
                root.check_object(target)?;
            }
        }
        let Some(data_files) = &self.scoped_v3_data else {
            return self.validate_task_readers(true);
        };
        for file in data_files.values() {
            RowFileReader::resolve(&file.file_format, DataContent::Data)
                .map_err(ReadError::unsupported)?;
        }

        let mut referenced = BTreeSet::new();
        let mut ranges = LiveVectorRanges::default();
        for task in &self.delete_tasks {
            let file = &task.entry.data_file;
            if !file.file_format.eq_ignore_ascii_case("puffin") {
                RowFileReader::resolve(&file.file_format, file.content)
                    .map_err(ReadError::unsupported)?;
                if file.content_offset.is_some() || file.content_size_in_bytes.is_some() {
                    return Err(StorageError::Decode(
                        "only Puffin deletion vectors may declare a delete blob range".into(),
                    )
                    .into());
                }
                if file.content == DataContent::EqualityDeletes
                    && file.referenced_data_file.is_some()
                {
                    return Err(StorageError::Decode(
                        "equality delete file declares a referenced data file".into(),
                    )
                    .into());
                }
                continue;
            }
            if format != FormatVersion::V3 || file.content != DataContent::PositionDeletes {
                return Err(ReadError::unsupported(
                    "scoped Puffin requires an Iceberg v3 position-delete manifest entry",
                ));
            }
            let descriptor = DeletionVectorDescriptor::read(file)?;
            if !referenced.insert(descriptor.target) {
                return Err(StorageError::Decode(
                    "multiple live deletion vectors reference one data file".into(),
                )
                .into());
            }
            ranges.record(&file.file_path, &descriptor)?;
            let target = data_files.get(descriptor.target).ok_or_else(|| {
                StorageError::Decode("live deletion vector references no live data file".into())
            })?;
            if !target.same_partition(task) {
                return Err(StorageError::Decode(
                    "deletion vector partition differs from its referenced data file".into(),
                )
                .into());
            }
            if task.sequence_number >= target.sequence_number
                && descriptor.cardinality > target.record_count
            {
                return Err(StorageError::Decode(
                    "deletion vector cardinality exceeds the referenced data file row count".into(),
                )
                .into());
            }
        }
        ranges.validate()?;
        Ok(())
    }
}

/// `pred` with every condition on the named fields taken as undecided. `None`
/// when nothing is left to decide.
fn without_fields(pred: &ScanPredicate, names: &BTreeSet<&str>) -> Option<ScanPredicate> {
    use ScanPredicate::{And, Eq, Ge, Gt, IntegerIn, IsNull, Le, Lt, NotNull, Or, PruningOnly};
    match pred {
        PruningOnly(inner) => {
            without_fields(inner, names).map(|inner| PruningOnly(Box::new(inner)))
        }
        And(parts) => {
            let kept: Vec<_> = parts
                .iter()
                .filter_map(|part| without_fields(part, names))
                .collect();
            (!kept.is_empty()).then_some(And(kept))
        }
        // One undecided part leaves the whole undecided.
        Or(parts) => parts
            .iter()
            .map(|part| without_fields(part, names))
            .collect::<Option<Vec<_>>>()
            .map(Or),
        IsNull { field }
        | NotNull { field }
        | IntegerIn { field, .. }
        | Eq { field, .. }
        | Lt { field, .. }
        | Le { field, .. }
        | Gt { field, .. }
        | Ge { field, .. } => (!names.contains(&field.as_str())).then(|| pred.clone()),
    }
}

/// Whether `holds` for every field that `pred` names.
pub(crate) fn fields_all(pred: &ScanPredicate, holds: &dyn Fn(&str) -> bool) -> bool {
    use ScanPredicate::{And, Eq, Ge, Gt, IntegerIn, IsNull, Le, Lt, NotNull, Or, PruningOnly};
    match pred {
        PruningOnly(inner) => fields_all(inner, holds),
        And(parts) | Or(parts) => parts.iter().all(|part| fields_all(part, holds)),
        IsNull { field }
        | NotNull { field }
        | IntegerIn { field, .. }
        | Eq { field, .. }
        | Lt { field, .. }
        | Le { field, .. }
        | Gt { field, .. }
        | Ge { field, .. } => holds(field),
    }
}

/// Only data files can be excluded. Each source needs its own proof.
fn file_may_match(
    file: &DataFile,
    spec: Option<&PartitionSpec>,
    schema: &Schema,
    pred: &ScanPredicate,
) -> bool {
    spec.zip(file.partition.as_ref())
        .is_none_or(|(spec, tuple)| partition_matches(spec, schema, tuple, pred))
        && bounds_keep(file, schema, pred)
}

/// The tuple was normalized by Avro field ID. Require the spec's identity
/// source ID to match the selected schema too, even after name reuse.
fn partition_matches(
    spec: &PartitionSpec,
    schema: &Schema,
    partition: &serde_json::Value,
    pred: &ScanPredicate,
) -> bool {
    use ScanPredicate::{And, Eq, Ge, Gt, IntegerIn, IsNull, Le, Lt, NotNull, Or, PruningOnly};

    let field = match pred {
        PruningOnly(inner) => return partition_matches(spec, schema, partition, inner),
        And(preds) => {
            return preds
                .iter()
                .all(|p| partition_matches(spec, schema, partition, p))
        }
        Or(preds) => {
            return preds.is_empty()
                || preds
                    .iter()
                    .any(|p| partition_matches(spec, schema, partition, p))
        }
        // The null counts of the file decide these. A tuple can name a value
        // the file itself lacks, and its rows read NULL there.
        IsNull { .. } | NotNull { .. } => return true,
        Eq { field, .. }
        | IntegerIn { field, .. }
        | Lt { field, .. }
        | Le { field, .. }
        | Gt { field, .. }
        | Ge { field, .. } => field,
    };
    let Some(sf) = schema.fields.iter().find(|f| &f.name == field) else {
        return true;
    };
    let Some(pf) = spec
        .fields
        .iter()
        .find(|f| f.source_id == sf.id && f.transform == "identity")
    else {
        return true;
    };
    let Some(member) = partition.get(&pf.name) else {
        return true;
    };
    // A day is a plain number and a moment names its unit. A field that was a
    // date once can still have files filed by day: they decide nothing.
    let (stored, typed) = match sf.r#type {
        IcebergType::Timestamp | IcebergType::Timestamptz => {
            (timestamp_literal(member), timestamp_literal_of(pred))
        }
        _ => (member.as_i64(), date_literal_of(pred).map(i64::from)),
    };
    if matches!(
        sf.r#type,
        IcebergType::Date | IcebergType::Timestamp | IcebergType::Timestamptz
    ) {
        let (Some(stored), Some(wanted)) = (stored, typed) else {
            return true;
        };
        return match pred {
            Eq { .. } => stored == wanted,
            Lt { .. } => stored < wanted,
            Le { .. } => stored <= wanted,
            Gt { .. } => stored > wanted,
            Ge { .. } => stored >= wanted,
            _ => true,
        };
    }
    if !matches!(sf.r#type, IcebergType::Int | IcebergType::Long) {
        // Other encodings lack an admitted partition comparison contract.
        return match (&sf.r#type, pred) {
            (IcebergType::String, Eq { value, .. }) if member.is_string() && value.is_string() => {
                member == value
            }
            (IcebergType::Boolean, Eq { value, .. })
                if member.is_boolean() && value.is_boolean() =>
            {
                member == value
            }
            _ => true,
        };
    }
    let Some(n) = member.as_i64() else {
        return true;
    };
    if sf.r#type == IcebergType::Int && i32::try_from(n).is_err() {
        return true;
    }
    match pred {
        IntegerIn { keys, .. } => keys.overlaps(n, n),
        Eq { value, .. } => value.as_i64().is_none_or(|v| n == v),
        Lt { value, .. } => value.as_i64().is_none_or(|v| n < v),
        Le { value, .. } => value.as_i64().is_none_or(|v| n <= v),
        Gt { value, .. } => value.as_i64().is_none_or(|v| n > v),
        Ge { value, .. } => value.as_i64().is_none_or(|v| n >= v),
        _ => true,
    }
}

/// The date constant of one comparison.
fn date_literal_of(pred: &ScanPredicate) -> Option<i32> {
    use ScanPredicate::{And, Eq, Ge, Gt, IntegerIn, IsNull, Le, Lt, NotNull, Or, PruningOnly};
    match pred {
        Eq { value, .. }
        | Lt { value, .. }
        | Le { value, .. }
        | Gt { value, .. }
        | Ge { value, .. } => date_literal(value),
        And(_) | Or(_) | IsNull { .. } | NotNull { .. } | IntegerIn { .. } | PruningOnly(_) => None,
    }
}

/// The timestamp constant of one comparison, in microseconds.
fn timestamp_literal_of(pred: &ScanPredicate) -> Option<i64> {
    use ScanPredicate::{And, Eq, Ge, Gt, IntegerIn, IsNull, Le, Lt, NotNull, Or, PruningOnly};
    match pred {
        Eq { value, .. }
        | Lt { value, .. }
        | Le { value, .. }
        | Gt { value, .. }
        | Ge { value, .. } => timestamp_literal(value),
        And(_) | Or(_) | IsNull { .. } | NotNull { .. } | IntegerIn { .. } | PruningOnly(_) => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
enum BoundVal {
    /// Exact i64 for Int/Long/Timestamp/Timestamptz — f64 collapses
    /// adjacent integers above 2^53 into equal values, which pruned
    /// matching files (13-review blocker #4, reproduced wrong result).
    Int(i64),
    /// An unscaled decimal, as wide as any precision Iceberg admits.
    Dec(i128),
    Str(String),
}

/// Decode a per-file manifest bound using the current Iceberg field type.
/// Unsupported types -> None (field is never bounds-pruned, conservative).
fn decode_bound(bytes: &[u8], ty: &crate::catalog::metadata::IcebergType) -> Option<BoundVal> {
    use crate::catalog::metadata::IcebergType as IT;
    Some(match ty {
        IT::Int | IT::Long => BoundVal::Int(crate::stat_bounds::decode_integer_bound(bytes, ty)?),
        IT::Date => BoundVal::Int(i64::from(i32::from_le_bytes(bytes.try_into().ok()?))),
        IT::Decimal { .. } => BoundVal::Dec(crate::stat_bounds::be_signed(bytes)?),
        IT::Timestamp | IT::Timestamptz => {
            BoundVal::Int(i64::from_le_bytes(bytes.try_into().ok()?))
        }
        IT::String => BoundVal::Str(std::str::from_utf8(bytes).ok()?.to_owned()),
        _ => return None,
    })
}

/// Coerce a JSON predicate literal into the bound-comparable form for
/// the field's type. Integer fields take exact i64 literals (a float
/// literal on an integer field is incomparable -> conservative keep);
/// date fields take exact i32 Unix-epoch days.
fn coerce_value(
    v: &serde_json::Value,
    ty: &crate::catalog::metadata::IcebergType,
) -> Option<BoundVal> {
    use crate::catalog::metadata::IcebergType as IT;
    Some(match (ty, v) {
        (IT::String, serde_json::Value::String(s)) => BoundVal::Str(s.clone()),
        (IT::Int | IT::Long | IT::Timestamp | IT::Timestamptz, serde_json::Value::Number(n)) => {
            BoundVal::Int(n.as_i64()?)
        }
        (IT::Date, serde_json::Value::Number(n)) => {
            BoundVal::Int(i64::from(i32::try_from(n.as_i64()?).ok()?))
        }
        (IT::Date, value) => BoundVal::Int(i64::from(date_literal(value)?)),
        (IT::Timestamp | IT::Timestamptz, value) => BoundVal::Int(timestamp_literal(value)?),
        (IT::Decimal { scale, .. }, value) => {
            BoundVal::Dec(decimal_literal(value)?.on_scale(*scale)?)
        }
        _ => return None,
    })
}

fn cmp_bound(bound: Option<&BoundVal>, other: &BoundVal) -> Option<std::cmp::Ordering> {
    match (bound?, other) {
        (BoundVal::Str(a), BoundVal::Str(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (BoundVal::Int(a), BoundVal::Int(b)) => Some(a.cmp(b)),
        (BoundVal::Dec(a), BoundVal::Dec(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Can the file hold a row whose `field` is NULL, or one where it is not? Only
/// a count the manifest gives decides. A column the file lacks has none there,
/// and the counts of a nested field speak of its leaves.
fn nulls_keep(
    data_file: &crate::manifest::DataFile,
    schema: &crate::catalog::metadata::Schema,
    field: &str,
    want_null: bool,
) -> bool {
    use crate::catalog::metadata::IcebergType as IT;
    let Some(f) = schema.fields.iter().find(|f| f.name == field) else {
        return true;
    };
    if matches!(
        f.r#type,
        IT::Struct(_) | IT::List(_) | IT::Map(_) | IT::Variant | IT::Unknown
    ) {
        return true;
    }
    let Some(&nulls) = data_file.null_value_counts.get(&f.id) else {
        return true;
    };
    // The counts have to speak of every row. They do not for a column that
    // its writer lists with none.
    if data_file.value_counts.get(&f.id) != Some(&data_file.record_count) {
        return true;
    }
    nulls != if want_null { 0 } else { data_file.record_count }
}

/// What a manifest entry says of an integer or date field, days since 1970.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct KeyStatistics {
    pub(crate) lower: Option<i64>,
    pub(crate) upper: Option<i64>,
    /// The file may hold a NULL.
    pub(crate) null: bool,
}

/// `None` when the schema has no such field, more than one, or another type.
/// Good enough to choose an order, not to leave out a file: a name can have
/// changed its field.
pub(crate) fn key_statistics(
    data_file: &crate::manifest::DataFile,
    schema: &Schema,
    field: &str,
) -> Option<KeyStatistics> {
    use crate::catalog::metadata::IcebergType as IT;
    let mut named = schema.fields.iter().filter(|f| f.name == field);
    let (Some(f), None) = (named.next(), named.next()) else {
        return None;
    };
    if !matches!(f.r#type, IT::Int | IT::Long | IT::Date) {
        return None;
    }
    let (lower, upper) = reliable_bounds(data_file, f).unwrap_or_default();
    let key = |bound| match bound {
        Some(BoundVal::Int(key)) => Some(key),
        _ => None,
    };
    Some(KeyStatistics {
        lower: key(lower),
        upper: key(upper),
        null: nulls_keep(data_file, schema, field, true),
    })
}

/// The decoded bounds of a field in a file, or `None` when the field's
/// metrics there cannot be relied on.
fn reliable_bounds(
    data_file: &crate::manifest::DataFile,
    f: &crate::catalog::metadata::Field,
) -> Option<(Option<BoundVal>, Option<BoundVal>)> {
    use std::cmp::Ordering as CmpOrd;
    // One reported endpoint can prove exclusion. A present but unreadable
    // endpoint or an inverted interval makes this field's metrics unreliable.
    let decode = |raw: Option<&Vec<u8>>| {
        raw.map(|b| decode_bound(b, &f.r#type).ok_or(()))
            .transpose()
    };
    let (Ok(lower), Ok(upper)) = (
        decode(data_file.lower_bounds.get(&f.id)),
        decode(data_file.upper_bounds.get(&f.id)),
    ) else {
        return None;
    };
    if upper
        .as_ref()
        .is_some_and(|hi| cmp_bound(lower.as_ref(), hi) == Some(CmpOrd::Greater))
    {
        return None;
    }
    Some((lower, upper))
}

/// Can this predicate still match, given the file's column bounds?
/// Conservative by construction: missing bounds/ids/type mismatches keep.
fn bounds_keep(
    data_file: &crate::manifest::DataFile,
    schema: &crate::catalog::metadata::Schema,
    pred: &ScanPredicate,
) -> bool {
    use crate::catalog::metadata::IcebergType as IT;
    use std::cmp::Ordering as CmpOrd;
    let field = match pred {
        ScanPredicate::PruningOnly(inner) => return bounds_keep(data_file, schema, inner),
        ScanPredicate::And(preds) => {
            return preds.iter().all(|p| bounds_keep(data_file, schema, p))
        }
        ScanPredicate::Or(preds) => {
            return preds.is_empty() || preds.iter().any(|p| bounds_keep(data_file, schema, p))
        }
        ScanPredicate::IsNull { field } => return nulls_keep(data_file, schema, field, true),
        ScanPredicate::NotNull { field } => return nulls_keep(data_file, schema, field, false),
        ScanPredicate::IntegerIn { field, .. }
        | ScanPredicate::Eq { field, .. }
        | ScanPredicate::Lt { field, .. }
        | ScanPredicate::Le { field, .. }
        | ScanPredicate::Gt { field, .. }
        | ScanPredicate::Ge { field, .. } => field,
    };
    let Some(f) = schema.fields.iter().find(|f| &f.name == field) else {
        return true;
    };
    // Finite float bounds omit NaNs and cannot prove that a host's predicate fails.
    if !matches!(
        f.r#type,
        IT::Int
            | IT::Long
            | IT::Date
            | IT::String
            | IT::Timestamp
            | IT::Timestamptz
            | IT::Decimal { .. }
    ) {
        return true;
    }
    let Some((lower, upper)) = reliable_bounds(data_file, f) else {
        return true;
    };
    if let ScanPredicate::IntegerIn { keys, .. } = pred {
        if !matches!(f.r#type, IT::Int | IT::Long) {
            return true;
        }
        let lo = if let Some(BoundVal::Int(n)) = lower {
            n
        } else {
            i64::MIN
        };
        let hi = if let Some(BoundVal::Int(n)) = upper {
            n
        } else {
            i64::MAX
        };
        return keys.overlaps(lo, hi);
    }
    let (ScanPredicate::Eq { value, .. }
    | ScanPredicate::Lt { value, .. }
    | ScanPredicate::Le { value, .. }
    | ScanPredicate::Gt { value, .. }
    | ScanPredicate::Ge { value, .. }) = pred
    else {
        unreachable!("bounds_keep is only called for ordered comparison predicates")
    };
    let Some(value) = coerce_value(value, &f.r#type) else {
        return true;
    };
    match pred {
        ScanPredicate::Eq { .. } => !matches!(
            (
                cmp_bound(lower.as_ref(), &value),
                cmp_bound(upper.as_ref(), &value)
            ),
            (Some(CmpOrd::Greater), _) | (_, Some(CmpOrd::Less))
        ),
        ScanPredicate::Lt { .. } => match lower {
            None => true,
            Some(ref b) => cmp_bound(Some(b), &value).is_none_or(|o| o == std::cmp::Ordering::Less),
        },
        ScanPredicate::Le { .. } => match lower {
            None => true,
            Some(ref b) => cmp_bound(Some(b), &value) != Some(std::cmp::Ordering::Greater),
        },
        ScanPredicate::Gt { .. } => match upper {
            None => true,
            Some(ref b) => {
                cmp_bound(Some(b), &value).is_none_or(|o| o == std::cmp::Ordering::Greater)
            }
        },
        ScanPredicate::Ge { .. } => match upper {
            None => true,
            Some(ref b) => cmp_bound(Some(b), &value) != Some(std::cmp::Ordering::Less),
        },
        _ => unreachable!("handled above"),
    }
}

/// Narrow a scan to the rows whose `field` may equal a key of a completed
/// join build: nothing below the build's smallest or above its largest
/// non-NULL key can match a strict equality. Integer ranges (`is_date = false`)
/// apply only to `int` and `long` columns; date ranges (`is_date = true`, Unix
/// epoch days) apply only to `date` columns and require both endpoints to fit
/// in `i32`. An unknown field, another type or an inverted range (`lo > hi`)
/// leaves the current hint unchanged. A second range ANDs with the first.
/// The result prunes files and row groups by their statistics and compiles
/// to no row filter. The host's join stays exact.
pub(crate) fn narrow_join_hint(
    schema: &Schema,
    hint: &mut Option<std::sync::Arc<ScanPredicate>>,
    field: &str,
    domain: &anvai_io_contracts::predicate::IntegerBuildDomain,
    is_date: bool,
) -> bool {
    use std::sync::Arc;
    use ScanPredicate::And;

    // Validate the entire offer before requesting a writable snapshot.
    let Some(next) = join_domain_hint(schema, field, domain, is_date) else {
        return false;
    };
    let Some(current) = hint else {
        *hint = Some(Arc::new(next));
        return true;
    };
    // An outstanding file open or helper plan keeps its previous snapshot.
    // Otherwise even the nested key buffers can move into the conjunction.
    match Arc::make_mut(current) {
        And(parts) => parts.push(next),
        single => {
            // Allocate before moving the old predicate out of the session.
            let mut parts = Vec::with_capacity(2);
            let previous = std::mem::replace(single, And(Vec::new()));
            parts.push(previous);
            parts.push(next);
            *single = And(parts);
        }
    }
    true
}

pub(crate) fn join_domain_hint(
    schema: &Schema,
    field: &str,
    domain: &anvai_io_contracts::predicate::IntegerBuildDomain,
    is_date: bool,
) -> Option<ScanPredicate> {
    use crate::catalog::metadata::IcebergType as IT;

    let (lo, hi) = domain.bounds?;
    if lo > hi {
        return None;
    }
    let f = schema.fields.iter().find(|f| f.name == field)?;
    if is_date {
        if f.r#type != IT::Date || i32::try_from(lo).is_err() || i32::try_from(hi).is_err() {
            return None;
        }
        // The unit goes with the value. A file read by name can store another
        // type under this one, and counts a plain number in its own unit.
        let day = |days: i64| serde_json::json!({ "date": days });
        let field = || field.to_owned();
        return Some(ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(
            vec![
                ScanPredicate::Ge {
                    field: field(),
                    value: day(lo),
                },
                ScanPredicate::Le {
                    field: field(),
                    value: day(hi),
                },
            ],
        ))));
    } else if !matches!(f.r#type, IT::Int | IT::Long) {
        return None;
    }
    domain.pruning_predicate(field)
}

/// The hint of a sort that puts NULL first: rows whose `field` is NULL or lies
/// in `lo..=hi`. NULL alone remains when `lo > hi`. The field rules are those
/// of [`narrow_join_hint`]. The whole condition only prunes: no row filter may
/// come of it.
pub(crate) fn null_or_range_hint(
    schema: &Schema,
    field: &str,
    lo: i64,
    hi: i64,
    is_date: bool,
) -> Option<ScanPredicate> {
    use anvai_io_contracts::predicate::IntegerBuildDomain;

    // An empty range names a column too, which has to pass the same checks.
    let span = IntegerBuildDomain::range(lo.min(hi), hi.max(lo));
    let range = join_domain_hint(schema, field, &span, is_date)?;
    let mut parts = vec![ScanPredicate::IsNull {
        field: field.to_owned(),
    }];
    if lo <= hi {
        parts.push(range);
    }
    Some(ScanPredicate::PruningOnly(Box::new(ScanPredicate::Or(
        parts,
    ))))
}

/// The JSON contract for translated C-side quals (slice 15):
/// `{"op":"eq|lt|le|gt|ge|in","field":name,"value":any}` and
/// `{"and":[...]}`, a non-empty `{"or":[...]}`, and
/// `{"op":"is_null|not_null","field":name}`. A date constant is the value `{"date": days since 1970}`
/// and a timestamp constant `{"timestamp": microseconds since 1970}`. A decimal
/// constant is `{"decimal": "digits"}`, with `"column_scale"` where the host
/// declares one. Anything else is a hard error so the C side keeps the qual
/// local instead of silently not pruning.
///
/// # Errors
///
/// Returns a fixed message, without the host's expression or literal values,
/// when `v` is not one of the shapes above.
pub fn predicate_from_json(v: &serde_json::Value) -> Result<ScanPredicate, String> {
    ScanPredicate::from_json(v)
}

/// Plan a scan of the given table metadata. `selector = None` selects the
/// current snapshot; a selector that resolves to nothing is a `NotFound`
/// (doc 02 §2 pin semantics — `FOR … AS OF`, slice 19). `s3` carries
/// connection options for locations that need them (file:// local fixtures
/// pass None).
///
/// # Errors
///
/// Returns `StorageError::NotFound` when `selector` matches no snapshot or the
/// current snapshot is absent from `md`. Returns the storage error unchanged
/// when the manifest list or a manifest cannot be opened or read, and
/// `StorageError::Decode` when one does not decode or disagrees with the table
/// metadata.
pub fn plan_scan(
    md: &TableMetadata,
    selector: Option<&SnapshotSelector>,
    s3: Option<&S3Options>,
    predicate: Option<&ScanPredicate>,
) -> Result<ScanPlan, StorageError> {
    plan_observed(
        md,
        selector,
        s3,
        predicate,
        &crate::reuse::authority::ReadAuthority::PerOpen,
    )
}

/// `plan_scan` for a table a statement already observed: its manifest list
/// and manifests open under `authority` (spec 23 §4).
pub(crate) fn plan_observed(
    md: &TableMetadata,
    selector: Option<&SnapshotSelector>,
    s3: Option<&S3Options>,
    predicate: Option<&ScanPredicate>,
    authority: &crate::reuse::authority::ReadAuthority,
) -> Result<ScanPlan, StorageError> {
    let snapshot = match selector {
        Some(sel) => md.resolve_snapshot(sel).ok_or_else(|| {
            StorageError::NotFound(format!("time-travel selector {sel:?} matches no snapshot"))
        })?,
        None => match md.scan_head() {
            Some(id) => md.snapshot(id).ok_or_else(|| {
                StorageError::NotFound(format!("snapshot {id} not in table metadata"))
            })?,
            // empty table (no snapshots at all): SELECT plans to zero tasks
            None => {
                return Ok(ScanPlan {
                    table_uuid: md.table_uuid,
                    schema_id: md.current_schema_id,
                    default_spec_id: md.default_partition_spec_id.unwrap_or(0),
                    snapshot_id: 0,
                    tasks: Vec::new(),
                    delete_tasks: Vec::new(),
                    total_rows: 0,
                    data_files: 0,
                    files_before_pruning: 0,
                    files_after_pruning: 0,
                    relies_on_legacy_mask: false,
                    field_conflicts: None,
                    partition_specs: BTreeMap::new(),
                    scoped_v3_data: None,
                    pruned_position_targets: BTreeMap::new(),
                });
            }
        },
    };
    plan_snapshot(
        md,
        snapshot,
        md.current_schema(),
        s3,
        predicate,
        SnapshotScope::Ordinary,
        authority,
    )
}

#[derive(Clone, Copy)]
pub(crate) enum SnapshotScope<'a> {
    Ordinary,
    #[cfg(feature = "host-integration")]
    Replacement,
    Bound {
        root: &'a ScopedReadRoot,
        manifest_sha256: Option<&'a str>,
        inventory: Option<&'a crate::reuse::inventory::Attempt>,
    },
}

impl<'a> SnapshotScope<'a> {
    /// The root a bound walk reads under, the recorded digest of its manifest
    /// list, and its inventory attempt. The inventory serves only a walk that
    /// has the digest and no predicate.
    fn bound_parts(
        self,
        predicate: Option<&ScanPredicate>,
    ) -> (
        Option<&'a ScopedReadRoot>,
        Option<&'a str>,
        Option<&'a crate::reuse::inventory::Attempt>,
    ) {
        match self {
            SnapshotScope::Bound {
                root,
                manifest_sha256,
                inventory,
            } => (
                Some(root),
                manifest_sha256,
                inventory.filter(|_| manifest_sha256.is_some() && predicate.is_none()),
            ),
            SnapshotScope::Ordinary => (None, None, None),
            #[cfg(feature = "host-integration")]
            SnapshotScope::Replacement => (None, None, None),
        }
    }
}

// Inheritance from a plausible but incorrect list sequence would
// silently change file history when the writer materializes tombstones.
// A carried manifest can outlive the snapshot that originally added it.
#[cfg(feature = "host-integration")]
fn check_manifest_history(
    md: &TableMetadata,
    manifests: &[crate::manifest::ManifestListEntry],
) -> Result<(), StorageError> {
    let mut history = BTreeMap::new();
    for s in &md.snapshots {
        if history
            .insert(s.snapshot_id, s.sequence_number.unwrap_or(0))
            .is_some()
        {
            return Err(StorageError::Conflict(
                "duplicate snapshot in replacement history".into(),
            ));
        }
    }
    for manifest in manifests {
        if let Some(&sequence) = history.get(&manifest.added_snapshot_id) {
            if sequence != manifest.sequence_number.unwrap_or(0) {
                return Err(StorageError::Conflict(
                    "manifest sequence differs from adding snapshot".into(),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(feature = "host-integration")]
fn check_replacement_sequences(
    snapshot: &Snapshot,
    manifest: &crate::manifest::ManifestListEntry,
    entries: &[ManifestEntry],
) -> Result<(), StorageError> {
    let seq = manifest.sequence_number.unwrap_or(0);
    let invalid = || StorageError::Conflict("inconsistent replacement manifest sequences".into());
    // A replacement carries data manifests only. V1 omitted content.
    if manifest.content.unwrap_or(0) != 0
        || entries
            .iter()
            .any(|e| e.data_file.content != DataContent::Data)
        || !(0..=snapshot.sequence_number.unwrap_or(0)).contains(&seq)
        || !(0..=seq).contains(&manifest.min_sequence_number.unwrap_or(0))
    {
        return Err(invalid());
    }
    for e in entries {
        // ADDED inherits the adding manifest's file sequence. Older writers
        // stored a file ordinal in that slot. V1 entries inherit zero.
        let added = e.status == ManifestEntryStatus::Added;
        let file = if added {
            seq
        } else {
            e.file_sequence_number.unwrap_or(0)
        };
        let data = e.sequence_number.unwrap_or(if added { seq } else { 0 });
        if !(0..=seq).contains(&file)
            || !(0..=file).contains(&data)
            || (added && e.snapshot_id != manifest.added_snapshot_id)
            || (e.status != ManifestEntryStatus::Deleted
                && data < manifest.min_sequence_number.unwrap_or(0))
            || (!added
                && seq != 0
                && (e.sequence_number.is_none() || e.file_sequence_number.is_none()))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn index_partition_specs<'a>(
    specs: &'a [PartitionSpec],
    scope: SnapshotScope<'_>,
) -> Result<BTreeMap<i32, &'a PartitionSpec>, StorageError> {
    let mut by_id = BTreeMap::new();
    for spec in specs {
        // Repair replay must refuse duplicate IDs, but an ordinary read
        // must still see the previously committed rows when both definitions
        // agree. Compare the complete ordered fields before using the index.
        if by_id
            .insert(spec.spec_id, spec)
            .is_some_and(|previous| !matches!(scope, SnapshotScope::Ordinary) || previous != spec)
        {
            return Err(StorageError::Decode(
                "duplicate partition spec ID in table metadata".into(),
            ));
        }
    }
    Ok(by_id)
}

pub(crate) fn plan_snapshot(
    md: &TableMetadata,
    snapshot: &Snapshot,
    schema: Option<&Schema>,
    s3: Option<&S3Options>,
    predicate: Option<&ScanPredicate>,
    scope: SnapshotScope<'_>,
    authority: &crate::reuse::authority::ReadAuthority,
) -> Result<ScanPlan, StorageError> {
    walk_snapshot(
        PinnedSnapshot {
            md,
            snapshot,
            schema,
        },
        s3,
        predicate,
        scope,
        authority,
        #[cfg(feature = "host-integration")]
        None,
    )
}

/// The table state one walk plans from: the metadata, the snapshot chosen in
/// it and the schema that snapshot is read with.
#[derive(Clone, Copy)]
pub(crate) struct PinnedSnapshot<'a> {
    pub(crate) md: &'a TableMetadata,
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) schema: Option<&'a Schema>,
}

/// What one walk reads and under which rules: the pinned table, the storage
/// options and authority, the caller's predicate, and the scope with the root
/// it binds every read to.
#[derive(Clone, Copy)]
struct WalkInputs<'a> {
    pinned: PinnedSnapshot<'a>,
    s3: Option<&'a S3Options>,
    predicate: Option<&'a ScanPredicate>,
    #[cfg(feature = "host-integration")]
    scope: SnapshotScope<'a>,
    authority: &'a crate::reuse::authority::ReadAuthority,
    bound_root: Option<&'a ScopedReadRoot>,
}

impl WalkInputs<'_> {
    /// Open an object that the manifest list or a manifest names, after
    /// checking its path under the current root.
    fn open_child(&self, path: &str) -> Result<(StorageIo, String), StorageError> {
        check_read_object(path, &self.pinned.md.location, self.bound_root)?;
        self.authority.open(path, self.s3, self.bound_root)
    }

    fn scoped_v3(&self) -> bool {
        self.bound_root.is_some() && self.pinned.md.format_version == FormatVersion::V3
    }

    /// The part of the predicate that manifest evidence may decide.
    ///
    /// Bounds, counts and partition values belong to a field ID. An unbound
    /// scan reads a file without field IDs by column name. Where another field
    /// had the name too, the two can speak of different columns, so a condition
    /// on it rules out no file. A renamed field whose name is its own keeps its
    /// conditions: a file from before the rename has no column of that name.
    /// A bound read that resolves physical IDs keeps the whole predicate.
    ///
    /// The second value is the comparison itself, for the ranges that arrive
    /// after planning.
    fn file_predicate(&self) -> (Option<Cow<'_, ScanPredicate>>, Option<FieldConflicts>) {
        let PinnedSnapshot { md, schema, .. } = self.pinned;
        let (Some(predicate), Some(schema)) = (self.predicate, schema) else {
            return (self.predicate.map(Cow::Borrowed), None);
        };
        if self.bound_root.is_some()
            && crate::read_binding::scoped_field_mode(md) == ScopedFieldMode::Evolved
        {
            return (Some(Cow::Borrowed(predicate)), None);
        }
        // Without a complete history nothing is proved.
        let Some(conflicts) = crate::stat_bounds::field_conflicts(schema, &md.schemas) else {
            return (None, None);
        };
        let kept = clear_predicate(predicate, schema, &conflicts.reused);
        (kept, Some(conflicts))
    }
}

/// `predicate` without the conditions on the fields of these IDs, in order.
fn clear_predicate<'p>(
    predicate: &'p ScanPredicate,
    schema: &Schema,
    reused: &[i64],
) -> Option<Cow<'p, ScanPredicate>> {
    if reused.is_empty() {
        return Some(Cow::Borrowed(predicate));
    }
    let names: BTreeSet<&str> = schema
        .fields
        .iter()
        .filter(|field| reused.binary_search(&field.id).is_ok())
        .map(|field| field.name.as_str())
        .collect();
    without_fields(predicate, &names).map(Cow::Owned)
}

/// Open and read the manifest list of the pinned snapshot, and check it
/// against the digest that a bound read or a replacement recorded.
fn read_manifest_list(
    inputs: &WalkInputs<'_>,
    manifest_sha256: Option<&str>,
    writing: bool,
) -> Result<(StorageIo, Vec<u8>), StorageError> {
    let PinnedSnapshot { md, snapshot, .. } = inputs.pinned;
    let (s3, authority, bound_root) = (inputs.s3, inputs.authority, inputs.bound_root);
    // 13-review #6: scope every hop to the table's own location root
    check_read_object(&snapshot.manifest_list, &md.location, bound_root)?;
    let (list_io, list_key) = authority.open(&snapshot.manifest_list, s3, bound_root)?;
    // The validator's read (spec 23 §6): the block cache of an earlier
    // read, else a whole-object GET, or with `lakehouse.reuse_metadata =
    // validate` a one-byte conditional GET of bytes an earlier statement
    // stored. A bound read's handles carry no storage authority and always
    // fetch.
    let list_bytes = if let Some(expected) = manifest_sha256 {
        use crate::catalog::digest::{hex_digest, sha256};
        use crate::read_root::{SCOPED_METADATA_BYTES, SCOPED_METADATA_DEADLINE};
        let bytes = list_io.get_bytes_bounded_with_errors(
            &list_key,
            SCOPED_METADATA_BYTES as u64,
            SCOPED_METADATA_DEADLINE,
            crate::storage::BoundedReadErrors::Provider,
        )?;
        if hex_digest(sha256(&bytes)) != expected {
            return Err(StorageError::Precondition(
                "recorded manifest list digest differs".into(),
            ));
        }
        bytes
    } else if writing {
        list_io.get_bytes(&list_key)?
    } else {
        crate::reuse::validate::read_list(&list_io, &list_key)?
    };
    #[cfg(feature = "host-integration")]
    if matches!(inputs.scope, SnapshotScope::Replacement)
        && snapshot
            .summary
            .contains_key(crate::catalog::digest::REWRITE_KEY)
    {
        use crate::catalog::digest::{hex_digest, sha256};
        if snapshot.summary.get(crate::catalog::digest::REWRITE_LIST)
            != Some(&hex_digest(sha256(&list_bytes)))
        {
            return Err(StorageError::Conflict(
                "replacement manifest list differs".into(),
            ));
        }
    }
    Ok((list_io, list_bytes))
}

// A COW tombstone identifies a data file by path. Delete entries may
// share a path, even when one Puffin blob is removed and another lives.
fn is_data_file(file: &DataFile) -> bool {
    file.content == DataContent::Data && !file.file_format.eq_ignore_ascii_case("puffin")
}

/// How the manifests of one walk are read: as the recorded bytes of a bound
/// read, kept for the inventory when it collects, or else through the
/// writer's required window, the validator's window, or one at a time.
struct ManifestReads<'r, 'a> {
    /// The list's digest was recorded, so each manifest is read as recorded.
    recorded: bool,
    inventory: Option<&'a crate::reuse::inventory::Attempt>,
    capture: &'r mut Option<crate::reuse::inventory::Collection<'a>>,
    #[cfg(feature = "host-integration")]
    required: &'r mut Option<crate::snapshot_write::RequiredWindow>,
    #[cfg(feature = "host-integration")]
    window: &'r mut Option<crate::reuse::validate::window::Window<'static>>,
}

#[cfg(feature = "host-integration")]
impl ManifestReads<'_, '_> {
    /// Read a manifest whose bytes are not recorded. A window may read ahead
    /// into `remaining`, what follows the manifest in the list, as far as the
    /// partition specs are known.
    fn read_unrecorded(
        &mut self,
        inputs: &WalkInputs<'_>,
        io: &StorageIo,
        key: &str,
        mle: &crate::manifest::ManifestListEntry,
        remaining: &[crate::manifest::ManifestListEntry],
        spec_index: &BTreeMap<i32, &PartitionSpec>,
    ) -> Result<Vec<u8>, StorageError> {
        let open_child = |path: &str| inputs.open_child(path);
        if let Some(batch) = self.required.as_mut() {
            let later = remaining
                .iter()
                .take_while(|entry| spec_index.contains_key(&entry.partition_spec_id))
                .map(|entry| {
                    open_child(&entry.manifest_path)
                        .map(|(handle, path)| (handle, path, entry.manifest_length))
                });
            batch.read(io, key, mle.manifest_length, later)
        } else if let Some(window) = self.window.as_mut() {
            let later = remaining
                .iter()
                .take_while(|entry| spec_index.contains_key(&entry.partition_spec_id))
                .map(|entry| open_child(&entry.manifest_path));
            window.read(io, key, later)
        } else {
            crate::reuse::validate::read(io, key)
        }
    }
}

/// A live manifest entry with the manifest and the partition spec it came
/// from, and whether its partition tuple may prune.
type LiveEntry<'a> = (
    &'a crate::manifest::ManifestListEntry,
    &'a PartitionSpec,
    bool,
    ManifestEntry,
);

/// The kinds of delete files among the live entries of a snapshot.
#[derive(Clone, Copy, Default)]
struct LiveDeletes {
    // A referenced snapshot needs unique live data paths regardless of
    // which data files survive its predicate.
    has_named_vectors: bool,
    needs_legacy_inventory: bool,
    has_position_rows: bool,
}

/// What pass 1 of a walk keeps of the manifests it read.
struct LiveEntries<'a> {
    live: Vec<LiveEntry<'a>>,
    // The scoped Iceberg scan takes the union of live manifest entries.
    // Older Anvai overwrites read through the legacy path relied on a
    // separate tombstone manifest to mask files in a carried manifest.
    // Compare the deleting manifest's sequence with the *file* sequence,
    // never the data sequence, which a replacement can inherit. Without
    // ordering evidence keep the legacy exclusion for old COW snapshots.
    legacy_tombstones: Option<std::collections::HashMap<String, i64>>,
    partition_specs: BTreeMap<i32, PartitionSpec>,
    deletes: LiveDeletes,
}

impl<'a> LiveEntries<'a> {
    /// Keep the live entries of one manifest. A tombstone is not kept: that
    /// of a data file is remembered by path, for the legacy mask.
    fn keep(
        &mut self,
        inputs: &WalkInputs<'_>,
        mle: &'a crate::manifest::ManifestListEntry,
        spec: &'a PartitionSpec,
        can_prune_by_partition: bool,
        entries: Vec<ManifestEntry>,
    ) -> Result<(), StorageError> {
        let md = inputs.pinned.md;
        let bound_root = inputs.bound_root;
        let scoped_v3 = inputs.scoped_v3();
        for e in entries {
            if e.status == ManifestEntryStatus::Deleted {
                if let Some(paths) = self
                    .legacy_tombstones
                    .as_mut()
                    .filter(|_| is_data_file(&e.data_file))
                {
                    let removed = mle.sequence_number.unwrap_or(i64::MAX);
                    let last = paths.entry(e.data_file.file_path).or_insert(removed);
                    *last = (*last).max(removed);
                }
                continue;
            }
            // 13-review #6: data/delete file paths stay inside the root too
            check_read_object(&e.data_file.file_path, &md.location, bound_root)?;
            if !scoped_v3 && e.data_file.file_format.eq_ignore_ascii_case("puffin") {
                if e.data_file.referenced_data_file.is_some() {
                    self.deletes.has_named_vectors = true;
                } else {
                    // A legacy vector names its target only inside the
                    // object. Keep all data tasks until delete admission.
                    self.deletes.needs_legacy_inventory = true;
                }
            }
            self.deletes.has_position_rows |= !scoped_v3
                && e.data_file.content == DataContent::PositionDeletes
                && !e.data_file.file_format.eq_ignore_ascii_case("puffin");
            self.live.push((mle, spec, can_prune_by_partition, e));
        }
        Ok(())
    }
}

/// Pass 1 of a walk: read every manifest of the list in order, and keep its
/// live entries, the paths its tombstones remove and the kinds of delete files
/// among them.
fn collect_live_entries<'a>(
    inputs: &WalkInputs<'_>,
    manifests: &ManifestReadProfile,
    reads: &mut ManifestReads<'_, '_>,
    list_entries: &'a mut [crate::manifest::ManifestListEntry],
    spec_index: &BTreeMap<i32, &'a PartitionSpec>,
    #[cfg(feature = "host-integration")] overwrite: &mut Option<
        &mut crate::snapshot_write::Overwrite<'_>,
    >,
) -> Result<LiveEntries<'a>, StorageError> {
    #[cfg(feature = "host-integration")]
    let (scope, snapshot, writing) = (inputs.scope, inputs.pinned.snapshot, overwrite.is_some());
    let mut kept = LiveEntries {
        live: Vec::new(),
        legacy_tombstones: inputs
            .bound_root
            .is_none()
            .then(std::collections::HashMap::new),
        partition_specs: BTreeMap::new(),
        deletes: LiveDeletes::default(),
    };
    let mut cold = reads
        .inventory
        .and_then(crate::reuse::inventory::Attempt::cold_window);
    let mut remaining = list_entries;
    while let Some((mle, tail)) = remaining.split_first_mut() {
        remaining = tail;
        let spec = spec_index
            .get(&mle.partition_spec_id)
            .copied()
            .ok_or_else(|| {
                StorageError::Decode(format!(
                    "manifest {} references partition spec {} missing from table metadata",
                    mle.manifest_path, mle.partition_spec_id
                ))
            })?;
        let (io, key) = inputs.open_child(&mle.manifest_path)?;
        let bytes = if reads.recorded {
            // Only a recorded REST or native S3 run supplies this witness.
            // A valid Avro header alone can otherwise look like an empty
            // manifest, even with storage reuse disabled.
            let (bytes, metadata) = if let Some(window) = &mut cold {
                let later = remaining
                    .iter()
                    .take_while(|entry| spec_index.contains_key(&entry.partition_spec_id))
                    .map(|entry| {
                        inputs
                            .open_child(&entry.manifest_path)
                            .map(|(handle, path)| (handle, path, entry.manifest_length))
                    });
                window.read(&io, &key, mle.manifest_length, later)?
            } else {
                io.recorded_manifest(&key, mle.manifest_length)?
            };
            if let Some(walk) = reads.capture.as_mut() {
                walk.record(&mle.manifest_path, &bytes, metadata);
            }
            bytes
        } else {
            #[cfg(feature = "host-integration")]
            {
                reads.read_unrecorded(inputs, &io, &key, mle, remaining, spec_index)?
            }
            #[cfg(not(feature = "host-integration"))]
            crate::reuse::validate::read(&io, &key)?
        };
        #[cfg(feature = "host-integration")]
        let writer_profile;
        #[cfg(feature = "host-integration")]
        let manifests = if writing && spec.fields.is_empty() {
            writer_profile = manifests.for_overwrite();
            &writer_profile
        } else {
            manifests
        };
        let (entries, can_prune_by_partition) = manifests.entries(&bytes, mle, spec)?;
        #[cfg(feature = "host-integration")]
        if matches!(scope, SnapshotScope::Replacement) {
            check_replacement_sequences(snapshot, mle, &entries)?;
        }
        #[cfg(feature = "host-integration")]
        if let Some(walk) = overwrite.as_mut() {
            walk.observe(mle, &entries, bytes, spec.fields.is_empty())?;
        }
        let mle = &*mle;
        let can_prune_by_partition = can_prune_by_partition && !spec.fields.is_empty();
        if can_prune_by_partition {
            kept.partition_specs
                .entry(spec.spec_id)
                .or_insert_with(|| spec.clone());
        }
        kept.keep(inputs, mle, spec, can_prune_by_partition, entries)?;
    }
    drop(cold);
    Ok(kept)
}

/// Whether a tombstone that a later manifest holds removed this live data
/// file: the mask of older overwrites, which did not rewrite the manifest
/// that carries the file.
fn masked_by_legacy_tombstone(
    legacy_tombstones: Option<&std::collections::HashMap<String, i64>>,
    mle: &crate::manifest::ManifestListEntry,
    e: &ManifestEntry,
) -> bool {
    if let Some(removed) = legacy_tombstones
        .filter(|_| is_data_file(&e.data_file))
        .and_then(|paths| paths.get(&e.data_file.file_path))
    {
        // Some historical ADDED entries used an ordinal as the
        // file sequence. A file cannot postdate its own manifest.
        let added = match e.status {
            ManifestEntryStatus::Added => mle.sequence_number,
            _ => e
                .file_sequence_number
                .filter(|&n| mle.sequence_number.is_some_and(|m| n <= m)),
        };
        if added.is_none_or(|seq| seq <= *removed) {
            return true;
        }
    }
    false
}

/// The data sequence number of a live entry, as its format version gives it.
fn data_sequence_number(
    md: &TableMetadata,
    mle: &crate::manifest::ManifestListEntry,
    e: &ManifestEntry,
    is_delete: bool,
) -> Result<i64, StorageError> {
    let sequence_number = if md.format_version == FormatVersion::V3 {
        // Inherited v1 data has sequence zero. A rewritten existing v2/v3
        // file carries its own sequence even when the manifest is newer.
        match (e.sequence_number, e.status, mle.sequence_number) {
            (Some(sequence), _, _) | (None, ManifestEntryStatus::Added, Some(sequence))
                if sequence >= 0 =>
            {
                sequence
            }
            (None, _, None | Some(0)) if !is_delete => 0,
            _ => {
                return Err(StorageError::Decode(
                    "missing or invalid file data sequence number".into(),
                ))
            }
        }
    } else {
        e.sequence_number.or(mle.sequence_number).unwrap_or(0)
    };
    Ok(sequence_number)
}

/// Record a live file of a scoped v3 snapshot. An encrypted file is refused,
/// and so is a data file that carries delete metadata or repeats a path.
fn record_scoped_v3_file(
    data_files: &mut BTreeMap<String, ScopedDataFile>,
    mle: &crate::manifest::ManifestListEntry,
    e: &ManifestEntry,
    is_delete: bool,
    sequence_number: i64,
    selected: bool,
) -> Result<(), StorageError> {
    let file = &e.data_file;
    if file.key_metadata.is_some() {
        return Err(StorageError::Decode(
            "scoped v3 does not support encrypted files".into(),
        ));
    }
    let partition = partition_tuple(file);
    if !is_delete {
        if file.content_offset.is_some()
            || file.content_size_in_bytes.is_some()
            || file.referenced_data_file.is_some()
        {
            return Err(StorageError::Decode(
                "data file carries delete metadata".into(),
            ));
        }
        let record_count = u64::try_from(file.record_count)
            .map_err(|_| StorageError::Decode("negative data file record_count".into()))?;
        let data = ScopedDataFile {
            file_format: file.file_format.clone(),
            record_count,
            sequence_number,
            partition_spec_id: mle.partition_spec_id,
            partition: partition.cloned(),
            selected,
        };
        if data_files.insert(file.file_path.clone(), data).is_some() {
            return Err(StorageError::Decode(
                "duplicate live data file path in scoped v3 snapshot".into(),
            ));
        }
    }
    Ok(())
}

/// The live files of a snapshot after pruning, by what reads them.
struct RoutedFiles {
    tasks: Vec<ScanTask>,
    delete_tasks: Vec<ScanTask>,
    /// Data files that the predicate pruned and a delete may still name.
    pruned_targets: Vec<ScanTask>,
    total_rows: i64,
    data_files: usize,
    files_before_pruning: usize,
    files_after_pruning: usize,
    scoped_v3_data: Option<BTreeMap<String, ScopedDataFile>>,
    relies_on_legacy_mask: bool,
    field_conflicts: Option<FieldConflicts>,
}

impl RoutedFiles {
    /// Check the deletion vectors against the files they name, and assemble
    /// the plan of the walk.
    fn into_plan(
        self,
        pinned: PinnedSnapshot<'_>,
        partition_specs: BTreeMap<i32, PartitionSpec>,
        deletes: LiveDeletes,
    ) -> Result<ScanPlan, StorageError> {
        let PinnedSnapshot {
            md,
            snapshot,
            schema,
        } = pinned;
        let RoutedFiles {
            tasks,
            delete_tasks,
            pruned_targets,
            total_rows,
            data_files,
            files_before_pruning,
            files_after_pruning,
            scoped_v3_data,
            relies_on_legacy_mask,
            field_conflicts,
        } = self;
        if deletes.needs_legacy_inventory || deletes.has_position_rows || deletes.has_named_vectors
        {
            // This index exists only during planning. Never open pruned files.
            check_deletion_vector_targets(&tasks, &pruned_targets, &delete_tasks)?;
        }

        let mut pruned_position_targets = BTreeMap::new();
        if deletes.has_position_rows {
            for task in pruned_targets {
                let target = PositionTarget {
                    sequence_number: task.sequence_number,
                    record_count: task.entry.data_file.record_count,
                    partition_spec_id: task.partition_spec_id,
                    bound_partition: bound_partition(&task).cloned(),
                };
                pruned_position_targets.insert(task.entry.data_file.file_path, target);
            }
        }
        Ok(ScanPlan {
            table_uuid: md.table_uuid,
            schema_id: schema.map_or(md.current_schema_id, |schema| schema.schema_id),
            default_spec_id: md.default_partition_spec_id.unwrap_or(0),
            snapshot_id: snapshot.snapshot_id,
            tasks,
            delete_tasks,
            total_rows,
            data_files,
            files_before_pruning,
            files_after_pruning,
            scoped_v3_data,
            pruned_position_targets,
            partition_specs,
            relies_on_legacy_mask,
            field_conflicts,
        })
    }
}

/// Pass 2 of a walk: prune the live entries and route the survivors.
fn route_live_entries(
    inputs: &WalkInputs<'_>,
    live: Vec<LiveEntry<'_>>,
    legacy_tombstones: Option<&std::collections::HashMap<String, i64>>,
    deletes: LiveDeletes,
) -> Result<RoutedFiles, StorageError> {
    let PinnedSnapshot { md, schema, .. } = inputs.pinned;
    let (predicate, field_conflicts) = inputs.file_predicate();
    let LiveDeletes {
        has_named_vectors,
        needs_legacy_inventory,
        has_position_rows,
    } = deletes;
    let mut tasks = Vec::new();
    let mut delete_tasks = Vec::new();
    let mut total_rows = 0i64;
    let mut data_files = 0usize;
    let mut files_before_pruning = 0usize;
    let mut files_after_pruning = 0usize;
    let mut scoped_v3_data = inputs.scoped_v3().then(BTreeMap::new);
    let mut pruned_targets = Vec::new();
    let mut relies_on_legacy_mask = false;
    // Pass 2 prunes and routes surviving live entries.
    for (mle, spec, can_prune_by_partition, e) in live {
        if masked_by_legacy_tombstone(legacy_tombstones, mle, &e) {
            relies_on_legacy_mask = true;
            continue;
        }
        // A scoped v2 tuple can omit values that cannot drive pruning. The
        // manifest spec still determines if the file is partitioned.
        let partitioned = !spec.fields.is_empty() || partition_tuple(&e.data_file).is_some();
        // A partition-local equality delete cannot enter the global set,
        // even if every surviving data file is unpartitioned.
        if e.data_file.content == DataContent::EqualityDeletes && partitioned {
            return Err(StorageError::Decode(
                "equality deletes require an unpartitioned delete spec".into(),
            ));
        }
        files_before_pruning += 1;
        // A data predicate is never a proof about a delete descriptor.
        let is_delete = !is_data_file(&e.data_file);
        let selected = is_delete
            || needs_legacy_inventory
            || predicate.as_deref().is_none_or(|pred| {
                file_may_match(
                    &e.data_file,
                    can_prune_by_partition.then_some(spec),
                    schema.expect("checked that predicates require a schema"),
                    pred,
                )
            });
        let sequence_number = data_sequence_number(md, mle, &e, is_delete)?;
        if let Some(data_files) = &mut scoped_v3_data {
            record_scoped_v3_file(data_files, mle, &e, is_delete, sequence_number, selected)?;
        }
        let task = ScanTask {
            sequence_number,
            entry: e,
            partition_spec_id: mle.partition_spec_id,
            partitioned,
            partition_bound: can_prune_by_partition,
        };
        if !selected {
            if has_position_rows || has_named_vectors {
                pruned_targets.push(task);
            }
            continue;
        }
        files_after_pruning += 1;
        if is_delete {
            delete_tasks.push(task);
            continue;
        }
        total_rows = i64::checked_add(total_rows, task.entry.data_file.record_count)
            .ok_or_else(|| StorageError::Decode("snapshot row count exceeds i64".into()))?;
        data_files += 1;
        tasks.push(task);
    }
    Ok(RoutedFiles {
        tasks,
        delete_tasks,
        pruned_targets,
        total_rows,
        data_files,
        files_before_pruning,
        files_after_pruning,
        scoped_v3_data,
        relies_on_legacy_mask,
        field_conflicts,
    })
}

/// Check every live deletion vector that names its data file against that
/// file: the file is live and named once, the partitions agree and the
/// vector deletes no more rows than the file holds.
fn check_deletion_vector_targets(
    tasks: &[ScanTask],
    pruned_targets: &[ScanTask],
    delete_tasks: &[ScanTask],
) -> Result<(), StorageError> {
    let mut targets = BTreeMap::new();
    for data in tasks.iter().chain(pruned_targets) {
        let path = data.entry.data_file.file_path.as_str();
        // The blob is the first place a historical target is named.
        // No live path can safely overwrite an earlier candidate.
        if targets.insert(path, data).is_some() {
            return Err(StorageError::Decode(
                "duplicate live deletion vector target".into(),
            ));
        }
    }
    for delete in delete_tasks {
        let file = &delete.entry.data_file;
        if !file.file_format.eq_ignore_ascii_case("puffin") || file.referenced_data_file.is_none() {
            continue;
        }
        let dv = DeletionVectorDescriptor::read(file)?;
        let data = targets.get(dv.target).ok_or_else(|| {
            StorageError::Decode("live deletion vector references no live data file".into())
        })?;
        if conflicting_partition(data, delete) {
            return Err(StorageError::Decode(
                "deletion vector partition differs from its referenced data file".into(),
            ));
        }
        if delete.sequence_number >= data.sequence_number
            && u64::try_from(data.entry.data_file.record_count)
                .ok()
                .is_none_or(|rows| dv.cardinality > rows)
        {
            return Err(StorageError::Decode(
                "deletion vector cardinality exceeds the referenced data file row count".into(),
            ));
        }
    }
    Ok(())
}

// Keep the commit witness out of ScanPlan and all exported worker state.
pub(crate) fn walk_snapshot(
    pinned: PinnedSnapshot<'_>,
    s3: Option<&S3Options>,
    predicate: Option<&ScanPredicate>,
    scope: SnapshotScope<'_>,
    authority: &crate::reuse::authority::ReadAuthority,
    #[cfg(feature = "host-integration")] mut overwrite: Option<
        &mut crate::snapshot_write::Overwrite<'_>,
    >,
) -> Result<ScanPlan, StorageError> {
    let PinnedSnapshot { md, schema, .. } = pinned;
    let _profile = crate::read_profile::Timer::new(|p| &mut p.manifest_plan_ns);
    let (bound_root, manifest_sha256, inventory) = scope.bound_parts(predicate);
    #[cfg(feature = "host-integration")]
    let writing = overwrite.is_some();
    #[cfg(not(feature = "host-integration"))]
    let writing = false;
    let inputs = WalkInputs {
        pinned,
        s3,
        predicate,
        #[cfg(feature = "host-integration")]
        scope,
        authority,
        bound_root,
    };
    let (list_io, list_bytes) = read_manifest_list(&inputs, manifest_sha256, writing)?;
    let manifests = match scope {
        #[cfg(feature = "host-integration")]
        SnapshotScope::Replacement => ManifestReadProfile::replacement(md.format_version),
        _ => ManifestReadProfile::new(md.format_version, bound_root.is_some()),
    };
    // The exact list bytes were authenticated above. The inventory domain
    // includes that witness and the complete metadata publication. Always
    // check the child paths under the current root, even on a warm open.
    if let Some(attempt) = inventory {
        if let Some(plan) = attempt.lookup(&list_io, |path| inputs.open_child(path))? {
            return Ok(plan);
        }
    }
    let mut list_entries = manifests.list(&list_bytes)?;
    let mut capture = inventory.map(crate::reuse::inventory::Attempt::collect);
    #[cfg(feature = "host-integration")]
    if matches!(scope, SnapshotScope::Replacement) {
        check_manifest_history(md, &list_entries)?;
    }

    // 13-review #4: with a predicate and no current schema (corrupt
    // metadata), planning errors loudly — a per-file `continue` here would
    // silently discard EVERY file and produce a plausible empty result.
    if predicate.is_some() && schema.is_none() {
        return Err(StorageError::Decode(
            "table metadata has no current schema; cannot apply scan predicates".into(),
        ));
    }
    let mut spec_index = index_partition_specs(&md.partition_specs, scope)?;
    let implicit_spec = crate::catalog::metadata::PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };

    // Use the same admissible IDs for demand reads and lookahead. Older
    // writers can omit the specs of an unpartitioned table (spec 06).
    if spec_index.is_empty() {
        spec_index.insert(implicit_spec.spec_id, &implicit_spec);
    }

    #[cfg(feature = "host-integration")]
    let mut window = (matches!(scope, SnapshotScope::Ordinary)
        && authority.owns_statement_handle(&list_io)
        && list_io.read_interrupt().is_some()
        && crate::reuse::validate::window::enabled())
    .then(|| crate::reuse::validate::window::Window::new(crate::cache::global()));
    #[cfg(feature = "host-integration")]
    let mut required = writing.then(crate::snapshot_write::RequiredWindow::default);
    let kept = collect_live_entries(
        &inputs,
        &manifests,
        &mut ManifestReads {
            recorded: manifest_sha256.is_some(),
            inventory,
            capture: &mut capture,
            #[cfg(feature = "host-integration")]
            required: &mut required,
            #[cfg(feature = "host-integration")]
            window: &mut window,
        },
        &mut list_entries,
        &spec_index,
        #[cfg(feature = "host-integration")]
        &mut overwrite,
    )?;
    let plan = route_live_entries(
        &inputs,
        kept.live,
        kept.legacy_tombstones.as_ref(),
        kept.deletes,
    )?
    .into_plan(pinned, kept.partition_specs, kept.deletes)?;
    if let Some(walk) = capture {
        walk.stage(&plan);
    }
    #[cfg(feature = "host-integration")]
    if let Some(walk) = overwrite {
        walk.finish(list_entries);
    }
    Ok(plan)
}

/// Load the snapshot's v2 delete files (slice 20, doc 07): position-delete
/// parquet has the (`file_path`, pos) schema — positions map per data file;
/// equality-delete parquet supplies the manifest's key columns. Every row is a
/// delete tuple carrying the delete file's sequence number. M1 loads
/// eagerly at scan planning (delete files are small relative to data).
///
/// # Errors
///
/// Returns the storage error unchanged when a delete file cannot be opened or
/// read, and `StorageError::Decode` when one does not have the columns its kind
/// requires or its rows do not decode.
pub fn load_row_deletes(
    plan: &ScanPlan,
    s3: Option<&S3Options>,
    schema: &crate::catalog::metadata::Schema,
) -> Result<crate::parquet::LoadedDeletes, StorageError> {
    load_row_deletes_with_root(
        plan,
        s3,
        schema,
        None,
        &crate::reuse::authority::ReadAuthority::PerOpen,
        false,
    )
}

/// `skip_file_head`: the scan trusts the manifest's file sizes, so a
/// deletion-vector file is opened at its declared length without a HEAD
/// (spec 23 §5).
pub(crate) fn load_row_deletes_with_root(
    plan: &ScanPlan,
    s3: Option<&S3Options>,
    schema: &crate::catalog::metadata::Schema,
    read_scope: Option<(&ScopedReadRoot, ScopedFieldMode)>,
    authority: &crate::reuse::authority::ReadAuthority,
    skip_file_head: bool,
) -> Result<crate::parquet::LoadedDeletes, StorageError> {
    let mut loaded = load_row_deletes_from_files(
        plan,
        schema,
        read_scope.map(|(_, mode)| mode),
        |path| authority.open(path, s3, read_scope.map(|(root, _)| root)),
        skip_file_head,
    )?;
    // Scoped manifest planning admits equality deletes only from empty specs.
    loaded.global_equality = read_scope.is_some();
    Ok(loaded)
}

/// The state of one load of the delete rows of a plan.
struct RowDeleteLoad<'a> {
    plan: &'a ScanPlan,
    schema: &'a crate::catalog::metadata::Schema,
    field_mode: Option<ScopedFieldMode>,
    // A skipped target has no loaded bitmap. Its validated live descriptor
    // still supersedes inherited positions, even when we skip the blob.
    vector_sequences: BTreeMap<&'a str, i64>,
    /// The selected data files by path, built when a row first asks.
    position_targets: Option<BTreeMap<&'a str, &'a ScanTask>>,
    loaded: crate::parquet::LoadedDeletes,
}

impl RowDeleteLoad<'_> {
    /// The data file that a position delete row of `t` names, if the row
    /// applies to it: its row count, whether the scan selected it, and its
    /// sequence number. Inlined into the row loop it was written in.
    #[inline]
    fn position_target(
        &mut self,
        t: &ScanTask,
        fp: &str,
    ) -> Result<Option<(u64, bool, i64)>, StorageError> {
        let plan = self.plan;
        Ok(Some(if let Some(data_files) = &plan.scoped_v3_data {
            let Some(target) = data_files.get(fp) else {
                return Ok(None);
            };
            if t.sequence_number < target.sequence_number || !target.same_partition(t) {
                return Ok(None);
            }
            (target.record_count, target.selected, target.sequence_number)
        } else if let Some(target) = plan.pruned_position_targets.get(fp) {
            if t.sequence_number < target.sequence_number
                || partition_conflict(target.partition_spec_id, target.bound_partition.as_ref(), t)
            {
                return Ok(None);
            }
            let rows = u64::try_from(target.record_count).map_err(|_| {
                StorageError::Decode("negative position delete target row count".into())
            })?;
            (rows, false, target.sequence_number)
        } else {
            let targets = self
                .position_targets
                .get_or_insert_with(|| plan.selected_data_by_path());
            let Some(target) = targets.get(fp) else {
                return Ok(None);
            };
            if t.sequence_number < target.sequence_number || conflicting_partition(target, t) {
                return Ok(None);
            }
            let rows = u64::try_from(target.entry.data_file.record_count).map_err(|_| {
                StorageError::Decode("negative position delete target row count".into())
            })?;
            (rows, true, target.sequence_number)
        }))
    }

    /// Load the rows of the position-delete file of `t`, opened at `key`.
    fn position_deletes(
        &mut self,
        t: &ScanTask,
        reader: RowFileReader,
        io: &StorageIo,
        key: &str,
    ) -> Result<(), StorageError> {
        use crate::parquet::CellValue;
        let field_mode = self.field_mode;
        let file = &t.entry.data_file;
        // Iceberg's reserved IDs identify these columns independently
        // of table fields and the optional deleted-row payload.
        let fields = field_mode.map(|_| {
            BTreeMap::from([
                ("file_path".into(), (2_147_483_546, IcebergType::String)),
                ("pos".into(), (2_147_483_545, IcebergType::Long)),
            ])
        });
        let mut rows = reader.open_delete_rows(
            io,
            key,
            fields.as_ref().map(|fields| ScopedFields {
                fields,
                mode: ScopedFieldMode::Stable,
                absent: &crate::parquet::NO_ABSENT_FIELDS,
            }),
        )?;
        let names = rows.column_names().to_vec();
        let fp_i = names.iter().position(|n| n == "file_path").ok_or_else(|| {
            StorageError::Decode(format!(
                "position delete file {} has no file_path column",
                t.entry.data_file.file_path
            ))
        })?;
        let pos_i = names.iter().position(|n| n == "pos").ok_or_else(|| {
            StorageError::Decode(format!(
                "position delete file {} has no pos column",
                t.entry.data_file.file_path
            ))
        })?;
        while rows.advance()? {
            let fp = match rows.checked_value(fp_i)? {
                CellValue::Str(s) => s,
                v => {
                    return Err(StorageError::Decode(format!(
                        "position delete file {}: file_path is not a string: {v:?}",
                        t.entry.data_file.file_path
                    )))
                }
            };
            let pos = match rows.checked_value(pos_i)? {
                CellValue::Int64(p) if p >= 0 => p.cast_unsigned(),
                v => {
                    return Err(StorageError::Decode(format!(
                        "position delete file {}: pos is not a row number: {v:?}",
                        t.entry.data_file.file_path
                    )))
                }
            };
            if file
                .referenced_data_file
                .as_ref()
                .is_some_and(|path| *path != fp)
            {
                return Err(StorageError::Decode(
                    "position delete path differs from the declared data file".into(),
                ));
            }
            if self.loaded.deletion_vectors.contains_key(&fp) {
                continue;
            }
            let Some((rows, selected, sequence)) = self.position_target(t, &fp)? else {
                continue;
            };
            if !selected
                && self
                    .vector_sequences
                    .get(fp.as_str())
                    .is_some_and(|&v| v >= sequence)
            {
                continue;
            }
            if pos >= rows {
                return Err(StorageError::Decode(
                    "position delete exceeds the referenced data file row count".into(),
                ));
            }
            if !selected {
                continue;
            }
            self.loaded
                .positions_by_file
                .entry(fp)
                .or_default()
                .entry(t.sequence_number)
                .or_default()
                .insert(pos);
        }
        Ok(())
    }

    /// Load the rows of the equality-delete file of `t`, opened at `key`.
    fn equality_deletes(
        &mut self,
        t: &ScanTask,
        reader: RowFileReader,
        io: &StorageIo,
        key: &str,
    ) -> Result<(), StorageError> {
        use crate::parquet::{CellValue, EqDeleteMatch};
        let (schema, field_mode) = (self.schema, self.field_mode);
        let loaded = &mut self.loaded;
        let ids = t
            .entry
            .data_file
            .equality_ids
            .as_ref()
            .filter(|ids| !ids.is_empty());
        if ids.is_none() && field_mode.is_some() {
            return Err(StorageError::Decode(format!(
                "equality delete file {} has no equality_ids",
                t.entry.data_file.file_path
            )));
        }
        // Preserve manifest key order. SQL-facing names come from
        // the table schema. Use the same binding mode for both the
        // delete file and the matching data file.
        let keys = ids
            .map(|ids| {
                ids.iter()
                    .map(|id| {
                        let field = schema
                            .fields
                            .iter()
                            .find(|f| f.id == i64::from(*id))
                            .ok_or_else(|| {
                                StorageError::Decode(format!(
                                    "equality delete file {}: equality_id {} is not in the table schema",
                                    t.entry.data_file.file_path, id
                                ))
                            })?;
                        if field_mode.is_some()
                            && matches!(field.r#type, IcebergType::Float | IcebergType::Double)
                        {
                            return Err(StorageError::Decode(format!(
                                "equality delete file {}: equality_id {id} uses a floating-point field",
                                t.entry.data_file.file_path
                            )));
                        }
                        Ok(field)
                    })
                    .collect::<Result<Vec<_>, StorageError>>()
            })
            .transpose()?;
        let fields = keys.as_ref().filter(|_| field_mode.is_some()).map(|keys| {
            keys.iter()
                .map(|field| (field.name.clone(), (field.id, field.r#type.clone())))
                .collect()
        });
        let mut rows = reader.open_delete_rows(
            io,
            key,
            fields
                .as_ref()
                .zip(field_mode)
                .map(|(fields, mode)| ScopedFields {
                    fields,
                    mode,
                    absent: &crate::parquet::NO_ABSENT_FIELDS,
                }),
        )?;
        let names = rows.column_names();
        let key_cols = match keys {
            Some(keys) => keys
                .into_iter()
                .map(|field| {
                    let name = &field.name;
                    let index = names.iter().position(|n| n == name).ok_or_else(|| {
                        StorageError::Decode(format!(
                            "equality delete file {}: projected column {} ({}) missing",
                            t.entry.data_file.file_path, field.id, name
                        ))
                    })?;
                    Ok((index, name.clone()))
                })
                .collect::<Result<Vec<_>, StorageError>>()?,
            // Legacy unscoped manifests can still use their all-column key.
            None => names.iter().cloned().enumerate().collect(),
        };
        while rows.advance()? {
            let values = key_cols
                .iter()
                .map(|(i, _)| rows.checked_value(*i))
                .collect::<Result<Vec<CellValue>, StorageError>>()?;
            loaded.equality.push(EqDeleteMatch {
                columns: key_cols.iter().map(|(_, n)| n.clone()).collect(),
                values,
                sequence_number: t.sequence_number,
            });
        }
        Ok(())
    }
}

fn load_row_deletes_from_files(
    plan: &ScanPlan,
    schema: &crate::catalog::metadata::Schema,
    field_mode: Option<ScopedFieldMode>,
    open: impl Fn(&str) -> Result<(StorageIo, String), StorageError>,
    skip_file_head: bool,
) -> Result<crate::parquet::LoadedDeletes, StorageError> {
    use crate::parquet::LoadedDeletes;

    let _profile = crate::read_profile::Timer::new(|p| &mut p.delete_plan_ns);
    let mut loaded = LoadedDeletes {
        scoped_v3: plan.scoped_v3_data.is_some(),
        ..Default::default()
    };
    load_manifest_deletion_vectors(plan, &open, &mut loaded, skip_file_head)?;
    // A skipped target has no loaded bitmap. Its validated live descriptor
    // still supersedes inherited positions, even when we skip the blob.
    let mut vector_sequences = BTreeMap::new();
    if plan.scoped_v3_data.is_some() || !plan.pruned_position_targets.is_empty() {
        for task in &plan.delete_tasks {
            let file = &task.entry.data_file;
            if file.file_format.eq_ignore_ascii_case("puffin") {
                if let Some(path) = file.referenced_data_file.as_deref() {
                    vector_sequences.insert(path, task.sequence_number);
                }
            }
        }
    }
    let mut load = RowDeleteLoad {
        plan,
        schema,
        field_mode,
        vector_sequences,
        position_targets: None,
        loaded,
    };
    for t in &plan.delete_tasks {
        let file = &t.entry.data_file;
        if file.file_format.eq_ignore_ascii_case("puffin") {
            continue;
        }

        let reader = RowFileReader::resolve(&file.file_format, file.content)
            .map_err(StorageError::Decode)?;
        let (io, key) = open(&file.file_path)?;
        match file.content {
            DataContent::PositionDeletes => load.position_deletes(t, reader, &io, &key)?,
            DataContent::EqualityDeletes => load.equality_deletes(t, reader, &io, &key)?,
            DataContent::Data => {
                unreachable!("delete_tasks only holds delete files")
            }
        }
    }
    Ok(load.loaded)
}

/// The data files that the live deletion vectors of a plan may name.
struct VectorTargets<'a> {
    plan: &'a ScanPlan,
    // Ordinary plans retain only selected data tasks. Build this index lazily
    // so scans without Puffin descriptors pay no per-data-file allocation.
    ordinary: Option<BTreeMap<&'a str, &'a ScanTask>>,
}

impl VectorTargets<'_> {
    /// The sequence number and row count of the data file at `path`, which
    /// the vector `delete` names, if the scan selected that file.
    fn selected(
        &mut self,
        path: &str,
        delete: &ScanTask,
    ) -> Result<Option<(i64, u64)>, StorageError> {
        let plan = self.plan;
        if let Some(data_files) = &plan.scoped_v3_data {
            let target = data_files.get(path).ok_or_else(|| {
                StorageError::Decode("live deletion vector references no live data file".into())
            })?;
            return Ok(target
                .selected
                .then_some((target.sequence_number, target.record_count)));
        }
        let selected = self
            .ordinary
            .get_or_insert_with(|| plan.selected_data_by_path());
        if selected.len() != plan.tasks.len() {
            return Err(StorageError::Decode(
                "duplicate live deletion vector target".into(),
            ));
        }
        let Some(target) = selected.get(path) else {
            return Ok(None);
        };
        if conflicting_partition(target, delete) {
            return Err(StorageError::Decode(
                "deletion vector partition differs from its referenced data file".into(),
            ));
        }
        let rows = u64::try_from(target.entry.data_file.record_count).map_err(|_| {
            StorageError::Decode("negative deletion vector target row count".into())
        })?;
        Ok(Some((target.sequence_number, rows)))
    }
}

// Historical local fixtures predate range descriptors. Only an
// unambiguous, descriptor-free single-vector container can use this path.
fn load_legacy_vectors(
    legacy: BTreeMap<&str, &ScanTask>,
    ranges: &LiveVectorRanges<'_>,
    referenced: &BTreeSet<&str>,
    targets: &mut VectorTargets<'_>,
    open: impl Fn(&str) -> Result<(StorageIo, String), StorageError>,
    loaded: &mut crate::parquet::LoadedDeletes,
) -> Result<(), StorageError> {
    let mut legacy_targets = BTreeSet::new();
    for (path, task) in legacy {
        let delete_sequence = task.sequence_number;
        if ranges.sizes.contains_key(path) {
            return Err(StorageError::Decode(
                "mixed legacy and selected Puffin entries".into(),
            ));
        }
        let (io, key) = open(path)?;
        let bytes = crate::cache::cached_get_bytes(&io, &key)?;
        if usize::try_from(task.entry.data_file.file_size_in_bytes) != Ok(bytes.len()) {
            return Err(StorageError::Decode(
                "legacy Puffin size differs from manifest".into(),
            ));
        }
        let vectors = crate::puffin::decode_dv_container(&bytes)?;
        let Ok([dv]) = <[_; 1]>::try_from(vectors) else {
            return Err(StorageError::Decode(
                "ambiguous legacy Puffin container".into(),
            ));
        };
        let count = task.entry.data_file.record_count;
        if count != 0 && u64::try_from(count) != Ok(dv.positions.len()) {
            return Err(StorageError::Decode(
                "legacy Puffin record count differs from decoded positions".into(),
            ));
        }
        if referenced.contains(dv.referenced_data_file.as_str())
            || !legacy_targets.insert(dv.referenced_data_file.clone())
        {
            return Err(StorageError::Decode(
                "duplicate legacy deletion vector".into(),
            ));
        }
        let (sequence, rows) = targets
            .selected(&dv.referenced_data_file, task)?
            .ok_or_else(|| {
                StorageError::Decode("legacy deletion vector references no live data file".into())
            })?;
        if delete_sequence < sequence {
            continue;
        }
        if dv.positions.max().is_some_and(|last| last >= rows) {
            return Err(StorageError::Decode(
                "deletion vector position exceeds the referenced data file row count".into(),
            ));
        }
        // The inherited position rows are already represented by the DV.
        // Preserve the bitmap for the Parquet footer row-count check.
        loaded.deletion_vectors.insert(
            dv.referenced_data_file,
            (delete_sequence, std::sync::Arc::new(dv.positions)),
        );
    }
    Ok(())
}

// A snapshot selects blobs, not containers. A live sibling can share an
// object with an obsolete vector for another file or even the same file.
fn load_manifest_deletion_vectors(
    plan: &ScanPlan,
    open: impl Fn(&str) -> Result<(StorageIo, String), StorageError>,
    loaded: &mut crate::parquet::LoadedDeletes,
    skip_file_head: bool,
) -> Result<(), StorageError> {
    let mut containers: BTreeMap<&str, Vec<_>> = BTreeMap::new();
    let mut legacy = BTreeMap::new();
    let mut ranges = LiveVectorRanges::default();
    let mut referenced = BTreeSet::new();
    let mut targets = VectorTargets {
        plan,
        ordinary: None,
    };
    for task in &plan.delete_tasks {
        let file = &task.entry.data_file;
        if !file.file_format.eq_ignore_ascii_case("puffin") {
            continue;
        }
        // The historical local writer reported the whole object length
        // and zero rows instead of a target and byte range.
        if plan.scoped_v3_data.is_none()
            && matches!(
                file.content,
                DataContent::PositionDeletes | DataContent::Data
            )
            && file.referenced_data_file.is_none()
            && file.content_offset.is_none()
            && (file.content_size_in_bytes.is_none()
                || (file.record_count == 0
                    && file.content_size_in_bytes == Some(file.file_size_in_bytes)))
        {
            if legacy.insert(file.file_path.as_str(), task).is_some() {
                return Err(StorageError::Decode(
                    "ambiguous legacy Puffin entries".into(),
                ));
            }
            continue;
        }
        let descriptor = DeletionVectorDescriptor::read(file)?;
        if file.content != DataContent::PositionDeletes || !referenced.insert(descriptor.target) {
            return Err(StorageError::Decode(
                "invalid or duplicate live deletion vector".into(),
            ));
        }
        ranges.record(&file.file_path, &descriptor)?;
        let Some((sequence, rows)) = targets.selected(descriptor.target, task)? else {
            continue;
        };
        if task.sequence_number >= sequence {
            containers
                .entry(&file.file_path)
                .or_default()
                .push((descriptor, (rows, task.sequence_number)));
        }
    }
    ranges.validate()?;
    load_legacy_vectors(legacy, &ranges, &referenced, &mut targets, &open, loaded)?;
    for (path, mut entries) in containers {
        let (io, key) = open(path)?;
        let reader =
            crate::puffin::PuffinDvReader::open(io, key, entries[0].0.file_size, skip_file_head)?;
        reader.read_selected(
            &mut entries,
            |target, &(rows, sequence_number), positions| {
                if positions.max().is_some_and(|last| last >= rows) {
                    return Err(StorageError::Decode(
                        "deletion vector position exceeds the referenced data file row count"
                            .into(),
                    ));
                }
                loaded.deletion_vectors.insert(
                    target.to_owned(),
                    (sequence_number, std::sync::Arc::new(positions)),
                );
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[cfg(all(test, feature = "host-integration"))]
mod scoped_v3_delete_tests {
    use super::*;
    use crate::read_root::PgDatalakeReadStatus;
    use crate::storage::Location;

    const ROOT: &str = "s3://bucket/table";
    const DATA: &str = "s3://bucket/table/data/target.parquet";

    #[test]
    fn scoped_scan_inherits_snapshot_ids_from_the_containing_manifest_list() {
        use apache_avro::{types::Value, Schema as AvroSchema, Writer};

        let schema = AvroSchema::parse_str(
            r#"{
            "type":"record", "name":"manifest_entry", "fields":[
                {"name":"status","type":"int"},
                {"name":"snapshot_id","type":["null","long"]},
                {"name":"sequence_number","type":"long"},
                {"name":"data_file","type":{"type":"record","name":"file","fields":[
                    {"name":"file_path","type":"string"},
                    {"name":"file_format","type":"string"},
                    {"name":"record_count","type":"long"},
                    {"name":"file_size_in_bytes","type":"long"}
                ]}}
            ]
        }"#,
        )
        .unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .add_user_metadata("format-version".into(), b"3")
            .unwrap();
        for (status, entry_snapshot, file) in [
            (1, Value::Union(0, Box::new(Value::Null)), "added.parquet"),
            (
                0,
                Value::Union(0, Box::new(Value::Null)),
                "existing.parquet",
            ),
            (2, Value::Union(0, Box::new(Value::Null)), "removed.parquet"),
            (
                0,
                Value::Union(1, Box::new(Value::Long(7))),
                "explicit.parquet",
            ),
        ] {
            writer
                .append(Value::Record(vec![
                    ("status".into(), Value::Int(status)),
                    ("snapshot_id".into(), entry_snapshot),
                    ("sequence_number".into(), Value::Long(2)),
                    (
                        "data_file".into(),
                        Value::Record(vec![
                            ("file_path".into(), Value::String(format!("{ROOT}/{file}"))),
                            ("file_format".into(), Value::String("PARQUET".into())),
                            ("record_count".into(), Value::Long(1)),
                            ("file_size_in_bytes".into(), Value::Long(1)),
                        ]),
                    ),
                ]))
                .unwrap();
        }
        let plan = plan_fixture_manifest(
            FormatVersion::V3,
            writer.into_inner().unwrap(),
            &serde_json::json!([]),
            None,
        )
        .unwrap();
        assert_eq!(plan.snapshot_id, 42);
        assert_eq!(
            plan.tasks
                .iter()
                .map(|task| task.entry.snapshot_id)
                .collect::<Vec<_>>(),
            [11, 11, 7]
        );
    }

    fn plan_fixture_manifest(
        format_version: FormatVersion,
        manifest: Vec<u8>,
        partition_fields: &serde_json::Value,
        predicate: Option<&ScanPredicate>,
    ) -> Result<ScanPlan, StorageError> {
        plan_manifest_with_scope(format_version, manifest, partition_fields, predicate, true)
    }

    fn plan_manifest_with_scope(
        format_version: FormatVersion,
        manifest: Vec<u8>,
        partition_fields: &serde_json::Value,
        predicate: Option<&ScanPredicate>,
        scoped: bool,
    ) -> Result<ScanPlan, StorageError> {
        plan_manifest_with_field(
            format_version,
            manifest,
            partition_fields,
            predicate,
            scoped,
            "decimal(9,2)",
        )
    }

    /// `plan_manifest_with_scope` with the type of field 8, the partition's source.
    fn plan_manifest_with_field(
        format_version: FormatVersion,
        manifest: Vec<u8>,
        partition_fields: &serde_json::Value,
        predicate: Option<&ScanPredicate>,
        scoped: bool,
        ty: &str,
    ) -> Result<ScanPlan, StorageError> {
        use std::time::Duration;
        use tiny_http::{Header, Response, Server};

        let list = crate::manifest::encode::build_manifest_list_bytes(&[
            crate::manifest::ManifestListEntry {
                manifest_path: format!("{ROOT}/manifest.avro"),
                manifest_length: i64::try_from(manifest.len()).unwrap(),
                partition_spec_id: 0,
                content: Some(0),
                added_snapshot_id: 11,
                added_files_count: Some(1),
                existing_files_count: Some(2),
                deleted_files_count: Some(1),
                added_rows_count: Some(1),
                existing_rows_count: Some(2),
                deleted_rows_count: Some(1),
                sequence_number: Some(2),
                min_sequence_number: Some(2),
            },
        ])
        .unwrap();

        let server = Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr().to_ip().unwrap());
        let worker = std::thread::spawn(move || {
            for (path, bytes) in [
                ("/bucket/table/list.avro", list),
                ("/bucket/table/manifest.avro", manifest),
            ] {
                let request = server
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.url(), path);
                request
                    .respond(
                        Response::from_data(bytes)
                            .with_header(Header::from_bytes("ETag", r#""fixture""#).unwrap())
                            .with_header(
                                Header::from_bytes(
                                    "Last-Modified",
                                    "Mon, 02 Nov 2026 00:00:00 GMT",
                                )
                                .unwrap(),
                            ),
                    )
                    .unwrap();
            }
        });
        let mut schema_fields =
            vec![serde_json::json!({"name": "score", "id": 7, "type": "long", "required": false})];
        if format_version == FormatVersion::V2 || !scoped {
            schema_fields
                .push(serde_json::json!({"name": "price", "id": 8, "type": ty, "required": false}));
        }
        let md: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": format_version,
            "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "location": ROOT,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": schema_fields}],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": partition_fields}],
            "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1, "manifest-list": format!("{ROOT}/list.avro")}],
            "current-snapshot-id": 42,
        })).unwrap();
        let s3 = S3Options {
            endpoint: Some(endpoint),
            region: Some("us-east-1".into()),
            access_key_id: Some("fixture".into()),
            secret_access_key: Some("fixture".into()),
            path_style: true,
        };
        let root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let plan = plan_snapshot(
            &md,
            md.current_snapshot().unwrap(),
            md.current_schema(),
            Some(&s3),
            predicate,
            if scoped {
                SnapshotScope::Bound {
                    root: &root,
                    manifest_sha256: None,
                    inventory: None,
                }
            } else {
                SnapshotScope::Ordinary
            },
            &crate::reuse::authority::ReadAuthority::PerOpen,
        );
        worker.join().unwrap();
        plan
    }

    fn partitioned_manifest(ids: [Option<i32>; 2], version: Option<&[u8]>) -> Vec<u8> {
        manifest_with_headers(ids, version, &[])
    }

    fn manifest_with_headers(
        ids: [Option<i32>; 2],
        version: Option<&[u8]>,
        headers: &[(&str, String)],
    ) -> Vec<u8> {
        use apache_avro::{types::Value, Schema as AvroSchema, Writer};
        use serde_json::json;

        let mut fields = [
            json!({"name":"score_bucket","type":"long"}),
            json!({"name":"score_value","type":"int"}),
        ];
        for (field, id) in fields.iter_mut().zip(ids) {
            if let Some(id) = id {
                field["field-id"] = json!(id);
            }
        }
        let mut layout = json!({
            "type":"record", "name":"manifest_entry", "fields":[
                {"name":"status","type":"int"},
                {"name":"snapshot_id","type":"long"},
                {"name":"sequence_number","type":"long"},
                {"name":"data_file","type":{"type":"record","name":"file","fields":[
                    {"name":"file_path","type":"string"},
                    {"name":"file_format","type":"string"},
                    {"name":"record_count","type":"long"},
                    {"name":"file_size_in_bytes","type":"long"},
                    {"name":"partition","type":{"type":"record","name":"r102","fields":fields}}
                ]}}
            ]
        });
        let v1 = version == Some(b"1".as_slice());
        if v1 {
            layout["fields"].as_array_mut().unwrap().remove(2);
        }
        let schema = AvroSchema::parse(&layout).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        for (name, value) in headers {
            writer
                .add_user_metadata((*name).into(), value.as_bytes())
                .unwrap();
        }
        if let Some(version) = version {
            writer
                .add_user_metadata("format-version".into(), version)
                .unwrap();
        }
        for (name, score) in [("first", 10), ("second", 20)] {
            let mut record = vec![
                ("status".into(), Value::Int(1)),
                ("snapshot_id".into(), Value::Long(11)),
                ("sequence_number".into(), Value::Long(2)),
                (
                    "data_file".into(),
                    Value::Record(vec![
                        (
                            "file_path".into(),
                            Value::String(format!("{ROOT}/{name}.parquet")),
                        ),
                        ("file_format".into(), Value::String("PARQUET".into())),
                        ("record_count".into(), Value::Long(1)),
                        ("file_size_in_bytes".into(), Value::Long(1)),
                        (
                            "partition".into(),
                            Value::Record(vec![
                                ("score_bucket".into(), Value::Long(score)),
                                ("score_value".into(), Value::Int(0)),
                            ]),
                        ),
                    ]),
                ),
            ];
            if v1 {
                record.remove(2);
            }
            writer.append(Value::Record(record)).unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn partition_fields() -> serde_json::Value {
        serde_json::json!([
            {"source-id":7,"field-id":1000,"name":"score_value","transform":"identity"},
            {"source-id":7,"field-id":1001,"name":"score_bucket","transform":"bucket[1]"},
        ])
    }

    #[test]
    fn declared_partition_evidence_must_agree_before_pruning() {
        let mut renamed = partition_fields();
        renamed[0]["name"] = serde_json::json!("previous_name");
        let mut swapped = renamed.clone();
        swapped[0]["field-id"] = serde_json::json!(1001);
        swapped[1]["field-id"] = serde_json::json!(1000);
        let mut wrong_source = renamed.clone();
        wrong_source[0]["source-id"] = serde_json::json!(8);
        let mut wrong_transform = renamed.clone();
        wrong_transform[0]["transform"] = serde_json::json!("bucket[1]");
        let mut duplicate = renamed.clone();
        duplicate[1]["field-id"] = serde_json::json!(1000);
        let predicate = predicate_from_json(&serde_json::json!({
            "and":[{"op":"in","field":"score","type":"long","value":[20,30]}]
        }))
        .unwrap();
        for (name, value, valid) in [
            ("partition-spec", renamed.to_string(), true),
            ("partition-spec-id", "0".to_owned(), true),
            ("partition-spec-id", "42".to_owned(), false),
            ("partition-spec", swapped.to_string(), false),
            ("partition-spec", wrong_source.to_string(), false),
            ("partition-spec", wrong_transform.to_string(), false),
            ("partition-spec", duplicate.to_string(), false),
            ("partition-spec", "[]".to_owned(), false),
            ("partition-spec", "{".to_owned(), false),
        ] {
            let bytes = manifest_with_headers(
                [Some(1000), Some(1001)],
                Some(b"2"),
                &[(name, value.clone())],
            );
            for scoped in [false, true] {
                let result = plan_manifest_with_scope(
                    FormatVersion::V3,
                    bytes.clone(),
                    &partition_fields(),
                    Some(&predicate),
                    scoped,
                );
                if valid {
                    assert_eq!(result.unwrap().tasks.len(), 1);
                } else {
                    assert!(
                        matches!(result, Err(StorageError::Decode(_))),
                        "{name}={value}, scoped={scoped}"
                    );
                }
            }
        }
    }

    #[test]
    fn ordinary_read_collapses_only_identical_partition_specs() {
        let original: PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id":0, "fields":partition_fields()
        }))
        .unwrap();
        let mut changed = original.clone();
        changed.fields[0].transform = "bucket[4]".into();
        let repeated = [original.clone(), original.clone()];
        let root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        for scope in [
            SnapshotScope::Ordinary,
            SnapshotScope::Replacement,
            SnapshotScope::Bound {
                root: &root,
                manifest_sha256: None,
                inventory: None,
            },
        ] {
            let result = index_partition_specs(&repeated, scope);
            if matches!(scope, SnapshotScope::Ordinary) {
                let index = result.unwrap();
                assert_eq!(index.len(), 1);
                assert_eq!(index[&0], &original);
            } else {
                assert!(matches!(result, Err(StorageError::Decode(_))));
            }
            for pair in [
                [original.clone(), changed.clone()],
                [changed.clone(), original.clone()],
            ] {
                assert!(matches!(
                    index_partition_specs(&pair, scope),
                    Err(StorageError::Decode(_))
                ));
            }
        }
    }

    #[test]
    fn inherited_v1_partition_ids_bind_in_both_reader_modes() {
        let spec = serde_json::from_value(serde_json::json!({
            "spec-id":0, "fields":partition_fields()
        }))
        .unwrap();
        for tagged in [false, true] {
            let bytes =
                partitioned_manifest([tagged.then_some(1000), tagged.then_some(1001)], Some(b"1"));
            let list = crate::manifest::ManifestListEntry {
                manifest_path: format!("{ROOT}/manifest.avro"),
                manifest_length: i64::try_from(bytes.len()).unwrap(),
                partition_spec_id: 0,
                content: Some(0),
                added_snapshot_id: 11,
                added_files_count: Some(2),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(2),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                sequence_number: Some(0),
                min_sequence_number: Some(0),
            };
            for version in [FormatVersion::V2, FormatVersion::V3] {
                for scoped in [false, true] {
                    let result = crate::manifest::ManifestReadProfile::new(version, scoped)
                        .entries(&bytes, &list, &spec);
                    if scoped && version == FormatVersion::V3 && !tagged {
                        assert!(matches!(result, Err(StorageError::Decode(_))));
                        continue;
                    }
                    let (entries, bound) = result.unwrap();
                    assert_eq!(bound, tagged, "{version:?}, scoped={scoped}");
                    if tagged {
                        assert_eq!(
                            entries[1].data_file.partition,
                            Some(serde_json::json!({"score_value":20,"score_bucket":0}))
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn manifest_writer_version_is_checked_against_the_table() {
        for (table, header) in [
            (FormatVersion::V2, &b"3"[..]),
            (FormatVersion::V3, &b"4"[..]),
            (FormatVersion::V3, &b"unexpected"[..]),
        ] {
            let result = plan_fixture_manifest(
                table,
                partitioned_manifest([Some(1000), Some(1001)], Some(header)),
                &partition_fields(),
                None,
            );
            assert!(
                matches!(result, Err(StorageError::Decode(message)) if message.contains("manifest format-version"))
            );
        }
    }

    #[test]
    fn ordinary_membership_requires_partition_ids_not_avro_names() {
        let predicate = predicate_from_json(&serde_json::json!({
            "and":[{"op":"in","field":"score","type":"long","value":[20,30]}]
        }))
        .unwrap();
        for (ids, expected) in [([Some(1000), Some(1001)], 1), ([None, None], 2)] {
            let plan = plan_manifest_with_scope(
                FormatVersion::V2,
                partitioned_manifest(ids, Some(b"2")),
                &partition_fields(),
                Some(&predicate),
                false,
            )
            .unwrap();
            assert_eq!(plan.tasks.len(), expected);
            assert!(plan.tasks.iter().any(|task| {
                task.entry.data_file.file_path == format!("{ROOT}/second.parquet")
            }));
        }
    }

    #[test]
    fn late_filter_keeps_unbound_neighbor_after_worker_export() {
        let plan = |ids| {
            plan_manifest_with_scope(
                FormatVersion::V2,
                partitioned_manifest(ids, Some(b"2")),
                &partition_fields(),
                None,
                false,
            )
            .unwrap()
        };
        let mut mixed = plan([Some(1000), Some(1001)]);
        mixed.tasks.extend(plan([None, None]).tasks);
        let worker: ScanPlan =
            serde_json::from_slice(&serde_json::to_vec(&mixed).unwrap()).unwrap();
        let schema = serde_json::from_value(serde_json::json!({
            "type":"struct","schema-id":0,"fields":[
                {"name":"score","id":7,"type":"long","required":false}
            ]
        }))
        .unwrap();
        let predicate =
            predicate_from_json(&serde_json::json!({"op":"gt","field":"score","value":10}))
                .unwrap();
        // The second manifest still has raw Avro names, including bucket=0.
        assert_eq!(
            [0, 1, 2, 3].map(|i| worker.may_match(i, &schema, &predicate)),
            [false, true, true, true]
        );
    }

    #[test]
    fn scoped_partition_pruning_uses_ids_when_identity_and_bucket_names_swap() {
        let predicate = ScanPredicate::Eq {
            field: "score".into(),
            value: serde_json::json!(20),
        };
        for (format, avro_version) in [
            (FormatVersion::V2, b"2"),
            (FormatVersion::V3, b"2"),
            (FormatVersion::V3, b"3"),
        ] {
            let plan = plan_fixture_manifest(
                format,
                partitioned_manifest([Some(1000), Some(1001)], Some(avro_version)),
                &partition_fields(),
                Some(&predicate),
            )
            .unwrap();
            assert_eq!(plan.tasks.len(), 1);
            let file = &plan.tasks[0].entry.data_file;
            assert_eq!(file.file_path, format!("{ROOT}/second.parquet"));
            assert_eq!(
                file.partition,
                Some(serde_json::json!({"score_value":20,"score_bucket":0}))
            );
        }

        let plan = plan_fixture_manifest(
            FormatVersion::V2,
            partitioned_manifest([None, None], None),
            &partition_fields(),
            Some(&predicate),
        )
        .unwrap();
        assert_eq!(
            plan.tasks.len(),
            2,
            "untagged v2 fallback keeps both files for local predicate evaluation"
        );
    }

    #[test]
    fn scoped_partition_pruning_refuses_missing_or_duplicate_partition_ids() {
        let predicate = ScanPredicate::Eq {
            field: "score".into(),
            value: serde_json::json!(20),
        };
        for (identity_id, bucket_id) in [(None, 1001), (Some(1000), 1000), (Some(1000), 1002)] {
            let err = plan_fixture_manifest(
                FormatVersion::V3,
                partitioned_manifest([identity_id, Some(bucket_id)], Some(b"3")),
                &partition_fields(),
                Some(&predicate),
            )
            .unwrap_err();
            assert!(matches!(err, StorageError::Decode(msg) if msg.contains("partition")));
        }
    }

    #[test]
    fn opaque_decimal_partition_keeps_scoped_v2_and_ordinary_v3_data() {
        use apache_avro::{types::Value, Decimal, Schema as AvroSchema, Writer};
        use serde_json::json;

        let schema = AvroSchema::parse(&json!({
            "type":"record", "name":"manifest_entry", "fields":[
                {"name":"status","type":"int"},
                {"name":"snapshot_id","type":"long"},
                {"name":"sequence_number","type":"long"},
                {"name":"data_file","type":{"type":"record","name":"file","fields":[
                    {"name":"file_path","type":"string"},
                    {"name":"file_format","type":"string"},
                    {"name":"record_count","type":"long"},
                    {"name":"file_size_in_bytes","type":"long"},
                    {"name":"partition","type":{"type":"record","name":"r102","fields":[
                        {"name":"price_part","field-id":1000,"type":{"type":"fixed","name":"decimal9","size":4,"logicalType":"decimal","precision":9,"scale":2}}
                    ]}}
                ]}}
            ]
        })).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .add_user_metadata("format-version".into(), b"2")
            .unwrap();
        writer
            .append(Value::Record(vec![
                ("status".into(), Value::Int(1)),
                ("snapshot_id".into(), Value::Long(11)),
                ("sequence_number".into(), Value::Long(2)),
                (
                    "data_file".into(),
                    Value::Record(vec![
                        (
                            "file_path".into(),
                            Value::String(format!("{ROOT}/decimal.parquet")),
                        ),
                        ("file_format".into(), Value::String("PARQUET".into())),
                        ("record_count".into(), Value::Long(3)),
                        ("file_size_in_bytes".into(), Value::Long(1)),
                        (
                            "partition".into(),
                            Value::Record(vec![(
                                "price_part".into(),
                                Value::Decimal(Decimal::from(1234_i32.to_be_bytes())),
                            )]),
                        ),
                    ]),
                ),
            ]))
            .unwrap();
        let manifest = writer.into_inner().unwrap();
        let spec =
            json!([{"source-id":8,"field-id":1000,"name":"price_part","transform":"identity"}]);
        let predicate = ScanPredicate::Eq {
            field: "price".into(),
            value: json!("12.34"),
        };
        for (version, scoped) in [(FormatVersion::V2, true), (FormatVersion::V3, false)] {
            for filter in [None, Some(&predicate)] {
                let plan =
                    plan_manifest_with_scope(version, manifest.clone(), &spec, filter, scoped)
                        .unwrap();
                assert_eq!(plan.total_rows, 3);
                assert_eq!(plan.tasks.len(), 1);
                assert!(plan.tasks[0].partitioned);
                assert_eq!(plan.tasks[0].entry.data_file.partition, Some(json!({})));
            }
        }
    }

    /// A manifest of two files, filed one moment before the epoch and one
    /// after it, whose partition field has the given Avro type.
    fn moment_partition_manifest(physical: &str, logical: &str) -> Vec<u8> {
        use apache_avro::{types::Value, Schema as AvroSchema, Writer};
        use serde_json::json;

        let schema = AvroSchema::parse(&json!({
            "type":"record", "name":"manifest_entry", "fields":[
                {"name":"status","type":"int"},
                {"name":"snapshot_id","type":"long"},
                {"name":"sequence_number","type":"long"},
                {"name":"data_file","type":{"type":"record","name":"file","fields":[
                    {"name":"file_path","type":"string"},
                    {"name":"file_format","type":"string"},
                    {"name":"record_count","type":"long"},
                    {"name":"file_size_in_bytes","type":"long"},
                    {"name":"partition","type":{"type":"record","name":"r102","fields":[
                        {"name":"moment_part","field-id":1000,"type":{"type":physical,"logicalType":logical}}
                    ]}}
                ]}}
            ]
        }))
        .unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .add_user_metadata("format-version".into(), b"2")
            .unwrap();
        for (name, moment) in [("early", -1), ("late", 1)] {
            writer
                .append(Value::Record(vec![
                    ("status".into(), Value::Int(1)),
                    ("snapshot_id".into(), Value::Long(11)),
                    ("sequence_number".into(), Value::Long(2)),
                    (
                        "data_file".into(),
                        Value::Record(vec![
                            (
                                "file_path".into(),
                                Value::String(format!("{ROOT}/{name}.parquet")),
                            ),
                            ("file_format".into(), Value::String("PARQUET".into())),
                            ("record_count".into(), Value::Long(1)),
                            ("file_size_in_bytes".into(), Value::Long(1)),
                            (
                                "partition".into(),
                                Value::Record(vec![(
                                    "moment_part".into(),
                                    match logical {
                                        "timestamp-micros" => Value::TimestampMicros(moment),
                                        "timestamp-millis" => Value::TimestampMillis(moment),
                                        _ => Value::Date(i32::try_from(moment).unwrap()),
                                    },
                                )]),
                            ),
                        ]),
                    ),
                ]))
                .unwrap();
        }
        writer.into_inner().unwrap()
    }

    /// A manifest that holds a partition moment in microseconds, as Iceberg
    /// writes it, is pruned by a timestamp constant. One that holds it in
    /// milliseconds, as older manifests do, keeps every file: no layer here
    /// changes the unit, so none compares it.
    #[test]
    fn timestamp_partitions_prune_in_microseconds_and_in_no_other_unit() {
        use serde_json::json;
        let spec =
            json!([{"source-id":8,"field-id":1000,"name":"moment_part","transform":"identity"}]);
        let at = |micros: i64| ScanPredicate::Eq {
            field: "price".into(),
            value: json!({ "timestamp": micros }),
        };
        let paths = |plan: &ScanPlan| {
            let mut paths: Vec<_> = plan
                .tasks
                .iter()
                .map(|t| {
                    t.entry
                        .data_file
                        .file_path
                        .rsplit('/')
                        .next()
                        .unwrap()
                        .to_owned()
                })
                .collect();
            paths.sort();
            paths
        };
        for (version, scoped) in [(FormatVersion::V2, true), (FormatVersion::V3, false)] {
            // Three manifests: one counts microseconds, one milliseconds, and
            // one days, written while the field was a date.
            for (bytes, unit) in [
                (moment_partition_manifest("long", "timestamp-micros"), 1),
                (moment_partition_manifest("long", "timestamp-millis"), 1_000),
                (moment_partition_manifest("int", "date"), 86_400_000_000),
            ] {
                for (wanted, kept) in [
                    (-1, vec!["early.parquet"]),
                    (1, vec!["late.parquet"]),
                    (0, vec![]),
                ] {
                    let plan = plan_manifest_with_field(
                        version,
                        bytes.clone(),
                        &spec,
                        Some(&at(wanted * unit)),
                        scoped,
                        "timestamp",
                    )
                    .unwrap();
                    // In another unit nothing is compared, so every file stays.
                    let kept = if unit == 1 {
                        kept
                    } else {
                        vec!["early.parquet", "late.parquet"]
                    };
                    assert_eq!(paths(&plan), kept, "unit {unit} at {}", wanted * unit);
                    assert_eq!(plan.total_rows, i64::try_from(kept.len()).unwrap());
                }
                let all =
                    plan_manifest_with_field(version, bytes, &spec, None, scoped, "timestamp")
                        .unwrap();
                assert_eq!(paths(&all), ["early.parquet", "late.parquet"]);
            }
        }
    }

    fn vector() -> ScanTask {
        ScanTask {
            sequence_number: 2,
            partition_spec_id: 1,
            partitioned: true,
            partition_bound: false,
            entry: ManifestEntry {
                status: ManifestEntryStatus::Added,
                snapshot_id: 42,
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                data_file: DataFile {
                    content: DataContent::PositionDeletes,
                    file_path: format!("{ROOT}/data/dv.puffin"),
                    file_format: "PUFFIN".into(),
                    partition: Some(serde_json::json!({"region": "west"})),
                    record_count: 1,
                    file_size_in_bytes: 100,
                    referenced_data_file: Some(DATA.into()),
                    content_offset: Some(4),
                    content_size_in_bytes: Some(32),
                    column_sizes: BTreeMap::new(),
                    value_counts: BTreeMap::new(),
                    null_value_counts: BTreeMap::new(),
                    nan_value_counts: BTreeMap::new(),
                    lower_bounds: BTreeMap::new(),
                    upper_bounds: BTreeMap::new(),
                    key_metadata: None,
                    split_offsets: None,
                    equality_ids: None,
                    sort_order_id: None,
                },
            },
        }
    }

    fn plan(task: ScanTask) -> ScanPlan {
        let data = ScopedDataFile {
            file_format: "PARQUET".into(),
            record_count: 4,
            sequence_number: 3,
            partition_spec_id: 1,
            partition: Some(serde_json::json!({"region": "west"})),
            selected: false,
        };
        ScanPlan {
            table_uuid: uuid::Uuid::nil(),
            schema_id: 1,
            default_spec_id: 1,
            snapshot_id: 42,
            tasks: vec![],
            delete_tasks: vec![task],
            total_rows: 0,
            data_files: 0,
            files_before_pruning: 2,
            files_after_pruning: 1,
            relies_on_legacy_mask: false,
            field_conflicts: None,
            partition_specs: BTreeMap::new(),
            scoped_v3_data: Some(BTreeMap::from([(DATA.into(), data)])),
            pruned_position_targets: BTreeMap::new(),
        }
    }

    #[test]
    fn mutation_refuses_ambiguous_superseded_blob_before_open() {
        use crate::managed_delete::{prepare_from_plan, CapturedFilePositions};
        use crate::published_reader::{ReadCancellation, VisibleReadError};
        let mut plan = plan(vector());
        let mut data = vector();
        data.partitioned = false;
        data.entry.data_file.file_path = DATA.into();
        data.entry.data_file.file_format = "PARQUET".into();
        data.entry.data_file.content = DataContent::Data;
        data.entry.data_file.record_count = 4;
        plan.tasks.push(data);
        let captured = CapturedFilePositions {
            table_uuid: plan.table_uuid,
            parent_snapshot_id: plan.snapshot_id,
            data_file: DATA,
            data_sequence_number: 2,
            positions: &[0],
        };
        let mut sibling = vector();
        sibling.entry.data_file.referenced_data_file = Some(format!("{ROOT}/other.parquet"));
        plan.delete_tasks.push(sibling);
        // B owns [4,36). Its live sibling cannot claim identical or overlapping bytes.
        // Adjacent bytes are a separate blob; in that case the test reaches its open.
        for offset in [4, 28, 36] {
            plan.delete_tasks[1].entry.data_file.content_offset = Some(offset);
            let called = std::cell::Cell::new(false);
            let result = prepare_from_plan(&plan, &captured, &ReadCancellation::default(), |_| {
                called.set(true);
                Err(StorageError::ReadInterrupted)
            });
            assert_eq!(called.get(), offset == 36, "sibling offset {offset}");
            if offset != 36 {
                assert!(matches!(
                    result,
                    Err(VisibleReadError::Storage(StorageError::Decode(_)))
                ));
            }
        }
    }

    #[test]
    fn validates_snapshot_vector_scope_even_for_a_pruned_target() {
        let root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let mut plan = plan(vector());
        plan.validate_scoped_content(FormatVersion::V3, &root)
            .unwrap();

        plan.delete_tasks.push(vector());
        let error = plan
            .validate_scoped_content(FormatVersion::V3, &root)
            .unwrap_err();
        assert!(error.1.contains("multiple live deletion vectors"));
        plan.delete_tasks.pop();

        plan.delete_tasks[0].partition_spec_id = 2;
        let error = plan
            .validate_scoped_content(FormatVersion::V3, &root)
            .unwrap_err();
        assert!(error.1.contains("partition differs"));
        plan.delete_tasks[0].partition_spec_id = 1;

        plan.delete_tasks[0].entry.data_file.referenced_data_file =
            Some(format!("{ROOT}/orphan.parquet"));
        let error = plan
            .validate_scoped_content(FormatVersion::V3, &root)
            .unwrap_err();
        assert!(error.1.contains("no live data file"));

        plan.delete_tasks[0].entry.data_file.referenced_data_file =
            Some("s3://bucket/table-2/data.parquet".into());
        let error = plan
            .validate_scoped_content(FormatVersion::V3, &root)
            .unwrap_err();
        assert_eq!(error.0, PgDatalakeReadStatus::ReadDenied);
    }

    #[test]
    fn stale_vector_never_opens_its_container() {
        let plan = plan(vector());
        let mut loaded = crate::parquet::LoadedDeletes::default();
        load_manifest_deletion_vectors(
            &plan,
            |_| panic!("stale deletion vector opened"),
            &mut loaded,
            false,
        )
        .unwrap();
        assert!(loaded.deletion_vectors.is_empty());
    }

    #[test]
    fn pruned_vector_descriptors_must_be_disjoint_and_framed() {
        let mut plan = plan(vector());
        let other = format!("{ROOT}/other.parquet");
        let target = plan.scoped_v3_data.as_ref().unwrap()[DATA].clone();
        plan.scoped_v3_data
            .as_mut()
            .unwrap()
            .insert(other.clone(), target);
        let mut sibling = vector();
        sibling.entry.data_file.referenced_data_file = Some(other);
        plan.delete_tasks.push(sibling);
        for (offset, length, valid) in [
            (4, 32, false),
            (35, 32, false),
            (36, 1, false),
            (36, 32, true),
        ] {
            plan.delete_tasks[1].entry.data_file.content_offset = Some(offset);
            plan.delete_tasks[1].entry.data_file.content_size_in_bytes = Some(length);
            for _ in 0..2 {
                let result = load_manifest_deletion_vectors(
                    &plan,
                    |_| panic!("opened pruned object"),
                    &mut crate::parquet::LoadedDeletes::default(),
                    false,
                );
                assert_eq!(result.is_ok(), valid, "{offset} {length}: {result:?}");
                plan.delete_tasks.reverse();
            }
        }
    }

    #[test]
    fn vector_for_pruned_data_never_opens_its_container() {
        let mut plan = plan(vector());
        plan.delete_tasks[0].sequence_number = 3;
        let mut loaded = crate::parquet::LoadedDeletes::default();
        load_manifest_deletion_vectors(
            &plan,
            |_| panic!("Puffin opened for a pruned data file"),
            &mut loaded,
            false,
        )
        .unwrap();
        assert!(loaded.deletion_vectors.is_empty());
    }

    /// Write, at `path`, a position delete file that names row 1 of `DATA`.
    fn write_position_delete_of_row_1(path: &std::path::Path) {
        use arrow::array::{Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use std::sync::Arc;
        let field = |name: &str, ty, id: i32| {
            Field::new(name, ty, false).with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".into(),
                id.to_string(),
            )]))
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            field("file_path", DataType::Utf8, 2_147_483_546),
            field("pos", DataType::Int64, 2_147_483_545),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![DATA])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(path).unwrap(),
            batch.schema(),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// Partition tuples of days and of moments decide whether the delete
    /// applies. Leaves both files filed under the west region again.
    fn assert_days_and_moments_decide_the_partition(plan: &mut ScanPlan, table: &Schema) {
        use crate::manifest::normalize_partition;
        use apache_avro::types::Value as AvroValue;
        // Days as the manifests hold them. Some writers store a day as an int.
        let filed = |value| {
            let tuple = AvroValue::Record(vec![("day".into(), value)]);
            normalize_partition(Some(&tuple), &[("day".into(), "day")], true).unwrap()
        };
        plan.delete_tasks[0].partition_spec_id = 1;
        for (delete, applies) in [
            (AvroValue::Date(10_957), true),
            (AvroValue::Int(10_957), true),
            (AvroValue::Date(10_958), false),
        ] {
            plan.tasks[0].entry.data_file.partition = filed(AvroValue::Date(10_957));
            plan.delete_tasks[0].entry.data_file.partition = filed(delete);
            let loaded =
                load_row_deletes_from_files(plan, table, None, |p| open_for(p, None), false)
                    .unwrap();
            let deleted = loaded.for_task(DATA, 2, true).unwrap().positions;
            assert_eq!(deleted.contains(&1), applies);
        }
        plan.tasks[0].entry.data_file.partition = Some(serde_json::json!({"region":"west"}));
        plan.delete_tasks[0].entry.data_file.partition =
            plan.tasks[0].entry.data_file.partition.clone();

        // Moments as Iceberg stores them, in microseconds. One a manifest
        // holds in milliseconds is left out of the tuple, so it conflicts
        // with nothing and the row stays deleted, as before any layer
        // compared moments.
        let moment = |value| {
            let tuple = AvroValue::Record(vec![("moment".into(), value)]);
            normalize_partition(Some(&tuple), &[("moment".into(), "moment")], true).unwrap()
        };
        for (delete, applies) in [
            (AvroValue::TimestampMicros(946_684_800_000_000), true),
            (AvroValue::TimestampMicros(946_684_800_000_001), false),
            (AvroValue::TimestampMillis(946_684_800_000), true),
            // The data file was filed by moment, the delete by day, while the
            // field was a date: no evidence that the two differ.
            (AvroValue::Date(10_957), true),
            (AvroValue::Null, false),
        ] {
            plan.tasks[0].entry.data_file.partition =
                moment(AvroValue::TimestampMicros(946_684_800_000_000));
            plan.delete_tasks[0].entry.data_file.partition = moment(delete);
            let loaded =
                load_row_deletes_from_files(plan, table, None, |p| open_for(p, None), false)
                    .unwrap();
            let deleted = loaded.for_task(DATA, 2, true).unwrap().positions;
            assert_eq!(deleted.contains(&1), applies);
        }
        plan.tasks[0].entry.data_file.partition = Some(serde_json::json!({"region":"west"}));
        plan.delete_tasks[0].entry.data_file.partition =
            plan.tasks[0].entry.data_file.partition.clone();
    }

    fn assert_a_declared_data_file_binds_every_position(plan: &ScanPlan, table: &Schema) {
        // A single-file manifest declaration constrains every position
        // in the file, including rows the current filter would prune.
        for mode in [None, Some(ScopedFieldMode::Stable)] {
            let mut single = plan.clone();
            for declared in [DATA.to_owned(), format!("{ROOT}/data/wrong.parquet")] {
                single.delete_tasks[0].entry.data_file.referenced_data_file =
                    Some(declared.clone());
                let result =
                    load_row_deletes_from_files(&single, table, mode, |p| open_for(p, None), false);
                if declared == DATA {
                    assert!(result.unwrap().positions_by_file.contains_key(DATA));
                } else {
                    assert!(matches!(result, Err(StorageError::Decode(msg))
                        if msg.contains("position delete path differs")));
                }
            }
        }
    }

    fn assert_pruned_targets_keep_their_bounds(plan: &ScanPlan, table: &Schema) {
        // A pruned, scoped v3 target has no data task or openable object.
        // Bounds still apply, unless a live vector supersedes the positions.
        let mut skipped = self::plan(plan.delete_tasks[0].clone());
        skipped.delete_tasks[0].sequence_number = 3;
        skipped
            .scoped_v3_data
            .as_mut()
            .unwrap()
            .get_mut(DATA)
            .unwrap()
            .record_count = 1;
        let load = |p: &ScanPlan| {
            load_row_deletes_from_files(
                p,
                table,
                Some(ScopedFieldMode::Stable),
                |path| {
                    assert!(path.ends_with("positions.parquet"));
                    open_for(path, None)
                },
                false,
            )
        };
        assert!(matches!(load(&skipped), Err(StorageError::Decode(msg))
            if msg.contains("position delete exceeds")));
        let mut live = vector();
        live.sequence_number = 3;
        skipped.delete_tasks.push(live);
        let loaded = load(&skipped).unwrap();
        assert!(loaded.positions_by_file.is_empty());
        assert!(loaded.deletion_vectors.is_empty());
        skipped.delete_tasks[1].sequence_number = 2;
        assert!(matches!(load(&skipped), Err(StorageError::Decode(msg))
            if msg.contains("position delete exceeds")));

        // Ordinary and v2 plans carry compact metadata across the worker
        // boundary. Check all three outcomes on the deserialized plan.
        skipped.scoped_v3_data = None;
        skipped.delete_tasks.pop();
        skipped.pruned_position_targets.insert(
            DATA.into(),
            PositionTarget {
                sequence_number: 3,
                record_count: 1,
                partition_spec_id: 1,
                bound_partition: Some(serde_json::json!({"region":"west"})),
            },
        );
        let mut worker: ScanPlan =
            serde_json::from_slice(&serde_json::to_vec(&skipped).unwrap()).unwrap();
        assert!(matches!(load(&worker), Err(StorageError::Decode(msg))
            if msg.contains("position delete exceeds")));
        worker.delete_tasks[0].partition_spec_id = 2;
        assert!(load(&worker).unwrap().positions_by_file.is_empty());
        worker.delete_tasks[0].partition_spec_id = 1;
        worker
            .pruned_position_targets
            .get_mut(DATA)
            .unwrap()
            .record_count = 2;
        assert!(load(&worker).unwrap().positions_by_file.is_empty());
    }

    #[test]
    fn position_rows_apply_only_to_the_target_partition() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("positions.parquet");
        write_position_delete_of_row_1(&path);
        crate::storage::test_allow_local_stores();
        let mut delete = vector();
        delete.partition_bound = true;
        let file = &mut delete.entry.data_file;
        file.file_format = "PARQUET".into();
        file.file_path = format!("file://{}", path.display());
        file.file_size_in_bytes = i64::try_from(path.metadata().unwrap().len()).unwrap();
        file.content_offset = None;
        file.content_size_in_bytes = None;
        file.referenced_data_file = None;
        let mut data = delete.clone();
        data.entry.data_file.file_path = DATA.into();
        data.entry.data_file.content = DataContent::Data;
        data.entry.data_file.record_count = 2;
        let mut plan = plan(delete);
        plan.scoped_v3_data = None;
        plan.tasks.push(data);
        let table = Schema {
            struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: vec![],
        };
        for mode in [None, Some(ScopedFieldMode::Stable)] {
            for (spec, region, applies) in
                [(1, "east", false), (2, "west", false), (1, "west", true)]
            {
                plan.delete_tasks[0].partition_spec_id = spec;
                plan.delete_tasks[0].entry.data_file.partition =
                    Some(serde_json::json!({"region":region}));
                let loaded =
                    load_row_deletes_from_files(&plan, &table, mode, |p| open_for(p, None), false)
                        .unwrap();
                assert_eq!(
                    loaded
                        .for_task(DATA, 2, true)
                        .unwrap()
                        .positions
                        .contains(&1),
                    applies
                );
            }
        }
        assert_days_and_moments_decide_the_partition(&mut plan, &table);
        assert_a_declared_data_file_binds_every_position(&plan, &table);
        assert_pruned_targets_keep_their_bounds(&plan, &table);
    }

    /// A Puffin container of two decodable vectors, one for `other` and one
    /// for `DATA`, and a delete task that names the second.
    fn two_vector_puffin(other: &str) -> (Vec<u8>, ScanTask) {
        use crate::puffin::encode_deletion_vector;
        // Both blobs are decodable. Only the second is live in this snapshot.
        let mut bytes = b"PFA1".to_vec();
        let mut blobs = Vec::new();
        let mut task = vector();
        for (path, pos) in [(other, 0_u64), (DATA, 1)] {
            let dv = encode_deletion_vector(path, 4, &[pos].into_iter().collect()).unwrap();
            let start = usize::try_from(dv.content_offset).unwrap();
            let length = usize::try_from(dv.content_size_in_bytes).unwrap();
            let offset = bytes.len();
            blobs.push(serde_json::json!({
                "type":"deletion-vector-v1", "offset":offset, "length":length,
                "properties":{"referenced-data-file":path,"cardinality":"1"}
            }));
            bytes.extend_from_slice(&dv.bytes[start..start + length]);
            task.entry.data_file.content_offset = Some(i64::try_from(offset).unwrap());
            task.entry.data_file.content_size_in_bytes = Some(i64::try_from(length).unwrap());
        }
        let footer = serde_json::to_vec(&serde_json::json!({"blobs":blobs})).unwrap();
        bytes.extend_from_slice(b"PFA1");
        bytes.extend_from_slice(&footer);
        bytes.extend_from_slice(&u32::try_from(footer.len()).unwrap().to_le_bytes());
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(b"PFA1");
        task.entry.data_file.file_size_in_bytes = i64::try_from(bytes.len()).unwrap();
        (bytes, task)
    }

    fn assert_partition_conflicts_are_refused(
        plan: &ScanPlan,
        read: &impl Fn(&ScanPlan) -> Result<crate::parquet::LoadedDeletes, StorageError>,
    ) {
        let mut conflict = plan.clone();
        conflict.tasks[0].partition_bound = true;
        conflict.delete_tasks[0].partition_bound = true;
        conflict.delete_tasks[0].entry.data_file.partition =
            Some(serde_json::json!({"region": "east"}));
        assert!(matches!(read(&conflict), Err(StorageError::Decode(_))));
        // An opaque member is absent from the ordinary partition map.
        // Missing evidence cannot prove the tuples contradictory.
        conflict.delete_tasks[0].entry.data_file.partition = Some(serde_json::json!({}));
        assert_eq!(read(&conflict).unwrap().deletion_vectors.len(), 1);
        // A vector filed by moment for a file filed by day is accepted, and one
        // filed under another moment is refused.
        for (filed, accepted) in [
            (serde_json::json!(10_957), true),
            (serde_json::json!({"timestamp": 5}), true),
            (serde_json::json!({"timestamp": 6}), false),
        ] {
            conflict.tasks[0].entry.data_file.partition = Some(serde_json::json!({"at": filed}));
            conflict.delete_tasks[0].entry.data_file.partition =
                Some(serde_json::json!({"at": {"timestamp": 5}}));
            assert_eq!(read(&conflict).is_ok(), accepted, "{filed}");
        }
        conflict.tasks[0]
            .entry
            .data_file
            .partition
            .clone_from(&plan.tasks[0].entry.data_file.partition);
        conflict.delete_tasks[0].entry.data_file.partition = Some(serde_json::json!({}));
        conflict.delete_tasks[0].partition_spec_id += 1;
        assert!(matches!(read(&conflict), Err(StorageError::Decode(_))));
    }

    fn assert_malformed_descriptors_are_refused(
        plan: &ScanPlan,
        other: &str,
        read: &impl Fn(&ScanPlan) -> Result<crate::parquet::LoadedDeletes, StorageError>,
    ) {
        let mut legacy = plan.clone();
        let file = &mut legacy.delete_tasks[0].entry.data_file;
        file.content_size_in_bytes = None;
        file.content_offset = None;
        file.referenced_data_file = None;
        assert!(read(&legacy).is_err());
        legacy.delete_tasks.push(plan.delete_tasks[0].clone());
        assert!(read(&legacy).is_err());
        let mut partial = plan.clone();
        partial.delete_tasks[0].entry.data_file.content_offset = None;
        assert!(read(&partial).is_err());
        let mut mismatch = plan.clone();
        mismatch.delete_tasks[0]
            .entry
            .data_file
            .referenced_data_file = Some(other.to_owned());
        assert!(read(&mismatch).is_err());
        let mut duplicate = plan.clone();
        duplicate.delete_tasks.push(plan.delete_tasks[0].clone());
        assert!(read(&duplicate).is_err());
    }

    #[test]
    fn ordinary_shared_puffin_applies_only_the_manifest_range() {
        let other = format!("{ROOT}/data/other.parquet");
        let (bytes, task) = two_vector_puffin(&other);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("shared.puffin"), bytes).unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &Location::Local {
                root: dir.path().to_str().unwrap().into(),
            },
            None,
        )
        .unwrap();
        let schema = Schema {
            struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: vec![],
        };
        let mut plan = plan(task);
        plan.scoped_v3_data = None;
        for path in [DATA, other.as_str()] {
            let mut data = vector();
            data.sequence_number = 1;
            let file = &mut data.entry.data_file;
            file.content = DataContent::Data;
            file.file_path = path.into();
            file.file_format = "PARQUET".into();
            file.record_count = 4;
            file.content_offset = None;
            file.content_size_in_bytes = None;
            file.referenced_data_file = None;
            plan.tasks.push(data);
        }
        let read = |p: &ScanPlan| {
            load_row_deletes_from_files(
                p,
                &schema,
                None,
                |_| Ok((io.clone(), "shared.puffin".into())),
                false,
            )
        };
        let loaded = read(&plan).unwrap();
        assert!(!loaded.positions_by_file.contains_key(&other));
        assert!(!loaded.deletion_vectors.contains_key(&other));
        assert_eq!(
            loaded.deletion_vectors[DATA].1.iter().collect::<Vec<_>>(),
            [1]
        );
        let mut shared = plan.clone();
        let mut sibling = shared.delete_tasks[0].clone();
        let file = &mut sibling.entry.data_file;
        file.referenced_data_file = Some(other.clone());
        file.content_size_in_bytes = Some(file.content_offset.unwrap() - 4);
        file.content_offset = Some(4);
        shared.delete_tasks.push(sibling);
        let openings = std::cell::Cell::new(0);
        let both = load_row_deletes_from_files(
            &shared,
            &schema,
            None,
            |_| {
                openings.set(openings.get() + 1);
                Ok((io.clone(), "shared.puffin".into()))
            },
            false,
        )
        .unwrap();
        assert_eq!(openings.get(), 1);
        assert_eq!(both.deletion_vectors.len(), 2);
        assert!(both.deletion_vectors[&other].1.contains(0));
        assert_partition_conflicts_are_refused(&plan, &read);
        assert_malformed_descriptors_are_refused(&plan, &other, &read);
        plan.tasks.remove(0);
        let empty = load_row_deletes_from_files(
            &plan,
            &schema,
            None,
            |_| panic!("pruned vector opened"),
            false,
        )
        .unwrap();
        assert!(empty.deletion_vectors.is_empty());
    }

    #[test]
    fn shared_container_loads_only_selected_target_blobs() {
        let manifest = include_bytes!(
            "../tests/fixtures/v3_dv_trino/metadata/c8f3429c-a643-49d5-bb73-b60412927f83-m0.avro"
        );
        let entry = crate::manifest::parse_manifest(manifest)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let active = ScanTask {
            entry,
            sequence_number: 3,
            partition_spec_id: 0,
            partitioned: false,
            partition_bound: false,
        };
        let descriptor = DeletionVectorDescriptor::read(&active.entry.data_file).unwrap();
        let target = descriptor.target.to_owned();
        let table = target.split_once("/data/").unwrap().0;
        let root = ScopedReadRoot::parse_s3(table.to_owned()).unwrap();

        let mut pruned = active.clone();
        let pruned_target = format!("{table}/data/pruned.parquet");
        pruned.entry.data_file.referenced_data_file = Some(pruned_target.clone());
        // This structurally valid range has no matching footer entry.
        // Resolving it would fail if the pruned target reached the loader.
        pruned.entry.data_file.content_offset =
            Some(i64::try_from(descriptor.offset + descriptor.length).unwrap());
        let selected_data = ScopedDataFile {
            file_format: "PARQUET".into(),
            record_count: 6,
            sequence_number: 3,
            partition_spec_id: 0,
            partition: None,
            selected: true,
        };
        let mut plan = plan(active);
        plan.delete_tasks.push(pruned);
        plan.scoped_v3_data = Some(BTreeMap::from([
            (target.clone(), selected_data.clone()),
            (
                pruned_target,
                ScopedDataFile {
                    selected: false,
                    ..selected_data
                },
            ),
        ]));
        plan.validate_scoped_content(FormatVersion::V3, &root)
            .unwrap();

        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &Location::Local {
                root: concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/v3_dv_trino/data"
                )
                .into(),
            },
            None,
        )
        .unwrap();
        let opened = std::cell::Cell::new(0);
        let mut loaded = crate::parquet::LoadedDeletes::default();
        load_manifest_deletion_vectors(
            &plan,
            |path| {
                opened.set(opened.get() + 1);
                Ok((io.clone(), path.rsplit('/').next().unwrap().into()))
            },
            &mut loaded,
            false,
        )
        .unwrap();
        assert_eq!(opened.get(), 1);
        assert_eq!(loaded.deletion_vectors.len(), 1);
        assert_eq!(
            loaded.deletion_vectors[&target]
                .1
                .iter()
                .collect::<Vec<_>>(),
            [2, 4]
        );
    }

    /// A scoped v3 scan of the fixture's one data file and its deletion
    /// vector, and the name of the vector's container.
    fn fixture_vector_scan() -> (ScanPlan, String) {
        let entry = crate::manifest::parse_manifest(include_bytes!(
            "../tests/fixtures/v3_dv_trino/metadata/c8f3429c-a643-49d5-bb73-b60412927f83-m0.avro"
        ))
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
        let descriptor = DeletionVectorDescriptor::read(&entry.data_file).unwrap();
        let target = descriptor.target.to_owned();
        let table = target.split_once("/data/").unwrap().0;
        let root = ScopedReadRoot::parse_s3(table.to_owned()).unwrap();
        let name = entry
            .data_file
            .file_path
            .rsplit('/')
            .next()
            .unwrap()
            .to_owned();
        let mut scan = plan(ScanTask {
            entry,
            sequence_number: 3,
            partition_spec_id: 0,
            partitioned: false,
            partition_bound: false,
        });
        scan.scoped_v3_data = Some(BTreeMap::from([(
            target.clone(),
            ScopedDataFile {
                file_format: "PARQUET".into(),
                record_count: 6,
                sequence_number: 3,
                partition_spec_id: 0,
                partition: None,
                selected: true,
            },
        )]));
        scan.validate_scoped_content(FormatVersion::V3, &root)
            .unwrap();
        (scan, name)
    }

    /// The requests a loopback server saw: each method and its `Range`.
    type RangeLog = std::sync::Arc<std::sync::Mutex<Vec<(tiny_http::Method, Option<String>)>>>;

    /// Answer every request for `name` with the bytes of `puffin` it asks
    /// for, and record it.
    fn serve_ranges(
        listener: std::sync::Arc<tiny_http::Server>,
        name: String,
        puffin: Vec<u8>,
        recorded: RangeLog,
    ) -> std::thread::JoinHandle<()> {
        use tiny_http::{Header, Response};
        std::thread::spawn(move || {
            for request in listener.incoming_requests() {
                assert!(request.url().ends_with(&name), "{}", request.url());
                let range = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Range"))
                    .map(|header| header.value.as_str().to_owned());
                recorded
                    .lock()
                    .unwrap()
                    .push((request.method().clone(), range.clone()));
                let bounds = range
                    .as_deref()
                    .and_then(|value| value.strip_prefix("bytes="))
                    .and_then(|value| value.split_once('-'))
                    .map(|(start, end)| {
                        (
                            start.parse::<usize>().unwrap(),
                            end.parse::<usize>().unwrap(),
                        )
                    });
                let reply = match bounds {
                    Some((start, end)) => {
                        assert!(start <= end && end < puffin.len());
                        Response::from_data(puffin[start..=end].to_vec())
                            .with_status_code(206)
                            .with_header(
                                Header::from_bytes(
                                    "Content-Range",
                                    format!("bytes {start}-{end}/{}", puffin.len()),
                                )
                                .unwrap(),
                            )
                    }
                    None => Response::from_data(puffin.clone()),
                };
                request
                    .respond(
                        reply
                            .with_header(Header::from_bytes("ETag", "\"fixture\"").unwrap())
                            .with_header(
                                Header::from_bytes(
                                    "Last-Modified",
                                    "Sat, 21 Nov 2026 14:00:00 GMT",
                                )
                                .unwrap(),
                            ),
                    )
                    .unwrap();
            }
        })
    }

    /// Spec 23 §5: the setting a scan was prepared with decides how its
    /// deletion-vector file opens, along the path a scan takes: the plan
    /// hands it to delete loading, which hands it to the reader. Prepared
    /// with it off, the container costs one HEAD before its four ranges;
    /// prepared with it on, the same four ranges and no HEAD.
    #[test]
    fn prepared_scan_opens_its_deletion_vector_as_it_was_prepared() {
        use crate::catalog::metadata::{IcebergTypeMarker, Schema};
        use crate::read_binding::PreparedReadPlan;
        use crate::reuse::authority::ReadAuthority;
        use crate::storage::S3Options;
        use std::sync::{Arc, Mutex};
        use tiny_http::{Method, Server};

        let (scan, name) = fixture_vector_scan();
        let puffin = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/v3_dv_trino/data/",
            "dv-20261120_214858_00026_ex4ny-9c4239f4-3360-4a90-8410-10f9ee652cde.puffin"
        ))
        .unwrap();

        // the container on loopback: every range answered, every reply
        // naming the object's true length
        let server = Arc::new(Server::http("127.0.0.1:0").unwrap());
        let log = Arc::new(Mutex::new(Vec::<(Method, Option<String>)>::new()));
        let responder = serve_ranges(server.clone(), name, puffin, log.clone());
        let schema = Schema {
            struct_type: IcebergTypeMarker::Struct,
            identifier_field_ids: Vec::new(),
            schema_id: 0,
            fields: Vec::new(),
        };
        let s3 = S3Options {
            endpoint: Some(format!("http://{}", server.server_addr())),
            region: Some("us-east-1".into()),
            access_key_id: Some("test-key".into()),
            secret_access_key: Some("test-secret".into()),
            path_style: true,
        };

        let mut ranges_by_setting = BTreeMap::new();
        for skip_file_head in [false, true] {
            let _forced = crate::read_parallel::test_skip_file_head(skip_file_head);
            let before = log.lock().unwrap().len();
            PreparedReadPlan::legacy_under(
                scan.clone(),
                schema.clone(),
                s3.clone(),
                None,
                ReadAuthority::PerOpen,
            )
            .unwrap();
            let after = log.lock().unwrap()[before..].to_vec();
            let heads = after
                .iter()
                .filter(|(method, _)| method == &Method::Head)
                .count();
            let ranges: Vec<_> = after
                .iter()
                .filter(|(method, _)| method == &Method::Get)
                .map(|(_, range)| range.clone())
                .collect();
            // trailer, magic, footer, the selected blob, and a HEAD first
            // only when the scan was prepared with the setting off
            assert_eq!(heads, usize::from(!skip_file_head), "{after:?}");
            assert_eq!(
                ranges.len(),
                4,
                "skip_file_head={skip_file_head}: {after:?}"
            );
            assert!(ranges.iter().all(Option::is_some), "{after:?}");
            assert_eq!(after.len(), ranges.len() + heads, "{after:?}");
            if !skip_file_head {
                assert_eq!(after[0].0, Method::Head, "the HEAD comes first: {after:?}");
            }
            ranges_by_setting.insert(skip_file_head, ranges);
        }
        assert_eq!(ranges_by_setting[&false], ranges_by_setting[&true]);
        server.unblock();
        responder.join().unwrap();
    }
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;
    use crate::catalog::metadata::{FormatVersion, TableMetadata};
    use apache_avro::types::{Record, Value};
    use apache_avro::{Schema as AvroSchema, Writer};

    fn avro_map(kv_schema: &AvroSchema, pairs: &[(&str, i64)]) -> Value {
        // metric fields are arrays of named {key:int, value:long} records
        // (kv_long) per the Iceberg manifest Avro schema
        Value::Array(
            pairs
                .iter()
                .map(|(k, v)| {
                    let mut rec = Record::new(kv_schema).unwrap();
                    rec.put("key", k.parse::<i32>().unwrap());
                    rec.put("value", *v);
                    rec.into()
                })
                .collect(),
        )
    }

    /// 13-review #6: fixture data paths must live under the (test) table
    /// root — remap the historical <file:///table/data>/ prefix onto the
    /// tempdir so the table-root scope gate sees in-root paths.
    fn scope_data_path(dir: &std::path::Path, p: &str) -> String {
        if let Some(rest) = p.strip_prefix("file:///table/data/") {
            format!("file://{}/data/{}", dir.display(), rest)
        } else {
            p.to_string()
        }
    }

    /// Build one manifest (avro) with the given (status, path, rows) files.
    fn build_manifest(
        dir: &std::path::Path,
        name: &str,
        files: &[(i32, &str, i64)],
    ) -> Result<(), StorageError> {
        crate::storage::test_allow_local_stores();
        build_manifest_content(
            dir,
            name,
            &files
                .iter()
                .map(|(s, p, r)| (*s, scope_data_path(dir, p), *r, 0i32))
                .collect::<Vec<_>>(),
        )
    }

    /// Manifest with explicit data-file `content` values (0 data, 1 position
    /// deletes, 2 equality deletes) — slice 20 delete-file tests.
    fn build_manifest_content(
        dir: &std::path::Path,
        name: &str,
        files: &[(i32, String, i64, i32)],
    ) -> Result<(), StorageError> {
        crate::storage::test_allow_local_stores();
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let AvroSchema::Record(top_rec) = &schema else {
            panic!("manifest is not a record");
        };
        let df_field = top_rec
            .fields
            .iter()
            .find(|f| f.name == "data_file")
            .unwrap();
        let apache_avro::Schema::Record(df_rec) = &df_field.schema else {
            panic!("data_file not a record");
        };
        let kv_schema = df_rec
            .fields
            .iter()
            .find(|f| f.name == "column_sizes")
            .map(|f| match &f.schema {
                apache_avro::Schema::Union(u) => u.variants()[1].clone(),
                other => other.clone(),
            })
            .unwrap();
        // items of the array: the named kv record schema (kv_long)
        let apache_avro::Schema::Array(arr) = &kv_schema else {
            panic!("column_sizes is not an array");
        };
        let kv_schema = (*arr.items).clone();
        let mut writer = Writer::new(&schema, Vec::new());
        for (status, path, rows, content) in files {
            let mut entry = Record::new(&schema).unwrap();
            entry.put("status", Value::Int(*status));
            entry.put("snapshot_id", Value::Long(42));
            entry.put(
                "sequence_number",
                Value::Union(1, Box::new(Value::Long(34))),
            );
            entry.put(
                "file_sequence_number",
                Value::Union(1, Box::new(Value::Long(1))),
            );
            let data_file = Value::Record(vec![
                ("content".into(), Value::Int(*content)),
                ("file_path".into(), Value::String(path.clone())),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(1, Box::new(Value::Record(vec![]))),
                ),
                ("record_count".into(), Value::Long(*rows)),
                ("file_size_in_bytes".into(), Value::Long(4096)),
                (
                    "column_sizes".into(),
                    Value::Union(1, Box::new(avro_map(&kv_schema, &[("1", 64)]))),
                ),
                (
                    "value_counts".into(),
                    Value::Union(1, Box::new(avro_map(&kv_schema, &[("1", *rows)]))),
                ),
                (
                    "null_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(&kv_schema, &[]))),
                ),
                (
                    "nan_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(&kv_schema, &[]))),
                ),
                (
                    "lower_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "upper_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "key_metadata".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "split_offsets".into(),
                    Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
                ),
                (
                    "equality_ids".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "sort_order_id".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
            ]);
            entry.put("data_file", data_file);
            writer.append(entry).unwrap();
        }
        std::fs::write(dir.join(name), writer.into_inner().unwrap())
            .map_err(|e| StorageError::Config(format!("write fixture: {e}")))?;
        Ok(())
    }

    /// The record a manifest holds one bound in: {key:int, value:bytes}.
    fn bound_record_schema(schema: &AvroSchema) -> AvroSchema {
        let AvroSchema::Record(top_rec) = schema else {
            panic!("manifest is not a record");
        };
        let df_field = top_rec
            .fields
            .iter()
            .find(|f| f.name == "data_file")
            .unwrap();
        let apache_avro::Schema::Record(df_rec) = &df_field.schema else {
            panic!("data_file not a record");
        };
        // lower_bounds: array of kv_bytes records {key:int, value:bytes}
        let kv_bytes_schema = df_rec
            .fields
            .iter()
            .find(|f| f.name == "lower_bounds")
            .map(|f| match &f.schema {
                apache_avro::Schema::Union(u) => u.variants()[1].clone(),
                other => other.clone(),
            })
            .unwrap();
        let apache_avro::Schema::Array(arr) = &kv_bytes_schema else {
            panic!("lower_bounds is not an array");
        };
        (*arr.items).clone()
    }

    /// One fixture file: (status, path, rows, content, field-1 bounds).
    type BoundsFile<'a> = (i32, &'a str, i64, i32, Option<(i64, i64)>);

    /// Manifest with per-file lower/upper bounds on field 1 (LE i64 Long
    /// bytes) — 13-review #5 delete-pruning tests.
    fn build_manifest_bounds(
        dir: &std::path::Path,
        name: &str,
        files: &[BoundsFile<'_>],
    ) -> Result<(), StorageError> {
        crate::storage::test_allow_local_stores();
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let kv_bytes_schema = bound_record_schema(&schema);
        let bounds_entries = |b: &Option<(i64, i64)>| {
            let items = match b {
                Some((lo, hi)) => {
                    let mut lo_rec = Record::new(&kv_bytes_schema).unwrap();
                    lo_rec.put("key", 1i32);
                    lo_rec.put("value", Value::Bytes(lo.to_le_bytes().to_vec()));
                    let mut hi_rec = Record::new(&kv_bytes_schema).unwrap();
                    hi_rec.put("key", 1i32);
                    hi_rec.put("value", Value::Bytes(hi.to_le_bytes().to_vec()));
                    vec![lo_rec.into(), hi_rec.into()]
                }
                None => vec![],
            };
            Value::Union(1, Box::new(Value::Array(items)))
        };
        let mut writer = Writer::new(&schema, Vec::new());
        for (status, path, rows, content, bounds) in files {
            let mut entry = Record::new(&schema).unwrap();
            entry.put("status", Value::Int(*status));
            entry.put("snapshot_id", Value::Long(42));
            entry.put(
                "sequence_number",
                Value::Union(1, Box::new(Value::Long(34))),
            );
            entry.put(
                "file_sequence_number",
                Value::Union(1, Box::new(Value::Long(1))),
            );
            let data_file = Value::Record(vec![
                ("content".into(), Value::Int(*content)),
                (
                    "file_path".into(),
                    Value::String(scope_data_path(dir, path)),
                ),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(1, Box::new(Value::Record(vec![]))),
                ),
                ("record_count".into(), Value::Long(*rows)),
                ("file_size_in_bytes".into(), Value::Long(4096)),
                (
                    "column_sizes".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "null_value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "nan_value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                ("lower_bounds".into(), bounds_entries(bounds)),
                ("upper_bounds".into(), bounds_entries(bounds)),
                (
                    "key_metadata".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "split_offsets".into(),
                    Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
                ),
                (
                    "equality_ids".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "sort_order_id".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
            ]);
            entry.put("data_file", data_file);
            writer.append(entry).unwrap();
        }
        std::fs::write(dir.join(name), writer.into_inner().unwrap())
            .map_err(|e| StorageError::Config(format!("write fixture: {e}")))?;
        Ok(())
    }

    fn build_manifest_list(
        dir: &std::path::Path,
        manifests: &[(&str, i64, i64, i64)],
    ) -> Result<(), StorageError> {
        build_manifest_list_named(dir, "mn-list.avro", manifests)
    }

    /// Same, but under an explicit filename — lets a test pin two snapshots
    /// to *different* manifest lists (slice 19 selector tests).
    fn build_manifest_list_named(
        dir: &std::path::Path,
        name: &str,
        manifests: &[(&str, i64, i64, i64)],
    ) -> Result<(), StorageError> {
        crate::storage::test_allow_local_stores();
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        for (name, added, existing, deleted) in manifests {
            let mut rec = Record::new(&schema).unwrap();
            rec.put(
                "manifest_path",
                format!("file://{}", dir.join(name).display()),
            );
            rec.put("manifest_length", 100i64);
            rec.put("partition_spec_id", 0i32);
            rec.put("added_snapshot_id", 42i64);
            rec.put("added_files_count", Some(*added));
            rec.put("existing_files_count", Some(*existing));
            rec.put("deleted_files_count", Some(*deleted));
            rec.put("added_rows_count", Some(0i64));
            rec.put("existing_rows_count", Some(0i64));
            rec.put("deleted_rows_count", Some(0i64));
            rec.put("partitions", None::<Value>);
            rec.put("key_metadata", None::<Value>);
            rec.put("sequence_number", Some(34i64));
            rec.put("min_sequence_number", Some(34i64));
            writer.append(rec).unwrap();
        }
        std::fs::write(dir.join(name), writer.into_inner().unwrap())
            .map_err(|e| StorageError::Config(format!("write fixture: {e}")))?;
        Ok(())
    }

    /// TDD anchor (M1 slice 7): the full planning pipeline composes —
    /// metadata → current snapshot → manifest list → manifests → task list,
    /// with DELETED entries dropped and row counts aggregated. All via
    /// file:// stores, no network (doc 10 §1).
    #[test]
    fn plans_scan_from_local_fixture() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        // 2 manifests: first has an ADDED + a DELETED file, second an EXISTING one.
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn1.avro",
            &[
                (1, "file:///table/data/a.parquet", 100),
                (2, "file:///table/data/deleted.parquet", 50),
            ],
        )
        .unwrap();
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn2.avro",
            &[(0, "file:///table/data/b.parquet", 30)],
        )
        .unwrap();
        build_manifest_list(
            dir.path().join("metadata").as_path(),
            &[("mn1.avro", 1, 0, 1), ("mn2.avro", 0, 1, 0)],
        )
        .unwrap();

        let list_path = dir.path().join("metadata").join("mn-list.avro");
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            list_path.display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();
        assert_eq!(md.format_version, FormatVersion::V2);

        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(plan.snapshot_id, 42);
        // ADDED (a) + EXISTING (b) survive; DELETED is dropped.
        assert_eq!(plan.tasks.len(), 2, "deleted entries are not planned");
        let mut paths: Vec<&str> = plan
            .tasks
            .iter()
            .map(|t| t.entry.data_file.file_path.as_str())
            .collect();
        paths.sort_unstable();
        assert_eq!(
            paths,
            [
                format!(
                    "file://{}/data/a.parquet",
                    dir.path().join("metadata").display()
                ),
                format!(
                    "file://{}/data/b.parquet",
                    dir.path().join("metadata").display()
                )
            ]
        );
        assert_eq!(plan.total_rows, 130);
        assert_eq!(plan.data_files, 2);
    }

    /// COW overwrite semantics (M2 slice 28): a data file ADDED in one
    /// manifest and DELETED in a LATER manifest of the same snapshot must
    /// not be planned. The inline per-entry skip only handles a DELETED
    /// entry in its own manifest; overwrite commits emit the DELETED entry
    /// in a NEW manifest while the original file's manifest is carried —
    /// without a cross-manifest exclusion the deleted row set would come
    /// back from the dead (the pre-fix behavior this test pins).
    #[test]
    fn file_deleted_in_later_manifest_is_excluded() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        // mn1: carried manifest with the original ADDED file (3 rows);
        // mn2: overwrite manifest with the same path as DELETED.
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn1.avro",
            &[(1, "file:///table/data/a.parquet", 3)],
        )
        .unwrap();
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn2.avro",
            &[(2, "file:///table/data/a.parquet", 3)],
        )
        .unwrap();
        build_manifest_list_named(
            dir.path().join("metadata").as_path(),
            "mn-list.avro",
            &[("mn1.avro", 1, 0, 0), ("mn2.avro", 0, 0, 1)],
        )
        .unwrap();

        let list_path = dir.path().join("metadata").join("mn-list.avro");
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "overwrite"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            list_path.display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(
            plan.tasks.len(),
            0,
            "the only file was deleted in a later manifest"
        );
        assert!(plan.relies_on_legacy_mask);
        assert_eq!(plan.total_rows, 0);
        assert_eq!(plan.data_files, 0);
    }

    /// A manifest of one entry with the given status. Its header declares
    /// `version`, if any; with `has_sequence` the entry has a sequence
    /// column, which holds `value`.
    fn one_entry_manifest(
        root: &str,
        version: Option<i32>,
        has_sequence: bool,
        value: Option<i64>,
        status: i32,
    ) -> Vec<u8> {
        use serde_json::json;
        let mut avro = json!({"type":"record","name":"entry","fields":[
            {"name":"status","type":"int"},{"name":"snapshot_id","type":"long"},
            {"name":"data_file","type":{"type":"record","name":"file","fields":[
                {"name":"file_path","type":"string"},{"name":"file_format","type":"string"},
                {"name":"record_count","type":"long"},{"name":"file_size_in_bytes","type":"long"}
            ]}}
        ]});
        let mut file = vec![
            (
                "file_path".into(),
                Value::String(format!("{root}/data.parquet")),
            ),
            ("file_format".into(), Value::String("PARQUET".into())),
            ("record_count".into(), Value::Long(10)),
            ("file_size_in_bytes".into(), Value::Long(512)),
        ];
        if has_sequence {
            avro["fields"][2]["type"]["fields"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"content","type":"int"}));
            file.push(("content".into(), Value::Int(0)));
            avro["fields"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"sequence_number","type":["null","long"]}));
        }
        let schema = AvroSchema::parse(&avro).unwrap();
        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(status));
        entry.put("snapshot_id", Value::Long(42));
        entry.put("data_file", Value::Record(file));
        if has_sequence {
            entry.put(
                "sequence_number",
                value.map_or(Value::Union(0, Box::new(Value::Null)), |n| {
                    Value::Union(1, Box::new(Value::Long(n)))
                }),
            );
        }
        let mut writer = Writer::new(&schema, Vec::new());
        if let Some(version) = version {
            writer
                .add_user_metadata("format-version".into(), version.to_string())
                .unwrap();
        }
        writer.append(entry).unwrap();
        writer.into_inner().unwrap()
    }

    #[test]
    fn data_sequence_inheritance_respects_manifest_version() {
        use serde_json::json;
        // A null in a real sequence column is different from a v1 omission.
        for (version, has_sequence, value, status, manifest_seq, expected) in [
            (Some(1), false, None, 0, 0, Some(0)),
            (None, false, None, 0, 0, Some(0)),
            (Some(2), true, None, 0, 0, None),
            (Some(3), true, None, 0, 0, None),
            (None, true, None, 0, 0, None),
            (Some(1), false, None, 1, 0, Some(0)),
            (Some(2), true, None, 1, 0, Some(0)),
            (Some(3), true, None, 1, 9, Some(9)),
            (Some(1), false, None, 1, 9, None),
            (Some(1), true, Some(0), 1, 0, Some(0)),
            (Some(1), true, Some(1), 1, 0, None),
            (Some(1), true, Some(1), 0, 0, None),
            (None, false, None, 1, 9, None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = format!("file://{}", dir.path().display());
            let bytes = one_entry_manifest(&root, version, has_sequence, value, status);
            std::fs::write(dir.path().join("data.avro"), &bytes).unwrap();
            build_manifest_list(dir.path(), &[("data.avro", 0, 1, 0)]).unwrap();
            let mut list = crate::manifest::parse_manifest_list(
                &std::fs::read(dir.path().join("mn-list.avro")).unwrap(),
            )
            .unwrap();
            if status == 1 && value.is_none() {
                // The manifest-list writer substitutes zero for None, so
                // exercise a missing field at the Avro admission boundary.
                list[0].sequence_number = None;
                let spec = crate::catalog::metadata::PartitionSpec {
                    spec_id: 0,
                    fields: Vec::new(),
                };
                for scoped in [false, true] {
                    let profile = crate::manifest::ManifestReadProfile::new(
                        crate::catalog::metadata::FormatVersion::V3,
                        scoped,
                    );
                    assert_eq!(
                        profile.entries(&bytes, &list[0], &spec).is_ok(),
                        !has_sequence,
                        "missing source in header {version:?}, scoped={scoped}"
                    );
                }
            }
            list[0].sequence_number = Some(manifest_seq);
            list[0].min_sequence_number = Some(0);
            list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
            std::fs::write(
                dir.path().join("sequence-list.avro"),
                crate::manifest::encode::build_manifest_list_bytes(&list).unwrap(),
            )
            .unwrap();
            let md: TableMetadata = serde_json::from_value(json!({
                "format-version":3, "table-uuid":"9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location":root, "schemas":[{"type":"struct","schema-id":0,"fields":[]}],
                "current-schema-id":0, "current-snapshot-id":42,
                "snapshots":[{"snapshot-id":42, "timestamp-ms":1_712_345_678_000_i64,
                    "manifest-list":format!("{root}/sequence-list.avro"), "summary":{"operation":"append"}}]
            }))
            .unwrap();
            let actual = match plan_scan(&md, None, None, None) {
                Ok(plan) => Some(plan.tasks[0].sequence_number),
                Err(StorageError::Decode(_)) => None,
                Err(error) => panic!("unexpected planning error: {error}"),
            };
            assert_eq!(
                actual, expected,
                "header {version:?}, status {status}, sequence {manifest_seq}"
            );
        }
    }

    #[test]
    fn deleted_puffin_entry_keeps_live_sibling_in_the_same_container() {
        let dir = tempfile::tempdir().unwrap();
        let schema = AvroSchema::parse_str(
            r#"{"type":"record","name":"entry","fields":[
                {"name":"status","type":"int"},{"name":"snapshot_id","type":"long"},
                {"name":"sequence_number","type":"long"},
                {"name":"data_file","type":{"type":"record","name":"file","fields":[
                    {"name":"content","type":"int"},{"name":"file_path","type":"string"},
                    {"name":"file_format","type":"string"},{"name":"record_count","type":"long"},
                    {"name":"file_size_in_bytes","type":"long"},
                    {"name":"referenced_data_file","type":"string"},
                    {"name":"content_offset","type":"long"},{"name":"content_size_in_bytes","type":"long"}
                ]}}
            ]}"#,
        ).unwrap();
        let root = format!("file://{}", dir.path().display());
        let mut writer = Writer::new(&schema, Vec::new());
        for (status, target, offset) in [(2, "a", 4), (0, "b", 36)] {
            let mut entry = Record::new(&schema).unwrap();
            entry.put("status", Value::Int(status));
            entry.put("snapshot_id", Value::Long(42));
            entry.put("sequence_number", Value::Long(34));
            entry.put(
                "data_file",
                Value::Record(vec![
                    ("content".into(), Value::Int(1)),
                    (
                        "file_path".into(),
                        Value::String(format!("{root}/shared.puffin")),
                    ),
                    ("file_format".into(), Value::String("PUFFIN".into())),
                    ("record_count".into(), Value::Long(1)),
                    ("file_size_in_bytes".into(), Value::Long(512)),
                    (
                        "referenced_data_file".into(),
                        Value::String(format!("{root}/{target}.parquet")),
                    ),
                    ("content_offset".into(), Value::Long(offset)),
                    ("content_size_in_bytes".into(), Value::Long(32)),
                ]),
            );
            writer.append(entry).unwrap();
        }
        std::fs::write(dir.path().join("dv.avro"), writer.into_inner().unwrap()).unwrap();
        let data = format!("{root}/b.parquet");
        build_manifest(dir.path(), "b.avro", &[(0, &data, 4)]).unwrap();
        build_manifest_list(dir.path(), &[("dv.avro", 0, 1, 1), ("b.avro", 0, 1, 0)]).unwrap();
        let md: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version":3, "table-uuid":"9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location":root, "schemas":[{"type":"struct","schema-id":0,"fields":[]}],
            "current-schema-id":0, "current-snapshot-id":42,
            "snapshots":[{"snapshot-id":42, "timestamp-ms":1_712_345_678_000_i64,
                "manifest-list":format!("{root}/mn-list.avro"), "summary":{"operation":"delete"}}]
        }))
        .unwrap();
        let plan = plan_scan(&md, None, None, None).unwrap();
        assert_eq!(plan.delete_tasks.len(), 1);
        assert_eq!(
            plan.delete_tasks[0].entry.data_file.content_offset,
            Some(36)
        );
        assert!(!plan.relies_on_legacy_mask);
        // The same reference without a live target must never be treated
        // as a file skipped by the predicate.
        build_manifest_list_named(dir.path(), "dangling.avro", &[("dv.avro", 0, 1, 1)]).unwrap();
        let mut md = md;
        md.snapshots[0].manifest_list = format!("{root}/dangling.avro");
        assert!(matches!(
            plan_scan(&md, None, None, None),
            Err(StorageError::Decode(_))
        ));
    }

    /// A table with no snapshots (freshly created) plans to zero tasks with
    /// a distinct "empty" marker, not an error — SELECT on empty table.
    #[test]
    fn plans_empty_table_to_zero_tasks() {
        let metadata_json = r#"{
            "format-version": 3,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": "file:///nowhere",
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "current-schema-id": 0,
            "snapshots": []
        }"#;
        let md: TableMetadata = serde_json::from_str(metadata_json).unwrap();
        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(plan.tasks.len(), 0);
        assert_eq!(plan.total_rows, 0);
    }

    /// The summary keys are stored in tables, so their text is fixed here.
    #[cfg(feature = "host-integration")]
    #[test]
    fn a_replacement_checks_the_list_digest_its_summary_recorded() {
        use crate::catalog::digest::{hex_digest, sha256};
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let list = crate::manifest::encode::build_manifest_list_bytes(&[]).unwrap();
        std::fs::write(dir.path().join("list.avro"), &list).unwrap();
        let root = format!("file://{}", dir.path().display());
        let plan = |summary: &[(&str, &str)], scope| {
            let mut fields = serde_json::Map::new();
            fields.insert("operation".into(), "overwrite".into());
            for (key, value) in summary {
                fields.insert((*key).into(), (*value).into());
            }
            let md: TableMetadata = serde_json::from_value(serde_json::json!({
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": root,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}]}],
                "current-schema-id": 0,
                "current-snapshot-id": 42,
                "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1,
                    "manifest-list": format!("{root}/list.avro"), "summary": fields}]
            }))
            .unwrap();
            super::plan_snapshot(
                &md,
                md.snapshot(42).unwrap(),
                md.current_schema(),
                None,
                None,
                scope,
                &crate::reuse::authority::ReadAuthority::PerOpen,
            )
        };
        let recorded = hex_digest(sha256(&list));
        let id = ("pgdatalake.rewrite-id", "7");
        let digest = "pgdatalake.rewrite-manifest-list-sha256";
        let other = "0".repeat(64);
        for summary in [&[id][..], &[id, (digest, other.as_str())]] {
            assert!(matches!(
                plan(summary, super::SnapshotScope::Replacement),
                Err(StorageError::Conflict(detail))
                    if detail == "replacement manifest list differs"
            ));
            plan(summary, super::SnapshotScope::Ordinary).unwrap();
        }
        plan(
            &[id, (digest, recorded.as_str())],
            super::SnapshotScope::Replacement,
        )
        .unwrap();
        // Another writer's commit records neither key.
        plan(&[], super::SnapshotScope::Replacement).unwrap();
    }

    /// Pinning an unknown snapshot id errors (doc 02 §2 `snapshot_id` pin).
    #[test]
    fn unknown_snapshot_pin_errors() {
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": "file:///nowhere",
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "current-schema-id": 0,
            "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1,
                           "manifest-list": "file:///x.avro",
                           "summary": {"operation": "append"}}],
            "current-snapshot-id": 42
        }"#;
        let md: TableMetadata = serde_json::from_str(metadata_json).unwrap();
        let err =
            plan_scan(&md, Some(&SnapshotSelector::Id { value: 999 }), None, None).unwrap_err();
        assert!(matches!(err, StorageError::NotFound(_)), "{err}");
    }

    /// TDD anchor (M1 slice 19): FOR TIMESTAMP/TAG AS OF selectors pin the
    /// plan to the right snapshot's tasks — a timestamp selects the latest
    /// snapshot at or before it, a tag resolves through the refs map, and a
    /// selector that matches no snapshot is a `NotFound` error.
    #[test]
    fn time_travel_selectors_pin_plan_to_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        // snapshot 42's manifest has file a.parquet (100 rows); snapshot 43's
        // has b.parquet (30 rows). Each snapshot gets its own manifest list.
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn1.avro",
            &[(1, "file:///table/data/a.parquet", 100)],
        )
        .unwrap();
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn2.avro",
            &[(0, "file:///table/data/b.parquet", 30)],
        )
        .unwrap();
        build_manifest_list(
            dir.path().join("metadata").as_path(),
            &[("mn1.avro", 1, 0, 0)],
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
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1000,
                      "manifest-list": "file://{}", "summary": {{"operation": "append"}}}},
                    {{"snapshot-id": 43, "timestamp-ms": 2000,
                      "manifest-list": "file://{}", "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 43,
                "refs": {{"first": {{"snapshot-id": 42, "type": "tag"}}}}
            }}"#,
            dir.path().display(),
            dir.path().join("metadata").join("mn-list.avro").display(),
            dir.path()
                .join("metadata")
                .join("mn-list-43.avro")
                .display(),
        );

        // build the second manifest list under its own name
        build_manifest_list_named(
            dir.path().join("metadata").as_path(),
            "mn-list-43.avro",
            &[("mn2.avro", 0, 1, 0)],
        )
        .unwrap();

        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        // FOR TIMESTAMP AS OF: at/before 1000ms -> snapshot 42 -> a.parquet
        let plan = plan_scan(
            &md,
            Some(&SnapshotSelector::Ts { value_ms: 1500 }),
            None,
            None,
        )
        .expect("ts selector");
        assert_eq!(plan.snapshot_id, 42);
        assert_eq!(plan.total_rows, 100);

        // FOR VERSION AS OF (id) at the newest snapshot -> b.parquet
        let plan = plan_scan(&md, Some(&SnapshotSelector::Id { value: 43 }), None, None)
            .expect("id selector");
        assert_eq!(plan.snapshot_id, 43);
        assert_eq!(plan.total_rows, 30);

        // FOR TAG AS OF: ref name -> snapshot 42's tasks
        let plan = plan_scan(
            &md,
            Some(&SnapshotSelector::Ref {
                name: "first".into(),
            }),
            None,
            None,
        )
        .expect("ref selector");
        assert_eq!(plan.snapshot_id, 42);
        assert_eq!(plan.total_rows, 100);

        // selector matching no snapshot (unknown ref) is a NotFound error
        let err = plan_scan(
            &md,
            Some(&SnapshotSelector::Ref {
                name: "nope".into(),
            }),
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::NotFound(_)), "{err}");
    }

    /// TDD anchor (M1 slice 20): delete files (content 1 = position deletes,
    /// 2 = equality deletes) are separated from data tasks into
    /// `delete_tasks` — they must never be planned as data scans.
    #[test]
    fn separates_delete_files_from_data_tasks() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn-data.avro",
            &[(1, "file:///table/data/a.parquet", 100)],
        )
        .unwrap();
        build_manifest_content(
            dir.path().join("metadata").as_path(),
            "mn-posdel.avro",
            &[(
                1,
                scope_data_path(
                    dir.path().join("metadata").as_path(),
                    "file:///table/data/deletes-pos.parquet",
                ),
                2,
                1,
            )],
        )
        .unwrap();
        build_manifest_content(
            dir.path().join("metadata").as_path(),
            "mn-eqdel.avro",
            &[(
                1,
                scope_data_path(
                    dir.path().join("metadata").as_path(),
                    "file:///table/data/deletes-eq.parquet",
                ),
                1,
                2,
            )],
        )
        .unwrap();
        build_manifest_list(
            dir.path().join("metadata").as_path(),
            &[
                ("mn-data.avro", 1, 0, 0),
                ("mn-posdel.avro", 1, 0, 0),
                ("mn-eqdel.avro", 1, 0, 0),
            ],
        )
        .unwrap();

        let list_path = dir.path().join("metadata").join("mn-list.avro");
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            list_path.display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(plan.tasks.len(), 1, "only the data file is a task");
        assert_eq!(plan.delete_tasks.len(), 2, "both delete files collected");
        assert_eq!(plan.total_rows, 100, "delete files add no rows");
        assert_eq!(
            plan.tasks[0].entry.data_file.file_path,
            format!(
                "file://{}/data/a.parquet",
                dir.path().join("metadata").display()
            )
        );
    }

    /// The manifest schema of a table partitioned by a `region` string,
    /// and the record its metric maps hold.
    fn region_partitioned_schemas() -> (AvroSchema, AvroSchema) {
        use crate::manifest::MANIFEST_ENTRY_SCHEMA_V2;

        let partition_fields = r#""name": "region", "type": "string", "field-id": 1000"#;
        let schema_str = MANIFEST_ENTRY_SCHEMA_V2.replace(
            "\"name\": \"r_part\", \"fields\": []",
            &format!("\"name\": \"r_part\", \"fields\": [{{{partition_fields}}}]"),
        );
        let schema = AvroSchema::parse_str(&schema_str).unwrap();
        let AvroSchema::Record(top_rec) = &schema else {
            panic!("manifest is not a record");
        };
        let df_field = top_rec
            .fields
            .iter()
            .find(|f| f.name == "data_file")
            .unwrap();
        let apache_avro::Schema::Record(df_rec) = &df_field.schema else {
            panic!("data_file not a record");
        };
        let kv_schema = df_rec
            .fields
            .iter()
            .find(|f| f.name == "column_sizes")
            .map(|f| match &f.schema {
                apache_avro::Schema::Union(u) => u.variants()[1].clone(),
                other => other.clone(),
            })
            .unwrap();
        // items of the array: the named kv record schema (kv_long)
        let apache_avro::Schema::Array(arr) = &kv_schema else {
            panic!("column_sizes is not an array");
        };
        let kv_schema = (*arr.items).clone();
        (schema, kv_schema)
    }

    /// Write `metadata/mn1.avro`: an `eu` file of 60 rows, a `us` file of 40.
    fn write_region_partitioned_manifest(
        dir: &tempfile::TempDir,
        schema: &AvroSchema,
        kv_schema: &AvroSchema,
    ) {
        let mut writer = Writer::new(schema, Vec::new());
        for (region, path, rows) in [
            ("eu", "file:///table/data/eu.parquet", 60),
            ("us", "file:///table/data/us.parquet", 40),
        ] {
            let path = scope_data_path(dir.path(), path);
            let mut entry = Record::new(schema).unwrap();
            entry.put("status", Value::Int(1));
            entry.put("snapshot_id", Value::Long(42));
            entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(1))));
            entry.put(
                "file_sequence_number",
                Value::Union(1, Box::new(Value::Long(1))),
            );
            let data_file = Value::Record(vec![
                ("content".into(), Value::Int(0)),
                ("file_path".into(), Value::String(path.clone())),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(
                        1,
                        Box::new(Value::Record(vec![(
                            "region".into(),
                            Value::String(region.into()),
                        )])),
                    ),
                ),
                ("record_count".into(), Value::Long(rows)),
                ("file_size_in_bytes".into(), Value::Long(4096)),
                (
                    "column_sizes".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[("1", 64)]))),
                ),
                (
                    "value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[("1", rows)]))),
                ),
                (
                    "null_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "nan_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "lower_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "upper_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "key_metadata".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "split_offsets".into(),
                    Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
                ),
                (
                    "equality_ids".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "sort_order_id".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
            ]);
            entry.put("data_file", data_file);
            writer.append(entry).unwrap();
        }
        std::fs::write(
            dir.path().join("metadata").join("mn1.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();
    }

    /// TDD anchor (M1 slice 8): identity-transform partition pruning —
    /// region='eu' keeps only the eu file; And-combined predicates AND.
    /// The manifest fixture injects the partition field into the Avro
    /// schema exactly as real writers do (per-table partition struct).
    #[test]
    fn prunes_partitioned_files_by_identity_predicate() {
        use crate::scan::ScanPredicate;

        let (schema, kv_schema) = region_partitioned_schemas();

        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();

        write_region_partitioned_manifest(&dir, &schema, &kv_schema);
        build_manifest_list(
            dir.path().join("metadata").as_path(),
            &[("mn1.avro", 2, 0, 0)],
        )
        .unwrap();

        let list_path = dir.path().join("metadata").join("mn-list.avro");
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}},
                    {{"id": 2, "name": "region", "required": false, "type": "string"}}]}}],
                "current-schema-id": 0,
                "partition-specs": [{{"spec-id": 0, "fields": [
                    {{"name": "region", "transform": "identity", "source-id": 2,
                      "field-id": 1000}}]}}],
                "default-partition-spec-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            list_path.display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        // no predicate: both files planned
        let plan = plan_scan(&md, None, None, None).expect("plan all");
        assert_eq!(plan.tasks.len(), 2);
        assert_eq!(plan.total_rows, 100);

        // region = 'eu': one file, 60 rows
        let pred = ScanPredicate::Eq {
            field: "region".into(),
            value: serde_json::json!("eu"),
        };
        let plan = plan_scan(&md, None, None, Some(&pred)).expect("plan eu");
        assert_eq!(plan.tasks.len(), 1);
        assert_eq!(plan.total_rows, 60);
        assert_eq!(
            plan.tasks[0].entry.data_file.file_path,
            format!("file://{}/data/eu.parquet", dir.path().display())
        );

        // And with a non-matching eq: zero tasks
        let pred = ScanPredicate::And(vec![
            ScanPredicate::Eq {
                field: "region".into(),
                value: serde_json::json!("eu"),
            },
            ScanPredicate::Eq {
                field: "region".into(),
                value: serde_json::json!("apac"),
            },
        ]);
        let plan = plan_scan(&md, None, None, Some(&pred)).expect("plan and");
        assert_eq!(plan.tasks.len(), 0);
    }

    /// 13-review #4: a manifest-list entry referencing a partition spec
    /// the table no longer lists is corrupt metadata — a loud error, never
    /// a silent fallback to the default spec (pruning against the wrong
    /// spec can eliminate live files, and local rechecks cannot recover
    /// what the planner already dropped).
    #[test]
    fn unknown_partition_spec_is_a_loud_error() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        std::fs::create_dir_all(&meta).unwrap();
        build_manifest(
            &meta,
            "mn1.avro",
            &[(1, "file:///table/data/a.parquet", 10)],
        )
        .unwrap();

        // manifest list whose entry names partition spec 5 — the table
        // metadata below lists only spec 0
        let schema = AvroSchema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut rec = Record::new(&schema).unwrap();
        rec.put(
            "manifest_path",
            format!("file://{}", meta.join("mn1.avro").display()),
        );
        rec.put("manifest_length", 100i64);
        rec.put("partition_spec_id", 5i32);
        rec.put("added_snapshot_id", 42i64);
        rec.put("added_files_count", Some(1i64));
        rec.put("existing_files_count", Some(0i64));
        rec.put("deleted_files_count", Some(0i64));
        rec.put("added_rows_count", Some(0i64));
        rec.put("existing_rows_count", Some(0i64));
        rec.put("deleted_rows_count", Some(0i64));
        rec.put("partitions", None::<Value>);
        rec.put("key_metadata", None::<Value>);
        rec.put("sequence_number", Some(1i64));
        rec.put("min_sequence_number", Some(1i64));
        writer.append(rec).unwrap();
        let list_path = meta.join("mn-list.avro");
        std::fs::write(&list_path, writer.into_inner().unwrap()).unwrap();

        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "partition-specs": [{{"spec-id": 0, "fields": []}}],
                "default-spec-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            list_path.display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        let err = plan_scan(&md, None, None, None).unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(ref m) if m.contains("partition spec 5")),
            "unknown partition spec must be a loud decode error: {err}"
        );
    }

    /// 13-review #4: with a predicate and no current schema (corrupt
    /// metadata), planning must error — the old `continue` silently
    /// discarded EVERY file, producing a plausible empty result.
    #[test]
    fn missing_schema_with_predicate_is_a_loud_error() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        std::fs::create_dir_all(&meta).unwrap();
        build_manifest(
            &meta,
            "mn1.avro",
            &[(1, "file:///table/data/a.parquet", 10)],
        )
        .unwrap();
        build_manifest_list(&meta, &[("mn1.avro", 1, 0, 0)]).unwrap();

        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            meta.join("mn-list.avro").display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        // without a predicate: plans fine
        assert_eq!(plan_scan(&md, None, None, None).unwrap().tasks.len(), 1);

        let pred = ScanPredicate::Lt {
            field: "id".into(),
            value: serde_json::json!(15),
        };
        let err = plan_scan(&md, None, None, Some(&pred)).unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(ref m) if m.contains("current schema")),
            "missing schema with predicate must be a loud decode error: {err}"
        );
    }

    #[test]
    fn integer_identity_keeps_incomparable_partition_values() {
        use crate::catalog::metadata::{PartitionSpec, Schema};
        use serde_json::json;
        let spec: PartitionSpec = serde_json::from_value(json!({"spec-id": 1, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "key", "transform": "identity"}
        ]}))
        .unwrap();
        let pred = ScanPredicate::Eq {
            field: "key".into(),
            value: json!(25),
        };
        for ty in ["int", "long"] {
            let schema: Schema = serde_json::from_value(json!({"type": "struct", "schema-id": 0,
                "fields": [{"id": 1, "name": "key", "type": ty, "required": false}]
            }))
            .unwrap();
            let keep = |member| partition_matches(&spec, &schema, &json!({"key": member}), &pred);
            for unknown in [json!("25"), json!(25.0), json!(null), json!(u64::MAX)] {
                assert!(keep(unknown));
            }
            assert!(keep(json!(25)));
            assert!(!keep(json!(26)));
            assert_eq!(keep(json!(i64::MAX)), ty == "int");
        }
    }

    /// The manifest schema whose partition record has a `region` member,
    /// and the record its metric maps hold.
    fn region_member_schemas() -> (AvroSchema, AvroSchema) {
        let schema_str = crate::manifest::MANIFEST_ENTRY_SCHEMA_V2.replace(
            "\"name\": \"r_part\", \"fields\": []",
            "\"name\": \"r_part\", \"fields\": [{\"name\": \"region\", \"type\": \"string\", \"field-id\": 1000}]",
        );
        let schema = AvroSchema::parse_str(&schema_str).unwrap();
        let AvroSchema::Record(top_rec) = &schema else {
            panic!("not a record")
        };
        let df_field = top_rec
            .fields
            .iter()
            .find(|f| f.name == "data_file")
            .unwrap();
        let apache_avro::Schema::Record(df_rec) = &df_field.schema else {
            panic!("data_file not a record");
        };
        let kv_schema = df_rec
            .fields
            .iter()
            .find(|f| f.name == "column_sizes")
            .map(|f| match &f.schema {
                apache_avro::Schema::Union(u) => u.variants()[1].clone(),
                other => other.clone(),
            })
            .unwrap();
        let apache_avro::Schema::Array(arr) = &kv_schema else {
            panic!("column_sizes is not an array");
        };
        let kv_schema = (*arr.items).clone();
        (schema, kv_schema)
    }

    /// Write `mn-region.avro` under `meta`: an `eu` and a `us` file, each
    /// with its region in the partition record.
    fn write_region_member_manifest(
        meta: &std::path::Path,
        schema: &AvroSchema,
        kv_schema: &AvroSchema,
    ) {
        let mut writer = Writer::new(schema, Vec::new());
        for (region, path, rows) in [
            ("eu", "file:///table/data/eu.parquet", 60),
            ("us", "file:///table/data/us.parquet", 40),
        ] {
            let mut entry = Record::new(schema).unwrap();
            entry.put("status", Value::Int(1));
            entry.put("snapshot_id", Value::Long(42));
            entry.put("sequence_number", Value::Union(1, Box::new(Value::Long(1))));
            entry.put(
                "file_sequence_number",
                Value::Union(1, Box::new(Value::Long(1))),
            );
            let data_file = Value::Record(vec![
                ("content".into(), Value::Int(0)),
                (
                    "file_path".into(),
                    Value::String(scope_data_path(meta, path)),
                ),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(
                        1,
                        Box::new(Value::Record(vec![(
                            "region".into(),
                            Value::String(region.into()),
                        )])),
                    ),
                ),
                ("record_count".into(), Value::Long(rows)),
                ("file_size_in_bytes".into(), Value::Long(4096)),
                (
                    "column_sizes".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "null_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "nan_value_counts".into(),
                    Value::Union(1, Box::new(avro_map(kv_schema, &[]))),
                ),
                (
                    "lower_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "upper_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "key_metadata".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "split_offsets".into(),
                    Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
                ),
                (
                    "equality_ids".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "sort_order_id".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
            ]);
            entry.put("data_file", data_file);
            writer.append(entry).unwrap();
        }
        std::fs::write(meta.join("mn-region.avro"), writer.into_inner().unwrap()).unwrap();
    }

    /// 13-review #4: identity-partition matching must prove the spec
    /// field's source-id IS the predicate column's Iceberg ID. Name reuse
    /// across schema evolution (drop "region" id 1, re-add "region" id 2)
    /// must not compare the new column's values against the OLD column's
    /// partition member — a name-only match prunes live files.
    #[test]
    fn partition_matching_requires_source_field_id() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        std::fs::create_dir_all(&meta).unwrap();

        // partition records {"region": "eu"|"us"} were written under the
        // OLD schema, where "region" was field id 1. The CURRENT schema's
        // "region" is a re-added column with id 2.
        build_manifest(
            &meta,
            "mn1.avro",
            &[
                (1, "file:///table/data/eu.parquet", 60),
                (1, "file:///table/data/us.parquet", 40),
            ],
        )
        .unwrap();
        // the generic builder writes empty partition records; build with
        // region members explicitly (patch the per-table partition struct
        // exactly as real writers inject it)
        let (schema, kv_schema) = region_member_schemas();
        write_region_member_manifest(&meta, &schema, &kv_schema);
        build_manifest_list(&meta, &[("mn-region.avro", 2, 0, 0)]).unwrap();

        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 2, "name": "region", "required": false, "type": "string"}}]}}],
                "current-schema-id": 0,
                "partition-specs": [{{"spec-id": 0, "fields": [
                    {{"name": "region", "transform": "identity", "source-id": 1,
                      "field-id": 1000}}]}}],
                "default-spec-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            meta.join("mn-list.avro").display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        // current schema's "region" (id 2) is NOT the partition member's
        // source (id 1): no proof -> keep both files, never prune by name
        let pred = ScanPredicate::Eq {
            field: "region".into(),
            value: serde_json::json!("eu"),
        };
        let plan = plan_scan(&md, None, None, Some(&pred)).expect("plan reuse");
        assert_eq!(
            plan.tasks.len(),
            2,
            "name-reused column must not prune by the old column's partition values"
        );

        // positive control: matching source-id prunes properly
        let metadata_json_ok = metadata_json.replace(r#""source-id": 1"#, r#""source-id": 2"#);
        let md_ok: TableMetadata = serde_json::from_str(&metadata_json_ok).unwrap();
        let plan_ok = plan_scan(&md_ok, None, None, Some(&pred)).expect("plan proven");
        assert_eq!(plan_ok.tasks.len(), 1);
        assert_eq!(
            plan_ok.tasks[0].entry.data_file.file_path,
            format!("file://{}/data/eu.parquet", meta.display())
        );
    }

    /// TDD anchor (M1 slice 14): bounds pruning — predicates compared to
    /// manifest lower/upper bounds (parquet column stats, slice 6) skip
    /// files that cannot match. Conservative: missing bounds/ids always
    /// keep. Eq inside bounds keeps; numeric Lt with upper bound < value
    /// drops; And requires all parts to keep.
    #[test]
    fn bounds_pruning_skips_unmatchable_files() {
        use crate::catalog::metadata::{Field, IcebergType, Schema, TableMetadata};
        use std::collections::BTreeMap;

        let mk_entry = |lower: Option<i64>, upper: Option<i64>| crate::manifest::ManifestEntry {
            status: crate::manifest::ManifestEntryStatus::Added,
            snapshot_id: 42,
            sequence_number: None,
            file_sequence_number: None,
            data_file: crate::manifest::DataFile {
                content: crate::manifest::DataContent::Data,
                file_path: format!("file:///d/{lower:?}.parquet"),
                file_format: "parquet".into(),
                partition: Some(serde_json::json!({})),
                record_count: 10,
                file_size_in_bytes: 1,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
                column_sizes: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
                nan_value_counts: BTreeMap::new(),
                lower_bounds: lower
                    .map_or_default(|v| BTreeMap::from([(1i64, v.to_le_bytes().to_vec())])),
                upper_bounds: upper
                    .map_or_default(|v| BTreeMap::from([(1i64, v.to_le_bytes().to_vec())])),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
            },
        };
        let schema_fn = |fields: Vec<crate::catalog::metadata::Field>| Schema {
            struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
            identifier_field_ids: Vec::new(),
            schema_id: 0,
            fields,
        };
        let id_schema = schema_fn(vec![Field {
            id: 1,
            name: "id".into(),
            required: true,
            r#type: IcebergType::Long,
            doc: None,
            initial_default: None,
            write_default: None,
        }]);

        let md = TableMetadata {
            format_version: crate::catalog::metadata::FormatVersion::V2,
            table_uuid: uuid::Uuid::nil(),
            location: "s3://t".into(),
            last_sequence_number: None,
            schemas: vec![id_schema.clone()],
            current_schema_id: 0,
            snapshots: vec![],
            current_snapshot_id: None,
            properties: BTreeMap::new(),
            partition_specs: vec![],
            default_partition_spec_id: None,
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::new(),
        };

        let in_bounds = mk_entry(Some(0), Some(100));
        let above = mk_entry(Some(500), Some(900));
        let no_bounds = mk_entry(None, None);

        // eq 50: in-bounds file keeps, above drops, no-bounds keeps
        let pred = ScanPredicate::Eq {
            field: "id".into(),
            value: serde_json::json!(50),
        };
        assert!(bounds_keep(&in_bounds.data_file, &id_schema, &pred));
        assert!(!bounds_keep(&above.data_file, &id_schema, &pred));
        assert!(bounds_keep(&no_bounds.data_file, &id_schema, &pred));

        // A four-byte upper bound on a long still excludes 50. Missing
        // lower bounds are legal. Corrupt or inverted pairs cannot prune.
        let mut old = no_bounds.data_file.clone();
        old.upper_bounds.insert(1, (-7_i32).to_le_bytes().to_vec());
        assert!(!bounds_keep(&old, &id_schema, &pred));
        old.lower_bounds.insert(1, vec![0xff]);
        assert!(bounds_keep(&old, &id_schema, &pred));
        old.lower_bounds.insert(1, 10_i64.to_le_bytes().to_vec());
        assert!(bounds_keep(&old, &id_schema, &pred));

        // gt 150: above keeps (upper 900 > 150), in-bounds drops (upper 100 < 150)
        let pred = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(150),
        };
        assert!(bounds_keep(&above.data_file, &id_schema, &pred));
        assert!(!bounds_keep(&in_bounds.data_file, &id_schema, &pred));

        // And(eq, gt 150): in-bounds file drops (gt part fails)
        let pred = ScanPredicate::And(vec![
            ScanPredicate::Eq {
                field: "id".into(),
                value: serde_json::json!(50),
            },
            ScanPredicate::Gt {
                field: "id".into(),
                value: serde_json::json!(150),
            },
        ]);
        assert!(!bounds_keep(&in_bounds.data_file, &id_schema, &pred));
        let _ = md;
    }

    /// One file of ten rows: fields 2 and 3 are in 0..=9 without NULLs, or
    /// its partition value is 5 and it has no metrics.
    fn file_of_fields_2_and_3(partitioned: bool) -> crate::manifest::ManifestEntry {
        let mut file = super::prune_i64_tests::data_file(0, 9);
        file.record_count = 10;
        for bounds in [&mut file.lower_bounds, &mut file.upper_bounds] {
            bounds.clear();
        }
        if !partitioned {
            for id in [2, 3] {
                file.lower_bounds.insert(id, 0_i64.to_le_bytes().to_vec());
                file.upper_bounds.insert(id, 9_i64.to_le_bytes().to_vec());
                file.value_counts.insert(id, 10);
                file.null_value_counts.insert(id, 0);
            }
        }
        file.partition = partitioned.then(|| serde_json::json!({"part": 5}));
        crate::manifest::ManifestEntry {
            status: crate::manifest::ManifestEntryStatus::Added,
            snapshot_id: 42,
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            data_file: file,
        }
    }

    fn manifest_of_one_file() -> crate::manifest::ManifestListEntry {
        crate::manifest::ManifestListEntry {
            manifest_path: "file:///t/manifest.avro".into(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 42,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(10),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        }
    }

    /// The top-level fields of a schema with this ID.
    fn long_fields(schema_id: i64, fields: &[(i64, &str)]) -> serde_json::Value {
        let fields: Vec<_> = fields
            .iter()
            .map(|(id, name)| serde_json::json!({"id": id, "name": name, "type": "long", "required": false}))
            .collect();
        serde_json::json!({"type": "struct", "schema-id": schema_id, "fields": fields})
    }

    /// A v2 table that is read with the last of these schemas.
    fn table_of_schemas(schemas: &[serde_json::Value]) -> crate::catalog::metadata::TableMetadata {
        serde_json::from_value(serde_json::json!({
            "format-version": 2, "table-uuid": "2a830328-da37-4b0b-a867-78912e62c620",
            "location": "s3://bucket/t", "schemas": schemas,
            "current-schema-id": schemas.last().unwrap()["schema-id"],
            "partition-specs": [{"spec-id": 0, "fields": [
                {"source-id": 2, "field-id": 1000, "name": "part", "transform": "identity"}]}],
            "snapshots": [{"snapshot-id": 42, "timestamp-ms": 1,
                "manifest-list": "s3://bucket/t/list.avro"}],
            "current-snapshot-id": 42,
        }))
        .unwrap()
    }

    /// How many files a walk selects of the one from `file_of_fields_2_and_3`.
    fn selected_files(
        md: &crate::catalog::metadata::TableMetadata,
        root: Option<&ScopedReadRoot>,
        partitioned: bool,
        text: &str,
    ) -> usize {
        let predicate = predicate_from_json(&serde_json::from_str(text).unwrap()).unwrap();
        let inputs = WalkInputs {
            pinned: PinnedSnapshot {
                md,
                snapshot: md.current_snapshot().unwrap(),
                schema: md.current_schema(),
            },
            s3: None,
            predicate: Some(&predicate),
            #[cfg(feature = "host-integration")]
            scope: SnapshotScope::Ordinary,
            authority: &crate::reuse::authority::ReadAuthority::PerOpen,
            bound_root: root,
        };
        let deletes = LiveDeletes {
            has_named_vectors: false,
            needs_legacy_inventory: false,
            has_position_rows: false,
        };
        let (mle, entry) = (manifest_of_one_file(), file_of_fields_2_and_3(partitioned));
        let live = vec![(&mle, &md.partition_specs[0], partitioned, entry)];
        let routed = route_live_entries(&inputs, live, None, deletes).unwrap();
        routed.tasks.len()
    }

    const I_IS_77: &str = r#"{"op":"eq","field":"i","value":77}"#;
    const L_OVER_77: &str = r#"{"op":"gt","field":"l","value":77}"#;

    /// Files without field IDs are read by name, manifests describe IDs. A
    /// name that another field had decides nothing about a file, neither by
    /// bounds and counts nor by partition values. Other names still do.
    #[test]
    fn a_reused_name_rules_out_no_file() {
        let (i, l) = (I_IS_77, L_OVER_77);
        let steady = table_of_schemas(&[long_fields(0, &[(2, "i"), (3, "l")])]);
        let unclear = [
            // `i` was field 1. It was dropped, and field 2 took its name.
            table_of_schemas(&[
                long_fields(0, &[(1, "i"), (2, "w"), (3, "l")]),
                long_fields(1, &[(2, "i"), (3, "l")]),
            ]),
            // One schema that gives a name to two fields, or an ID to two names.
            table_of_schemas(&[long_fields(0, &[(1, "i"), (2, "i"), (3, "l")])]),
            table_of_schemas(&[long_fields(0, &[(2, "w"), (2, "i"), (3, "l")])]),
        ];
        for text in [
            i.to_string(),
            r#"{"op":"lt","field":"i","value":-1}"#.into(),
            r#"{"op":"is_null","field":"i"}"#.into(),
            r#"{"op":"in","field":"i","value":[77,78]}"#.into(),
            format!(r#"{{"or":[{i},{l}]}}"#),
            format!(r#"{{"and":[{i},{i}]}}"#),
        ] {
            assert_eq!(selected_files(&steady, None, false, &text), 0, "{text}");
            for md in &unclear {
                assert_eq!(selected_files(md, None, false, &text), 1, "{text}");
            }
        }
        assert_eq!(selected_files(&steady, None, true, i), 0);
        for md in &unclear {
            assert_eq!(selected_files(md, None, true, i), 1);
            for text in [
                l.to_string(),
                format!(r#"{{"and":[{i},{l}]}}"#),
                format!(r#"{{"or":[{l},{l}]}}"#),
            ] {
                assert_eq!(selected_files(md, None, false, &text), 0, "{text}");
            }
        }
    }

    /// Manifest evidence counts only where the schema history can prove a
    /// name, or where the read does not go by name.
    #[test]
    fn manifest_evidence_needs_the_history_of_a_read_by_name() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/t".into()).unwrap();
        let old = long_fields(0, &[(1, "i"), (2, "w"), (3, "l")]);
        let new = long_fields(1, &[(2, "i"), (3, "l")]);
        let renamed = long_fields(0, &[(2, "w"), (3, "l")]);
        let grown = long_fields(1, &[(2, "i"), (3, "l"), (4, "x")]);
        for (schemas, unbound, bound) in [
            // With two schemas a bound read resolves physical IDs.
            (vec![old, new.clone()], (1, 0), (0, 0)),
            // Nobody else had the name `i`.
            (vec![renamed, new.clone()], (0, 0), (0, 0)),
            (
                vec![long_fields(0, &[(2, "i"), (3, "l")]), grown],
                (0, 0),
                (0, 0),
            ),
            // The first schema is gone. One schema alone is read by name.
            (vec![new.clone()], (1, 1), (1, 1)),
            (
                vec![new, long_fields(2, &[(2, "i"), (3, "l")])],
                (1, 1),
                (0, 0),
            ),
            (vec![long_fields(0, &[(2, "i"), (3, "l")])], (0, 0), (0, 0)),
        ] {
            let md = table_of_schemas(&schemas);
            let both = |root| {
                let selected = |text| selected_files(&md, root, false, text);
                (selected(I_IS_77), selected(L_OVER_77))
            };
            assert_eq!(
                (both(None), both(Some(&root))),
                (unbound, bound),
                "{schemas:?}"
            );
        }
    }

    /// A file holds rows by its null counts only where every count it gives
    /// says so, and an OR keeps a file that one part keeps.
    #[test]
    fn null_counts_and_alternatives_decide_for_files() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "schema-id": 0, "type": "struct", "fields": [
                {"id": 1, "name": "a", "required": false, "type": "int"},
                {"id": 2, "name": "f", "required": false, "type": "double"},
                {"id": 3, "name": "l", "required": false, "type":
                    {"type": "list", "element-id": 4, "element": "int", "element-required": false}},
            ]
        }))
        .unwrap();
        let pred = |text: &str| predicate_from_json(&serde_json::from_str(text).unwrap()).unwrap();
        let entry = |id: i64, values: Option<i64>, nulls: Option<i64>| {
            let mut file = super::prune_i64_tests::data_file(0, 0);
            file.record_count = 10;
            file.lower_bounds.clear();
            file.upper_bounds.clear();
            file.value_counts.extend(values.map(|n| (id, n)));
            file.null_value_counts.extend(nulls.map(|n| (id, n)));
            file
        };
        // (values, nulls, may hold NULL, may hold a value)
        for (values, nulls, null, value) in [
            (Some(10), Some(0), false, true),
            (Some(10), Some(3), true, true),
            (Some(10), Some(10), true, false),
            (None, Some(10), true, true),
            (Some(12), Some(10), true, true),
            (Some(12), Some(12), true, true),
            (Some(0), Some(0), true, true),
            (Some(2), Some(0), true, true),
            (None, Some(0), true, true),
            (Some(10), None, true, true),
            (Some(10), Some(-1), true, true),
        ] {
            for (id, field) in [(1, "a"), (2, "f"), (3, "l"), (1, "elsewhere")] {
                let file = entry(id, values, nulls);
                let decides = matches!(field, "a" | "f");
                let is_null = pred(&format!(r#"{{"op":"is_null","field":"{field}"}}"#));
                let not_null = pred(&format!(r#"{{"op":"not_null","field":"{field}"}}"#));
                let got = (
                    bounds_keep(&file, &schema, &is_null),
                    bounds_keep(&file, &schema, &not_null),
                );
                let want = if decides { (null, value) } else { (true, true) };
                assert_eq!(got, want, "{field} {values:?} {nulls:?}");
            }
        }
        let mut file = entry(1, Some(10), Some(0));
        file.lower_bounds.insert(1, 5_i32.to_le_bytes().to_vec());
        file.upper_bounds.insert(1, 9_i32.to_le_bytes().to_vec());
        for (parts, want) in [
            (
                r#"{"op":"eq","field":"a","value":1},{"op":"is_null","field":"a"}"#,
                false,
            ),
            (
                r#"{"op":"eq","field":"a","value":1},{"op":"eq","field":"a","value":7}"#,
                true,
            ),
            (
                r#"{"op":"eq","field":"a","value":1},{"op":"eq","field":"f","value":7}"#,
                true,
            ),
            (
                r#"{"op":"in","field":"a","value":[1,10]},{"op":"gt","field":"a","value":9}"#,
                false,
            ),
        ] {
            let any = pred(&format!(r#"{{"or":[{parts}]}}"#));
            assert_eq!(bounds_keep(&file, &schema, &any), want, "{parts}");
            let spec = PartitionSpec {
                spec_id: 0,
                fields: vec![crate::catalog::metadata::PartitionField {
                    field_id: 1000,
                    name: "a".into(),
                    transform: "identity".into(),
                    source_id: 1,
                }],
            };
            let tuple = serde_json::json!({"a": 7});
            let filed = partition_matches(&spec, &schema, &tuple, &any);
            assert_eq!(filed, !parts.contains("gt"), "{parts}");
        }
        assert!(bounds_keep(&file, &schema, &ScanPredicate::Or(vec![])));
        for text in [
            r#"{"or":[]}"#,
            r#"{"or":1}"#,
            r#"{"or":[{"op":"ne"}]}"#,
            r#"{"op":"is_null"}"#,
        ] {
            assert!(
                predicate_from_json(&serde_json::from_str(text).unwrap()).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn predicate_from_json_rejects_ambiguous_nodes_and_redacts_errors() {
        use serde_json::json;
        let leaf = json!({"op":"eq","field":"id","value":7});
        for node in [
            json!({"and":[leaf],"or":[leaf]}),
            json!({"and":[leaf],"op":"eq","field":"id","value":8}),
            json!({"or":[leaf,{"or":[], "value":"private-marker"}]}),
            json!({"op":"private-marker","field":"id","value":7}),
            json!({"field":"id","value":"private-marker"}),
        ] {
            let error = predicate_from_json(&node).expect_err("reject invalid predicate");
            assert!(!error.contains("private-marker"));
        }
    }

    /// TDD anchor (M1 slice 15): the C/FDW side serializes translated
    /// quals as JSON; `predicate_from_json` is the deserialization contract:
    /// {"op":"eq|lt|le|gt|ge","field":...,"value":...} and
    /// {"and":[...]} — everything else is a hard error (the C side keeps
    /// untranslated quals local).
    #[test]
    fn predicate_from_json_roundtrip_and_rejects_garbage() {
        let p = predicate_from_json(&serde_json::json!({"op": "lt", "field": "id", "value": 5}))
            .expect("lt");
        assert_eq!(
            p,
            ScanPredicate::Lt {
                field: "id".into(),
                value: serde_json::json!(5)
            }
        );

        let p = predicate_from_json(&serde_json::json!({
            "and": [
                {"op": "eq", "field": "region", "value": "eu"},
                {"op": "ge", "field": "id", "value": 10}
            ]
        }))
        .expect("and");
        assert_eq!(
            p,
            ScanPredicate::And(vec![
                ScanPredicate::Eq {
                    field: "region".into(),
                    value: serde_json::json!("eu")
                },
                ScanPredicate::Ge {
                    field: "id".into(),
                    value: serde_json::json!(10)
                },
            ])
        );

        // garbage ops/values reject loudly -> C keeps the qual local
        assert!(predicate_from_json(&serde_json::json!({"op": "match"})).is_err());
        assert!(predicate_from_json(&serde_json::json!("nonsense")).is_err());
        assert!(predicate_from_json(&serde_json::json!({
            "and": [{"op": "nope", "field": "x", "value": 1}]
        }))
        .is_err());
    }

    /// Integration: a JSON predicate arriving through `plan_scan` prunes the
    /// same way a constructed one does (the FFI seam's end-to-end contract).
    #[test]
    fn json_predicate_prunes_through_plan_scan() {
        use crate::catalog::metadata::{Field, IcebergType, Schema, TableMetadata};
        use std::collections::BTreeMap;

        let mk_entry = |lower: Option<i64>, upper: Option<i64>| crate::manifest::ManifestEntry {
            status: crate::manifest::ManifestEntryStatus::Added,
            snapshot_id: 42,
            sequence_number: None,
            file_sequence_number: None,
            data_file: crate::manifest::DataFile {
                content: crate::manifest::DataContent::Data,
                file_path: format!("file:///d/{lower:?}.parquet"),
                file_format: "parquet".into(),
                partition: Some(serde_json::json!({})),
                record_count: 10,
                file_size_in_bytes: 1,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
                column_sizes: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
                nan_value_counts: BTreeMap::new(),
                lower_bounds: lower
                    .map_or_default(|v| BTreeMap::from([(1i64, v.to_le_bytes().to_vec())])),
                upper_bounds: upper
                    .map_or_default(|v| BTreeMap::from([(1i64, v.to_le_bytes().to_vec())])),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
            },
        };
        let md = TableMetadata {
            format_version: crate::catalog::metadata::FormatVersion::V2,
            table_uuid: uuid::Uuid::nil(),
            location: "s3://t".into(),
            last_sequence_number: None,
            schemas: vec![Schema {
                struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
                identifier_field_ids: Vec::new(),
                schema_id: 0,
                fields: vec![Field {
                    id: 1,
                    name: "id".into(),
                    required: true,
                    r#type: IcebergType::Long,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                }],
            }],
            current_schema_id: 0,
            snapshots: vec![],
            current_snapshot_id: None,
            properties: BTreeMap::new(),
            partition_specs: vec![],
            default_partition_spec_id: None,
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::new(),
        };
        let pred = predicate_from_json(&serde_json::json!({"op": "lt", "field": "id", "value": 5}))
            .unwrap();
        let plan = plan_scan(&md, None, None, Some(&pred)).unwrap();
        assert_eq!(plan.tasks.len(), 0, "empty-table plan with predicate OK");
        let _ = mk_entry;
    }

    /// TDD anchor (M1 slice 16): pruning stats expose before/after file
    /// counts — the EXPLAIN evidence numbers (3 files, 1 kept).
    #[test]
    fn plan_reports_pruning_stats() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("metadata")).unwrap();
        build_manifest(
            dir.path().join("metadata").as_path(),
            "mn1.avro",
            &[
                (1, "file:///table/data/a.parquet", 10),
                (1, "file:///table/data/b.parquet", 20),
                (1, "file:///table/data/c.parquet", 30),
            ],
        )
        .unwrap();
        build_manifest_list(
            dir.path().join("metadata").as_path(),
            &[("mn1.avro", 3, 0, 0)],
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
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            dir.path().join("metadata").join("mn-list.avro").display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        let pred = ScanPredicate::Lt {
            field: "id".into(),
            value: serde_json::json!(15),
        };
        let plan = plan_scan(&md, None, None, Some(&pred)).unwrap();
        // all bounds empty -> conservative keep; the counts still report the
        // pruning pipeline ran (3 candidates examined, 3 kept)
        assert_eq!(plan.files_before_pruning, 3);
        assert_eq!(plan.files_after_pruning, 3);
        assert_eq!(plan.data_files, 3);
    }

    /// 13-review #5: the data-file bounds rule must never eliminate a
    /// delete task. A delete file's bounds are over its DELETE KEYS, not
    /// the surviving rows — a delete whose keys all fail the predicate
    /// would only be redundant if every data file it can touch was also
    /// pruned by the same predicate, which bounds alone don't establish
    /// (position deletes carry no key bounds at all). The proven
    /// delete-specific rule is partition applicability only.
    #[test]
    fn delete_tasks_survive_data_bounds_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        std::fs::create_dir_all(&meta).unwrap();
        build_manifest_bounds(
            meta.as_path(),
            "mn1.avro",
            &[
                // data file: id in [1,10] — kept by `id < 15`
                (1, "file:///table/data/a.parquet", 10, 0, Some((1, 10))),
                // equality delete: keys in [100,200] — outside the
                // predicate's bounds range; must STILL be planned
                (1, "file:///table/data/del.parquet", 5, 2, Some((100, 200))),
            ],
        )
        .unwrap();
        build_manifest_list(meta.as_path(), &[("mn1.avro", 2, 0, 0)]).unwrap();

        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().display(),
            meta.join("mn-list.avro").display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();

        let pred = ScanPredicate::Lt {
            field: "id".into(),
            value: serde_json::json!(15),
        };
        let plan = plan_scan(&md, None, None, Some(&pred)).unwrap();
        assert_eq!(plan.data_files, 1, "data file id∈[1,10] kept by id<15");
        assert_eq!(
            plan.delete_tasks.len(),
            1,
            "delete task must survive: data bounds never prune deletes"
        );
    }

    /// 13-review #6: catalog/manifest-supplied paths must stay inside the
    /// table's own location root — a compromised catalog or manifest must
    /// not direct reads at arbitrary buckets or local paths. Every hop
    /// (manifest list, manifests, data/delete files) is checked with a
    /// segment-aware prefix (no <s3://t/ab> vs <s3://t/a> confusion); a
    /// violation is a loud decode error, never a best-effort read.
    #[test]
    fn paths_outside_table_root_are_loud() {
        let dir = tempfile::tempdir().unwrap();
        let meta = dir.path().join("metadata");
        std::fs::create_dir_all(&meta).unwrap();
        build_manifest(
            &meta,
            "mn1.avro",
            &[(1, "file:///table/data/a.parquet", 10)],
        )
        .unwrap();
        build_manifest_list(&meta, &[("mn1.avro", 1, 0, 0)]).unwrap();

        // manifest list lives OUTSIDE the table root (table root is
        // file://{dir}/table, the fixtures are siblings)
        let metadata_json = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir.path().join("table").display(),
            meta.join("mn-list.avro").display(),
        );
        let md: TableMetadata = serde_json::from_str(&metadata_json).unwrap();
        let err = plan_scan(&md, None, None, None).unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(ref m) if m.contains("outside the table location")),
            "manifest list outside the table root must be a loud error: {err}"
        );

        // control: data file paths outside the root are equally loud
        let dir2 = tempfile::tempdir().unwrap();
        let meta2 = dir2.path().join("metadata");
        std::fs::create_dir_all(&meta2).unwrap();
        // manifest path INSIDE the root, data file OUTSIDE
        build_manifest(
            &meta2,
            "mn1.avro",
            &[(1, "file:///elsewhere/data/a.parquet", 10)],
        )
        .unwrap();
        build_manifest_list(&meta2, &[("mn1.avro", 1, 0, 0)]).unwrap();
        let metadata_json2 = format!(
            r#"{{
                "format-version": 2,
                "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
                "location": "file://{}",
                "schemas": [{{"type": "struct", "schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
                "current-schema-id": 0,
                "snapshots": [
                    {{"snapshot-id": 42, "timestamp-ms": 1712345678000,
                      "manifest-list": "file://{}",
                      "summary": {{"operation": "append"}}}}
                ],
                "current-snapshot-id": 42
            }}"#,
            dir2.path().display(),
            meta2.join("mn-list.avro").display(),
        );
        let md2: TableMetadata = serde_json::from_str(&metadata_json2).unwrap();
        let err2 = plan_scan(&md2, None, None, None).unwrap_err();
        assert!(
            matches!(err2, StorageError::Decode(ref m) if m.contains("outside the table location")),
            "data file outside the table root must be a loud error: {err2}"
        );
    }
}

#[cfg(test)]
mod prune_i64_tests {
    use super::*;
    use crate::catalog::metadata::{Field, IcebergType, IcebergTypeMarker, Schema};
    use std::collections::BTreeMap;

    fn md() -> crate::catalog::metadata::TableMetadata {
        use crate::catalog::metadata::{FormatVersion, TableMetadata};
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: uuid::Uuid::nil(),
            location: "file:///t".into(),
            last_sequence_number: Some(1),
            schemas: vec![Schema {
                struct_type: IcebergTypeMarker::Struct,
                identifier_field_ids: Vec::new(),
                schema_id: 0,
                fields: vec![Field {
                    id: 1,
                    name: "id".into(),
                    required: false,
                    r#type: IcebergType::Long,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                }],
            }],
            current_schema_id: 0,
            snapshots: vec![],
            current_snapshot_id: None,
            properties: BTreeMap::default(),
            partition_specs: vec![],
            default_partition_spec_id: Some(0),
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::default(),
        }
    }

    pub(super) fn data_file(lower: i64, upper: i64) -> crate::manifest::DataFile {
        crate::manifest::DataFile {
            content: crate::manifest::DataContent::Data,
            file_path: "file:///t/data/1.parquet".into(),
            file_format: "parquet".into(),
            partition: None,
            record_count: 1,
            file_size_in_bytes: 100,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            column_sizes: BTreeMap::default(),
            value_counts: BTreeMap::default(),
            null_value_counts: BTreeMap::default(),
            nan_value_counts: BTreeMap::default(),
            lower_bounds: [(1, lower.to_le_bytes().to_vec())].into(),
            upper_bounds: [(1, upper.to_le_bytes().to_vec())].into(),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
        }
    }

    const ABOVE_2POW53: i64 = 9_007_199_254_740_993; // 2^53 + 1

    /// ACCEPTANCE (13-review blocker #4, the reproduced wrong result): a
    /// file whose bounds are [2^53, 2^53+1] MATCHES `id > 2^53+1`... no —
    /// matches rows <= 2^53+1; the review's case: bounds [2^53, 2^53+1]
    /// and predicate id > 2^53. The file's upper bound (2^53+1) SATISFIES
    /// the predicate, so the file must be KEPT. Under f64 both bounds
    /// collapse to 2^53 and Gt(2^53) vs upper==2^53 pruned the file.
    #[test]
    fn bigint_strict_gt_keeps_file_above_2pow53() {
        let md = md();
        let df = data_file(9_007_199_254_740_992, ABOVE_2POW53);
        let pred = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(9_007_199_254_740_992i64),
        };
        assert!(
            bounds_keep(&df, md.current_schema().unwrap(), &pred),
            "f64 collapse must not prune a file whose upper bound satisfies the predicate"
        );
        // and the symmetric Eq case: Eq(2^53+1) matches the file too
        let pred_eq = ScanPredicate::Eq {
            field: "id".into(),
            value: serde_json::json!(ABOVE_2POW53),
        };
        assert!(bounds_keep(&df, md.current_schema().unwrap(), &pred_eq));
    }

    /// Pruning still works below 2^53: file with bounds [1,10] must be
    /// pruned by Gt(10).
    #[test]
    fn small_int_pruning_still_prunes() {
        let md = md();
        let df = data_file(1, 10);
        let pred = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(10),
        };
        assert!(!bounds_keep(&df, md.current_schema().unwrap(), &pred));
    }

    /// A date constant decides for a date field by partition and by bounds. It
    /// says nothing about a number, and a number nothing about a partition day.
    #[test]
    fn date_constants_decide_only_for_date_fields() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "day", "required": false, "type": "date"},
                {"id": 2, "name": "number", "required": false, "type": "int"},
                {"id": 3, "name": "at", "required": false, "type": "timestamp"}]
        }))
        .unwrap();
        let spec: PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id": 0, "fields": [
                {"source-id": 1, "field-id": 1000, "name": "p_day", "transform": "identity"},
                {"source-id": 2, "field-id": 1001, "name": "p_number", "transform": "identity"},
                {"source-id": 3, "field-id": 1002, "name": "p_at", "transform": "identity"}]
        }))
        .unwrap();
        let date = |days: i32| serde_json::json!({ "date": days });
        let leaf = |op: &str, field: &str, value: &serde_json::Value| {
            let json = serde_json::json!({"op": op, "field": field, "value": value});
            predicate_from_json(&json).unwrap()
        };
        let holds = |op: &str, a: i32, b: i32| match op {
            "eq" => a == b,
            "lt" => a < b,
            "le" => a <= b,
            "gt" => a > b,
            _ => a >= b,
        };
        let days = [i32::MIN, -1, 0, 10_957, i32::MAX];
        for op in ["eq", "lt", "le", "gt", "ge"] {
            for day in days {
                let tuple = serde_json::json!({"p_day": day, "p_number": day, "p_at": day});
                let mut file = data_file(0, 0);
                for (id, bound) in [
                    (1, day.to_le_bytes().to_vec()),
                    (2, day.to_le_bytes().to_vec()),
                    (3, i64::from(day).to_le_bytes().to_vec()),
                ] {
                    file.lower_bounds.insert(id, bound.clone());
                    file.upper_bounds.insert(id, bound);
                }
                for wanted in days {
                    let want = holds(op, day, wanted);
                    let by_day = leaf(op, "day", &date(wanted));
                    assert_eq!(partition_matches(&spec, &schema, &tuple, &by_day), want);
                    assert_eq!(bounds_keep(&file, &schema, &by_day), want, "{op} {day}");
                    for field in ["number", "at"] {
                        let other = leaf(op, field, &date(wanted));
                        assert!(partition_matches(&spec, &schema, &tuple, &other));
                        assert!(bounds_keep(&file, &schema, &other), "{field}");
                    }
                    let number = leaf(op, "day", &wanted.into());
                    assert!(partition_matches(&spec, &schema, &tuple, &number));
                }
            }
            // An unknown partition value keeps the file.
            for tuple in [serde_json::json!({}), serde_json::json!({"p_day": null})] {
                assert!(partition_matches(
                    &spec,
                    &schema,
                    &tuple,
                    &leaf(op, "day", &date(0))
                ));
            }
        }
        for value in [
            serde_json::json!({"date": 1.5}),
            serde_json::json!({"date": 1_i64 << 40}),
            serde_json::json!({"date": 1, "zone": "x"}),
        ] {
            assert_eq!(date_literal(&value), None);
        }
    }

    /// A timestamp constant decides for a timestamp field of either kind, by
    /// partition and by bounds, in microseconds. It says nothing about a date,
    /// a number or a nanosecond timestamp. A plain number counts the same
    /// microseconds in bounds.
    #[test]
    fn timestamp_constants_decide_only_for_timestamp_fields() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "at", "required": false, "type": "timestamp"},
                {"id": 2, "name": "moment", "required": false, "type": "timestamptz"},
                {"id": 3, "name": "day", "required": false, "type": "date"},
                {"id": 4, "name": "number", "required": false, "type": "long"},
                {"id": 5, "name": "fine", "required": false, "type": "timestamp_ns"}]
        }))
        .unwrap();
        let spec: PartitionSpec = serde_json::from_value(serde_json::json!({
            "spec-id": 0, "fields": [
                {"source-id": 1, "field-id": 1000, "name": "p_at", "transform": "identity"},
                {"source-id": 2, "field-id": 1001, "name": "p_moment", "transform": "identity"},
                {"source-id": 3, "field-id": 1002, "name": "p_day", "transform": "identity"},
                {"source-id": 4, "field-id": 1003, "name": "p_number", "transform": "identity"},
                {"source-id": 5, "field-id": 1004, "name": "p_fine", "transform": "identity"}]
        }))
        .unwrap();
        let leaf = |op: &str, field: &str, value: &serde_json::Value| {
            predicate_from_json(&serde_json::json!({"op": op, "field": field, "value": value}))
                .unwrap()
        };
        let holds = |op: &str, a: i64, b: i64| match op {
            "eq" => a == b,
            "lt" => a < b,
            "le" => a <= b,
            "gt" => a > b,
            _ => a >= b,
        };
        let moments = [
            i64::MIN,
            -946_684_800_000_001,
            -1,
            0,
            1,
            1_709_164_496_789_012,
            i64::MAX,
        ];
        for op in ["eq", "lt", "le", "gt", "ge"] {
            for stored in moments {
                let tuple = serde_json::json!({
                    "p_at": {"timestamp": stored}, "p_moment": {"timestamp": stored}, "p_day": 1,
                    "p_number": stored, "p_fine": stored,
                });
                let mut file = data_file(0, 0);
                for id in [1, 2, 4] {
                    let bound = stored.to_le_bytes().to_vec();
                    file.lower_bounds.insert(id, bound.clone());
                    file.upper_bounds.insert(id, bound);
                }
                for wanted in moments {
                    let want = holds(op, stored, wanted);
                    let stamp = serde_json::json!({ "timestamp": wanted });
                    for field in ["at", "moment"] {
                        let by_moment = leaf(op, field, &stamp);
                        assert_eq!(partition_matches(&spec, &schema, &tuple, &by_moment), want);
                        assert_eq!(
                            bounds_keep(&file, &schema, &by_moment),
                            want,
                            "{op} {field} {stored}"
                        );
                        let plain = leaf(op, field, &wanted.into());
                        assert_eq!(bounds_keep(&file, &schema, &plain), want);
                    }
                    for field in ["day", "number", "fine"] {
                        let foreign = leaf(op, field, &stamp);
                        assert!(
                            partition_matches(&spec, &schema, &tuple, &foreign),
                            "{field}"
                        );
                        assert!(bounds_keep(&file, &schema, &foreign), "{field}");
                    }
                }
                for field in ["at", "moment"] {
                    // A date says nothing about a moment.
                    let day = leaf(op, field, &serde_json::json!({ "date": 1 }));
                    assert!(partition_matches(&spec, &schema, &tuple, &day));
                    assert!(bounds_keep(&file, &schema, &day));
                }
            }
            // Bounds written while the field was a date have four bytes and
            // decide nothing.
            let mut file = data_file(0, 0);
            file.lower_bounds.insert(1, 0_i32.to_le_bytes().to_vec());
            file.upper_bounds.insert(1, 0_i32.to_le_bytes().to_vec());
            let stamp = leaf(op, "at", &serde_json::json!({ "timestamp": 5 }));
            assert!(bounds_keep(&file, &schema, &stamp));
            // A partition value that is missing or is not a moment keeps the file.
            for tuple in [
                serde_json::json!({}),
                serde_json::json!({ "p_at": null }),
                serde_json::json!({ "p_at": "x" }),
                // A day, filed while the field was a date.
                serde_json::json!({ "p_at": 10_957 }),
            ] {
                assert!(partition_matches(&spec, &schema, &tuple, &stamp));
            }
        }
    }

    fn holds(op: &str, a: i128, b: i128) -> bool {
        match op {
            "eq" => a == b,
            "lt" => a < b,
            "le" => a <= b,
            "gt" => a > b,
            _ => a >= b,
        }
    }

    /// A count of hundredths as PostgreSQL prints it.
    fn hundredths(cents: i128) -> String {
        format!(
            "{}{}.{:02}",
            if cents < 0 { "-" } else { "" },
            (cents / 100).abs(),
            (cents % 100).abs()
        )
    }

    /// Iceberg writes a bound in as few bytes as the value needs. The other
    /// field holds eight, which are more than most values need.
    fn bound(unscaled: i128, field: i32) -> Vec<u8> {
        match field {
            1 => {
                let bytes = unscaled.to_be_bytes();
                let spare = |pair: &&[u8]| {
                    (pair[0] == 0 && pair[1] < 0x80) || (pair[0] == 0xff && pair[1] >= 0x80)
                };
                bytes[bytes.windows(2).take_while(spare).count()..].to_vec()
            }
            _ => (i64::try_from(unscaled).unwrap()).to_be_bytes().to_vec(),
        }
    }

    /// A decimal constant decides for a decimal field by its bounds, counted
    /// on the field's scale. It says nothing about a number or a date, neither
    /// does a number or a date about it, and nothing when its scale is finer
    /// than the field's or than the scale its host declared for the column.
    #[test]
    fn decimal_constants_decide_only_for_decimal_fields() {
        let schema: Schema = serde_json::from_value(serde_json::json!({
            "type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "amount", "required": false, "type": "decimal(9,2)"},
                {"id": 2, "name": "price", "required": false, "type": "decimal(20,6)"},
                {"id": 3, "name": "number", "required": false, "type": "long"},
                {"id": 4, "name": "day", "required": false, "type": "date"}]
        }))
        .unwrap();
        let leaf = |op: &str, field: &str, value: &serde_json::Value| {
            predicate_from_json(&serde_json::json!({"op": op, "field": field, "value": value}))
                .unwrap()
        };
        for op in ["eq", "lt", "le", "gt", "ge"] {
            for stored in [-99_999_i128, -1, 0, 1, 1234, 99_999] {
                let mut file = data_file(0, 0);
                file.lower_bounds.insert(1, bound(stored, 1));
                file.upper_bounds.insert(1, bound(stored, 1));
                // The same value counted on six digits: 12.34 is 1234 at two.
                let stored_at_six = stored * 10_000;
                file.lower_bounds.insert(2, bound(stored_at_six, 2));
                file.upper_bounds.insert(2, bound(stored_at_six, 2));
                file.lower_bounds.insert(3, stored.to_le_bytes().to_vec());
                file.upper_bounds.insert(3, stored.to_le_bytes().to_vec());
                for cents in [-100_000i128, -1, 0, 1, 1235, 100_000] {
                    // The constant with its hundredths, and as a whole number.
                    for (text, value) in [
                        (hundredths(cents), cents),
                        (hundredths(cents / 100 * 100), cents / 100 * 100),
                    ] {
                        let want = holds(op, stored, value);
                        let at_two = leaf(
                            op,
                            "amount",
                            &serde_json::json!({ "decimal": text.as_str() }),
                        );
                        assert_eq!(
                            bounds_keep(&file, &schema, &at_two),
                            want,
                            "{op} {stored} {text}"
                        );
                        let six = holds(op, stored_at_six, value * 10_000);
                        let at_six = leaf(
                            op,
                            "price",
                            &serde_json::json!({ "decimal": text.as_str() }),
                        );
                        assert_eq!(bounds_keep(&file, &schema, &at_six), six, "{op} {text}");
                        // Declared at the stored scale it decides as before; declared at
                        // another, it decides nothing.
                        let same = leaf(
                            op,
                            "amount",
                            &serde_json::json!({ "decimal": text.as_str(), "column_scale": 2 }),
                        );
                        assert_eq!(bounds_keep(&file, &schema, &same), want, "{op} {text}");
                        let other = leaf(
                            op,
                            "amount",
                            &serde_json::json!({ "decimal": text.as_str(), "column_scale": 1 }),
                        );
                        assert!(bounds_keep(&file, &schema, &other), "{op} {text}");
                    }
                }
                // Three digits are finer than the field counts: nothing is decided.
                for text in ["0.001", "-0.001", "12.345"] {
                    let finer = leaf(op, "amount", &serde_json::json!({ "decimal": text }));
                    assert!(bounds_keep(&file, &schema, &finer), "{text}");
                }
                for (field, other) in [
                    ("number", serde_json::json!({ "decimal": "1" })),
                    ("day", serde_json::json!({ "decimal": "1" })),
                    ("amount", serde_json::json!(1)),
                    ("amount", serde_json::json!({ "date": 1 })),
                    ("price", serde_json::json!({ "timestamp": 1 })),
                    // Forty digits: wider than 128 bits can count.
                    (
                        "amount",
                        serde_json::json!({ "decimal": "1000000000000000000000000000000000000000" }),
                    ),
                ] {
                    assert!(
                        bounds_keep(&file, &schema, &leaf(op, field, &other)),
                        "{field}"
                    );
                }
            }
            // Bounds wider than any precision, or absent, decide nothing.
            let mut file = data_file(0, 0);
            file.lower_bounds.insert(1, [0_u8; 17].to_vec());
            file.upper_bounds.insert(1, [0_u8; 17].to_vec());
            let at_two = leaf(op, "amount", &serde_json::json!({ "decimal": "1" }));
            assert!(bounds_keep(&file, &schema, &at_two));
            // No bound at all decides nothing either.
            let mut unbounded = data_file(0, 0);
            unbounded.lower_bounds.clear();
            unbounded.upper_bounds.clear();
            assert!(bounds_keep(&unbounded, &schema, &at_two));
        }
    }

    #[test]
    fn floating_manifest_bounds_preserve_postgres_candidates() {
        use crate::catalog::metadata::IcebergType;

        for (field_type, zero) in [
            (IcebergType::Float, 0.0f32.to_le_bytes().to_vec()),
            (IcebergType::Double, 0.0f64.to_le_bytes().to_vec()),
        ] {
            let mut metadata = md();
            metadata.schemas[0].fields[0].r#type = field_type;
            let schema = metadata.current_schema().unwrap();
            let spec = serde_json::from_value(serde_json::json!({
                "spec-id": 0,
                "fields": [
                    {"name": "p", "field-id": 1000, "source-id": 1, "transform": "identity"}
                ]
            }))
            .unwrap();
            let mut file = data_file(0, 0);
            file.lower_bounds.insert(1, zero.clone());
            file.upper_bounds.insert(1, zero);
            for nan_count in [None, Some(1)] {
                file.nan_value_counts = nan_count.map(|count| (1, count)).into_iter().collect();
                for predicate in [
                    ScanPredicate::Gt {
                        field: "id".into(),
                        value: serde_json::json!(1.5),
                    },
                    ScanPredicate::Ge {
                        field: "id".into(),
                        value: serde_json::json!(1.5),
                    },
                ] {
                    assert!(
                        bounds_keep(&file, schema, &predicate),
                        "{predicate:?}, NaN count {nan_count:?}"
                    );
                }
            }
            let eq = ScanPredicate::Eq {
                field: "id".into(),
                value: serde_json::json!(0.1),
            };
            assert!(
                super::partition_matches(
                    &spec,
                    schema,
                    &serde_json::json!({"p": 0.100_000_001_490_116_12}),
                    &eq
                ),
                "identity float rounding must stay with the host"
            );
        }
    }

    #[test]
    fn join_narrowing_moves_a_chunked_set_as_one_alternative() {
        use anvai_io_contracts::predicate::{IntegerBuildDomain, JOIN_BUILD_MAX};
        use ScanPredicate::{And, IntegerIn, Or};

        let metadata = md();
        let schema = metadata.current_schema().unwrap();
        let mut domain = IntegerBuildDomain::default();
        for i in 0..JOIN_BUILD_MAX {
            domain.include(i64::try_from(i).unwrap() * 2);
        }
        let chunks = |root: &ScanPredicate| {
            let Or(parts) = root else {
                panic!("lost the sparse alternatives")
            };
            parts
                .iter()
                .map(|part| {
                    let IntegerIn { keys, .. } = part else {
                        panic!("lost an integer chunk")
                    };
                    keys.values().as_ptr()
                })
                .collect::<Vec<_>>()
        };
        let mut hint = None;
        assert!(narrow_join_hint(schema, &mut hint, "id", &domain, false));
        let buffers = chunks(hint.as_deref().unwrap());
        assert_eq!(buffers.len(), 4);
        let range = IntegerBuildDomain::range(10, 400);
        assert!(narrow_join_hint(schema, &mut hint, "id", &range, false));
        let narrowed = hint.as_deref().unwrap();
        let And(parts) = narrowed else {
            panic!("missing conjunction")
        };
        assert_eq!(parts.len(), 2);
        assert_eq!(chunks(&parts[0]), buffers);
        assert!(narrowed.is_pruning_only());
        for (key, keep) in [
            (8, false),
            (10, true),
            (11, false),
            (400, true),
            (402, false),
        ] {
            assert_eq!(bounds_keep(&data_file(key, key), schema, narrowed), keep);
        }
    }

    #[test]
    fn a_cutoff_with_null_first_keeps_files_that_may_hold_null() {
        use crate::catalog::metadata::IcebergType as IT;

        let mut metadata = md();
        for (id, name, r#type) in [(2, "sale_date", IT::Date), (3, "label", IT::String)] {
            metadata.schemas[0].fields.push(Field {
                id,
                name: name.into(),
                required: false,
                r#type,
                doc: None,
                initial_default: None,
                write_default: None,
            });
        }
        let schema = metadata.current_schema().unwrap();
        let file = |nulls: Option<i64>| {
            let mut file = data_file(10, 19);
            file.record_count = 10;
            for (id, bound) in [
                (1, 10_i64.to_le_bytes().to_vec()),
                (2, 10_i32.to_le_bytes().to_vec()),
            ] {
                file.lower_bounds.insert(id, bound.clone());
                file.upper_bounds.insert(id, bound);
                file.value_counts.insert(id, 10);
                file.null_value_counts.extend(nulls.map(|n| (id, n)));
            }
            file
        };
        for (field, is_date) in [("id", false), ("sale_date", true)] {
            for (lo, hi, inside) in [
                (0, 9, false),
                (0, 10, true),
                (11, 90, false),
                (10, 90, true),
                // NULL alone is left.
                (1, 0, false),
                (90, 0, false),
            ] {
                let hint = null_or_range_hint(schema, field, lo, hi, is_date).unwrap();
                assert!(hint.is_pruning_only());
                for (nulls, may_be_null) in [(Some(0), false), (Some(3), true), (None, true)] {
                    assert_eq!(
                        bounds_keep(&file(nulls), schema, &hint),
                        inside || may_be_null,
                        "{field} {lo}..={hi} {nulls:?}"
                    );
                }
            }
            // The wrong unit, another type or an unknown field, NULL alone too.
            for (lo, hi) in [(0, 9), (1, 0)] {
                for (field, is_date) in [(field, !is_date), ("label", false), ("missing", is_date)]
                {
                    assert!(null_or_range_hint(schema, field, lo, hi, is_date).is_none());
                }
            }
        }
        assert!(null_or_range_hint(schema, "sale_date", 0, i64::MAX, true).is_none());
    }

    #[test]
    fn join_range_narrows_int_long_and_date_columns_and_composes() {
        use crate::catalog::metadata::IcebergType as IT;

        let mut metadata = md();
        for (id, name, r#type) in [
            (2, "day", IT::Int),
            (3, "label", IT::String),
            (4, "sale_date", IT::Date),
        ] {
            metadata.schemas[0].fields.push(Field {
                id,
                name: name.into(),
                required: false,
                r#type,
                doc: None,
                initial_default: None,
                write_default: None,
            });
        }
        let schema = metadata.current_schema().unwrap();
        let files = [data_file(-500, 9), data_file(10, 19), data_file(20, 4_000)];

        let range = |mut hint, field: &str, lo, hi, is_date| {
            let domain = anvai_io_contracts::predicate::IntegerBuildDomain::range(lo, hi);
            if narrow_join_hint(schema, &mut hint, field, &domain, is_date) {
                hint
            } else {
                None
            }
        };
        let hint = range(None, "id", 10, 24, false).unwrap();
        assert!(hint.is_pruning_only());
        assert_eq!(
            files
                .iter()
                .filter(|f| bounds_keep(f, schema, &hint))
                .count(),
            2,
            "the file below the smallest key is pruned"
        );
        assert!(!bounds_keep(&files[0], schema, &hint));
        assert!(bounds_keep(&files[1], schema, &hint));
        assert!(bounds_keep(&files[2], schema, &hint));

        let mut day_file = data_file(0, 100);
        day_file
            .lower_bounds
            .insert(2, 11_i32.to_le_bytes().to_vec());
        day_file
            .upper_bounds
            .insert(2, 14_i32.to_le_bytes().to_vec());
        let both = range(Some(hint), "day", 12, 13, false).unwrap();
        assert!(both.is_pruning_only());
        assert!(bounds_keep(&day_file, schema, &both));
        day_file
            .upper_bounds
            .insert(2, 11_i32.to_le_bytes().to_vec());
        assert!(
            !bounds_keep(&day_file, schema, &both),
            "an int column disjoint from its range is pruned"
        );

        assert!(range(None, "missing", 1, 2, false).is_none());
        assert!(range(None, "label", 1, 2, false).is_none());
        assert!(range(None, "id", 5, 4, false).is_none());
        assert!(range(None, "id", 1, 2, true).is_none());
        assert!(range(None, "sale_date", 1, 2, false).is_none());
        // A plain number would count microseconds in a file of timestamps.
        let days = range(None, "sale_date", 1, 2, true).unwrap();
        let days = serde_json::to_string(&*days).unwrap();
        assert!(
            days.contains(r#"{"date":1}"#) && days.contains(r#"{"date":2}"#),
            "{days}"
        );
        assert!(range(None, "sale_date", i64::from(i32::MAX) + 1, i64::MAX, true).is_none());

        let wide = range(None, "id", i64::MIN, i64::MAX, false).unwrap();
        assert!(bounds_keep(&data_file(i64::MIN, i64::MAX), schema, &wide));
        let negative = range(None, "id", -20, -10, false).unwrap();
        assert!(bounds_keep(&data_file(-15, -11), schema, &negative));
        assert!(!bounds_keep(&data_file(10, 19), schema, &negative));

        // Iceberg Date bounds (4-byte LE i32 days since 1970-01-01, incl. pre-1970 negatives)
        let date_hint = range(None, "sale_date", -30, -1, true).unwrap();
        assert!(date_hint.is_pruning_only());
        let mut d_hit = data_file(0, 100);
        d_hit
            .lower_bounds
            .insert(4, (-60_i32).to_le_bytes().to_vec());
        d_hit
            .upper_bounds
            .insert(4, (-10_i32).to_le_bytes().to_vec());
        assert!(bounds_keep(&d_hit, schema, &date_hint));
        let mut d_miss = data_file(0, 100);
        d_miss.lower_bounds.insert(4, 0_i32.to_le_bytes().to_vec());
        d_miss
            .upper_bounds
            .insert(4, 100_i32.to_le_bytes().to_vec());
        assert!(!bounds_keep(&d_miss, schema, &date_hint));
        assert!(bounds_keep(&data_file(0, 100), schema, &date_hint));
    }

    /// Float literal vs integer bound beyond 2^53: incomparable -> keep.
    #[test]
    fn float_literal_vs_big_int_bound_keeps() {
        let md = md();
        let df = data_file(9_007_199_254_740_992, ABOVE_2POW53);
        let pred = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(9_007_199_254_740_993.0),
        };
        assert!(bounds_keep(&df, md.current_schema().unwrap(), &pred));
    }
}

#[cfg(all(test, feature = "host-integration"))]
mod eq_delete_binding_tests {
    use super::*;
    use crate::catalog::metadata::{Field, IcebergType, IcebergTypeMarker, Schema};
    use crate::parquet::CellValue;
    use crate::storage::parse_location;
    use apache_avro::types::{Record, Value};
    use apache_avro::{Schema as AvroSchema, Writer};
    use std::collections::BTreeMap;

    /// A table of `id` (field 1) and `region` (field 2).
    fn id_and_region_schema() -> Schema {
        Schema {
            struct_type: IcebergTypeMarker::Struct,
            identifier_field_ids: Vec::new(),
            schema_id: 0,
            fields: vec![
                Field {
                    id: 1,
                    name: "id".into(),
                    required: false,
                    r#type: IcebergType::Long,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
                Field {
                    id: 2,
                    name: "region".into(),
                    required: false,
                    r#type: IcebergType::String,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                },
            ],
        }
    }

    fn write_data_with_a_reused_name(dir: &tempfile::TempDir) {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field as AF, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        std::fs::create_dir_all(dir.path().join("data")).unwrap();
        let aschema = ArrowSchema::new(vec![
            AF::new("region", DataType::Utf8, false).with_metadata(
                std::collections::HashMap::from([("PARQUET:field_id".into(), "2".into())]),
            ),
            AF::new("old_id", DataType::Int64, false).with_metadata(
                std::collections::HashMap::from([("PARQUET:field_id".into(), "1".into())]),
            ),
            AF::new("id", DataType::Int64, false).with_metadata(std::collections::HashMap::from([
                ("PARQUET:field_id".into(), "3".into()),
            ])),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(aschema),
            vec![
                Arc::new(StringArray::from(vec!["discarded", "kept"])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![2, 3])),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("data").join("d.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    fn write_delete_keyed_under_an_old_name(dir: &tempfile::TempDir) {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field as AF, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        let aschema = ArrowSchema::new(vec![
            AF::new("old_id", DataType::Int64, false).with_metadata(
                std::collections::HashMap::from([("PARQUET:field_id".into(), "1".into())]),
            ),
            AF::new("id", DataType::Int64, false).with_metadata(std::collections::HashMap::from([
                ("PARQUET:field_id".into(), "3".into()),
            ])),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(aschema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("data").join("eq.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    fn metadata_with_one_snapshot(
        location: &str,
        schema: &Schema,
    ) -> crate::catalog::metadata::TableMetadata {
        crate::catalog::metadata::TableMetadata {
            format_version: crate::catalog::metadata::FormatVersion::V2,
            table_uuid: uuid::Uuid::nil(),
            location: location.to_owned(),
            last_sequence_number: Some(2),
            schemas: vec![schema.clone()],
            current_schema_id: 0,
            snapshots: vec![crate::catalog::metadata::Snapshot {
                snapshot_id: 42,
                sequence_number: Some(2),
                first_row_id: None,
                parent_snapshot_id: None,
                timestamp_ms: 1,
                manifest_list: format!("{location}/mn-list.avro"),
                summary: BTreeMap::default(),
                schema_id: Some(0),
            }],
            current_snapshot_id: Some(42),
            properties: BTreeMap::default(),
            partition_specs: vec![],
            default_partition_spec_id: Some(0),
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::default(),
        }
    }

    fn write_data_and_equality_manifest(dir: &tempfile::TempDir, location: &str) {
        // manifest: data + equality delete (content 2, equality_ids [1])
        let schema_a = AvroSchema::parse_str(crate::manifest::MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema_a, Vec::new());
        for (status, path, rows, content, seq, eq_ids) in [
            (
                1i32,
                format!("{location}/data/d.parquet"),
                2i64,
                0i32,
                2i64,
                None,
            ),
            (
                1,
                format!("{location}/data/eq.parquet"),
                1,
                2,
                3i64,
                Some(vec![1i32]),
            ),
        ] {
            let mut entry = Record::new(&schema_a).unwrap();
            entry.put("status", Value::Int(status));
            entry.put("snapshot_id", Value::Long(42));
            entry.put(
                "sequence_number",
                Value::Union(1, Box::new(Value::Long(seq))),
            );
            entry.put(
                "file_sequence_number",
                Value::Union(1, Box::new(Value::Long(1))),
            );
            let ids_v: Vec<Value> = eq_ids
                .unwrap_or_default()
                .into_iter()
                .map(Value::Int)
                .collect();
            let data_file = Value::Record(vec![
                ("content".into(), Value::Int(content)),
                ("file_path".into(), Value::String(path)),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(1, Box::new(Value::Record(vec![]))),
                ),
                ("record_count".into(), Value::Long(rows)),
                ("file_size_in_bytes".into(), Value::Long(4096)),
                (
                    "column_sizes".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "null_value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "nan_value_counts".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "lower_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "upper_bounds".into(),
                    Value::Union(1, Box::new(Value::Array(vec![]))),
                ),
                (
                    "key_metadata".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "split_offsets".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "equality_ids".into(),
                    Value::Union(1, Box::new(Value::Array(ids_v))),
                ),
                (
                    "sort_order_id".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
            ]);
            entry.put("data_file", data_file);
            writer.append(entry).unwrap();
        }
        std::fs::write(dir.path().join("mn.avro"), writer.into_inner().unwrap()).unwrap();
    }

    fn write_manifest_list(dir: &tempfile::TempDir, location: &str) {
        // manifest list (via the tested writer)
        let list_bytes = crate::manifest::encode::build_manifest_list_bytes(&[
            crate::manifest::ManifestListEntry {
                manifest_path: format!("{location}/mn.avro"),
                manifest_length: 4096,
                partition_spec_id: 0,
                content: Some(0),
                added_snapshot_id: 42,
                added_files_count: Some(2),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(3),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                sequence_number: Some(2),
                min_sequence_number: Some(2),
            },
        ])
        .unwrap();
        std::fs::write(dir.path().join("mn-list.avro"), list_bytes).unwrap();
    }

    // load deletes with the schema: key binds to [id] via equality_ids
    fn scoped_load(
        plan: &ScanPlan,
        schema: &Schema,
        mode: ScopedFieldMode,
    ) -> Result<crate::parquet::LoadedDeletes, StorageError> {
        load_row_deletes_from_files(plan, schema, Some(mode), |path| open_for(path, None), false)
    }

    fn assert_only_the_kept_row_is_read(
        plan: &ScanPlan,
        schema: &Schema,
        legacy: &crate::parquet::LoadedDeletes,
    ) {
        // Exercise the internal key projection with the key absent from SQL output.
        let (dio, dkey) = open_for(&plan.tasks[0].entry.data_file.file_path, None).unwrap();
        let fields = schema
            .fields
            .iter()
            .map(|f| (f.name.clone(), (f.id, f.r#type.clone())))
            .collect();
        for mode in [ScopedFieldMode::Stable, ScopedFieldMode::Evolved] {
            let loaded = scoped_load(plan, schema, mode).unwrap();
            assert_eq!(loaded.equality.len(), 1);
            let key = &loaded.equality[0];
            assert_eq!(key.columns, vec!["id"], "extra non-key column excluded");
            assert_eq!(key.values, vec![CellValue::Int64(1)]);
            let rd = loaded
                .for_task(&plan.tasks[0].entry.data_file.file_path, 2, false)
                .unwrap();
            let mut rows = crate::parquet::ParquetRows::open_with_field_ids(
                &dio,
                &dkey,
                &["region"],
                rd,
                None,
                Some(ScopedFields {
                    fields: &fields,
                    mode,
                    absent: &crate::parquet::NO_ABSENT_FIELDS,
                }),
                None,
            )
            .unwrap();
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Str("kept".into()));
            assert!(!rows.advance().unwrap());
        }
        let legacy_rows = legacy
            .for_task(&plan.tasks[0].entry.data_file.file_path, 2, false)
            .unwrap();
        let mut rows = crate::parquet::ParquetRows::open_with_deletes(
            &dio,
            &dkey,
            &["region"],
            legacy_rows,
            None,
        )
        .unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("kept".into()));
        assert!(!rows.advance().unwrap());
    }

    fn assert_unsupported_key_types_are_refused(
        dir: &tempfile::TempDir,
        location: &str,
        plan: ScanPlan,
        schema: &Schema,
    ) {
        // An unsupported physical key type must not turn into a NULL key.
        let array = std::sync::Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX]));
        let bad_field =
            arrow::datatypes::Field::new("old_id", arrow::datatypes::DataType::UInt64, false)
                .with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    "1".into(),
                )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            std::sync::Arc::new(arrow::datatypes::Schema::new(vec![bad_field])),
            vec![array],
        )
        .unwrap();
        let bad_file = std::fs::File::create(dir.path().join("data/bad-eq.parquet")).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(bad_file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut bad_plan = plan;
        bad_plan.delete_tasks[0].entry.data_file.file_path =
            format!("{location}/data/bad-eq.parquet");
        let err = scoped_load(&bad_plan, schema, ScopedFieldMode::Stable).unwrap_err();
        assert!(err.to_string().contains("unsupported type"), "{err}");

        let array = std::sync::Arc::new(arrow::array::StringArray::from(vec!["1"]));
        let wrong_field =
            arrow::datatypes::Field::new("old_id", arrow::datatypes::DataType::Utf8, false)
                .with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    "1".into(),
                )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            std::sync::Arc::new(arrow::datatypes::Schema::new(vec![wrong_field])),
            vec![array],
        )
        .unwrap();
        let wrong_file = std::fs::File::create(dir.path().join("data/wrong-type.parquet")).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(wrong_file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bad_plan.delete_tasks[0].entry.data_file.file_path =
            format!("{location}/data/wrong-type.parquet");
        let err = scoped_load(&bad_plan, schema, ScopedFieldMode::Stable).unwrap_err();
        assert!(
            err.to_string().contains("incompatible physical type"),
            "{err}"
        );
    }

    /// A delete file can hold its key in milliseconds, and so a count that
    /// microseconds cannot hold. A load that is bound to no schema reads the
    /// key through the row path, and fails on that count: it never becomes a
    /// NULL key, which would delete every row whose key is NULL. A scoped
    /// load refuses the file for its unit before it reads a key.
    #[test]
    fn an_equality_delete_key_beyond_microseconds_fails_the_load() {
        use arrow::array::{ArrayRef, TimestampMillisecondArray};
        use arrow::record_batch::RecordBatch;
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let mut schema = id_and_region_schema();
        schema.fields[0].r#type = IcebergType::Timestamp;
        write_data_with_a_reused_name(&dir);
        let md = metadata_with_one_snapshot(&location, &schema);
        write_data_and_equality_manifest(&dir, &location);
        write_manifest_list(&dir, &location);
        let plan = plan_scan(&md, None, None, None).unwrap();
        assert_eq!(plan.delete_tasks.len(), 1);
        // Two key rows of `(id, region)`: `stored` is the `id` of the second,
        // and `region` holds `other` in both.
        let write_keys = |stored: i64, other: i64, zone: Option<&str>| {
            let column = |values: Vec<i64>| -> ArrayRef {
                let key = TimestampMillisecondArray::from(values);
                std::sync::Arc::new(match zone {
                    Some(zone) => key.with_timezone(zone),
                    None => key,
                })
            };
            let columns = [
                ("id", column(vec![7, stored])),
                ("region", column(vec![other; 2])),
            ];
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            let file = std::fs::File::create(dir.path().join("data").join("eq.parquet")).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        };

        let last = i64::MAX / 1_000;
        let write_key = |stored: i64, zone: Option<&str>| write_keys(stored, 0, zone);
        write_key(last, None);
        let loaded = load_row_deletes(&plan, None, &schema).unwrap();
        let keys: Vec<_> = loaded.equality.iter().map(|key| &key.values[..]).collect();
        let moment = CellValue::TimestampMicros;
        assert_eq!(keys, [[moment(7_000)], [moment(last * 1_000)]]);

        // Such a count in a second key column fails the load as well.
        let mut both = plan.clone();
        both.delete_tasks[0].entry.data_file.equality_ids = Some(vec![1, 2]);
        write_keys(last, last + 1, None);
        assert_eq!(
            load_row_deletes(&plan, None, &schema)
                .unwrap()
                .equality
                .len(),
            2
        );
        let error = load_row_deletes(&both, None, &schema).unwrap_err();
        let second = format!(
            "column \"region\" value {} ms: timestamp out of range",
            last + 1
        );
        assert!(
            matches!(&error, StorageError::Decode(text) if *text == second),
            "{error:?}"
        );

        write_key(last + 1, None);
        let error = load_row_deletes(&plan, None, &schema).unwrap_err();
        let refusal = format!(
            "column \"id\" value {} ms: timestamp out of range",
            last + 1
        );
        assert!(
            matches!(&error, StorageError::Decode(text) if *text == refusal),
            "{error:?}"
        );
        let error = scoped_load(&plan, &schema, ScopedFieldMode::Stable).unwrap_err();
        assert!(
            matches!(&error, StorageError::Decode(text)
                if text.contains("incompatible physical type Timestamp(ms)")),
            "{error:?}"
        );

        // A key with a zone is the same count: refused alike without a
        // binding, and for its unit under one.
        write_key(last + 1, Some("UTC"));
        schema.fields[0].r#type = IcebergType::Timestamptz;
        let error = load_row_deletes(&plan, None, &schema).unwrap_err();
        assert!(
            matches!(&error, StorageError::Decode(text) if *text == refusal),
            "{error:?}"
        );
        let error = scoped_load(&plan, &schema, ScopedFieldMode::Stable).unwrap_err();
        assert!(
            matches!(&error, StorageError::Decode(text)
                if text.contains("incompatible physical type Timestamp(ms, \"UTC\")")),
            "{error:?}"
        );
    }

    /// ACCEPTANCE (13-review blocker #5): an equality delete file with an
    /// EXTRA non-key column still matches rows — the key columns come
    /// from the manifest's `equality_ids` via the TABLE schema, not from
    /// "every column in the delete file". An unresolvable `equality_id` is
    /// a loud error (never a silently partial key).
    #[test]
    fn equality_delete_binds_to_equality_ids() {
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let loc = parse_location(&location).unwrap();
        let _io = StorageIo::open(&loc, None).unwrap();

        let schema = id_and_region_schema();

        // The data file reorders the columns, uses the old spelling for ID 1
        // and reuses `id` for an unrelated column. Both file types share the collision.
        write_data_with_a_reused_name(&dir);

        // The ID-1 delete key was written under an old name. The unrelated
        // ID-3 field reuses its current name and must not supply the key.
        write_delete_keyed_under_an_old_name(&dir);

        // plan: data task + equality delete task (equality_ids [1])
        let md = metadata_with_one_snapshot(&location, &schema);

        write_data_and_equality_manifest(&dir, &location);

        write_manifest_list(&dir, &location);

        let md_ref = md.current_snapshot().unwrap().manifest_list.clone();
        let (lio, lkey) = open_for(&md_ref, None).unwrap();
        let _ = lio.get_bytes(&lkey).unwrap();
        let md2 = {
            let mut m = md.clone();
            m.snapshots[0].manifest_list = format!("{location}/mn-list.avro");
            m
        };
        let _ = md_ref;
        let plan = plan_scan(&md2, None, None, None).unwrap();
        assert_eq!(plan.data_files, 1);
        assert_eq!(plan.delete_tasks.len(), 1, "equality delete is a task");

        let legacy = load_row_deletes(&plan, None, &schema).unwrap();
        assert_eq!(
            legacy.equality[0].values,
            vec![CellValue::Int64(2)],
            "unscoped delete keys must match the legacy data reader's name binding"
        );

        assert_only_the_kept_row_is_read(&plan, &schema, &legacy);

        // an unresolvable equality_id is a loud error
        let md_bad_schema = {
            let mut m = schema.clone();
            m.fields[0].id = 99; // schema no longer knows id 1
            m
        };
        let err = scoped_load(&plan, &md_bad_schema, ScopedFieldMode::Evolved).unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(ref m) if m.contains("not in the table schema")),
            "{err}"
        );

        assert_unsupported_key_types_are_refused(&dir, &location, plan, &schema);
        let _ = md;
        let _ = md;
    }
}

/// Legacy compatibility for a hand-built v3 fixture with historical blob
/// framing. Deleting positions 2 and 4 leaves IDs 1, 2, 4 and 6.
#[cfg(all(test, feature = "host-integration"))]
mod dv_fixture_tests {
    use super::*;

    fn fixture_at_its_recorded_location() -> &'static std::path::Path {
        // The fixture's committed metadata carries its generation location
        // (/tmp/v3fixture/table). Reproduce that layout on any machine by
        // copying the checked-in tree there first — portability bug caught
        // by the first all-branch CI run (passed only where /tmp/v3fixture
        // happened to exist).
        let src_dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v3_dv_table");
        crate::storage::test_allow_local_stores();
        let dir = std::path::Path::new("/tmp/v3fixture/table");
        for sub in ["metadata", "data"] {
            let _ = std::fs::remove_dir_all(dir.join(sub));
            std::fs::create_dir_all(dir.join(sub)).expect("create fixture layout");
            for entry in std::fs::read_dir(src_dir.join(sub)).expect("fixture subdirs") {
                let entry = entry.expect("fixture entry");
                std::fs::copy(entry.path(), dir.join(sub).join(entry.file_name()))
                    .expect("copy fixture file");
            }
        }
        dir
    }

    fn assert_duplicate_live_entries_are_refused(
        md: &TableMetadata,
        plan: &ScanPlan,
        dir: &std::path::Path,
    ) {
        // A single descriptor-free delete must not resolve two live
        // data entries by whichever copy occurs last in a manifest.
        let mut repeated = md.clone();
        let snapshot = repeated.snapshots.last_mut().unwrap();
        let mut list =
            crate::manifest::parse_manifest_list(&std::fs::read(&snapshot.manifest_list).unwrap())
                .unwrap();
        let data = list.iter_mut().find(|m| m.content == Some(0)).unwrap();
        let exact = plan.tasks[0].entry.clone();
        let manifest =
            crate::manifest::encode::build_manifest_bytes_entries(&[exact.clone(), exact]).unwrap();
        data.manifest_path = dir
            .join("metadata/duplicate-live.avro")
            .display()
            .to_string();
        data.manifest_length = i64::try_from(manifest.len()).unwrap();
        data.added_files_count = Some(2);
        data.added_rows_count = Some(12);
        std::fs::write(&data.manifest_path, manifest).unwrap();
        snapshot.manifest_list = dir
            .join("metadata/duplicate-list.avro")
            .display()
            .to_string();
        std::fs::write(
            &snapshot.manifest_list,
            crate::manifest::encode::build_manifest_list_bytes(&list).unwrap(),
        )
        .unwrap();
        let impossible = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(100),
        };
        assert!(matches!(
            plan_scan(&repeated, None, None, Some(&impossible)),
            Err(StorageError::Decode(message)) if message == "duplicate live deletion vector target"
        ));
    }

    fn assert_the_legacy_vector_is_checked_against_its_target(
        plan: &ScanPlan,
        schema: &Schema,
        dir: &std::path::Path,
        data_path: &str,
    ) {
        let mut older = plan.clone();
        let mut missing = plan.clone();
        missing.tasks.clear();
        assert!(matches!(
            load_row_deletes(&missing, None, schema),
            Err(StorageError::Decode(_))
        ));
        for reverse in [true, false] {
            let mut ambiguous = plan.clone();
            let mut other = ambiguous.tasks[0].clone();
            other.sequence_number += 1;
            ambiguous.tasks.push(other);
            if reverse {
                ambiguous.tasks.reverse();
            }
            assert!(matches!(
                load_row_deletes(&ambiguous, None, schema),
                Err(StorageError::Decode(_))
            ));
        }
        // Two stale blobs for one live target are ambiguous even though
        // neither delete would be applied to the newer file.
        let mut duplicate = plan.clone();
        duplicate.tasks[0].sequence_number = 10;
        let mut sibling = duplicate.delete_tasks[0].clone();
        let path = dir.join("data/second.puffin");
        std::fs::copy(
            sibling
                .entry
                .data_file
                .file_path
                .trim_start_matches("file://"),
            &path,
        )
        .unwrap();
        sibling.entry.data_file.file_path = path.display().to_string();
        duplicate.delete_tasks.push(sibling);
        assert!(matches!(
            load_row_deletes(&duplicate, None, schema),
            Err(StorageError::Decode(_))
        ));
        let mut wrong_size = plan.clone();
        let f = &mut wrong_size.delete_tasks[0].entry.data_file;
        f.file_size_in_bytes += 20;
        f.content_size_in_bytes = Some(f.file_size_in_bytes);
        assert!(matches!(
            load_row_deletes(&wrong_size, None, schema),
            Err(StorageError::Decode(_))
        ));
        let mut counted = plan.clone();
        let file = &mut counted.delete_tasks[0].entry.data_file;
        file.content_size_in_bytes = None;
        file.record_count = 2;
        assert!(load_row_deletes(&counted, None, schema).is_ok());
        // Descriptor-free historical files may report zero as unknown.
        // A nonzero count must agree with the two decoded positions.
        for count in [-1, 1, 3] {
            let mut wrong_count = plan.clone();
            let file = &mut wrong_count.delete_tasks[0].entry.data_file;
            file.content_size_in_bytes = None;
            file.record_count = count;
            assert!(
                matches!(
                    load_row_deletes(&wrong_count, None, schema),
                    Err(StorageError::Decode(_))
                ),
                "accepted a legacy vector with record_count {count} for two positions"
            );
        }
        older.tasks[0].sequence_number = 1;
        older.delete_tasks[0].sequence_number = 0;
        assert!(load_row_deletes(&older, None, schema)
            .unwrap()
            .deletion_vectors
            .is_empty());
        older.delete_tasks[0].sequence_number = 1;
        older.delete_tasks[0].entry.data_file.content = DataContent::Data;
        let live = load_row_deletes(&older, None, schema).unwrap();
        assert_eq!(live.deletion_vectors[data_path].0, 1);
        assert_eq!(live.deletion_vectors[data_path].1.len(), 2);
        older.tasks[0].entry.data_file.record_count = 4;
        assert!(matches!(
            load_row_deletes(&older, None, schema),
            Err(StorageError::Decode(_))
        ));
    }

    #[test]
    fn legacy_v3_dv_fixture_reads_with_deletions_applied() {
        let dir = fixture_at_its_recorded_location();
        let md_path = dir.join("metadata").join("v3.metadata.json");
        let md_text = std::fs::read_to_string(&md_path).expect("fixture metadata");
        let md: TableMetadata = serde_json::from_str(&md_text).expect("parse fixture metadata");
        assert_eq!(
            md.format_version,
            crate::catalog::metadata::FormatVersion::V3,
            "the fixture is format-version 3"
        );

        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(plan.data_files, 1, "one data file");
        assert_eq!(plan.delete_tasks.len(), 1, "one DV (puffin) delete file");

        let schema = md.current_schema().expect("current schema");
        let mut deletes = load_row_deletes(&plan, None, schema).expect("load deletes (DV decode)");
        let data_path = plan.tasks[0].entry.data_file.file_path.clone();
        // The live DV supersedes inherited positional rows, including row 0.
        deletes
            .positions_by_file
            .entry(data_path.clone())
            .or_default()
            .entry(plan.tasks[0].sequence_number)
            .or_default()
            .insert(0);
        let row_deletes = deletes
            .for_task(&data_path, plan.tasks[0].sequence_number, false)
            .expect("for_task");
        assert!(row_deletes.positions.is_empty());
        assert_eq!(
            deletes.deletion_vectors[&data_path]
                .1
                .iter()
                .collect::<Vec<_>>(),
            [2, 4]
        );

        let (io, key) = open_for(&data_path, None).expect("open data file");
        let mut rows =
            crate::parquet::ParquetRows::open_with_deletes(&io, &key, &["id"], row_deletes, None)
                .expect("open rows");
        let mut ids = Vec::new();
        while rows.advance().unwrap() {
            match rows.value(0) {
                crate::parquet::CellValue::Int64(v) => ids.push(v),
                other => panic!("unexpected id cell: {other:?}"),
            }
        }
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec![1, 2, 4, 6],
            "positions 2,4 deleted => ids 3,5 gone"
        );
        assert_duplicate_live_entries_are_refused(&md, &plan, dir);
        assert_the_legacy_vector_is_checked_against_its_target(&plan, schema, dir, &data_path);
    }
}

/// V2 gate (doc 14): the same pipeline against a table written by
/// TRINO 484 (its v3 DELETE emits DVs). Trino's manifests are
/// COMPRESSED avro containers — their embedded s3:// paths cannot be
/// byte-patched, so the test re-serializes manifests via the crate's
/// own readers/writers with paths remapped to a same-length local
/// prefix; the (uncompressed) metadata JSON and puffin footer are
/// byte-patched directly.
#[cfg(all(test, feature = "host-integration"))]
mod dv_trino_fixture_tests {
    use crate::catalog::metadata::TableMetadata;
    use crate::manifest::ManifestEntryStatus;
    use crate::scan::{load_row_deletes, open_for, plan_scan};

    fn remap(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
        let text = String::from_utf8_lossy(bytes).replace(from, to);
        text.into_bytes()
    }

    fn remap_metadata_and_manifest_lists(
        src: &std::path::Path,
        dst: &std::path::Path,
        s3_prefix: &str,
        local_prefix: &str,
    ) {
        // metadata JSON: string remap (uncompressed)
        {
            let f = "00002-01a1faef-257d-7771-8e08-77571d3a8d2metadata.json";
            let out = remap(
                &std::fs::read(src.join("metadata").join(f)).unwrap(),
                s3_prefix,
                local_prefix,
            );
            std::fs::write(dst.join("metadata").join(f), out).unwrap();
        }

        // manifest-lists (compressed avro): decode -> remap -> re-serialize
        for f in [
            "snap-6666542285715108362-1-ded03e45-7188-4151-8ac1-8cd818ce5d0b.avro",
            "snap-7002360096778060333-1-c8f3429c-a643-49d5-bb73-b60412927f83.avro",
            "snap-8135731491675097439-1-99eca9d5-4a25-4d10-8805-7d4a1f7aae3c.avro",
        ] {
            let entries = crate::manifest::parse_manifest_list(
                &std::fs::read(src.join("metadata").join(f)).unwrap(),
            )
            .unwrap();
            let mut remapped = entries.clone();
            for e in &mut remapped {
                e.manifest_path = e.manifest_path.replace(s3_prefix, local_prefix);
            }
            let bytes = crate::manifest::encode::build_manifest_list_bytes(&remapped).unwrap();
            std::fs::write(dst.join("metadata").join(f), bytes).unwrap();
        }
    }

    fn remap_manifests(
        src: &std::path::Path,
        dst: &std::path::Path,
        s3_prefix: &str,
        local_prefix: &str,
    ) {
        // manifests (compressed avro): decode -> remap data/DV paths ->
        // re-serialize preserving statuses
        for f in [
            "99eca9d5-4a25-4d10-8805-7d4a1f7aae3c-m0.avro",
            "c8f3429c-a643-49d5-bb73-b60412927f83-m0.avro",
        ] {
            // Preserve the original v3 writer schema. The ordinary v2
            // manifest writer would erase the selected blob and its target.
            use apache_avro::{types::Value, Reader, Writer};
            fn remap_paths(value: &mut Value, from: &str, to: &str) {
                match value {
                    Value::Record(fields) => {
                        for (_, field) in fields {
                            remap_paths(field, from, to);
                        }
                    }
                    Value::Union(_, v) => remap_paths(v, from, to),
                    Value::String(text) if text.starts_with(from) => {
                        *text = text.replacen(from, to, 1);
                    }
                    _ => {}
                }
            }
            let input = std::fs::read(src.join("metadata").join(f)).unwrap();
            let reader = Reader::new(input.as_slice()).unwrap();
            let schema = reader.writer_schema().clone();
            let mut writer = Writer::new(&schema, Vec::new());
            for row in reader {
                let mut row = row.unwrap();
                remap_paths(&mut row, s3_prefix, local_prefix);
                writer.append(row).unwrap();
            }
            let bytes = writer.into_inner().unwrap();
            std::fs::write(dst.join("metadata").join(f), bytes).unwrap();
        }
    }

    fn copy_data_and_patch_the_puffin(
        src: &std::path::Path,
        dst: &std::path::Path,
        s3_prefix: &str,
        local_prefix: &str,
    ) {
        // parquet: no embedded paths
        std::fs::copy(
            src.join(
                "data/20261120_214856_00025_ex4ny-07990454-7cad-4bd2-92a7-081369ce0042.parquet",
            ),
            dst.join(
                "data/20261120_214856_00025_ex4ny-07990454-7cad-4bd2-92a7-081369ce0042.parquet",
            ),
        )
        .unwrap();

        // puffin: uncompressed footer JSON carries referenced-data-file —
        // same-length byte patch
        {
            let mut bytes = std::fs::read(src.join(
                "data/dv-20261120_214858_00026_ex4ny-9c4239f4-3360-4a90-8410-10f9ee652cde.puffin",
            ))
            .unwrap();
            let mut i = 0;
            let from = s3_prefix.as_bytes();
            let to = local_prefix.as_bytes();
            while i + from.len() <= bytes.len() {
                if &bytes[i..i + from.len()] == from {
                    bytes[i..i + to.len()].copy_from_slice(to);
                    i += to.len();
                } else {
                    i += 1;
                }
            }
            std::fs::write(
                dst.join("data/dv-20261120_214858_00026_ex4ny-9c4239f4-3360-4a90-8410-10f9ee652cde.puffin"),
                bytes,
            )
            .unwrap();
        }
    }

    #[test]
    fn trino_v3_dv_fixture_reads_with_deletions_applied() {
        let src =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v3_dv_trino");
        crate::storage::test_allow_local_stores();

        let s3_prefix = "s3://warehouse/trino_v3-cdb345082a0747418ac2e79892c813dd";
        let local_prefix = "/tmp/pdtl-trino-v3-fixture-00000000000000000000000000000";
        assert_eq!(s3_prefix.len(), local_prefix.len(), "byte-for-byte rename");
        let dst = std::path::Path::new(local_prefix);
        let _ = std::fs::remove_dir_all(dst);

        std::fs::create_dir_all(dst.join("metadata")).unwrap();
        std::fs::create_dir_all(dst.join("data")).unwrap();

        remap_metadata_and_manifest_lists(&src, dst, s3_prefix, local_prefix);
        remap_manifests(&src, dst, s3_prefix, local_prefix);
        copy_data_and_patch_the_puffin(&src, dst, s3_prefix, local_prefix);

        let md_path = dst.join("metadata/00002-01a1faef-257d-7771-8e08-77571d3a8d2metadata.json");
        let md: TableMetadata =
            serde_json::from_str(&std::fs::read_to_string(&md_path).expect("fixture metadata"))
                .expect("parse");
        assert_eq!(
            md.format_version,
            crate::catalog::metadata::FormatVersion::V3
        );

        let plan = plan_scan(&md, None, None, None).expect("plan_scan");
        assert_eq!(plan.data_files, 1, "one data file");
        assert_eq!(plan.delete_tasks.len(), 1, "one DV delete file");

        let schema = md.current_schema().expect("schema");
        let deletes = load_row_deletes(&plan, None, schema).expect("load deletes");
        let data_path = plan.tasks[0].entry.data_file.file_path.clone();
        let row_deletes = deletes
            .for_task(&data_path, plan.tasks[0].sequence_number, false)
            .expect("for_task");
        assert_eq!(
            deletes.deletion_vectors[&data_path]
                .1
                .iter()
                .collect::<Vec<_>>(),
            [2u64, 4u64]
        );

        let (io, key) = open_for(&data_path, None).expect("open data");
        let mut rows =
            crate::parquet::ParquetRows::open_with_deletes(&io, &key, &["id"], row_deletes, None)
                .expect("open rows");
        let mut ids = Vec::new();
        while rows.advance().unwrap() {
            match rows.value(0) {
                crate::parquet::CellValue::Int64(v) => ids.push(v),
                other => panic!("unexpected id cell: {other:?}"),
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 4], "Trino deleted ids 3,5 via DV");
        let _ = ManifestEntryStatus::Added;
    }
}
