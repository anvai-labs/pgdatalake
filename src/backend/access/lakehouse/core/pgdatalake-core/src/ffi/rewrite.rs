//! Pinned v2 replacement. SQL owns permissions and the managed cut.
//! Only a fresh write handle can be prepared, then consumed once.
use super::{panic_message, set_err, store_encoded, WriteSession};
use crate::catalog::{
    metadata::{FormatVersion, IcebergType, TableMetadata},
    publication::{certified_transport_carrier, hex_digest, sha256, REWRITE_KEY, REWRITE_OUTPUTS},
};
use crate::parquet::{
    CellValue, IcebergFields, ParquetRows, ScopedFieldMode, ScopedFields, NO_ABSENT_FIELDS,
};
use crate::session::{AppendOutcome, CommitIntent};
use crate::snapshot_write::DeletedDataFile;
use crate::storage::{ReadInterrupt, StorageError};
use crate::writer::emission::Encoded;
use anvai_io_writer::{
    select_tier, KeyRange, KeyStats, SortField, SortLimits, Sorter, TierFile, SORT_LIMIT,
    TIER_RATIO,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::c_char;

type Result<T> = std::result::Result<T, StorageError>;
fn invalid(message: &str) -> StorageError {
    StorageError::Config(message.into())
}
fn conflict() -> StorageError {
    StorageError::Conflict("replacement source changed".into())
}
fn unknown() -> StorageError {
    StorageError::CommitStateUnknown("verify replacement before retrying".into())
}

/// The outcome of a commit whose result was lost on the way back.
fn unknown_after(what: &str) -> StorageError {
    StorageError::CommitStateUnknown(format!("{what}; verify replacement before retrying"))
}

/// Starts a refusal of the table's sort order, which SQL reports as such.
const SORT_ORDER: &str = "unsupported sort order: ";
/// Temporary runs of one sort, each an open file.
const SORT_RUNS: usize = 64;

/// The table's default order at the pin, as far as this writer sorts by it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct Order {
    pub(super) id: i32,
    pub(super) fields: Vec<SortField>,
}

/// Resolve the order that a sorted rewrite would give the files. Anything
/// this writer cannot compare exactly as Iceberg does is refused.
pub(super) fn sort_order(md: &TableMetadata) -> Result<Order> {
    let refuse = |what: &str| StorageError::Config(format!("{SORT_ORDER}{what}"));
    let id = md
        .default_sort_order_id
        .ok_or_else(|| refuse("the table has no default sort order"))?;
    let mut named = md.sort_orders.iter().filter(|o| o.order_id == id);
    let (Some(order), None) = (named.next(), named.next()) else {
        return Err(refuse(
            "the default order is missing, unreadable or ambiguous",
        ));
    };
    let schema = md.current_schema().ok_or_else(conflict)?;
    let mut fields = Vec::<SortField>::with_capacity(order.fields.len());
    for key in &order.fields {
        if key.transform != "identity" {
            return Err(refuse("only identity transforms are sorted"));
        }
        let integer = schema.fields.iter().any(|f| {
            f.id == key.source_id && matches!(f.r#type, IcebergType::Int | IcebergType::Long)
        });
        if !integer {
            return Err(refuse("only top-level int and long columns are sorted"));
        }
        if fields.iter().any(|f| f.field_id == key.source_id) {
            return Err(refuse("a column is named twice"));
        }
        let descending = match key.direction.as_str() {
            "asc" => false,
            "desc" => true,
            _ => return Err(refuse("unknown direction")),
        };
        let nulls_first = match key.null_order.as_str() {
            "nulls-first" => true,
            "nulls-last" => false,
            _ => return Err(refuse("unknown null order")),
        };
        fields.push(SortField {
            field_id: key.source_id,
            descending,
            nulls_first,
        });
    }
    Ok(Order {
        id: i32::try_from(id)
            .ok()
            .filter(|&id| id > 0)
            .ok_or_else(|| refuse("the order ID is out of range"))?,
        fields,
    })
}

/// How a sorted rewrite goes about it. `tiered` takes only the files that
/// [`select_tier`] names, instead of all.
#[derive(Clone, Copy)]
struct Sort {
    limits: SortLimits,
    tiered: bool,
}

#[derive(serde::Serialize)]
pub(super) struct Limits {
    pub(super) min_files: i32,
    pub(super) min_bytes: i64,
    pub(super) max_file: i64,
}
impl Limits {
    pub(super) fn select(&self, bytes: i64) -> bool {
        bytes <= self.max_file
    }
    pub(super) fn eligible(&self, files: usize, bytes: i64) -> bool {
        usize::try_from(self.min_files).is_ok_and(|least| files >= least) && bytes >= self.min_bytes
    }
}

#[derive(serde::Serialize)]
struct Report {
    operation_id: String,
    source_snapshot: i64,
    new_snapshot: Option<i64>,
    files_in: usize,
    bytes_in: i64,
    files_out: usize,
    bytes_out: i64,
    output_is_estimate: bool,
    status: &'static str,
}

type FileSet = BTreeMap<String, (i64, i64)>;

/// One live or new file, as far as a replacement proves it.
struct Output {
    path: String,
    counts: (i64, i64),
    /// Data sequence number, zero for a file that is not committed yet.
    sequence: i64,
    sort_order: Option<i32>,
    /// Bounds of every column, of which a sort binds those of its first key.
    lower: BTreeMap<i64, Vec<u8>>,
    upper: BTreeMap<i64, Vec<u8>>,
    nulls: BTreeMap<i64, i64>,
}

/// An `int` or `long` bound. A column that was widened keeps the short form.
fn integer(bound: Option<&Vec<u8>>) -> Option<i64> {
    let bytes = bound?.as_slice();
    if let Ok(long) = bytes.try_into() {
        return Some(i64::from_le_bytes(long));
    }
    Some(i32::from_le_bytes(bytes.try_into().ok()?).into())
}

/// The host's check for a cancel, for work that reads nothing.
fn probe(ws: &WriteSession) -> impl Fn() -> std::result::Result<(), String> {
    let interrupt = ws.io.read_interrupt().cloned();
    move || match &interrupt {
        Some(interrupt) => interrupt.check().map_err(|e| e.to_string()),
        None => Ok(()),
    }
}

/// The paths that a tiered sort of these files takes.
fn tier(
    files: &[Output],
    order: &Order,
    target: usize,
    probe: &dyn Fn() -> std::result::Result<(), String>,
) -> Result<BTreeSet<String>> {
    let key = order.fields.first().ok_or_else(conflict)?;
    let view = files
        .iter()
        .map(|f| {
            let stats = KeyStats {
                rows: f.counts.0,
                nulls: f.nulls.get(&key.field_id).copied(),
                lower: integer(f.lower.get(&key.field_id)),
                upper: integer(f.upper.get(&key.field_id)),
            };
            Ok(TierFile {
                path: &f.path,
                bytes: u64::try_from(f.counts.1).map_err(|_| conflict())?,
                sequence: f.sequence,
                claimed: f.sort_order == Some(order.id),
                range: KeyRange::new(stats, key.descending, key.nulls_first),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let taken = select_tier(&view, target as u64, probe).map_err(StorageError::Config)?;
    Ok(files
        .iter()
        .zip(taken)
        .filter(|(_, taken)| *taken)
        .map(|(f, _)| f.path.clone())
        .collect())
}

fn output_digest(files: &[Output], order: Option<&Order>) -> Result<String> {
    // BTreeMap fixes the order independently of manifest grouping.
    let bytes = if let Some(order) = order {
        let first = order.fields.first().ok_or_else(conflict)?.field_id;
        let files = files
            .iter()
            .map(|f| {
                if f.sort_order != Some(order.id) {
                    return Err(conflict());
                }
                let range = (f.lower.get(&first), f.upper.get(&first));
                Ok((&f.path, (f.counts, order.id, range)))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        serde_json::to_vec(&files)
    } else {
        let files = files
            .iter()
            .map(|f| (&f.path, f.counts))
            .collect::<BTreeMap<_, _>>();
        serde_json::to_vec(&files)
    }
    .map_err(|e| invalid(&e.to_string()))?;
    Ok(hex_digest(sha256(&bytes)))
}

pub(super) struct Prepared {
    base: std::sync::Arc<TableMetadata>,
    order: Option<Order>,
    retained: FileSet,
    outputs: Option<String>,
    report: Report,
    deleted: Vec<DeletedDataFile>,
}

pub(super) fn matches_rewrite(
    parent: Option<i64>,
    operation: &str,
    id: Option<&str>,
    source: i64,
    expected: &str,
) -> bool {
    parent == Some(source) && operation == "replace" && id == Some(expected)
}

fn metadata(ws: &WriteSession) -> Result<TableMetadata> {
    let namespaces = ws.namespace.iter().map(String::as_str).collect::<Vec<_>>();
    let md = ws
        .client
        .resolve_write_view(&ws.state, &namespaces, &ws.table, true)?;
    // resolve_metadata has checked table identity and snapshot history.
    let mut schemas = BTreeSet::new();
    let mut specs = BTreeSet::new();
    if md.schemas.iter().any(|s| !schemas.insert(s.schema_id))
        || md.partition_specs.iter().any(|s| !specs.insert(s.spec_id))
        || !md.replacement_sequences_valid()
        || Some(md.current_schema_id) != ws.state.schema_id
        || md.default_partition_spec_id != Some(ws.state.partition_spec_id)
        || md.properties != ws.state.properties
    {
        return Err(conflict());
    }
    if md.format_version != FormatVersion::V2
        || certified_transport_carrier(&md)
        || md.partition_spec(ws.state.partition_spec_id).is_none()
        || md.partition_specs.iter().any(|s| !s.fields.is_empty())
    {
        return Err(invalid("requires unpartitioned uncertified v2"));
    }
    let fields = &md.current_schema().ok_or_else(conflict)?.fields;
    let mut ids = BTreeSet::new();
    if fields
        .iter()
        .any(|f| !(1..=i64::from(i32::MAX)).contains(&f.id) || !ids.insert(f.id))
    {
        return Err(invalid("expected unique positive 32-bit Iceberg field IDs"));
    }
    if fields.len() != ws.columns.len()
        || fields.is_empty()
        || fields
            .iter()
            .any(|f| f.required != ws.state.required_ids.contains(&f.id))
        || !fields.iter().all(|f| {
            ws.columns
                .iter()
                .filter(|c| c.name == f.name && c.field_id == Some(f.id) && c.ty == f.r#type)
                .count()
                == 1
        })
    {
        return Err(invalid("incomplete writer schema"));
    }
    Ok(md)
}

impl Prepared {
    // A summary identifies the operation, but does not establish which
    // files a reader will see. Prove the live delta before moving a base.
    fn verify_child(&mut self, ws: &WriteSession, md: &TableMetadata) -> Result<()> {
        let r = &mut self.report;
        let current = md.current_snapshot().ok_or_else(conflict)?;
        let parent = md.snapshot(r.source_snapshot).ok_or_else(conflict)?;
        let sequence = current.sequence_number.ok_or_else(conflict)?;
        // Other branches can consume sequence numbers before or after
        // main moves. The child must still advance its parent and agree
        // with its own newly added files.
        if sequence <= parent.sequence_number.unwrap_or(0).max(0)
            || sequence > md.last_sequence_number.ok_or_else(conflict)?
            || current.schema_id != Some(md.current_schema_id)
            || current.first_row_id.is_some()
            || md.snapshots.iter().any(|s| {
                s.snapshot_id != current.snapshot_id && s.sequence_number == Some(sequence)
            })
        {
            return Err(conflict());
        }
        let summary = &current.summary;
        if !matches_rewrite(
            current.parent_snapshot_id,
            summary.get("operation").map_or("", String::as_str),
            summary.get(REWRITE_KEY).map(String::as_str),
            r.source_snapshot,
            &r.operation_id,
        ) || r.new_snapshot.is_some_and(|id| id != current.snapshot_id)
            || Some(parent) != self.base.snapshot(r.source_snapshot)
            || md.current_schema() != self.base.current_schema()
            || md.partition_spec(ws.state.partition_spec_id)
                != self.base.partition_spec(ws.state.partition_spec_id)
        {
            return Err(conflict());
        }
        let live = live_files(
            ws,
            md,
            current.snapshot_id,
            Some((&self.retained, sequence)),
        )?;
        let mut outputs = live
            .iter()
            .map(|f| (f.path.clone(), f.counts))
            .collect::<FileSet>();
        for (path, counts) in &self.retained {
            if outputs.remove(path).as_ref() != Some(counts) {
                return Err(conflict());
            }
        }
        if outputs.is_empty()
            || (self.order.is_none() && outputs.len() >= self.deleted.len())
            || self
                .deleted
                .iter()
                .any(|f| outputs.contains_key(&f.file_path))
        {
            return Err(conflict());
        }
        let added = live
            .into_iter()
            .filter(|f| outputs.contains_key(&f.path))
            .collect::<Vec<_>>();
        let digest = output_digest(&added, self.order.as_ref())?;
        if summary.get(REWRITE_OUTPUTS) != Some(&digest)
            || self
                .outputs
                .as_ref()
                .is_some_and(|expected| expected != &digest)
        {
            return Err(conflict());
        }
        let rows = self
            .deleted
            .iter()
            .try_fold(0_i64, |n, f| n.checked_add(f.record_count))
            .ok_or_else(conflict)?;
        let (added, bytes) = totals(&outputs).ok_or_else(conflict)?;
        if rows != added
            || (self.outputs.is_some() && (r.files_out != outputs.len() || r.bytes_out != bytes))
        {
            return Err(conflict());
        }
        let files_in = crate::num::recorded(r.files_in, "rewritten file count")?;
        let files_out = crate::num::recorded(outputs.len(), "rewrite output count")?;
        for (key, expected) in [
            ("deleted-data-files", files_in),
            ("removed-files-size", r.bytes_in),
            ("deleted-records", rows),
            ("added-data-files", files_out),
            ("added-files-size", bytes),
            ("added-records", added),
        ] {
            if summary.get(key) != Some(&expected.to_string()) {
                return Err(conflict());
            }
        }
        self.outputs = Some(digest);
        r.files_out = outputs.len();
        r.bytes_out = bytes;
        r.new_snapshot = Some(current.snapshot_id);
        r.status = "replayed";
        Ok(())
    }
}

impl Report {
    fn emit(
        &mut self,
        ws: &mut WriteSession,
        file: Encoded,
        order: Option<&Order>,
        dry: bool,
    ) -> Result<()> {
        let sorted = file.sorted;
        self.files_out += 1;
        self.bytes_out = i64::try_from(file.bytes)
            .ok()
            .and_then(|bytes| self.bytes_out.checked_add(bytes))
            .ok_or_else(|| invalid("output overflow"))?;
        if !dry {
            store_encoded(ws, file).map_err(StorageError::Config)?;
            // Only the encoder's own check of the rows makes this claim.
            if let (true, Some(order), Some(stored)) = (sorted, order, ws.flushed.last_mut()) {
                stored.sort_order_id = Some(order.id);
            }
        }
        Ok(())
    }

    fn encode(
        &mut self,
        ws: &mut WriteSession,
        md: &TableMetadata,
        inputs: &[DeletedDataFile],
        dry: bool,
    ) -> Result<()> {
        let total = decode(ws, md, inputs, |ws, cells| {
            if let Some(file) = ws.writer.push(cells).map_err(StorageError::Config)? {
                self.emit(ws, file, None, dry)?;
            }
            Ok(())
        })?;
        if let Some(file) = ws.writer.finish().map_err(StorageError::Config)? {
            self.emit(ws, file, None, dry)?;
        }
        check_total(ws, self.files_out, total, dry)
    }

    /// Encode the inputs in the table's order. Nothing is uploaded before
    /// every input has been read. Says whether there is anything to replace.
    fn encode_sorted(
        &mut self,
        ws: &mut WriteSession,
        md: &TableMetadata,
        inputs: &[DeletedDataFile],
        (order, declared): (&Order, bool),
        limits: SortLimits,
        dry: bool,
    ) -> Result<bool> {
        let _credit = crate::memory::front::ExecutionPermit::take(limits.memory_bytes as u64)?;
        let probe = probe(ws);
        let schema = ws.writer.staged().map_err(StorageError::Config)?.schema();
        let mut sorter =
            Sorter::new(schema, &order.fields, limits, &probe).map_err(StorageError::Config)?;
        let batch_bytes = limits.input_batch_bytes();
        let total = decode(ws, md, inputs, |ws, cells| {
            match ws.writer.stage(cells, batch_bytes) {
                Ok(Some(batch)) => sorter.push(batch),
                Ok(None) => Ok(()),
                Err(e) => Err(e),
            }
            .map_err(StorageError::Config)
        })?;
        let rest = ws.writer.staged().map_err(StorageError::Config)?;
        sorter.push(rest).map_err(StorageError::Config)?;
        // Files that are in order, say so and have a fitting size gain nothing
        // from another pass.
        if sorter.arrived_sorted() && declared && packed(inputs, ws.writer.policy.target_bytes()) {
            return Ok(false);
        }
        let ordered = sorter.finish().map_err(StorageError::Config)?;
        let policy = ws.writer.policy.clone();
        let mut failed = None;
        let emitted = ordered.emit(policy, |file| {
            self.emit(ws, file, Some(order), dry).map_err(|e| {
                let text = e.to_string();
                failed = Some(e);
                text
            })
        });
        if let Some(e) = failed {
            return Err(e);
        }
        emitted.map_err(StorageError::Config)?;
        check_total(ws, self.files_out, total, dry)?;
        Ok(true)
    }
}

/// Whether a rewrite would cut about the same files. The writer closes most
/// files at about the target. It closes one early at its limit of column
/// chunks, and one row can exceed the target. Such files are not recognized,
/// so a call on them rewrites them again.
fn packed(inputs: &[DeletedDataFile], target: usize) -> bool {
    let target = i64::try_from(target).unwrap_or(i64::MAX);
    let sizes = || inputs.iter().map(|f| f.file_size_in_bytes);
    sizes().filter(|&size| size < target / 2).count() <= 1
        && sizes().all(|size| size <= target.saturating_mul(2))
}

fn check_total(ws: &WriteSession, files: usize, total: i64, dry: bool) -> Result<()> {
    if !dry
        && (ws.flushed.len() != files
            || ws.flushed.iter().map(|f| f.record_count).sum::<i64>() != total)
    {
        return Err(invalid("replacement row count changed"));
    }
    Ok(())
}

/// Read every row of the inputs in the current schema and count them.
fn decode(
    ws: &mut WriteSession,
    md: &TableMetadata,
    inputs: &[DeletedDataFile],
    mut take: impl FnMut(&mut WriteSession, &[CellValue]) -> Result<()>,
) -> Result<i64> {
    let names = ws
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect::<Vec<_>>();
    let projection = names.iter().map(String::as_str).collect::<Vec<_>>();
    let fields = &md.current_schema().ok_or_else(conflict)?.fields;
    // The physical root IDs are authoritative even for empty inputs.
    // A producer's embedded Arrow schema can be stale after evolution.
    let by_name: IcebergFields = fields
        .iter()
        .map(|f| (f.name.clone(), (f.id, f.r#type.clone())))
        .collect();
    let binding = ScopedFields {
        fields: &by_name,
        mode: ScopedFieldMode::Evolved,
        absent: &NO_ABSENT_FIELDS,
    };
    let required = names
        .iter()
        .map(|n| fields.iter().any(|f| f.name == *n && f.required))
        .collect::<Vec<_>>();
    let mut cells = Vec::with_capacity(names.len());
    let mut total = 0i64;
    for input in inputs {
        let (io, key) = crate::scan::open_for(&input.file_path, Some(&ws.state.s3))?;
        let io = match ws.io.read_interrupt() {
            Some(ReadInterrupt::Probe(probe)) => io.with_read_interrupt(Some(*probe)),
            _ => io,
        };
        let stated = io.stat_len(&key)?;
        // A negative size in the manifest matches no object.
        let size = u64::try_from(input.file_size_in_bytes)
            .ok()
            .filter(|size| *size == stated)
            .ok_or_else(conflict)?;
        let mut rows = ParquetRows::open_for_rewrite(&io, &key, size, &projection, binding)?;
        let mut count = 0;
        while rows.advance()? {
            if count % 1024 == 0 {
                if let Some(probe) = ws.io.read_interrupt() {
                    probe.check()?;
                }
            }
            cells.clear();
            for (idx, not_null) in required.iter().enumerate() {
                let v = rows.rewrite_value(idx)?;
                if *not_null && matches!(v, CellValue::Null) {
                    return Err(invalid("missing required value"));
                }
                cells.push(v);
            }
            take(ws, &cells)?;
            count += 1;
        }
        if count != input.record_count {
            return Err(conflict());
        }
        total = total
            .checked_add(count)
            .ok_or_else(|| invalid("record count overflow"))?;
    }
    Ok(total)
}

fn live_files(
    ws: &WriteSession,
    md: &TableMetadata,
    source: i64,
    child: Option<(&FileSet, i64)>,
) -> Result<Vec<Output>> {
    let mut files = Vec::new();
    let plan = crate::scan::plan_snapshot(
        md,
        md.snapshot(source).ok_or_else(conflict)?,
        md.current_schema(),
        Some(&ws.state.s3),
        None,
        crate::scan::SnapshotScope::Replacement,
        &crate::reuse::authority::ReadAuthority::PerOpen,
    )?;
    if plan.relies_on_legacy_mask {
        return Err(invalid("replacement requires independent live manifests"));
    }
    if !plan.delete_tasks.is_empty() {
        return Err(invalid("replacement cannot apply deletes"));
    }
    let mut seen = std::collections::HashSet::new();
    for task in plan.tasks {
        let file = task.entry.data_file;
        if let Some((retained, sequence)) = child {
            if !retained.contains_key(&file.file_path)
                && (task.entry.status != crate::manifest::ManifestEntryStatus::Added
                    || task.entry.snapshot_id != source
                    || task.sequence_number != sequence
                    || task.entry.file_sequence_number != Some(sequence))
            {
                return Err(conflict());
            }
        }
        crate::scan::ensure_within_table_root(&file.file_path, &md.location)?;
        if task.partitioned
            || task.partition_spec_id != ws.state.partition_spec_id
            || !file.file_format.eq_ignore_ascii_case("parquet")
            || file.record_count < 0
            || file.file_size_in_bytes <= 0
            || !seen.insert(file.file_path.clone())
        {
            return Err(invalid("unsupported or duplicate rewrite input"));
        }
        files.push(Output {
            path: file.file_path,
            counts: (file.record_count, file.file_size_in_bytes),
            sequence: task.sequence_number,
            sort_order: file.sort_order_id,
            lower: file.lower_bounds,
            upper: file.upper_bounds,
            nulls: file.null_value_counts,
        });
    }
    Ok(files)
}

/// Rows and bytes of these files.
fn totals(files: &FileSet) -> Option<(i64, i64)> {
    files
        .values()
        .try_fold((0_i64, 0_i64), |(rows, bytes), &(count, size)| {
            Some((rows.checked_add(count)?, bytes.checked_add(size)?))
        })
}

fn operation_id(
    ws: &WriteSession,
    md: &TableMetadata,
    parent: &crate::catalog::metadata::Snapshot,
    limits: &Limits,
    order: Option<&Order>,
    tiered: bool,
) -> Result<String> {
    let identity = (
        match (order, tiered) {
            (Some(_), true) => "sort_tiered/v1",
            (Some(_), false) => "sort/v1",
            (None, _) => "binpack/v1",
        },
        md.table_uuid,
        parent.snapshot_id,
        parent,
        md.current_schema(),
        md.partition_spec(ws.state.partition_spec_id),
        ws.writer.policy.identity(),
        limits,
    );
    // The sort limits stay out: they decide whether the sort can finish and
    // never what it writes, so a retry may raise them.
    let identity = match order {
        Some(order) if tiered => serde_json::to_vec(&(identity, order, TIER_RATIO)),
        Some(order) => serde_json::to_vec(&(identity, order)),
        None => serde_json::to_vec(&identity),
    }
    .map_err(|e| invalid(&e.to_string()))?;
    Ok(hex_digest(sha256(&identity)))
}

fn prepare(
    ws: &mut WriteSession,
    source: i64,
    local_base: i64,
    limits: &Limits,
    sort: Option<Sort>,
    dry: bool,
    exact: bool,
) -> Result<Prepared> {
    let tiered = sort.is_some_and(|sort| sort.tiered);
    let md = std::sync::Arc::new(metadata(ws)?);
    if local_base > 0 && local_base != source && md.current_snapshot_id != Some(local_base) {
        return Err(conflict());
    }
    let parent = md.snapshot(source).ok_or_else(conflict)?;
    // On another snapshot this is a replay or a stale call. An order that
    // cannot be sorted by then shows a change, not an unsupported table.
    let order =
        sort.map(|_| sort_order(&md))
            .transpose()
            .map_err(|e| match md.current_snapshot_id {
                Some(current) if current != source => conflict(),
                _ => e,
            })?;
    let mut report = Report {
        operation_id: operation_id(ws, &md, parent, limits, order.as_ref(), tiered)?,
        source_snapshot: source,
        new_snapshot: None,
        files_in: 0,
        bytes_in: 0,
        files_out: 0,
        bytes_out: 0,
        output_is_estimate: false,
        status: "noop",
    };
    let replay = md.current_snapshot_id != Some(source);
    let current = md.current_snapshot().ok_or_else(conflict)?;
    if ws.state.last_sequence_number != md.last_sequence_number
        || ws.state.base_snapshot_id != Some(current.snapshot_id)
        || ws.state.base_manifest_list.as_ref() != Some(&current.manifest_list)
    {
        return Err(conflict());
    }
    let mut retained = FileSet::new();
    let mut deleted = Vec::new();
    // A tiered selection has found a reason to rewrite. Files that arrive in
    // order are then no reason to stop.
    let mut declared = !tiered;
    let (mut files, large): (Vec<_>, Vec<_>) = live_files(ws, &md, source, None)?
        .into_iter()
        .partition(|f| limits.select(f.counts.1));
    retained.extend(large.into_iter().map(|f| (f.path, f.counts)));
    if let (true, Some(order)) = (tiered, &order) {
        let taken = tier(&files, order, ws.writer.policy.target_bytes(), &probe(ws))?;
        let (chosen, rest): (Vec<_>, Vec<_>) =
            files.into_iter().partition(|f| taken.contains(&f.path));
        retained.extend(rest.into_iter().map(|f| (f.path, f.counts)));
        files = chosen;
    }
    for file in files {
        let (record_count, file_size_in_bytes) = file.counts;
        report.bytes_in = report
            .bytes_in
            .checked_add(file_size_in_bytes)
            .ok_or_else(|| invalid("input overflow"))?;
        declared &= file.sort_order == order.as_ref().map(|o| o.id);
        deleted.push(DeletedDataFile {
            file_path: file.path,
            record_count,
            file_size_in_bytes,
        });
    }
    report.files_in = deleted.len();
    let eligible = limits.eligible(report.files_in, report.bytes_in);
    if eligible && !replay {
        if dry && !exact {
            report.output_is_estimate = true;
            report.status = "planned";
            report.bytes_out = report.bytes_in;
            // `eligible` has found the sum of the sizes at or above a
            // limit that is not negative.
            report.files_out = usize::try_from(
                report
                    .bytes_in
                    .cast_unsigned()
                    .div_ceil(ws.writer.policy.target_bytes() as u64),
            )
            .map_err(|_| invalid("output overflow"))?;
        } else {
            let replaces = if let (Some(sort), Some(order)) = (sort, &order) {
                report.encode_sorted(ws, &md, &deleted, (order, declared), sort.limits, dry)?
            } else {
                report.encode(ws, &md, &deleted, dry)?;
                report.files_out < report.files_in
            };
            if report.files_out > 0 && replaces {
                report.status = if dry { "exact" } else { "prepared" };
            }
        }
    }
    let mut prepared = Prepared {
        base: md.clone(),
        order,
        retained,
        report,
        deleted,
        outputs: None,
    };
    if replay {
        if !eligible {
            return Err(conflict());
        }
        prepared.verify_child(ws, &md)?;
    }
    Ok(prepared)
}

fn commit(ws: &mut WriteSession, mut prepared: Prepared) -> Result<Report> {
    if prepared.report.status == "replayed" {
        let fresh = metadata(ws)?;
        if &fresh != prepared.base.as_ref() {
            return Err(conflict());
        }
        prepared.verify_child(ws, &fresh)?;
    } else if prepared.report.status == "prepared" {
        let namespaces = ws.namespace.iter().map(String::as_str).collect::<Vec<_>>();
        let outputs = ws
            .flushed
            .iter()
            .map(|f| Output {
                path: f.file_path.clone(),
                counts: (f.record_count, f.file_size_in_bytes),
                sequence: 0,
                sort_order: f.sort_order_id,
                lower: f.lower_bounds.clone(),
                upper: f.upper_bounds.clone(),
                nulls: f.null_value_counts.clone(),
            })
            .collect::<Vec<_>>();
        let digest = output_digest(&outputs, prepared.order.as_ref())?;
        let outcome = ws.client.commit_files(
            &ws.state,
            &namespaces,
            &ws.table,
            &ws.flushed,
            &prepared.deleted,
            CommitIntent::Replace {
                base: &prepared.base,
                operation: &prepared.report.operation_id,
                input_bytes: prepared.report.bytes_in,
                output_digest: &digest,
                sort_order: prepared.order.as_ref().map(|o| i64::from(o.id)),
            },
        )?;
        let AppendOutcome::Committed(_, id) = outcome else {
            return Err(unknown());
        };
        prepared.outputs = Some(digest);
        prepared.report.new_snapshot = Some(id);
        let md = metadata(ws).map_err(|_| unknown())?;
        prepared.verify_child(ws, &md).map_err(|_| unknown())?;
        prepared.report.status = "replaced";
    }
    Ok(prepared.report)
}

/// Run an export's body. `lost` names a result that `run` did not hand
/// over, by a panic or a receipt too long for the buffer.
unsafe fn reply(
    result: *mut c_char,
    result_len: usize,
    err: *mut c_char,
    err_len: usize,
    lost: fn(&str) -> StorageError,
    run: impl FnOnce() -> Result<String>,
) -> i32 {
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if result.is_null() || result_len < 1025 {
            return Err(invalid("short rewrite result buffer"));
        }
        let json = run()?;
        if json.len() >= result_len {
            return Err(lost("rewrite receipt overflow"));
        }
        unsafe {
            set_err(result, result_len, &json);
        }
        Ok(())
    }))
    .unwrap_or_else(|p| Err(lost(&panic_message(&p))));
    super::return_credit();
    match outcome {
        Ok(()) => 0,
        Err(e) => {
            let (code, text) = match &e {
                StorageError::CommitStateUnknown(_) => (-3, e.to_string()),
                StorageError::Conflict(_) => (-2, e.to_string()),
                // These two are fixed texts of the sort, fit for SQL as they are.
                StorageError::Config(m) if m.starts_with(SORT_LIMIT) => (-4, m.clone()),
                StorageError::Config(m) if m.starts_with(SORT_ORDER) => (-5, m.clone()),
                _ => (-1, e.to_string()),
            };
            unsafe {
                set_err(err, err_len, &text);
            }
            code
        }
    }
}

/// Plan or encode one replacement. A dry run never arms commit. A positive
/// `sort_memory` selects the sorted rewrite and bounds its memory in bytes;
/// `sort_spill` then bounds its temporary files, unless it is negative, and
/// `sort_tiered` takes only the files that are due.
///
/// # Safety
/// The caller owns a fresh write handle and valid, disjoint output buffers
/// for the supplied lengths. Release the handle after any error.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rewrite_prepare(
    ws: *mut WriteSession,
    source: i64,
    local_base: i64,
    min_files: i32,
    min_bytes: i64,
    max_file: i64,
    sort_memory: i64,
    sort_spill: i64,
    sort_tiered: bool,
    dry: bool,
    exact: bool,
    result: *mut c_char,
    result_len: usize,
    err: *mut c_char,
    err_len: usize,
) -> i32 {
    unsafe {
        reply(result, result_len, err, err_len, invalid, || {
            let ws = ws.as_mut().ok_or_else(|| invalid("missing write handle"))?;
            if ws.repair.is_some()
                || ws.publish_batch_files.is_some()
                || ws.file_seq != 0
                || ws.writer.num_rows() != 0
                || source <= 0
                || min_files < if sort_memory > 0 { 1 } else { 2 }
                || sort_memory < 0
                || (sort_tiered && sort_memory == 0)
                || min_bytes < 0
                || max_file < 0
            {
                return Err(invalid("invalid rewrite parameters"));
            }
            let limits = Limits {
                min_files,
                min_bytes,
                max_file: if max_file == 0 && sort_memory > 0 {
                    // Large files overlap as much as small ones do.
                    i64::MAX
                } else if max_file == 0 {
                    // A resolved policy targets at most 4 GiB.
                    crate::num::recorded(ws.writer.policy.target_bytes(), "target file size")? / 4
                } else {
                    max_file
                },
            };
            let sort = usize::try_from(sort_memory)
                .ok()
                .filter(|&memory| memory > 0)
                .map(|memory_bytes| Sort {
                    limits: SortLimits {
                        memory_bytes,
                        spill_bytes: u64::try_from(sort_spill).unwrap_or(u64::MAX),
                        runs: SORT_RUNS,
                    },
                    tiered: sort_tiered,
                });
            let prepared = prepare(ws, source, local_base, &limits, sort, dry, exact)?;
            let json =
                serde_json::to_string(&prepared.report).map_err(|e| invalid(&e.to_string()))?;
            if !dry {
                ws.repair = Some(prepared);
            }
            Ok(json)
        })
    }
}

/// Apply the prepared plan once, without rebasing or retrying.
///
/// # Safety
/// Same handle and output rules as `pg_datalake_rewrite_prepare`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_rewrite_commit(
    ws: *mut WriteSession,
    result: *mut c_char,
    result_len: usize,
    err: *mut c_char,
    err_len: usize,
) -> i32 {
    unsafe {
        reply(result, result_len, err, err_len, unknown_after, || {
            #[cfg(all(test, feature = "host-integration"))]
            crate::test_fault::trip("rewrite commit");
            let ws = ws.as_mut().ok_or_else(|| invalid("missing write handle"))?;
            let prepared = ws
                .repair
                .take()
                .ok_or_else(|| invalid("no pending rewrite"))?;
            serde_json::to_string(&commit(ws, prepared)?).map_err(|_| unknown())
        })
    }
}

#[cfg(test)]
mod reply_tests {
    use super::*;

    /// A receipt lost after a commit is not a refusal of it.
    #[test]
    fn a_lost_receipt_is_unknown_only_for_a_commit() {
        let mut out = [0 as c_char; 2048];
        let mut run = |lost: fn(&str) -> StorageError, len: usize, json: &str| {
            let json = json.to_owned();
            // SAFETY: a writable buffer of at least `len` bytes.
            unsafe {
                reply(out.as_mut_ptr(), len, std::ptr::null_mut(), 0, lost, || {
                    Ok(json)
                })
            }
        };
        let long = "x".repeat(2048);
        assert_eq!(run(unknown_after, 2048, "{}"), 0);
        assert_eq!(run(unknown_after, 2048, &long), -3);
        assert_eq!(run(invalid, 2048, &long), -1);
        assert_eq!(run(unknown_after, 16, "{}"), -1, "nothing was sent yet");
    }
}

#[cfg(test)]
mod digest_tests {
    use super::*;

    #[test]
    fn only_files_of_a_fitting_size_need_no_second_pass() {
        let files = |sizes: &[i64]| {
            let file = |&file_size_in_bytes| DeletedDataFile {
                file_path: "a".into(),
                record_count: 1,
                file_size_in_bytes,
            };
            packed(&sizes.iter().map(file).collect::<Vec<_>>(), 100)
        };
        assert!(files(&[3]) && files(&[101, 99, 3]) && files(&[50, 200]));
        // The average of the first set is above the target.
        assert!(!files(&[190, 190, 190, 3, 3]) && !files(&[201]));
    }

    #[test]
    fn a_tier_reads_the_bounds_and_claims_of_the_manifest() {
        assert_eq!(integer(Some(&(-7_i64).to_le_bytes().to_vec())), Some(-7));
        assert_eq!(integer(Some(&(-7_i32).to_le_bytes().to_vec())), Some(-7));
        assert_eq!(integer(Some(&vec![1, 2, 3])), None);
        assert_eq!(integer(None), None);
        let order = Order {
            id: 4,
            fields: vec![SortField {
                field_id: 1,
                descending: false,
                nulls_first: true,
            }],
        };
        let file = |path: &str, bytes, sequence, sort_order, (low, high): (i64, i64)| Output {
            path: path.into(),
            counts: (3, bytes),
            sequence,
            sort_order,
            lower: BTreeMap::from([(1, low.to_le_bytes().to_vec())]),
            upper: BTreeMap::from([(1, high.to_le_bytes().to_vec())]),
            nulls: BTreeMap::from([(1, 0)]),
        };
        let mut files = vec![
            file("a", 100, 1, Some(4), (0, 9)),
            file("b", 100, 1, Some(4), (10, 19)),
            file("c", 25, 2, None, (12, 13)),
        ];
        let taken = |files: &[Output]| {
            let taken = tier(files, &order, 100, &|| Ok(())).unwrap();
            taken.into_iter().collect::<String>()
        };
        assert_eq!(taken(&files), "bc");
        // Without statistics the new file may reach both files of the run.
        files[2].nulls.clear();
        assert_eq!(taken(&files), "c");
        // The claim of another order is no claim.
        files[0].sort_order = Some(3);
        assert_eq!(taken(&files), "abc");
    }

    #[test]
    fn a_sorted_receipt_binds_the_order_and_the_range() {
        let field = SortField {
            field_id: 1,
            descending: false,
            nulls_first: true,
        };
        let order = Order {
            id: 4,
            fields: vec![field],
        };
        let file = |sort_order, low: u8| Output {
            path: "a".into(),
            counts: (3, 9),
            sequence: 2,
            sort_order,
            lower: BTreeMap::from([(1, vec![low]), (2, vec![7])]),
            upper: BTreeMap::from([(1, vec![8])]),
            nulls: BTreeMap::new(),
        };
        let digest = output_digest(&[file(Some(4), 1)], Some(&order)).unwrap();
        let moved = output_digest(&[file(Some(4), 2)], Some(&order)).unwrap();
        assert_ne!(digest, moved);
        for claim in [None, Some(3)] {
            assert!(output_digest(&[file(claim, 1)], Some(&order)).is_err());
        }
        // A binpack receipt is the one that earlier versions wrote.
        assert_eq!(
            output_digest(&[file(None, 1)], None).unwrap(),
            hex_digest(sha256(br#"{"a":[3,9]}"#))
        );
    }
}
