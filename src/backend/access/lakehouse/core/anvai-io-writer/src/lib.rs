//! Anvai Lake I/O Writer. One ordered Parquet encoder shared by Arrow
//! streams and hosts that already build bounded row groups. No catalog,
//! SQL, upload, runtime or reader dependency. Output files are provisional.
#![forbid(unsafe_code)]

mod assemble;
mod bloom;
mod direct;
pub use anvai_io_plan::direct::{DirectFilePin, DirectInventory, DirectLimits, DirectPart};
pub use bloom::FILTERING_WRITER;
pub use direct::{emit_parquet_set, emit_parquet_spools};
mod metrics;
mod order;
mod policy;
mod sort;
mod stream;
mod tiers;
use anvai_io_plan::parquet::BLOOM_FILTER_MIN_PAYLOAD;
use arrow::{
    datatypes::{DataType, SchemaRef, TimeUnit},
    record_batch::RecordBatch,
};
pub use metrics::ColumnStats;
pub use order::SortField;
use parquet::arrow::arrow_writer::{compute_leaves, ArrowRowGroupWriterFactory};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
pub use policy::{inventory_target, WritePolicy};
pub use sort::{Probe, SortLimits, Sorted, Sorter, SORT_LIMIT};
use std::collections::BTreeMap;
use std::fs::File;
pub use stream::{emit_batches, emit_parquet};
pub use tiers::{select_tier, KeyRange, KeyStats, TierFile, TIER_RATIO};
#[cfg(test)]
mod bloom_tests;
#[cfg(test)]
mod sort_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tiers_tests;

#[cfg(test)]
#[path = "sections_tests.rs"]
mod sections_tests;

// The file target is soft. This quota is hard, including indexes and footer.
// Allow a full 4 GiB target plus a final group and its closing metadata.
struct Spool {
    file: File,
    remaining: u64,
}

impl std::io::Write for Spool {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            return Err(std::io::Error::other(
                "Parquet spool exceeds single-upload quota",
            ));
        }
        let actual = self.file.write(bytes)?;
        self.remaining -= actual as u64;
        Ok(actual)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

struct OpenFile {
    writer: SerializedFileWriter<Spool>,
    groups: ArrowRowGroupWriterFactory,
    rows: usize,
    stats: ColumnStats,
    /// Bytes of the filters that are written when the file ends.
    filters: usize,
    /// By column that asks for a filter: its payload, and whether a group has one.
    asked: BTreeMap<usize, (u64, bool)>,
}

impl OpenFile {
    /// `ArrowWriter` would do the same, but a filter can only be left out
    /// between the end of its column and the start of the group in the file.
    fn encode(&mut self, batch: &RecordBatch) -> Result<(), String> {
        let text = |e: parquet::errors::ParquetError| e.to_string();
        let ordinal = self.writer.flushed_row_groups().len();
        let mut columns = self.groups.create_column_writers(ordinal).map_err(text)?;
        let mut writers = columns.iter_mut();
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            for leaf in compute_leaves(field, array).map_err(text)? {
                let writer = writers.next().ok_or("more leaves than columns")?;
                writer.write(&leaf).map_err(text)?;
            }
        }
        let mut group = self.writer.next_row_group().map_err(text)?;
        for (index, column) in columns.into_iter().enumerate() {
            let mut chunk = column.close().map_err(text)?;
            let end = chunk.close_mut();
            if let Some(filter) = &end.bloom_filter {
                let payload =
                    u64::try_from(end.metadata.compressed_size()).map_err(|e| e.to_string())?;
                let column = self.asked.entry(index).or_default();
                column.0 += payload;
                match bloom::kept(filter, payload, self.filters)? {
                    Some(length) => {
                        self.filters += length;
                        column.1 = true;
                    }
                    None => end.bloom_filter = None,
                }
            }
            chunk.append_to_row_group(&mut group).map_err(text)?;
        }
        group.close().map_err(text)?;
        Ok(())
    }
}

/// Provisional standalone file, without a table commit or manifest claim.
pub struct ParquetFile {
    pub spool: File,
    pub rows: usize,
    pub bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    Iceberg,
    Direct,
}

/// A closed provisional data file. The spool is ready to read from offset zero.
pub struct Encoded {
    pub spool: File,
    pub rows: usize,
    pub bytes: usize,
    pub stats: ColumnStats,
    /// Columns that ask for a Bloom filter and have none in this file, although
    /// they hold enough for a reader to ask for it.
    pub unfiltered: Vec<String>,
    /// Every row was checked against the order that the footer declares.
    pub sorted: bool,
}

fn field_id(field: &arrow::datatypes::Field) -> Option<i64> {
    let id = field
        .metadata()
        .get("PARQUET:field_id")?
        .parse::<i32>()
        .ok()?;
    (id > 0).then_some(i64::from(id))
}

/// A host that already forms row groups may drive the same file encoder
/// directly. The target schema must be bound before opening the stream.
pub struct GroupWriter {
    target: Target,
    schema: SchemaRef,
    policy: WritePolicy,
    previous: Option<(usize, usize)>,
    open: Option<OpenFile>,
    order: Option<order::Observer>,
    failed: bool,
}

/// Refuse a schema that the writer cannot write.
fn flat_schema(schema: &SchemaRef, target: Target) -> Result<(), String> {
    let mut ids = std::collections::BTreeSet::new();
    let mut names = std::collections::BTreeSet::new();
    let fields = schema.fields();
    if fields.is_empty() || fields.len() > 32768 {
        return Err("invalid Parquet column count".into());
    }
    let require_ids = target == Target::Iceberg
        || fields
            .iter()
            .any(|f| f.metadata().contains_key("PARQUET:field_id"));
    for field in fields {
        if field.name().is_empty() || !names.insert(field.name()) {
            return Err("expected nonempty unique column names".into());
        }
        if require_ids && !field_id(field).is_some_and(|id| ids.insert(id)) {
            return Err("expected unique positive field IDs on every column".into());
        }
        match field.data_type() {
            DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond, None)
            | DataType::Utf8
            | DataType::Binary
            | DataType::FixedSizeBinary(16) => (),
            DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC" => (),
            DataType::Decimal128(p, s)
                if (1..=38).contains(p) && u8::try_from(*s).is_ok_and(|s| s <= *p) => {}
            _ => return Err("unsupported Arrow type in Parquet writer".into()),
        }
    }
    Ok(())
}

impl GroupWriter {
    /// Open a writer of Iceberg data files for one frozen schema.
    ///
    /// # Errors
    ///
    /// Returns a message when the schema has no column or more than 32768, when
    /// a column name is empty or repeated, when a column lacks a positive field
    /// ID or shares one, when a column has an Arrow type that this writer does
    /// not encode, or when a local `parquet_bloom_columns` option names a
    /// column that is absent or of a type without Bloom filters.
    pub fn new(schema: SchemaRef, policy: WritePolicy) -> Result<Self, String> {
        Self::for_target(schema, policy, Target::Iceberg)
    }

    /// As [`GroupWriter::new`], for rows that arrive in `order`. Each row group
    /// declares the order in its footer entry. Rows that break it, within a
    /// group or across groups and files, fail the write, so that no file ever
    /// closes with a false declaration.
    ///
    /// # Errors
    ///
    /// Fails as [`GroupWriter::new`] does, and when `order` is empty or names
    /// anything but distinct integer columns of the schema.
    pub fn sorted(
        schema: SchemaRef,
        policy: WritePolicy,
        order: &[SortField],
    ) -> Result<Self, String> {
        let keys = order::bind(&schema, order)?;
        let mut writer = Self::new(schema, policy)?;
        writer.order = Some(order::Observer::new(keys));
        Ok(writer)
    }

    fn for_target(schema: SchemaRef, policy: WritePolicy, target: Target) -> Result<Self, String> {
        flat_schema(&schema, target)?;
        policy.notices(&schema)?;
        Ok(Self {
            target,
            schema,
            policy,
            previous: None,
            open: None,
            order: None,
            failed: false,
        })
    }

    #[must_use]
    pub fn pending_rows(&self) -> usize {
        self.open.as_ref().map_or(0, |f| f.rows)
    }

    fn check(&self, batch: &RecordBatch) -> Result<(), String> {
        if batch.schema() != self.schema {
            return Err("Arrow batch does not match frozen target schema".into());
        }
        for (field, col) in self.schema.fields().iter().zip(batch.columns()) {
            // Arrow's precision annotation alone does not check values.
            // Parquet can narrow a small decimal to a physical INT32.
            if let DataType::Decimal128(precision, _) = field.data_type() {
                col.as_any()
                    .downcast_ref::<arrow::array::Decimal128Array>()
                    .ok_or("invalid decimal array")?
                    .validate_decimal_precision(*precision)
                    .map_err(|_| "decimal exceeds target precision")?;
            }
            if !field.is_nullable() && col.null_count() != 0 {
                return Err("missing required value".into());
            }
        }
        Ok(())
    }

    /// Accept one complete pre-sized group from a row adapter. An error
    /// poisons this writer. Discard all provisional outputs on failure.
    ///
    /// # Errors
    ///
    /// Returns a message when an earlier call failed, when the batch's schema
    /// is not the frozen one, when a decimal exceeds its precision or a
    /// required column holds a null, when the batch is empty or longer than one
    /// group of the policy, when a row is wider than 128 MiB, or when the spool
    /// file or the Parquet encoder fails.
    pub fn push_group(&mut self, batch: &RecordBatch) -> Result<Option<Encoded>, String> {
        if self.failed {
            return Err("writer already failed".into());
        }
        self.failed = true;
        self.check(batch)?;
        stream::validate_group(batch, &self.policy)?;
        self.write(batch)?;
        let result = self.flush(batch.num_rows())?;
        self.failed = false;
        Ok(result)
    }

    /// Encode one complete group.
    fn write(&mut self, batch: &RecordBatch) -> Result<(), String> {
        let mut declared = None;
        if let Some(order) = &mut self.order {
            if !order.follows(batch)? {
                return Err("rows do not follow the declared sort order".into());
            }
            declared = Some(order::sorting_columns(&order.keys)?);
        }
        if self.open.is_none() {
            let props = WriterProperties::builder()
                .set_compression(self.policy.codec)
                .set_max_row_group_row_count(Some(self.policy.group_rows))
                .set_sorting_columns(declared);
            let props = self.policy.blooms.configure(&self.schema, props)?.build();
            let file = tempfile::tempfile().map_err(|e| format!("Parquet spool: {e}"))?;
            let writer = ArrowWriter::try_new(
                Spool {
                    file,
                    remaining: 5_u64 << 30,
                },
                batch.schema(),
                Some(props),
            )
            .map_err(|e| e.to_string())?;
            let (writer, groups) = writer.into_serialized_writer().map_err(|e| e.to_string())?;
            self.open = Some(OpenFile {
                writer,
                groups,
                rows: 0,
                stats: ColumnStats::default(),
                filters: 0,
                asked: BTreeMap::new(),
            });
        }
        let f = self.open.as_mut().expect("opened above");
        f.encode(batch)?;
        f.rows += batch.num_rows();
        if self.target == Target::Iceberg {
            f.stats.observe(batch)?;
        }
        Ok(())
    }

    fn flush(&mut self, group_rows: usize) -> Result<Option<Encoded>, String> {
        let f = self.open.as_mut().expect("nonempty group");
        let groups = f.writer.flushed_row_groups().len();
        let chunks = groups * self.schema.fields().len();
        let payload = (f.writer.bytes_written() + f.filters) as u128;
        // The first real group is the probe. Limit the previous file's
        // influence to one group as the current file accumulates evidence.
        let n = group_rows as u128;
        let (prior, weight) = self.previous.map_or((0, 0), |(size, rows)| {
            let w = n.min(rows as u128);
            (size as u128 * w / rows as u128, w)
        });
        let predicted = (payload + prior) * n / (f.rows as u128 + weight);
        let estimated = payload + 256 + 128 * chunks as u128;
        if chunks + self.schema.fields().len() > 32768
            || estimated + predicted / 2 >= self.policy.target_bytes as u128
        {
            return self.close().map(Some);
        }
        Ok(None)
    }

    fn close(&mut self) -> Result<Encoded, String> {
        let mut f = self.open.take().expect("close a nonempty file");
        let payload = f.writer.bytes_written() + f.filters;
        let footer = f.writer.finish().map_err(|e| e.to_string())?;
        if self.target == Target::Iceberg {
            for group in footer.row_groups() {
                for (col, meta) in self.schema.fields().iter().zip(group.columns()) {
                    if let Some(id) = field_id(col) {
                        *f.stats.column_sizes.entry(id).or_default() += meta.compressed_size();
                    }
                }
            }
        }
        let mut spool = f
            .writer
            .inner()
            .file
            .try_clone()
            .map_err(|e| e.to_string())?;
        std::io::Seek::rewind(&mut spool).map_err(|e| e.to_string())?;
        let bytes = usize::try_from(spool.metadata().map_err(|e| e.to_string())?.len())
            .map_err(|e| e.to_string())?;
        self.previous = Some((payload, f.rows));
        let unfiltered = f
            .asked
            .iter()
            .filter(|(_, (payload, kept))| !kept && *payload >= BLOOM_FILTER_MIN_PAYLOAD)
            .map(|(&index, _)| self.schema.field(index).name().clone())
            .collect();
        Ok(Encoded {
            spool,
            bytes,
            rows: f.rows,
            stats: f.stats,
            unfiltered,
            sorted: self.order.is_some(),
        })
    }

    /// End a file at a successful ownership boundary. Keep this session's
    /// size estimate. Discard the writer entirely on rollback.
    ///
    /// # Errors
    ///
    /// Returns a message when an earlier call failed, or when the Parquet
    /// footer cannot be written or the spool file cannot be reopened, rewound
    /// or sized. Either case poisons this writer.
    pub fn flush_file(&mut self) -> Result<Option<Encoded>, String> {
        if self.failed {
            return Err("writer already failed".into());
        }
        if self.open.is_none() {
            return Ok(None);
        }
        self.failed = true;
        let file = self.close()?;
        self.failed = false;
        Ok(Some(file))
    }

    /// Close the nonempty tail, if present.
    ///
    /// # Errors
    ///
    /// Fails as [`GroupWriter::flush_file`] does.
    pub fn finish(mut self) -> Result<Option<Encoded>, String> {
        self.flush_file()
    }
}
