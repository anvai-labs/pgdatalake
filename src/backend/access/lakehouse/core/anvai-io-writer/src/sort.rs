//! Bounded sort of a typed stream ahead of the shared encoder
//! (specs/lakehouse/modules/08-sort-aware-rewrite.md). Sorted runs go to
//! unlinked temporary files, so scratch ends with its owner on every path.
//! The host owns eligibility, cancellation and publication.
use super::order::{bind, Key, Observer, SortField};
use super::stream::{emit, Widths};
use super::{flat_schema, Encoded, GroupWriter, Target, WritePolicy};
use arrow::array::Array;
use arrow::compute::{interleave_record_batch, SortOptions};
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use arrow::row::{Row, RowConverter, Rows, SortField as RowField};
use std::fs::File;
use std::io::{BufReader, BufWriter, Seek, Write};

/// Starts every refusal for a limit of [`SortLimits`], so that a host can
/// tell it from a failure of the input.
pub const SORT_LIMIT: &str = "sort limit reached: ";
const TOO_WIDE: &str = "sort limit reached: the rows are too wide for the memory";

/// Rows of one spilled or merged batch.
const BATCH_ROWS: usize = 8192;
/// Soft limit of any batch, however much memory the sort has. It is the largest
/// row group, and far below the 2 GiB that a text column can address.
const BATCH_BYTES: usize = 128 << 20;

/// What one sort may use. The caller's current input batch, the encoder's
/// open row group and the output spool have their own limits.
#[derive(Clone, Copy, Debug)]
pub struct SortLimits {
    /// Arrow buffers, sort keys and row indices held at once. The padding of
    /// buffers that are read back, up to 63 bytes each, and a read buffer of
    /// 8 KiB for each run come on top.
    pub memory_bytes: usize,
    /// All temporary runs together.
    pub spill_bytes: u64,
    /// Temporary runs, each of which is an open file.
    pub runs: usize,
}

impl SortLimits {
    /// The soft size of the batches that a host should push.
    #[must_use]
    pub fn input_batch_bytes(&self) -> usize {
        (self.memory_bytes / 16).min(BATCH_BYTES)
    }
}

/// Asked before each batch of work. An error ends the sort.
pub type Probe<'a> = dyn Fn() -> Result<(), String> + 'a;

struct Spill {
    file: BufWriter<File>,
    left: u64,
    full: bool,
}

impl Write for Spill {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.left {
            self.full = true;
            return Err(std::io::Error::other("sort spill"));
        }
        let written = self.file.write(bytes)?;
        self.left -= written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

struct Keys {
    columns: Vec<Key>,
    converter: RowConverter,
    /// Bytes of one encoded key with its offset and its row index.
    width: usize,
}

impl Keys {
    fn new(schema: &SchemaRef, order: &[SortField]) -> Result<Self, String> {
        let columns = bind(schema, order)?;
        let mut width = size_of::<usize>() + size_of::<(usize, usize)>();
        let fields = columns
            .iter()
            .map(|k| {
                let ty = schema.field(k.column).data_type().clone();
                width += 1 + ty.primitive_width().unwrap_or(8);
                let options = SortOptions {
                    descending: k.descending,
                    nulls_first: k.nulls_first,
                };
                RowField::new_with_options(ty, options)
            })
            .collect();
        Ok(Self {
            columns,
            converter: RowConverter::new(fields).map_err(|e| e.to_string())?,
            width,
        })
    }

    fn rows(&self, batch: &RecordBatch) -> Result<Rows, String> {
        let columns = self
            .columns
            .iter()
            .map(|k| batch.column(k.column).clone())
            .collect::<Vec<_>>();
        self.converter
            .convert_columns(&columns)
            .map_err(|e| e.to_string())
    }
}

/// Put a source among those that have rows left, the one with the next row
/// last. Between equal keys the earlier source holds the earlier rows.
fn place<'k>(live: &mut Vec<usize>, source: usize, key: impl Fn(usize) -> Row<'k>) {
    let at = live.partition_point(|&other| {
        let theirs = key(other).cmp(&key(source));
        theirs.then_with(|| other.cmp(&source)).is_gt()
    });
    live.insert(at, source);
}

/// Arrow bytes that the rows of a batch use, with their keys. Batches that
/// were read back share one buffer, so its size would count many times.
fn charge(batch: &RecordBatch, key_width: usize) -> Result<usize, String> {
    let mut bytes = batch.num_rows() * key_width;
    for column in batch.columns() {
        let data = column.to_data();
        bytes += data.get_slice_memory_size().map_err(|e| e.to_string())?;
    }
    Ok(bytes)
}

/// The held batches, each with its row numbers in order. They are merged into
/// batches of a bounded size, so no step works on all rows at once.
struct Held {
    batches: Vec<RecordBatch>,
    keys: Vec<Rows>,
    order: Vec<Vec<usize>>,
    /// Rows taken of each batch.
    taken: Vec<usize>,
    live: Vec<usize>,
    /// Soft limit of one batch, with its keys.
    bytes: usize,
    key_width: usize,
}

impl Held {
    fn place(&mut self, batch: usize) {
        let (keys, order, taken) = (&self.keys, &self.order, &self.taken);
        place(&mut self.live, batch, |b| keys[b].row(order[b][taken[b]]));
    }

    fn next(&mut self) -> Result<Option<RecordBatch>, String> {
        if self.live.is_empty() {
            return Ok(None);
        }
        let widths = self
            .batches
            .iter()
            .map(Widths::new)
            .collect::<Result<Vec<_>, _>>()?;
        let mut bytes = 0;
        let mut picked = Vec::new();
        while let Some(&batch) = self.live.last() {
            let row = self.order[batch][self.taken[batch]];
            bytes += widths[batch].row(row) + self.key_width;
            if picked.len() == BATCH_ROWS || (!picked.is_empty() && bytes > self.bytes) {
                break;
            }
            picked.push((batch, row));
            self.live.pop();
            self.taken[batch] += 1;
            if self.taken[batch] < self.order[batch].len() {
                let (keys, order, taken) = (&self.keys, &self.order, &self.taken);
                place(&mut self.live, batch, |b| keys[b].row(order[b][taken[b]]));
            }
        }
        interleave_record_batch(&self.batches.iter().collect::<Vec<_>>(), &picked)
            .map(Some)
            .map_err(|e| e.to_string())
    }
}

/// Sorts a stream of batches by integer keys. Rows with equal keys keep their
/// order of arrival, so the result does not depend on the limits.
pub struct Sorter<'a> {
    schema: SchemaRef,
    order: Vec<SortField>,
    keys: Keys,
    limits: SortLimits,
    /// [`BATCH_BYTES`], or less in a test.
    pub(super) batch_cap: usize,
    probe: &'a Probe<'a>,
    arrival: Observer,
    arrived_sorted: bool,
    /// Batches with their keys and their row numbers in order.
    held: Vec<(RecordBatch, Rows, Vec<usize>)>,
    held_bytes: usize,
    runs: Vec<File>,
    /// The widest batch of each run, added up.
    widest: usize,
    spill_left: u64,
    rows: u64,
}

impl<'a> Sorter<'a> {
    /// A sort of one frozen schema.
    ///
    /// # Errors
    ///
    /// Returns a message when the encoder cannot write the schema, when `order`
    /// is empty, names a field ID that the
    /// schema lacks, names one twice, or names a column that is not a 32-bit
    /// or 64-bit integer.
    pub fn new(
        schema: SchemaRef,
        order: &[SortField],
        limits: SortLimits,
        probe: &'a Probe<'a>,
    ) -> Result<Self, String> {
        flat_schema(&schema, Target::Iceberg)?;
        let keys = Keys::new(&schema, order)?;
        Ok(Self {
            schema,
            order: order.to_vec(),
            arrival: Observer::new(keys.columns.clone()),
            arrived_sorted: true,
            keys,
            limits,
            batch_cap: BATCH_BYTES,
            probe,
            held: Vec::new(),
            held_bytes: 0,
            runs: Vec::new(),
            widest: 0,
            spill_left: limits.spill_bytes,
            rows: 0,
        })
    }

    /// The soft size of one spilled batch: the first batches of all runs fit
    /// half of the memory, and what they merge into fits the other half.
    fn batch_bytes(&self) -> usize {
        (self.limits.memory_bytes / (2 * self.limits.runs.max(1) + 2)).min(self.batch_cap)
    }

    /// Take the next batch of the input.
    ///
    /// # Errors
    ///
    /// Returns the probe's error, or a message when the batch has another
    /// schema, when it does not fit the memory by itself, when the temporary
    /// runs reach one of their limits, or when a run cannot be written. Drop
    /// the sort after an error.
    pub fn push(&mut self, batch: RecordBatch) -> Result<(), String> {
        (self.probe)()?;
        if batch.schema() != self.schema {
            return Err("Arrow batch does not match frozen sort schema".into());
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.arrived_sorted = self.arrived_sorted && self.arrival.follows(&batch)?;
        self.rows = self
            .rows
            .checked_add(batch.num_rows() as u64)
            .ok_or("sort row count overflow")?;
        let bytes = batch.get_array_memory_size() + batch.num_rows() * self.keys.width;
        // A held batch leaves room for the batch that is cut from it.
        let room = self.limits.memory_bytes - self.batch_bytes();
        if self.held_bytes + bytes > room {
            self.spill()?;
        }
        if bytes > room {
            return Err(format!("{SORT_LIMIT}one input batch exceeds the memory"));
        }
        let rows = self.keys.rows(&batch)?;
        // The position decides between equal keys. That keeps the order of
        // arrival without the scratch memory of a stable sort.
        let mut order = (0..rows.num_rows()).collect::<Vec<_>>();
        order.sort_unstable_by(|&a, &b| rows.row(a).cmp(&rows.row(b)).then_with(|| a.cmp(&b)));
        self.held.push((batch, rows, order));
        self.held_bytes += bytes;
        Ok(())
    }

    /// Whether the rows so far arrived in the order asked for. This was
    /// observed on the rows and rests on no declaration.
    #[must_use]
    pub fn arrived_sorted(&self) -> bool {
        self.arrived_sorted
    }

    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Temporary runs written so far.
    #[must_use]
    pub fn runs(&self) -> usize {
        self.runs.len()
    }

    fn take_held(&mut self) -> Held {
        let count = self.held.len();
        let mut held = Held {
            batches: Vec::with_capacity(count),
            keys: Vec::with_capacity(count),
            order: Vec::with_capacity(count),
            taken: vec![0; count],
            live: Vec::with_capacity(count),
            bytes: self.batch_bytes(),
            key_width: self.keys.width,
        };
        for (batch, keys, order) in self.held.drain(..) {
            held.batches.push(batch);
            held.keys.push(keys);
            held.order.push(order);
        }
        for batch in 0..count {
            held.place(batch);
        }
        self.held_bytes = 0;
        held
    }

    fn spill(&mut self) -> Result<(), String> {
        if self.held.is_empty() {
            return Ok(());
        }
        if self.runs.len() == self.limits.runs {
            return Err(format!(
                "{SORT_LIMIT}more than {} temporary runs",
                self.limits.runs
            ));
        }
        let mut held = self.take_held();
        let file = tempfile::tempfile().map_err(|e| format!("sort run: {e}"))?;
        let mut spill = Spill {
            file: BufWriter::new(file),
            left: self.spill_left,
            full: false,
        };
        let written = self.write_run(&mut held, &mut spill);
        if spill.full {
            return Err(format!("{SORT_LIMIT}temporary space"));
        }
        self.widest = self.widest.saturating_add(written?);
        self.spill_left = spill.left;
        let mut file = spill
            .file
            .into_inner()
            .map_err(|e| format!("sort run: {e}"))?;
        file.rewind().map_err(|e| format!("sort run: {e}"))?;
        self.runs.push(file);
        Ok(())
    }

    /// Write one run and return the charge of its widest batch.
    fn write_run(&self, held: &mut Held, spill: &mut Spill) -> Result<usize, String> {
        let text = |e: arrow::error::ArrowError| format!("sort run: {e}");
        let mut run = StreamWriter::try_new(spill, &self.schema).map_err(text)?;
        let mut widest = 0;
        while let Some(batch) = held.next()? {
            (self.probe)()?;
            widest = widest.max(charge(&batch, self.keys.width)?);
            run.write(&batch).map_err(text)?;
        }
        run.finish().map_err(text)?;
        Ok(widest)
    }

    /// End the input. No output exists before this call, so a host can still
    /// decide against the rewrite.
    ///
    /// # Errors
    ///
    /// Returns the probe's error, or a message when the last run cannot be
    /// written or the widest batches of the runs do not fit the memory together.
    pub fn finish(mut self) -> Result<Sorted<'a>, String> {
        let source = if self.runs.is_empty() {
            Source::Held(self.take_held())
        } else {
            self.spill()?;
            // The widest batches of all runs can meet at any point of the
            // merge, and what they merge into can take as much again.
            if self.widest.saturating_mul(2) > self.limits.memory_bytes {
                return Err(TOO_WIDE.into());
            }
            Source::Merge(Merge::open(&mut self)?)
        };
        Ok(Sorted {
            schema: self.schema,
            order: self.order,
            probe: self.probe,
            rows: self.rows,
            source,
        })
    }
}

struct Cursor {
    run: StreamReader<BufReader<File>>,
    keys: Rows,
    row: usize,
    bytes: usize,
}

struct Merge {
    keys: Keys,
    memory: usize,
    /// Soft limit of one merged batch.
    bytes: usize,
    cursors: Vec<Cursor>,
    /// The current batch of each run, by run.
    batches: Vec<RecordBatch>,
    /// The runs that have rows left, the one with the next row last.
    live: Vec<usize>,
}

impl Merge {
    fn open(sorter: &mut Sorter<'_>) -> Result<Self, String> {
        let keys = Keys::new(&sorter.schema, &sorter.order)?;
        let empty = RecordBatch::new_empty(sorter.schema.clone());
        let mut merge = Self {
            memory: sorter.limits.memory_bytes,
            bytes: sorter.batch_cap,
            cursors: Vec::with_capacity(sorter.runs.len()),
            batches: vec![empty.clone(); sorter.runs.len()],
            live: Vec::with_capacity(sorter.runs.len()),
            keys,
        };
        for file in sorter.runs.drain(..) {
            let run = StreamReader::try_new(BufReader::new(file), None)
                .map_err(|e| format!("sort run: {e}"))?;
            merge.cursors.push(Cursor {
                run,
                keys: merge.keys.rows(&empty)?,
                row: 0,
                bytes: 0,
            });
        }
        for run in 0..merge.cursors.len() {
            (sorter.probe)()?;
            merge.load(run)?;
        }
        Ok(merge)
    }

    /// Read the next batch of a run and put the run in its place.
    fn load(&mut self, run: usize) -> Result<(), String> {
        let cursor = &mut self.cursors[run];
        let Some(batch) = cursor.run.next() else {
            self.batches[run] = RecordBatch::new_empty(self.batches[run].schema());
            cursor.bytes = 0;
            return Ok(());
        };
        let batch = batch.map_err(|e| format!("sort run: {e}"))?;
        cursor.bytes = charge(&batch, self.keys.width)?;
        cursor.keys = self.keys.rows(&batch)?;
        cursor.row = 0;
        self.batches[run] = batch;
        // `finish` has ruled this out for what the runs were written from.
        if 2 * self.cursors.iter().map(|c| c.bytes).sum::<usize>() > self.memory {
            return Err(TOO_WIDE.into());
        }
        self.place(run);
        Ok(())
    }

    fn place(&mut self, run: usize) {
        let cursors = &self.cursors;
        place(&mut self.live, run, |r| cursors[r].keys.row(cursors[r].row));
    }

    fn next(&mut self) -> Result<Option<RecordBatch>, String> {
        if self.live.is_empty() {
            return Ok(None);
        }
        let widths = self
            .batches
            .iter()
            .map(Widths::new)
            .collect::<Result<Vec<_>, _>>()?;
        let mut bytes = 0;
        let mut picked = Vec::new();
        let mut ended = None;
        while let Some(&run) = self.live.last() {
            let row = self.cursors[run].row;
            bytes += widths[run].row(row);
            if picked.len() == BATCH_ROWS || (!picked.is_empty() && bytes > self.bytes) {
                break;
            }
            picked.push((run, row));
            self.live.pop();
            self.cursors[run].row += 1;
            // The picked rows point into the current batches.
            if row + 1 == self.batches[run].num_rows() {
                ended = Some(run);
                break;
            }
            let cursors = &self.cursors;
            place(&mut self.live, run, |r| cursors[r].keys.row(cursors[r].row));
        }
        let merged = interleave_record_batch(&self.batches.iter().collect::<Vec<_>>(), &picked)
            .map_err(|e| e.to_string())?;
        if let Some(run) = ended {
            self.load(run)?;
        }
        Ok(Some(merged))
    }
}

enum Source {
    Held(Held),
    Merge(Merge),
}

/// A sorted stream, not yet encoded.
pub struct Sorted<'a> {
    schema: SchemaRef,
    order: Vec<SortField>,
    probe: &'a Probe<'a>,
    rows: u64,
    source: Source,
}

impl Iterator for Sorted<'_> {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Err(e) = (self.probe)() {
            return Some(Err(e));
        }
        match &mut self.source {
            Source::Held(held) => held.next().transpose(),
            Source::Merge(merge) => merge.next().transpose(),
        }
    }
}

impl Sorted<'_> {
    /// Encode the stream with the shared encoder, which checks the order again
    /// on the rows it writes. Every received file is provisional until success.
    ///
    /// # Errors
    ///
    /// Fails as [`super::emit_batches`] does, with the probe's error, when a
    /// run cannot be read back, or when the encoded rows are out of order or
    /// not as many as the sort took.
    pub fn emit(
        self,
        policy: WritePolicy,
        receive: impl FnMut(Encoded) -> Result<(), String>,
    ) -> Result<u64, String> {
        let writer = GroupWriter::sorted(self.schema.clone(), policy, &self.order)?;
        let expected = self.rows;
        let rows = emit(writer, self, receive)?;
        if rows != expected {
            return Err("sort changed the row count".into());
        }
        Ok(rows)
    }
}
