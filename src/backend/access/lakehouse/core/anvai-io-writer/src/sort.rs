//! Bounded sort of a typed stream ahead of the shared encoder
//! (specs/lakehouse/modules/08-sort-aware-rewrite.md). Sorted runs go to
//! unlinked temporary files, so scratch ends with its owner on every path.
//! The host owns eligibility, cancellation and publication.
use super::order::{bind, Key, Observer, SortField};
use super::stream::{emit, Widths};
use super::{Encoded, GroupWriter, WritePolicy};
use arrow::array::Array;
use arrow::compute::{interleave_record_batch, SortOptions};
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField as RowField};
use std::fs::File;
use std::io::{BufReader, BufWriter, Seek, Write};

/// Starts every refusal for a limit of [`SortLimits`], so that a host can
/// tell it from a failure of the input.
pub const SORT_LIMIT: &str = "sort limit reached: ";

/// Rows of one spilled or merged batch.
const BATCH_ROWS: usize = 8192;

/// What one sort may use. The caller's current input batch, the encoder's
/// open row group and the output spool have their own limits.
#[derive(Clone, Copy, Debug)]
pub struct SortLimits {
    /// Arrow buffers, sort keys and row indices held at once.
    pub memory_bytes: usize,
    /// All temporary runs together.
    pub spill_bytes: u64,
    /// Temporary runs, each of which is an open file.
    pub runs: usize,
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

/// The sorted rows of the held batches, cut into batches of a bounded size.
struct Held {
    batches: Vec<RecordBatch>,
    indices: Vec<(usize, usize)>,
    next: usize,
    /// Soft limit of one batch, with its keys.
    bytes: usize,
    key_width: usize,
}

impl Held {
    fn next(&mut self) -> Result<Option<RecordBatch>, String> {
        let start = self.next;
        if start == self.indices.len() {
            return Ok(None);
        }
        let batches = self.batches.iter().collect::<Vec<_>>();
        let widths = batches
            .iter()
            .map(|b| Widths::new(b))
            .collect::<Result<Vec<_>, _>>()?;
        let mut bytes = 0;
        while self.next < self.indices.len() && self.next - start < BATCH_ROWS {
            let (batch, row) = self.indices[self.next];
            bytes += widths[batch].row(row) + self.key_width;
            if self.next > start && bytes > self.bytes {
                break;
            }
            self.next += 1;
        }
        interleave_record_batch(&batches, &self.indices[start..self.next])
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
    probe: &'a Probe<'a>,
    arrival: Observer,
    arrived_sorted: bool,
    held: Vec<(RecordBatch, Rows)>,
    held_bytes: usize,
    runs: Vec<File>,
    spill_left: u64,
    rows: u64,
}

impl<'a> Sorter<'a> {
    /// A sort of one frozen schema.
    ///
    /// # Errors
    ///
    /// Returns a message when `order` is empty, names a field ID that the
    /// schema lacks, names one twice, or names a column that is not a 32-bit
    /// or 64-bit integer.
    pub fn new(
        schema: SchemaRef,
        order: &[SortField],
        limits: SortLimits,
        probe: &'a Probe<'a>,
    ) -> Result<Self, String> {
        let keys = Keys::new(&schema, order)?;
        Ok(Self {
            schema,
            order: order.to_vec(),
            arrival: Observer::new(keys.columns.clone()),
            arrived_sorted: true,
            keys,
            limits,
            probe,
            held: Vec::new(),
            held_bytes: 0,
            runs: Vec::new(),
            spill_left: limits.spill_bytes,
            rows: 0,
        })
    }

    /// The soft size of one spilled batch: the first batches of all runs fit
    /// half of the memory, and what they merge into fits the other half.
    fn batch_bytes(&self) -> usize {
        self.limits.memory_bytes / (2 * self.limits.runs.max(1) + 2)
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
        self.held.push((batch, rows));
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
        let (batches, keys): (Vec<_>, Vec<_>) = std::mem::take(&mut self.held).into_iter().unzip();
        self.held_bytes = 0;
        let mut indices = Vec::with_capacity(keys.iter().map(Rows::num_rows).sum());
        for (batch, rows) in keys.iter().enumerate() {
            indices.extend((0..rows.num_rows()).map(|row| (batch, row)));
        }
        // The position decides between equal keys. That keeps the order of
        // arrival without the scratch memory of a stable sort.
        indices.sort_unstable_by(|a, b| {
            keys[a.0]
                .row(a.1)
                .cmp(&keys[b.0].row(b.1))
                .then_with(|| a.cmp(b))
        });
        Held {
            batches,
            indices,
            next: 0,
            bytes: self.batch_bytes(),
            key_width: self.keys.width,
        }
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
        written?;
        self.spill_left = spill.left;
        let mut file = spill
            .file
            .into_inner()
            .map_err(|e| format!("sort run: {e}"))?;
        file.rewind().map_err(|e| format!("sort run: {e}"))?;
        self.runs.push(file);
        Ok(())
    }

    fn write_run(&self, held: &mut Held, spill: &mut Spill) -> Result<(), String> {
        let text = |e: arrow::error::ArrowError| format!("sort run: {e}");
        let mut run = StreamWriter::try_new(spill, &self.schema).map_err(text)?;
        while let Some(batch) = held.next()? {
            (self.probe)()?;
            run.write(&batch).map_err(text)?;
        }
        run.finish().map_err(text)
    }

    /// End the input. No output exists before this call, so a host can still
    /// decide against the rewrite.
    ///
    /// # Errors
    ///
    /// Returns the probe's error, or a message when the last run cannot be
    /// written or the first batches of the runs do not fit the memory.
    pub fn finish(mut self) -> Result<Sorted<'a>, String> {
        let source = if self.runs.is_empty() {
            Source::Held(self.take_held())
        } else {
            self.spill()?;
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
        // All arrays of a decoded batch share one buffer: count what each uses.
        let mut bytes = batch.num_rows() * self.keys.width;
        for column in batch.columns() {
            let data = column.to_data();
            bytes += data.get_slice_memory_size().map_err(|e| e.to_string())?;
        }
        cursor.keys = self.keys.rows(&batch)?;
        cursor.row = 0;
        cursor.bytes = bytes;
        self.batches[run] = batch;
        // The merged batch can take as much again.
        if 2 * self.cursors.iter().map(|c| c.bytes).sum::<usize>() > self.memory {
            return Err(format!("{SORT_LIMIT}the rows are too wide for the memory"));
        }
        self.place(run);
        Ok(())
    }

    fn place(&mut self, run: usize) {
        let cursors = &self.cursors;
        let key = cursors[run].keys.row(cursors[run].row);
        // Between equal keys the earlier run holds the earlier rows.
        let at = self.live.partition_point(|&other| {
            let theirs = cursors[other].keys.row(cursors[other].row);
            theirs.cmp(&key).then_with(|| other.cmp(&run)).is_gt()
        });
        self.live.insert(at, run);
    }

    fn next(&mut self) -> Result<Option<RecordBatch>, String> {
        let mut picked = Vec::new();
        while let Some(run) = self.live.pop() {
            let cursor = &mut self.cursors[run];
            picked.push((run, cursor.row));
            cursor.row += 1;
            let ended = cursor.row == self.batches[run].num_rows();
            if !ended {
                self.place(run);
            }
            // The picked rows point into the current batches.
            if ended || picked.len() == BATCH_ROWS {
                let batches = self.batches.iter().collect::<Vec<_>>();
                let merged =
                    interleave_record_batch(&batches, &picked).map_err(|e| e.to_string())?;
                if ended {
                    self.load(run)?;
                }
                return Ok(Some(merged));
            }
        }
        Ok(None)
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
