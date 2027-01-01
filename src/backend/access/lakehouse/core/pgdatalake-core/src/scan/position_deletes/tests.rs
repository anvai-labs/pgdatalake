//! The loader that reads columns gives what the loader that read cells gave,
//! the errors among it. The old loader stays here as the model.

use super::*;
use crate::manifest::DataContent;
use crate::scan::{
    load_row_deletes_from_files, open_for, PositionTarget, ScanPlan, ScopedDataFile,
};
use crate::storage::{ReadCancellation, ReadInterrupt};
use arrow::array::{ArrayRef, BinaryArray, Date32Array, Int32Array, StructArray};
use arrow::array::{DictionaryArray, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// What loading did on this thread.
pub(super) mod probe {
    use crate::storage::ReadCancellation;
    use std::cell::{Cell, RefCell};

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(in crate::scan) struct Counts {
        /// Times the rules for a path were asked.
        pub(in crate::scan) lookups: u64,
        /// Times positions were added to a set.
        pub(in crate::scan) stores: u64,
        /// Times a full list was sorted and freed of repeated positions.
        pub(in crate::scan) compactions: u64,
        /// The most positions a list held.
        pub(in crate::scan) longest: usize,
    }

    /// The token that the first counts of this kind cancel.
    type Stop = (ReadCancellation, fn(&Counts) -> bool);

    thread_local! {
        static COUNTS: Cell<Counts> = const { Cell::new(Counts {
            lookups: 0,
            stores: 0,
            compactions: 0,
            longest: 0,
        }) };
        static STOP: RefCell<Option<Stop>> = const { RefCell::new(None) };
    }

    pub(in crate::scan) fn count(add: impl FnOnce(&mut Counts)) {
        let mut now = COUNTS.get();
        add(&mut now);
        COUNTS.set(now);
        STOP.with_borrow(|stop| {
            if let Some((token, _)) = stop.as_ref().filter(|(_, when)| when(&now)) {
                token.cancel();
            }
        });
    }

    /// The counts since the last call.
    pub(super) fn take() -> Counts {
        COUNTS.take()
    }

    /// The counts start again, and the first that `when` accepts cancel
    /// `token`.
    pub(super) fn cancel_when(token: &ReadCancellation, when: fn(&Counts) -> bool) {
        take();
        STOP.set(Some((token.clone(), when)));
    }

    /// The question a host's own probe answers: whether that token is
    /// cancelled.
    #[cfg(feature = "host-integration")]
    pub(super) extern "C" fn cancelled() -> bool {
        STOP.with_borrow(|stop| stop.as_ref().is_some_and(|(token, _)| token.is_cancelled()))
    }
}

/// The loader as it was, word for word but for its name, the probe and how
/// the file is opened.
impl RowDeleteLoad<'_> {
    fn position_deletes_by_cell(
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
            crate::parquet::DeleteText {
                columns: &["file_path"],
                only: true,
                any_type: false,
            },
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
                return Err(StorageError::Decode(format!(
                    "delete file {}: position delete path differs from the declared data file",
                    file.file_path
                )));
            }
            if self.loaded.deletion_vectors.contains_key(&fp) {
                continue;
            }
            probe::count(|counts| counts.lookups += 1);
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
                return Err(StorageError::Decode(format!(
                    "delete file {}: position delete exceeds the referenced data file row count",
                    file.file_path
                )));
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
}

type Loader = fn(
    &mut RowDeleteLoad<'_>,
    &ScanTask,
    RowFileReader,
    &StorageIo,
    &str,
) -> Result<(), StorageError>;

const COLUMNS: Loader = |load, t, reader, io, key| load.position_deletes(t, reader, io, key);
const CELLS: Loader = |load, t, reader, io, key| load.position_deletes_by_cell(t, reader, io, key);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[usize::try_from(self.below(from.len() as u64)).unwrap()]
    }
}

fn path(n: u64) -> String {
    format!("s3://bucket/table/data/{n:04}.parquet")
}

/// A file of `content` at sequence `sequence`, filed under `region`.
fn task(content: DataContent, path: &str, rows: i64, sequence: i64, region: &str) -> ScanTask {
    let data_file = crate::manifest::DataFile {
        content,
        file_path: path.into(),
        file_format: "PARQUET".into(),
        partition: Some(serde_json::json!({ "region": region })),
        record_count: rows,
        file_size_in_bytes: 1,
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
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
    };
    ScanTask {
        sequence_number: sequence,
        partition_spec_id: 1,
        partitioned: true,
        partition_bound: true,
        entry: crate::manifest::ManifestEntry {
            status: crate::manifest::ManifestEntryStatus::Added,
            snapshot_id: 42,
            sequence_number: Some(sequence),
            file_sequence_number: Some(sequence),
            data_file,
        },
    }
}

fn delete_task(path: &std::path::Path, sequence: i64) -> ScanTask {
    let uri = format!("file://{}", path.display());
    task(DataContent::PositionDeletes, &uri, 1, sequence, "west")
}

/// A plan that reads the data files of `tasks`.
fn plan_of(tasks: Vec<ScanTask>) -> ScanPlan {
    ScanPlan {
        table_uuid: uuid::Uuid::nil(),
        schema_id: 1,
        default_spec_id: 1,
        snapshot_id: 42,
        tasks,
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
    }
}

/// The data files `0..files`, of `rows` rows each.
fn plan_of_files(files: u64, rows: i64) -> ScanPlan {
    let data = |n| task(DataContent::Data, &path(n), rows, 1, "west");
    plan_of((0..files).map(data).collect())
}

fn interruptible(io: StorageIo, by: Option<&ReadInterrupt>) -> StorageIo {
    match by {
        Some(ReadInterrupt::Token(token)) => io.with_cancellation(token.clone()),
        #[cfg(feature = "host-integration")]
        Some(ReadInterrupt::Probe(probe)) => io.with_read_interrupt(Some(*probe)),
        None => io,
    }
}

/// What the delete files of a plan are loaded into and under which rules.
struct Setting<'a> {
    plan: &'a ScanPlan,
    mode: Option<ScopedFieldMode>,
    vectors: &'a BTreeMap<String, i64>,
    interrupt: Option<ReadInterrupt>,
}

impl Setting<'_> {
    fn load(&self, by: Loader) -> Result<LoadedDeletes, StorageError> {
        let schema = crate::catalog::metadata::Schema {
            struct_type: crate::catalog::metadata::IcebergTypeMarker::Struct,
            schema_id: 1,
            identifier_field_ids: vec![],
            fields: vec![],
        };
        let mut loaded = LoadedDeletes::default();
        let mut vector_sequences = BTreeMap::new();
        for (path, &sequence) in self.vectors {
            vector_sequences.insert(path.as_str(), sequence);
            // A vector that applies is loaded for a file that the scan reads.
            let mut tasks = self.plan.tasks.iter();
            let data = tasks.find(|t| t.entry.data_file.file_path == *path);
            if data.is_some_and(|data| sequence >= data.sequence_number) {
                let vector = (sequence, Arc::default());
                loaded.deletion_vectors.insert(path.clone(), vector);
            }
        }
        let mut load = RowDeleteLoad {
            plan: self.plan,
            schema: &schema,
            field_mode: self.mode,
            vector_sequences,
            position_targets: None,
            loaded,
        };
        for t in &self.plan.delete_tasks {
            let (io, key) = open_for(&t.entry.data_file.file_path, None)?;
            let io = interruptible(io, self.interrupt.as_ref());
            by(&mut load, t, RowFileReader::Parquet, &io, &key)?;
        }
        Ok(load.loaded)
    }

    /// Both loaders give this.
    fn outcome(&self) -> Result<LoadedDeletes, String> {
        let text = |result: Result<LoadedDeletes, StorageError>| match result {
            Ok(loaded) => Ok(serde_json::to_string(&loaded).unwrap()),
            Err(error) => Err(format!("{error:?}")),
        };
        let columns = self.load(COLUMNS);
        assert_eq!(text(columns.clone()), text(self.load(CELLS)));
        columns.map_err(|error| error.to_string())
    }
}

fn plain(plan: &ScanPlan) -> Setting<'_> {
    static NONE: BTreeMap<String, i64> = BTreeMap::new();
    Setting {
        plan,
        mode: Some(ScopedFieldMode::Stable),
        vectors: &NONE,
        interrupt: None,
    }
}

type Column = (&'static str, i32, ArrayRef);

const PATH_ID: i32 = 2_147_483_546;
const POS_ID: i32 = 2_147_483_545;
const ROW_ID: i32 = 2_147_483_544;

/// How a delete file is written.
#[derive(Clone, Copy)]
struct Layout {
    dictionary: bool,
    group_rows: usize,
    ids: bool,
}

const WRITTEN: Layout = Layout {
    dictionary: true,
    group_rows: 1 << 20,
    ids: true,
};

fn parquet(columns: Vec<Column>, layout: Layout) -> Vec<u8> {
    let fields: Vec<_> = (columns.iter())
        .map(|(name, id, array)| {
            let field = Field::new(*name, array.data_type().clone(), true);
            let id = (PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
            if layout.ids {
                field.with_metadata(HashMap::from([id]))
            } else {
                field
            }
        })
        .collect();
    let schema = Arc::new(ArrowSchema::new(fields));
    let arrays = columns.into_iter().map(|(_, _, array)| array).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let zstd = parquet::basic::ZstdLevel::default();
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(layout.dictionary)
        .set_compression(parquet::basic::Compression::ZSTD(zstd))
        .set_max_row_group_row_count(Some(layout.group_rows))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn paths_and_positions(rows: &[(u64, u64)]) -> Vec<Column> {
    let paths = StringArray::from_iter_values(rows.iter().map(|&(n, _)| path(n)));
    let positions = rows.iter().map(|&(_, position)| position.cast_signed());
    vec![
        ("file_path", PATH_ID, Arc::new(paths)),
        (
            "pos",
            POS_ID,
            Arc::new(Int64Array::from_iter_values(positions)),
        ),
    ]
}

/// A directory of delete files.
struct Files(tempfile::TempDir);

impl Files {
    fn new() -> Self {
        crate::storage::test_allow_local_stores();
        Self(tempfile::tempdir().unwrap())
    }

    fn write(&self, name: &str, bytes: &[u8], sequence: i64) -> ScanTask {
        let path = self.0.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        delete_task(&path, sequence)
    }
}

/// The positions that a load of `rows` must give, from the rows alone.
fn expected(rows: &[(u64, u64)]) -> BTreeMap<String, BTreeSet<u64>> {
    let mut files: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for &(n, position) in rows {
        files.entry(path(n)).or_default().insert(position);
    }
    files
}

fn positions(loaded: &LoadedDeletes) -> BTreeMap<String, BTreeSet<u64>> {
    let of = |sets: &BTreeMap<i64, BTreeSet<u64>>| sets.values().flatten().copied().collect();
    let files = loaded.positions_by_file.iter();
    files.map(|(path, sets)| (path.clone(), of(sets))).collect()
}

#[test]
fn a_run_is_decided_once_in_a_batch_and_stored_once() {
    let files = Files::new();
    // Runs of 1,500, 10 and 990 rows in batches of 1,024 rows.
    let mut rows: Vec<_> = (0..1500).map(|position| (0, position)).collect();
    rows.extend((0..10).map(|position| (1, position)));
    rows.extend((0..990).map(|position| (2, 2 * position)));
    let mut plan = plan_of_files(3, 4000);
    let bytes = parquet(paths_and_positions(&rows), WRITTEN);
    plan.delete_tasks = vec![files.write("sorted.parquet", &bytes, 2)];
    let sorted = plain(&plan).outcome().unwrap();
    assert_eq!(positions(&sorted), expected(&rows));

    probe::take();
    plain(&plan).load(COLUMNS).unwrap();
    // The first run is in two batches, and so is the third.
    let counts = probe::take();
    assert_eq!((counts.lookups, counts.stores), (5, 3));

    // The same rows in another order, each path many times.
    let mut rng = Rng(3);
    for n in (1..rows.len()).rev() {
        let other = usize::try_from(rng.below(n as u64 + 1)).unwrap();
        rows.swap(n, other);
    }
    let bytes = parquet(paths_and_positions(&rows), WRITTEN);
    plan.delete_tasks = vec![files.write("shuffled.parquet", &bytes, 2)];
    let shuffled = plain(&plan).outcome().unwrap();
    assert_eq!(shuffled.positions_by_file, sorted.positions_by_file);
}

#[test]
fn cancellation_ends_a_load_at_the_next_batch() {
    let files = Files::new();
    let rows: Vec<_> = (0..5000).map(|position| (0, position)).collect();
    let mut plan = plan_of_files(1, 5000);
    let bytes = parquet(paths_and_positions(&rows), WRITTEN);
    plan.delete_tasks = vec![files.write("deletes.parquet", &bytes, 2)];
    let token = ReadCancellation::default();
    let setting = Setting {
        interrupt: Some(ReadInterrupt::Token(token.clone())),
        ..plain(&plan)
    };
    assert_eq!(positions(&setting.outcome().unwrap()), expected(&rows));
    probe::cancel_when(&token, |_| true);
    let stopped = setting.load(COLUMNS);
    assert!(matches!(stopped, Err(StorageError::ReadInterrupted)));
    assert_eq!(probe::take().lookups, 1);
    assert!(setting.outcome().is_err());
}

/// The load of `rows` and what it did.
fn counted(files: &Files, rows: &[(u64, u64)]) -> probe::Counts {
    let mut plan = plan_of_files(2, i64::MAX);
    let bytes = parquet(paths_and_positions(rows), WRITTEN);
    plan.delete_tasks = vec![files.write("counted.parquet", &bytes, 2)];
    let token = ReadInterrupt::Token(ReadCancellation::default());
    let setting = Setting {
        interrupt: Some(token),
        ..plain(&plan)
    };
    probe::take();
    let loaded = setting.load(COLUMNS).unwrap();
    assert_eq!(positions(&loaded), expected(rows));
    probe::take()
}

#[test]
fn a_list_grows_with_the_positions_deleted_and_not_with_the_rows() {
    let files = Files::new();
    let limit = LIST_LIMIT as u64;
    // The number of rows, and the number of positions they repeat.
    for (rows, distinct, longest) in [
        (4 * limit, 1, limit),
        (4 * limit, limit / 2, limit),
        // One more is over half of the limit, which doubles once.
        (4 * limit, limit / 2 + 1, 2 * limit),
    ] {
        let rows: Vec<_> = (0..rows).map(|row| (0, row % distinct * 7)).collect();
        let counts = counted(&files, &rows);
        assert_eq!(counts.longest as u64, longest, "{distinct} positions");
        assert!(counts.longest as u64 <= limit.max(4 * distinct));
        assert_eq!(counts.stores, 1);
    }
    // A long list of one file leaves the next file the limit of the start.
    let mut rows: Vec<_> = (0..3 * limit).map(|position| (0, position)).collect();
    let first = counted(&files, &rows).compactions;
    rows.extend((0..3 * limit).map(|_| (1, 5)));
    let both = counted(&files, &rows);
    assert_eq!((first, both.compactions, both.stores), (2, 2 + 3, 2));
}

#[test]
fn a_list_may_pass_its_limit_at_any_row_of_a_batch() {
    const BATCH: u64 = 1024;
    let files = Files::new();
    let limit = LIST_LIMIT as u64;
    assert_eq!(limit % BATCH, 0);
    // Rows of another file come first and move the limit within its batch.
    for (before, rows, compactions) in [
        // The list is full with the last row.
        (0, limit, 0),
        (10, limit, 0),
        // The next row is the first of a batch, or one within it.
        (0, limit + 1, 1),
        (10, limit + 1, 1),
        (BATCH - 1, limit + 1, 1),
        // The doubled limit is met in the same way.
        (0, 2 * limit, 1),
        (10, 2 * limit + 1, 2),
    ] {
        let orders: [fn(u64, u64) -> u64; 3] = [
            |row, _| 3 * row,
            |row, rows| 3 * (rows - row),
            // The last quarter repeats the first.
            |row, rows| row % (rows - rows / 4),
        ];
        for (order, position) in orders.into_iter().enumerate() {
            let mut all: Vec<_> = (0..before).map(|row| (1, row)).collect();
            all.extend((0..rows).map(|row| (0, position(row, rows))));
            let counts = counted(&files, &all);
            let what = format!("{before} rows, then {rows} in order {order}");
            assert_eq!(counts.compactions, compactions, "{what}");
            assert_eq!(counts.stores, 1 + u64::from(before > 0), "{what}");
        }
    }
}

/// Each batch is asked for first, and so is each step over a list within it.
#[cfg(feature = "host-integration")]
#[test]
fn cancellation_is_checked_before_a_list_is_compacted_or_stored() {
    let files = Files::new();
    let load = |rows: &[(u64, u64)], when: fn(&probe::Counts) -> bool| {
        let mut plan = plan_of_files(2, i64::MAX);
        let bytes = parquet(paths_and_positions(rows), WRITTEN);
        plan.delete_tasks = vec![files.write("deletes.parquet", &bytes, 2)];
        probe::cancel_when(&ReadCancellation::default(), when);
        let setting = Setting {
            interrupt: Some(ReadInterrupt::Probe(probe::cancelled)),
            ..plain(&plan)
        };
        let stopped = setting.load(COLUMNS);
        assert!(matches!(stopped, Err(StorageError::ReadInterrupted)));
        let counts = probe::take();
        (counts.compactions, counts.stores)
    };
    // The rules for a path are asked in the first batch, or right before the
    // step: in the batch that fills the list, and for the next path.
    let limit = LIST_LIMIT as u64;
    let mut rows = vec![(1, 0)];
    rows.extend((0..3 * limit).map(|position| (0, position)));
    assert_eq!(load(&rows[1..5000], |_| true), (0, 0));
    assert_eq!(load(&rows, |counts| counts.lookups == 2), (0, 0));
    assert_eq!(load(&rows, |counts| counts.lookups == 66), (0, 1));
    assert_eq!(load(&rows, |counts| counts.compactions == 1), (1, 1));
}

/// `bytes` with a page of the second row group that cannot be unpacked.
fn damaged(mut bytes: Vec<u8>) -> Vec<u8> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let file = SerializedFileReader::new(bytes::Bytes::copy_from_slice(&bytes)).unwrap();
    let (start, length) = file.metadata().row_group(1).column(0).byte_range();
    let chunk = usize::try_from(start).unwrap()..usize::try_from(start + length).unwrap();
    let chunk = &mut bytes[chunk];
    let frame = [0x28, 0xb5, 0x2f, 0xfd];
    let at = chunk.windows(4).position(|four| four == frame).unwrap();
    chunk[at..at + 4].fill(0);
    bytes
}

/// However the read can be interrupted, a file that is damaged after its
/// first batch, or has a path there that is no text, gives that error and
/// leaves nothing behind.
#[test]
fn a_damaged_batch_fails_the_whole_load() {
    let schema = serde_json::json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            { "id": 1, "name": "id", "required": false, "type": "long" },
            { "id": PATH_ID, "name": "file_path", "required": false, "type": "string" },
        ],
    });
    let schema = serde_json::from_value(schema).unwrap();
    let files = Files::new();
    let groups = Layout {
        group_rows: 1024,
        ..WRITTEN
    };
    let rows: Vec<_> = (0..3000).map(|position| (0, position)).collect();
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..3000));
    let positions = parquet(paths_and_positions(&rows), groups);
    let keys = parquet(vec![("id", 1, ids)], groups);
    let interrupts = [
        None,
        Some(ReadInterrupt::Token(ReadCancellation::default())),
        #[cfg(feature = "host-integration")]
        Some(ReadInterrupt::Probe(probe::cancelled)),
    ];
    let known = path(0);
    let late = |column| {
        let mut paths = vec![known.as_bytes(); 3000];
        paths[2999] = b"s3://bucket/\xff";
        stored_paths(column, &paths, None)
    };
    // Two values that share a character, in the encoding that joins them.
    let split = || {
        let mut paths = vec![known.as_bytes(); 3000];
        (paths[2998], paths[2999]) = (b"s3://bucket/\xc3", b"\xa9.parquet");
        let joined = parquet::basic::Encoding::DELTA_LENGTH_BYTE_ARRAY;
        stored_paths("binary file_path (STRING)", &paths, Some(joined))
    };
    let no_text = "field \"file_path\" is an Iceberg String and holds bytes that are not valid";
    let damage = damaged(positions.clone());
    for (content, bytes, broken) in [
        (
            DataContent::PositionDeletes,
            positions,
            vec![
                (damage, DAMAGE),
                (late("binary file_path"), no_text),
                (late("binary file_path (JSON)"), no_text),
                (late("binary file_path (STRING)"), "non UTF-8 data"),
                (split(), no_text),
            ],
        ),
        (
            DataContent::EqualityDeletes,
            keys.clone(),
            vec![
                (damaged(keys), DAMAGE),
                (late("binary file_path"), no_text),
                (late("binary file_path (JSON)"), no_text),
                (late("binary file_path (STRING)"), "non UTF-8 data"),
                (split(), no_text),
            ],
        ),
    ] {
        let write = |name, bytes: &[u8], fault: &str| {
            let mut delete = files.write(name, bytes, 2);
            delete.entry.data_file.content = content;
            let word = fault == no_text || fault == "non UTF-8 data";
            let key = if word { PATH_ID } else { 1 };
            delete.entry.data_file.equality_ids = Some(vec![key]);
            delete
        };
        let intact = write("intact.parquet", &bytes, "");
        for (interrupt, (broken, fault)) in interrupts
            .iter()
            .flat_map(|by| broken.iter().map(move |file| (by, file)))
        {
            let broken = write("broken.parquet", broken, fault);
            let load = |deletes: &[&ScanTask]| {
                let mut plan = plan_of_files(1, 3000);
                plan.delete_tasks = deletes.iter().map(|&task| task.clone()).collect();
                let open = |path: &str| {
                    let (io, key) = open_for(path, None)?;
                    Ok((interruptible(io, interrupt.as_ref()), key))
                };
                let mode = Some(ScopedFieldMode::Stable);
                let loaded = load_row_deletes_from_files(&plan, &schema, mode, open, false);
                loaded.map(|loaded| serde_json::to_string(&loaded).unwrap())
            };
            let before = load(&[&intact]).unwrap();
            let Err(StorageError::Decode(error)) = load(&[&intact, &broken]) else {
                panic!("a damaged file was loaded");
            };
            assert!(error.contains(fault), "{error}");
            assert_eq!(error.matches("broken.parquet: ").count(), 1, "{error}");
            assert_eq!(load(&[&intact]).unwrap(), before);
        }
    }
}

const DAMAGE: &str = "parquet read: Parquet argument error: External: Unknown frame descriptor";

/// Without field IDs the name alone finds a column.
#[test]
fn the_first_of_two_columns_of_one_name_is_read() {
    let files = Files::new();
    let paths = |n| -> ArrayRef { Arc::new(StringArray::from(vec![path(n); 2])) };
    let rows = |rows: [i64; 2]| -> ArrayRef { Arc::new(Int64Array::from(rows.to_vec())) };
    let columns = vec![
        ("pos", POS_ID, rows([3, 4])),
        ("file_path", PATH_ID, paths(0)),
        ("pos", POS_ID, rows([5, 6])),
        ("file_path", PATH_ID, paths(1)),
    ];
    let layout = Layout {
        ids: false,
        ..WRITTEN
    };
    let mut plan = plan_of_files(2, 9);
    plan.delete_tasks = vec![files.write("twice.parquet", &parquet(columns, layout), 2)];
    let setting = Setting {
        mode: None,
        ..plain(&plan)
    };
    let loaded = setting.outcome().unwrap();
    assert_eq!(positions(&loaded), expected(&[(0, 3), (0, 4)]));
}

#[test]
fn the_first_row_that_breaks_a_rule_gives_the_error() {
    let files = Files::new();
    let bound = "exceeds the referenced data file row count";
    let declared = "differs from the declared data file";
    let kept = path(0);
    let rows = |paths: &[Option<&str>], positions: &[Option<i64>]| -> Vec<Column> {
        vec![
            (
                "file_path",
                PATH_ID,
                Arc::new(StringArray::from(paths.to_vec())),
            ),
            (
                "pos",
                POS_ID,
                Arc::new(Int64Array::from(positions.to_vec())),
            ),
        ]
    };
    let (own, other) = (Some(kept.as_str()), Some("other"));
    for (paths, positions, message) in [
        // The row count is 9. The last position in it, then the next one.
        ([own, own, own], [Some(1), Some(8), Some(3)], None),
        ([own, own, own], [Some(1), Some(3), Some(9)], Some(bound)),
        ([own, own, own], [Some(9), Some(-1), None], Some(bound)),
        (
            [own, own, own],
            [Some(1), Some(-1), Some(9)],
            Some("Int64(-1)"),
        ),
        (
            [own, own, own],
            [Some(1), None, Some(-1)],
            Some("row number: Null"),
        ),
        (
            [own, None, own],
            [Some(1), None, Some(9)],
            Some("string: Null"),
        ),
        ([own, None, own], [Some(9), Some(1), Some(1)], Some(bound)),
        // The position of a row is checked before its path is compared.
        (
            [own, other, own],
            [Some(1), Some(-5), Some(1)],
            Some("Int64(-5)"),
        ),
        (
            [own, other, own],
            [Some(1), Some(5), Some(-1)],
            Some(declared),
        ),
        ([own, other, own], [Some(9), Some(5), Some(1)], Some(bound)),
    ] {
        let mut plan = plan_of_files(1, 9);
        let bytes = parquet(rows(&paths, &positions), WRITTEN);
        let mut delete = files.write("rows.parquet", &bytes, 2);
        delete.entry.data_file.referenced_data_file = Some(kept.clone());
        plan.delete_tasks = vec![delete];
        match (plain(&plan).outcome(), message) {
            (Ok(loaded), None) => assert_eq!(loaded.positions_by_file[&kept][&2].len(), 3),
            (Err(error), Some(message)) => assert!(error.contains(message), "{error}"),
            (outcome, _) => panic!("{message:?}: {outcome:?}"),
        }
    }
    // A NULL is no empty path, though both have no bytes in the array.
    let bytes = parquet(rows(&[Some(""), None], &[Some(1), Some(1)]), WRITTEN);
    let mut plan = plan_of_files(1, 9);
    plan.delete_tasks = vec![files.write("empty.parquet", &bytes, 2)];
    let error = plain(&plan).outcome().unwrap_err();
    assert!(error.contains("string: Null"), "{error}");
    // Rows that do not apply are not bounded, and each position is checked.
    for (positions, fails) in [([Some(1), Some(99)], false), ([Some(1), Some(-1)], true)] {
        let mut plan = plan_of_files(1, 9);
        let bytes = parquet(rows(&[other, other], &positions), WRITTEN);
        plan.delete_tasks = vec![files.write("foreign.parquet", &bytes, 2)];
        let outcome = plain(&plan).outcome();
        assert_eq!(outcome.is_err(), fails);
        assert!(outcome.is_err() || outcome.unwrap().positions_by_file.is_empty());
    }
}

/// A delete file with one row: position 1 of the file whose path is stored
/// as these bytes, in a column that the Parquet schema declares as `column`.
fn stored_path(column: &str, path: &[u8]) -> Vec<u8> {
    stored_paths(column, &[path], None)
}

/// The same with these paths, one row group for each 1,024.
fn stored_paths(
    column: &str,
    paths: &[&[u8]],
    encoding: Option<parquet::basic::Encoding>,
) -> Vec<u8> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    use parquet::data_type::{FixedLenByteArrayType, Int32Type, Int64Type};
    let message = format!(
        "message deletes {{ required {column} = {PATH_ID}; required int64 pos = {POS_ID}; }}"
    );
    let schema = parquet::schema::parser::parse_message_type(&message).unwrap();
    let mut properties = WriterProperties::builder().set_dictionary_enabled(encoding.is_none());
    if let Some(encoding) = encoding {
        properties = properties.set_column_encoding("file_path".into(), encoding);
    }
    let mut writer = parquet::file::writer::SerializedFileWriter::new(
        Vec::new(),
        Arc::new(schema),
        Arc::new(properties.build()),
    )
    .unwrap();
    let mut next = 1;
    for paths in paths.chunks(1024) {
        let mut group = writer.next_row_group().unwrap();
        let mut out = group.next_column().unwrap().unwrap();
        let bytes = paths.iter().map(|path| ByteArray::from(path.to_vec()));
        if column.starts_with("fixed") {
            let out = out.typed::<FixedLenByteArrayType>();
            let bytes: Vec<_> = bytes.map(Into::into).collect();
            out.write_batch(&bytes, None, None).unwrap();
        } else if column.starts_with("int32") {
            let out = out.typed::<Int32Type>();
            out.write_batch(&vec![10_957; paths.len()], None, None)
                .unwrap();
        } else {
            let out = out.typed::<ByteArrayType>();
            let bytes: Vec<_> = bytes.collect();
            out.write_batch(&bytes, None, None).unwrap();
        }
        out.close().unwrap();
        let mut out = group.next_column().unwrap().unwrap();
        let positions: Vec<i64> = (next..).take(paths.len()).collect();
        next += i64::try_from(paths.len()).unwrap();
        let typed = out.typed::<Int64Type>();
        typed.write_batch(&positions, None, None).unwrap();
        out.close().unwrap();
        group.close().unwrap();
    }
    writer.into_inner().unwrap()
}

/// The format says that the path is a string, whether the file does or not.
/// So a path applies or the load fails. It is never a path that no data file
/// has.
#[test]
fn a_path_without_the_annotation_of_a_string_is_read_as_one() {
    let files = Files::new();
    let kept = path(0);
    let known = kept.as_bytes();
    let length = known.len();
    let no_text = "field \"file_path\" is an Iceberg String and holds bytes that are not valid";
    let no_type = "field \"file_path\" has incompatible physical type";
    for (n, (column, stored, error)) in [
        ("binary file_path (STRING)", known, None),
        ("binary file_path (UTF8)", known, None),
        ("binary file_path (JSON)", known, None),
        ("binary file_path", known, None),
        ("binary file_path (ENUM)", known, None),
        ("binary file_path (BSON)", known, None),
        ("binary file_path", b"s3://bucket/\xff", Some(no_text)),
        (
            "binary file_path (JSON)",
            b"s3://bucket/\xff",
            Some(no_text),
        ),
        (
            "binary file_path (STRING)",
            b"s3://bucket/\xff",
            Some("non UTF-8 data"),
        ),
        ("binary file_path (UTF8)", b"\xc3", Some("non UTF-8 data")),
        ("binary file_path (ENUM)", b"\xc3", Some(no_text)),
        ("binary file_path (DECIMAL(9,2))", b"1", Some(no_type)),
        (
            &format!("fixed_len_byte_array({length}) file_path"),
            known,
            Some(no_type),
        ),
        (
            "fixed_len_byte_array(16) file_path",
            &known[..16],
            Some(no_type),
        ),
        ("int32 file_path (DATE)", b"", Some(no_type)),
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = stored_path(column, stored);
        for declared in [None, Some(kept.clone())] {
            for mode in [None, Some(ScopedFieldMode::Stable)] {
                let mut plan = plan_of_files(1, 9);
                let mut delete = files.write(&format!("{n}.parquet"), &bytes, 2);
                delete
                    .entry
                    .data_file
                    .referenced_data_file
                    .clone_from(&declared);
                plan.delete_tasks = vec![delete];
                let setting = Setting {
                    mode,
                    ..plain(&plan)
                };
                let what = format!("{column}, {declared:?}, by ID: {}", mode.is_some());
                match (setting.outcome(), error) {
                    (Ok(loaded), None) => {
                        assert_eq!(positions(&loaded), expected(&[(0, 1)]), "{what}");
                    }
                    (Err(got), Some(error)) => {
                        assert!(got.contains(error), "{what}: {got}");
                        assert!(got.contains(&format!("{n}.parquet")), "{what}: {got}");
                    }
                    (outcome, _) => panic!("{what}: {outcome:?}"),
                }
            }
        }
    }
    // Another path is still another data file.
    let bytes = stored_path("binary file_path", path(1).as_bytes());
    let mut plan = plan_of_files(1, 9);
    plan.delete_tasks = vec![files.write("other.parquet", &bytes, 2)];
    assert!(plain(&plan).outcome().unwrap().positions_by_file.is_empty());
}

/// Some writers embed an Arrow schema that asks for long offsets. The reader
/// goes by the annotations of the file.
#[test]
fn a_path_of_long_offsets_is_read_with_and_without_the_annotation() {
    use arrow::array::{LargeBinaryArray, LargeStringArray};
    let files = Files::new();
    let kept = path(0);
    let bad = [&b"\xff"[..]];
    let columns: [(ArrayRef, bool); 3] = [
        (Arc::new(LargeStringArray::from(vec![kept.as_str()])), true),
        (
            Arc::new(LargeBinaryArray::from(vec![kept.as_bytes()])),
            true,
        ),
        (Arc::new(LargeBinaryArray::from(bad.to_vec())), false),
    ];
    for (paths, text) in columns {
        let what = format!("{}, {text}", paths.data_type());
        let position: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let bytes = parquet(
            vec![("file_path", PATH_ID, paths), ("pos", POS_ID, position)],
            WRITTEN,
        );
        for mode in [None, Some(ScopedFieldMode::Stable)] {
            let mut plan = plan_of_files(1, 9);
            plan.delete_tasks = vec![files.write("long.parquet", &bytes, 2)];
            let setting = Setting {
                mode,
                ..plain(&plan)
            };
            match setting.outcome() {
                Ok(loaded) => assert!(text && positions(&loaded) == expected(&[(0, 1)]), "{what}"),
                Err(error) => assert!(
                    !text && error.contains("not valid UTF-8"),
                    "{what}: {error}"
                ),
            }
        }
    }
}

/// One data file of sequence 2 in the west, as a table of format 2 or 3
/// describes it, whether the scan reads it or not.
fn plan_of_one(third: bool, selected: bool) -> ScanPlan {
    let mut plan = plan_of_files(1, 9);
    plan.tasks[0].sequence_number = 2;
    let partition = plan.tasks[0].entry.data_file.partition.clone();
    if third {
        let file = ScopedDataFile {
            file_format: "PARQUET".into(),
            record_count: 9,
            sequence_number: 2,
            partition_spec_id: 1,
            partition,
            selected,
        };
        plan.scoped_v3_data = Some(BTreeMap::from([(path(0), file)]));
    } else if !selected {
        let target = PositionTarget {
            sequence_number: 2,
            record_count: 9,
            partition_spec_id: 1,
            bound_partition: partition,
        };
        plan.pruned_position_targets.insert(path(0), target);
    }
    if !selected {
        plan.tasks.clear();
    }
    plan
}

/// The rules in plain words, without the model: row 9 of a file of nine rows
/// is an error where the delete applies, and is nobody's row where not.
#[test]
fn sequence_partition_and_vector_decide_which_rows_apply() {
    let files = Files::new();
    let write = |position| parquet(paths_and_positions(&[(0, 1), (0, position)]), WRITTEN);
    let (inside, outside) = (write(8), write(9));
    for (third, selected) in [(false, true), (false, false), (true, true), (true, false)] {
        for (sequence, spec, region, vector, applies) in [
            (2, 1, "west", None, true),
            (3, 1, "west", None, true),
            (1, 1, "west", None, false),
            (3, 1, "east", None, false),
            (3, 2, "west", None, false),
            // The vector stands for the rows, unless it is older than the
            // data file.
            (3, 1, "west", Some(2), false),
            (3, 1, "west", Some(1), true),
        ] {
            let mut plan = plan_of_one(third, selected);
            let vectors: BTreeMap<_, _> =
                vector.map(|vector| (path(0), vector)).into_iter().collect();
            for (bytes, fails) in [(&inside, false), (&outside, applies)] {
                let mut delete = files.write("rows.parquet", bytes, sequence);
                delete.partition_spec_id = spec;
                delete.entry.data_file.partition = Some(serde_json::json!({ "region": region }));
                plan.delete_tasks = vec![delete];
                let what = format!("{third} {selected} {sequence} {spec} {region} {vector:?}");
                let setting = Setting {
                    vectors: &vectors,
                    ..plain(&plan)
                };
                match setting.outcome() {
                    Ok(loaded) => {
                        assert!(!fails, "{what}");
                        let stored = positions(&loaded);
                        let want = expected(if applies && selected {
                            &[(0, 1), (0, 8)]
                        } else {
                            &[]
                        });
                        assert_eq!(stored, want, "{what}");
                    }
                    Err(error) => assert!(fails && error.contains("row count"), "{what}: {error}"),
                }
            }
        }
    }
}

/// A random plan: data files that the scan reads or leaves out, of several
/// sequences and partitions, in a table of format 2 or 3.
fn random_plan(rng: &mut Rng) -> (ScanPlan, BTreeMap<String, i64>, Vec<i64>) {
    let mut plan = plan_of(Vec::new());
    let mut vectors = BTreeMap::new();
    let mut counts = Vec::new();
    let third = rng.one_in(3);
    let mut data = BTreeMap::new();
    for n in 0..=rng.below(6) {
        let mut rows = rng.pick(&[3000, 3000, 9000, 1 << 40, i64::MAX]);
        if !third && rng.one_in(60) {
            rows = -1;
        }
        counts.push(rows);
        let sequence = rng.pick(&[1, 1, 2, 3]);
        let region = rng.pick(&["west", "west", "west", "east"]);
        let data_task = task(DataContent::Data, &path(n), rows, sequence, region);
        let selected = !rng.one_in(3);
        if rng.one_in(6) {
            vectors.insert(path(n), rng.pick(&[1, 2, 3]));
        }
        let partition = data_task.entry.data_file.partition.clone();
        if third {
            let file = ScopedDataFile {
                file_format: "PARQUET".into(),
                record_count: u64::try_from(rows).unwrap(),
                sequence_number: sequence,
                partition_spec_id: 1,
                partition: partition.clone(),
                selected,
            };
            data.insert(path(n), file);
        } else if !selected {
            let target = PositionTarget {
                sequence_number: sequence,
                record_count: rows,
                partition_spec_id: 1,
                bound_partition: partition,
            };
            plan.pruned_position_targets.insert(path(n), target);
        }
        if selected {
            plan.tasks.push(data_task);
        }
    }
    plan.scoped_v3_data = third.then_some(data);
    (plan, vectors, counts)
}

/// Random runs of rows, for the data files of `counts` and for two files
/// that the plan does not know. A few rows break a rule.
fn random_rows(rng: &mut Rng, counts: &[i64]) -> Vec<(Option<u64>, Option<i64>)> {
    let faults = rng.one_in(6);
    let files = counts.len() as u64;
    let mut rows = Vec::new();
    for _ in 0..rng.below(7) {
        let n = rng.below(files + 2);
        let limit = usize::try_from(n).ok().and_then(|n| counts.get(n));
        let limit = limit.map_or(5000, |&rows| rows.max(1));
        let length = rng.pick(&[1, 1, 3, 40, 1023, 1024, 1025, 2500]);
        // At the start of the file or at its end.
        let length = length.min(limit);
        let first = if rng.one_in(2) { 0 } else { limit - length };
        for step in 0..length {
            rows.push((Some(n), Some(first + step)));
        }
    }
    if rng.one_in(4) {
        for n in (1..rows.len()).rev() {
            rows.swap(n, usize::try_from(rng.below(n as u64 + 1)).unwrap());
        }
    } else if rng.one_in(2) {
        rows.sort_unstable();
    }
    if faults && !rows.is_empty() {
        for _ in 0..=rng.below(2) {
            let row = usize::try_from(rng.below(rows.len() as u64)).unwrap();
            let limit = rows[row]
                .0
                .and_then(|n| counts.get(usize::try_from(n).unwrap()));
            match rng.below(4) {
                0 => rows[row].0 = None,
                1 => rows[row].1 = None,
                2 => rows[row].1 = Some(-1 - i64::try_from(rng.below(9)).unwrap()),
                _ => rows[row].1 = Some(limit.map_or(1, |&rows| rows.max(0))),
            }
        }
    }
    rows
}

/// The path column in the type most files have, or now and then in another.
fn random_path_column(rng: &mut Rng, paths: &[Option<String>]) -> ArrayRef {
    let texts = || paths.iter().map(Option::as_deref);
    match rng.below(80) {
        0 => Arc::new(arrow::array::LargeStringArray::from_iter(texts())),
        1 => Arc::new(texts().collect::<DictionaryArray<Int32Type>>()),
        // A byte array without the annotation of a string.
        5..15 => Arc::new(BinaryArray::from_iter(
            texts().map(|path| path.map(str::as_bytes)),
        )),
        // One value in it is no text.
        2 => Arc::new(BinaryArray::from_iter(texts().enumerate().map(
            |(row, path)| {
                path.map(str::as_bytes)
                    .filter(|_| row != 0)
                    .or(Some(&[0xff]))
            },
        ))),
        3 => Arc::new(Date32Array::from(vec![10_957; paths.len()])),
        4 => Arc::new(Int64Array::from(vec![1; paths.len()])),
        _ => Arc::new(StringArray::from_iter(texts())),
    }
}

fn random_position_column(rng: &mut Rng, positions: &[Option<i64>]) -> ArrayRef {
    match rng.below(80) {
        0 => Arc::new(Int32Array::from_iter(
            (positions.iter()).map(|p| p.and_then(|p| i32::try_from(p).ok())),
        )),
        1 => Arc::new(TimestampMillisecondArray::from(positions.to_vec())),
        // A moment that microseconds cannot hold has an error of its own.
        2 => Arc::new(TimestampMillisecondArray::from(vec![
            i64::MAX;
            positions.len()
        ])),
        3 => Arc::new(StringArray::from(vec!["7"; positions.len()])),
        _ => Arc::new(Int64Array::from(positions.to_vec())),
    }
}

fn random_file(rng: &mut Rng, counts: &[i64]) -> Vec<u8> {
    let rows = random_rows(rng, counts);
    let paths: Vec<_> = rows.iter().map(|row| row.0.map(path)).collect();
    let positions: Vec<_> = rows.iter().map(|row| row.1).collect();
    let mut columns: Vec<Column> = vec![
        ("file_path", PATH_ID, random_path_column(rng, &paths)),
        ("pos", POS_ID, random_position_column(rng, &positions)),
    ];
    if rng.one_in(3) {
        // The deleted rows themselves, which a writer may add.
        let ids: ArrayRef = Arc::new(Int64Array::from(positions));
        let id = Arc::new(Field::new("id", DataType::Int64, true));
        let payload: ArrayRef = Arc::new(StructArray::from(vec![(id, ids)]));
        columns.insert(rng.pick(&[0, 1, 2]), ("row", ROW_ID, payload));
    }
    if rng.one_in(3) {
        columns.reverse();
    }
    if rng.one_in(60) {
        columns.remove(rng.pick(&[0, 1]));
    }
    let layout = Layout {
        dictionary: rng.one_in(2),
        group_rows: rng.pick(&[700, 1024, 1 << 20]),
        ids: !rng.one_in(4),
    };
    let mut bytes = parquet(columns, layout);
    match rng.below(25) {
        0 => bytes.truncate(usize::try_from(rng.below(bytes.len() as u64)).unwrap()),
        1 => {
            // Damage that the decoder meets in the first batch or in a later one.
            let at = 4 + usize::try_from(rng.below(bytes.len() as u64 / 2)).unwrap();
            bytes[at] ^= 0x55;
        }
        _ => {}
    }
    bytes
}

#[test]
fn columns_give_what_cells_gave_on_random_files() {
    let files = Files::new();
    let mut rng = Rng(0x5eed);
    let mut errors: BTreeMap<&str, u32> = BTreeMap::new();
    let (mut loads, mut stored, mut beyond) = (0, 0, 0);
    for round in 0..1500 {
        let (mut plan, vectors, counts) = random_plan(&mut rng);
        for n in 0..=rng.below(3) {
            let bytes = random_file(&mut rng, &counts);
            let sequence = rng.pick(&[1, 2, 3, 3]);
            let mut delete = files.write(&format!("{n}.parquet"), &bytes, sequence);
            if rng.one_in(8) {
                delete.entry.data_file.partition = None;
            }
            if rng.one_in(12) {
                delete.partition_spec_id = 2;
            }
            if rng.one_in(20) {
                delete.entry.data_file.referenced_data_file = Some(path(rng.below(2)));
            }
            plan.delete_tasks.push(delete);
        }
        let token = ReadInterrupt::Token(ReadCancellation::default());
        let setting = Setting {
            plan: &plan,
            mode: rng.one_in(2).then_some(ScopedFieldMode::Stable),
            vectors: &vectors,
            interrupt: rng.one_in(2).then_some(token),
        };
        match setting.outcome() {
            Ok(loaded) => {
                loads += 1;
                stored += u32::from(!loaded.positions_by_file.is_empty());
                let sets = loaded.positions_by_file.values().flat_map(BTreeMap::values);
                let far = sets
                    .flatten()
                    .any(|&position| position > u64::from(u32::MAX));
                beyond += u32::from(far);
            }
            Err(error) => {
                let kind = KINDS.iter().find(|kind| error.contains(**kind));
                let kind = kind.unwrap_or_else(|| panic!("round {round}: {error}"));
                *errors.entry(kind).or_default() += 1;
            }
        }
    }
    println!("{loads} loads, {stored} with positions, {beyond} beyond 32 bits, {errors:?}");
    assert!(loads > 500 && stored > 300 && beyond > 50);
    let missing: Vec<_> = (KINDS.iter())
        .filter(|kind| !errors.contains_key(**kind))
        .collect();
    assert!(missing.is_empty(), "never seen: {missing:?}");
}

/// The errors that the random files must all reach.
const KINDS: [&str; 12] = [
    "not valid UTF-8",
    "has no file_path column",
    "has no pos column",
    "file_path is not a string",
    "pos is not a row number",
    "differs from the declared data file",
    "exceeds the referenced data file row count",
    "negative position delete target row count",
    "has incompatible physical type",
    "timestamp out of range",
    "parquet open",
    "parquet read",
];

/// CPU time of this thread so far. The loaders run on one thread here.
#[cfg(all(target_os = "linux", feature = "host-integration"))]
fn cpu() -> std::time::Duration {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    let seconds = u64::try_from(now.tv_sec).unwrap();
    std::time::Duration::new(seconds, u32::try_from(now.tv_nsec).unwrap())
}

/// Both loaders on 1,000,000 deletes of 1, 10 and 1,000 data files, sorted,
/// and of 1 and 1,000 in any order. Timing depends on the machine: this asserts
/// nothing about it. Run with
/// `cargo test --release -p pgdatalake-core --lib -- --ignored --nocapture load_of_a_million`.
#[cfg(all(target_os = "linux", feature = "host-integration"))]
#[test]
#[ignore = "manual measurement; run explicitly"]
fn load_of_a_million_position_deletes() {
    const DELETES: u64 = 1_000_000;
    let files = Files::new();
    for (data_files, sorted) in [
        (1, true),
        (10, true),
        (1000, true),
        (1, false),
        (1000, false),
    ] {
        let each = DELETES / data_files;
        let mut rows: Vec<_> = (0..DELETES).map(|n| (n / each, n % each * 3)).collect();
        if !sorted {
            let mut rng = Rng(1);
            for n in (1..rows.len()).rev() {
                rows.swap(n, usize::try_from(rng.below(n as u64 + 1)).unwrap());
            }
        }
        let mut plan = plan_of_files(data_files, i64::try_from(3 * each).unwrap());
        let bytes = parquet(paths_and_positions(&rows), WRITTEN);
        plan.delete_tasks = vec![files.write("million.parquet", &bytes, 2)];
        for sample in 0..3 {
            let mut arms = [("cells", CELLS), ("columns", COLUMNS)];
            arms.rotate_left(sample % 2);
            for (name, loader) in arms {
                let (wall, used) = (std::time::Instant::now(), cpu());
                let loaded = plain(&plan).load(loader).unwrap();
                let (wall, used) = (wall.elapsed(), cpu().saturating_sub(used));
                assert_eq!(loaded.positions_by_file.len() as u64, data_files);
                println!(
                    "{data_files} files, sorted {sorted}, {name}: wall {:.1} ms, CPU {:.1} ms",
                    wall.as_secs_f64() * 1e3,
                    used.as_secs_f64() * 1e3
                );
            }
        }
    }
}
