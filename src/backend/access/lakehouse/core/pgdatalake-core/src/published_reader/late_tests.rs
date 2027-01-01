//! Late conditions of a planned read, driven as a host without PostgreSQL
//! would. The files that a stream must leave out are deleted before the read.
use super::pruning::Coverage;
use super::{
    IntegerComparison, IntegerCondition, IntegerPredicate, KeyOrder, MembershipDecline,
    MembershipOutcome, MembershipReduction, MembershipRefusal, ReadCancellation, ReadPreferences,
    VisibleBatchStream, VisibleReadError, NO_CUTOFF, TOP_KEYS_MAX,
};
use crate::catalog::digest::{hex_digest, sha256};
use crate::manifest::encode::{build_manifest_bytes_entries, build_manifest_list_bytes};
use crate::manifest::{
    DataContent, DataFile, ManifestEntry, ManifestEntryStatus, ManifestListEntry,
};
use crate::read_binding::BoundReadObservation;
use crate::read_root::ScopedReadRoot;
use arrow::array::{Array, ArrayRef, AsArray, Date32Array, Int64Array, StringArray};
use arrow::datatypes::{Date32Type, Field, Int64Type, Schema};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

mod recorded;

const ROOT: &str = "file:///warehouse/events";
const TABLE: uuid::Uuid = uuid::Uuid::from_u128(7);
const PIN: i64 = 5;
const KEY: i64 = 1;
const ROW: i64 = 2;
const NOTE: i64 = 3;

const RISING: KeyOrder = KeyOrder {
    descending: false,
    nulls_first: false,
};

type Rows = Vec<Option<i64>>;

/// How a table is described. The files are the same.
#[derive(Clone, Copy)]
struct Shape {
    key_type: &'static str,
    /// Manifest bounds of the key.
    bounds: bool,
    format: u8,
    /// The IDs of the schemas, the current one last.
    schemas: &'static [i64],
}

const PLAIN: Shape = Shape {
    key_type: "long",
    bounds: true,
    format: 2,
    schemas: &[0],
};

struct Table {
    dir: tempfile::TempDir,
    stream: VisibleBatchStream,
}

impl Table {
    /// Four files of the given keys. Rows are numbered through the table.
    fn new(files: &[Rows; 4], shape: Shape) -> Self {
        Self::reading(&[KEY, ROW], files, shape)
    }

    fn reading(fields: &[i64], files: &[Rows; 4], shape: Shape) -> Self {
        Self::holding(fields, files, &numbered(files), &[], shape)
    }

    /// As [`Self::reading`], with these values as `row`. `places` are rows that
    /// position deletes name: the file, and the position in it.
    fn holding(
        fields: &[i64],
        files: &[Rows],
        values: &[Rows],
        places: &[(usize, i64)],
        shape: Shape,
    ) -> Self {
        Self::hinted(fields, files, values, places, shape, &[])
    }

    /// As [`Self::holding`], with the hints of a host.
    fn hinted(
        fields: &[i64],
        files: &[Rows],
        values: &[Rows],
        places: &[(usize, i64)],
        shape: Shape,
        hints: &[IntegerPredicate],
    ) -> Self {
        let (dir, digest) = publish_holding(files, values, shape, &[], places);
        let root =
            ScopedReadRoot::local(ROOT.into(), std::fs::File::open(dir.path()).unwrap()).unwrap();
        let token = ReadCancellation::default();
        let stream = BoundReadObservation::observe_local(
            root,
            &format!("{ROOT}/metadata.json"),
            TABLE,
            &digest,
            &token,
        )
        .unwrap()
        .plan_for_host(PIN, &token)
        .unwrap()
        .prepare_visible(
            (fields, None),
            1,
            1 << 20,
            &token,
            ReadPreferences::default(),
            (!hints.is_empty()).then_some(Coverage::Filter(hints)),
        )
        .unwrap()
        .open_all(token)
        .unwrap();
        Self { dir, stream }
    }

    /// Opening one of these files is an error from now on.
    fn without(self, files: &[usize]) -> Self {
        for n in files {
            std::fs::remove_file(self.dir.path().join(format!("{n}.parquet"))).unwrap();
        }
        self
    }

    fn next(&mut self) -> Option<Vec<(Option<i64>, i64)>> {
        let batch = self.stream.next_batch().unwrap()?;
        let batch = batch.record_batch();
        let keys: Rows = match batch.column(0).as_primitive_opt::<Int64Type>() {
            Some(keys) => keys.iter().collect(),
            None => (batch.column(0).as_primitive::<Date32Type>().iter())
                .map(|day| day.map(i64::from))
                .collect(),
        };
        let rows = batch.column(1).as_primitive::<Int64Type>().iter();
        Some(keys.into_iter().zip(rows.map(Option::unwrap)).collect())
    }

    /// The numbers of the rows that are left.
    fn rest(&mut self) -> Vec<i64> {
        std::iter::from_fn(|| self.next())
            .flatten()
            .map(|(_, row)| row)
            .collect()
    }
}

/// Writes the table: files of the given keys, without the rows of the
/// numbers in `deleted`. Returns its directory and the digest of its metadata.
fn publish(files: &[Rows], shape: Shape, deleted: &[i64]) -> (tempfile::TempDir, String) {
    publish_holding(files, &numbered(files), shape, deleted, &[])
}

/// The rows of a table, numbered through its files.
fn numbered(files: &[Rows]) -> Vec<Rows> {
    let mut numbers = 0..;
    let number = |keys: &Rows| numbers.by_ref().take(keys.len()).map(Some).collect();
    files.iter().map(number).collect()
}

/// As [`publish`], with these values as `row`, and with rows that position
/// deletes name.
fn publish_holding(
    files: &[Rows],
    values: &[Rows],
    shape: Shape,
    deleted: &[i64],
    places: &[(usize, i64)],
) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        std::fs::write(dir.path().join(name), bytes).unwrap();
        i64::try_from(bytes.len()).unwrap()
    };
    let mut row = 0;
    let entries: Vec<_> = (0..)
        .zip(files.iter().zip(values))
        .map(|(n, (keys, values))| {
            let bytes = parquet(keys, values, shape.key_type);
            row += count(keys.len());
            let size = write(&format!("{n}.parquet"), &bytes);
            entry(n, keys, size, shape)
        })
        .collect();
    let manifest = build_manifest_bytes_entries(&entries).unwrap();
    let data = ManifestListEntry {
        manifest_path: format!("{ROOT}/data.avro"),
        manifest_length: write("data.avro", &manifest),
        partition_spec_id: 0,
        content: Some(0),
        added_snapshot_id: PIN,
        added_files_count: Some(count(files.len())),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(row),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        sequence_number: Some(1),
        min_sequence_number: Some(1),
    };
    let mut manifests = vec![data];
    if !deleted.is_empty() {
        // An equality delete by row number, newer than the data.
        let rows = || deleted.iter().copied();
        let bytes = parquet_of(vec![(
            "row",
            ROW,
            Arc::new(Int64Array::from_iter_values(rows())),
        )]);
        let size = write("gone.parquet", &bytes);
        let mut gone = entry(0, &rows().map(Some).collect(), size, shape);
        gone.sequence_number = Some(2);
        gone.file_sequence_number = Some(2);
        gone.data_file.content = DataContent::EqualityDeletes;
        gone.data_file.file_path = format!("{ROOT}/gone.parquet");
        gone.data_file.equality_ids = Some(vec![i32::try_from(ROW).unwrap()]);
        for bounds in [
            &mut gone.data_file.lower_bounds,
            &mut gone.data_file.upper_bounds,
        ] {
            bounds.clear();
        }
        gone.data_file.value_counts.clear();
        gone.data_file.null_value_counts.clear();
        let bytes = build_manifest_bytes_entries(&[gone]).unwrap();
        manifests.push(ManifestListEntry {
            manifest_path: format!("{ROOT}/deletes.avro"),
            manifest_length: write("deletes.avro", &bytes),
            content: Some(1),
            added_files_count: Some(1),
            added_rows_count: Some(count(deleted.len())),
            sequence_number: Some(2),
            min_sequence_number: Some(2),
            ..manifests[0].clone()
        });
    }
    if !places.is_empty() {
        let size = write("places.parquet", &position_deletes(places));
        let mut gone = entry(0, &vec![None; places.len()], size, shape);
        gone.data_file.content = DataContent::PositionDeletes;
        gone.data_file.file_path = format!("{ROOT}/places.parquet");
        let bytes = build_manifest_bytes_entries(&[gone]).unwrap();
        manifests.push(ManifestListEntry {
            manifest_path: format!("{ROOT}/places.avro"),
            manifest_length: write("places.avro", &bytes),
            content: Some(1),
            added_files_count: Some(1),
            added_rows_count: Some(count(places.len())),
            ..manifests[0].clone()
        });
    }
    let list = build_manifest_list_bytes(&manifests).unwrap();
    write("list.avro", &list);

    let metadata = table_metadata(shape);
    write("metadata.json", &metadata);
    (dir, hex_digest(sha256(&metadata)))
}

fn table_metadata(shape: Shape) -> Vec<u8> {
    let described = json!([
        {"id": KEY, "name": "k", "required": false, "type": shape.key_type},
        {"id": ROW, "name": "row", "required": false, "type": "long"},
        {"id": NOTE, "name": "note", "required": false, "type": "string"},
    ]);
    let schemas: Vec<Value> = (shape.schemas.iter())
        .map(|id| json!({"type": "struct", "schema-id": id, "fields": described}))
        .collect();
    let current = shape.schemas.last().unwrap();
    serde_json::to_vec(&json!({
        "format-version": shape.format, "table-uuid": TABLE, "location": ROOT, "schemas": schemas,
        "current-schema-id": current, "current-snapshot-id": PIN,
        "snapshots": [{"snapshot-id": PIN, "schema-id": current, "timestamp-ms": 1,
            "manifest-list": format!("{ROOT}/list.avro")}]
    }))
    .unwrap()
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap()
}

fn day(key: i64) -> i32 {
    i32::try_from(key).unwrap()
}

fn parquet(keys: &Rows, values: &Rows, key_type: &str) -> Vec<u8> {
    let key: ArrayRef = if key_type == "date" {
        Arc::new(Date32Array::from_iter(keys.iter().map(|key| key.map(day))))
    } else {
        Arc::new(Int64Array::from(keys.clone()))
    };
    let rows = Int64Array::from(values.clone());
    let notes = StringArray::from(vec!["x"; keys.len()]);
    parquet_of(vec![
        ("k", KEY, key),
        ("row", ROW, Arc::new(rows)),
        ("note", NOTE, Arc::new(notes)),
    ])
}

/// The reserved field IDs of a position delete file.
fn position_deletes(rows: &[(usize, i64)]) -> Vec<u8> {
    let mut rows = rows.to_vec();
    rows.sort_unstable();
    let paths = rows.iter().map(|(n, _)| format!("{ROOT}/{n}.parquet"));
    let places = rows.iter().map(|&(_, place)| place);
    parquet_of(vec![
        (
            "file_path",
            2_147_483_546,
            Arc::new(StringArray::from_iter_values(paths)),
        ),
        (
            "pos",
            2_147_483_545,
            Arc::new(Int64Array::from_iter_values(places)),
        ),
    ])
}

fn parquet_of(columns: Vec<(&str, i64, ArrayRef)>) -> Vec<u8> {
    let fields: Vec<_> = (columns.iter())
        .map(|(name, id, array)| {
            Field::new(*name, array.data_type().clone(), true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                id.to_string(),
            )]))
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays = columns.into_iter().map(|(_, _, array)| array).collect();
    let batch = arrow::record_batch::RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn entry(n: usize, keys: &Rows, size: i64, shape: Shape) -> ManifestEntry {
    let known = || keys.iter().flatten().copied();
    let bound = |key: Option<i64>| {
        let bytes = |key: i64| match shape.key_type {
            "date" => day(key).to_le_bytes().to_vec(),
            _ => key.to_le_bytes().to_vec(),
        };
        (key.filter(|_| shape.bounds).into_iter())
            .map(|key| (KEY, bytes(key)))
            .collect()
    };
    ManifestEntry {
        status: ManifestEntryStatus::Added,
        snapshot_id: PIN,
        sequence_number: Some(1),
        file_sequence_number: Some(1),
        data_file: DataFile {
            content: DataContent::Data,
            file_path: format!("{ROOT}/{n}.parquet"),
            file_format: "PARQUET".into(),
            partition: None,
            record_count: count(keys.len()),
            file_size_in_bytes: size,
            column_sizes: BTreeMap::new(),
            value_counts: BTreeMap::from([(KEY, count(keys.len()))]),
            null_value_counts: BTreeMap::from([(KEY, count(keys.len() - known().count()))]),
            nan_value_counts: BTreeMap::new(),
            lower_bounds: bound(known().min()),
            upper_bounds: bound(known().max()),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// Three rising keys a file, ten apart.
fn stairs() -> [Rows; 4] {
    std::array::from_fn(|n| (0..3).map(|key| Some(count(n) * 10 + key)).collect())
}

/// Best first. The row number breaks ties.
fn sort(rows: &mut [(Option<i64>, i64)], order: KeyOrder) {
    rows.sort_by_key(|&(key, row)| {
        let rank = key.map(|key| if order.descending { !key } else { key });
        (rank.is_none() != order.nulls_first, rank, row)
    });
}

/// The files that a read of the `bound` best rows needs, from the rows alone.
/// Files whose best key is better come first.
fn needed(
    files: &[Rows; 4],
    bounds: bool,
    bound: usize,
    order: KeyOrder,
    keeps: impl Fn(i64) -> bool,
) -> Vec<usize> {
    let rank = |key: i64| if order.descending { !key } else { key };
    let mut visits: Vec<_> = (0..files.len()).collect();
    visits.sort_by_key(|&n| {
        let ranks = || files[n].iter().flatten().map(|&key| rank(key));
        let ends = bounds.then(|| ranks().min().zip(ranks().max())).flatten();
        let null = files[n].contains(&None);
        (!(null && order.nulls_first), ends.is_none(), ends)
    });
    let (mut kept, mut read) = (Vec::new(), Vec::new());
    for n in visits {
        let keys = &files[n];
        let first = count(files[..n].iter().map(Vec::len).sum());
        let rows: Vec<_> = keys.iter().copied().zip(first..).collect();
        sort(&mut kept, order);
        let worst = kept.get(bound - 1).map(|&(key, _)| key);
        let reaches = match worst {
            // NULL last makes no cutoff.
            None => true,
            Some(None) if !order.nulls_first => true,
            // The NULLs of a file are counted, whether its keys have bounds or not.
            Some(Some(_)) if !bounds => true,
            // A tie counts: the row number of the key is the smaller one.
            Some(worst) => keys.iter().any(|&key| {
                let mut pair = [(worst, 1), (key, 0)];
                sort(&mut pair, order);
                pair[0].1 == 0
            }),
        };
        if reaches {
            read.push(n);
            kept.extend(rows.into_iter().filter(|&(_, row)| keeps(row)));
        }
    }
    read
}

#[test]
fn a_host_gets_the_best_rows_and_skips_the_files_beyond_them() {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut random = |below: i64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        i64::try_from(state % u64::try_from(below).unwrap()).unwrap()
    };
    // The host's own condition. A row it drops is never offered.
    let keeps = |row: i64| row % 5 != 0;
    let (mut left_out, mut moved, mut rows_left_out) = (0, 0, 0);
    for round in 0..24 {
        let files: [Rows; 4] = std::array::from_fn(|_| {
            let low = random(30);
            (0..6)
                .map(|_| (random(7) > 0).then(|| low + random(8)))
                .collect()
        });
        let shape = Shape {
            key_type: if round % 2 == 0 { "long" } else { "date" },
            bounds: round % 6 != 5,
            ..PLAIN
        };
        for (descending, nulls_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let order = KeyOrder {
                descending,
                nulls_first,
            };
            let bound = usize::try_from(1 + random(9)).unwrap();
            let case = format!("{order:?} {bound} {files:?}");
            let read = needed(&files, shape.bounds, bound, order, keeps);
            moved += usize::from(!read.is_sorted());
            let beyond: Vec<_> = (0..4).filter(|n| !read.contains(n)).collect();
            let mut table = Table::new(&files, shape).without(&beyond);
            assert!(table.stream.start_top(KEY, bound, order));
            let (mut kept, mut arrived) = (Vec::new(), 0);
            while let Some(mut rows) = table.next() {
                // Not even a file that is read brings a row beyond the cutoff.
                sort(&mut kept, order);
                let worst = kept.get(bound - 1).map(|&(key, _)| key);
                let cut = worst.filter(|key| key.is_some() || nulls_first);
                for &(key, _) in rows.iter().filter(|_| cut.is_some()) {
                    let mut pair = [(key, 0), (cut.unwrap(), 1)];
                    sort(&mut pair, order);
                    assert_eq!(pair[0].1, 0, "{key:?} {cut:?} {case}");
                }
                arrived += rows.len();
                rows.retain(|&(_, row)| keeps(row));
                let keys: Vec<_> = rows.iter().filter_map(|&(key, _)| key).collect();
                assert!(table.stream.offer_top(&keys, rows.len() - keys.len()));
                kept.extend(rows);
            }
            let mut all: Vec<_> = files.iter().flatten().copied().zip(0..).collect();
            all.retain(|&(_, row)| keeps(row));
            for rows in [&mut all, &mut kept] {
                sort(rows, order);
                rows.truncate(bound);
            }
            assert_eq!(kept, all, "{case}");
            assert_eq!(
                table.stream.files_skipped_late(),
                beyond.len() as u64,
                "{case}"
            );
            left_out += beyond.len();
            // Every row of the files read came or was counted. Without bounds
            // of the files, whole row groups are left out too.
            let skipped = table.stream.rows_skipped_late();
            let seen = arrived as u64 + skipped;
            let all = 6 * read.len() as u64;
            assert!(seen == all || (!shape.bounds && seen < all), "{case}");
            rows_left_out += skipped;
        }
    }
    assert!(left_out > 40 && moved > 20, "{left_out} {moved}");
    assert!(rows_left_out > 100, "{rows_left_out}");
}

#[test]
fn a_range_and_the_keys_of_a_build_apply_from_the_next_file_on() {
    // The third file lies in the range, and between the keys.
    let mut table = Table::new(&stairs(), PLAIN).without(&[2]);
    assert_eq!(table.next().unwrap().len(), 3);
    assert!(table.stream.narrow_to_range(KEY, 11, 32));
    assert!(table.stream.narrow_to_keys(KEY, &[5, 12, 31]));
    // A refused call takes nothing back.
    assert!(!table.stream.narrow_to_range(KEY, 2, 1));
    assert!(!table.stream.narrow_to_range(NOTE, 2, 3));
    assert_eq!(table.rest(), [3, 4, 5, 9, 10, 11]);
    assert_eq!(table.stream.files_skipped_late(), 1);
    // An ended stream takes nothing, and keeps its count.
    assert!(!table.stream.narrow_to_range(KEY, 0, 1));
    assert!(!table.stream.offer_top(&[1], 0));
    assert_eq!(table.stream.files_skipped_late(), 1);
}

#[test]
fn a_date_takes_a_range_of_days_and_no_keys() {
    let shape = Shape {
        key_type: "date",
        ..PLAIN
    };
    let mut table = Table::new(&stairs(), shape).without(&[0, 1, 3]);
    assert!(!table.stream.narrow_to_keys(KEY, &[20]));
    assert!(!table.stream.narrow_to_range(KEY, 20, i64::MAX));
    assert!(table.stream.narrow_to_range(KEY, 18, 21));
    assert_eq!(table.rest(), [6, 7, 8]);
    assert_eq!(table.stream.files_skipped_late(), 3);
}

/// One schema that is not the first does not show whether a file without field
/// IDs means the same column. Each file is opened, and proves it.
#[test]
fn a_file_is_opened_when_only_it_can_prove_the_column() {
    for (format, schemas, bounds, skipped) in [
        (2, &[0][..], true, 3),
        (2, &[0, 1], true, 3),
        (2, &[1], true, 0),
        // The third version always goes by field ID.
        (3, &[1], true, 3),
        (2, &[0], false, 0),
    ] {
        let shape = Shape {
            bounds,
            format,
            schemas,
            ..PLAIN
        };
        let gone: &[_] = if skipped == 3 { &[0, 1, 2] } else { &[] };
        let mut table = Table::new(&stairs(), shape).without(gone);
        assert!(table.stream.narrow_to_range(KEY, 30, 31));
        assert_eq!(table.rest(), [9, 10, 11]);
        assert_eq!(table.stream.files_skipped_late(), skipped, "{schemas:?}");
        let groups = table.stream.row_group_stats();
        assert_eq!(groups.pruned, 3 - skipped, "{schemas:?}");
    }
}

#[test]
fn a_cutoff_and_the_ranges_before_it_leave_out_files_together() {
    // The range leaves out the first file, and the cutoff the last two.
    let mut table = Table::new(&stairs(), PLAIN).without(&[0, 2, 3]);
    assert!(table.stream.narrow_to_range(KEY, 11, 32));
    // A refused top does not take the range along.
    assert!(!table.stream.start_top(KEY, TOP_KEYS_MAX + 1, RISING));
    assert!(!table.stream.start_top(NOTE, 2, RISING));
    assert!(table.stream.start_top(KEY, 2, RISING));
    // Nor the top that was accepted.
    for (field, bound) in [(KEY, 0), (NOTE, 1), (999, 1)] {
        assert!(!table.stream.start_top(field, bound, RISING));
    }
    assert_eq!(table.next().unwrap().len(), 3);
    assert!(table.stream.offer_top(&[11, 12], 0));
    // Too late: the offered rows were counted without it.
    assert!(!table.stream.narrow_to_range(KEY, 30, 32));
    assert!(!table.stream.narrow_to_keys(KEY, &[31]));
    assert_eq!(table.rest(), [] as [i64; 0]);
    assert_eq!(table.stream.files_skipped_late(), 3);
}

#[test]
fn streams_of_one_sort_share_the_tightest_cutoff() {
    let [mut one, mut other, mut alone] = [(); 3].map(|()| Table::new(&stairs(), PLAIN));
    for table in [&mut one, &mut other] {
        assert!(table.stream.start_top(KEY, 2, RISING));
        assert_eq!(table.stream.share_cutoff(NO_CUTOFF), NO_CUTOFF);
    }
    assert_eq!(one.next().unwrap().len(), 3);
    assert!(one.stream.offer_top(&[11, 12], 0));
    let word = one.stream.share_cutoff(NO_CUTOFF);
    // The other one has no row yet, and already leaves out the files beyond 12.
    assert_eq!(other.stream.share_cutoff(word), word);
    assert_eq!(other.next().unwrap().len(), 3);
    assert!(other.stream.offer_top(&[2, 3], 0));
    let tighter = other.stream.share_cutoff(word);
    assert!(tighter < word);
    assert_eq!(one.stream.share_cutoff(tighter), tighter);
    for table in [&mut one, &mut other] {
        assert_eq!(table.rest(), [] as [i64; 0]);
        assert_eq!(table.stream.files_skipped_late(), 3);
    }
    // No top, or an ended stream: the word of the others is not its to change.
    assert_eq!(alone.stream.share_cutoff(word), word);
    assert_eq!(alone.rest().len(), 12);
    assert_eq!(one.stream.share_cutoff(word), word);
}

#[test]
fn a_condition_that_cannot_apply_is_refused_and_every_row_comes() {
    let mut table = Table::new(&stairs(), PLAIN);
    let stream = &mut table.stream;
    assert!(!stream.offer_top(&[1], 0));
    assert!(!stream.narrow_to_range(KEY, 2, 1));
    assert!(!stream.narrow_to_keys(KEY, &[]));
    // A text field, and one that the table does not have.
    for field in [NOTE, 999] {
        assert!(!stream.narrow_to_range(field, 0, 1));
        assert!(!stream.narrow_to_keys(field, &[1]));
        assert!(!stream.start_top(field, 1, RISING));
    }
    assert!(!stream.start_top(KEY, 0, RISING));
    assert!(!stream.start_top(KEY, TOP_KEYS_MAX + 1, RISING));
    assert_eq!(table.next().unwrap().len(), 3);
    // The open file was read without a cutoff's order.
    assert!(!table.stream.start_top(KEY, 1, RISING));
    assert_eq!(table.rest().len(), 9);
    assert_eq!(table.stream.files_skipped_late(), 0);
}

/// Batches of one file: the cutoff of the first one cuts the second.
#[test]
fn a_cutoff_cuts_the_file_that_it_was_found_in() {
    let keys: Rows = (0..20_000).map(Some).collect();
    let mut table = Table::new(&[keys, vec![], vec![], vec![]], PLAIN);
    assert!(table.stream.start_top(KEY, 2, RISING));
    let first = table.next().unwrap();
    assert!(first.len() < 20_000, "one batch proves nothing");
    // The worse of the two lies behind this batch: some of the next is left.
    let (last, _) = first[first.len() - 1];
    assert!(table.stream.offer_top(&[0, last.unwrap() + 2], 0));
    let next = count(first.len());
    assert_eq!(table.rest(), [next, next + 1]);
    assert_eq!(
        table.stream.rows_skipped_late(),
        20_000 - first.len() as u64 - 2
    );
}

#[test]
fn a_key_that_is_not_read_leaves_out_files_and_no_rows() {
    let files = [
        vec![Some(1), Some(9)],
        vec![Some(2), Some(9)],
        vec![Some(7)],
        vec![Some(8)],
    ];
    let mut table = Table::reading(&[ROW], &files, PLAIN).without(&[2, 3]);
    assert!(table.stream.start_top(KEY, 2, RISING));
    assert_eq!(
        table
            .stream
            .next_batch()
            .unwrap()
            .unwrap()
            .record_batch()
            .num_rows(),
        2
    );
    assert!(table.stream.offer_top(&[1, 2], 0));
    assert_eq!(
        table
            .stream
            .next_batch()
            .unwrap()
            .unwrap()
            .record_batch()
            .num_rows(),
        2
    );
    assert!(table.stream.next_batch().unwrap().is_none());
    assert_eq!(
        (
            table.stream.files_skipped_late(),
            table.stream.rows_skipped_late()
        ),
        (2, 0)
    );
}

type Pairs = Vec<(Option<i64>, Option<i64>)>;

/// The keys with two distinct values. NULL keys share a group, and a NULL value
/// does not count.
fn with_two_values(rows: &Pairs) -> Vec<Option<i64>> {
    let mut groups = BTreeMap::<_, std::collections::BTreeSet<_>>::new();
    for &(key, value) in rows {
        groups.entry(key).or_default().extend(value);
    }
    groups.retain(|_, values| values.len() > 1);
    groups.into_keys().collect()
}

impl Table {
    fn pairs(&mut self) -> Pairs {
        let mut rows = Vec::new();
        while let Some(batch) = self.stream.next_batch().unwrap() {
            let batch = batch.record_batch();
            let column = |n: usize| batch.column(n).as_primitive::<Int64Type>();
            let at = |name: &str| batch.schema().index_of(name).unwrap();
            rows.extend(column(at("k")).iter().zip(column(at("row"))));
        }
        rows
    }
}

#[test]
fn a_reduced_stream_finds_the_same_keys_over_files_batches_and_deletes() {
    // Runs of seven keys straddle the batches. Every fourth run ends with
    // another value, and the files overlap in their keys.
    let n = 3_000_i64;
    let keys = [0, 200, 400, 600].map(|low| (0..n).map(|i| Some(low + i / 7)).collect::<Rows>());
    let mut values = [0, 0, 1, 0].map(|base| {
        let other = |i: i64| i / 7 % 4 == 0 && i % 7 == 6;
        let value = |i: i64| Some(base + i64::from(other(i)) * (1 << 40));
        (0..n).map(value).collect::<Rows>()
    });
    // The third file has a NULL in its first batch.
    values[2][5] = None;
    // Deletes take the only second value of some keys, the first row of others
    // and all of one key.
    let mut deleted: Vec<_> = (0..n)
        .filter(|i| i % 7 == 6 && i / 7 % 8 == 0 || i % 7 == 0 && i / 7 % 3 == 0)
        .map(|i| (0, i))
        .collect();
    deleted.extend(
        (2_100..2_107)
            .filter(|i| i % 7 != 0 && i % 7 != 6)
            .map(|i| (0, i)),
    );
    for fields in [[KEY, ROW], [ROW, KEY]] {
        for deleted in [&[][..], &deleted] {
            let open = || Table::holding(&fields, &keys, &values, deleted, PLAIN);
            let mut whole = open();
            let all = whole.pairs();
            assert_eq!(all.len(), 4 * 3_000 - deleted.len());
            assert_eq!(
                whole.stream.membership_reduction(),
                MembershipReduction::default()
            );

            let mut table = open();
            assert!(table.stream.reduce_membership(KEY, ROW));
            // A refused call leaves the accepted one.
            assert!(!table.stream.reduce_membership(KEY, KEY));
            let kept = table.pairs();
            assert_eq!(with_two_values(&kept), with_two_values(&all));
            assert!(with_two_values(&all).len() > 100);
            // The counters outlive the last file, and cover all four.
            let counts = table.stream.membership_reduction();
            assert_eq!(counts.live, all.len() as u64);
            assert_eq!(counts.emitted, kept.len() as u64);
            assert!(counts.emitted < counts.live / 2, "{counts:?}");
            // The batch with the NULL comes whole. So do the three of the first
            // file, once deletes leave gaps in them.
            let (batches, reason) = if deleted.is_empty() {
                ((11, 1), MembershipDecline::NullValue)
            } else {
                ((8, 4), MembershipDecline::Gaps)
            };
            assert_eq!((counts.batches_reduced, counts.batches_declined), batches);
            assert_eq!(counts.first_decline, reason);
            assert!(counts.peak_scratch_bytes > 0);
        }
    }
}

#[test]
fn a_stream_reduces_only_two_integer_fields_and_before_its_first_pull() {
    use MembershipRefusal::{FieldType, Fields, Filter, Started};

    let refused = |table: &mut Table, key, value, reason| {
        assert!(!table.stream.reduce_membership(key, value));
        let outcome = table.stream.membership_outcome().unwrap();
        assert_eq!((outcome.refused, outcome.counts), (Some(reason), None));
    };
    let mut table = Table::new(&stairs(), PLAIN);
    assert_eq!(table.stream.membership_outcome(), None);
    for (key, value, reason) in [
        (KEY, KEY, Fields),
        (KEY, NOTE, Fields),
        (KEY, 99, Fields),
        (99, ROW, Fields),
    ] {
        refused(&mut table, key, value, reason);
    }
    table.next().unwrap();
    refused(&mut table, KEY, ROW, Started);
    assert_eq!(table.rest().len(), 9);
    refused(&mut table, KEY, ROW, Started);
    assert_eq!(
        table.stream.membership_reduction(),
        MembershipReduction::default()
    );

    refused(
        &mut Table::reading(&[KEY, ROW, NOTE], &stairs(), PLAIN),
        KEY,
        ROW,
        Fields,
    );
    refused(
        &mut Table::reading(&[KEY, NOTE], &stairs(), PLAIN),
        KEY,
        NOTE,
        FieldType,
    );
    let days = Shape {
        key_type: "date",
        ..PLAIN
    };
    refused(&mut Table::new(&stairs(), days), KEY, ROW, FieldType);
    let mut table = Table::new(&stairs(), PLAIN);
    assert!(table.stream.narrow_to_range(ROW, 0, 9));
    refused(&mut table, KEY, ROW, Filter);
    // A call that fits takes the place of a refused one, and not the other way.
    let mut table = Table::new(&stairs(), PLAIN);
    refused(&mut table, KEY, KEY, Fields);
    for (key, value) in [(KEY, ROW), (KEY, KEY)] {
        assert_eq!(table.stream.reduce_membership(key, value), key != value);
        let outcome = table.stream.membership_outcome().unwrap();
        assert_eq!(outcome.refused, None);
        assert_eq!(outcome.counts, Some(MembershipReduction::default()));
    }
}

/// Reducing first would choose rows that go afterwards, and lose their key.
#[test]
fn a_reduction_chooses_only_among_rows_that_hints_and_deletes_leave() {
    // Runs of ten rows. Each has one value, then another, then a third.
    let n = 1_000;
    let keys = vec![(0..n).map(|i| Some(i / 10)).collect::<Rows>()];
    let value = |i: i64| Some([0, 0, 0, 0, 0, 0, 1, 2, 2, 2][usize::try_from(i % 10).unwrap()]);
    let values = vec![(0..n).map(value).collect::<Rows>()];
    let hint = IntegerPredicate {
        field_id: KEY,
        test: IntegerCondition::Compare(IntegerComparison::Ge, 20),
    };
    // The first value of the first key that passes, so no gap comes up.
    let deleted: Vec<_> = (200..206).map(|i| (0, i)).collect();
    let mut table = Table::hinted(&[KEY, ROW], &keys, &values, &deleted, PLAIN, &[hint]);
    assert!(table.stream.reduce_membership(KEY, ROW));
    let kept = table.pairs();
    let counts = table.stream.membership_reduction();
    // It saw just the rows that are left, and did leave out some of them.
    assert_eq!((counts.live, counts.batches_reduced), (794, 1));
    assert_eq!(counts.emitted, kept.len() as u64);
    assert!(counts.emitted < 200, "{counts:?}");
    assert_eq!(kept[..2], [(Some(20), Some(1)), (Some(20), Some(2))]);
    let want: Rows = (20..100).map(Some).collect();
    assert_eq!(with_two_values(&kept), want);
}

/// The least keys with two values. The host offers a key once it has seen both
/// of them, in rows that deletes, the cutoff and the reduction left.
#[test]
fn a_top_of_reduced_keys_finds_the_best_ones() {
    const BEST: usize = 5;
    let n = 3_000_i64;
    // The later files have the lower keys, and only every fourth key counts.
    let files = [600, 400, 200, 0].map(|low| (0..n).map(|i| Some(low + i / 7)).collect::<Rows>());
    let value = |i: i64| Some(i64::from(i / 7 % 4 == 0 && i % 7 >= 5));
    let values = [0; 4].map(|_| (0..n).map(value).collect::<Rows>());
    // The least key is deleted, and without a gap between the rows left.
    let deleted: Vec<_> = (0..7).map(|i| (3, i)).collect();
    let mut whole = Table::holding(&[KEY, ROW], &files, &values, &deleted, PLAIN);
    let want = with_two_values(&whole.pairs())[..BEST].to_vec();
    assert_ne!(want[0], Some(0));

    let mut table = Table::holding(&[KEY, ROW], &files, &values, &deleted, PLAIN);
    assert!(table.stream.start_top(KEY, BEST, RISING));
    assert!(table.stream.reduce_membership(KEY, ROW));
    let mut seen = Pairs::new();
    let mut offered = Vec::new();
    while let Some(batch) = table.stream.next_batch().unwrap() {
        let batch = batch.record_batch();
        let column = |n: usize| batch.column(n).as_primitive::<Int64Type>();
        seen.extend(column(0).iter().zip(column(1)));
        let new: Vec<_> = (with_two_values(&seen).into_iter().flatten())
            .filter(|key| !offered.contains(key))
            .collect();
        assert!(table.stream.offer_top(&new, 0));
        offered.extend(new);
    }
    assert_eq!(with_two_values(&seen)[..BEST], want);
    assert!(table.stream.rows_skipped_late() > 0);
    assert!(table.stream.membership_reduction().batches_reduced > 0);
}

/// A key with the values 5, 6 and 7, for a host that wants those above 5. The
/// reduction would keep 5 and 6, and the host would then see one value.
#[test]
fn a_filter_on_the_value_and_a_reduction_exclude_each_other() {
    let keys = vec![(0..600).map(|i| Some(i / 3)).collect::<Rows>(); 2];
    let values = vec![(0..600).map(|i| Some(5 + i % 3)).collect::<Rows>(); 2];
    let open =
        |hints: &[IntegerPredicate]| Table::hinted(&[KEY, ROW], &keys, &values, &[], PLAIN, hints);
    let found = |table: &mut Table| {
        let mut rows = table.pairs();
        rows.retain(|(_, value)| *value > Some(5));
        with_two_values(&rows).len()
    };
    let above = |field_id| IntegerPredicate {
        field_id,
        test: IntegerCondition::Compare(IntegerComparison::Gt, 5),
    };
    // A hint, and one that leaves out nothing because another does not bind.
    for hints in [vec![above(ROW)], vec![above(ROW), above(NOTE)]] {
        let mut table = open(&hints);
        assert!(!table.stream.reduce_membership(KEY, ROW), "{hints:?}");
        assert_eq!(found(&mut table), 200);
    }
    // A late condition before it, also one that the stream cannot use.
    for (lo, hi) in [(6, 9), (9, 6)] {
        let mut table = open(&[]);
        assert_eq!(table.stream.narrow_to_range(ROW, lo, hi), lo < hi);
        assert!(!table.stream.reduce_membership(KEY, ROW));
        assert_eq!(found(&mut table), 200);
    }
    let mut table = open(&[]);
    assert!(table.stream.narrow_to_keys(ROW, &[6, 7]));
    assert!(!table.stream.reduce_membership(KEY, ROW));
    let mut table = open(&[]);
    assert!(table.stream.start_top(ROW, 3, RISING));
    assert!(!table.stream.reduce_membership(KEY, ROW));

    // After it, the condition ends the reduction.
    let mut table = open(&[]);
    assert!(table.stream.reduce_membership(KEY, ROW));
    assert!(table.stream.membership_outcome().unwrap().counts.is_some());
    assert!(table.stream.narrow_to_range(ROW, 6, 9));
    let ended = Some(MembershipOutcome {
        refused: Some(MembershipRefusal::Filter),
        counts: None,
    });
    assert_eq!(table.stream.membership_outcome(), ended);
    assert_eq!(found(&mut table), 200);
    assert_eq!(table.stream.membership_outcome(), ended);
    // Too late for the rows that are gone: an error and no wrong answer.
    let mut table = open(&[]);
    assert!(table.stream.reduce_membership(KEY, ROW));
    assert!(table.stream.next_batch().unwrap().is_some());
    let counts = table.stream.membership_reduction();
    assert!(counts.batches_reduced > 0);
    assert!(!table.stream.narrow_to_range(ROW, 6, 9));
    // What it did so far can still be asked.
    assert_eq!(table.stream.membership_reduction(), counts);
    let outcome = MembershipOutcome {
        refused: None,
        counts: Some(counts),
    };
    assert_eq!(table.stream.membership_outcome(), Some(outcome));
    for _ in 0..2 {
        let refused = table.stream.next_batch().unwrap_err();
        assert!(
            matches!(refused, VisibleReadError::Unsupported(_)),
            "{refused:?}"
        );
    }

    // The same on the key is harmless: all rows of a key pass, or none does.
    let mut table = open(&[above(KEY)]);
    assert!(table.stream.narrow_to_range(KEY, 0, 99));
    assert!(table.stream.reduce_membership(KEY, ROW));
    let mut rows = table.pairs();
    rows.retain(|(key, _)| (Some(6)..=Some(99)).contains(key));
    assert_eq!(with_two_values(&rows).len(), 94);
    assert!(table.stream.membership_reduction().batches_reduced > 0);
}

/// A reduction for one of the two directions drops rows that the other needs.
#[test]
fn two_questions_to_one_stream_get_every_row() {
    // Each key has three values, and each value has every key.
    let keys = vec![(0..600).map(|i| Some(i / 5)).collect::<Rows>()];
    let values = vec![(0..600).map(|i| Some(i % 3)).collect::<Rows>()];
    let open = || Table::holding(&[KEY, ROW], &keys, &values, &[], PLAIN);
    let refused = |table: &Table| table.stream.membership_outcome().unwrap().refused;
    for pair in [(KEY, ROW), (ROW, KEY)] {
        let mut table = open();
        // The same question twice is one.
        assert!(table.stream.reduce_membership(pair.0, pair.1));
        assert!(table.stream.reduce_membership(pair.0, pair.1));
        // The other one ends it, and then neither direction comes back.
        for (key, value) in [(pair.1, pair.0), pair, (pair.1, pair.0)] {
            assert!(!table.stream.reduce_membership(key, value));
            assert_eq!(refused(&table), Some(MembershipRefusal::SecondPair));
        }
        let rows = table.pairs();
        assert_eq!(rows.len(), 600);
        assert_eq!(with_two_values(&rows).len(), 120);
    }

    // After the first pull it is too late to ask, and the report still says
    // that rows are missing.
    let mut table = open();
    assert!(table.stream.reduce_membership(KEY, ROW));
    assert!(table.stream.next_batch().unwrap().is_some());
    assert!(!table.stream.reduce_membership(ROW, KEY));
    let outcome = table.stream.membership_outcome().unwrap();
    assert_eq!(outcome.refused, None);
    assert!(outcome.counts.unwrap().batches_reduced > 0);

    // A filter on the value rules out the first question, and would allow the
    // second. Its rows would still have to answer the first one too.
    let mut table = open();
    assert!(table.stream.narrow_to_range(ROW, 1, 2));
    assert!(!table.stream.reduce_membership(KEY, ROW));
    assert_eq!(refused(&table), Some(MembershipRefusal::Filter));
    assert!(!table.stream.reduce_membership(ROW, KEY));
    let mut rows = table.pairs();
    rows.retain(|(_, value)| *value > Some(0));
    assert_eq!(with_two_values(&rows).len(), 120);
}
