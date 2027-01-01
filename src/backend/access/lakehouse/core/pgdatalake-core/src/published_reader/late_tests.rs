//! Late conditions of a planned read, driven as a host without PostgreSQL
//! would. The files that a stream must leave out are deleted before the read.
use super::{
    KeyOrder, ReadCancellation, ReadPreferences, VisibleBatchStream, NO_CUTOFF, TOP_KEYS_MAX,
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
        let (dir, digest) = publish(files, shape, &[]);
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
            None,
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

/// Writes the table: four files of the given keys, without the rows of the
/// numbers in `deleted`. Returns its directory and the digest of its metadata.
fn publish(files: &[Rows; 4], shape: Shape, deleted: &[i64]) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        std::fs::write(dir.path().join(name), bytes).unwrap();
        i64::try_from(bytes.len()).unwrap()
    };
    let mut row = 0;
    let entries: Vec<_> = (0..)
        .zip(files)
        .map(|(n, keys)| {
            let bytes = parquet(keys, row, shape.key_type);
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
        added_files_count: Some(4),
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
    let list = build_manifest_list_bytes(&manifests).unwrap();
    write("list.avro", &list);

    let described = json!([
        {"id": KEY, "name": "k", "required": false, "type": shape.key_type},
        {"id": ROW, "name": "row", "required": false, "type": "long"},
        {"id": NOTE, "name": "note", "required": false, "type": "string"},
    ]);
    let schemas: Vec<Value> = (shape.schemas.iter())
        .map(|id| json!({"type": "struct", "schema-id": id, "fields": described}))
        .collect();
    let current = shape.schemas.last().unwrap();
    let metadata = serde_json::to_vec(&json!({
        "format-version": shape.format, "table-uuid": TABLE, "location": ROOT, "schemas": schemas,
        "current-schema-id": current, "current-snapshot-id": PIN,
        "snapshots": [{"snapshot-id": PIN, "schema-id": current, "timestamp-ms": 1,
            "manifest-list": format!("{ROOT}/list.avro")}]
    }))
    .unwrap();
    write("metadata.json", &metadata);
    (dir, hex_digest(sha256(&metadata)))
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap()
}

fn day(key: i64) -> i32 {
    i32::try_from(key).unwrap()
}

fn parquet(keys: &Rows, first: i64, key_type: &str) -> Vec<u8> {
    let key: ArrayRef = if key_type == "date" {
        Arc::new(Date32Array::from_iter(keys.iter().map(|key| key.map(day))))
    } else {
        Arc::new(Int64Array::from(keys.clone()))
    };
    let rows = Int64Array::from_iter_values(first..first + count(keys.len()));
    let notes = StringArray::from(vec!["x"; keys.len()]);
    parquet_of(vec![
        ("k", KEY, key),
        ("row", ROW, Arc::new(rows)),
        ("note", NOTE, Arc::new(notes)),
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
