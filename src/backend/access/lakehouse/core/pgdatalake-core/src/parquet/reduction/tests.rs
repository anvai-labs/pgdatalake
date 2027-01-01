use super::super::{CellValue, EqDeleteMatch, RowDeletes, ScanPredicate, StorageIo};
use super::{ParquetRows, PgDatalakeReductionDecline as Decline};
use crate::storage::{parse_location, test_allow_local_stores};
use arrow::array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Row = (Option<i64>, Option<i64>);

/// Groups as PostgreSQL forms them: NULL keys share one, and NULL values do
/// not count.
fn groups(rows: impl IntoIterator<Item = Row>) -> BTreeSet<Option<i64>> {
    let mut seen = BTreeMap::<_, BTreeSet<_>>::new();
    for (key, value) in rows {
        seen.entry(key).or_default().extend(value);
    }
    seen.retain(|_, values| values.len() > 1);
    seen.into_keys().collect()
}

fn file(keys: ArrayRef, values: ArrayRef) -> (tempfile::TempDir, StorageIo) {
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let ids = Arc::new(Int64Array::from_iter_values(
        0..i64::try_from(keys.len()).unwrap(),
    )) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("k", keys), ("v", values), ("id", ids)]).unwrap();
    let out = std::fs::File::create(dir.path().join("f.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(out, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let location = parse_location(&format!("file://{}", dir.path().display())).unwrap();
    (dir, StorageIo::open(&location, None).unwrap())
}

fn open(io: &StorageIo, deletes: RowDeletes, filter: Option<&ScanPredicate>) -> ParquetRows {
    ParquetRows::open_with_deletes(io, "f.parquet", &["v", "k"], deletes, filter).unwrap()
}

fn read(mut rows: ParquetRows) -> (Vec<Row>, super::PgDatalakeReduction) {
    let mut out = Vec::new();
    while let Some(batch) = rows.next_batch().unwrap() {
        for &row in &batch.live_idx {
            let cell = |c: usize| {
                let (col, row) = (&batch.cols[c], row as usize);
                let value = || match col.i32s().get(row) {
                    Some(&narrow) => narrow.into(),
                    None => col.i64s()[row],
                };
                (col.nulls[row] == 0).then(value)
            };
            out.push((cell(1), cell(0)));
        }
    }
    (out, rows.reduction())
}

/// Both arms over the same file. Returns the counters of the reduced one.
fn compare(keys: ArrayRef, values: ArrayRef) -> super::PgDatalakeReduction {
    let (_dir, io) = file(keys, values);
    let (full, none) = read(open(&io, RowDeletes::default(), None));
    assert_eq!(none, super::PgDatalakeReduction::default());
    let mut rows = open(&io, RowDeletes::default(), None);
    assert!(rows.reduce_membership("k", "v"));
    let (kept, counts) = read(rows);
    assert_eq!(groups(full.iter().copied()), groups(kept.iter().copied()));
    assert_eq!(
        (counts.live, counts.emitted),
        (full.len() as u64, kept.len() as u64)
    );
    counts
}

#[test]
fn ordered_duplicates_across_batches_give_the_same_groups() {
    let n = 5_000_i64;
    // Runs of 7 straddle the batches of 1,024 rows. Every third key has two
    // values, some of which differ above bit 31 alone.
    let key = |i: i64| i / 7;
    let value = |i: i64| match (key(i) % 3, i % 7) {
        (0, 6) => 5 + (1_i64 << 32),
        _ => 5,
    };
    let values = || Arc::new(Int64Array::from_iter_values((0..n).map(value))) as ArrayRef;
    let narrow = Int32Array::from_iter_values((0..n).map(|i| i32::try_from(key(i)).unwrap()));
    let wide = Int64Array::from_iter_values((0..n).map(|i| key(i) - (1_i64 << 40)));
    let down = Int64Array::from_iter_values((0..n).map(|i| -key(i)));
    for keys in [Arc::new(narrow) as ArrayRef, Arc::new(wide), Arc::new(down)] {
        let counts = compare(keys, values());
        assert_eq!((counts.batches_reduced, counts.batches_declined), (5, 0));
        assert!(counts.emitted < counts.live / 4, "{counts:?}");
        assert!(counts.peak_scratch_bytes >= 1024 * 4);
    }
}

#[test]
fn a_batch_that_cannot_be_reduced_passes_whole_and_says_why() {
    let n = 1_024_i64;
    let runs = || Int64Array::from_iter_values((0..n).map(|i| i / 8));
    let same = || Arc::new(Int64Array::from_iter_values((0..n).map(|i| i % 2))) as ArrayRef;
    let holes = |step: i64| {
        Arc::new(Int64Array::from_iter(
            (0..n).map(|i| (i % step != 0).then_some(i / 8)),
        )) as ArrayRef
    };
    // Two NULL keys with different values are a group of the aggregate.
    let shuffled = Int64Array::from_iter_values((0..n).map(|i| (i * 7_919) % 1_000_003));
    let late_turn =
        Int64Array::from_iter_values((0..n).map(|i| if i == n - 1 { 0 } else { i / 8 }));
    let few = Int64Array::from_iter_values((0..127).map(|i| i / 8));
    let few_values = Int64Array::from_iter_values(std::iter::repeat_n(1, 127));
    for (keys, values, reason) in [
        (holes(3), same(), Decline::NullKey),
        (Arc::new(runs()) as ArrayRef, holes(5), Decline::NullValue),
        (Arc::new(shuffled), same(), Decline::NoSaving),
        (Arc::new(late_turn), same(), Decline::NoSaving),
        (Arc::new(few), Arc::new(few_values), Decline::FewRows),
    ] {
        let counts = compare(keys, values);
        assert_eq!(counts.first_decline, reason);
        assert_eq!((counts.batches_reduced, counts.batches_declined), (0, 1));
        assert_eq!(counts.live, counts.emitted);
    }
}

#[test]
fn another_column_type_passes_whole() {
    let keys = Arc::new(Int64Array::from_iter_values((0..512).map(|i| i / 8)));
    let values = Arc::new(Float64Array::from_iter_values(std::iter::repeat_n(
        1.0, 512,
    )));
    let (_dir, io) = file(keys, values);
    let mut rows = open(&io, RowDeletes::default(), None);
    assert!(rows.reduce_membership("k", "v"));
    assert_eq!(rows.next_batch().unwrap().unwrap().live_idx.len(), 512);
    assert_eq!(rows.reduction().first_decline, Decline::ColumnType);
}

#[test]
fn a_deleted_or_filtered_row_is_never_a_witness() {
    // Row 3 alone gives key 0 a second value. Deleted, the group must go.
    let keys = || Arc::new(Int64Array::from_iter_values((0..1_024).map(|i| i / 512))) as ArrayRef;
    let values = Arc::new(Int64Array::from_iter_values((0..1_024).map(|i| {
        if i == 3 || i == 700 {
            2
        } else {
            1
        }
    })));
    let (_dir, io) = file(keys(), values);
    let position = || {
        let mut deletes = RowDeletes::default();
        deletes.positions.insert(3);
        deletes
    };
    let equality = || {
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["id".into()],
            values: vec![CellValue::Int64(3)],
            sequence_number: 2,
        });
        deletes
    };
    for deletes in [position(), equality()] {
        let mut rows = open(&io, deletes, None);
        assert!(rows.reduce_membership("k", "v"));
        let (kept, counts) = read(rows);
        assert_eq!(groups(kept), BTreeSet::from([Some(1)]));
        assert_eq!(counts.first_decline, Decline::Gaps);
    }
    // A prefix that is deleted leaves no gap, and the rest reduces.
    let mut deletes = RowDeletes::default();
    for row in 0..4 {
        deletes.positions.insert(row);
    }
    let mut rows = open(&io, deletes, None);
    assert!(rows.reduce_membership("k", "v"));
    let (kept, counts) = read(rows);
    assert_eq!(groups(kept), BTreeSet::from([Some(1)]));
    assert_eq!((counts.batches_reduced, counts.emitted), (1, 3));
    // A condition of the scan drops the second values.
    let filter = ScanPredicate::Lt {
        field: "v".into(),
        value: 2.into(),
    };
    let mut rows = open(&io, RowDeletes::default(), Some(&filter));
    assert!(rows.reduce_membership("k", "v"));
    assert_eq!(groups(read(rows).0), BTreeSet::new());
}

#[test]
fn only_two_projected_columns_before_the_first_batch_qualify() {
    let column = || Arc::new(Int64Array::from_iter_values((0..256).map(|i| i / 8))) as ArrayRef;
    let (_dir, io) = file(column(), column());
    let none = RowDeletes::default;
    for (key, value) in [("k", "k"), ("v", "v"), ("k", "id"), ("K", "v"), ("", "v")] {
        assert!(!open(&io, none(), None).reduce_membership(key, value));
    }
    for projection in [vec!["k"], vec!["k", "k"], vec!["k", "v", "id"]] {
        let mut rows =
            ParquetRows::open_with_deletes(&io, "f.parquet", &projection, none(), None).unwrap();
        assert!(!rows.reduce_membership("k", "v"));
    }
    let mut rows = open(&io, none(), None);
    rows.next_batch().unwrap().unwrap();
    assert!(!rows.reduce_membership("k", "v"));
}

#[test]
fn refused_scratch_keeps_every_visible_row() {
    let keys = Arc::new(Int64Array::from_iter_values((0..1_000).map(|i| i / 8))) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("k", keys.clone()), ("v", keys)]).unwrap();
    let all: Vec<u32> = (0..1_000).collect();
    for (granted, reason) in [(false, Decline::NoMemory), (true, Decline::None)] {
        let (mut live, mut counts) = (all.clone(), super::PgDatalakeReduction::default());
        let scratch = |bytes| granted.then(|| crate::memory::read::ReadBudget::for_test(bytes));
        let got = super::reduce(&batch, 0, 1, &mut live, &mut counts, scratch).unwrap();
        assert_eq!((got, live == all), (reason, !granted));
        assert_eq!(counts.peak_scratch_bytes == 0, !granted);
    }
}
