//! Compare the same physical files before and after Iceberg v2 deletes.
//! The fixture supplies applicable deletes, as the table planner would.
use super::{adaptive::reduce_simd, reduce};
use crate::memory::read::ReadBudget;
use crate::parquet::{
    CellValue, DecodeBatchRows, DirectFilePin, DirectParquet, EqDeleteMatch, ParquetRows,
    RowDeletes,
};
use crate::storage::{parse_location, test_allow_local_stores, ReadCancellation, StorageIo};
use arrow::array::{Array, ArrayRef, AsArray, Int32Array, Int64Array};
use arrow::datatypes::{Int32Type, Int64Type};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Row = (Option<i32>, Option<i64>, i64);

fn encode(rows: &[Row]) -> Vec<u8> {
    let batch = RecordBatch::try_from_iter([
        (
            "zone",
            Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "ticket",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))) as ArrayRef,
        ),
        (
            "route",
            Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1))) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn open_direct(bytes: Vec<u8>, projection: &[&str]) -> DirectParquet {
    let pin = DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    DirectParquet::open(
        bytes,
        pin,
        projection,
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    )
    .unwrap()
}

#[derive(Default)]
struct Groups {
    distinct: BTreeMap<i32, BTreeSet<i64>>,
    batches: usize,
    input: usize,
    selected: usize,
}

impl Groups {
    fn observe(&mut self, batch: &RecordBatch) {
        assert_eq!(batch.num_columns(), 2);
        let keys = batch.column(1).as_primitive::<Int32Type>();
        let values = batch.column(0).as_primitive::<Int64Type>();
        let budget = ReadBudget::for_test(1 << 20);
        let selection = reduce(batch, 1, 0, None, &budget, &ReadCancellation::default()).unwrap();
        self.batches += 1;
        self.input += batch.num_rows();
        let mut include = |i: usize| {
            self.selected += 1;
            if keys.is_valid(i) && values.is_valid(i) {
                self.distinct
                    .entry(keys.value(i))
                    .or_default()
                    .insert(values.value(i));
            }
        };
        if let Some(selection) = selection {
            for &i in selection.indices() {
                include(i as usize);
            }
        } else {
            (0..batch.num_rows()).for_each(include);
        }
        assert_eq!(budget.free(), 1 << 20);
    }

    fn qualifying(&self) -> Vec<i32> {
        self.distinct
            .iter()
            .filter_map(|(&k, v)| (v.len() > 1).then_some(k))
            .collect()
    }
}

#[test]
fn combine_across_files_and_batches_only_after_visibility() {
    let wide = 7 + (1_i64 << 32);
    let mut first: Vec<Row> = (0..1024).map(|i| (Some(i % 4 + 1), Some(7), 0)).collect();
    first.extend([
        (Some(1), Some(wide), 0),  // qualifies across batches
        (Some(2), Some(wide), 41), // hidden equality-delete column
        (Some(3), Some(wide), 0),  // position delete in the second batch
        (Some(4), None, 0),
        (Some(5), Some(7), 0), // qualifies only across files
        (None, Some(7), 0),
        (None, Some(wide), 0),
    ]);
    let second = vec![(Some(5), Some(wide), 0); 16];
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let location = parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    let mut raw = Groups::default();
    let mut visible = Groups::default();
    let projection = ["route", "zone"];
    for (file, rows) in [("east.parquet", first), ("west.parquet", second)] {
        let bytes = encode(&rows);
        std::fs::write(dir.path().join(file), &bytes).unwrap();
        let direct = open_direct(bytes, &projection);
        let schema = direct.schema().clone();
        for batch in direct {
            raw.observe(&batch.unwrap());
        }
        let mut deletes = RowDeletes::default();
        if file == "east.parquet" {
            deletes.positions.insert(1026);
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["ticket".into()],
                values: vec![CellValue::Int64(41)],
                sequence_number: 2,
            });
        }
        let mut table =
            ParquetRows::open_with_deletes(&io, file, &projection, deletes, None).unwrap();
        while let Some(batch) = table.next_visible_batch(&schema).unwrap() {
            visible.observe(&batch);
        }
    }
    assert_eq!((raw.input, visible.input), (1047, 1045));
    assert_eq!((raw.batches, visible.batches), (3, 3));
    assert!(raw.selected < raw.input && visible.selected < visible.input);
    assert_eq!(raw.qualifying(), [1, 2, 3, 5]);
    assert_eq!(visible.qualifying(), [1, 5]);
}

#[test]
fn ordered_witnesses_follow_compacted_positions_after_deletes() {
    let mut rows = (0..512)
        .map(|i| (Some(i / 128 * 10_000), Some(7), 0))
        .collect::<Vec<Row>>();
    for i in [111, 128, 270] {
        rows[i].1 = Some(7 + (1_i64 << 32));
    }
    rows[128].2 = 41;
    let bytes = encode(&rows);
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let location = parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    std::fs::write(dir.path().join("ordered.parquet"), &bytes).unwrap();
    let projection = ["route", "zone"];
    let mut direct = open_direct(bytes, &projection);
    let schema = direct.schema().clone();
    // Positions alone fit. Neither a hash table nor a direct index fits.
    let check = |batch: &RecordBatch, expected: &[u32]| {
        let budget = ReadBudget::for_test(4 * 512);
        let selected = reduce_simd(batch, 1, 0, None, &budget, &ReadCancellation::default())
            .unwrap()
            .unwrap();
        assert_eq!(selected.indices(), expected);
        drop(selected);
        assert_eq!(budget.free(), 4 * 512);
    };
    check(
        &direct.next().unwrap().unwrap(),
        &[0, 111, 128, 129, 256, 270, 384],
    );
    assert!(direct.next().is_none());

    let mut deletes = RowDeletes::default();
    deletes.positions.insert(111);
    deletes.equality.push(EqDeleteMatch {
        columns: vec!["ticket".into()],
        values: vec![CellValue::Int64(41)],
        sequence_number: 2,
    });
    let mut table =
        ParquetRows::open_with_deletes(&io, "ordered.parquet", &projection, deletes, None).unwrap();
    check(
        &table.next_visible_batch(&schema).unwrap().unwrap(),
        &[0, 127, 254, 268, 382],
    );
    assert!(table.next_visible_batch(&schema).unwrap().is_none());
}
