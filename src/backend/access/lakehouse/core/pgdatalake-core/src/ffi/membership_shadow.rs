//! Observe the same Arrow positions backing the PostgreSQL batch. Only the
//! existence test can use witnesses. The outer side keeps every visible row.
use super::{
    batch_for_c, panic_message, PgDatalakeReadStatus, PgDatalakeRowBatch, RowsFailure, RowsHandle,
};
use crate::memory::read::ReadBudget;
use crate::parquet::{CellValue, EqDeleteMatch, ParquetRows, RowDeletes};
use crate::shadow::membership::{
    adaptive::{reduce, reduce_simd},
    Selection,
};
use crate::storage::{parse_location, test_allow_local_stores, ReadCancellation, StorageIo};
use arrow::array::{ArrayRef, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use std::collections::BTreeSet;
use std::ffi::CString;
use std::sync::Arc;

fn write(dir: &std::path::Path, input: &[(i32, i64, i64)]) {
    let batch = RecordBatch::try_from_iter([
        (
            "device",
            Arc::new(Int32Array::from_iter_values(input.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "ticket",
            Arc::new(Int64Array::from_iter_values(input.iter().map(|r| r.1))) as ArrayRef,
        ),
        (
            "source",
            Arc::new(Int64Array::from_iter_values(input.iter().map(|r| r.2))) as ArrayRef,
        ),
    ])
    .unwrap();
    let file = std::fs::File::create(dir.join("events.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn open(dir: &std::path::Path) -> RowsHandle {
    test_allow_local_stores();
    let location = parse_location(&format!("file://{}", dir.display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    let mut deletes = RowDeletes::default();
    deletes.positions.insert(1025);
    deletes.equality.push(EqDeleteMatch {
        columns: vec!["ticket".into()],
        values: vec![CellValue::Int64(41)],
        sequence_number: 2,
    });
    let rows =
        ParquetRows::open_with_deletes(&io, "events.parquet", &["source", "device"], deletes, None)
            .unwrap();
    RowsHandle {
        rows,
        completed_visible_file: None,
        rows_given: None,
        current_row: Vec::new(),
        current_null: Vec::new(),
        last_err: None,
        last_status: PgDatalakeReadStatus::ReadOk,
        current_batch: None,
        batch_cols: Vec::new(),
        fallback_cell: CString::default(),
    }
}

type Row = (u64, i64, i64);

fn c_rows(handle: &RowsHandle, raw: &PgDatalakeRowBatch, indices: &[u32]) -> Vec<Row> {
    let view = handle.current_batch.as_ref().unwrap();
    // Read through the owners of the C pointers while this batch is live.
    assert_eq!(raw.n_cols, 2);
    assert_eq!(raw.cols, handle.batch_cols.as_ptr());
    assert_eq!(raw.live_count, u64::try_from(view.live_idx.len()).unwrap());
    assert_eq!(raw.live_idx, view.live_idx.as_ptr());
    // The source is an int64 and the device an int32.
    let values = [
        view.cols[0].i64s().as_ptr().cast(),
        view.cols[1].i32s().as_ptr().cast(),
    ];
    for ((column, buffer), values) in handle.batch_cols.iter().zip(&view.cols).zip(values) {
        assert_eq!(column.values, values);
        assert_eq!(column.nulls, buffer.nulls.as_ptr());
    }
    let row = |&index: &u32| {
        let i = index as usize;
        assert_eq!((view.cols[0].nulls[i], view.cols[1].nulls[i]), (0, 0));
        (
            raw.start_abs + u64::from(index),
            i64::from(view.cols[1].i32s()[i]),
            view.cols[0].i64s()[i],
        )
    };
    indices.iter().map(row).collect()
}

fn expected_visible(input: &[(i32, i64, i64)]) -> Vec<Row> {
    input
        .iter()
        .enumerate()
        .filter(|(i, r)| *i != 1025 && r.1 != 41)
        .map(|(i, &(k, _, v))| (u64::try_from(i).unwrap(), i64::from(k), v))
        .collect()
}

fn qualifying(rows: &[Row]) -> BTreeSet<i64> {
    rows.iter()
        .filter_map(|&(_, k, v)| {
            rows.iter()
                .any(|&(_, other, w)| k == other && v != w)
                .then_some(k)
        })
        .collect()
}

#[test]
fn witnesses_preserve_post_delete_membership_and_outer_multiplicity() {
    check_witnesses((0..1024).map(|i| (i % 4, 0, 7)).collect(), &[0, 1, 2, 3]);
}

#[test]
fn ordered_witnesses_match_the_adaptive_batch_view() {
    check_witnesses(
        (0..1024).map(|i| (i / 256, 0, 7)).collect(),
        &[0, 256, 512, 768],
    );
}

fn check_witnesses(mut input: Vec<(i32, i64, i64)>, first: &[u32]) {
    let wide = 7 + (1_i64 << 32);
    input.extend([
        (0, 0, wide),
        (1, 0, wide),  // position delete
        (2, 41, wide), // equality delete, ticket is hidden
        (3, 0, wide),
        (3, 0, wide),
    ]);
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &input);
    let mut handle = open(dir.path());
    let budget = ReadBudget::for_test(1 << 20);
    let mut outer = Vec::new();
    let mut witnesses = Vec::new();
    // Same advance and C view as pg_datalake_rows_batch_next.
    while let Some(raw) = handle.advance_batch().unwrap() {
        let view = handle.current_batch.as_ref().unwrap();
        let (batch, projection) = handle.rows.observed_projection().unwrap();
        let [control, selection] = [reduce, reduce_simd].map(|reducer| {
            reducer(
                batch,
                projection[1],
                projection[0],
                Some(&view.live_idx),
                &budget,
                &ReadCancellation::default(),
            )
            .unwrap()
        });
        assert_eq!(
            selection.as_ref().map(Selection::indices),
            control.as_ref().map(Selection::indices)
        );
        let indices = selection
            .as_ref()
            .map_or(view.live_idx.as_slice(), Selection::indices);
        if raw.start_abs == 0 {
            assert_eq!(indices, first);
        } else {
            assert_eq!(view.live_idx, [0, 3, 4]);
        }

        witnesses.extend(c_rows(&handle, &raw, indices));
        outer.extend(c_rows(&handle, &raw, &view.live_idx));
    }
    assert_eq!(budget.free(), 1 << 20);
    let expected = expected_visible(&input);
    assert_eq!(outer, expected);
    let keys = qualifying(&witnesses);
    assert_eq!(keys, BTreeSet::from([0, 3]));
    assert_eq!(keys, qualifying(&outer));
    outer.retain(|r| keys.contains(&r.1));
    assert_eq!(
        outer,
        expected
            .into_iter()
            .filter(|r| matches!(r.1, 0 | 3))
            .collect::<Vec<_>>()
    );
}

#[test]
fn only_the_producer_exports_reduced_live_positions() {
    let wide = 7 + (1_i64 << 32);
    let mut input = (0..1024).map(|i| (i / 256, 0, 7)).collect::<Vec<_>>();
    input[780].2 = wide;
    input.extend([
        (0, 0, wide),  // qualifies across batches
        (1, 0, wide),  // position delete
        (2, 41, wide), // equality delete on a hidden column
        (3, 0, wide),
        (3, 0, wide),
    ]);
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), &input);
    // Keep the permit alive across the borrow, including early handle drop.
    let mut index_credit = None;
    let mut producer = open(dir.path());
    let mut outer = open(dir.path());
    let budget = ReadBudget::for_test(1 << 20);
    let cancel = ReadCancellation::default();
    let mut witnesses = Vec::new();
    let mut visible = Vec::new();
    while let Some(raw) = producer
        .advance(
            |h| {
                // advance invalidated the preceding borrowed view.
                assert!(h.current_batch.is_none());
                drop(index_credit.take());
                // Projected order is source, device. The physical order is different.
                let Some((view, credit)) = h
                    .rows
                    .next_membership_batch(1, 0, &budget, || cancel.check())
                    .map_err(|error| RowsFailure::storage(&error))?
                else {
                    h.complete_file();
                    return Ok(None);
                };
                if !view.live_idx.is_empty() {
                    h.give_row();
                }
                let batch = batch_for_c(&view, &mut h.batch_cols);
                h.current_batch = Some(view);
                index_credit = Some(credit);
                Ok(Some(batch))
            },
            panic_message,
        )
        .unwrap()
    {
        let all = outer.advance_batch().unwrap().unwrap();
        assert_eq!((raw.start_abs, raw.rows), (all.start_abs, all.rows));
        assert_eq!(budget.free(), (1 << 20) - raw.rows * 4);
        let positions = &producer.current_batch.as_ref().unwrap().live_idx;
        let original = &outer.current_batch.as_ref().unwrap().live_idx;
        if raw.start_abs == 0 {
            assert_eq!((raw.live_count, all.live_count), (5, 1024));
            assert_eq!(positions, &[0, 256, 512, 768, 780]);
        } else {
            assert_eq!((raw.live_count, all.live_count), (3, 3));
            assert_eq!(positions, &[0, 3, 4]);
        }
        witnesses.extend(c_rows(&producer, &raw, positions));
        visible.extend(c_rows(&outer, &all, original));
    }
    assert!(index_credit.is_none());
    assert!(outer.advance_batch().unwrap().is_none());
    assert_eq!(budget.free(), 1 << 20);
    let expected = expected_visible(&input);
    assert_eq!(visible, expected);
    assert_eq!(
        witnesses,
        [0, 256, 512, 768, 780, 1024, 1025, 1026].map(|i| expected[i])
    );
    let keys = qualifying(&witnesses);
    assert_eq!(keys, BTreeSet::from([0, 3]));
    assert_eq!(keys, qualifying(&visible));
    assert_eq!(visible.iter().filter(|r| keys.contains(&r.1)).count(), 515);
}
