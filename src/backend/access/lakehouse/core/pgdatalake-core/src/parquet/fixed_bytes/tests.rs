use super::*;
use crate::parquet::{
    BatchKind, ByteKey, EqDeleteMatch, FilePredicates, FileRead, LoadedDeletes, ParquetRows,
    RowDeletes, StorageIo,
};
use arrow::array::{FixedSizeBinaryArray, Int64Array};
use parquet::arrow::ArrowWriter;

const ROWS: usize = 40;

/// Every fifth value is NULL. Bytes of either sign, and no text.
fn value(width: usize, row: usize) -> Option<Vec<u8>> {
    let first = u8::try_from(row * 6 % 256).unwrap();
    let byte = |at: usize| first.wrapping_add(u8::try_from(at % 256).unwrap());
    (row % 5 != 3).then(|| (0..width).map(byte).collect())
}

fn fixed(width: usize) -> ArrayRef {
    let values = (0..ROWS).map(|row| value(width, row));
    let size = i32::try_from(width).unwrap();
    Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, size).unwrap())
}

/// `id`, and `v` and `w` with the same values of this width.
fn file(directory: &tempfile::TempDir, width: usize) -> StorageIo {
    let rows = i64::try_from(ROWS).unwrap();
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
    let columns = [("id", id), ("v", fixed(width)), ("w", fixed(width))];
    let batch = RecordBatch::try_from_iter_with_nullable(
        columns.map(|(name, column)| (name, column, true)),
    );
    let batch = batch.unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    std::fs::write(directory.path().join("data"), writer.into_inner().unwrap()).unwrap();
    crate::storage::test_allow_local_stores();
    let place = format!("file://{}", directory.path().display());
    StorageIo::open(&crate::storage::parse_location(&place).unwrap(), None).unwrap()
}

fn open(io: &StorageIo, projection: &[&str], deletes: RowDeletes) -> ParquetRows {
    let read = FileRead {
        projection,
        deletes,
        predicate: FilePredicates::default(),
        binding: None,
        columns: None,
        guarded: None,
        text: None,
    };
    let mut rows = ParquetRows::open_with_guarded_row_groups(io, "data", read).unwrap();
    rows.take_as_bytes(&["v".to_owned()]).unwrap();
    rows
}

/// The bytes of a cell, while the cursor keeps the batch.
#[allow(unsafe_code)]
fn span(held: &crate::parquet::BatchSpan) -> &[u8] {
    let len = usize::try_from(held.len).unwrap();
    // SAFETY: each test calls this before the next pull of its cursor.
    unsafe { std::slice::from_raw_parts(held.ptr, len) }
}

fn hex(value: Option<Vec<u8>>) -> CellValue {
    value.map_or(CellValue::Null, |value| {
        CellValue::Str(crate::parquet::hex_escape_bytes(&value))
    })
}

#[test]
fn a_host_of_bytes_gets_the_bytes_of_every_width() {
    for width in [1, 2, 15, 16, 17, 36, 300] {
        let directory = tempfile::tempdir().unwrap();
        let io = file(&directory, width);
        // By rows, the column at two places in the projection.
        for projection in [&["v", "id"][..], &["id", "v"]] {
            let place = projection.iter().position(|name| *name == "v").unwrap();
            let mut rows = open(&io, projection, RowDeletes::default());
            for row in 0..ROWS {
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(place), hex(value(width, row)), "{width} {row}");
            }
            assert!(!rows.advance().unwrap());
            // And by batches.
            let mut rows = open(&io, projection, RowDeletes::default());
            let mut seen = 0;
            while let Some(batch) = rows.next_batch().unwrap() {
                let column = &batch.cols[place];
                assert_eq!(column.kind(), BatchKind::Bytes, "{width}");
                for row in 0..batch.rows {
                    let want = value(width, seen);
                    assert_eq!(column.nulls[row] != 0, want.is_none(), "{width} {seen}");
                    if let Some(want) = want {
                        let held = span(&column.spans()[row]);
                        assert_eq!(held, want, "{width} {seen}");
                    }
                    seen += 1;
                }
            }
            assert_eq!(seen, ROWS);
        }
    }
}

/// Beside it, a column the host did not ask the bytes of.
#[test]
fn another_host_gets_a_uuid_or_an_error() {
    for width in [15, 16] {
        let directory = tempfile::tempdir().unwrap();
        let io = file(&directory, width);
        let mut rows = open(&io, &["w", "v"], RowDeletes::default());
        let batch = rows.next_batch();
        if width != 16 {
            let error = batch.err().unwrap().to_string();
            assert_eq!(
                error,
                "storage decode error: column \"w\" is stored as FixedSizeBinary(15), which is \
                 read into a column of type bytea only"
            );
            continue;
        }
        let batch = batch.unwrap().unwrap();
        // A uuid keeps the kind that C reads without text.
        assert_eq!(batch.cols[0].kind(), BatchKind::Bytes16);
        assert_eq!(batch.cols[1].kind(), BatchKind::Bytes);
        for row in 0..ROWS {
            let held = batch.cols[0].bytes16()[row];
            let held = (batch.cols[0].nulls[row] == 0).then(|| held.to_vec());
            assert_eq!(held, value(16, row), "{row}");
            let text = value(16, row).map(|value| crate::parquet::format_uuid16(&value));
            let cell = rows.value_at(0, row).unwrap();
            assert_eq!(cell, text.map_or(CellValue::Null, CellValue::Str), "{row}");
        }
    }
}

/// A key is compared by its bytes, before they are handed over, whether or not
/// the query has the column. For 16 of them too, which render as a uuid.
#[test]
fn a_delete_finds_its_rows_in_such_a_column() {
    for width in [4, 16] {
        let directory = tempfile::tempdir().unwrap();
        let io = file(&directory, width);
        let key = |row| match value(width, row) {
            None => CellValue::Null,
            Some(value) => CellValue::Bytes(value),
        };
        let gone = [3, 7, 20];
        let loaded = LoadedDeletes {
            equality: gone
                .map(|row| EqDeleteMatch {
                    columns: vec!["v".into()],
                    values: vec![key(row)],
                    sequence_number: 2,
                })
                .into(),
            byte_keys: [("v".into(), ByteKey::Bytes)].into(),
            ..LoadedDeletes::default()
        };
        let deletes = || loaded.for_task("data", 1, false).unwrap();
        // Row 3 is a NULL, so that key takes every NULL.
        let left = (0..ROWS).filter(|&row| row % 5 != 3 && !gone.contains(&row));
        let left: Vec<usize> = left.collect();
        for projection in [&["id", "v"][..], &["id"]] {
            let mut rows = open(&io, projection, deletes());
            let mut seen = Vec::new();
            while rows.advance().unwrap() {
                let CellValue::Int64(id) = rows.value(0) else {
                    panic!("an id");
                };
                let row = usize::try_from(id).unwrap();
                if projection.len() == 2 {
                    assert_eq!(rows.value(1), hex(value(width, row)));
                }
                seen.push(row);
            }
            assert_eq!(seen, left, "{width} {projection:?}");
            let batch = open(&io, projection, deletes()).next_batch().unwrap();
            let live = batch.unwrap().live_idx;
            let live: Vec<usize> = live.iter().map(|&row| row as usize).collect();
            assert_eq!(live, left, "{width} {projection:?}");
        }
    }
}

/// The values stay where the decoder put them, and a part of an array keeps
/// its own rows.
#[test]
fn the_values_are_shared_and_a_slice_keeps_its_rows() {
    for (from, count) in [(0, ROWS), (7, 11), (ROWS, 0)] {
        let part = fixed(16).slice(from, count);
        let bytes = binary(&part).unwrap().unwrap();
        let source = part.as_fixed_size_binary();
        let copy = bytes.as_binary::<i32>();
        assert_eq!(copy.len(), count);
        assert_eq!(copy.values().as_ptr(), source.values().as_ptr());
        for row in 0..count {
            let held = (!copy.is_null(row)).then(|| copy.value(row).to_vec());
            assert_eq!(held, value(16, from + row), "{from} {row}");
        }
    }
    assert!(binary(&(Arc::new(Int64Array::from(vec![1])) as ArrayRef))
        .unwrap()
        .is_none());
}
