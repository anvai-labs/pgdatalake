//! What each Arrow type becomes in a converted batch and in a single cell.

use super::{cell_from_arrow, BatchColumnView, BatchKind, CellValue, ParquetRows, StorageError};
use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

const ROWS: usize = 8;

/// Eight rows of `value(row)`, with a NULL in row 2.
fn column<T, A: From<Vec<Option<T>>> + arrow::array::Array + 'static>(
    value: impl Fn(usize) -> T,
) -> ArrayRef {
    Arc::new(A::from(
        (0..ROWS)
            .map(|row| (row != 2).then(|| value(row)))
            .collect::<Vec<_>>(),
    ))
}

fn small(row: usize) -> i32 {
    i32::try_from(row).unwrap() * 3 - 5
}

fn wide(row: usize) -> i64 {
    i64::from(small(row)) * 1_000_003
}

fn decimals(value: impl Fn(usize) -> i128) -> ArrayRef {
    let values: Vec<Option<i128>> = (0..ROWS)
        .map(|row| (row != 2).then(|| value(row)))
        .collect();
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(38, 2)
            .unwrap(),
    )
}

fn every_kind() -> (RecordBatch, Vec<String>) {
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("bool", column::<_, BooleanArray>(|row| row % 3 == 0)),
        ("int32", column::<_, Int32Array>(small)),
        ("int64", column::<_, Int64Array>(wide)),
        ("date64", column::<_, Date64Array>(wide)),
        (
            "float32",
            column::<_, Float32Array>(|row| f32::from(i16::try_from(small(row)).unwrap()) / 4.0),
        ),
        (
            "float64",
            column::<_, Float64Array>(|row| f64::from(small(row)) / 8.0),
        ),
        ("decimal", decimals(|row| i128::from(wide(row)))),
        ("wide_decimal", decimals(|row| i128::from(wide(row)) << 70)),
        ("ts_s", column::<_, TimestampSecondArray>(wide)),
        ("ts_ms", column::<_, TimestampMillisecondArray>(wide)),
        ("ts_us", column::<_, TimestampMicrosecondArray>(wide)),
        ("ts_ns", column::<_, TimestampNanosecondArray>(wide)),
        ("date32", column::<_, Date32Array>(small)),
        (
            "utf8",
            column::<_, StringArray>(|row| format!("text {row}")),
        ),
        (
            "large_utf8",
            column::<_, LargeStringArray>(|row| format!("large {row}")),
        ),
        (
            "binary",
            Arc::new(BinaryArray::from_iter((0..ROWS).map(|row| {
                (row != 2).then(|| vec![0u8, u8::try_from(row).unwrap()])
            }))),
        ),
        (
            "large_binary",
            Arc::new(LargeBinaryArray::from_iter((0..ROWS).map(|row| {
                (row != 2).then(|| vec![u8::try_from(row).unwrap(), 0u8, 7])
            }))),
        ),
        (
            "time",
            column::<_, Time64MicrosecondArray>(|row| i64::try_from(row).unwrap() * 3_723_000_001),
        ),
        (
            "uuid",
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    (0..ROWS).map(|row| (row != 2).then(|| [u8::try_from(row).unwrap(); 16])),
                    16,
                )
                .unwrap(),
            ),
        ),
    ];
    let names = columns
        .iter()
        .map(|(name, _)| (*name).to_string())
        .collect();
    (RecordBatch::try_from_iter(columns).unwrap(), names)
}

/// The bytes of the array a span of text or binary must point at.
fn held(column: &ArrayRef, row: usize) -> &[u8] {
    let any = column.as_any();
    if let Some(array) = any.downcast_ref::<StringArray>() {
        array.value(row).as_bytes()
    } else if let Some(array) = any.downcast_ref::<LargeStringArray>() {
        array.value(row).as_bytes()
    } else if let Some(array) = any.downcast_ref::<BinaryArray>() {
        array.value(row)
    } else {
        any.downcast_ref::<LargeBinaryArray>().unwrap().value(row)
    }
}

/// The span of `row`, which must be exactly `bytes`, where they are.
fn spanned<'a>(view: &BatchColumnView, row: usize, bytes: &'a [u8]) -> &'a [u8] {
    let span = view.spans()[row];
    assert_eq!(span.ptr, bytes.as_ptr());
    assert_eq!(span.len, bytes.len() as u64);
    bytes
}

/// The view of every column, written out for the rows in `live`.
fn describe(live: &[u32]) -> Vec<String> {
    let (batch, names) = every_kind();
    let views = ParquetRows::batch_columns(&batch, 0..batch.num_columns(), &names, live).unwrap();
    assert_eq!(views.len(), names.len());
    let mut out = Vec::new();
    for (column, (name, view)) in names.iter().zip(&views).enumerate() {
        assert_eq!(view.nulls.len(), ROWS, "{name}");
        let filled = [
            view.bools().len(),
            view.i64s().len(),
            view.f64s().len(),
            view.spans().len(),
            view.rendered().len(),
            view.i32s().len(),
            view.f32s().len(),
            view.bytes16().len(),
            view.i128s().len(),
        ];
        out.push(format!(
            "{name}: {:?} scale {} filled {filled:?}",
            view.kind(),
            view.decimal_scale()
        ));
        for row in live.iter().map(|&row| row as usize) {
            let value = if view.nulls[row] == 1 {
                "NULL".to_string()
            } else {
                match view.kind() {
                    BatchKind::Bool => view.bools()[row].to_string(),
                    BatchKind::Int64
                    | BatchKind::TimestampUs
                    | BatchKind::Date32
                    | BatchKind::Decimal64
                    | BatchKind::Time64Us => view.i64s()[row].to_string(),
                    BatchKind::Float64 => view.f64s()[row].to_string(),
                    BatchKind::Int32 | BatchKind::Date32Days => view.i32s()[row].to_string(),
                    BatchKind::Float32 => view.f32s()[row].to_string(),
                    BatchKind::Decimal128 => view.i128s()[row].to_string(),
                    BatchKind::Bytes16 => format!("{:02x?}", view.bytes16()[row]),
                    BatchKind::Rendered => {
                        spanned(view, row, view.rendered()[row].as_bytes());
                        view.rendered()[row].clone()
                    }
                    BatchKind::Text => {
                        let text = spanned(view, row, held(batch.column(column), row));
                        String::from_utf8(text.to_vec()).unwrap()
                    }
                    BatchKind::Bytes => {
                        format!("{:?}", spanned(view, row, held(batch.column(column), row)))
                    }
                }
            };
            out.push(format!("{name}[{row}] = {value}"));
        }
    }
    out
}

const KINDS: [&str; 19] = [
    "bool: Bool scale 0 filled [8, 0, 0, 0, 0, 0, 0, 0, 0]",
    "int32: Int32 scale 0 filled [0, 0, 0, 0, 0, 8, 0, 0, 0]",
    "int64: Int64 scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "date64: Int64 scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "float32: Float32 scale 0 filled [0, 0, 0, 0, 0, 0, 8, 0, 0]",
    "float64: Float64 scale 0 filled [0, 0, 8, 0, 0, 0, 0, 0, 0]",
    "decimal: Decimal64 scale 2 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "wide_decimal: Decimal128 scale 2 filled [0, 0, 0, 0, 0, 0, 0, 0, 8]",
    "ts_s: TimestampUs scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "ts_ms: TimestampUs scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "ts_us: TimestampUs scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "ts_ns: TimestampUs scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "date32: Date32Days scale 0 filled [0, 0, 0, 0, 0, 8, 0, 0, 0]",
    "utf8: Text scale 0 filled [0, 0, 0, 8, 0, 0, 0, 0, 0]",
    "large_utf8: Text scale 0 filled [0, 0, 0, 8, 0, 0, 0, 0, 0]",
    "binary: Bytes scale 0 filled [0, 0, 0, 8, 0, 0, 0, 0, 0]",
    "large_binary: Bytes scale 0 filled [0, 0, 0, 8, 0, 0, 0, 0, 0]",
    "time: Time64Us scale 0 filled [0, 8, 0, 0, 0, 0, 0, 0, 0]",
    "uuid: Bytes16 scale 0 filled [0, 0, 0, 0, 0, 0, 0, 8, 0]",
];

/// Row 5 of every column, in column order: `small(5)` is 10.
const ROW_FIVE: [&str; 19] = [
    "0",
    "10",
    "10000030",
    "10000030",
    "2.5",
    "1.25",
    "10000030",
    "11805951624922734556579102720",
    "10000030000000",
    "10000030000",
    "10000030",
    "10000",
    "10",
    "text 5",
    "large 5",
    "[0, 5]",
    "[5, 0, 7]",
    "18615000005",
    "[05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05, 05]",
];

#[test]
fn every_arrow_type_converts_to_its_kind_for_dense_and_sparse_live_rows() {
    // Eight of eight live rows take the pass over every row, one of eight
    // the pass over the live rows only.
    let dense = describe(&[0, 1, 2, 3, 4, 5, 6, 7]);
    let sparse = describe(&[5]);
    assert_eq!(dense.len(), 19 * 9);
    assert_eq!(sparse.len(), 19 * 2);
    for (column, (kind, value)) in KINDS.iter().zip(ROW_FIVE).enumerate() {
        let name = kind.split(':').next().unwrap();
        assert_eq!(dense[column * 9], *kind);
        assert_eq!(sparse[column * 2], *kind);
        assert_eq!(dense[column * 9 + 3], format!("{name}[2] = NULL"));
        assert_eq!(dense[column * 9 + 6], format!("{name}[5] = {value}"));
        assert_eq!(sparse[column * 2 + 1], format!("{name}[5] = {value}"));
    }
    // The remaining rows of the dense pass, for the kinds whose arms differ.
    assert_eq!(dense[1], "bool[0] = 1");
    assert_eq!(dense[9 + 1], "int32[0] = -5");
    assert_eq!(dense[6 * 9 + 8], "decimal[7] = 16000048");
    assert_eq!(
        dense[7 * 9 + 1],
        "wide_decimal[0] = -5902975812461367278289551360"
    );
    assert_eq!(dense[8 * 9 + 1], "ts_s[0] = -5000015000000");
    assert_eq!(dense[9 * 9 + 1], "ts_ms[0] = -5000015000");
    assert_eq!(dense[10 * 9 + 1], "ts_us[0] = -5000015");
    assert_eq!(dense[11 * 9 + 1], "ts_ns[0] = -5000");
    assert_eq!(dense[15 * 9 + 8], "binary[7] = [0, 7]");
    assert_eq!(dense[16 * 9 + 1], "large_binary[0] = [0, 0, 7]");
    assert_eq!(dense[17 * 9 + 1], "time[0] = 0");
}

#[test]
fn a_cell_that_does_not_render_as_text_stops_the_batch() {
    let fixed: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_iter([[1u8, 2, 3], [4, 5, 6]].into_iter()).unwrap(),
    );
    let batch = RecordBatch::try_from_iter([("fixed", fixed)]).unwrap();
    let error = ParquetRows::batch_columns(&batch, 0..1, &["fixed".into()], &[1]).unwrap_err();
    assert!(
        matches!(&error, StorageError::Decode(text)
            if text == "column \"fixed\" is stored as FixedSizeBinary(3), which is read into a \
                        column of type bytea only"),
        "{error:?}"
    );
    let unnamed = ParquetRows::batch_columns(&batch, 0..1, &[], &[0]).unwrap_err();
    assert!(
        matches!(&unnamed, StorageError::Decode(text)
            if text == "column \"\" is stored as FixedSizeBinary(3), which is read into a column \
                        of type bytea only"),
        "{unnamed:?}"
    );
}

#[test]
fn a_cell_reads_each_time_and_timestamp_unit() {
    let text = |value: &str| CellValue::Str(value.to_string());
    let seconds = Time32SecondArray::from(vec![Some(0), None, Some(3_723), Some(86_399)]);
    assert_eq!(cell_from_arrow(&seconds, 0), Ok(text("00:00:00.000000")));
    assert_eq!(cell_from_arrow(&seconds, 2), Ok(text("01:02:03.000000")));
    assert_eq!(cell_from_arrow(&seconds, 3), Ok(text("23:59:59.000000")));
    // A fraction under a tenth of a second keeps its leading zeros.
    let millis = Time32MillisecondArray::from(vec![
        Some(3_723_250),
        Some(5),
        Some(3_723_045),
        Some(86_399_999),
    ]);
    assert_eq!(cell_from_arrow(&millis, 0), Ok(text("01:02:03.250000")));
    assert_eq!(cell_from_arrow(&millis, 1), Ok(text("00:00:00.005000")));
    assert_eq!(cell_from_arrow(&millis, 2), Ok(text("01:02:03.045000")));
    assert_eq!(cell_from_arrow(&millis, 3), Ok(text("23:59:59.999000")));
    let micros = Time64MicrosecondArray::from(vec![Some(3_723_000_005)]);
    assert_eq!(cell_from_arrow(&micros, 0), Ok(text("01:02:03.000005")));
    let nanos = Time64NanosecondArray::from(vec![Some(3_723_000_006_999)]);
    assert_eq!(cell_from_arrow(&nanos, 0), Ok(text("01:02:03.000006")));

    let stamp = CellValue::TimestampMicros;
    let seconds = TimestampSecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&seconds, 0), Ok(stamp(-7_000_000)));
    let millis = TimestampMillisecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&millis, 0), Ok(stamp(-7_000)));
    let micros = TimestampMicrosecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&micros, 0), Ok(stamp(-7)));
    let nanos = TimestampNanosecondArray::from(vec![Some(-7_999)]);
    assert_eq!(cell_from_arrow(&nanos, 0), Ok(stamp(-7)));
}

/// What either path says of a stored timestamp that microseconds cannot hold.
fn beyond(column: &str, stored: i64, unit: &str) -> String {
    format!("column {column:?} value {stored} {unit}: timestamp out of range")
}

/// A timestamp column of each unit that is multiplied, without a zone and
/// with one, from its values and its NULLs, with the unit's name and its
/// factor.
type Scaled = (
    &'static str,
    i64,
    fn(Vec<i64>, Option<arrow::buffer::NullBuffer>) -> ArrayRef,
);

fn scaled_units() -> [Scaled; 4] {
    [
        ("s", 1_000_000, |values, nulls| {
            Arc::new(TimestampSecondArray::new(values.into(), nulls))
        }),
        ("ms", 1_000, |values, nulls| {
            Arc::new(TimestampMillisecondArray::new(values.into(), nulls))
        }),
        ("s", 1_000_000, |values, nulls| {
            Arc::new(TimestampSecondArray::new(values.into(), nulls).with_timezone("UTC"))
        }),
        ("ms", 1_000, |values, nulls| {
            Arc::new(TimestampMillisecondArray::new(values.into(), nulls).with_timezone("UTC"))
        }),
    ]
}

/// The view of column `c` for the rows in `live`, or the text of the refusal.
fn converted(column: &ArrayRef, live: &[u32]) -> Result<BatchColumnView, String> {
    let batch = RecordBatch::try_from_iter([("c", column.clone())]).unwrap();
    match ParquetRows::batch_columns(&batch, 0..1, &["c".into()], live) {
        Ok(mut views) => Ok(views.remove(0)),
        Err(StorageError::Decode(text)) => Err(text),
        Err(other) => panic!("{other:?}"),
    }
}

/// One cell of column `c`, or the text of the refusal.
fn cell(column: &ArrayRef, row: usize) -> Result<CellValue, String> {
    cell_from_arrow(column, row).map_err(|beyond| text(beyond.refusal(Some(&"c".into()))))
}

/// The cell of the only column at the cursor, or the text of the refusal.
fn cell_at(rows: &ParquetRows) -> Result<CellValue, String> {
    rows.checked_value(0).map_err(text)
}

fn text(refusal: StorageError) -> String {
    match refusal {
        StorageError::Decode(text) => text,
        other => panic!("{other:?}"),
    }
}

const EVERY: [u32; 8] = [0, 1, 2, 3, 4, 5, 6, 7];

/// Row 5 holds `stored`. Eight rows take the pass over every row once two
/// are live; one live row takes the pass that picks the live rows.
fn around(stored: i64) -> Vec<i64> {
    vec![1, 2, 3, 4, 5, stored, 7, 8]
}

#[test]
fn a_live_timestamp_beyond_microseconds_fails_the_batch_and_the_cell_alike() {
    for (unit, factor, make) in scaled_units() {
        let (last, first) = (i64::MAX / factor, i64::MIN / factor);
        for stored in [last + 1, first - 1, i64::MAX, i64::MIN] {
            let column = make(around(stored), None);
            let refusal = beyond("c", stored, unit);
            for live in [&EVERY[..], &[4, 5, 6], &[5]] {
                let got = converted(&column, live).map(|view| view.i64s()[5]);
                assert_eq!(got, Err(refusal.clone()), "{unit} {stored} {live:?}");
            }
            assert_eq!(cell(&column, 5), Err(refusal), "{unit} {stored}");
            // Its neighbour is read as before.
            let neighbour = CellValue::TimestampMicros(5 * factor);
            assert_eq!(cell(&column, 4), Ok(neighbour), "{unit} {stored}");
        }
    }
}

#[test]
fn a_dead_or_null_row_beyond_microseconds_fails_nothing() {
    for (unit, factor, make) in scaled_units() {
        for stored in [
            i64::MAX / factor + 1,
            i64::MIN / factor - 1,
            i64::MAX,
            i64::MIN,
        ] {
            // Dead: every other row is live, then one other row.
            let dead = make(around(stored), None);
            for live in [&[0, 1, 2, 3, 4, 6, 7][..], &[4]] {
                let view = converted(&dead, live).unwrap_or_else(|text| panic!("{unit}: {text}"));
                assert_eq!(view.kind(), BatchKind::TimestampUs);
                for row in live.iter().map(|&row| row as usize) {
                    let wanted = (i64::try_from(row).unwrap() + 1) * factor;
                    assert_eq!(
                        (view.nulls[row], view.i64s()[row]),
                        (0, wanted),
                        "{unit} {row}"
                    );
                }
            }
            // NULL: the slot of a NULL can hold anything.
            let valid: Vec<bool> = (0..ROWS).map(|row| row != 5).collect();
            let null = make(around(stored), Some(valid.into()));
            for live in [&EVERY[..], &[5]] {
                let view = converted(&null, live).unwrap_or_else(|text| panic!("{unit}: {text}"));
                assert_eq!(view.nulls[5], 1, "{unit} {stored}");
            }
            let view = converted(&null, &EVERY).unwrap();
            assert_eq!((view.nulls[4], view.i64s()[4]), (0, 5 * factor));
        }
    }
}

#[test]
fn the_last_timestamps_that_fit_keep_their_value() {
    for (unit, factor, make) in scaled_units() {
        // The pass that finds nothing to check takes them too.
        let (last, first) = (i64::MAX / factor, i64::MIN / factor);
        assert!(super::all_fit_micros(&[last, 0, first], factor));
        assert!(!super::all_fit_micros(&[last, 0, first - 1], factor));
        assert!(!super::all_fit_micros(&[last + 1, 0, first], factor));
        for stored in [last, first] {
            let column = make(around(stored), None);
            let micros = stored.checked_mul(factor).unwrap();
            for live in [&EVERY[..], &[5]] {
                let got = converted(&column, live).map(|view| view.i64s()[5]);
                assert_eq!(got, Ok(micros), "{unit} {stored} {live:?}");
            }
            let stamp = CellValue::TimestampMicros(micros);
            assert_eq!(cell(&column, 5), Ok(stamp), "{unit} {stored}");
        }
    }
}

/// A Parquet file can hold milliseconds, so a file can hold a moment that
/// microseconds cannot. Its row fails the read by batches and by rows with
/// one message, unless a delete takes the row out.
#[test]
fn a_file_of_milliseconds_beyond_microseconds_fails_its_live_row_only() {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let stored = i64::MAX / 1_000 + 1;
    let column: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![1, stored, 3]));
    let batch = RecordBatch::try_from_iter([("at", column)]).unwrap();
    let file = std::fs::File::create(dir.path().join("moments.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let written = writer.close().unwrap();
    let kind = written.file_metadata().schema_descr().column(0);
    let millis = parquet::basic::ConvertedType::TIMESTAMP_MILLIS;
    assert_eq!(kind.converted_type(), millis);
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = crate::storage::StorageIo::open(&location, None).unwrap();
    let open = |deleted: &[u64]| {
        let deletes = super::RowDeletes {
            positions: deleted.iter().copied().collect(),
            ..Default::default()
        };
        ParquetRows::open_with_deletes(&io, "moments.parquet", &["at"], deletes, None).unwrap()
    };
    let refusal = beyond("at", stored, "ms");
    let stamp = |micros| Ok(CellValue::TimestampMicros(micros));

    let error = open(&[]).next_batch().unwrap_err();
    assert!(
        matches!(&error, StorageError::Decode(text) if *text == refusal),
        "{error:?}"
    );
    let mut rows = open(&[]);
    assert!(rows.advance().unwrap());
    assert_eq!(cell_at(&rows), stamp(1_000));
    assert!(rows.advance().unwrap());
    assert_eq!(cell_at(&rows), Err(refusal));

    let view = open(&[1]).next_batch().unwrap().unwrap();
    assert_eq!(view.live_idx, [0, 2]);
    assert_eq!(
        (view.cols[0].i64s()[0], view.cols[0].i64s()[2]),
        (1_000, 3_000)
    );
    let mut rows = open(&[1]);
    assert!(rows.advance().unwrap());
    assert_eq!(cell_at(&rows), stamp(1_000));
    assert!(rows.advance().unwrap());
    assert_eq!(cell_at(&rows), stamp(3_000));
    assert!(!rows.advance().unwrap());
}

/// An equality delete compares the cells of its key columns. A moment that
/// microseconds cannot hold is no value, so it equals no key, not even NULL:
/// its row stays live, also under a key that holds the product as it used to
/// wrap. A read that projects the column fails on it, and a read that does
/// not returns the row.
#[test]
fn a_moment_beyond_microseconds_equals_no_equality_delete_key() {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let stored = i64::MIN / 1_000 - 1;
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![10, 11, 12]));
    let moments = vec![Some(1), Some(stored), None];
    let moments: ArrayRef = Arc::new(TimestampMillisecondArray::from(moments));
    let batch = RecordBatch::try_from_iter([("id", ids), ("at", moments)]).unwrap();
    let file = std::fs::File::create(dir.path().join("moments.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = crate::storage::StorageIo::open(&location, None).unwrap();
    // Keys on `at`, and with `pair` a key of two columns that is NULL here.
    let read = |projection: &[&str], keys: &[CellValue], pair: bool| {
        let mut deletes = super::RowDeletes::default();
        deletes
            .equality
            .extend(keys.iter().map(|key| super::EqDeleteMatch {
                columns: vec!["at".into()],
                values: vec![key.clone()],
                sequence_number: 0,
            }));
        if pair {
            deletes.equality.push(super::EqDeleteMatch {
                columns: vec!["id".into(), "at".into()],
                values: vec![CellValue::Int64(11), CellValue::Null],
                sequence_number: 0,
            });
        }
        ParquetRows::open_with_deletes(&io, "moments.parquet", projection, deletes, None).unwrap()
    };
    // The product as it used to wrap, both ends of the range and other
    // moments. Three keys are compared one by one; eight or more of one
    // layout are searched as a sorted list.
    let moment = CellValue::TimestampMicros;
    let wrapped = moment(stored.wrapping_mul(1_000));
    let few = vec![wrapped, moment(i64::MIN), moment(i64::MAX)];
    let many: Vec<_> = few
        .iter()
        .cloned()
        .chain([2, 3, 4, 5, 9, 10].map(moment))
        .collect();
    let null_and = |keys: &[CellValue]| [&[CellValue::Null], keys].concat();
    let with_null = [(null_and(&few[..2]), false), (null_and(&many), true)];
    let without = [(few, false), (many, false)];

    // A NULL key deletes the row whose moment is NULL and no other. With no
    // NULL key every row stays.
    let cases = with_null.iter().map(|case| (case, &[0u32, 1][..]));
    for ((keys, pair), live) in cases.chain(without.iter().map(|case| (case, &[0, 1, 2][..]))) {
        let view = read(&["id"], keys, *pair).next_batch().unwrap().unwrap();
        assert_eq!(view.live_idx, live, "{keys:?}");
        let ids: Vec<i64> = live.iter().map(|&row| 10 + i64::from(row)).collect();
        assert_eq!(view.cols[0].i64s()[..live.len()], ids[..], "{keys:?}");
        let mut rows = read(&["id"], keys, *pair);
        for id in ids {
            assert!(rows.advance().unwrap());
            assert_eq!(cell_at(&rows), Ok(CellValue::Int64(id)), "{keys:?}");
        }
        assert!(!rows.advance().unwrap(), "{keys:?}");
    }

    // The count shields its row from the key list it was compared with and
    // from no other, whichever column of the key holds it.
    let lists = |keys: &[(&[&str], Vec<CellValue>)]| {
        let open = || {
            let mut deletes = super::RowDeletes::default();
            deletes
                .equality
                .extend(keys.iter().map(|(columns, values)| super::EqDeleteMatch {
                    columns: columns.iter().map(|column| (*column).to_string()).collect(),
                    values: values.clone(),
                    sequence_number: 0,
                }));
            ParquetRows::open_with_deletes(&io, "moments.parquet", &["id"], deletes, None).unwrap()
        };
        let live = open().next_batch().unwrap().unwrap().live_idx;
        let mut rows = open();
        for row in &live {
            assert!(rows.advance().unwrap());
            assert_eq!(cell_at(&rows), Ok(CellValue::Int64(10 + i64::from(*row))));
        }
        assert!(!rows.advance().unwrap());
        live
    };
    let (at, id, at_id): (&[&str], &[&str], &[&str]) = (&["at"], &["id"], &["at", "id"]);
    let eleven = CellValue::Int64(11);
    for others in [1, 8] {
        // A key list on another column still removes the row, after the
        // list on `at` and before it.
        let mut keys: Vec<_> = (2..2 + others).map(|m| (at, vec![moment(m)])).collect();
        keys.push((id, vec![eleven.clone()]));
        assert_eq!(lists(&keys), [0, 2], "{others}");
        keys.rotate_right(1);
        assert_eq!(lists(&keys), [0, 2], "{others}");
        // The count in the first column of a key holds for the whole key.
        let pair = |m| (at_id, vec![moment(m), eleven.clone()]);
        let mut keys: Vec<_> = (2..2 + others).map(pair).collect();
        keys.push((at_id, vec![CellValue::Null, eleven.clone()]));
        assert_eq!(lists(&keys), [0, 1, 2], "{others}");
    }

    let (keys, pair) = &with_null[1];
    let open = |projection: &[&str]| read(projection, keys, *pair);
    let error = open(&["id", "at"]).next_batch().unwrap_err();
    assert_eq!(text(error), beyond("at", stored, "ms"));
    let mut rows = open(&["id", "at"]);
    assert!(rows.advance().unwrap() && rows.advance().unwrap());
    let error = rows.checked_value(1).unwrap_err();
    assert_eq!(text(error), beyond("at", stored, "ms"));
}

/// The refusal names the column by its place in the projection, which need
/// not be its place in the file.
#[test]
fn a_refusal_names_its_column_whatever_the_order_of_the_projection() {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let stored = i64::MAX / 1_000 + 1;
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![10]));
    let moments: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![stored]));
    let batch = RecordBatch::try_from_iter([("id", ids), ("at", moments)]).unwrap();
    let file = std::fs::File::create(dir.path().join("moments.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = crate::storage::StorageIo::open(&location, None).unwrap();
    let open = || ParquetRows::open(&io, "moments.parquet", &["at", "id"]).unwrap();

    let error = open().next_batch().unwrap_err();
    assert_eq!(text(error), beyond("at", stored, "ms"));
    let mut rows = open();
    assert!(rows.advance().unwrap());
    assert_eq!(
        rows.checked_value(1).map_err(text),
        Ok(CellValue::Int64(10))
    );
    let error = rows.checked_value(0).unwrap_err();
    assert_eq!(text(error), beyond("at", stored, "ms"));
}

/// A row that the row filter excluded from a batch is never converted, so
/// its moment fails nothing. The same read without the condition fails on
/// it. The row cursor evaluates no mask of its own.
#[test]
fn a_row_that_the_row_filter_excluded_fails_nothing() {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let stored = i64::MAX / 1_000 + 1;
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![10, 11, 12]));
    let moments: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![1, stored, 3]));
    let batch = RecordBatch::try_from_iter([("id", ids), ("at", moments)]).unwrap();
    let file = std::fs::File::create(dir.path().join("moments.parquet")).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = crate::storage::StorageIo::open(&location, None).unwrap();
    let ten = anvai_io_contracts::predicate::ScanPredicate::Eq {
        field: "id".into(),
        value: serde_json::json!(10),
    };
    let open = |condition| {
        let deletes = super::RowDeletes::default();
        let projection = ["id", "at"];
        ParquetRows::open_with_deletes(&io, "moments.parquet", &projection, deletes, condition)
            .unwrap()
    };

    let view = open(Some(&ten)).next_batch().unwrap().unwrap();
    assert_eq!(view.live_idx, [0]);
    assert_eq!(
        (view.cols[0].i64s()[0], view.cols[1].i64s()[0]),
        (10, 1_000)
    );

    let error = open(None).next_batch().unwrap_err();
    assert_eq!(text(error), beyond("at", stored, "ms"));
}
