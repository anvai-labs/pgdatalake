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
    let span = view.spans[row];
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
            view.bools.len(),
            view.i64s.len(),
            view.f64s.len(),
            view.spans.len(),
            view.rendered.len(),
        ];
        out.push(format!(
            "{name}: {:?} scale {} filled {filled:?}",
            view.kind, view.decimal_scale
        ));
        for row in live.iter().map(|&row| row as usize) {
            let value = if view.nulls[row] == 1 {
                "NULL".to_string()
            } else {
                match view.kind {
                    BatchKind::Bool => view.bools[row].to_string(),
                    BatchKind::Int64
                    | BatchKind::TimestampUs
                    | BatchKind::Date32
                    | BatchKind::Decimal64 => view.i64s[row].to_string(),
                    BatchKind::Float64 => view.f64s[row].to_string(),
                    BatchKind::Rendered => {
                        spanned(view, row, view.rendered[row].as_bytes());
                        view.rendered[row].clone()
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

const KINDS: [&str; 18] = [
    "bool: Bool scale 0 filled [8, 0, 0, 0, 0]",
    "int32: Int64 scale 0 filled [0, 8, 0, 0, 0]",
    "int64: Int64 scale 0 filled [0, 8, 0, 0, 0]",
    "date64: Int64 scale 0 filled [0, 8, 0, 0, 0]",
    "float32: Float64 scale 0 filled [0, 0, 8, 0, 0]",
    "float64: Float64 scale 0 filled [0, 0, 8, 0, 0]",
    "decimal: Decimal64 scale 2 filled [0, 8, 0, 0, 0]",
    "wide_decimal: Rendered scale 0 filled [0, 0, 0, 8, 8]",
    "ts_s: TimestampUs scale 0 filled [0, 8, 0, 0, 0]",
    "ts_ms: TimestampUs scale 0 filled [0, 8, 0, 0, 0]",
    "ts_us: TimestampUs scale 0 filled [0, 8, 0, 0, 0]",
    "ts_ns: TimestampUs scale 0 filled [0, 8, 0, 0, 0]",
    "date32: Date32 scale 0 filled [0, 8, 0, 0, 0]",
    "utf8: Text scale 0 filled [0, 0, 0, 8, 0]",
    "large_utf8: Text scale 0 filled [0, 0, 0, 8, 0]",
    "binary: Bytes scale 0 filled [0, 0, 0, 8, 0]",
    "large_binary: Bytes scale 0 filled [0, 0, 0, 8, 0]",
    "time: Rendered scale 0 filled [0, 0, 0, 8, 8]",
];

/// Row 5 of every column, in column order: `small(5)` is 10.
const ROW_FIVE: [&str; 18] = [
    "0",
    "10",
    "10000030",
    "10000030",
    "2.5",
    "1.25",
    "10000030",
    "118059516249227345565791027.20",
    "10000030000000",
    "10000030000",
    "10000030",
    "10000",
    "10",
    "text 5",
    "large 5",
    "[0, 5]",
    "[5, 0, 7]",
    "05:10:15.000005",
];

#[test]
fn every_arrow_type_converts_to_its_kind_for_dense_and_sparse_live_rows() {
    // Eight of eight live rows take the pass over every row, one of eight
    // the pass over the live rows only.
    let dense = describe(&[0, 1, 2, 3, 4, 5, 6, 7]);
    let sparse = describe(&[5]);
    assert_eq!(dense.len(), 18 * 9);
    assert_eq!(sparse.len(), 18 * 2);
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
        "wide_decimal[0] = -59029758124613672782895513.60"
    );
    assert_eq!(dense[8 * 9 + 1], "ts_s[0] = -5000015000000");
    assert_eq!(dense[9 * 9 + 1], "ts_ms[0] = -5000015000");
    assert_eq!(dense[10 * 9 + 1], "ts_us[0] = -5000015");
    assert_eq!(dense[11 * 9 + 1], "ts_ns[0] = -5000");
    assert_eq!(dense[15 * 9 + 8], "binary[7] = [0, 7]");
    assert_eq!(dense[16 * 9 + 1], "large_binary[0] = [0, 0, 7]");
    assert_eq!(dense[17 * 9 + 1], "time[0] = 00:00:00.000000");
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
            if text == "batch render: unexpected cell Bytes([4, 5, 6]) for column \"fixed\""),
        "{error:?}"
    );
    let unnamed = ParquetRows::batch_columns(&batch, 0..1, &[], &[0]).unwrap_err();
    assert!(
        matches!(&unnamed, StorageError::Decode(text)
            if text == "batch render: unexpected cell Bytes([1, 2, 3]) for column \"\""),
        "{unnamed:?}"
    );
}

#[test]
fn a_cell_reads_each_time_and_timestamp_unit() {
    let text = |value: &str| CellValue::Str(value.to_string());
    let seconds = Time32SecondArray::from(vec![Some(0), None, Some(3_723), Some(86_399)]);
    assert_eq!(cell_from_arrow(&seconds, 0), text("00:00:00.000000"));
    assert_eq!(cell_from_arrow(&seconds, 2), text("01:02:03.000000"));
    assert_eq!(cell_from_arrow(&seconds, 3), text("23:59:59.000000"));
    // A fraction under a tenth of a second keeps its leading zeros.
    let millis = Time32MillisecondArray::from(vec![
        Some(3_723_250),
        Some(5),
        Some(3_723_045),
        Some(86_399_999),
    ]);
    assert_eq!(cell_from_arrow(&millis, 0), text("01:02:03.250000"));
    assert_eq!(cell_from_arrow(&millis, 1), text("00:00:00.005000"));
    assert_eq!(cell_from_arrow(&millis, 2), text("01:02:03.045000"));
    assert_eq!(cell_from_arrow(&millis, 3), text("23:59:59.999000"));
    let micros = Time64MicrosecondArray::from(vec![Some(3_723_000_005)]);
    assert_eq!(cell_from_arrow(&micros, 0), text("01:02:03.000005"));
    let nanos = Time64NanosecondArray::from(vec![Some(3_723_000_006_999)]);
    assert_eq!(cell_from_arrow(&nanos, 0), text("01:02:03.000006"));

    let stamp = CellValue::TimestampMicros;
    let seconds = TimestampSecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&seconds, 0), stamp(-7_000_000));
    let millis = TimestampMillisecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&millis, 0), stamp(-7_000));
    let micros = TimestampMicrosecondArray::from(vec![Some(-7)]);
    assert_eq!(cell_from_arrow(&micros, 0), stamp(-7));
    let nanos = TimestampNanosecondArray::from(vec![Some(-7_999)]);
    assert_eq!(cell_from_arrow(&nanos, 0), stamp(-7));
}
