//! PostgreSQL column views live for one pull. Count additional storage,
//! including the descriptors for every projected occurrence. Arrow backing
//! and the live index already belong to the retained batch.
use super::PgDatalakeBatchColumn;
use crate::parquet::column_budget;
use arrow::array::ArrayRef;
use std::alloc::Layout;

fn required(columns: &[ArrayRef]) -> Option<usize> {
    let descriptors = Layout::array::<PgDatalakeBatchColumn>(columns.len()).ok()?;
    column_budget::required(columns, 0..columns.len())?.checked_add(descriptors.size())
}

pub(super) fn admit(columns: &[ArrayRef], limit: usize) -> Result<(), String> {
    let bytes = required(columns).ok_or("view size unknown or too large")?;
    if bytes > limit {
        return Err(format!("view needs {bytes} bytes, limit {limit}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::{BatchColumnView, BatchSpan, ColumnData, ParquetRows};
    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, FixedSizeBinaryArray,
        Float32Array, Float64Array, Int32Array, Int64Array, LargeBinaryArray,
        Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt32Array,
    };
    use arrow::array::{Decimal128Array, LargeStringArray, StringArray};
    use arrow::datatypes::{DataType, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    #[test]
    fn funded_views_match_allocated_capacities_on_both_decimal_paths() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![1., 2.])),
            Arc::new(Date64Array::from(vec![1, 2])),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Float32Array::from(vec![1., 2.])),
            Arc::new(Date32Array::from(vec![1, 2])),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[1; 16], [2; 16]].into_iter()).unwrap()),
            Arc::new(Time64MicrosecondArray::from(vec![1, 2])),
            Arc::new(Time64NanosecondArray::from(vec![1, 2])),
            Arc::new(Time32SecondArray::from(vec![1, 2])),
            Arc::new(Time32MillisecondArray::from(vec![1, 2])),
            Arc::new(TimestampSecondArray::from(vec![1, 2])),
            Arc::new(TimestampMillisecondArray::from(vec![1, 2])),
            Arc::new(TimestampMicrosecondArray::from(vec![1, 2])),
            Arc::new(TimestampNanosecondArray::from(vec![1, 2])),
            Arc::new(BinaryArray::from(vec![b"a\0b".as_slice(), b""])),
            Arc::new(LargeBinaryArray::from(vec![b"abc".as_slice(), b"d"])),
            Arc::new(StringArray::from(vec![Some("prefix"), None, Some("é")]).slice(1, 2)),
            Arc::new(LargeStringArray::from(vec!["", "exact"])),
            Arc::new(
                Decimal128Array::from(vec![Some(45), None])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(-1), Some(i128::from(i64::MAX) + 1)])
                    .with_precision_and_scale(38, 21)
                    .unwrap(),
            ),
        ];
        for column in columns {
            let batch = RecordBatch::try_from_iter([("c", column.clone())]).unwrap();
            let views = ParquetRows::batch_columns(&batch, 0..1, &[], &[0, 1]).unwrap();
            let v = &views[0];
            let borrowed = matches!(
                column.data_type(),
                DataType::Int64
                    | DataType::Float64
                    | DataType::Date64
                    | DataType::Int32
                    | DataType::Float32
                    | DataType::Date32
                    | DataType::FixedSizeBinary(16)
                    | DataType::Time64(TimeUnit::Microsecond)
            );
            let mut measured = views.capacity() * size_of::<BatchColumnView>()
                + size_of::<PgDatalakeBatchColumn>()
                + v.nulls.capacity();
            measured += match &v.data {
                ColumnData::Bool(values) => values.capacity(),
                ColumnData::Int64(values)
                | ColumnData::TimestampUs(values)
                | ColumnData::Date32(values)
                | ColumnData::Time64Us(values)
                | ColumnData::Decimal64 {
                    unscaled: values, ..
                } if !borrowed => values.inner().capacity(),
                ColumnData::Float64(values) if !borrowed => values.inner().capacity(),
                ColumnData::Int32(values) | ColumnData::Date32Days(values) if !borrowed => {
                    values.inner().capacity()
                }
                ColumnData::Float32(values) if !borrowed => values.inner().capacity(),
                ColumnData::Text(spans) | ColumnData::Bytes(spans) => {
                    spans.capacity() * size_of::<BatchSpan>()
                }
                // The bound is for either form of a decimal. This one is the
                // array's own buffer, and would have room for the other.
                ColumnData::Decimal128 { .. } => 2 * size_of::<i64>(),
                ColumnData::Rendered { spans, text } => {
                    spans.capacity() * size_of::<BatchSpan>()
                        + text.capacity() * size_of::<String>()
                        + text.iter().map(String::capacity).sum::<usize>()
                }
                _ => 0,
            };
            assert_eq!(
                required(batch.columns()),
                Some(measured),
                "{:?}",
                column.data_type()
            );
            assert!(admit(batch.columns(), measured).is_ok());
            assert!(admit(batch.columns(), measured - 1).is_err());
        }
    }

    #[test]
    fn unknown_renderers_are_refused() {
        let batch =
            RecordBatch::try_from_iter([("c", Arc::new(UInt32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(admit(batch.columns(), usize::MAX).is_err());
    }

    const SKIP: u8 = 5;
    const ROWS: u8 = 40;

    /// Whether a row of the fixture holds a value; the others are NULL.
    fn some(value: u8) -> bool {
        value % 7 != 3
    }

    /// The fixture's numbers stand on both sides of zero.
    fn signed(value: u8) -> i32 {
        i32::from(value) - 20
    }

    /// The text of the value in a row of the fixture.
    type TextOfRow = Box<dyn Fn(u8) -> String>;

    /// One column of every kind the conversion takes, each with the text of
    /// the value in a row.
    fn columns_of_every_kind() -> [(ArrayRef, TextOfRow); 19] {
        use arrow::array::*;
        macro_rules! column {
            ($array:ty, $value:expr, $text:expr) => {
                (
                    Arc::new(
                        (0..SKIP + ROWS)
                            .map(|value| some(value).then(|| $value(value)))
                            .collect::<$array>(),
                    ) as ArrayRef,
                    Box::new($text) as Box<dyn Fn(u8) -> String>,
                )
            };
        }
        // Numbers on both sides of zero, texts longer than a length byte holds,
        // with blanks at both ends, both cases, control and wide characters.
        let number = |value: u8| signed(value).to_string();
        let second = |value: u8| match value {
            0..=19 => format!("1969-12-31 23:59:{:02}.000000+00", value + 40),
            _ => format!("1970-01-01 00:00:{:02}.000000+00", value - 20),
        };
        let day = |value: u8| match value {
            0..=19 => format!("1969-12-{:02}", value + 12),
            _ => format!("1970-01-{:02}", value - 19),
        };
        let word = |value: u8| format!(" \t{} \r\n ", format!("vÉV\u{1}{value}").repeat(200));
        let bytes = |value: u8| [&[value, 0, 1][..], &[255; 300]].concat();
        let hex = |value: u8| format!("\\x{value:02x}0001{}", "ff".repeat(300));
        // One value too wide for the fast form, or none.
        let decimal = |wide: Option<u8>| {
            let unscaled = move |value: u8| {
                i128::from(signed(value)) - wide.map_or(0, |w| i128::from(w == value) << 64)
            };
            let (array, text) = column!(Decimal128Array, unscaled, move |value| {
                let sign = if unscaled(value) < 0 { "-" } else { "" };
                let digits = format!("{:03}", unscaled(value).unsigned_abs());
                let (whole, rest) = digits.split_at(digits.len() - 2);
                format!("{sign}{whole}.{rest}")
            });
            let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let array = array.clone().with_precision_and_scale(38, 2).unwrap();
            (Arc::new(array) as ArrayRef, text)
        };
        let uuids = (0..SKIP + ROWS).map(|value| some(value).then_some([value; 16]));
        let uuids = FixedSizeBinaryArray::try_from_sparse_iter_with_size(uuids, 16).unwrap();
        let uuid = |value: u8| {
            let two = format!("{value:02x}{value:02x}");
            format!("{two}{two}-{two}-{two}-{two}-{two}{two}{two}")
        };
        let long = |value: u8| i64::from(signed(value));
        [
            column!(BooleanArray, |value| value & 1 == 0, |value: u8| {
                ["t", "f"][usize::from(value & 1)].into()
            }),
            column!(Int32Array, signed, number),
            column!(Int64Array, long, number),
            column!(Float32Array, |value| f32::from(value) - 20.0, number),
            column!(Float64Array, |value| f64::from(value) - 20.0, number),
            column!(Date32Array, signed, day),
            column!(TimestampSecondArray, long, second),
            column!(
                TimestampMillisecondArray,
                |value| long(value) * 1_000,
                second
            ),
            column!(
                TimestampMicrosecondArray,
                |value| long(value) * 1_000_000,
                second
            ),
            column!(
                TimestampNanosecondArray,
                |value| long(value) * 1_000_000_000,
                second
            ),
            column!(
                Time64MicrosecondArray,
                |value| i64::from(value) * 1_000_000,
                |value| format!("00:00:{value:02}.000000")
            ),
            column!(StringArray, word, word),
            column!(LargeStringArray, word, word),
            column!(BinaryArray, bytes, hex),
            column!(LargeBinaryArray, bytes, hex),
            (Arc::new(uuids) as ArrayRef, Box::new(uuid)),
            decimal(None),
            decimal(Some(35)),
            decimal(Some(36)),
        ]
    }

    /// Few live rows take another pass than many. Both must give every live
    /// row the value that went in, or its NULL, out of a sliced array too.
    #[test]
    fn a_batch_converts_to_the_values_that_went_in() {
        use arrow::array::*;
        let columns = columns_of_every_kind();
        let every: Vec<u32> = (0..u32::from(ROWS)).collect();
        for (column, text) in columns {
            let kind = column.data_type().clone();
            let sliced = column.slice(SKIP.into(), ROWS.into());
            let batch = RecordBatch::try_from_iter([("c", sliced)]).unwrap();
            // Below a quarter of the rows, with NULLs among them, at it, and all.
            for live in [
                &[2, 3, 5, 30][..],
                &[3, 4, 5, 9, 10, 11, 12, 30, 31, 39],
                &every,
            ] {
                let views = ParquetRows::batch_columns(&batch, 0..1, &["c".into()], live).unwrap();
                for row in live.iter().map(|&row| row as usize) {
                    let value = SKIP + u8::try_from(row).unwrap();
                    // SAFETY: `batch` keeps the arrays the view leads into.
                    let got = (views[0].nulls[row] == 0)
                        .then(|| unsafe { super::super::render_batch_cell(&views[0], row) });
                    let got = got.map(|text| text.into_string().unwrap());
                    assert_eq!(got, some(value).then(|| text(value)), "{kind} row {row}");
                    // Its text form wraps to 32 bits. PostgreSQL reads the number.
                    if kind == DataType::Date32 && some(value) {
                        assert_eq!(views[0].i32s()[row], signed(value));
                    }
                }
            }
        }
    }

    /// Numbers at the ends of each type, and the number PostgreSQL reads for
    /// each.
    fn numbers_at_the_ends_of_each_type() -> [(ArrayRef, Vec<i64>); 7] {
        use arrow::array::*;
        [
            (
                Arc::new(Int32Array::from(vec![i32::MIN, -1, 65_536, i32::MAX])),
                vec![i32::MIN.into(), -1, 65_536, i32::MAX.into()],
            ),
            (
                Arc::new(Int64Array::from(vec![i64::MIN, -1, 1 << 32, i64::MAX])),
                vec![i64::MIN, -1, 1 << 32, i64::MAX],
            ),
            (
                Arc::new(Date32Array::from(vec![i32::MIN, -1, 65_536, i32::MAX])),
                vec![i32::MIN.into(), -1, 65_536, i32::MAX.into()],
            ),
            (
                // Each scaled kind takes the values whose product still fits.
                Arc::new(TimestampSecondArray::from(vec![
                    i64::MIN / 1_000_000,
                    -1,
                    1,
                    i64::MAX / 1_000_000,
                ])),
                vec![
                    (i64::MIN / 1_000_000) * 1_000_000,
                    -1_000_000,
                    1_000_000,
                    (i64::MAX / 1_000_000) * 1_000_000,
                ],
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![
                    i64::MIN / 1_000,
                    -1_001,
                    7,
                    i64::MAX / 1_000,
                ])),
                vec![
                    (i64::MIN / 1_000) * 1_000,
                    -1_001_000,
                    7_000,
                    (i64::MAX / 1_000) * 1_000,
                ],
            ),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![
                    i64::MIN,
                    -1,
                    7,
                    i64::MAX,
                ])),
                vec![i64::MIN, -1, 7, i64::MAX],
            ),
            // Digits below a microsecond are cut off, toward zero.
            (
                Arc::new(TimestampNanosecondArray::from(vec![
                    i64::MIN,
                    -1_999,
                    1_234_567_999,
                    i64::MAX,
                ])),
                vec![i64::MIN / 1_000, -1, 1_234_567, i64::MAX / 1_000],
            ),
        ]
    }

    /// The integers of a column, in the width it holds them.
    fn integers(view: &BatchColumnView) -> Vec<i64> {
        let narrow = view.i32s().iter().copied().map(i64::from);
        view.i64s().iter().copied().chain(narrow).collect()
    }

    /// The numbers PostgreSQL reads at the ends of each type and below its
    /// unit, with every row live and with one row in many.
    #[test]
    fn a_batch_converts_the_ends_of_each_type() {
        use arrow::array::*;
        let numbers = numbers_at_the_ends_of_each_type();
        // Alone, each row is less than a quarter of the batch only when the
        // batch is longer: repeat the values.
        let sparse = |array: &ArrayRef| {
            let parts = [array.as_ref(); 8];
            arrow::compute::concat(&parts).unwrap()
        };
        let convert = |column: ArrayRef, live: &[u32]| {
            let batch = RecordBatch::try_from_iter([("c", column)]).unwrap();
            ParquetRows::batch_columns(&batch, 0..1, &["c".into()], live)
                .map(|mut views| (views.remove(0), batch))
        };
        for (array, want) in numbers {
            let (all, _batch) = convert(array.clone(), &[0, 1, 2, 3]).unwrap();
            assert_eq!(integers(&all), want, "{}", array.data_type());
            for (row, want) in (0_u32..).zip(want) {
                let (one, _batch) = convert(sparse(&array), &[row]).unwrap();
                let got = integers(&one)[row as usize];
                assert_eq!(got, want, "{} row {row}", array.data_type());
            }
        }

        let small = [f32::MIN, -0.0, 0.1, f32::MAX, f32::INFINITY, f32::NAN];
        let wide = [f64::MIN, -0.0, 0.1, f64::MAX, f64::INFINITY, f64::NAN];
        let bits = |values: &[f64]| values.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
        let every = [0, 1, 2, 3, 4, 5];
        let (got, _batch) = convert(Arc::new(Float32Array::from(small.to_vec())), &every).unwrap();
        let stored = |values: &[f32]| values.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
        assert_eq!(stored(got.f32s()), stored(&small));
        let (got, _batch) = convert(Arc::new(Float64Array::from(wide.to_vec())), &every).unwrap();
        assert_eq!(bits(got.f64s()), bits(&wide));

        // The ends of the fast decimal form, and one step beyond each.
        let ends = [i64::MIN, i64::MAX].map(i128::from);
        let decimal = |values: [i128; 2]| {
            let array = Decimal128Array::from(values.to_vec());
            Arc::new(array.with_precision_and_scale(38, 0).unwrap()) as ArrayRef
        };
        let (fast, _batch) = convert(decimal(ends), &[0, 1]).unwrap();
        assert_eq!(fast.i64s(), [i64::MIN, i64::MAX]);
        let beyond = [ends[0] - 1, ends[1] + 1];
        let (wide, _batch) = convert(decimal(beyond), &[0, 1]).unwrap();
        assert_eq!(wide.i128s(), beyond);

        // A text longer than two length bytes, and a NUL wherever it stands.
        let long = "é".repeat(40_000);
        let (got, _batch) = convert(Arc::new(StringArray::from(vec![&*long])), &[0]).unwrap();
        assert_eq!(super::super::text_at(&got, 0), long);
        for bad in ["\0", "\0ab", "a\0b", "ab\0"] {
            for column in [
                Arc::new(StringArray::from(vec![bad])) as ArrayRef,
                Arc::new(LargeStringArray::from(vec![bad])),
            ] {
                assert!(convert(column, &[0]).is_err(), "{bad:?}");
            }
        }
    }
}
