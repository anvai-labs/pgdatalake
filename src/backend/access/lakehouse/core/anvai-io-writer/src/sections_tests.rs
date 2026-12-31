//! What every file of ours carries, by whichever way it is written: bounds and
//! NULL counts of every column chunk, and both page indexes (05e, W1).

use super::*;
use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int32Array, Int64Array, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::statistics::Statistics;
use std::io::{Seek, SeekFrom};
use std::sync::Arc;

const GROUP: usize = 1_000;
const ROWS: usize = 4 * GROUP + 250;

/// A column of each type the writer takes, with a NULL in every seventh row.
fn columns() -> Vec<(&'static str, ArrayRef)> {
    let mut all = number_columns();
    all.extend(time_columns());
    all.extend(decimal_columns());
    all.extend(byte_columns());
    all
}

/// Whether a row of the fixture holds a value: every seventh is NULL.
fn live(i: usize) -> bool {
    !i.is_multiple_of(7)
}

/// The Boolean, the whole numbers and the floats.
fn number_columns() -> Vec<(&'static str, ArrayRef)> {
    vec![
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                (0..ROWS).map(|i| live(i).then_some(i % 3 == 0)),
            )) as ArrayRef,
        ),
        (
            "i32",
            Arc::new(Int32Array::from_iter((0..ROWS).map(|i| {
                live(i).then_some(match i {
                    1 => i32::MIN,
                    2 => i32::MAX,
                    _ => i32::try_from(i % 2000).unwrap() - 1000,
                })
            }))) as ArrayRef,
        ),
        (
            "i64",
            Arc::new(Int64Array::from_iter((0..ROWS).map(|i| {
                live(i).then_some(match i {
                    1 => i64::MIN,
                    2 => i64::MAX,
                    _ => i64::try_from(i).unwrap() * 1_000_003_007 - 500_000_000_000,
                })
            }))) as ArrayRef,
        ),
        (
            "f32",
            Arc::new(Float32Array::from_iter((0..ROWS).map(|i| {
                live(i).then(|| f32::from(i16::try_from(i % 1000).unwrap() - 500) / 8.0)
            }))) as ArrayRef,
        ),
        (
            "f64",
            Arc::new(Float64Array::from_iter((0..ROWS).map(|i| {
                live(i).then(|| f64::from(i16::try_from(i % 1000).unwrap() - 500) / 8.0)
            }))) as ArrayRef,
        ),
        (
            "special",
            Arc::new(Float64Array::from_iter((0..ROWS).map(|i| {
                (!(i + 1).is_multiple_of(8)).then(|| {
                    [
                        f64::NAN,
                        -0.0,
                        0.0,
                        f64::NEG_INFINITY,
                        f64::INFINITY,
                        2.5,
                        -3.5,
                    ][i % 8]
                })
            }))) as ArrayRef,
        ),
        (
            "only_nan",
            Arc::new(Float64Array::from_iter(
                (0..ROWS).map(|i| live(i).then_some(f64::NAN)),
            )) as ArrayRef,
        ),
    ]
}

/// The dates, times and timestamps.
fn time_columns() -> Vec<(&'static str, ArrayRef)> {
    vec![
        (
            "day",
            Arc::new(Date32Array::from_iter((0..ROWS).map(|i| {
                live(i).then_some(i32::try_from(i % 40_000).unwrap() - 20_000)
            }))) as ArrayRef,
        ),
        (
            "time",
            Arc::new(Time64MicrosecondArray::from_iter((0..ROWS).map(|i| {
                live(i).then_some(i64::try_from(i % 86_400).unwrap() * 1_000_000)
            }))) as ArrayRef,
        ),
        (
            "moment",
            Arc::new(TimestampMicrosecondArray::from_iter((0..ROWS).map(|i| {
                live(i).then_some(i64::try_from(i).unwrap() * 1_000_003 - 5_000_000_000_000)
            }))) as ArrayRef,
        ),
        (
            "utc",
            Arc::new(
                TimestampMicrosecondArray::from_iter(
                    (0..ROWS).map(|i| live(i).then_some(i64::try_from(i).unwrap() * 60_000_007)),
                )
                .with_timezone("UTC"),
            ) as ArrayRef,
        ),
    ]
}

/// The decimals of each stored width.
fn decimal_columns() -> Vec<(&'static str, ArrayRef)> {
    let at = |i: usize| i as i128 * 1_000_003_007 - 500_000_000_000;
    vec![
        (
            "dec6",
            Arc::new(
                Decimal128Array::from_iter(
                    (0..ROWS).map(|i| live(i).then_some((i % 2000) as i128 - 1000)),
                )
                .with_precision_and_scale(6, 0)
                .unwrap(),
            ) as ArrayRef,
        ),
        (
            "dec18",
            Arc::new(
                Decimal128Array::from_iter((0..ROWS).map(|i| live(i).then_some(at(i) * 1_000)))
                    .with_precision_and_scale(18, 3)
                    .unwrap(),
            ) as ArrayRef,
        ),
        (
            "dec30",
            Arc::new(
                Decimal128Array::from_iter(
                    (0..ROWS)
                        .map(|i| live(i).then_some(((i % 2000) as i128 - 1000) * 10_i128.pow(20))),
                )
                .with_precision_and_scale(30, 3)
                .unwrap(),
            ) as ArrayRef,
        ),
    ]
}

/// The texts, short and long, the bytes and the UUIDs.
fn byte_columns() -> Vec<(&'static str, ArrayRef)> {
    let text =
        |i: usize, pad: usize| live(i).then(|| format!("{:06}{}", i % 1000, "x".repeat(pad)));
    vec![
        (
            "text",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| text(i, 0)))) as ArrayRef,
        ),
        (
            "text64",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| text(i, 58)))) as ArrayRef,
        ),
        (
            "text65",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| text(i, 59)))) as ArrayRef,
        ),
        (
            "long_text",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| text(i, 2_000)))) as ArrayRef,
        ),
        (
            "raw",
            Arc::new(BinaryArray::from_iter(
                (0..ROWS).map(|i| live(i).then(|| vec![i.to_le_bytes()[0]; i % 5])),
            )) as ArrayRef,
        ),
        (
            "uuid",
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    (0..ROWS).map(|i| live(i).then(|| (i as u128 + 1).to_be_bytes())),
                    16,
                )
                .unwrap(),
            ) as ArrayRef,
        ),
    ]
}

fn source() -> RecordBatch {
    let columns = columns();
    let fields = columns
        .iter()
        .enumerate()
        .map(|(c, (name, column))| {
            Field::new(*name, column.data_type().clone(), true).with_metadata(BTreeMap::from([(
                "PARQUET:field_id".to_owned(),
                (c + 1).to_string(),
            )]))
        })
        .collect::<Vec<_>>();
    let arrays = columns.iter().map(|(_, column)| column.clone()).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

/// The least and the greatest value of a column of whole numbers, as stored.
fn whole(group: &RecordBatch, c: usize) -> Option<(i128, i128)> {
    macro_rules! over {
        ($t:ty) => {{
            let column = group.column(c).as_any().downcast_ref::<$t>()?;
            let (mut least, mut most): (Option<i128>, Option<i128>) = (None, None);
            for i in 0..column.len() {
                if column.is_null(i) {
                    continue;
                }
                let value = i128::from(column.value(i));
                least = least.map_or(Some(value), |old: i128| Some(old.min(value)));
                most = most.map_or(Some(value), |old: i128| Some(old.max(value)));
            }
            return Some((least?, most?));
        }};
    }
    match group.column(c).data_type() {
        DataType::Int32 => over!(Int32Array),
        DataType::Int64 => over!(Int64Array),
        DataType::Date32 => over!(Date32Array),
        DataType::Time64(TimeUnit::Microsecond) => over!(Time64MicrosecondArray),
        DataType::Timestamp(TimeUnit::Microsecond, _) => over!(TimestampMicrosecondArray),
        DataType::Decimal128(_, _) => over!(Decimal128Array),
        _ => None,
    }
}

/// Count NaNs but exclude them from mixed-column bounds. For NaNs alone,
/// IEEE 754 total order places negative NaNs below negative infinity and
/// positive NaNs above positive infinity.
fn floats(group: &RecordBatch, c: usize) -> Option<(f64, f64, u64)> {
    let column = group.column(c);
    let mut values = (0..column.len())
        .filter(|&i| !column.is_null(i))
        .map(|i| {
            if let Some(a) = column.as_any().downcast_ref::<Float64Array>() {
                a.value(i)
            } else {
                f64::from(
                    column
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(i),
                )
            }
        })
        .collect::<Vec<_>>();
    let nans = values.iter().filter(|v| v.is_nan()).count();
    let only = nans == values.len();
    values.retain(|v| !v.is_nan() || only);
    let least = values.iter().copied().min_by(f64::total_cmp)?;
    let most = values.iter().copied().max_by(f64::total_cmp)?;
    Some((least, most, u64::try_from(nans).unwrap()))
}

/// `floats` for a column of `f32`, in its own width.
fn singles(group: &RecordBatch, c: usize) -> Option<(f32, f32, u64)> {
    let column = group.column(c);
    let column = column.as_any().downcast_ref::<Float32Array>().unwrap();
    let mut values = (0..column.len())
        .filter(|&i| !column.is_null(i))
        .map(|i| column.value(i))
        .collect::<Vec<_>>();
    let nans = values.iter().filter(|v| v.is_nan()).count();
    let only = nans == values.len();
    values.retain(|v| !v.is_nan() || only);
    let least = values.iter().copied().min_by(f32::total_cmp)?;
    let most = values.iter().copied().max_by(f32::total_cmp)?;
    Some((least, most, u64::try_from(nans).unwrap()))
}

/// The least and greatest non-null Boolean values.
fn flags(group: &RecordBatch, c: usize) -> Option<(bool, bool)> {
    let column = group.column(c).as_any().downcast_ref::<BooleanArray>()?;
    let (mut least, mut most, mut any) = (true, false, false);
    for i in 0..column.len() {
        if !column.is_null(i) {
            any = true;
            least &= column.value(i);
            most |= column.value(i);
        }
    }
    any.then_some((least, most))
}

/// The least and the greatest bytes of a column of texts or bytes.
fn byte_values(group: &RecordBatch, c: usize) -> Option<(Vec<u8>, Vec<u8>)> {
    fn over<'a>(values: impl Iterator<Item = &'a [u8]>) -> Option<(Vec<u8>, Vec<u8>)> {
        let values = values.collect::<Vec<_>>();
        Some((values.iter().min()?.to_vec(), values.iter().max()?.to_vec()))
    }
    let column = group.column(c);
    if let Some(a) = column.as_any().downcast_ref::<StringArray>() {
        return over(
            (0..a.len())
                .filter(|&i| !a.is_null(i))
                .map(|i| a.value(i).as_bytes()),
        );
    }
    if let Some(a) = column.as_any().downcast_ref::<BinaryArray>() {
        return over((0..a.len()).filter(|&i| !a.is_null(i)).map(|i| a.value(i)));
    }
    let a = column.as_any().downcast_ref::<FixedSizeBinaryArray>()?;
    over((0..a.len()).filter(|&i| !a.is_null(i)).map(|i| a.value(i)))
}

/// A decimal stored as bytes: big-endian, two's complement.
fn signed(bytes: &[u8]) -> i128 {
    let fill = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
        0xff
    } else {
        0
    };
    let mut out = [fill; 16];
    let at = out.len() - bytes.len();
    out[at..].copy_from_slice(bytes);
    i128::from_be_bytes(out)
}

/// The bounds a column chunk states against the values of its row group.
fn check_chunk_bounds(
    statistics: &Statistics,
    group: &RecordBatch,
    c: usize,
    name: &str,
    said: &str,
) {
    match statistics {
        Statistics::Boolean(t) => {
            assert_eq!(
                (*t.min_opt().unwrap(), *t.max_opt().unwrap()),
                flags(group, c).unwrap(),
                "{said}"
            );
            assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
        }
        Statistics::Int32(t) => {
            let (least, most) = whole(group, c).unwrap();
            assert_eq!(
                (
                    i128::from(*t.min_opt().unwrap()),
                    i128::from(*t.max_opt().unwrap())
                ),
                (least, most),
                "{said}"
            );
            assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
        }
        Statistics::Int64(t) => {
            let (least, most) = whole(group, c).unwrap();
            assert_eq!(
                (
                    i128::from(*t.min_opt().unwrap()),
                    i128::from(*t.max_opt().unwrap())
                ),
                (least, most),
                "{said}"
            );
            assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
        }
        Statistics::Float(t) => {
            let (least, most, nans) = singles(group, c).unwrap();
            assert_eq!(
                (
                    t.min_opt().unwrap().to_bits(),
                    t.max_opt().unwrap().to_bits()
                ),
                (least.to_bits(), most.to_bits()),
                "{said}"
            );
            assert_eq!(t.nan_count_opt(), Some(nans), "{said}: count of NaN");
            assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
        }
        Statistics::Double(t) => {
            let (least, most, nans) = floats(group, c).unwrap();
            assert_eq!(
                (
                    t.min_opt().unwrap().to_bits(),
                    t.max_opt().unwrap().to_bits()
                ),
                (least.to_bits(), most.to_bits()),
                "{said}"
            );
            assert_eq!(t.nan_count_opt(), Some(nans), "{said}: count of NaN");
            assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
        }
        Statistics::ByteArray(t) => {
            let (least, most) = byte_values(group, c).unwrap();
            let (low, high) = (t.min_bytes_opt().unwrap(), t.max_bytes_opt().unwrap());
            if matches!(name, "text65" | "long_text") {
                // The fixture uses ASCII with an 'x' suffix. Cutting
                // at 64 bytes increments the last byte of the upper bound.
                let mut upper = most[..64].to_vec();
                upper[63] += 1;
                assert_eq!((low, high), (&least[..64], upper.as_slice()), "{said}");
                assert!(!t.min_is_exact() && !t.max_is_exact(), "{said}");
            } else {
                assert_eq!((low, high), (least.as_slice(), most.as_slice()), "{said}");
                assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
            }
        }
        Statistics::FixedLenByteArray(t) => {
            let (low, high) = (t.min_bytes_opt().unwrap(), t.max_bytes_opt().unwrap());
            if matches!(group.column(c).data_type(), DataType::Decimal128(_, _)) {
                let (least, most) = whole(group, c).unwrap();
                assert_eq!((signed(low), signed(high)), (least, most), "{said}");
                assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
            } else {
                let (least, most) = byte_values(group, c).unwrap();
                assert_eq!((low, high), (least.as_slice(), most.as_slice()), "{said}");
                assert!(t.min_is_exact() && t.max_is_exact(), "{said}");
            }
        }
        Statistics::Int96(_) => {
            panic!("{said}: statistics of Int96, a type the writer does not take")
        }
    }
}

/// One file against the rows it holds.
fn check(mut spool: File, rows: &RecordBatch, way: &str) {
    spool.seek(SeekFrom::Start(0)).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(
        spool,
        ArrowReaderOptions::new()
            .with_column_index_policy(PageIndexPolicy::Optional)
            .with_offset_index_policy(PageIndexPolicy::Optional),
    )
    .unwrap();
    let metadata = reader.metadata().clone();
    let schema = rows.schema();
    let mut at = 0;
    for g in 0..metadata.num_row_groups() {
        let count = usize::try_from(metadata.row_group(g).num_rows()).unwrap();
        let group = rows.slice(at, count);
        at += count;
        let index = metadata.page_index_for_row_group(g);
        for c in 0..rows.num_columns() {
            let name = schema.field(c).name();
            let said = format!("{way}, group {g}, column {name}");
            let chunk = metadata.row_group(g).column(c);
            let statistics = chunk.statistics().expect(&said);
            let nulls = group.column(c).null_count() as u64;
            assert_eq!(
                statistics.null_count_opt(),
                Some(nulls),
                "{said}: count of NULLs"
            );
            assert!(
                statistics.min_bytes_opt().is_some() && statistics.max_bytes_opt().is_some(),
                "{said}: no bounds"
            );
            check_chunk_bounds(statistics, &group, c, name, &said);
            let pages = index
                .offset_index(c)
                .unwrap_or_else(|| panic!("{said}: no offset index"))
                .page_locations
                .len();
            let column = index
                .column_index(c)
                .unwrap_or_else(|| panic!("{said}: no column index"));
            assert_eq!(
                usize::try_from(column.num_pages()).unwrap(),
                pages,
                "{said}: pages"
            );
            assert!(pages >= 1, "{said}");
            let counted = column
                .null_counts()
                .unwrap_or_else(|| panic!("{said}: no count of NULLs per page"))
                .iter()
                .map(|&n| u64::try_from(n).unwrap())
                .sum::<u64>();
            assert_eq!(counted, nulls, "{said}: count of NULLs in the pages");
            // The reader takes the bounds of pages for whole numbers only, and
            // only when they agree with those of the column chunk.
            macro_rules! agree {
                ($index:expr, $whole:expr) => {{
                    let least = $index.min_values_iter().flatten().copied().reduce(|a, b| {
                        if b < a {
                            b
                        } else {
                            a
                        }
                    });
                    let most = $index.max_values_iter().flatten().copied().reduce(|a, b| {
                        if b > a {
                            b
                        } else {
                            a
                        }
                    });
                    assert_eq!(
                        (least, most),
                        ($whole.min_opt().copied(), $whole.max_opt().copied()),
                        "{said}: bounds of the pages"
                    );
                }};
            }
            if let (ColumnIndexMetaData::BOOLEAN(i), Statistics::Boolean(t)) = (column, statistics)
            {
                agree!(i, t);
            }
            if let (ColumnIndexMetaData::INT32(i), Statistics::Int32(t)) = (column, statistics) {
                agree!(i, t);
            }
            if let (ColumnIndexMetaData::INT64(i), Statistics::Int64(t)) = (column, statistics) {
                agree!(i, t);
            }
        }
    }
    assert_eq!(at, rows.num_rows());
}

/// What the manifest then says of a file: the counts of every column, and the
/// bounds of whole numbers, floats, dates, times, timestamps and text. Of
/// booleans, decimals and bytes it writes none, as 05e records.
fn check_manifest(stats: &ColumnStats, rows: &RecordBatch) {
    for (c, field) in rows.schema().fields().iter().enumerate() {
        let id = i64::try_from(c + 1).unwrap();
        let name = field.name();
        let lower = stats.lower_bounds.get(&id).map(Vec::as_slice);
        let upper = stats.upper_bounds.get(&id).map(Vec::as_slice);
        assert_eq!(
            stats.value_counts.get(&id),
            Some(&i64::try_from(rows.num_rows()).unwrap()),
            "{name}: count of values"
        );
        assert_eq!(
            stats.null_value_counts.get(&id),
            Some(&i64::try_from(rows.column(c).null_count()).unwrap()),
            "{name}: count of NULLs"
        );
        let pair = |least: Vec<u8>, most: Vec<u8>| (Some(least), Some(most));
        let (want_low, want_high) = match field.data_type() {
            DataType::Boolean
            | DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::Decimal128(_, _) => {
                assert!(
                    lower.is_none() && upper.is_none(),
                    "{name}: bounds that 05e does not list"
                );
                continue;
            }
            DataType::Int32 | DataType::Date32 => {
                let (least, most) = whole(rows, c).unwrap();
                pair(
                    least.to_le_bytes()[..4].to_vec(),
                    most.to_le_bytes()[..4].to_vec(),
                )
            }
            DataType::Int64 | DataType::Time64(_) | DataType::Timestamp(_, _) => {
                let (least, most) = whole(rows, c).unwrap();
                pair(
                    least.to_le_bytes()[..8].to_vec(),
                    most.to_le_bytes()[..8].to_vec(),
                )
            }
            DataType::Float32 => {
                let (least, most, nans) = singles(rows, c).unwrap();
                if nans != 0 && least.is_nan() {
                    (None, None)
                } else {
                    pair(least.to_le_bytes().to_vec(), most.to_le_bytes().to_vec())
                }
            }
            DataType::Float64 => {
                let (least, most, nans) = floats(rows, c).unwrap();
                if nans != 0 && least.is_nan() {
                    (None, None)
                } else {
                    pair(least.to_le_bytes().to_vec(), most.to_le_bytes().to_vec())
                }
            }
            DataType::Utf8 => {
                let (least, most) = byte_values(rows, c).unwrap();
                pair(least, most)
            }
            other => panic!("{name}: a type this check does not know, {other:?}"),
        };
        assert_eq!(
            (lower, upper),
            (want_low.as_deref(), want_high.as_deref()),
            "{name}: bounds in the manifest"
        );
    }
}

fn policy() -> WritePolicy {
    WritePolicy::resolve(r#"{"parquet_row_group_rows":1000}"#, &BTreeMap::new()).unwrap()
}

#[test]
fn every_way_of_writing_leaves_bounds_null_counts_and_page_indexes() {
    let source = source();
    // Groups pushed one by one, as rows that arrive give them.
    let mut writer = GroupWriter::new(source.schema(), policy()).unwrap();
    let mut files = vec![];
    let mut at = 0;
    while at < ROWS {
        let end = (at + GROUP).min(ROWS);
        files.extend(writer.push_group(&source.slice(at, end - at)).unwrap());
        at = end;
    }
    files.extend(writer.finish().unwrap());
    assert_eq!(files.len(), 1, "one file of {ROWS} rows");
    for file in files {
        check_manifest(&file.stats, &source);
        check(file.spool, &source, "groups pushed one by one");
    }
    // A stream of batches.
    let mut files = vec![];
    emit_batches(source.schema(), policy(), [Ok(source.clone())], |f| {
        files.push(f);
        Ok(())
    })
    .unwrap();
    let mut at = 0;
    for file in files {
        check_manifest(&file.stats, &source.slice(at, file.rows));
        check(
            file.spool,
            &source.slice(at, file.rows),
            "a stream of batches",
        );
        at += file.rows;
    }
    assert_eq!(at, ROWS);
    // Standalone Parquet, and the spools of a publication.
    let mut files = vec![];
    emit_parquet(source.schema(), policy(), [Ok(source.clone())], |f| {
        files.push(f);
        Ok(())
    })
    .unwrap();
    let mut at = 0;
    for file in files {
        check(
            file.spool,
            &source.slice(at, file.rows),
            "standalone Parquet",
        );
        at += file.rows;
    }
    assert_eq!(at, ROWS);
    let mut at = 0;
    let inventory = emit_parquet_spools(
        source.schema(),
        policy(),
        [Ok(source.clone())],
        DirectLimits {
            max_files: 4,
            max_file_bytes: 1 << 30,
        },
        |_, file| {
            check(
                file.spool,
                &source.slice(at, file.rows),
                "a publication's spool",
            );
            at += file.rows;
            Ok((String::from("object"), [0; 32]))
        },
    )
    .unwrap();
    assert_eq!(at, ROWS);
    assert_eq!(inventory.rows(), ROWS as u64);
}
