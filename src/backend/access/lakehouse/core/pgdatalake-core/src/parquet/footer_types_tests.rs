//! A Parquet DATE column is in days, whatever its embedded Arrow schema says.

use super::{BatchKind, Bytes, CellValue, ParquetRows, RowDeletes};
use crate::cache::BlockCache;
use crate::storage::StorageIo;
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::encode_arrow_schema;
use parquet::basic::{Compression, ConvertedType, LogicalType, Repetition, Type as Physical};
use parquet::data_type::{Int32Type, Int64Type};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type as ParquetType;
use std::path::Path;
use std::sync::Arc;

/// The `ARROW:schema` entry that the library writes beside a date64 column and
/// an integer one. It names `d` as holding milliseconds.
fn hint() -> String {
    let schema = Schema::new(vec![
        Field::new("d", DataType::Date64, true),
        Field::new("k", DataType::Int64, true),
    ]);
    encode_arrow_schema(&schema)
}

/// A file whose `d` is a Parquet DATE in days and whose Arrow schema says
/// date64: one group for each slice of days, in pages of `page_rows` rows. With
/// `pages` it has page indexes, without them only the statistics of its groups.
fn write(dir: &Path, key: &str, groups: &[&[i32]], page_rows: usize, pages: bool) {
    let day = ParquetType::primitive_type_builder("d", Physical::INT32)
        .with_logical_type(Some(LogicalType::Date))
        .with_repetition(Repetition::OPTIONAL)
        .with_converted_type(ConvertedType::DATE)
        .build()
        .unwrap();
    let count = ParquetType::primitive_type_builder("k", Physical::INT64)
        .with_repetition(Repetition::OPTIONAL)
        .build()
        .unwrap();
    let schema = ParquetType::group_type_builder("arrow_schema")
        .with_fields(vec![Arc::new(day), Arc::new(count)])
        .build()
        .unwrap();
    let statistics = if pages {
        EnabledStatistics::Page
    } else {
        EnabledStatistics::Chunk
    };
    let properties = WriterProperties::builder()
        .set_statistics_enabled(statistics)
        .set_key_value_metadata(Some(vec![KeyValue {
            key: "ARROW:schema".into(),
            value: Some(hint()),
        }]))
        .set_max_row_group_row_count(Some(groups[0].len()))
        .set_write_batch_size(page_rows)
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(page_rows)
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    let file = std::fs::File::create(dir.join(key)).unwrap();
    let mut writer =
        SerializedFileWriter::new(file, Arc::new(schema), Arc::new(properties)).unwrap();
    let mut row = 0_i64;
    for days in groups {
        let defined = vec![1_i16; days.len()];
        let keys: Vec<i64> = (row..row + i64::try_from(days.len()).unwrap()).collect();
        row += i64::try_from(days.len()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int32Type>()
            .write_batch(days, Some(&defined), None)
            .unwrap();
        column.close().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<Int64Type>()
            .write_batch(&keys, Some(&defined), None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    writer.close().unwrap();
}

fn origin(dir: &Path) -> StorageIo {
    crate::storage::test_allow_local_stores();
    let location = crate::storage::parse_location(&format!("file://{}", dir.display())).unwrap();
    StorageIo::open(&location, None).unwrap()
}

const SMALL: [&[i32]; 2] = [&[0, 7, 14, 21], &[700, 707, 714, 721]];
const DAYS: [i64; 8] = [0, 7, 14, 21, 700, 707, 714, 721];
const DATES: [&str; 8] = [
    "1970-01-01",
    "1970-01-08",
    "1970-01-15",
    "1970-01-22",
    "1971-12-02",
    "1971-12-09",
    "1971-12-16",
    "1971-12-23",
];

/// The kind of the column, and of each row it returns its day and its key.
fn read(
    io: &StorageIo,
    key: &str,
    predicate: Option<&ScanPredicate>,
) -> (Option<BatchKind>, Vec<(i64, i64)>) {
    let cache: &'static BlockCache = Box::leak(Box::new(BlockCache::new(0)));
    let mut rows = ParquetRows::open_internal(
        io,
        key,
        &["d", "k"],
        RowDeletes::default(),
        predicate,
        cache,
        None,
    )
    .unwrap();
    let mut kind = None;
    let mut found = vec![];
    while let Some(view) = rows.next_batch().unwrap() {
        for &index in &view.live_idx {
            let at = index as usize;
            kind = Some(view.cols[0].kind());
            assert_eq!(view.cols[0].nulls[at], 0);
            found.push((i64::from(view.cols[0].i32s()[at]), view.cols[1].i64s()[at]));
        }
    }
    (kind, found)
}

fn condition(operator: &str, value: i64) -> ScanPredicate {
    let field = "d".to_owned();
    let value = serde_json::json!(value);
    match operator {
        "=" => ScanPredicate::Eq { field, value },
        "<" => ScanPredicate::Lt { field, value },
        ">" => ScanPredicate::Gt { field, value },
        other => panic!("no such operator, {other}"),
    }
}

/// The same condition with its day in the form the reader gives a date.
fn day_condition(operator: &str, day: i64) -> ScanPredicate {
    let (field, value) = ("d".to_owned(), serde_json::json!({ "date": day }));
    match operator {
        "=" => ScanPredicate::Eq { field, value },
        "<" => ScanPredicate::Lt { field, value },
        ">" => ScanPredicate::Gt { field, value },
        other => panic!("no such operator, {other}"),
    }
}

#[test]
fn a_date_column_is_in_days_whatever_its_arrow_schema_says() {
    let dir = tempfile::tempdir().unwrap();
    let paged_days: Vec<i32> = (0..1_000).collect();
    write(dir.path(), "small.parquet", &SMALL, 1_024, true);
    write(dir.path(), "paged.parquet", &[&paged_days], 200, true);
    let io = origin(dir.path());
    // The file carries the hint, and a reader that takes it sees milliseconds.
    let footer = std::fs::read(dir.path().join("small.parquet")).unwrap();
    let taken = ArrowReaderMetadata::load(&Bytes::from(footer), ArrowReaderOptions::new()).unwrap();
    assert_eq!(taken.schema().field(0).data_type(), &DataType::Date64);

    // An ordinary read. With a condition on the day, the groups whose
    // statistics in days exclude it are left out: the second group.
    let whole: Vec<(i64, i64)> = DAYS.into_iter().zip(0..8).collect();
    let first: Vec<(i64, i64)> = DAYS[..4].iter().copied().zip(0..4).collect();
    assert_eq!(
        read(&io, "small.parquet", None),
        (Some(BatchKind::Date32Days), whole)
    );
    for predicate in [condition("=", 7), condition("<", 600)] {
        assert_eq!(
            read(&io, "small.parquet", Some(&predicate)),
            (Some(BatchKind::Date32Days), first.clone())
        );
    }
    // A condition in the scale of milliseconds: no day is that large.
    assert_eq!(
        read(&io, "small.parquet", Some(&condition(">", 604_800_000))),
        (None, vec![])
    );

    // A file of many pages, whole and with its pages left out.
    let (kind, found) = read(&io, "paged.parquet", None);
    assert_eq!((kind, found.len()), (Some(BatchKind::Date32Days), 1_000));
    assert!(found.iter().all(|(day, key)| day == key));
    let (kind, found) = read(&io, "paged.parquet", Some(&condition("<", 5)));
    assert_eq!(kind, Some(BatchKind::Date32Days));
    assert!(
        !found.is_empty() && found.len() < 1_000,
        "{} pages read",
        found.len()
    );
    assert!(found.iter().all(|(day, key)| day == key));
}

#[test]
fn a_declared_length_preserves_days_on_the_main_reader() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "small.parquet", &SMALL, 1_024, false);
    let length = std::fs::metadata(dir.path().join("small.parquet"))
        .unwrap()
        .len();
    let io = origin(dir.path()).with_declared_len(length);
    let expected = DAYS.into_iter().zip(0..8).collect();
    assert_eq!(
        read(&io, "small.parquet", None),
        (Some(BatchKind::Date32Days), expected)
    );
}

#[test]
fn a_continued_group_decodes_days_with_its_own_reader() {
    use super::pos_delete_applicability_tests::RangeFixture;

    let dir = tempfile::tempdir().unwrap();
    let days: Vec<i32> = (0..2_048).collect();
    write(
        dir.path(),
        "groups.parquet",
        &[&days[..1_024], &days[1_024..]],
        1_024,
        false,
    );
    let bytes = Bytes::from(std::fs::read(dir.path().join("groups.parquet")).unwrap());
    let metadata = super::file_reader(bytes.clone()).unwrap();
    let second = metadata.metadata().row_group(1);
    let (start, _) = second.column(0).byte_range();
    let (last, len) = second.column(1).byte_range();
    let span = usize::try_from(start).unwrap()..usize::try_from(last + len).unwrap();
    let fixture = RangeFixture::new(bytes.to_vec());
    let mut io = fixture.io.clone();
    io.read_coalescing = true;
    let (kind, found) = read(&io, "data", None);
    assert_eq!(kind, Some(BatchKind::Date32Days));
    assert!(found.into_iter().eq((0..2_048).map(|day| (day, day))));
    // Only the continued reader combines both chunks of the second group.
    assert!(fixture.ranges().contains(&span));
}

/// A wide legacy timestamp needs microseconds even when the same file
/// advertises Date64 for the adjacent Parquet DATE.
#[test]
fn mixed_int96_and_date_keep_independent_units() {
    use parquet::data_type::{Int96, Int96Type};
    let schema = parquet::schema::parser::parse_message_type(
        "message mixed { OPTIONAL INT32 d (DATE); OPTIONAL INT96 k; }",
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue {
            key: "ARROW:schema".into(),
            value: Some(hint()),
        }]))
        .build();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.parquet");
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(&path).unwrap(),
        Arc::new(schema),
        Arc::new(props),
    )
    .unwrap();
    let days = [-719_162_i32, 0, 193_579, 2_932_896];
    let timestamps = days.map(|day| {
        let mut value = Int96::new();
        value.set_data(123_456_000, 0, u32::try_from(day + 2_440_588).unwrap());
        value
    });
    let mut group = writer.next_row_group().unwrap();
    let mut d = group.next_column().unwrap().unwrap();
    d.typed::<Int32Type>()
        .write_batch(&days, Some(&[1; 4]), None)
        .unwrap();
    d.close().unwrap();
    let mut k = group.next_column().unwrap().unwrap();
    k.typed::<Int96Type>()
        .write_batch(&timestamps, Some(&[1; 4]), None)
        .unwrap();
    k.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let expected = days.map(|day| {
        let day = i64::from(day);
        (day, day * 86_400_000_000 + 123_456)
    });
    let bytes = std::fs::read(&path).unwrap();
    let pin = super::DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    let mut direct = super::DirectParquet::open(
        bytes,
        pin,
        &["d", "k"],
        super::DecodeBatchRows::default(),
        crate::storage::ReadCancellation::default(),
    )
    .unwrap();
    let batch = direct.next().unwrap().unwrap();
    assert_eq!(batch.column(0).data_type(), &DataType::Date32);
    let times = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(times.values().as_ref(), expected.map(|(_, us)| us));
    for coalesce in [false, true] {
        let mut io = origin(dir.path()).with_declared_len(path.metadata().unwrap().len());
        io.read_coalescing = coalesce;
        let (kind, pairs) = read(&io, "mixed.parquet", None);
        assert_eq!(kind, Some(BatchKind::Date32Days));
        assert_eq!(pairs, expected);
        let mut rows =
            ParquetRows::open_eager_with_field_ids(&io, "mixed.parquet", None, false).unwrap();
        for (_, us) in expected {
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(1), CellValue::TimestampMicros(us));
        }
        assert!(!rows.advance().unwrap());
    }
}

#[test]
fn projecting_past_repeated_and_null_int96_preserves_scalar_fields() {
    use parquet::data_type::{Int96, Int96Type};
    let schema = parquet::schema::parser::parse_message_type(
        "message mixed { REPEATED INT96 times; REQUIRED INT96 ts; REQUIRED INT32 id; }",
    )
    .unwrap();
    let mut roots = schema.get_fields().to_vec();
    let unknown = ParquetType::primitive_type_builder("unknown", Physical::INT96)
        .with_repetition(Repetition::OPTIONAL)
        .with_logical_type(Some(LogicalType::Unknown))
        .build()
        .unwrap();
    roots.push(Arc::new(unknown));
    let schema = ParquetType::group_type_builder("mixed")
        .with_fields(roots)
        .build()
        .unwrap();
    let mut writer = SerializedFileWriter::new(
        Vec::new(),
        Arc::new(schema),
        Arc::new(WriterProperties::default()),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut epoch = Int96::new();
    epoch.set_data(0, 0, 2_440_588);
    let mut list = group.next_column().unwrap().unwrap();
    list.typed::<Int96Type>()
        .write_batch(&[epoch; 3], Some(&[1; 3]), Some(&[0, 1, 0]))
        .unwrap();
    list.close().unwrap();
    let mut ts = group.next_column().unwrap().unwrap();
    ts.typed::<Int96Type>()
        .write_batch(&[epoch; 2], None, None)
        .unwrap();
    ts.close().unwrap();
    let mut ids = group.next_column().unwrap().unwrap();
    ids.typed::<Int32Type>()
        .write_batch(&[10, 20], None, None)
        .unwrap();
    ids.close().unwrap();
    let mut nulls = group.next_column().unwrap().unwrap();
    nulls
        .typed::<Int96Type>()
        .write_batch(&[], Some(&[0, 0]), None)
        .unwrap();
    nulls.close().unwrap();
    group.close().unwrap();
    let bytes = writer.into_inner().unwrap();
    let pin = super::DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    let mut direct = super::DirectParquet::open(
        bytes,
        pin,
        &["id", "ts"],
        super::DecodeBatchRows::default(),
        crate::storage::ReadCancellation::default(),
    )
    .unwrap();
    let batch = direct.next().unwrap().unwrap();
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int32Array>()
        .unwrap();
    assert_eq!(ids.values().as_ref(), &[10, 20]);
    assert_eq!(
        batch.column(1).data_type(),
        &DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)
    );
}

/// A condition that leaves one group has that group's columns read in one request.
#[test]
fn a_coalesced_read_does_too() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "small.parquet", &SMALL, 1_024, true);
    let mut io = origin(dir.path());
    io.read_coalescing = true;
    // One group is left by the condition: its columns come in one read.
    let first: Vec<(i64, i64)> = DAYS[..4].iter().copied().zip(0..4).collect();
    assert_eq!(
        read(&io, "small.parquet", Some(&condition("=", 7))),
        (Some(BatchKind::Date32Days), first)
    );
}

/// A large group whose rows that match come in few runs has its other columns
/// read for those rows alone, by a second decoder beside the first: with page
/// indexes, where pages may be left out first, and without them.
#[test]
fn a_group_read_by_selection_does_too() {
    let dir = tempfile::tempdir().unwrap();
    let days: Vec<i32> = (0..2 * 8_192).collect();
    let groups: [&[i32]; 2] = [&days[..8_192], &days[8_192..]];
    write(dir.path(), "indexed.parquet", &groups, 1_024, true);
    write(dir.path(), "plain.parquet", &groups, 1_024, false);
    let io = origin(dir.path());
    for key in ["indexed.parquet", "plain.parquet"] {
        for predicate in [
            day_condition("=", 7),
            day_condition("=", 12_000),
            day_condition("<", 5),
        ] {
            let (kind, found) = read(&io, key, Some(&predicate));
            assert_eq!(kind, Some(BatchKind::Date32Days), "{key} {predicate:?}");
            assert!(
                !found.is_empty() && found.len() < 8_192,
                "{key} {predicate:?}: {} rows",
                found.len()
            );
            assert!(found.iter().all(|(day, at)| day == at));
        }
    }
}

/// The reader of delete files gives the date itself.
#[test]
fn a_delete_file_gives_its_date() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "small.parquet", &SMALL, 1_024, true);
    let io = origin(dir.path());
    let mut rows =
        ParquetRows::open_eager_with_field_ids(&io, "small.parquet", None, false).unwrap();
    for date in DATES {
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str(date.into()));
    }
    assert!(!rows.advance().unwrap());
}

/// The row interface gives the date itself.
#[test]
fn a_date_column_gives_its_date() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "small.parquet", &SMALL, 1_024, true);
    let io = origin(dir.path());
    let mut rows = ParquetRows::open(&io, "small.parquet", &["d"]).unwrap();
    for date in DATES {
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str(date.into()));
    }
    assert!(!rows.advance().unwrap());
}

/// Project two nullable INT96 columns around the group-pruning key. A
/// full batch spans two groups and the last batch has just four rows.
#[test]
fn signed_int96_respects_nulls_pruned_groups_and_short_batches() {
    use parquet::data_type::{Int96, Int96Type};
    let schema = parquet::schema::parser::parse_message_type(
        "message events { OPTIONAL INT96 start; REQUIRED INT64 d; OPTIONAL INT96 end; }",
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(&path).unwrap(),
        Arc::new(schema),
        Arc::new(WriterProperties::default()),
    )
    .unwrap();
    for group in 0..3_i64 {
        let mut row_group = writer.next_row_group().unwrap();
        let mut start = row_group.next_column().unwrap().unwrap();
        let nanos = 86_400_000_000_000_u64 - 1 - group.unsigned_abs() * 1000;
        let mut before = Int96::new();
        before.set_data(
            (nanos & 0xffff_ffff) as u32,
            (nanos >> 32) as u32,
            2_440_587,
        );
        start
            .typed::<Int96Type>()
            .write_batch(&[before; 257], Some(&[1, 0].repeat(257)), None)
            .unwrap();
        start.close().unwrap();
        let mut key = row_group.next_column().unwrap().unwrap();
        key.typed::<Int64Type>()
            .write_batch(
                &(group * 514..(group + 1) * 514).collect::<Vec<_>>(),
                None,
                None,
            )
            .unwrap();
        key.close().unwrap();
        let mut end = row_group.next_column().unwrap().unwrap();
        let mut after = Int96::new();
        after.set_data(u32::try_from(group).unwrap() * 1000 + 999, 0, 2_440_588);
        end.typed::<Int96Type>()
            .write_batch(&[after; 257], Some(&[0, 1].repeat(257)), None)
            .unwrap();
        end.close().unwrap();
        row_group.close().unwrap();
    }
    writer.close().unwrap();
    let io = origin(dir.path()).with_declared_len(path.metadata().unwrap().len());
    let mut rows = ParquetRows::open_internal(
        &io,
        "events.parquet",
        &["start", "d", "end"],
        RowDeletes::default(),
        Some(&condition(">", 513)),
        Box::leak(Box::new(BlockCache::new(0))),
        None,
    )
    .unwrap();
    assert_eq!(rows.row_groups_pruned, 1);
    for sizes in [514_i64..1538, 1538..1542] {
        let sizes: Vec<_> = sizes.collect();
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(view.cols[1].i64s(), sizes.as_slice());
        for (at, &key) in sizes.iter().enumerate() {
            let present = if key % 2 == 0 { 0 } else { 2 };
            assert_eq!(view.cols[present].nulls[at], 0);
            assert_eq!(view.cols[2 - present].nulls[at], 1);
            assert_eq!(
                view.cols[present].i64s()[at],
                if present == 0 { -key / 514 } else { key / 514 }
            );
        }
    }
    assert!(rows.next_batch().unwrap().is_none());
}
