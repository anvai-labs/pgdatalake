use super::bloom::{whole, FILTERING_WRITER, MAX_PENDING};
use super::*;
use arrow::array::{Array, ArrayRef, Date32Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::bloom_filter::Sbbf;
use std::collections::BTreeMap;
use std::sync::Arc;

const ROWS: usize = 40_000;

fn properties(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| (format!("write.parquet.bloom-filter-{key}"), (*value).into()))
        .collect()
}

fn policy(entries: &[(&str, &str)]) -> WritePolicy {
    let json = format!(r#"{{"parquet_row_group_rows":{ROWS}}}"#);
    WritePolicy::resolve(&json, &properties(entries)).unwrap()
}

/// Columns whose filters are worth their size, `wide` and `text`, and others.
fn rows(from: usize, count: usize) -> RecordBatch {
    let mixed = move |n: usize| {
        i64::try_from(from + n)
            .unwrap()
            .wrapping_mul(0x9E37_79B9_7F4A_7C15_u64.cast_signed())
    };
    let low = |n: i64| {
        let [b0, b1, b2, b3, ..] = n.to_le_bytes();
        i32::from_le_bytes([b0, b1, b2, b3])
    };
    let columns: [(&str, ArrayRef); 6] = [
        (
            "wide",
            Arc::new(Int64Array::from_iter(
                (0..count).map(|n| (n % 50 != 7).then(|| mixed(n))),
            )),
        ),
        (
            "narrow",
            Arc::new(Int32Array::from_iter_values(
                (0..count).map(|n| low(mixed(n))),
            )),
        ),
        (
            "ordered",
            Arc::new(Int64Array::from_iter_values(
                (from..from + count).map(|n| i64::try_from(n).unwrap()),
            )),
        ),
        (
            "few",
            Arc::new(StringArray::from_iter_values(
                (0..count).map(|n| ["", "größe", "x"][n % 3]),
            )),
        ),
        (
            "text",
            Arc::new(StringArray::from_iter((0..count).map(|n| match n % 50 {
                9 => None,
                10 => Some(String::new()),
                _ => Some(format!("{:016x}é", mixed(n))),
            }))),
        ),
        (
            "day",
            Arc::new(Date32Array::from_iter_values(
                (0..count).map(|n| i32::try_from(n).unwrap()),
            )),
        ),
    ];
    let fields: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(id, (name, array))| {
            let id = [("PARQUET:field_id".to_owned(), (id + 1).to_string())];
            Field::new(*name, array.data_type().clone(), true)
                .with_metadata(std::collections::HashMap::from(id))
        })
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn encode(policy: &WritePolicy, batch: &RecordBatch) -> Vec<Encoded> {
    let mut files = Vec::new();
    emit_batches(
        batch.schema(),
        policy.clone(),
        [Ok(batch.clone())],
        |file| {
            files.push(file);
            Ok(())
        },
    )
    .unwrap();
    files
}

fn bytes(file: &Encoded) -> Vec<u8> {
    use std::io::{Read, Seek};
    let mut spool = file.spool.try_clone().unwrap();
    let mut bytes = Vec::new();
    spool.rewind().unwrap();
    spool.read_to_end(&mut bytes).unwrap();
    bytes
}

fn open(file: &Encoded) -> ParquetRecordBatchReaderBuilder<File> {
    ParquetRecordBatchReaderBuilder::try_new_with_options(
        file.spool.try_clone().unwrap(),
        ArrowReaderOptions::new(),
    )
    .unwrap()
}

/// The filters of a column, by group.
fn filters(file: &Encoded, name: &str) -> Vec<Option<Sbbf>> {
    let reader = open(file);
    let column = reader.schema().index_of(name).unwrap();
    (0..reader.metadata().num_row_groups())
        .map(|group| {
            reader
                .get_row_group_column_bloom_filter(group, column)
                .unwrap()
        })
        .collect()
}

const ALL: [(&str, &str); 6] = [
    ("enabled.column.wide", "true"),
    ("enabled.column.narrow", "TRUE"),
    ("enabled.column.ordered", "true"),
    ("enabled.column.few", "true"),
    ("enabled.column.text", "true"),
    ("enabled.column.day", "true"),
];

#[test]
fn files_without_a_filter_are_what_the_library_writes() {
    let batch = rows(0, 3 * ROWS / 2);
    for entries in [
        &[][..],
        &[("enabled.column.wide", "false"), ("fpp.column.wide", "0.1")],
        &[("enabled.column.day", "true")],
    ] {
        let policy = policy(entries);
        let files = encode(&policy, &batch);
        assert_eq!(files.len(), 1);
        let library = WriterProperties::builder()
            .set_compression(policy.codec)
            .set_max_row_group_row_count(Some(ROWS))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(library)).unwrap();
        for start in (0..batch.num_rows()).step_by(ROWS) {
            writer
                .write(&batch.slice(start, ROWS.min(batch.num_rows() - start)))
                .unwrap();
            writer.flush().unwrap();
        }
        assert!(
            bytes(&files[0]) == writer.into_inner().unwrap(),
            "{entries:?}"
        );
    }
}

#[test]
fn every_value_is_in_the_filter_of_its_group() {
    let batch = rows(0, 5 * ROWS / 2);
    let files = encode(&policy(&ALL), &batch);
    let [file] = &files[..] else { panic!() };
    let reader = open(file);
    let footer = reader.metadata();
    assert_eq!(footer.file_metadata().created_by(), Some(FILTERING_WRITER));
    // Behind the last group, those of a column one group apart.
    let data_end = footer
        .row_groups()
        .iter()
        .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
        .map(parquet::file::metadata::ColumnChunkMetaData::byte_range)
        .map(|(at, n)| at + n)
        .max()
        .unwrap();
    for (name, has) in [
        ("wide", true),
        ("narrow", false),
        ("ordered", false),
        ("few", false),
        ("text", true),
        ("day", false),
    ] {
        let filters = filters(file, name);
        assert_eq!(filters.len(), 3);
        let column = batch.column_by_name(name).unwrap();
        for (group, filter) in filters.iter().enumerate() {
            assert_eq!(filter.is_some(), has, "{name} {group}");
            let Some(filter) = filter else { continue };
            let meta = footer
                .row_group(group)
                .column(batch.schema().index_of(name).unwrap());
            assert!(u64::try_from(meta.bloom_filter_offset().unwrap()).unwrap() >= data_end);
            assert!(i64::from(meta.bloom_filter_length().unwrap()) * 4 <= meta.compressed_size());
            let start = group * ROWS;
            let part = column.slice(start, ROWS.min(batch.num_rows() - start));
            if let Some(numbers) = part.as_any().downcast_ref::<Int64Array>() {
                assert!(numbers.iter().flatten().all(|n| filter.check(&n)));
                let wrong = (0..10_000_i64)
                    .filter(|n| filter.check(&(n * 1_000_003 + 1)))
                    .count();
                assert!(wrong < 300, "{wrong}");
            } else {
                let texts = part.as_any().downcast_ref::<StringArray>().unwrap();
                assert!(texts.iter().flatten().all(|text| filter.check(text)));
                assert!(
                    (0..1000)
                        .filter(|n| filter.check(&*format!("-{n}")))
                        .count()
                        < 40
                );
            }
        }
    }
    let read: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
    let read = arrow::compute::concat_batches(&read[0].schema(), &read).unwrap();
    assert_eq!(read.columns(), batch.columns());
}

#[test]
fn a_property_names_a_column_exactly() {
    let values = rows(0, ROWS).column_by_name("wide").unwrap().clone();
    let names = ["a.b", "MiXed", "mixed", "größe \"1\""];
    let fields: Vec<_> = (1..)
        .zip(names)
        .map(|(id, name): (i32, _)| {
            let id = [("PARQUET:field_id".to_owned(), id.to_string())];
            Field::new(name, values.data_type().clone(), true)
                .with_metadata(std::collections::HashMap::from(id))
        })
        .collect();
    let arrays = vec![values; names.len()];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let asked = policy(&[
        ("enabled.column.a.b", "true"),
        ("enabled.column.MiXed", "true"),
        ("enabled.column.größe \"1\"", "true"),
    ]);
    assert_eq!(asked.notices(&batch.schema()), Ok(Vec::new()));
    let files = encode(&asked, &batch);
    let has = names.map(|name| filters(&files[0], name)[0].is_some());
    assert_eq!(has, [true, true, false, true]);
}

#[test]
fn a_filter_keeps_to_the_bytes_and_rates_asked_for() {
    let batch = rows(0, ROWS);
    let size = |entries: &[(&str, &str)]| {
        let mut all = vec![("enabled.column.text", "true")];
        all.extend(entries);
        let files = encode(&policy(&all), &batch);
        filters(&files[0], "text")[0]
            .as_ref()
            .map(|filter| filter.num_blocks() * 32)
    };
    assert_eq!(size(&[]), Some(64 << 10));
    assert_eq!(size(&[("max-bytes", "40000")]), Some(32 << 10));
    assert_eq!(size(&[("max-bytes", "32")]), Some(32));
    assert_eq!(size(&[("max-bytes", "1")]), Some(32));
    assert_eq!(size(&[("fpp.column.text", "0.1")]), Some(32 << 10));
    assert_eq!(size(&[("ndv.column.text", "100")]), Some(128));
    // Outside the domain, and no number.
    assert_eq!(size(&[("fpp.column.text", "0.5")]), Some(32 << 10));
    assert_eq!(size(&[("fpp.column.text", "NaN")]), Some(64 << 10));
    assert_eq!(size(&[("ndv.column.text", "-3")]), Some(32));
}

#[test]
fn what_is_not_done_is_told() {
    let schema = rows(0, 1).schema();
    let told = |entries: &[(&str, &str)]| policy(entries).notices(&schema).unwrap();
    assert_eq!(told(&[]), Vec::<String>::new());
    assert_eq!(told(&ALL[..5]), Vec::<String>::new());
    // Without a filter the other properties ask for nothing.
    assert_eq!(
        told(&[
            ("fpp.column.text", "5"),
            ("max-bytes", "x"),
            ("adaptive-enabled", "true")
        ]),
        Vec::<String>::new()
    );
    for (entries, part) in [
        (
            &[("enabled.column.day", "true")][..],
            "enabled.column.day\" names a column of another type",
        ),
        (
            &[("enabled.column.gone", "true")],
            "enabled.column.gone\" names no column declared here",
        ),
        (
            &[("enabled.column.text", "yes")],
            "enabled.column.text\" is neither true nor false",
        ),
        (
            &[ALL[4], ("fpp.column.text", "0.5")],
            "fpp.column.text\" is outside 0.0001 through 0.1, using 0.1",
        ),
        (
            &[ALL[4], ("fpp.column.text", "high")],
            "fpp.column.text\" is not a number, using 0.01",
        ),
        (
            &[ALL[4], ("ndv.column.text", "9000000")],
            "ndv.column.text\" is outside 1 through 40000, using 40000",
        ),
        (
            &[ALL[4], ("max-bytes", "9000000")],
            "max-bytes\" is outside 32 through 1048576, using 1048576",
        ),
        (
            &[ALL[4], ("adaptive-enabled", "true")],
            "adaptive-enabled\" has no effect",
        ),
    ] {
        let found = told(entries);
        assert!(
            matches!(&found[..], [one] if one.contains(part)),
            "{found:?}"
        );
    }
}

/// The policy of local options beside table properties.
fn local(options: &str, entries: &[(&str, &str)]) -> Result<WritePolicy, String> {
    let json = format!(r#"{{"parquet_row_group_rows":{ROWS}{options}}}"#);
    WritePolicy::resolve(&json, &properties(entries))
}

#[test]
fn a_local_option_goes_before_the_property_of_its_field() {
    let batch = rows(0, ROWS);
    let sizes = |options: &str, entries: &[(&str, &str)]| {
        let asked = local(options, entries).unwrap();
        assert_eq!(asked.notices(&batch.schema()), Ok(Vec::new()), "{options}");
        let files = encode(&asked, &batch);
        ["wide", "text"].map(|name| {
            let filter = filters(&files[0], name).remove(0);
            filter.map(|filter| filter.num_blocks() * 32)
        })
    };
    let text = r#","parquet_bloom_columns":["text"]"#;
    let rate = r#","parquet_bloom_fpp":0.1"#;
    let both = format!("{text}{rate}");
    let wide = ("enabled.column.wide", "true");
    assert_eq!(sizes(text, &[]), [None, Some(64 << 10)]);
    assert_eq!(sizes(&both, &[]), [None, Some(32 << 10)]);
    // The list replaces that of the properties, also what they say wrongly.
    let wrong = [
        wide,
        ("enabled.column.gone", "true"),
        ("enabled.column.day", "yes"),
    ];
    assert_eq!(sizes(text, &wrong), [None, Some(64 << 10)]);
    // Each other field still comes from its property.
    let fields = [("fpp.column.text", "0.1"), ("max-bytes", "32")];
    assert_eq!(sizes(text, &fields[..1]), [None, Some(32 << 10)]);
    assert_eq!(sizes(text, &fields), [None, Some(32)]);
    assert_eq!(
        sizes(text, &[("ndv.column.text", "100")]),
        [None, Some(128)]
    );
    // The local rate is that of every column, and asks for none itself.
    assert_eq!(sizes(rate, &[]), [None, None]);
    let rated = [wide, ("fpp.column.wide", "nonsense")];
    let alone = sizes("", &[wide])[0].unwrap();
    assert_eq!(sizes(rate, &rated), [Some(alone / 2), None]);
}

#[test]
fn a_local_option_that_cannot_be_followed_is_an_error() {
    let schema = rows(0, 1).schema();
    for (column, part) in [
        ("day", "names a column of another type"),
        ("gone", "names no column declared here"),
    ] {
        let options = format!(r#","parquet_bloom_columns":["text","{column}"]"#);
        let asked = local(&options, &[]).unwrap();
        let error = asked.notices(&schema).unwrap_err();
        assert_eq!(error, format!("parquet_bloom_columns: \"{column}\" {part}"));
        assert_eq!(GroupWriter::new(schema.clone(), asked).err(), Some(error));
    }
    for rate in ["0.00009", "0.11", "0", "-1"] {
        let options = format!(r#","parquet_bloom_fpp":{rate}"#);
        assert!(local(&options, &[]).is_err(), "{rate}");
    }
    for rate in ["0.0001", "0.1"] {
        let options = format!(r#","parquet_bloom_fpp":{rate}"#);
        assert!(local(&options, &[]).is_ok(), "{rate}");
    }
}

#[test]
fn filters_count_toward_the_target_of_a_file() {
    let batch = rows(0, 12 * ROWS);
    let sizes = |entries: &[(&str, &str)]| {
        let mut policy = policy(entries);
        policy.set_target(4_700_000);
        encode(&policy, &batch)
            .iter()
            .map(|file| file.bytes)
            .collect::<Vec<_>>()
    };
    let (without, with) = (sizes(&[]), sizes(&ALL));
    // Four groups in a file, and three with their filters.
    assert_eq!((without.len(), with.len()), (3, 4), "{without:?} {with:?}");
    assert!(with.iter().all(|&size| size < 4_700_000), "{with:?}");
}

/// Told only where a reader would have asked for the filter.
#[test]
fn a_column_without_any_filter_is_named() {
    let without = |rows: &RecordBatch, entries: &[(&str, &str)]| {
        let files = encode(&policy(entries), rows);
        assert_eq!(files.len(), 1);
        files[0].unfiltered.clone()
    };
    // `narrow` holds more than 1 MiB in eight groups, `ordered` only in ten.
    assert_eq!(without(&rows(0, 10 * ROWS), &ALL), ["narrow", "ordered"]);
    let large = rows(0, 8 * ROWS);
    assert_eq!(without(&large, &ALL), ["narrow"]);
    assert_eq!(without(&large, &ALL[..1]), Vec::<String>::new());
    assert_eq!(without(&large, &[]), Vec::<String>::new());
    assert_eq!(without(&rows(0, ROWS), &ALL), Vec::<String>::new());
}

#[test]
fn the_next_file_learns_the_size_with_filters() {
    let batch = rows(0, ROWS);
    let mut writer = GroupWriter::new(batch.schema(), policy(&ALL)).unwrap();
    assert!(writer.push_group(&batch).unwrap().is_none());
    let file = writer.flush_file().unwrap().unwrap();
    let reader = open(&file);
    let ends = reader.metadata().row_group(0).columns().iter().map(|c| {
        c.bloom_filter_offset().unwrap_or(0) + i64::from(c.bloom_filter_length().unwrap_or(0))
    });
    // The filters are the last thing before the indexes and the footer.
    let end = usize::try_from(ends.max().unwrap()).unwrap();
    assert_eq!(writer.previous, Some((end, ROWS)));
}

#[test]
fn filters_do_not_grow_without_bound() {
    let filter = Sbbf::new_with_num_of_bytes(1 << 20);
    let kept = |pending| bloom::kept(&filter, 64 << 20, pending).unwrap();
    let length = kept(0).unwrap();
    assert!((1 << 20..(1 << 20) + 32).contains(&length));
    assert_eq!(kept(MAX_PENDING - length), Some(length));
    assert_eq!(kept(MAX_PENDING - length + 1), None);
    assert_eq!(
        bloom::kept(&filter, length as u64 * 4, 0).unwrap(),
        Some(length)
    );
    assert_eq!(
        bloom::kept(&filter, length as u64 * 4 - 1, 0).unwrap(),
        None
    );
}

#[test]
fn the_identity_of_a_rewrite_names_the_filters() {
    let plain = policy(&[]).identity();
    assert_eq!(plain, policy(&[("enabled.column.a", "false")]).identity());
    assert!(!plain.3.contains("bloom"));
    let one = policy(&[ALL[0]]).identity();
    let two = policy(&[ALL[0], ("fpp.column.wide", "0.02")]).identity();
    assert!(plain != one && one != two);
}

#[test]
fn the_whole_part_of_a_number_is_what_a_cast_gives() {
    assert_eq!(whole(0.0), 0);
    assert_eq!(whole(-0.0), 0);
    assert_eq!(whole(0.999_999), 0);
    assert_eq!(whole(f64::MIN_POSITIVE), 0);
    assert_eq!(whole(1.0), 1);
    assert_eq!(whole(1.999_999), 1);
    assert_eq!(whole(100.7), 100);
    assert_eq!(whole(40_000.0), 40_000);
    assert_eq!(whole(1_048_576.5), 1_048_576);
    assert_eq!(whole(4_294_967_295.0), 4_294_967_295);
    assert_eq!(whole(9_007_199_254_740_991.0), (1 << 53) - 1);
    assert_eq!(whole(9_007_199_254_740_992.0), 1 << 53);
    assert_eq!(whole(2.0_f64.powi(63)), 1 << 63);
    assert_eq!(whole(2.0_f64.powi(64).next_down()), u64::MAX - 2047);
    assert_eq!(whole(2.0_f64.powi(64)), u64::MAX);
    assert_eq!(whole(f64::MAX), u64::MAX);
    assert_eq!(whole(f64::INFINITY), u64::MAX);
    assert_eq!(whole(-1.0), 0);
    assert_eq!(whole(-0.5), 0);
    assert_eq!(whole(f64::NEG_INFINITY), 0);
    assert_eq!(whole(f64::NAN), 0);
    assert_eq!(whole(-f64::NAN), 0);
    // Every power of two and its neighbours, against shifts.
    for power in 0..64_u32 {
        let exact = 1_u64 << power;
        let value = 2.0_f64.powi(i32::try_from(power).unwrap());
        assert_eq!(whole(value), exact);
        assert_eq!(whole(value * 1.5), exact + exact / 2);
        let below = if power <= 53 {
            exact - 1
        } else {
            exact - (1 << (power - 53))
        };
        assert_eq!(whole(value.next_down()), below, "{power}");
    }
}
