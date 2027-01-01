//! A column of text gives the same rows, errors and savings whether or not the
//! file says that its bytes are text. Each test reads the same rows from two
//! files, one with the annotation and one without it.

use super::super::{
    file_reader, DeleteText, DirectFilePin, DirectParquet, EqDeleteMatch, FilePredicates, FileRead,
    ParquetRows, RowDeletes, ScopedFieldMode, ScopedFields, NO_ABSENT_FIELDS,
};
use super::*;
use crate::cache::BlockCache;
use crate::parquet::CellValue;
use crate::storage::{RowDemand, StorageIo};
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::array::{BinaryArray, Int64Array};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::basic::Encoding;
use parquet::file::properties::{BloomFilterPosition, EnabledStatistics, WriterProperties};
use serde_json::json;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

const GROUP: usize = 12_000;
const ROWS: usize = 3 * GROUP;

/// Runs of 600 rows with one word, every ninth run NULL. The words of a group
/// lie in the range of every other group.
fn word(row: usize) -> Option<String> {
    let run = row / 600;
    (run % 9 != 4).then(|| match run % 4 {
        0 => format!("a{}", row / GROUP),
        1 => "Zoë".to_owned(),
        2 => format!("{row:07}"),
        _ => "z".to_owned(),
    })
}

fn number(row: usize) -> i64 {
    i64::try_from(row).unwrap()
}

fn write(marked: bool, encoding: Option<Encoding>, statistics: EnabledStatistics) -> Vec<u8> {
    let words = (0..ROWS).map(word);
    let words: ArrayRef = if marked {
        Arc::new(StringArray::from_iter(words))
    } else {
        Arc::new(BinaryArray::from_iter(
            words.map(|word| word.map(String::into_bytes)),
        ))
    };
    let numbers: ArrayRef = Arc::new(Int64Array::from_iter_values(0..number(ROWS)));
    let field = |name: &str, id: i32, array: &ArrayRef, null| {
        Field::new(name, array.data_type().clone(), null).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    };
    let schema = Schema::new(vec![
        field("id", 1, &numbers, false),
        field("word", 2, &words, true),
        field("more", 3, &numbers, false),
    ]);
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![Arc::clone(&numbers), words, numbers]).unwrap();
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(GROUP))
        .set_data_page_row_count_limit(1_000)
        .set_write_batch_size(500)
        .set_column_bloom_filter_enabled("word".into(), true)
        .set_column_bloom_filter_max_ndv("word".into(), 3_000)
        .set_column_bloom_filter_fpp("word".into(), 0.01)
        .set_bloom_filter_position(BloomFilterPosition::End)
        .set_created_by(crate::parquet::TRUSTED_WRITER.to_owned())
        .set_statistics_enabled(statistics)
        .set_dictionary_enabled(encoding.is_none());
    if let Some(encoding) = encoding {
        properties = properties.set_column_encoding("word".into(), encoding);
    }
    let mut writer =
        ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties.build())).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn memory(file: Vec<u8>) -> StorageIo {
    use object_store::ObjectStoreExt;
    static SCOPE: AtomicU64 = AtomicU64::new(0);
    let store = object_store::memory::InMemory::new();
    let len = file.len() as u64;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(async { store.put(&"data".into(), file.into()).await })
        .unwrap();
    // Files of one length would be one file to a cache that they share.
    let scope = format!("unmarked-text-{}", SCOPE.fetch_add(1, Ordering::Relaxed));
    // As a manifest does. Without the length no Bloom filter is asked.
    StorageIo::test_handle(Box::new(store), &scope).with_declared_len(len)
}

fn fields() -> IcebergFields {
    IcebergFields::from([
        ("id".into(), (1, IcebergType::Long)),
        ("word".into(), (2, IcebergType::String)),
        ("more".into(), (3, IcebergType::Long)),
    ])
}

/// How a read names the columns: as a table without a binding does, or bound.
const MODES: [Option<ScopedFieldMode>; 3] = [
    None,
    Some(ScopedFieldMode::StableFullSchema),
    Some(ScopedFieldMode::Evolved),
];

struct Ask<'a> {
    projection: &'a [&'a str],
    predicate: Option<&'a ScanPredicate>,
    deletes: RowDeletes,
    mode: Option<ScopedFieldMode>,
    text: bool,
}

type Rows = Vec<Vec<CellValue>>;

fn open(io: &StorageIo, ask: Ask<'_>) -> Result<ParquetRows, StorageError> {
    let fields = fields();
    let text = |name: &str| ask.text && name == "word";
    let read = FileRead {
        projection: ask.projection,
        deletes: ask.deletes,
        predicate: FilePredicates::new(ask.predicate, None),
        binding: ask.mode.map(|mode| ScopedFields {
            fields: &fields,
            mode,
            absent: &NO_ABSENT_FIELDS,
        }),
        columns: None,
        guarded: None,
        text: Some(&text),
    };
    ParquetRows::open_internal_columns(io, "data", read, Box::leak(Box::new(BlockCache::new(0))))
}

/// The rows, and what the read saved.
fn read(io: &StorageIo, ask: Ask<'_>) -> Result<(Rows, [u64; 4]), StorageError> {
    let width = ask.projection.len();
    let mut rows = open(io, ask)?;
    let mut all = Vec::new();
    while rows.advance()? {
        all.push(
            (0..width)
                .map(|i| rows.checked_value(i))
                .collect::<Result<_, _>>()?,
        );
    }
    let saved = [
        rows.row_groups_pruned as u64,
        rows.page_rows_skipped,
        rows.decode_rows_skipped(),
        rows.mask_rejected,
    ];
    Ok((all, saved))
}

fn eq(value: &str) -> ScanPredicate {
    ScanPredicate::Eq {
        field: "word".into(),
        value: json!(value),
    }
}

fn predicates() -> Vec<Option<ScanPredicate>> {
    let (field, value) = ("word".to_owned(), json!("a1"));
    vec![
        None,
        Some(eq("a1")),
        Some(eq("Zoë")),
        Some(eq("\\x6131")),
        Some(eq("")),
        Some(ScanPredicate::Or(vec![
            eq("a0"),
            eq("nowhere"),
            eq("0001205"),
        ])),
        Some(ScanPredicate::Lt {
            field: field.clone(),
            value: value.clone(),
        }),
        Some(ScanPredicate::Gt {
            field: field.clone(),
            value,
        }),
        Some(ScanPredicate::IsNull { field }),
        Some(ScanPredicate::And(vec![
            eq("a2"),
            ScanPredicate::Gt {
                field: "id".into(),
                value: json!(25_000),
            },
        ])),
    ]
}

/// What the host keeps of the rows: it asks the condition again.
fn holds(predicate: &ScanPredicate, row: usize) -> bool {
    use ScanPredicate as P;
    let word = word(row);
    let order = |value: &serde_json::Value| {
        Some(word.as_deref()?.as_bytes().cmp(value.as_str()?.as_bytes()))
    };
    match predicate {
        P::And(parts) => parts.iter().all(|part| holds(part, row)),
        P::Or(parts) => parts.iter().any(|part| holds(part, row)),
        P::Eq { value, .. } => order(value).is_some_and(std::cmp::Ordering::is_eq),
        P::Lt { value, .. } => order(value).is_some_and(std::cmp::Ordering::is_lt),
        P::Gt { field, value } if field == "id" => number(row) > value.as_i64().unwrap(),
        P::Gt { value, .. } => order(value).is_some_and(std::cmp::Ordering::is_gt),
        P::IsNull { .. } => word.is_none(),
        _ => unreachable!(),
    }
}

const ENCODINGS: [Option<Encoding>; 4] = [
    None,
    Some(Encoding::PLAIN),
    Some(Encoding::DELTA_BYTE_ARRAY),
    Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
];

#[test]
fn every_read_gives_the_rows_of_the_annotated_file() {
    for encoding in ENCODINGS {
        for statistics in [EnabledStatistics::None, EnabledStatistics::Page] {
            let [marked, bare] = [true, false].map(|m| memory(write(m, encoding, statistics)));
            for predicate in &predicates() {
                for mode in MODES {
                    for projection in [&["id", "word"][..], &["word", "more", "word"], &["id"]] {
                        let ask = || Ask {
                            projection,
                            predicate: predicate.as_ref(),
                            deletes: RowDeletes::default(),
                            mode,
                            text: true,
                        };
                        let what = (encoding, statistics, predicate, mode.is_some(), projection);
                        let (rows, saved) = read(&bare, ask()).unwrap();
                        let (want, other) = read(&marked, ask()).unwrap();
                        // The bounds of text are used only with the annotation.
                        // They decide here about the empty string alone.
                        if *predicate != Some(eq("")) {
                            assert_eq!(saved, other, "{what:?}");
                            assert!(rows == want, "{what:?}");
                        }
                        // Every row that the host wants is among them.
                        if projection[0] == "id" {
                            let ids = |rows: &Rows| -> Vec<usize> {
                                let id = |row: &Vec<CellValue>| match row[0] {
                                    CellValue::Int64(id) => usize::try_from(id).unwrap(),
                                    _ => unreachable!(),
                                };
                                let mut ids: Vec<_> = rows.iter().map(id).collect();
                                let keep = |row| predicate.as_ref().is_none_or(|p| holds(p, row));
                                ids.retain(|&row| keep(row));
                                ids
                            };
                            assert!(ids(&rows) == ids(&want), "{what:?}");
                            let all = (0..ROWS)
                                .filter(|&row| predicate.as_ref().is_none_or(|p| holds(p, row)));
                            assert!(ids(&rows) == all.collect::<Vec<_>>(), "{what:?}");
                        }
                        for row in rows.iter().filter(|_| projection.len() == 2) {
                            let CellValue::Int64(id) = row[0] else {
                                unreachable!()
                            };
                            let word = word(usize::try_from(id).unwrap());
                            assert_eq!(row[1], word.map_or(CellValue::Null, CellValue::Str));
                        }
                    }
                }
            }
        }
    }
}

/// The savings above are not all zero.
#[test]
fn conditions_on_such_a_column_save_work() {
    let bare = memory(write(false, None, EnabledStatistics::Page));
    let saved = |predicate: &ScanPredicate, demand| {
        let mut io = bare.clone();
        io.row_demand = demand;
        let ask = Ask {
            projection: &["id", "word"],
            predicate: Some(predicate),
            deletes: RowDeletes::default(),
            mode: None,
            text: true,
        };
        read(&io, ask).unwrap().1
    };
    assert_eq!(saved(&eq("a1"), RowDemand::More)[0], 2, "Bloom filter");
    assert!(
        saved(&eq("z"), RowDemand::More)[2] > 0,
        "filter columns first"
    );
}

/// The bounds of an annotated column leave row groups out in every encoding,
/// also in the one that is checked here and not by the library.
#[test]
fn bounds_of_an_annotated_column_are_used_in_every_encoding() {
    let below = ScanPredicate::Lt {
        field: "word".into(),
        value: json!("0"),
    };
    for encoding in ENCODINGS {
        for (marked, pruned) in [(true, 3), (false, 0)] {
            let io = memory(write(marked, encoding, EnabledStatistics::Page));
            let ask = Ask {
                projection: &["id", "word"],
                predicate: Some(&below),
                deletes: RowDeletes::default(),
                mode: None,
                text: true,
            };
            let saved = read(&io, ask).unwrap().1;
            assert_eq!(saved[0], pruned, "{encoding:?}, annotated: {marked}");
        }
    }
}

#[test]
fn an_equality_delete_finds_its_rows_on_either_side() {
    let keys = ["a1", "Zoë", "0001205", "z", "b", "c", "d", "e", "f"];
    for count in [1, 2, keys.len()] {
        let gone = |row| word(row).is_some_and(|word| keys[..count].contains(&word.as_str()));
        let left: Vec<usize> = (0..ROWS).filter(|&row| !gone(row)).collect();
        for marked in [true, false] {
            let io = memory(write(marked, None, EnabledStatistics::None));
            for bytes in [true, false] {
                for (text, mode) in [(true, None), (true, MODES[1]), (false, None)] {
                    let mut deletes = RowDeletes::default();
                    deletes.equality.extend(keys[..count].iter().map(|key| {
                        let value = if bytes {
                            CellValue::Bytes(key.as_bytes().to_vec())
                        } else {
                            CellValue::Str((*key).to_owned())
                        };
                        EqDeleteMatch {
                            columns: vec!["word".into()],
                            values: vec![value],
                            sequence_number: 9,
                        }
                    }));
                    let ask = Ask {
                        projection: &["id"],
                        predicate: None,
                        deletes,
                        mode,
                        text,
                    };
                    let rows = read(&io, ask).unwrap().0;
                    let id = |row: &usize| vec![CellValue::Int64(number(*row))];
                    let want: Rows = left.iter().map(id).collect();
                    assert!(rows == want, "{count} {marked} {bytes} {text}");
                }
            }
        }
    }
}

/// A host that holds bytes gets them as the file stores them.
#[test]
fn a_host_can_ask_for_the_stored_bytes() {
    let io = memory(write(false, None, EnabledStatistics::Page));
    for predicate in [None, Some(eq("a1"))] {
        let ask = Ask {
            projection: &["id", "word"],
            predicate: predicate.as_ref(),
            deletes: RowDeletes::default(),
            mode: None,
            text: false,
        };
        let rows = read(&io, ask).unwrap().0;
        assert_eq!(rows.len(), ROWS, "no condition is decided on bytes");
        for (row, cells) in rows.iter().enumerate() {
            let want = word(row).map_or(CellValue::Null, |word| {
                CellValue::Str(crate::parquet::hex_escape_bytes(word.as_bytes()))
            });
            assert_eq!(cells[1], want, "{row}");
        }
    }
    let bound = Ask {
        projection: &["word"],
        predicate: None,
        deletes: RowDeletes::default(),
        mode: MODES[1],
        text: false,
    };
    let error = open(&io, bound).err().unwrap().to_string();
    assert!(
        error.contains("incompatible physical type Binary"),
        "{error}"
    );
}

/// Values that are no text fail where they fail in an annotated column: in the
/// batches that are decoded, with the filter columns first among them.
#[test]
fn bytes_that_are_no_text_fail_as_in_an_annotated_file() {
    let broken = |marked, encoding| {
        let mut file = write(marked, encoding, EnabledStatistics::None);
        let hits: Vec<usize> = (0..file.len() - 7)
            .filter(|&at| file[at..].starts_with(b"0025205"))
            .collect();
        // The dictionary holds it, or the page.
        assert_eq!(hits.len(), 1);
        file[hits[0]..][..7].fill(0xff);
        memory(file)
    };
    for encoding in [
        None,
        Some(Encoding::PLAIN),
        Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
    ] {
        let [marked, bare] = [true, false].map(|m| broken(m, encoding));
        let mut failed = 0;
        for predicate in &predicates() {
            for mode in MODES {
                for projection in [&["id", "word"][..], &["word"], &["id"]] {
                    let result = |io| {
                        let ask = Ask {
                            projection,
                            predicate: predicate.as_ref(),
                            deletes: RowDeletes::default(),
                            mode,
                            text: true,
                        };
                        read(io, ask)
                    };
                    match (result(&bare), result(&marked)) {
                        (Ok((rows, _)), Ok((want, _))) => {
                            assert!(rows == want, "{predicate:?} {projection:?}");
                        }
                        // A dictionary of text is checked as a whole.
                        (Ok(_), Err(_)) if encoding.is_none() => {}
                        (Err(error), Err(want)) => {
                            failed += 1;
                            assert!(matches!(want, StorageError::Decode(_)), "{want}");
                            let error = error.to_string();
                            assert!(
                                error.contains("field \"word\"") && error.contains("UTF-8"),
                                "{error}"
                            );
                        }
                        (got, want) => panic!(
                            "{predicate:?} {projection:?}: {:?} against {:?}",
                            got.map(|_| ()),
                            want.map(|_| ())
                        ),
                    }
                }
            }
        }
        assert!(failed > 20, "{failed}");
    }
}

/// A rewrite of data files hands out the text itself, as its writer stores
/// what it gets. That holds also if the file embeds an Arrow schema that
/// says text, which the reader does not go by.
#[cfg(feature = "host-integration")]
#[test]
fn a_rewrite_takes_over_the_text() {
    let hint = |file: Vec<u8>, like: Vec<u8>| {
        use parquet::file::reader::FileReader;
        let schema = |file| {
            let file = bytes::Bytes::from(file);
            let reader = parquet::file::reader::SerializedFileReader::new(file).unwrap();
            let entries = reader.metadata().file_metadata().key_value_metadata();
            entries.unwrap()[0].value.clone().unwrap()
        };
        let (held, said) = (schema(file.clone()), schema(like));
        assert_eq!(held.len(), said.len());
        let at = file.windows(held.len()).position(|w| w == held.as_bytes());
        let mut file = file;
        file[at.unwrap()..][..said.len()].copy_from_slice(said.as_bytes());
        file
    };
    let [marked, bare] = [true, false].map(|m| write(m, None, EnabledStatistics::Page));
    let hinted = hint(bare.clone(), marked.clone());
    let joined = Encoding::DELTA_LENGTH_BYTE_ARRAY;
    let [joined, bytes] = [true, false].map(|m| write(m, Some(joined), EnabledStatistics::Page));
    let bytes = hint(joined.clone(), bytes);
    // The table has dropped the column, or takes it for another type.
    for file in [&marked, &joined, &bytes] {
        let size = file.len() as u64;
        let mut less = fields();
        less.remove("word");
        let mut other = fields();
        other.insert("word".into(), (2, IcebergType::Binary));
        for (fields, good) in [(less, true), (other, false)] {
            let binding = ScopedFields {
                fields: &fields,
                mode: ScopedFieldMode::Evolved,
                absent: &NO_ABSENT_FIELDS,
            };
            let io = memory(file.clone());
            let rows = ParquetRows::open_for_rewrite(&io, "data", size, &["id"], binding);
            assert_eq!(rows.is_ok(), good, "{:?}", rows.err());
        }
    }
    let fields = fields();
    for file in [marked, bare, hinted, joined, bytes] {
        let size = file.len() as u64;
        let binding = ScopedFields {
            fields: &fields,
            mode: ScopedFieldMode::Evolved,
            absent: &NO_ABSENT_FIELDS,
        };
        let io = memory(file);
        let mut rows =
            ParquetRows::open_for_rewrite(&io, "data", size, &["id", "word"], binding).unwrap();
        for row in 0..ROWS {
            assert!(rows.advance().unwrap());
            assert_eq!(
                rows.rewrite_value(0).unwrap(),
                CellValue::Int64(number(row))
            );
            let want = word(row).map_or(CellValue::Null, CellValue::Str);
            assert_eq!(rows.rewrite_value(1).unwrap(), want);
        }
        assert!(!rows.advance().unwrap());
    }
}

/// One column of three rows, the second NULL, as the Parquet schema declares
/// it.
fn annotated(annotation: &str, encoding: Option<Encoding>, values: [&[u8]; 2]) -> Vec<u8> {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let message = format!("message t {{ optional binary word {annotation} = 2; }}");
    let schema = parquet::schema::parser::parse_message_type(&message).unwrap();
    let mut properties = WriterProperties::builder().set_dictionary_enabled(encoding.is_none());
    if let Some(encoding) = encoding {
        properties = properties.set_encoding(encoding);
    }
    let mut writer = parquet::file::writer::SerializedFileWriter::new(
        Vec::new(),
        Arc::new(schema),
        Arc::new(properties.build()),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let values = values.map(|value| ByteArray::from(value.to_vec()));
    let out = column.typed::<ByteArrayType>();
    out.write_batch(&values, Some(&[1, 0, 1]), None).unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.into_inner().unwrap()
}

/// The library checks the text of some annotations only. Here every value is
/// checked before it is text, whatever the file says of it and however it is
/// encoded: in the rows of a table, the keys of a delete and a file read
/// without a table.
#[test]
fn no_annotation_lets_bytes_through_that_are_no_text() {
    let column = |rows: Result<ParquetRows, StorageError>| {
        let mut rows = rows?;
        let mut cells = Vec::new();
        while rows.advance()? {
            cells.push(rows.checked_value(0)?);
        }
        Ok::<_, StorageError>(cells)
    };
    let fields = IcebergFields::from([("word".into(), (2, IcebergType::String))]);
    for annotation in ["", "(ENUM)", "(BSON)", "(JSON)", "(STRING)", "(UTF8)"] {
        for encoding in [
            None,
            Some(Encoding::PLAIN),
            Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
            Some(Encoding::DELTA_BYTE_ARRAY),
        ] {
            for (values, good) in [
                ([&b"Zo\xc3\xab"[..], b"{\"a\": 1}"], true),
                ([b"Zo\xc3\xab", b""], true),
                ([b"Zo\xc3\xab", b"s3://b/\xff"], false),
                ([b"Zo\xc3\xab", b"\xc3"], false),
                ([b"Zo\xc3\xab", b"\xa9a"], false),
                // Joined together these are text.
                ([b"Zo\xc3", b"\xab"], false),
                ([b"Zo\xe2\x82", b"\xac 5"], false),
            ] {
                let what = format!("{annotation} {encoding:?} {values:?}");
                let file = annotated(annotation, encoding, values);
                let io = memory(file.clone());
                let want = good.then(|| {
                    let text =
                        |value: &[u8]| CellValue::Str(String::from_utf8(value.to_vec()).unwrap());
                    vec![text(values[0]), CellValue::Null, text(values[1])]
                });
                let check = |got: Result<Vec<CellValue>, StorageError>, part: &str| match got {
                    Ok(cells) => assert_eq!(Some(cells), want, "{what}"),
                    Err(error) => {
                        let error = error.to_string();
                        assert!(!good && error.contains("UTF-8"), "{what}: {error}");
                        assert!(error.contains(part), "{what}: {error}");
                    }
                };
                for mode in MODES {
                    let binding = mode.map(|mode| ScopedFields {
                        fields: &fields,
                        mode,
                        absent: &NO_ABSENT_FIELDS,
                    });
                    let text = |_: &str| true;
                    let read = FileRead {
                        projection: &["word"],
                        deletes: RowDeletes::default(),
                        predicate: FilePredicates::default(),
                        binding,
                        columns: None,
                        guarded: None,
                        text: Some(&text),
                    };
                    let cache = Box::leak(Box::new(BlockCache::new(0)));
                    check(
                        column(ParquetRows::open_internal_columns(&io, "data", read, cache)),
                        "",
                    );
                    let text = DeleteText {
                        columns: &["word"],
                        only: false,
                        any_type: false,
                    };
                    let keys = ParquetRows::open_deletes(&io, "data", binding, text);
                    check(column(keys), "delete file data: ");
                }
                // Without a table the file decides what is text.
                if ["(JSON)", "(STRING)", "(UTF8)"].contains(&annotation) {
                    let pin = DirectFilePin {
                        length: file.len() as u64,
                        sha256: crate::catalog::digest::sha256(&file),
                    };
                    let (size, token) = Default::default();
                    let rows = DirectParquet::open(file, pin, &[], size, token);
                    let cells = rows.and_then(|mut rows| {
                        let batch = rows.next().unwrap()?;
                        assert_eq!(*batch.column(0).data_type(), DataType::Utf8);
                        let words = batch.column(0).as_string::<i32>().iter();
                        Ok(words
                            .map(|w| w.map_or(CellValue::Null, |w| CellValue::Str(w.into())))
                            .collect())
                    });
                    check(cells, "");
                }
            }
        }
    }
}

/// A writer may leave the dictionary for another encoding later in a file, so
/// every row group is asked for its encodings.
#[test]
fn a_later_row_group_may_have_the_values_that_are_checked_joined() {
    use parquet::data_type::{ByteArray, ByteArrayType};
    let schema = "message t { required binary word (STRING) = 2; }";
    let schema = parquet::schema::parser::parse_message_type(schema).unwrap();
    let joined = Encoding::DELTA_LENGTH_BYTE_ARRAY;
    let properties = WriterProperties::builder()
        .set_encoding(joined)
        .set_dictionary_page_size_limit(64)
        .set_write_batch_size(8);
    let mut writer = parquet::file::writer::SerializedFileWriter::new(
        Vec::new(),
        Arc::new(schema),
        Arc::new(properties.build()),
    )
    .unwrap();
    let mut many: Vec<Vec<u8>> = (0..64).map(|n| format!("value {n}").into()).collect();
    many.extend([b"Zo\xc3".to_vec(), b"\xab".to_vec()]);
    for values in [vec![b"one".to_vec(); 64], many] {
        let values: Vec<_> = values.into_iter().map(ByteArray::from).collect();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let out = column.typed::<ByteArrayType>();
        out.write_batch(&values, None, None).unwrap();
        column.close().unwrap();
        group.close().unwrap();
    }
    let file = writer.into_inner().unwrap();
    let read = file_reader(bytes::Bytes::from(file.clone())).unwrap();
    let used = |group| {
        let chunk = read.metadata().row_group(group).column(0);
        chunk.encodings_mask().is_set(joined)
    };
    assert_eq!([used(0), used(1)], [false, true]);

    let ask = Ask {
        projection: &["word"],
        predicate: None,
        deletes: RowDeletes::default(),
        mode: None,
        text: true,
    };
    let mut rows = open(&memory(file), ask).unwrap();
    let error = loop {
        match rows.advance() {
            Ok(more) => assert!(more, "two values share a character"),
            Err(error) => break error.to_string(),
        }
    };
    assert!(error.contains("not valid UTF-8"), "{error}");
}

/// The file says that these columns are text, so a host that asks for the
/// stored bytes of a string gets what it got before.
#[test]
fn a_column_that_is_marked_is_text_for_every_host() {
    let fields = IcebergFields::from([("word".into(), (2, IcebergType::String))]);
    let joined = Some(Encoding::DELTA_LENGTH_BYTE_ARRAY);
    for (annotation, encoding, mode) in [("(JSON)", None), ("(JSON)", joined), ("(UTF8)", joined)]
        .into_iter()
        .flat_map(|(annotation, encoding)| MODES.map(|mode| (annotation, encoding, mode)))
    {
        let io = memory(annotated(annotation, encoding, [b"Zo\xc3\xab", b"{}"]));
        let read = FileRead {
            projection: &["word"],
            deletes: RowDeletes::default(),
            predicate: FilePredicates::default(),
            binding: mode.map(|mode| ScopedFields {
                fields: &fields,
                mode,
                absent: &NO_ABSENT_FIELDS,
            }),
            columns: None,
            guarded: None,
            text: None,
        };
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut rows = ParquetRows::open_internal_columns(&io, "data", read, cache).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.checked_value(0).unwrap(), CellValue::Str("Zoë".into()));
    }
}
