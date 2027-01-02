//! The copy-on-write rewrite of an `UPDATE`, `DELETE` or `MERGE` takes the
//! rows it keeps as text. It may copy a column only if that text is the value.

use super::timestamp_range_tests::{keep_reading, said, table};
use super::*;
use arrow::array::{ArrayRef, BinaryArray, Int64Array, StringArray};
use arrow::datatypes::TimeUnit;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArrayType, FloatType, Int32Type,
    Int64Type, Int96, Int96Type,
};
use std::sync::Arc;

/// A file of `(id, at)` with the field IDs 1 and 2 and one row. The Parquet
/// schema declares `at` as `column`, and holds `bytes` where that has bytes.
fn file(column: &str, bytes: &[u8]) -> Vec<u8> {
    let message = format!("message t {{ required int64 id = 1; required {column} = 2; }}");
    let schema = parquet::schema::parser::parse_message_type(&message).unwrap();
    let mut writer = parquet::file::writer::SerializedFileWriter::new(
        Vec::new(),
        Arc::new(schema),
        Arc::default(),
    )
    .unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut out = group.next_column().unwrap().unwrap();
    let ids = out.typed::<Int64Type>();
    ids.write_batch(&[7], None, None).unwrap();
    out.close().unwrap();
    let mut out = group.next_column().unwrap().unwrap();
    let bytes = ByteArray::from(bytes.to_vec());
    match column.split([' ', '(']).next().unwrap() {
        "binary" => out
            .typed::<ByteArrayType>()
            .write_batch(&[bytes], None, None),
        "fixed_len_byte_array" => {
            let out = out.typed::<FixedLenByteArrayType>();
            out.write_batch(&[bytes.into()], None, None)
        }
        "boolean" => out.typed::<BoolType>().write_batch(&[true], None, None),
        "float" => out.typed::<FloatType>().write_batch(&[0.5], None, None),
        "double" => out.typed::<DoubleType>().write_batch(&[0.5], None, None),
        "int32" => out.typed::<Int32Type>().write_batch(&[2], None, None),
        "int64" => out.typed::<Int64Type>().write_batch(&[2], None, None),
        // Two nanoseconds into the day 1970-01-01.
        "int96" => {
            let mut value = Int96::new();
            value.set_data(2, 0, 2_440_588);
            out.typed::<Int96Type>().write_batch(&[value], None, None)
        }
        other => panic!("{other}"),
    }
    .unwrap();
    out.close().unwrap();
    group.close().unwrap();
    writer.into_inner().unwrap()
}

/// What the rewrite reads in `at` of a file, for a table that holds it as
/// `held`. An error is the one of the open, or one with `row: ` before it.
fn copied(held: &str, file: Vec<u8>) -> Result<String, String> {
    let fields = serde_json::json!([
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "at", "required": false, "type": held}]);
    let row = copied_row(&fields, file)?;
    Ok(row[1].clone().unwrap())
}

/// The cells of the first row that the rewrite reads of a file, for a table
/// of these fields. `None` is NULL.
fn copied_row(fields: &serde_json::Value, file: Vec<u8>) -> Result<Vec<Option<String>>, String> {
    declared_row(fields, fields, file)
}

/// The same for a definition that has these fields of `fields` only.
fn declared_row(
    fields: &serde_json::Value,
    declared: &serde_json::Value,
    file: Vec<u8>,
) -> Result<Vec<Option<String>>, String> {
    let dir = tempfile::tempdir().unwrap();
    let catalog = table(dir.path(), TimeUnit::Microsecond, 7);
    let data = dir.path().join("table").join("data");
    std::fs::write(data.join("b.parquet"), file).unwrap();
    let pointer = dir.path().join("00000-x.metadata.json");
    let metadata = std::fs::read_to_string(&pointer).unwrap();
    let mut metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
    metadata["schemas"][0]["fields"] = fields.clone();
    std::fs::write(&pointer, metadata.to_string()).unwrap();
    let endpoint = CString::new(format!("http://{}", catalog.address)).unwrap();
    let fields = declared.as_array().unwrap();
    let names: Vec<_> = fields.iter().map(|field| &field["name"]).collect();
    let names = CString::new(serde_json::json!(names).to_string()).unwrap();
    let columns: Vec<_> = fields
        .iter()
        .map(|field| serde_json::json!({"name": field["name"], "type": field["type"]}))
        .collect();
    let columns = CString::new(serde_json::json!(columns).to_string()).unwrap();
    let path = format!("file://{}/table/data/b.parquet", dir.path().display());
    let path = CString::new(path).unwrap();
    let mut err = [0 as c_char; 1024];
    unsafe {
        let session = pg_datalake_write_new(
            endpoint.as_ptr(),
            c"smoke".as_ptr(),
            std::ptr::null(),
            c"analytics".as_ptr(),
            c"events".as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            std::ptr::null(),
            columns.as_ptr(),
            err.as_mut_ptr(),
            err.len(),
            std::ptr::null_mut(),
        );
        assert!(!session.is_null(), "{}", said(&err));
        let rows = pg_datalake_rows_open_path_interruptible(
            session,
            path.as_ptr(),
            names.as_ptr(),
            Some(keep_reading),
            err.as_mut_ptr(),
            err.len(),
        );
        let got = if rows.is_null() {
            Err(said(&err))
        } else if pg_datalake_rows_next(rows, err.as_mut_ptr(), err.len()) == 0 {
            let cell = |i| {
                let text = || CStr::from_ptr(pg_datalake_rows_col_text(rows, i));
                (!pg_datalake_rows_col_null(rows, i)).then(|| text().to_str().unwrap().to_owned())
            };
            Ok((0..).take(fields.len()).map(cell).collect())
        } else {
            Err(format!("row: {}", said(&err)))
        };
        pg_datalake_rows_close(rows);
        pg_datalake_write_free(session);
        got
    }
}

/// A file of one row. Each column has a name, a field ID or none, and a value.
fn evolved(columns: &[(&str, Option<i32>, ArrayRef)]) -> Vec<u8> {
    use arrow::datatypes::{Field, Schema};
    let fields = columns.iter().map(|(name, id, values)| {
        let id = id.map(|id| ("PARQUET:field_id".to_owned(), id.to_string()));
        Field::new(*name, values.data_type().clone(), true)
            .with_metadata(id.into_iter().collect::<std::collections::HashMap<_, _>>())
    });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let values = columns.iter().map(|(_, _, values)| Arc::clone(values));
    let batch =
        arrow::record_batch::RecordBatch::try_new(Arc::clone(&schema), values.collect()).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn field(id: i64, name: &str, ty: &str) -> serde_json::Value {
    serde_json::json!({"id": id, "name": name, "required": false, "type": ty})
}

fn long(value: i64) -> ArrayRef {
    Arc::new(Int64Array::from(vec![value]))
}

fn text(value: &str) -> ArrayRef {
    Arc::new(StringArray::from(vec![value]))
}

/// What the rewrite reads in these columns of a file with field IDs. Both the
/// table and the file have an `id` before them.
fn kept(
    fields: &[serde_json::Value],
    columns: &[(&str, Option<i32>, ArrayRef)],
) -> Result<Vec<Option<String>>, String> {
    let fields = [&[field(1, "id", "long")], fields].concat();
    let columns = [&[("id", Some(1), long(7))], columns].concat();
    let row = copied_row(&serde_json::json!(fields), evolved(&columns))?;
    Ok(row[1..].to_vec())
}

/// The rewrite finds a column as a read of the table does, by its field ID.
/// A column of the same name that was dropped is another one.
#[test]
fn a_rewrite_does_not_copy_a_dropped_column_into_one_of_its_name() {
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&b"old"[..]]));
    let mut wrong = vec![];
    for (ty, old) in [
        ("string", text("old")),
        ("string", bytes.clone()),
        ("string", long(5)),
        ("binary", bytes),
        ("binary", text("old")),
        ("long", long(5)),
        ("long", text("5")),
    ] {
        let what = format!("{ty} over {}", old.data_type());
        let got = kept(&[field(3, "a", ty)], &[("a", Some(2), old)]);
        if got != Ok(vec![None]) {
            wrong.push((what, got));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The file written anew would lack a column that the definition lacks, so no
/// row is copied while the table has one. By the ID: a column that the table
/// dropped and added again is another one, and what only the file has is left
/// out.
#[test]
fn a_rewrite_is_refused_if_the_definition_lacks_a_column() {
    let file = || {
        evolved(&[
            ("id", Some(1), long(7)),
            ("a", Some(2), text("one")),
            ("gone", Some(5), text("old")),
        ])
    };
    let id = || field(1, "id", "long");
    let kept = serde_json::json!([id(), field(2, "a", "string")]);
    let row = copied_row(&kept, file()).unwrap();
    assert_eq!(row, [Some("7".into()), Some("one".into())]);
    for (fields, lost) in [
        (vec![id(), field(2, "a", "string")], "a"),
        (vec![field(3, "a", "string"), id()], "a"),
        (
            vec![id(), field(2, "a", "string"), field(4, "b", "long")],
            "a, b",
        ),
    ] {
        let error = declared_row(&fields.into(), &serde_json::json!([id()]), file()).unwrap_err();
        let want = format!(
            "unsupported table: the definition lacks these columns of table events: {lost}"
        );
        assert_eq!(error, want);
    }
}

/// The names stand as SQL writes them, and whole ones only.
#[test]
fn undeclared_columns_are_named_as_far_as_they_fit() {
    let names = ["w", "a \"b\"", "Zoë"].map(str::to_owned);
    let all = "\"w\", \"a \"\"b\"\"\", \"Zoë\"";
    assert_eq!(quoted_names(&names, 1024), all);
    assert_eq!(quoted_names(&names, all.len() + 6), all);
    for (room, want) in [
        (20, "\"w\", \"a \"\"b\"\"\", ..."),
        (9, "\"w\", ..."),
        (3, "..."),
    ] {
        assert_eq!(quoted_names(&names, room), want, "{room}");
    }
    assert_eq!(quoted_names(&[], 1024), "");
}

/// The type that counts is that of the column, and not of the name.
#[test]
fn a_rewrite_checks_the_type_of_the_column_it_copies() {
    let file = [("a", Some(2), long(5)), ("a", Some(3), text("new"))];
    let got = kept(&[field(3, "a", "string")], &file);
    assert_eq!(got, Ok(vec![Some("new".into())]));
    let error = kept(&[field(2, "a", "string")], &file).unwrap_err();
    assert!(
        error.contains("\"a\" is String in the table and Int64 in this file"),
        "{error}"
    );
}

/// A read does not find a renamed column, and neither does the rewrite.
#[test]
fn a_rewrite_refuses_a_renamed_column_as_the_read_does() {
    let file = [("a", Some(2), text("one")), ("b", Some(3), text("two"))];
    let mut wrong = vec![];
    for (what, fields, written) in [
        (
            "swapped",
            vec![field(3, "a", "string"), field(2, "b", "string")],
            "b",
        ),
        ("onto a dropped name", vec![field(3, "a", "string")], "b"),
        (
            "renamed",
            vec![field(2, "c", "string"), field(3, "b", "string")],
            "a",
        ),
    ] {
        let got = kept(&fields, &file);
        let says = format!("is written as {written:?} in this file");
        if !got.as_ref().is_err_and(|error| error.contains(&says)) {
            wrong.push((what, got));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A file from before a column was added has NULL in it, or its initial
/// default. A column that no file may lack is an error.
#[test]
fn a_rewrite_stores_what_an_added_column_reads_as() {
    let old = [("a", Some(2), text("one"))];
    let with = |key: &str, value: serde_json::Value, ty: &str| {
        let mut added = field(3, "b", ty);
        added[key] = value;
        kept(&[field(2, "a", "string"), added], &old)
    };
    let one = || Some("one".to_owned());
    let mut wrong = vec![];
    for (ty, value, cell) in [
        ("string", serde_json::json!(null), None),
        ("string", serde_json::json!("x"), Some("x")),
        ("long", serde_json::json!(8), Some("8")),
        ("double", serde_json::json!(1.5), Some("1.5")),
        ("boolean", serde_json::json!(true), Some("t")),
    ] {
        let got = with("initial-default", value, ty);
        if got != Ok(vec![one(), cell.map(str::to_owned)]) {
            wrong.push((ty, got));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    for got in [
        with("required", true.into(), "string"),
        with("initial-default", "2026-01-01".into(), "date"),
    ] {
        let error = got.unwrap_err();
        assert!(
            error.contains("column \"b\" not in parquet schema"),
            "{error}"
        );
    }
}

/// Without field IDs in the file the name decides, as in a read.
#[test]
fn a_rewrite_goes_by_the_name_in_a_file_without_ids() {
    let fields = serde_json::json!([field(1, "id", "long"), field(3, "a", "string")]);
    let named = |name| {
        let columns = [("id", None, long(7)), (name, None, text("one"))];
        copied_row(&fields, evolved(&columns)).map(|row| row[1].clone())
    };
    assert_eq!(named("a"), Ok(Some("one".into())));
    let error = named("b").unwrap_err();
    assert!(
        error.contains("column \"a\" not in parquet schema"),
        "{error}"
    );
}

/// A string is copied as its text, also from a column that the file does not
/// mark as text, and a binary value as its bytes.
#[test]
fn a_rewrite_copies_text_as_text_and_bytes_as_bytes() {
    for column in ["binary at (STRING)", "binary at (UTF8)", "binary at (JSON)"] {
        assert_eq!(
            copied("string", file(column, b"b")),
            Ok("b".into()),
            "{column}"
        );
    }
    for column in ["binary at", "binary at (ENUM)", "binary at (BSON)"] {
        for text in ["b", "", "\\x62", "Zoë"] {
            let copy = copied("string", file(column, text.as_bytes()));
            assert_eq!(copy, Ok(text.into()), "{column}");
        }
        let error = copied("string", file(column, b"b\xff")).unwrap_err();
        assert!(
            error.starts_with("row: ") && error.contains("\"at\" is an Iceberg String and holds"),
            "{column}: {error}"
        );
        let text = copied("binary", file(column, b"b\\\xff"));
        assert_eq!(text, Ok("\\x625cff".into()), "{column}");
    }
    let error = copied("string", file("binary at (JSON)", b"b\xff")).unwrap_err();
    assert!(
        error.starts_with("row: ") && error.contains("not valid UTF-8"),
        "{error}"
    );
}

/// Some engines embed an Arrow schema of long offsets. The reader goes by the
/// annotations of the file, which are the same.
#[test]
fn a_rewrite_copies_columns_of_long_offsets() {
    use arrow::array::{LargeBinaryArray, LargeStringArray};
    let text: ArrayRef = Arc::new(LargeStringArray::from(vec!["b"]));
    let bytes: ArrayRef = Arc::new(LargeBinaryArray::from(vec![&b"b"[..]]));
    for (held, at, cell) in [
        ("string", text.clone(), Some("b")),
        ("string", bytes.clone(), Some("b")),
        ("binary", bytes, Some("\\x62")),
        ("binary", text, None),
    ] {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![7]));
        let batch =
            arrow::record_batch::RecordBatch::try_from_iter([("id", id), ("at", at)]).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.into_inner().unwrap();
        match (copied(held, file), cell) {
            (Ok(copy), Some(cell)) => assert_eq!(copy, cell, "{held}"),
            (Err(error), None) => assert!(error.contains(" in this file, so a rewrite could")),
            (got, _) => panic!("{held}: {got:?}"),
        }
    }
}

/// Any other stored type could leave another value in the new file, for good:
/// a UUID as its digits, or the text `\x62` as the byte of `b`.
/// The rewrite goes by the type, and refuses it when it opens the file.
#[test]
fn a_rewrite_refuses_a_column_it_could_change() {
    let known = b"s3://b/abcdefghi";
    for (held, column, bytes, stored) in [
        (
            "string",
            "binary at (DECIMAL(9,2))",
            &b"\x02"[..],
            "Decimal128(9, 2)",
        ),
        (
            "string",
            "fixed_len_byte_array(16) at",
            known,
            "FixedSizeBinary(16)",
        ),
        (
            "string",
            "fixed_len_byte_array(4) at",
            b"bbbb",
            "FixedSizeBinary(4)",
        ),
        ("string", "int32 at", b"", "Int32"),
        ("string", "int32 at (DATE)", b"", "Date32"),
        ("string", "int64 at", b"", "Int64"),
        ("string", "boolean at", b"", "Boolean"),
        ("binary", "binary at (STRING)", b"\\x62", "Utf8"),
        ("binary", "binary at (UTF8)", b"\\142", "Utf8"),
        ("binary", "binary at (JSON)", b"\\142", "Utf8"),
    ] {
        let what = format!("{held} from {column}");
        let error = copied(held, file(column, bytes)).expect_err(&what);
        let held = if held == "string" { "String" } else { "Binary" };
        assert_eq!(
            error,
            format!(
                "unsupported table: column \"at\" is {held} in the table and {stored} in this \
                 file, so a rewrite could store other values than the file holds. Rewrite the \
                 table's files with an engine that stores the column as the table declares it"
            ),
            "{what}"
        );
    }
}

/// How the files of the walk below declare the column.
const STORED: [&str; 31] = [
    "boolean at",
    "int32 at",
    "int64 at",
    "int32 at (INTEGER(8,true))",
    "int64 at (INTEGER(64,false))",
    "float at",
    "double at",
    "int32 at (DECIMAL(9,1))",
    "int32 at (DECIMAL(9,2))",
    "int32 at (DECIMAL(9,3))",
    "int64 at (DECIMAL(18,2))",
    "binary at (DECIMAL(9,2))",
    "fixed_len_byte_array(16) at (DECIMAL(38,2))",
    "fixed_len_byte_array(16) at (DECIMAL(38,3))",
    "int32 at (DATE)",
    "int32 at (TIME(MILLIS,true))",
    "int64 at (TIME(MICROS,true))",
    "int64 at (TIME(NANOS,true))",
    "int64 at (TIMESTAMP(MILLIS,true))",
    "int64 at (TIMESTAMP(MICROS,true))",
    "int64 at (TIMESTAMP(MICROS,false))",
    "int64 at (TIMESTAMP(NANOS,false))",
    "int96 at",
    "binary at",
    "binary at (STRING)",
    "binary at (JSON)",
    "binary at (ENUM)",
    "fixed_len_byte_array(2) at (FLOAT16)",
    "fixed_len_byte_array(4) at",
    "fixed_len_byte_array(16) at",
    "fixed_len_byte_array(16) at (UUID)",
];

const INTEGERS: &[(&str, &str)] = &[("int32 at", "2"), ("int64 at", "2")];
const UUID: &str = "62626262-6262-6262-6262-626262626262";
const SIXTEEN: &str = "\\x62626262626262626262626262626262";

/// Each type of a table, the stored types that it takes, and the text that the
/// rewrite copies from each. The module doc 05 of the specs has the same list.
const COPIED: [(&str, &[(&str, &str)]); 13] = [
    ("boolean", &[("boolean at", "t")]),
    ("int", INTEGERS),
    ("long", INTEGERS),
    ("float", &[("float at", "0.5")]),
    (
        "double",
        &[("int32 at", "2"), ("float at", "0.5"), ("double at", "0.5")],
    ),
    (
        "decimal(9, 2)",
        &[
            ("int32 at", "2"),
            ("int64 at", "2"),
            ("int32 at (DECIMAL(9,1))", "0.2"),
            ("int32 at (DECIMAL(9,2))", "0.02"),
            ("int64 at (DECIMAL(18,2))", "0.02"),
            ("binary at (DECIMAL(9,2))", "0.98"),
            (
                "fixed_len_byte_array(16) at (DECIMAL(38,2))",
                "1307751841500077232133753393267187636.18",
            ),
        ],
    ),
    ("date", &[("int32 at (DATE)", "1970-01-03")]),
    (
        "time",
        &[
            ("int32 at (TIME(MILLIS,true))", "00:00:00.002000"),
            ("int64 at (TIME(MICROS,true))", "00:00:00.000002"),
            ("int64 at (TIME(NANOS,true))", "00:00:00.000000"),
        ],
    ),
    (
        "timestamp",
        &[
            ("int32 at (DATE)", "1970-01-03"),
            (
                "int64 at (TIMESTAMP(MILLIS,true))",
                "1970-01-01 00:00:00.002000+00",
            ),
            (
                "int64 at (TIMESTAMP(MICROS,true))",
                "1970-01-01 00:00:00.000002+00",
            ),
            (
                "int64 at (TIMESTAMP(MICROS,false))",
                "1970-01-01 00:00:00.000002+00",
            ),
            // Stored in microseconds, as the release notes say.
            (
                "int64 at (TIMESTAMP(NANOS,false))",
                "1970-01-01 00:00:00.000000+00",
            ),
            ("int96 at", "1970-01-01 00:00:00.000000+00"),
        ],
    ),
    (
        "timestamptz",
        &[
            (
                "int64 at (TIMESTAMP(MILLIS,true))",
                "1970-01-01 00:00:00.002000+00",
            ),
            (
                "int64 at (TIMESTAMP(MICROS,true))",
                "1970-01-01 00:00:00.000002+00",
            ),
            (
                "int64 at (TIMESTAMP(MICROS,false))",
                "1970-01-01 00:00:00.000002+00",
            ),
            (
                "int64 at (TIMESTAMP(NANOS,false))",
                "1970-01-01 00:00:00.000000+00",
            ),
            ("int96 at", "1970-01-01 00:00:00.000000+00"),
        ],
    ),
    (
        "string",
        &[
            ("binary at", "b"),
            ("binary at (STRING)", "b"),
            ("binary at (JSON)", "b"),
            ("binary at (ENUM)", "b"),
        ],
    ),
    (
        "uuid",
        &[
            ("fixed_len_byte_array(16) at", UUID),
            ("fixed_len_byte_array(16) at (UUID)", UUID),
            // The host reads it as a UUID, or fails.
            ("binary at (STRING)", "b"),
            ("binary at (JSON)", "b"),
        ],
    ),
    (
        "binary",
        &[
            ("binary at", "\\x62"),
            ("binary at (ENUM)", "\\x62"),
            ("fixed_len_byte_array(4) at", "\\x62626262"),
            ("fixed_len_byte_array(16) at", SIXTEEN),
            ("fixed_len_byte_array(16) at (UUID)", SIXTEEN),
        ],
    ),
];

/// Every pair of a table's type and a stored type: one of the list is copied,
/// and any other is refused when the rewrite opens the file.
#[test]
fn a_rewrite_copies_only_from_the_types_of_the_list() {
    let mut wrong = Vec::new();
    for (held, takes) in COPIED {
        for (column, _) in takes {
            assert!(STORED.contains(column), "{column}");
        }
        for column in STORED {
            let length = match column
                .split_once('(')
                .filter(|_| column.starts_with("fixed"))
            {
                Some((_, rest)) => rest.split(')').next().unwrap().parse().unwrap(),
                None => 1,
            };
            let want = takes.iter().find(|(stored, _)| *stored == column);
            let got = copied(held, file(column, &b"b".repeat(length)));
            let right = match (&got, want) {
                (Ok(text), Some((_, want))) => text == want,
                (Err(error), None) => {
                    error.starts_with("unsupported table: column \"at\" is ")
                        && error.contains(" in this file, so a rewrite could")
                }
                _ => false,
            };
            if !right {
                wrong.push(format!("{held} from {column}: {got:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A file without the column, or with another name for it, is not one that
/// stores it as another type. The error is that of the read.
#[test]
fn a_rewrite_names_a_column_that_the_file_lacks() {
    let error = copied("string", file("binary other (STRING)", b"b")).unwrap_err();
    assert!(
        error.contains("column \"at\" (Iceberg field ID 2) is written as \"other\" in this file"),
        "{error}"
    );
}
