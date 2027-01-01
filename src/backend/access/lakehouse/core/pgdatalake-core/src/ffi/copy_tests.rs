//! The copy-on-write rewrite of an `UPDATE`, `DELETE` or `MERGE` takes the
//! rows it keeps as text. It may copy a column only if that text is the value.

use super::timestamp_range_tests::{keep_reading, said, table};
use super::*;
use arrow::datatypes::TimeUnit;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, FixedLenByteArrayType, Int32Type, Int64Type,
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
        "int32" => out.typed::<Int32Type>().write_batch(&[2], None, None),
        "int64" => out.typed::<Int64Type>().write_batch(&[2], None, None),
        other => panic!("{other}"),
    }
    .unwrap();
    out.close().unwrap();
    group.close().unwrap();
    writer.into_inner().unwrap()
}

/// What the rewrite reads in `at` of a file, for a table that holds it as
/// `held`. An error is the one of the open, before any row.
fn copied(held: &str, file: Vec<u8>) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let catalog = table(dir.path(), TimeUnit::Microsecond, 7);
    let data = dir.path().join("table").join("data");
    std::fs::write(data.join("b.parquet"), file).unwrap();
    let pointer = dir.path().join("00000-x.metadata.json");
    let metadata = std::fs::read_to_string(&pointer).unwrap();
    std::fs::write(
        &pointer,
        metadata.replace("\"timestamp\"", &format!("{held:?}")),
    )
    .unwrap();
    let endpoint = CString::new(format!("http://{}", catalog.address)).unwrap();
    let columns = serde_json::json!([
        {"name": "id", "type": "long"}, {"name": "at", "type": held}]);
    let columns = CString::new(columns.to_string()).unwrap();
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
            cr#"["id", "at"]"#.as_ptr(),
            Some(keep_reading),
            err.as_mut_ptr(),
            err.len(),
        );
        let got = if rows.is_null() {
            Err(said(&err))
        } else {
            let status = pg_datalake_rows_next(rows, err.as_mut_ptr(), err.len());
            assert_eq!(status, 0, "{held}: {}", said(&err));
            let cell = CStr::from_ptr(pg_datalake_rows_col_text(rows, 1));
            Ok(cell.to_str().unwrap().to_owned())
        };
        pg_datalake_rows_close(rows);
        pg_datalake_write_free(session);
        got
    }
}

/// A string is copied from a column that the file marks as text, and a binary
/// value from one that it does not.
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
        let text = copied("binary", file(column, b"b\\\xff"));
        assert_eq!(text, Ok("\\x625cff".into()), "{column}");
    }
}

/// Some engines embed an Arrow schema of long offsets. The reader goes by the
/// annotations of the file, which are the same.
#[test]
fn a_rewrite_copies_columns_of_long_offsets() {
    use arrow::array::{ArrayRef, Int64Array, LargeBinaryArray, LargeStringArray};
    let text: ArrayRef = Arc::new(LargeStringArray::from(vec!["b"]));
    let bytes: ArrayRef = Arc::new(LargeBinaryArray::from(vec![&b"b"[..]]));
    for (held, other, at, cell) in [
        ("string", "binary", text, "b"),
        ("binary", "string", bytes, "\\x62"),
    ] {
        let id: ArrayRef = Arc::new(Int64Array::from(vec![7]));
        let batch =
            arrow::record_batch::RecordBatch::try_from_iter([("id", id), ("at", at)]).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.into_inner().unwrap();
        assert_eq!(copied(held, file.clone()), Ok(cell.into()), "{held}");
        let error = copied(other, file).unwrap_err();
        assert!(
            error.contains(" in this file, so a rewrite could"),
            "{error}"
        );
    }
}

/// Any other stored type could leave another value in the new file, for good:
/// the bytes of `b` as the text `\x62`, or the text `\x62` as the byte of `b`.
/// The rewrite goes by the type, and refuses it when it opens the file.
#[test]
fn a_rewrite_refuses_a_column_it_could_change() {
    let known = b"s3://b/abcdefghi";
    for (held, column, bytes, stored) in [
        ("string", "binary at", &b"b"[..], "Binary"),
        ("string", "binary at (ENUM)", b"b", "Binary"),
        ("string", "binary at (BSON)", b"b", "Binary"),
        (
            "string",
            "binary at (DECIMAL(9,2))",
            b"\x02",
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
        (
            "binary",
            "fixed_len_byte_array(16) at",
            known,
            "FixedSizeBinary(16)",
        ),
    ] {
        let what = format!("{held} from {column}");
        let error = copied(held, file(column, bytes)).expect_err(&what);
        let held = if held == "string" { "String" } else { "Binary" };
        let advice = if held == "String" && stored == "Binary" {
            "that reads these bytes as text and writes the string annotation, or wait for a \
             release that reads them"
        } else {
            "that stores the column as the table declares it"
        };
        assert_eq!(
            error,
            format!(
                "storage decode error: column \"at\" is {held} in the table and {stored} in this \
                 file, so a rewrite could store other values than the file holds. Rewrite the \
                 table's files with an engine {advice}"
            ),
            "{what}"
        );
    }
}

/// A column that the file lacks is not one of another type. The read names it.
#[test]
fn a_rewrite_names_a_column_that_the_file_lacks() {
    let error = copied("string", file("binary other (STRING)", b"b")).unwrap_err();
    assert!(
        error.contains("column \"at\" not in parquet schema"),
        "{error}"
    );
}
