//! A count of milliseconds that microseconds cannot hold, at the exports that
//! hand cells on: rows one by one, rows by batches, and a rewrite.

use super::*;
use arrow::array::{ArrayRef, Int64Array, TimestampMicrosecondArray, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use std::ffi::CStr;
use std::path::Path;
use std::sync::Arc;

/// The first count of milliseconds that microseconds cannot hold.
const BEYOND: i64 = i64::MAX / 1_000 + 1;

fn refusal() -> String {
    format!("storage decode error: column \"at\" value {BEYOND} ms: timestamp out of range")
}

/// A file of `(id, at)` with the field IDs 1 and 2, `at` in `unit`.
fn write(path: &Path, unit: TimeUnit, rows: &[(i64, i64)]) {
    let field = |name: &str, kind, id: &str| {
        let id = [("PARQUET:field_id".to_owned(), id.to_owned())];
        Field::new(name, kind, true).with_metadata(id)
    };
    let schema = Schema::new(vec![
        field("id", DataType::Int64, "1"),
        field("at", DataType::Timestamp(unit, None), "2"),
    ]);
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)));
    let moments = rows.iter().map(|row| row.1);
    let moments: ArrayRef = if unit == TimeUnit::Millisecond {
        Arc::new(TimestampMillisecondArray::from_iter_values(moments))
    } else {
        Arc::new(TimestampMicrosecondArray::from_iter_values(moments))
    };
    let batch = RecordBatch::try_new(Arc::new(schema), vec![ids, moments]).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A cursor over `moments.parquet` that is bound to no table schema, as a
/// read without a scoped root is.
fn cursor(dir: &Path) -> crate::parquet::ParquetRows {
    crate::storage::test_allow_local_stores();
    let location = crate::storage::parse_location(&format!("file://{}", dir.display())).unwrap();
    let io = crate::storage::StorageIo::open(&location, None).unwrap();
    crate::parquet::ParquetRows::open(&io, "moments.parquet", &["id", "at"]).unwrap()
}

fn handle(dir: &Path) -> *mut RowsHandle {
    Box::into_raw(Box::new(RowsHandle {
        rows: cursor(dir),
        completed_visible_file: None,
        rows_given: None,
        current_row: Vec::new(),
        current_null: Vec::new(),
        last_err: None,
        last_status: PgDatalakeReadStatus::ReadOk,
        current_batch: None,
        batch_cols: Vec::new(),
        fallback_cell: CString::default(),
    }))
}

pub(super) fn said(err: &[c_char]) -> String {
    unsafe { CStr::from_ptr(err.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

/// The row export refuses the row that the batch export refuses, with its
/// status and its text. Neither hands the host a NULL or a wrapped moment.
#[test]
fn the_row_export_refuses_a_moment_beyond_microseconds_as_the_batch_export_does() {
    let dir = tempfile::tempdir().unwrap();
    let rows = [(10, 7), (11, BEYOND), (12, 9)];
    write(
        &dir.path().join("moments.parquet"),
        TimeUnit::Millisecond,
        &rows,
    );
    let mut err = [0 as c_char; 1024];
    unsafe {
        let batches = handle(dir.path());
        let mut batch: PgDatalakeRowBatch = std::mem::zeroed();
        let status = pg_datalake_rows_batch_next(batches, &raw mut batch, err.as_mut_ptr(), 1024);
        let by_batches = (status, pg_datalake_rows_failure_status(batches), said(&err));
        assert_eq!(by_batches.0, 2);
        assert_eq!(by_batches.2, refusal());
        pg_datalake_rows_close(batches);

        err.fill(0);
        let rows = handle(dir.path());
        assert_eq!(pg_datalake_rows_next(rows, err.as_mut_ptr(), 1024), 0);
        let cell = |column| CStr::from_ptr(pg_datalake_rows_col_text(rows, column));
        assert_eq!(cell(0).to_str(), Ok("10"));
        assert_eq!(cell(1).to_str(), Ok("1970-01-01 00:00:00.007000+00"));
        let status = pg_datalake_rows_next(rows, err.as_mut_ptr(), 1024);
        let by_rows = (status, pg_datalake_rows_failure_status(rows), said(&err));
        assert_eq!(by_rows, by_batches);
        // The failure is terminal: the row after it is not handed on.
        assert_eq!(pg_datalake_rows_next(rows, err.as_mut_ptr(), 1024), 2);
        pg_datalake_rows_close(rows);
    }
}

/// The cell a rewrite copies refuses the moment as the other cells do. It
/// never becomes a NULL or another moment in the new file.
#[test]
fn the_cell_of_a_rewrite_refuses_a_moment_beyond_microseconds() {
    let dir = tempfile::tempdir().unwrap();
    let rows = [(10, 7), (11, BEYOND)];
    write(
        &dir.path().join("moments.parquet"),
        TimeUnit::Millisecond,
        &rows,
    );
    let mut rows = cursor(dir.path());
    assert!(rows.advance().unwrap());
    let moment = rows.rewrite_value(1).unwrap();
    assert_eq!(moment, crate::parquet::CellValue::TimestampMicros(7_000));
    assert!(rows.advance().unwrap());
    assert_eq!(rows.rewrite_value(1).unwrap_err().to_string(), refusal());
}

/// A catalog on loopback that ends with the test that started it.
pub(super) struct Catalog {
    pub(super) address: String,
    server: Arc<tiny_http::Server>,
    serving: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Catalog {
    fn drop(&mut self) {
        self.server.unblock();
        if let Some(serving) = self.serving.take() {
            serving.join().unwrap();
        }
    }
}

/// A table of two data files of `(id, at)`, the second with `at` in `unit`,
/// and a catalog that names it.
pub(super) fn table(dir: &Path, unit: TimeUnit, second: i64) -> Catalog {
    crate::storage::test_allow_local_stores();
    let location = format!("file://{}", dir.join("table").display());
    std::fs::create_dir_all(dir.join("table").join("data")).unwrap();
    std::fs::create_dir_all(dir.join("table").join("metadata")).unwrap();
    let micros = TimeUnit::Microsecond;
    let files: Vec<_> = [("a.parquet", micros, 7), ("b.parquet", unit, second)]
        .into_iter()
        .zip(1..)
        .map(|((name, unit, moment), id)| {
            let path = dir.join("table").join("data").join(name);
            write(&path, unit, &[(id, moment)]);
            crate::snapshot_write::NewDataFile {
                file_path: format!("{location}/data/{name}"),
                record_count: 1,
                file_size_in_bytes: i64::try_from(path.metadata().unwrap().len()).unwrap(),
                ..Default::default()
            }
        })
        .collect();
    let manifest = crate::snapshot_write::build_manifest_bytes(&files, &[], 42, 3).unwrap();
    std::fs::write(
        dir.join("table").join("metadata").join("m0.avro"),
        &manifest,
    )
    .unwrap();
    let list =
        crate::snapshot_write::build_manifest_list_bytes(&[crate::manifest::ManifestListEntry {
            manifest_path: format!("{location}/metadata/m0.avro"),
            manifest_length: i64::try_from(manifest.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 42,
            added_files_count: Some(2),
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: Some(2),
            existing_rows_count: None,
            deleted_rows_count: None,
            sequence_number: Some(3),
            min_sequence_number: Some(3),
        }])
        .unwrap();
    std::fs::write(dir.join("table").join("metadata").join("snap.avro"), list).unwrap();
    let metadata = serde_json::json!({
        "format-version": 2,
        "table-uuid": "1ca92afa-70b9-4d02-9ba6-7ee1a3ac0f5e",
        "location": location,
        "last-sequence-number": 3,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "long"},
            {"id": 2, "name": "at", "required": false, "type": "timestamp"}]}],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "snapshots": [{"snapshot-id": 42, "sequence-number": 3,
                       "timestamp-ms": 1_712_345_678_000_i64,
                       "manifest-list": format!("{location}/metadata/snap.avro"),
                       "summary": {"operation": "append", "added-records": "2"}}],
        "current-snapshot-id": 42,
    });
    let pointer = dir.join("00000-x.metadata.json");
    std::fs::write(&pointer, metadata.to_string()).unwrap();
    let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
    let address = server.server_addr().to_string();
    let requests = Arc::clone(&server);
    let serving = std::thread::spawn(move || {
        while let Ok(request) = requests.recv() {
            let body = if request.url().contains("/v1/config") {
                r#"{"defaults": {"prefix": "pfx"}, "overrides": {}}"#.to_owned()
            } else {
                serde_json::json!({
                    "metadata-location": format!("file://{}", pointer.display()),
                    "config": {},
                })
                .to_string()
            };
            let kind = tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap();
            let _ = request.respond(tiny_http::Response::from_string(body).with_header(kind));
        }
    });
    Catalog {
        address,
        server,
        serving: Some(serving),
    }
}

/// A write session on the table of `catalog`, whose schema holds `at` as a
/// timestamp in microseconds.
fn session(catalog: &Catalog) -> *mut WriteSession {
    let endpoint = CString::new(format!("http://{}", catalog.address)).unwrap();
    let columns = cr#"[{"name": "id", "type": "long"}, {"name": "at", "type": "timestamp"}]"#;
    let mut err = [0 as c_char; 1024];
    let session = unsafe {
        pg_datalake_write_new(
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
        )
    };
    assert!(!session.is_null(), "{}", said(&err));
    session
}

/// Prepare a rewrite of both files: its status, its receipt or its error, and
/// the data files the table then holds.
fn rewrite(dir: &Path, unit: TimeUnit, second: i64) -> (i32, String, Vec<String>) {
    let catalog = table(dir, unit, second);
    let mut err = [0 as c_char; 1024];
    let mut receipt = [0 as c_char; 2048];
    let status = unsafe {
        let session = session(&catalog);
        let status = pg_datalake_rewrite_prepare(
            session,
            42,
            0,
            2,
            0,
            1 << 30,
            0,
            0,
            false,
            false,
            false,
            receipt.as_mut_ptr(),
            receipt.len(),
            err.as_mut_ptr(),
            err.len(),
        );
        pg_datalake_write_free(session);
        status
    };
    let mut held: Vec<String> = std::fs::read_dir(dir.join("table").join("data"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    held.sort();
    let text = if status == 0 {
        said(&receipt)
    } else {
        said(&err)
    };
    (status, text, held)
}

/// A rewrite binds each file to the table's schema, which holds microseconds.
/// It refuses a file of milliseconds when it opens it, before any cell, and
/// writes no file. A file of microseconds is rewritten.
#[test]
fn a_rewrite_refuses_a_file_of_milliseconds_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (status, receipt, held) = rewrite(dir.path(), TimeUnit::Microsecond, 9);
    assert_eq!(status, 0, "{receipt}");
    assert!(receipt.contains(r#""status":"prepared""#), "{receipt}");
    assert_eq!(held.len(), 3, "{held:?}");

    let refused = "storage decode error: field \"at\" has incompatible physical type \
                   Timestamp(ms) for Iceberg Timestamp";
    for moment in [9, BEYOND] {
        let dir = tempfile::tempdir().unwrap();
        let (status, error, held) = rewrite(dir.path(), TimeUnit::Millisecond, moment);
        assert_eq!((status, error.as_str()), (-1, refused), "{moment}");
        assert_eq!(held, ["a.parquet", "b.parquet"], "{moment}");
    }
}

/// A host probe that never asks to stop.
pub(super) extern "C" fn keep_reading() -> bool {
    false
}

/// The copy-on-write rewrite of an `UPDATE` or `DELETE` reads each file it
/// replaces by its path, bound to no schema: it opens a file of milliseconds
/// that the rewrite of data files refuses, and converts every row. A moment
/// that fits is read, and one beyond microseconds ends the read for good.
#[test]
fn the_copy_on_write_read_is_unbound_and_refuses_a_moment_beyond_microseconds() {
    for (moment, wanted) in [
        (9, Ok("1970-01-01 00:00:00.009000+00")),
        (BEYOND, Err(refusal())),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let catalog = table(dir.path(), TimeUnit::Millisecond, moment);
        let path = format!("file://{}/table/data/b.parquet", dir.path().display());
        let path = CString::new(path).unwrap();
        let mut err = [0 as c_char; 1024];
        unsafe {
            let session = session(&catalog);
            let rows = pg_datalake_rows_open_path_interruptible(
                session,
                path.as_ptr(),
                cr#"["id", "at"]"#.as_ptr(),
                Some(keep_reading),
                err.as_mut_ptr(),
                err.len(),
            );
            assert!(!rows.is_null(), "{}", said(&err));
            let status = pg_datalake_rows_next(rows, err.as_mut_ptr(), err.len());
            let failure = pg_datalake_rows_failure_status(rows);
            match wanted {
                Ok(text) => {
                    assert_eq!((status, failure), (0, PgDatalakeReadStatus::ReadOk));
                    let cell = CStr::from_ptr(pg_datalake_rows_col_text(rows, 1));
                    assert_eq!(cell.to_str(), Ok(text));
                    assert_eq!(pg_datalake_rows_next(rows, err.as_mut_ptr(), err.len()), 1);
                }
                Err(text) => {
                    let unavailable = PgDatalakeReadStatus::ReadUnavailable;
                    assert_eq!((status, failure, said(&err)), (2, unavailable, text));
                    assert_eq!(pg_datalake_rows_next(rows, err.as_mut_ptr(), err.len()), 2);
                }
            }
            pg_datalake_rows_close(rows);
            pg_datalake_write_free(session);
        }
    }
}
