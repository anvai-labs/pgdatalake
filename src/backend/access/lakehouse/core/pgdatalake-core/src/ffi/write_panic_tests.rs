//! RULES §4: a panic below a write-session export becomes the export's own
//! error. One that escaped an `extern "C"` function would abort the backend,
//! and the postmaster would restart every other session with it.

use super::tests::open_session_for_session_tests;
use super::*;
use crate::test_fault::{arm, arm_error, fired};

const FIELDS: &str = r#"{"id": 1, "name": "id", "required": false, "type": "long"}"#;
const COLUMNS: &str = r#"[{"name": "id", "type": "long"}]"#;

struct Reply([c_char; 1024]);

impl Reply {
    fn new() -> Self {
        Self([0; 1024])
    }

    fn ptr(&mut self) -> *mut c_char {
        self.0.as_mut_ptr()
    }

    fn text(&self) -> String {
        // SAFETY: the exports terminate what they write; the rest is zero.
        unsafe { CStr::from_ptr(self.0.as_ptr()) }
            .to_string_lossy()
            .into_owned()
    }
}

/// Arm `point`, call the export, and require its message to name the panic.
fn faulted<T>(point: &'static str, call: impl FnOnce(*mut c_char, usize) -> T) -> T {
    arm(point);
    reached(point, call)
}

/// Call the export and require it to report the fault already armed.
fn reached<T>(point: &'static str, call: impl FnOnce(*mut c_char, usize) -> T) -> T {
    let mut reply = Reply::new();
    let result = call(reply.ptr(), reply.0.len());
    assert!(fired(), "{point}: the export never reached the fault");
    let text = reply.text();
    assert!(text.contains(point), "{point}: message was {text:?}");
    result
}

fn push(ws: *mut WriteSession, subid: u32) {
    try_push(ws, subid).unwrap();
}

fn try_push(ws: *mut WriteSession, subid: u32) -> Result<(), String> {
    let mut reply = Reply::new();
    let row = CString::new(format!("[{subid}]")).unwrap();
    // SAFETY: a live handle, a terminated row and a writable buffer.
    let pushed =
        unsafe { pg_datalake_write_push_sub(ws, row.as_ptr(), subid, reply.ptr(), reply.0.len()) };
    if pushed {
        Ok(())
    } else {
        Err(reply.text())
    }
}

fn discard(ws: *mut WriteSession, from: u32) -> i64 {
    let mut reply = Reply::new();
    // SAFETY: a live handle and a writable buffer.
    unsafe { pg_datalake_write_discard_from(ws, from, reply.ptr(), reply.0.len()) }
}

fn flush(ws: *mut WriteSession) -> Result<(), String> {
    // SAFETY: a live handle, which no one else borrows.
    flush_writer_buffer(unsafe { &mut *ws })
}

#[test]
fn opening_a_catalog_client_reports_a_panic() {
    let endpoint = CString::new("http://127.0.0.1:9").unwrap();
    let name = CString::new("t").unwrap();
    let columns = CString::new(COLUMNS).unwrap();
    let null = std::ptr::null();
    let mut kind = 7;
    let ws = faulted("catalog client", |err, len| unsafe {
        pg_datalake_write_new(
            endpoint.as_ptr(),
            null,
            null,
            name.as_ptr(),
            name.as_ptr(),
            null,
            null,
            null,
            columns.as_ptr(),
            err,
            len,
            &raw mut kind,
        )
    });
    assert!(ws.is_null());
    assert_eq!(kind, 0);

    let mut kind = 7;
    let location = faulted("catalog client", |err, len| unsafe {
        pg_datalake_create_table(
            endpoint.as_ptr(),
            null,
            null,
            name.as_ptr(),
            name.as_ptr(),
            null,
            null,
            null,
            columns.as_ptr(),
            err,
            len,
            &raw mut kind,
        )
    });
    assert!(location.is_null());
    // 1 would tell the caller that the table already exists.
    assert_eq!(kind, 0);
}

#[test]
fn reading_the_catalog_for_a_publication_reports_a_panic() {
    const POINT: &str = "resolve metadata";
    let dir = tempfile::tempdir().unwrap();
    let ws = open_session_for_session_tests(dir.path(), FIELDS, COLUMNS);
    let ids = CString::new("1").unwrap();
    // SAFETY: the test owns the only pointer to this live session.
    unsafe {
        (*ws).ledger_id = Some("ledger".into());
        (*ws).marker = Some(crate::catalog::publication::LegacyMarker::from_digest(
            [7; 32],
            vec![1],
            "ledger".into(),
        ));
        assert_eq!(
            faulted(POINT, |err, len| pg_datalake_write_certified_target(
                ws, err, len
            )),
            -1
        );
        assert!(faulted(POINT, |err, len| pg_datalake_write_find_published(
            ws,
            ids.as_ptr(),
            err,
            len
        ))
        .is_null());
        assert_eq!(
            faulted(POINT, |err, len| pg_datalake_write_newest_snapshot(
                ws,
                ids.as_ptr(),
                0,
                err,
                len
            )),
            -1
        );
        assert_eq!(
            faulted(POINT, |err, len| pg_datalake_write_verify_marker(
                ws, err, len
            )),
            0
        );
        pg_datalake_write_free(ws);
    }
}

/// The caller only warns about a failed discard, because an abort callback
/// may not raise. The session itself must then refuse to publish, whether the
/// discard panicked or returned an error.
#[test]
fn a_failed_discard_never_publishes_the_aborted_rows() {
    const POINT: &str = "discard buffer";
    for arm_fault in [arm, arm_error] {
        let dir = tempfile::tempdir().unwrap();
        let ws = open_session_for_session_tests(dir.path(), FIELDS, COLUMNS);
        push(ws, 1);
        push(ws, 2);

        arm_fault(POINT);
        let discarded = reached(POINT, |err, len| unsafe {
            pg_datalake_write_discard_from(ws, 2, err, len)
        });
        assert_eq!(discarded, -1);
        // A younger rollback does not cover the aborted row.
        assert_eq!(discard(ws, 3), 0);
        for refused in [try_push(ws, 1), try_push(ws, 2), flush(ws)] {
            let text = refused.expect_err("the aborted row could reach the next commit");
            assert!(text.contains("flush or discard failed"), "{text}");
        }
        let mut reply = Reply::new();
        // SAFETY: a live handle and a writable buffer.
        unsafe {
            assert!(pg_datalake_write_commit(ws, 0, reply.ptr(), reply.0.len()).is_null());
            assert!(matches!(
                pg_datalake_write_last_commit_failure(ws),
                PgDatalakeCommitFailure::Flush
            ));
        }
        let text = reply.text();
        assert!(
            text.starts_with("write flush: earlier file flush"),
            "{text}"
        );

        // A rollback that covers it leaves only the parent's row.
        assert_eq!(discard(ws, 2), 1);
        push(ws, 1);
        flush(ws).unwrap();
        // SAFETY: a live handle, freed once.
        unsafe {
            assert_eq!(pg_datalake_write_pending_rows(ws), 2);
            pg_datalake_write_free(ws);
        }
    }
}
