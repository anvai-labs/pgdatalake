//! RULES §4 for the exports that do real work without an error of their own:
//! a panic becomes the value the caller already treats as a refusal.
//!
//! [`guarded`] trips a fault named after the export inside its boundary, so
//! an export that loses its guard no longer reaches the fault.

use super::*;
use crate::test_fault::{arm, fired};
use std::ptr::{null, null_mut};

fn refuses<T: PartialEq + std::fmt::Debug>(
    what: &'static str,
    expected: &T,
    mut call: impl FnMut() -> T,
) {
    arm(what);
    assert_eq!(call(), *expected, "{what}");
    assert!(fired(), "{what}: the export has no panic guard");
}

#[test]
fn freeing_a_handle_contains_a_panic() {
    // SAFETY: every export accepts a NULL handle.
    unsafe {
        refuses("scan free", &(), || pg_datalake_scan_free(null_mut()));
        refuses("stats head free", &(), || {
            pg_datalake_stats_head_free(null_mut());
        });
        refuses("rows close", &(), || pg_datalake_rows_close(null_mut()));
        refuses("scan file open configure", &(), || {
            pg_datalake_scan_file_open_configure(null_mut(), 1);
        });
        refuses("scan file open rewind", &(), || {
            pg_datalake_scan_file_open_rewind(null_mut());
        });
        refuses("write free", &(), || pg_datalake_write_free(null_mut()));
        refuses("managed read observation drop", &(), || {
            managed_read::pg_datalake_managed_read_observation_drop(null_mut());
        });
    }
}

/// Pruning is optional work: a refusal keeps the task or the wider hint.
#[test]
fn pruning_keeps_every_task_after_a_panic() {
    let field = CString::new("id").unwrap();
    // SAFETY: NULL sessions and a terminated name.
    unsafe {
        refuses("join next task", &3, || {
            pg_datalake_join_next_task_before(null(), 3, 9)
        });
        refuses("join next paired task", &3, || {
            pg_datalake_join_next_paired_task_before(
                null_mut(),
                3,
                9,
                null(),
                null(),
                null(),
                null(),
                0,
            )
        });
        refuses("join add range", &false, || {
            pg_datalake_join_add_range(null_mut(), field.as_ptr(), 0, 1, false)
        });
        refuses("top start", &false, || {
            pg_datalake_top_start(null_mut(), field.as_ptr(), false, 1, false, false)
        });
        refuses("top offer", &false, || {
            pg_datalake_top_offer(null_mut(), null(), 0, 0)
        });
        refuses(
            "top install",
            &PgDatalakeTopCutoff::TopCutoffDeclined,
            || pg_datalake_top_install(null_mut(), null_mut()),
        );
        refuses("join keeps task", &true, || {
            pg_datalake_join_keeps_task(null(), 0)
        });
        refuses("scan file open request", &1, || {
            pg_datalake_scan_file_open_request(null_mut(), 0)
        });
    }
}

/// The caller raises an error for a row it cannot prove, and leaves out the
/// statistics of a column it cannot read.
#[test]
fn row_identity_is_refused_after_a_panic() {
    // SAFETY: a NULL session.
    unsafe {
        refuses("v3 position is live", &false, || {
            pg_datalake_scan_v3_position_is_live(null(), 0, 0)
        });
        refuses("scan column stats", &false, || {
            pg_datalake_scan_column_stats_v2(null_mut(), 0, null_mut())
        });
    }
}

#[test]
fn exports_with_an_error_buffer_name_the_panic() {
    let text = CString::new("[]").unwrap();
    let null_ws = null_mut::<WriteSession>();
    let named = |what: &'static str, call: &dyn Fn(*mut c_char, usize) -> bool| {
        let mut reply = [0 as c_char; 256];
        arm(what);
        assert!(!call(reply.as_mut_ptr(), reply.len()), "{what}");
        assert!(fired(), "{what}: the export has no panic guard");
        // SAFETY: the buffer is zeroed and the exports terminate it.
        let said = unsafe { CStr::from_ptr(reply.as_ptr()) }.to_string_lossy();
        assert!(said.contains("internal panic"), "{what}: {said:?}");
    };
    // SAFETY: NULL handles, terminated strings and a writable buffer.
    unsafe {
        named("write push", &|err, len| {
            pg_datalake_write_push(null_ws, text.as_ptr(), err, len)
        });
        named("write push", &|err, len| {
            pg_datalake_write_push_sub(null_ws, text.as_ptr(), 1, err, len)
        });
        named("write set marker", &|err, len| {
            pg_datalake_write_set_marker(
                null_ws,
                text.as_ptr(),
                text.as_ptr(),
                text.as_ptr(),
                err,
                len,
            )
        });
        named("rows batch cell text", &|err, len| {
            !pg_datalake_rows_batch_cell_text(null_mut(), 0, 0, err, len).is_null()
        });
        named("instance directories", &|err, len| {
            pg_datalake_instance_dirs_valid(text.as_ptr(), text.as_ptr(), err, len)
        });
    }
}

#[test]
fn read_scopes_contain_a_panic_and_still_return_credit() {
    refuses("read scope enter", &(), || {
        pg_datalake_core_read_scope_enter(41, false);
    });
    refuses("read scope running", &(), || {
        pg_datalake_core_read_scope_set_running(41, false);
    });
    refuses("read scope leave", &false, || {
        pg_datalake_core_read_scope_leave(41)
    });
    refuses("read scope clear", &(), || {
        pg_datalake_core_read_scope_clear();
    });
    refuses("read scope command", &(), || {
        pg_datalake_core_read_scope_command(false);
    });
    refuses("table answers ask", &(), || {
        pg_datalake_core_table_answers_ask(false);
    });
    refuses("table answers drop", &(), || {
        pg_datalake_core_table_answers_drop();
    });
    refuses("plan scope enter", &(), || {
        pg_datalake_core_plan_scope_enter(false);
    });
    refuses("plan scope leave", &(), || {
        pg_datalake_core_plan_scope_leave();
    });
    refuses("plan loads adopt", &(), || {
        pg_datalake_core_plan_loads_adopt();
    });
    refuses("plan lists check", &0, || {
        pg_datalake_core_plan_lists_check(8, None)
    });
    refuses("plan loads drop", &(), || {
        pg_datalake_core_plan_loads_drop();
    });
}

/// Many exports return credit after their own work. A panic there must not
/// replace the outcome they already have, a rewrite commit's above all.
#[test]
fn returning_credit_never_replaces_an_outcome() {
    const POINT: &str = "return read credit";
    let bad = CString::new("not a plan").unwrap();
    let mut result = [0 as c_char; 2048];
    let mut status = PgDatalakeReadStatus::ReadOk;
    // SAFETY: NULL handles, terminated strings and writable buffers.
    unsafe {
        refuses(POINT, &(), || pg_datalake_scan_free(null_mut()));
        refuses(POINT, &(), || pg_datalake_rows_close(null_mut()));
        refuses(POINT, &true, || {
            pg_datalake_scan_import_plan(bad.as_ptr(), null(), null(), null_mut(), 0).is_null()
        });
        let mut read = null_mut::<ScanSession>();
        refuses(POINT, &true, || {
            read = return_read_handle(
                Err(ReadError::unsupported("refused")),
                &raw mut status,
                null_mut(),
                0,
            );
            read.is_null()
        });
        assert!(!matches!(status, PgDatalakeReadStatus::ReadOk));
        let (buf, len) = (result.as_mut_ptr(), result.len());
        let mut code = 0;
        refuses(POINT, &true, || {
            code = rewrite::pg_datalake_rewrite_commit(null_mut(), buf, len, null_mut(), 0);
            code != 0
        });
    }
    refuses(POINT, &(), || pg_datalake_core_read_scope_clear());
    refuses(POINT, &(), || pg_datalake_core_reuse_max_bytes_set(1 << 20));
}

/// The caller looks for a successor owner while a release is pending, so a
/// failed attempt to send it must not read as "nothing left".
#[test]
fn a_failed_credit_return_is_still_pending() {
    crate::memory::front::set_enabled(true);
    crate::memory::front::release(5);
    refuses("return read credit", &true, || {
        pg_datalake_core_read_scope_leave(0)
    });
    crate::memory::front::set_enabled(false);
}

/// Settings apply from a GUC assign hook, which must not raise.
#[test]
fn cache_settings_contain_a_panic() {
    refuses("stats memo capacity", &(), || {
        pg_datalake_stats_memo_capacity(8);
    });
    refuses("disk cache size", &(), || {
        pg_datalake_core_disk_cache_set_kb(0);
    });
    refuses("data cache size", &(), || {
        pg_datalake_core_data_cache_set_kb(0);
    });
    // SAFETY: the export takes no pointer.
    refuses("cache init", &(), || unsafe {
        pg_datalake_core_cache_init(1 << 20);
    });
    refuses("metadata store size", &(), || {
        pg_datalake_core_reuse_max_bytes_set(1 << 20);
    });
    refuses("validation shadow configure", &(), || {
        pg_datalake_validation_shadow_configure(false, 0);
    });
}

/// The caller parses the document, so a refusal is still one.
#[test]
fn memory_statistics_stay_a_document_after_a_panic() {
    let mut out = [1 as c_char; 64];
    arm("memory statistics");
    // SAFETY: a writable buffer and no owner document.
    let len = unsafe { pg_datalake_core_memory_stats(out.as_mut_ptr(), out.len(), null()) };
    assert!(fired(), "the export has no panic guard");
    // SAFETY: the export terminated the buffer.
    let text = unsafe { CStr::from_ptr(out.as_ptr()) }.to_str().unwrap();
    assert_eq!((len, text), (4, "null"));
}

#[cfg(target_os = "linux")]
#[test]
fn the_instance_owner_contains_a_panic() {
    let path = CString::new("/nonexistent/owner.sock").unwrap();
    let mut out = [0 as c_char; 64];
    let (buf, cap) = (out.as_mut_ptr(), out.len());
    refuses("instance limits", &(), || {
        pg_datalake_instance_limits(1 << 20, 0);
    });
    refuses("instance reconfigure", &(), || unsafe {
        pg_datalake_instance_reconfigure(null(), 0, null());
    });
    refuses("instance reconcile", &(), || {
        pg_datalake_instance_reconcile();
    });
    refuses("instance stop", &(), || pg_datalake_instance_stop());
    // SAFETY: a terminated path and a writable buffer.
    unsafe {
        refuses("instance warning", &0, || {
            pg_datalake_instance_warning(buf, cap)
        });
        refuses("instance status", &0, || {
            pg_datalake_instance_status(path.as_ptr(), buf, cap)
        });
    }
}

/// Nothing was sent yet, so the failure is a definite one.
#[test]
fn a_panic_before_an_overwrite_commit_is_not_an_unknown_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let ws = super::tests::open_session_for_session_tests(
        dir.path(),
        r#"{"id": 1, "name": "id", "required": false, "type": "long"}"#,
        r#"[{"name": "id", "type": "long"}]"#,
    );
    let list = CString::new("[]").unwrap();
    // SAFETY: a live handle, freed once, and a terminated list.
    unsafe {
        (*ws).last_commit_failure = PgDatalakeCommitFailure::Unknown;
        refuses("overwrite commit", &true, || {
            pg_datalake_write_commit_overwrite(ws, list.as_ptr(), 0, null_mut(), 0).is_null()
        });
        assert!(matches!(
            (*ws).last_commit_failure,
            PgDatalakeCommitFailure::Other
        ));
        pg_datalake_write_free(ws);
    }
}

/// The catalog may have accepted the replacement before the panic, so the
/// caller must reconcile, not start over.
#[test]
fn a_panic_in_a_rewrite_commit_is_an_unknown_outcome() {
    let mut result = [0 as c_char; 2048];
    // SAFETY: a NULL handle and writable buffers.
    refuses("rewrite commit", &-3, || unsafe {
        let (buf, len) = (result.as_mut_ptr(), result.len());
        rewrite::pg_datalake_rewrite_commit(null_mut(), buf, len, null_mut(), 0)
    });
}
