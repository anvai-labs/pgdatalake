use super::*;
use crate::read_task_tests::scan_helpers::ffi_fixture;
use crate::storage::ReadCancellation;
use std::mem::MaybeUninit;
use std::ptr;

fn stats(id: u64) -> Option<(u64, u64, u64, u64)> {
    let mut out = PgDatalakeScanHelperStats {
        files_skipped: 1,
        files_opened: 2,
        bytes_opened: 5,
        row_groups_total: 3,
        row_groups_pruned: 4,
        page_rows_skipped: 6,
        decode_rows_skipped: 7,
    };
    // SAFETY: out is independent writable storage for the call.
    if unsafe { pg_datalake_scan_helpers_stats(id, &raw mut out) } {
        Some((
            out.files_skipped,
            out.files_opened,
            out.row_groups_total,
            out.row_groups_pruned,
        ))
    } else {
        assert_eq!(out, PgDatalakeScanHelperStats::default());
        None
    }
}

#[derive(Default)]
struct Error([c_char; 32]);

impl Error {
    fn text(&self) -> &str {
        unsafe { CStr::from_ptr(self.0.as_ptr()) }.to_str().unwrap()
    }

    fn begin(
        &mut self,
        session: &ScanSession,
        projection: &CStr,
        probe: Option<extern "C" fn() -> bool>,
    ) -> u64 {
        unsafe {
            pg_datalake_scan_helpers_begin(
                session,
                projection.as_ptr(),
                2,
                2,
                1 << 20,
                probe,
                self.0.as_mut_ptr(),
                self.0.len(),
            )
        }
    }

    fn open(&mut self, id: u64, grant: u32) -> i32 {
        unsafe { pg_datalake_scan_helpers_open(id, grant, None, self.0.as_mut_ptr(), self.0.len()) }
    }

    fn next(&mut self, id: u64) -> Result<(u64, PgDatalakeRowBatch), i32> {
        loop {
            match self.pull(id) {
                Err(n) if n < 0 => {
                    if self.open(id, n.unsigned_abs()) != 0 {
                        return Err(2);
                    }
                }
                other => return other,
            }
        }
    }

    fn pull(&mut self, id: u64) -> Result<(u64, PgDatalakeRowBatch), i32> {
        let mut out = MaybeUninit::uninit();
        let mut file = u64::MAX;
        unsafe {
            let status = pg_datalake_scan_helpers_next_batch(
                id,
                &raw mut file,
                out.as_mut_ptr(),
                self.0.as_mut_ptr(),
                self.0.len(),
            );
            if status == 0 {
                Ok((file, out.assume_init()))
            } else {
                Err(status)
            }
        }
    }

    fn cell(&mut self, id: u64, col: u64, row: u64) -> Result<String, String> {
        self.0.fill(0);
        // SAFETY: disjoint writable error storage. Copy the result before
        // any further call on this handle.
        unsafe {
            let out = pg_datalake_scan_helpers_batch_cell_text(
                id,
                col,
                row,
                self.0.as_mut_ptr(),
                self.0.len(),
            );
            if out.is_null() {
                Err(self.text().to_owned())
            } else {
                Ok(CStr::from_ptr(out).to_str().unwrap().to_owned())
            }
        }
    }

    fn stop(&mut self, id: u64) -> i32 {
        unsafe { pg_datalake_scan_helpers_stop(id, self.0.as_mut_ptr(), self.0.len()) }
    }
}

#[test]
fn null_bad_foreign_and_stale_handles_never_alias_or_double_free() {
    let mut err = Error::default();
    unsafe {
        assert_eq!(
            pg_datalake_scan_helpers_begin(
                ptr::null(),
                ptr::null(),
                1,
                1,
                1,
                None,
                err.0.as_mut_ptr(),
                err.0.len()
            ),
            0
        );
    }
    assert!(err.text().contains("session"));
    for invalid in [0, u64::MAX] {
        assert_eq!(stats(invalid), None);
        assert!(matches!(err.next(invalid), Err(2)));
        assert_eq!(err.stop(invalid), 1);
    }
    let (read, _server) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    for invalid in [c"not JSON", c"", c"null", c"[1]", c"[\"score\",]"] {
        assert_eq!(err.begin(&session, invalid, None), 0);
        assert_eq!(err.text(), "invalid scan helper projection");
    }
    let first = err.begin(&session, c"[]", None);
    assert_ne!(first, 0, "{}", err.text());
    std::thread::spawn(move || {
        assert_eq!(stats(first), None);
        let mut other = Error::default();
        assert!(matches!(other.next(first), Err(2)));
        assert_eq!(
            other.cell(first, 0, 0).unwrap_err(),
            "invalid scan helper handle"
        );
        assert_eq!(other.stop(first), 1);
    })
    .join()
    .unwrap();
    assert!(!unsafe { pg_datalake_scan_helpers_stats(first, ptr::null_mut()) });
    let (_, batch) = err.next(first).unwrap();
    assert_eq!((batch.n_cols, batch.live_count), (0, 2));
    assert_eq!(err.cell(first, 0, 1).unwrap_err(), "column out of range");
    assert_eq!(err.stop(first), 0);
    assert_eq!(err.stop(first), 1);
    let second = err.begin(&session, c"[]", None);
    assert_ne!(second, 0);
    assert_ne!(second, first);
    assert_eq!(stats(first), None);
    assert!(matches!(err.next(first), Err(2)));
    assert_eq!(err.stop(first), 1);
    assert!(err.next(second).is_ok());
    assert_eq!(err.stop(second), 0);
}

#[test]
fn live_columns_and_file_positions_remain_valid_without_the_session() {
    let (read, _server) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let projection = CString::new(r#"["lab\u0065l","score","\u0073core"]"#).unwrap();
    let id = err.begin(&session, &projection, None);
    drop(projection);
    assert_ne!(id, 0, "{}", err.text());
    drop(session);
    for file in 0..2 {
        let (actual, batch) = err.next(id).unwrap();
        assert_eq!(
            (actual, batch.start_abs, batch.rows, batch.n_cols),
            (file, 0, 3, 3)
        );
        unsafe {
            let live = std::slice::from_raw_parts(
                batch.live_idx,
                usize::try_from(batch.live_count).unwrap(),
            );
            assert_eq!(
                live,
                if file == 0 {
                    &[1, 2][..]
                } else {
                    &[0, 1, 2][..]
                }
            );
            let columns = std::slice::from_raw_parts(batch.cols, 3);
            let text = &columns[0];
            assert_eq!(*text.nulls.add(1), 1);
            let keep = *text.spans.add(2);
            assert_eq!(
                std::slice::from_raw_parts(keep.ptr, usize::try_from(keep.len).unwrap()),
                b"keep"
            );
            for c in &columns[1..] {
                assert_eq!(*c.values.cast::<i64>().add(1), 20);
                assert_eq!(*c.nulls.add(2), u8::from(file == 1));
            }
        }
    }
    assert!(matches!(err.next(id), Err(1)));
    assert!(matches!(err.next(id), Err(1)));
    assert_eq!(err.stop(id), 0);
}

#[test]
fn helper_text_follows_the_current_live_batch_without_advancing() {
    let (read, _server) = ffi_fixture(false, None);
    let mut session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let projection = c"[\"label\",\"score\",\"score\"]";
    let id = err.begin(&session, projection, None);
    assert_ne!(id, 0);
    assert_eq!(err.cell(id, 0, 0).unwrap_err(), "no current batch");
    for file in 0..2 {
        let (actual, batch) = err.next(id).unwrap();
        assert_eq!(actual, file);
        if file == 0 {
            assert_eq!(err.cell(id, 1, 0).unwrap_err(), "batch row is not live");
        }
        for (col, row, error) in [
            (0, 1, "batch cell is NULL"),
            (3, 1, "column out of range"),
            (1 << 32, 1, "column out of range"),
            (0, 3, "batch row out of range"),
            (1, (1 << 32) + 1, "batch row out of range"),
        ] {
            assert_eq!(err.cell(id, col, row).unwrap_err(), error);
        }

        // SAFETY: the serial handle belongs to this session. Both batches
        // and all borrowed columns stay live through the comparisons.
        unsafe {
            let rows = pg_datalake_rows_open_interruptible(
                &raw mut session,
                file,
                projection.as_ptr(),
                Some(super::tests::keep_reading),
                err.0.as_mut_ptr(),
                err.0.len(),
            );
            assert!(!rows.is_null(), "{}", err.text());
            let mut serial = PgDatalakeRowBatch::default();
            assert_eq!(
                pg_datalake_rows_batch_next(rows, &raw mut serial, err.0.as_mut_ptr(), err.0.len()),
                0
            );
            assert_eq!(serial.n_cols, batch.n_cols);
            assert_eq!(serial.rows, batch.rows);
            let live = std::slice::from_raw_parts(
                batch.live_idx,
                usize::try_from(batch.live_count).unwrap(),
            );
            assert_eq!(
                live,
                std::slice::from_raw_parts(
                    serial.live_idx,
                    usize::try_from(serial.live_count).unwrap()
                )
            );
            for &r in live {
                for col in 0..batch.n_cols {
                    if *(*batch.cols.add(usize::try_from(col).unwrap()))
                        .nulls
                        .add(r as usize)
                        != 0
                    {
                        continue;
                    }
                    let raw = pg_datalake_rows_batch_cell_text(
                        rows,
                        col,
                        r.into(),
                        err.0.as_mut_ptr(),
                        err.0.len(),
                    );
                    assert!(!raw.is_null());
                    assert_eq!(
                        err.cell(id, col, r.into()).unwrap().as_bytes(),
                        CStr::from_ptr(raw).to_bytes()
                    );
                }
            }
            pg_datalake_rows_close(rows);
        }
        assert_eq!(err.cell(id, 0, 2).unwrap(), "keep");
    }
    assert!(matches!(err.next(id), Err(1)));
    assert_eq!(err.cell(id, 0, 0).unwrap_err(), "no current batch");
    assert_eq!(err.stop(id), 0);
    assert_eq!(
        err.cell(id, 0, 0).unwrap_err(),
        "invalid scan helper handle"
    );
}

#[test]
fn projected_and_count_only_handles_match_serial_physical_batches() {
    // The first fixture deletes row zero. The second crosses two batch
    // boundaries and ends in a short tail. Both use label as a delete key.
    for wide in [false, true] {
        let (read, _server) = ffi_fixture(wide, None);
        let session = ScanSession::from_read_plan(read);
        let mut err = Error::default();
        let projected = err.begin(&session, c"[\"score\",\"label\",\"score\"]", None);
        assert_ne!(projected, 0, "{}", err.text());
        let count = err.begin(&session, c"[]", None);
        assert_ne!(count, 0, "{}", err.text());

        for file in 0..session.file_paths.len() as u64 {
            let mut serial = session
                .read
                .open_task(file, &["score", "label"], session.read_options(None, None))
                .unwrap();
            while let Some(expected) = serial.next_batch().unwrap() {
                for (id, width) in [(count, 0), (projected, 3)] {
                    let (actual, batch) = err.next(id).unwrap();
                    assert_eq!((actual, batch.start_abs), (file, expected.start_abs));
                    assert_eq!(batch.n_cols, width);
                    assert_eq!(batch.rows, expected.rows as u64);
                    assert_eq!(batch.live_count, expected.live_idx.len() as u64);
                }
                let last = *expected.live_idx.last().unwrap();
                assert_eq!(
                    err.cell(count, 0, last.into()).unwrap_err(),
                    "column out of range"
                );
                assert_eq!(
                    err.cell(projected, 0, expected.rows as u64).unwrap_err(),
                    "batch row out of range"
                );
                assert_eq!(err.cell(projected, 1, last.into()).unwrap(), "keep");
                let scores = &expected.cols[0];
                for col in [0, 2] {
                    let value = err.cell(projected, col, last.into());
                    if scores.nulls[last as usize] == 0 {
                        assert_eq!(value.unwrap(), scores.i64s()[last as usize].to_string());
                    } else {
                        assert_eq!(value.unwrap_err(), "batch cell is NULL");
                    }
                }
            }
        }
        for id in [count, projected] {
            assert!(matches!(err.next(id), Err(1)));
            assert_eq!(err.stop(id), 0);
        }
    }
}

#[test]
fn helper_text_is_borrowed_per_handle() {
    let (read, _server) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let first = err.begin(&session, c"[\"label\"]", None);
    let second = err.begin(&session, c"[\"score\"]", None);
    drop(session);
    err.next(first).unwrap();
    // SAFETY: the first scan stays on this batch and receives no other
    // text request before the final comparison.
    unsafe {
        let text = pg_datalake_scan_helpers_batch_cell_text(first, 0, 2, ptr::null_mut(), 0);
        assert!(!text.is_null());
        err.next(second).unwrap();
        assert_eq!(err.cell(second, 0, 1).unwrap(), "20");
        assert_eq!(err.stop(second), 0);
        assert!(stats(first).is_some());
        assert_eq!(CStr::from_ptr(text), c"keep");
    }
    assert_eq!(err.stop(first), 0);
}

#[test]
fn binary_spans_survive_until_the_next_pull() {
    let (read, _server) = ffi_fixture(true, None);
    let mut err = Error::default();
    let id = err.begin(&ScanSession::from_read_plan(read), c"[\"prefix\"]", None);
    assert_ne!(id, 0);
    let converted = crate::parquet::CONVERTED.get();
    let mut pos = 0usize;
    while let Ok((file, b)) = err.next(id) {
        assert_eq!((file, b.start_abs), (0, pos as u64));
        assert_eq!(
            err.cell(id, 0, 0).unwrap(),
            crate::parquet::hex_escape_bytes(&pos.to_le_bytes())
        );
        for i in 0..usize::try_from(b.rows).unwrap() {
            unsafe {
                let span = *(*b.cols).spans.add(i);
                assert_eq!(
                    std::slice::from_raw_parts(span.ptr, usize::try_from(span.len).unwrap()),
                    pos.to_le_bytes()
                );
            }
            pos += 1;
        }
    }
    assert_eq!(pos, 2051);
    // The helper's own conversion is the one the caller reads.
    assert_eq!(crate::parquet::CONVERTED.get(), converted);
    assert!(matches!(err.next(id), Err(1)));
    assert_eq!(err.stop(id), 0);
}

#[test]
fn interruption_retires_the_first_pending_open_without_a_request() {
    use std::cell::Cell;

    thread_local! {
        static INTERRUPT: Cell<bool> = const { Cell::new(false) };
    }
    extern "C" fn probe() -> bool {
        INTERRUPT.replace(false)
    }

    let (read, requests) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let before = requests();
    let mut err = Error::default();
    for grant in [false, true] {
        let id = err.begin(&session, c"[\"score\"]", Some(probe));
        assert_ne!(id, 0, "{}", err.text());
        let _stop = StopOnDrop(id);
        assert!(matches!(err.pull(id), Err(-1)));
        assert_eq!(stats(id), Some((0, 0, 0, 0)));

        // The successful begin and pending pull may leave the old error intact.
        err.0.fill(0);
        INTERRUPT.set(true);
        if grant {
            assert_eq!(err.open(id, 1), 2);
        } else {
            assert!(matches!(err.pull(id), Err(2)));
        }
        assert_eq!(err.text(), "scan helper cancelled");
        assert!(!INTERRUPT.get());

        // The caller has cleared the interrupt. Its old grant is now stale.
        assert_eq!(err.open(id, 1), 2);
        assert_eq!(err.text(), "invalid scan helper open grant");
        assert!(matches!(err.pull(id), Err(2)));
        assert_eq!(err.text(), "scan helper cancelled");
        assert_eq!(
            pg_datalake_scan_helpers_failure_status(id),
            PgDatalakeReadStatus::ReadUnavailable
        );
        assert_eq!(stats(id), None);
        assert_eq!(err.stop(id), 0);
        assert_eq!(requests(), before);
    }

    let id = err.begin(&session, c"[\"score\"]", Some(probe));
    let _stop = StopOnDrop(id);
    assert_eq!(err.next(id).unwrap().0, 0);
    assert!(requests() > before);
}

#[test]
fn main_thread_probe_cancels_a_held_read_and_the_error_sticks() {
    use crate::read_root::PgDatalakeReadStatus::{ReadOk, ReadUnavailable};
    use std::cell::Cell;

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ProbeVector {
        version: u8,
        projection: Vec<String>,
        cancel_on_held_poll: usize,
        terminal_pulls: usize,
    }

    static FOREIGN: AtomicBool = AtomicBool::new(false);
    thread_local! {
        static HELD: ReadCancellation = ReadCancellation::default();
        // Only the calling thread has a nonzero cancellation threshold.
        static CANCEL_AT: Cell<usize> = const { Cell::new(0) };
        static HELD_POLLS: Cell<usize> = const { Cell::new(0) };
    }
    extern "C" fn probe() -> bool {
        if CANCEL_AT.get() == 0 {
            FOREIGN.store(true, Ordering::Relaxed);
            return false;
        }
        if !HELD.with(ReadCancellation::is_cancelled) {
            return false;
        }
        HELD_POLLS.set(HELD_POLLS.get() + 1);
        HELD_POLLS.get() >= CANCEL_AT.get()
    }

    let json = include_str!("../../tests/fixtures/reader-f6-probe-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let case: ProbeVector = serde_json::from_str(json).unwrap();
    assert_eq!(case.version, 1);
    assert_eq!(case.projection, ["score"]);
    assert_eq!((case.cancel_on_held_poll, case.terminal_pulls), (2, 2));
    let projection = CString::new(serde_json::to_vec(&case.projection).unwrap()).unwrap();

    CANCEL_AT.set(case.cancel_on_held_poll);
    let (release, held) = std::sync::mpsc::channel();
    let (read, requests) = ffi_fixture(false, Some((HELD.with(Clone::clone), held)));
    let session = ScanSession::from_read_plan(read);
    let before = requests();
    let mut err = Error::default();
    let id = err.begin(&session, &projection, Some(probe));
    assert_ne!(id, 0, "{}", err.text());
    let _stop = StopOnDrop(id);
    let gone = scan_helpers::release_probe(id);
    assert_eq!(pg_datalake_scan_helpers_failure_status(id), ReadOk);
    assert!(matches!(err.pull(id), Err(-1)));
    assert_eq!(requests(), before);
    assert_eq!(err.open(id, 1), 2);
    let cancelled = requests();
    assert!(cancelled > before);
    release.send(()).unwrap();
    assert_eq!(HELD_POLLS.get(), case.cancel_on_held_poll);
    assert_eq!(err.text(), "scan helper cancelled");
    assert_eq!(pg_datalake_scan_helpers_failure_status(id), ReadUnavailable);
    assert_eq!(stats(id), None);

    for _ in 0..case.terminal_pulls {
        assert_eq!(err.cell(id, 0, 0).unwrap_err(), "scan helper cancelled");
        err.0.fill(0);
        assert!(matches!(err.pull(id), Err(2)));
        assert_eq!(err.text(), "scan helper cancelled");
        assert_eq!(pg_datalake_scan_helpers_failure_status(id), ReadUnavailable);
        assert_eq!(stats(id), None);
    }
    assert_eq!(HELD_POLLS.get(), case.cancel_on_held_poll);
    assert_eq!(err.stop(id), 0);
    assert!(gone());
    err.0.fill(0);
    assert_eq!(err.begin(&session, c"[]", Some(probe)), 0);
    assert_eq!(err.text(), "scan helper cancelled");
    assert_eq!(HELD_POLLS.get(), case.cancel_on_held_poll + 1);
    assert_eq!(requests(), cancelled);
    assert!(!FOREIGN.load(Ordering::Relaxed));
}

#[test]
fn budgeted_begin_refuses_before_projection_and_request_setup() {
    use crate::memory::front;
    use scan_helpers::BEGIN_STEPS;

    extern "C" fn cancelled() -> bool {
        true
    }
    let (read, requests) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let before = requests();
    front::set_enabled(true);
    #[cfg(target_os = "linux")]
    thread_local! {
        static LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    #[cfg(target_os = "linux")]
    {
        extern "C" fn refresh(_: *mut u8, _: usize) -> usize {
            LOOKUPS.set(LOOKUPS.get() + 1);
            0
        }
        // With no cached address every owner claim needs a lookup.
        crate::reuse::ranges::instance::set_owner(None);
        crate::reuse::ranges::instance::set_published_address(Some(refresh));
        assert_eq!(front::acquire(1), front::Credit::Refused);
        assert_eq!(LOOKUPS.replace(0), 1);
    }
    // SAFETY: no live session, no projection and a writable error buffer.
    unsafe {
        assert_eq!(
            pg_datalake_scan_helpers_begin(
                ptr::null(),
                ptr::null(),
                1,
                1,
                1,
                Some(cancelled),
                err.0.as_mut_ptr(),
                err.0.len()
            ),
            0
        );
    }
    assert_eq!(err.text(), "NULL scan session");
    assert_eq!(err.begin(&session, c"not JSON", Some(cancelled)), 0);
    assert_eq!(err.text(), "scan helper cancelled");
    for input in [c"[\"score\"]", c"[]", c"not JSON"] {
        assert_eq!(err.begin(&session, input, None), 0);
        assert_eq!(err.text(), "scan helper admission refused");
        assert_eq!(
            BEGIN_STEPS.take(),
            [] as [&str; 0],
            "did setup before refusing"
        );
    }
    // A conflicting limit must also lose to the budget check.
    let limit = session.preferences.resolve(true).range_prefetch_concurrency;
    let other = ReadCancellation::for_helpers(if limit == 1 { 2 } else { 1 }).unwrap();
    assert_eq!(err.begin(&session, c"[]", None), 0);
    assert_eq!(err.text(), "scan helper admission refused");
    assert_eq!(BEGIN_STEPS.take(), [] as [&str; 0]);
    assert_eq!(requests(), before);
    #[cfg(target_os = "linux")]
    {
        assert_eq!(LOOKUPS.get(), 0);
        crate::reuse::ranges::instance::set_published_address(None);
    }

    front::set_enabled(false);
    assert_eq!(err.begin(&session, c"not JSON", None), 0);
    assert_eq!(err.text(), "invalid scan helper projection");
    assert_eq!(BEGIN_STEPS.take(), ["decode"]);
    assert_eq!(err.begin(&session, c"[]", None), 0);
    assert!(err.text().starts_with("incompatible helper request"));
    assert_eq!(BEGIN_STEPS.take(), ["decode", "token"]);
    drop(other);
    let id = err.begin(&session, c"[\"score\"]", None);
    assert_ne!(id, 0, "{}", err.text());
    assert_eq!(BEGIN_STEPS.take(), ["decode", "token", "pool"]);
    assert!(err.next(id).is_ok());
    assert_eq!(err.stop(id), 0);
    assert!(requests() > before);
}

#[test]
fn refused_begins_preserve_the_session_and_one_batch_always_fits() {
    let (read, _server) = ffi_fixture(false, None);
    let imported = PreparedReadPlan::from_export(read.to_export()).unwrap();
    let mut err = Error::default();
    assert_eq!(
        err.begin(&ScanSession::from_read_plan(imported), c"[]", None),
        0
    );
    assert!(err.text().contains("refused"));
    let session = ScanSession::from_read_plan(read);
    let begin = |workers, err: &mut Error| unsafe {
        pg_datalake_scan_helpers_begin(
            &raw const session,
            c"[\"score\"]".as_ptr(),
            workers,
            1,
            1,
            None,
            err.0.as_mut_ptr(),
            err.0.len(),
        )
    };
    assert_eq!(begin(0, &mut err), 0);
    assert!(err.text().contains("limits"));
    let id = begin(1, &mut err);
    assert_ne!(id, 0);
    let mut output = PgDatalakeRowBatch {
        rows: 10,
        ..Default::default()
    };
    let mut file = 1;
    unsafe {
        assert_eq!(
            pg_datalake_scan_helpers_next_batch(
                id,
                ptr::null_mut(),
                &raw mut output,
                ptr::null_mut(),
                0
            ),
            2
        );
        assert_eq!(
            pg_datalake_scan_helpers_next_batch(
                id,
                &raw mut file,
                ptr::null_mut(),
                ptr::null_mut(),
                0
            ),
            2
        );
        assert_eq!(
            pg_datalake_scan_helpers_next_batch(
                id,
                &raw mut file,
                &raw mut output,
                err.0.as_mut_ptr(),
                err.0.len()
            ),
            -1
        );
    }
    assert_eq!((file, output.rows), (u64::MAX, 0));
    assert!(output.cols.is_null() && output.live_idx.is_null());
    // Without a budget the byte limit bounds what waits beside other
    // batches. It must not fail a row that a serial scan returns.
    let (file, batch) = err.next(id).unwrap();
    assert_eq!((file, batch.live_count), (0, 2));
    assert_eq!(err.stop(id), 0);
    assert_eq!(stats(id), None);
    let mut serial = session
        .read
        .open_task(0, &["score"], ReadTaskOptions::default())
        .unwrap();
    assert_eq!(serial.next_batch().unwrap().unwrap().live_idx, [1, 2]);
}

#[test]
fn shared_batch_builder_preserves_scaled_and_rendered_values() {
    use crate::parquet::{BatchKind, BatchView, ParquetRows};
    use arrow::array::{
        ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array,
        TimestampMillisecondArray,
    };
    use arrow::record_batch::RecordBatch;
    let decimal = |n| {
        Arc::new(
            Decimal128Array::from(vec![n])
                .with_precision_and_scale(30, 2)
                .unwrap(),
        ) as ArrayRef
    };
    let data = RecordBatch::try_from_iter([
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![123])) as ArrayRef,
        ),
        ("small", decimal(789)),
        ("wide", decimal(10_i128.pow(22))),
        ("day", Arc::new(Date32Array::from(vec![1])) as ArrayRef),
        ("flag", Arc::new(BooleanArray::from(vec![true])) as ArrayRef),
        (
            "ratio",
            Arc::new(Float64Array::from(vec![-0.25])) as ArrayRef,
        ),
    ])
    .unwrap();
    let view = BatchView {
        rows: 1,
        start_abs: 10,
        live_idx: vec![0],
        cols: ParquetRows::batch_columns(
            &data,
            0..data.num_columns(),
            &[],
            &(0..u32::try_from(data.num_rows()).unwrap()).collect::<Vec<_>>(),
        )
        .unwrap(),
    };
    let mut columns = Vec::new();
    let batch = batch_for_c(&view, &mut columns);
    // SAFETY: the Arrow data and all column views outlive every call.
    unsafe {
        for (index, expected) in [
            "1970-01-01 00:00:00.123000+00",
            "7.89",
            "100000000000000000000.00",
            "1970-01-02",
            "t",
            "-0.25",
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(
                render_batch_cell(&view.cols[index], 0).to_bytes(),
                expected.as_bytes()
            );
        }
        let cols = std::slice::from_raw_parts(batch.cols, 3);
        assert_eq!(cols[0].kind, BatchKind::TimestampUs as i32);
        assert_eq!(*cols[0].values.cast::<i64>(), 123_000);
        assert_eq!(cols[1].kind, BatchKind::Decimal64 as i32);
        assert_eq!(
            (cols[1].decimal_scale, *cols[1].values.cast::<i64>()),
            (2, 789)
        );
        assert_eq!(cols[2].kind, BatchKind::Rendered as i32);
        let span = *cols[2].spans;
        assert_eq!(
            std::slice::from_raw_parts(span.ptr, usize::try_from(span.len).unwrap()),
            b"100000000000000000000.00"
        );
    }
}

#[cfg(unix)]
pub(crate) const HOST_SIGNALS: &[i32] = &[
    libc::SIGHUP,
    libc::SIGINT,
    libc::SIGQUIT,
    libc::SIGTERM,
    libc::SIGALRM,
    libc::SIGUSR1,
    libc::SIGUSR2,
    libc::SIGCHLD,
    libc::SIGPIPE,
    libc::SIGFPE,
];

#[cfg(unix)]
pub(crate) fn blocked_signals() -> Vec<i32> {
    let mut set = MaybeUninit::uninit();
    // SAFETY: a null input queries this thread's mask. Only inspect a
    // successfully populated sigset_t and use valid signal numbers.
    unsafe {
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_SETMASK, ptr::null(), set.as_mut_ptr()),
            0
        );
        HOST_SIGNALS
            .iter()
            .copied()
            .filter(|&sig| libc::sigismember(set.as_ptr(), sig) == 1)
            .collect()
    }
}

#[cfg(unix)]
pub(crate) fn with_mixed_mask(test: impl FnOnce(Vec<i32>) + Send + 'static) {
    // Change only a disposable thread. In particular PostgreSQL can
    // already have SIGUSR1 blocked when it enters Rust.
    std::thread::spawn(move || {
        let mut mask = MaybeUninit::uninit();
        // SAFETY: initialize the set before adding a valid signal and
        // installing it on this thread. No old mask is requested.
        unsafe {
            assert_eq!(libc::sigemptyset(mask.as_mut_ptr()), 0);
            assert_eq!(libc::sigaddset(mask.as_mut_ptr(), libc::SIGUSR1), 0);
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_SETMASK, mask.as_ptr(), ptr::null_mut()),
                0
            );
        }
        let original = blocked_signals();
        assert_eq!(original, [libc::SIGUSR1]);
        test(original);
    })
    .join()
    .unwrap();
}

#[test]
fn exit_cleanup_stops_all_local_scans_and_invalidates_handles() {
    let (release, held) = std::sync::mpsc::channel();
    let waiting = ReadCancellation::default();
    let (blocked, _slow) = ffi_fixture(false, Some((waiting.clone(), held)));
    let (ready, _fast) = ffi_fixture(false, None);
    let mut err = Error::default();
    // This test needs a second request while the first remains held.
    let mut session = ScanSession::from_read_plan(ready);
    session.preferences.range_prefetch_concurrency = Some(2);
    let fast = err.begin(&session, c"[\"score\"]", None);
    assert_ne!(fast, 0);
    let mut other = ScanSession::from_read_plan(blocked);
    other.preferences.range_prefetch_concurrency = Some(2);
    let slow = err.begin(&other, c"[]", None);
    assert_ne!(slow, 0);
    assert!(matches!(err.pull(slow), Err(-1)));
    scan_helpers::abandon_open(slow);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !waiting.is_cancelled() {
        assert!(std::time::Instant::now() < deadline, "no held read");
        std::thread::yield_now();
    }
    std::thread::spawn(|| assert!(pg_datalake_scan_helpers_stop_all()))
        .join()
        .unwrap();
    let gone = [slow, fast].map(scan_helpers::release_probe);
    assert!(err.next(fast).is_ok());
    assert!(pg_datalake_scan_helpers_stop_all());
    assert!(
        gone.iter().all(|released| released()),
        "pool still live at return"
    );
    release.send(()).unwrap();
    assert!(pg_datalake_scan_helpers_stop_all());
    for stale in [slow, fast] {
        assert_eq!(err.stop(stale), 1);
        assert!(matches!(err.next(stale), Err(2)));
    }
    let fresh = err.begin(&session, c"[]", None);
    assert!(err.next(fresh).is_ok());
    assert_eq!(err.stop(fresh), 0);
}

#[test]
fn exit_cleanup_declines_a_busy_registry() {
    thread_local! {
        static PULLING: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        static REFUSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    extern "C" fn probe() -> bool {
        if PULLING.get() != 0 {
            let mut out = PgDatalakeScanHelperStats::default();
            let valid = unsafe { pg_datalake_scan_helpers_stats(PULLING.get(), &raw mut out) };
            REFUSED.set(!valid && !pg_datalake_scan_helpers_stop_all());
        }
        false
    }
    let (ready, _server) = ffi_fixture(false, None);
    let mut err = Error::default();
    let id = err.begin(&ScanSession::from_read_plan(ready), c"[]", Some(probe));
    PULLING.set(id);
    assert!(err.next(id).is_ok());
    PULLING.set(0);
    assert!(REFUSED.get());
    assert_eq!(err.stop(id), 0);
}

#[test]
fn a_file_requires_an_open_grant_before_delivery() {
    let (read, _server) = ffi_fixture(false, None);
    let session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let id = err.begin(&session, c"[\"score\"]", None);
    assert_ne!(id, 0);
    assert_eq!(err.open(id, 1), 2);
    assert!(
        matches!(err.pull(id), Err(-1)),
        "first pull must ask for one open"
    );
    assert!(matches!(err.pull(id), Err(-1)));
    assert_eq!(err.open(id, 0), 2);
    assert_eq!(err.open(id, 2), 2);
    assert_eq!(err.open(id, 1), 0);
    assert_eq!(err.open(id, 1), 2);
    assert_eq!(err.pull(id).unwrap().0, 0);
    assert!(matches!(err.pull(id), Err(-1)));
    assert_eq!(err.stop(id), 0);
}

#[cfg(target_os = "linux")]
pub(crate) fn check_funded_output(
    expected_columns: u64,
    pool: crate::scan_helpers::ScanPool,
    check: impl Fn(bool),
    stop: bool,
) {
    let id = scan_helpers::register_output_test(pool);
    let mut err = Error::default();
    let (file, batch) = err.pull(id).unwrap();
    assert_eq!((file, batch.start_abs, batch.live_count), (0, 17, 1));
    assert_eq!(batch.n_cols, expected_columns);
    scan_helpers::check_caller_storage(id, true);
    check(true);
    // SAFETY: the handle is live and has not been advanced.
    unsafe {
        assert_eq!(*batch.live_idx, 0);
        if batch.n_cols > 0 {
            assert_eq!(batch.n_cols, 3);
            assert_eq!(
                err.cell(id, 0, 0).unwrap_err(),
                "unfunded helper text fallback"
            );
            let cols = std::slice::from_raw_parts(batch.cols, 3);
            assert_eq!(*cols[0].values.cast::<i64>(), 123_000);
            assert_eq!(*cols[1].values.cast::<i64>(), 789);
            let span = &*cols[2].spans;
            assert_eq!(
                std::slice::from_raw_parts(span.ptr, usize::try_from(span.len).unwrap()),
                b"a\0b"
            );
        }
    }
    if !stop {
        assert!(matches!(err.pull(id), Err(1)));
        check(false);
    }
    assert_eq!(err.stop(id), 0);
    check(false);
}

#[cfg(target_os = "linux")]
pub(crate) fn check_failed_output(pool: crate::scan_helpers::ScanPool, check: impl Fn()) {
    let id = scan_helpers::register_output_test(pool);
    let mut err = Error::default();
    assert!(matches!(err.pull(id), Err(2)));
    assert!(err.text().contains("column"), "{}", err.text());
    assert_eq!(stats(id), None);
    scan_helpers::check_caller_storage(id, false);
    check();
    assert!(matches!(err.pull(id), Err(2)));
    assert_eq!(err.stop(id), 0);
}

#[cfg(target_os = "linux")]
pub(crate) fn check_view_limit(pool: crate::scan_helpers::ScanPool, successes: usize, short: bool) {
    let id = scan_helpers::register_output_test(pool);
    let mut err = Error::default();
    let mut out = PgDatalakeRowBatch::default();
    for _ in 0..successes {
        out = err.pull(id).unwrap().1;
        scan_helpers::check_caller_storage(id, true);
        assert_eq!(out.live_count, 1);
        assert!(!out.live_idx.is_null());
    }
    for _ in 0..2 {
        let mut file = 0;
        // SAFETY: all outputs are disjoint writable locals. Reusing the
        // previous result checks that refusal clears its pointers.
        let status = unsafe {
            pg_datalake_scan_helpers_next_batch(
                id,
                &raw mut file,
                &raw mut out,
                err.0.as_mut_ptr(),
                err.0.len(),
            )
        };
        scan_helpers::check_caller_storage(id, false);
        assert_eq!(status, if short { 2 } else { 1 }, "view admission");
        if short {
            assert!(err.text().contains("view"), "{}", err.text());
        }
        assert_eq!(file, u64::MAX);
        assert!(out.cols.is_null() && out.live_idx.is_null());
        assert_eq!((out.rows, out.n_cols, out.live_count), (0, 0, 0));
    }
    assert_eq!(err.stop(id), 0);
    assert_eq!(err.stop(id), 1);
}

#[cfg(target_os = "linux")]
pub(crate) fn cancel_live_view(
    pool: crate::scan_helpers::ScanPool,
    token: &ReadCancellation,
    full: &std::sync::mpsc::Receiver<()>,
) {
    let id = scan_helpers::register_output_test(pool);
    let mut err = Error::default();
    assert!(err.pull(id).is_ok());
    scan_helpers::check_caller_storage(id, true);
    // The next batch now fills the only queue slot behind the live view.
    full.recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    token.cancel();
    assert!(matches!(err.pull(id), Err(2)));
    assert!(err.text().contains("cancelled"));
    scan_helpers::check_caller_storage(id, false);
    assert_eq!(err.stop(id), 0);
    assert_eq!(err.stop(id), 1);
}

#[test]
fn paired_join_window_retires_on_clear_and_rewind() {
    let (read, requests) = crate::read_task_tests::scan_helpers::join_gap_fixture();
    let mut session = ScanSession::from_read_plan(read);
    // SAFETY: owned session, two C names and one value in each borrowed slice.
    unsafe {
        let next = |s: &mut ScanSession| {
            pg_datalake_join_next_paired_task_before(
                s,
                0,
                10,
                c"prefix".as_ptr(),
                [10].as_ptr(),
                c"unknown".as_ptr(),
                [11].as_ptr(),
                1,
            )
        };
        for rewind in [false, true] {
            assert!(pg_datalake_join_add_range(
                &raw mut session,
                c"prefix".as_ptr(),
                10,
                12,
                false
            ));
            // An unresolved pair retains the independently proven scalar bound.
            assert_eq!(next(&mut session), 1);
            if rewind {
                pg_datalake_scan_file_open_rewind(&raw mut session);
            } else {
                pg_datalake_join_clear(&raw mut session);
            }
            assert_eq!(next(&mut session), 0);
        }
    }
    assert_eq!(requests(), [] as [&str; 0]);
}

#[test]
fn join_skip_matches_serial_ordinals_and_spends_only_kept_grants() {
    let (read, requests) = crate::read_task_tests::scan_helpers::join_gap_fixture();
    let mut session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    // SAFETY: the test owns a live session and the name is a C literal.
    let serial = unsafe {
        assert!(pg_datalake_join_add_range(
            &raw mut session,
            c"prefix".as_ptr(),
            10,
            12,
            false
        ));
        let mut kept = Vec::new();
        let mut next = 0;
        loop {
            next = pg_datalake_join_next_task_before(&raw const session, next, 10);
            if next == 10 {
                break;
            }
            kept.push(next);
            next += 1;
        }
        kept
    };
    assert_eq!(serial, [1, 4, 5, 6, 8]);
    let id = err.begin(&session, c"[\"prefix\",\"prefix\"]", None);
    assert_ne!(id, 0, "{}", err.text());
    // The pool owns the admitted hint. Rewinding the caller must not change it.
    unsafe {
        pg_datalake_scan_file_open_rewind(&raw mut session);
        assert_eq!(
            pg_datalake_join_next_task_before(&raw const session, 0, 10),
            0
        );
    }
    drop(session);
    assert_eq!(requests(), [] as [&str; 0]);
    let mut files = Vec::new();
    assert_eq!(stats(id), Some((0, 0, 0, 0)));
    let mut opened = 0;
    loop {
        match err.pull(id) {
            Ok((file, batch)) => {
                files.push(file);
                assert_eq!((batch.start_abs, batch.n_cols, batch.rows), (0, 2, 3));
                // SAFETY: inspect the borrowed columns and positions before the next pull.
                unsafe {
                    let live = std::slice::from_raw_parts(
                        batch.live_idx,
                        usize::try_from(batch.live_count).unwrap(),
                    );
                    assert_eq!(live, if file == 1 { &[2][..] } else { &[1, 2][..] });
                    for column in std::slice::from_raw_parts(batch.cols, 2) {
                        assert_eq!(*column.values.cast::<i64>().add(2), 12);
                    }
                }
            }
            Err(ask) if ask < 0 => {
                // One file until a row is out. Asking again changes nothing.
                assert!(ask == -1 || !files.is_empty());
                let before = stats(id);
                assert!(matches!(err.pull(id), Err(again) if again == ask));
                assert_eq!(stats(id), before);
                assert_eq!(before.unwrap().1, opened);
                // A partial grant opens that many kept files and no other.
                assert_eq!(err.open(id, 1), 0, "opened excluded file: {}", err.text());
                opened += 1;
                assert_eq!(stats(id).unwrap().1, opened);
            }
            Err(end) => {
                assert_eq!(end, 1, "{}", err.text());
                break;
            }
        }
    }
    assert!(matches!(err.pull(id), Err(1)));
    assert_eq!(stats(id), Some((5, 5, 5, 0)));
    assert_eq!(err.stop(id), 0);
    // An idle worker takes the next file, so files can finish out of order.
    files.sort_unstable();
    assert_eq!(files, serial);
    let reads = requests();
    assert!(reads.contains(&"keep5.parquet"));
    assert!(reads
        .iter()
        .all(|name| *name != "later.parquet" && !name.starts_with("skip")));
}

#[test]
fn pruning_is_per_handle_and_excludes_untouched_files() {
    let (read, requests) = crate::read_task_tests::scan_helpers::join_gap_fixture();
    let mut session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    let denied = err.begin(&session, c"[]", None);
    unsafe {
        assert!(pg_datalake_join_add_range(
            &raw mut session,
            c"prefix".as_ptr(),
            10,
            12,
            false
        ));
    }
    let early = err.begin(&session, c"[]", None);
    assert!(matches!(err.pull(early), Err(-1)));
    assert_eq!(stats(early), Some((1, 0, 0, 0)));
    assert_eq!(stats(denied), Some((0, 0, 0, 0)));
    assert_eq!(requests(), [] as [&str; 0]);
    assert!(matches!(err.next(denied), Err(2)));
    assert!(requests().contains(&"later.parquet"));
    assert_eq!(stats(denied), None);
    assert_eq!(err.stop(denied), 0);
    assert_eq!(stats(early), Some((1, 0, 0, 0)));
    assert_eq!(err.stop(early), 0);
    assert_eq!(stats(early), None);
}

#[test]
fn empty_pruned_pass_and_rewound_pass_have_independent_counts() {
    let (read, _server) = crate::read_task_tests::scan_helpers::pruning_fixture("keep");
    let mut session = ScanSession::from_read_plan(read);
    let mut err = Error::default();
    unsafe {
        assert!(pg_datalake_join_add_range(
            &raw mut session,
            c"score".as_ptr(),
            100,
            100,
            false
        ));
    }
    let first = err.begin(&session, c"[\"score\"]", None);
    assert!(matches!(err.next(first), Err(1)));
    assert_eq!(stats(first), Some((0, 1, 1, 1)));
    assert_eq!(err.stop(first), 0);
    unsafe {
        pg_datalake_scan_file_open_rewind(&raw mut session);
    }
    let second = err.begin(&session, c"[\"score\"]", None);
    assert_eq!(stats(second), Some((0, 0, 0, 0)));
    let (file, batch) = err.next(second).unwrap();
    assert_eq!((file, batch.live_count), (0, 3));
    assert_eq!(stats(second), Some((0, 1, 1, 0)));
    assert_eq!(err.stop(second), 0);
}

#[test]
fn unsupported_helper_admissions_decline_before_input_setup() {
    use scan_helpers::BEGIN_STEPS;

    extern "C" fn cancelled() -> bool {
        true
    }

    let (mut read, requests) = ffi_fixture(false, None);
    let before = requests();
    let worker = PreparedReadPlan::from_export(read.to_export()).unwrap();
    read.set_recorded_cache(crate::reuse::ranges::RecordedData {
        owner: crate::ReaderCache::new(0, 0),
        domain: [0; 32],
        validators: None,
    })
    .unwrap();
    for (name, source) in [("worker import", worker), ("recorded read", read)] {
        let session = ScanSession::from_read_plan(source);
        let mut err = Error::default();
        assert_eq!(err.begin(&session, c"not JSON", Some(cancelled)), 0);
        assert_eq!(err.text(), "scan helper cancelled");
        assert_eq!(err.begin(&session, c"not JSON", None), 0);
        assert_eq!(err.text(), "scan helper admission refused", "{name}");
        let limit = session.preferences.resolve(true).range_prefetch_concurrency;
        let other = ReadCancellation::for_helpers(if limit == 1 { 2 } else { 1 }).unwrap();
        assert_eq!(err.begin(&session, c"[]", None), 0);
        assert_eq!(err.text(), "scan helper admission refused", "{name}");
        assert_eq!(BEGIN_STEPS.take(), [] as [&str; 0], "{name}");
        assert_eq!(requests(), before);
        drop(other);
    }
}

#[test]
fn work_is_read_from_a_live_handle_on_its_own_thread() {
    fn work(id: u64, batches: &mut [u64]) -> Option<PgDatalakeScanHelperWork> {
        read_work(id, batches, u32::try_from(batches.len()).unwrap())
    }
    fn read_work(id: u64, batches: &mut [u64], len: u32) -> Option<PgDatalakeScanHelperWork> {
        assert!(len as usize <= batches.len());
        let mut out = PgDatalakeScanHelperWork::default();
        // SAFETY: independent writable output of the length given.
        unsafe { pg_datalake_scan_helpers_work(id, &raw mut out, batches.as_mut_ptr(), len) }
            .then_some(out)
    }
    let (read, _server) = crate::read_task_tests::scan_helpers::join_gap_fixture();
    let mut session = ScanSession::from_read_plan(read);
    // SAFETY: valid session and static column name.
    assert!(unsafe {
        pg_datalake_join_add_range(&raw mut session, c"prefix".as_ptr(), 10, 12, false)
    });
    let mut err = Error::default();
    let id = err.begin(&session, c"[\"prefix\"]", None);
    assert_ne!(id, 0);
    // One count more than there are helpers: the extra one stays as it was.
    let mut batches = [7; 3];
    assert_eq!(
        work(id, &mut batches),
        Some(PgDatalakeScanHelperWork::default())
    );
    assert_eq!(batches, [0, 0, 7]);
    let mut got = 0;
    loop {
        match err.next(id) {
            Ok(_) => got += 1,
            Err(status) => break assert_eq!(status, 1, "{}", err.text()),
        }
    }
    let done = work(id, &mut batches).unwrap();
    assert_eq!(batches[0] + batches[1], got);
    assert!(got > 0 && done.peak_batches >= 1 && done.peak_bytes > 0);
    assert!(done.open_ns > 0 && done.join_ns > 0);
    let mut first = [9; 2];
    assert_eq!(read_work(id, &mut first, 1), Some(done));
    assert_eq!(first, [batches[0], 9]);
    std::thread::spawn(move || assert_eq!(work(id, &mut [0; 2]), None))
        .join()
        .unwrap();
    assert_eq!(err.stop(id), 0);
    let mut kept = [5; 2];
    assert_eq!(work(id, &mut kept), None);
    assert_eq!(kept, [5; 2]);
}

#[test]
fn each_number_of_the_work_keeps_its_name() {
    use std::time::Duration;
    let work = crate::scan_helpers::PoolWork {
        batches: vec![9],
        peak_batches: 1,
        peak_bytes: 2,
        full: Duration::from_nanos(3),
        empty: Duration::from_nanos(4),
        open: Duration::from_nanos(5),
        join: Duration::from_nanos(6),
    };
    let expected = PgDatalakeScanHelperWork {
        peak_batches: 1,
        peak_bytes: 2,
        full_ns: 3,
        empty_ns: 4,
        open_ns: 5,
        join_ns: 6,
    };
    assert_eq!(PgDatalakeScanHelperWork::from(&work), expected);
}

/// Only a task's own storage failure says anything about a file.
#[test]
fn a_helper_failure_that_is_no_task_failure_says_nothing_of_a_file() {
    use super::scan_helpers::status_of;
    use crate::read_root::{PgDatalakeReadStatus, TaskOpenError};
    use crate::scan_helpers::UnitError;
    use crate::storage::StorageError;
    for error in [
        UnitError::Cancelled,
        UnitError::Panicked,
        UnitError::InvalidLimits,
        UnitError::InvalidGrant,
        UnitError::Start(std::io::ErrorKind::NotFound),
        UnitError::ByteOverflow,
        UnitError::BatchTooLarge { bytes: 2, limit: 1 },
        UnitError::Task(TaskOpenError::IndexOutOfRange(9)),
        UnitError::Task(TaskOpenError::Storage(StorageError::Decode("bad".into()))),
    ] {
        assert_eq!(status_of(&error), PgDatalakeReadStatus::ReadUnavailable);
    }
    assert_eq!(
        status_of(&UnitError::Task(TaskOpenError::Storage(
            StorageError::NotFound("gone".into())
        ))),
        PgDatalakeReadStatus::ReadObjectAbsent
    );
}

struct StopOnDrop(u64);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        Error::default().stop(self.0);
    }
}

/// A file the store does not have, or refuses: the serial open and the
/// helpers say which, and an open that succeeds says so again.
#[test]
fn a_failed_open_says_what_the_store_said_about_the_file() {
    use crate::read_root::PgDatalakeReadStatus::{
        ReadDenied, ReadObjectAbsent, ReadOk, ReadUnavailable,
    };
    use crate::read_task_tests::scan_helpers::{ffi_fixture_without, FFI_FIRST, FFI_LATER};
    let serial = |session: &mut ScanSession, file: u64, projection: &CStr| {
        let mut err = Error::default();
        // SAFETY: the session is live and the handle, if any, is closed here.
        unsafe {
            let rows = pg_datalake_rows_open_interruptible(
                session,
                file,
                projection.as_ptr(),
                Some(super::tests::keep_reading),
                err.0.as_mut_ptr(),
                err.0.len(),
            );
            let opened = !rows.is_null();
            if opened {
                assert_eq!(super::pg_datalake_rows_failure_status(rows), ReadOk);
                super::pg_datalake_rows_close(rows);
            }
            (opened, super::pg_datalake_scan_open_failure_status(session))
        }
    };
    // SAFETY: null is one of the two inputs each export documents.
    unsafe {
        assert_eq!(
            super::pg_datalake_scan_open_failure_status(std::ptr::null()),
            ReadUnavailable
        );
        assert_eq!(
            super::pg_datalake_rows_failure_status(std::ptr::null()),
            ReadUnavailable
        );
    }
    assert_eq!(pg_datalake_scan_helpers_failure_status(0), ReadUnavailable);

    for (object, file, denied, status) in [
        (FFI_FIRST, 0, false, ReadObjectAbsent),
        (FFI_LATER, 1, false, ReadObjectAbsent),
        (FFI_FIRST, 0, true, ReadDenied),
    ] {
        let mut session = ScanSession::from_read_plan(ffi_fixture_without(object, denied));
        // SAFETY: the session is live.
        assert_eq!(
            unsafe { super::pg_datalake_scan_open_failure_status(&raw const session) },
            ReadOk,
            "before the first open"
        );
        assert_eq!(serial(&mut session, file, c"[\"score\"]"), (false, status));
        assert_eq!(
            serial(&mut session, 1 - file, c"[\"score\"]"),
            (true, ReadOk)
        );
        assert_eq!(serial(&mut session, 7, c"[]"), (false, ReadUnavailable));
        assert_eq!(
            serial(&mut session, 1 - file, c"not json"),
            (false, ReadUnavailable)
        );

        let mut err = Error::default();
        let id = err.begin(&session, c"[\"score\"]", None);
        assert_ne!(id, 0, "{}", err.text());
        // A failed assertion must not leave the handle to the thread's end.
        let _stop = StopOnDrop(id);
        assert_eq!(pg_datalake_scan_helpers_failure_status(id), ReadOk);
        let mut failed = None;
        for _ in 0..2 {
            if let Err(code) = err.next(id) {
                failed = Some(code);
                break;
            }
        }
        assert_eq!(
            failed,
            Some(2),
            "the helpers read a file the store does not serve"
        );
        assert_eq!(pg_datalake_scan_helpers_failure_status(id), status);
        let mut blamed = u64::MAX;
        // SAFETY: `blamed` is writable.
        assert_eq!(
            unsafe { pg_datalake_scan_helpers_failed_file(id, &raw mut blamed) },
            1
        );
        assert_eq!(blamed, file);
        assert!(matches!(err.next(id), Err(2)));
        assert_eq!(
            pg_datalake_scan_helpers_failure_status(id),
            status,
            "the failure is final"
        );
        assert_eq!(err.stop(id), 0);
        assert_eq!(pg_datalake_scan_helpers_failure_status(id), ReadUnavailable);
    }
}
