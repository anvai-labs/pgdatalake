//! PostgreSQL budget, overflow transport and Arrow batch adapter.

use super::{
    batch_for_c, guarded, render_batch_cell, set_err, PgDatalakeBatchColumn, PgDatalakeRowBatch,
};
use crate::staged::StagedScan;
use arrow::record_batch::RecordBatch;
use std::ffi::{c_char, CStr, CString};

pub struct DeltaDecoder {
    scan: StagedScan,
    logical: Vec<crate::catalog::metadata::IcebergType>,
    batch: Option<RecordBatch>,
    view: Option<crate::parquet::BatchView>,
    cols: Vec<PgDatalakeBatchColumn>,
    fallback: CString,
    // Drop all retained arrays before releasing the scan reservation.
    retention: Vec<crate::memory::front::ReleaseOnDrop>,
}

impl DeltaDecoder {
    fn new(schema: &CStr, projection: &[bool], requested_kb: u32) -> Result<Self, String> {
        let columns: Vec<crate::staged::Column> = serde_json::from_str(&schema.to_string_lossy())
            .map_err(|e| format!("schema json: {e}"))?;
        let logical = columns
            .iter()
            .zip(projection)
            .filter(|(_, keep)| **keep)
            .map(|(col, _)| col.ty.clone())
            .collect();
        let limit = (requested_kb as usize).saturating_mul(1024);
        let scan = if crate::memory::front::enabled() {
            StagedScan::metered(columns, projection, limit)?
        } else {
            StagedScan::new(columns, projection, limit)?
        };
        Ok(Self {
            scan,
            logical,
            batch: None,
            view: None,
            cols: Vec::new(),
            fallback: CString::default(),
            retention: Vec::new(),
        })
    }

    fn materialize(
        &mut self,
        index: usize,
        spill: Option<&[u8]>,
    ) -> Result<PgDatalakeRowBatch, String> {
        self.view = None;
        self.batch = None;
        self.cols.clear();
        let batch = if let Some(bytes) = spill {
            let mut reader = arrow::ipc::reader::StreamReader::try_new(bytes, None)
                .map_err(|e| e.to_string())?;
            let batch = reader
                .next()
                .ok_or("empty staged spill")?
                .map_err(|e| e.to_string())?;
            if batch.schema() != *self.scan.schema()
                || batch.num_rows() == 0
                || reader.next().is_some()
            {
                return Err("invalid staged spill".into());
            }
            batch
        } else if let Some(batch) = self.scan.retained().get(index) {
            batch.clone()
        } else {
            return Ok(PgDatalakeRowBatch::default());
        };
        let rows = batch.num_rows();
        let live_idx: Vec<_> =
            (0..u32::try_from(rows).map_err(|_| "staged batch row exceeds 32 bits")?).collect();
        let cols = crate::parquet::ParquetRows::batch_columns(
            &batch,
            0..batch.num_columns(),
            &[],
            &live_idx,
        )
        .map_err(|e| e.to_string())?;
        let view = crate::parquet::BatchView {
            rows,
            live_idx,
            start_abs: 0,
            cols,
        };
        let out = batch_for_c(&view, &mut self.cols);
        self.batch = Some(batch);
        self.view = Some(view);
        Ok(out)
    }
}

/// Validate one complete segment. The sink receives an interrupt poll
/// (NULL, 0) or one borrowed Arrow IPC stream for an overflow batch.
///
/// # Safety
/// Use one initially NULL handle per schema and projection and close it
/// once. Supply a terminated schema, inputs projection flags, len payload
/// bytes, writable count and error buffer. The synchronous sink must not
/// unwind, longjmp, re-enter the handle or retain any borrowed bytes.
/// Discard all results on failure.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_delta_rows_stream(
    decoder: *mut *mut DeltaDecoder,
    memory_kb: u32,
    schema_json: *const c_char,
    projection: *const bool,
    inputs: usize,
    payload: *const u8,
    len: usize,
    emit: Option<extern "C" fn(*mut std::ffi::c_void, *const u8, usize) -> bool>,
    context: *mut std::ffi::c_void,
    count: *mut i64,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    guarded("delta rows", false, err_buf, err_len, || {
        let result = (|| {
            let emit = emit.ok_or("missing sink")?;
            if decoder.is_null()
                || projection.is_null()
                || schema_json.is_null()
                || payload.is_null()
                || count.is_null()
            {
                return Err("missing input".to_owned());
            }
            if (*decoder).is_null() {
                let handle = DeltaDecoder::new(
                    CStr::from_ptr(schema_json),
                    std::slice::from_raw_parts(projection, inputs),
                    memory_kb,
                )?;
                *decoder = Box::into_raw(Box::new(handle));
            }
            let DeltaDecoder {
                scan, retention, ..
            } = &mut **decoder;
            scan.append_with_credit(
                std::slice::from_raw_parts(payload, len),
                |minimum, requested| {
                    let (bytes, grant) =
                        crate::memory::front::retain_prefix(minimum as u64, requested as u64);
                    retention.extend(grant);
                    bytes
                },
                |batch| {
                    let mut data = Vec::new();
                    {
                        let mut writer =
                            arrow::ipc::writer::StreamWriter::try_new(&mut data, &batch.schema())
                                .map_err(|e| e.to_string())?;
                        writer
                            .write(batch)
                            .and_then(|()| writer.finish())
                            .map_err(|e| e.to_string())?;
                    }
                    if !emit(context, data.as_ptr(), data.len()) {
                        return Err("spill refused".into());
                    }
                    Ok(())
                },
                || {
                    if emit(context, std::ptr::null(), 0) {
                        Ok(())
                    } else {
                        Err("cancelled".into())
                    }
                },
            )?;
            *count = scan.rows();
            Ok(())
        })();
        result
            .map_err(|e| set_err(err_buf, err_len, &format!("delta rows: {e}")))
            .is_ok()
    })
}

/// Return a retained batch by index (zero rows at end) or one spilled batch.
///
/// # Safety
/// Handle is live and exclusive. Supply NULL or len spill bytes and writable
/// output and error buffers. Views expire on advance, clear or close.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_delta_batch(
    decoder: *mut DeltaDecoder,
    index: usize,
    spill: *const u8,
    len: usize,
    out: *mut PgDatalakeRowBatch,
    err_buf: *mut c_char,
    err_len: usize,
) -> bool {
    guarded("delta batch", false, err_buf, err_len, || {
        let (Some(handle), Some(out)) = (decoder.as_mut(), out.as_mut()) else {
            return false;
        };
        let data = (!spill.is_null()).then(|| std::slice::from_raw_parts(spill, len));
        match handle.materialize(index, data) {
            Ok(batch) => {
                *out = batch;
                true
            }
            Err(e) => {
                set_err(err_buf, err_len, &e);
                false
            }
        }
    })
}

/// # Safety
/// A live decoder with a current batch. Consume the result before any
/// subsequent call on the handle. The error buffer is writable.
///
/// # Panics
/// Does not panic across the boundary: a formatted date or time holds no NUL
/// byte, so each `expect` holds, and the body runs under `guarded`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_delta_cell_text(
    decoder: *mut DeltaDecoder,
    column: usize,
    row: usize,
    err_buf: *mut c_char,
    err_len: usize,
) -> *const c_char {
    use crate::catalog::metadata::IcebergType as IT;
    guarded("delta cell", std::ptr::null(), err_buf, err_len, || {
        let Some(handle) = decoder.as_mut() else {
            return std::ptr::null();
        };
        let Some(col) = handle
            .view
            .as_ref()
            .filter(|v| row < v.rows)
            .and_then(|v| v.cols.get(column))
        else {
            return std::ptr::null();
        };
        handle.fallback = match handle.logical[column] {
            IT::Date => {
                CString::new(crate::writer::format_date_days(col.i64s()[row])).expect("date")
            }
            IT::Time => CString::new(crate::writer::format_time_us(col.i64s()[row])).expect("time"),
            // The handle owns the batch for the lifetime of its spans.
            _ => render_batch_cell(col, row),
        };
        handle.fallback.as_ptr()
    })
}

/// # Safety
/// No borrowed view of the live decoder remains in use.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_delta_clear(decoder: *mut DeltaDecoder) {
    if let Some(handle) = unsafe { decoder.as_mut() } {
        handle.view = None;
        handle.batch = None;
        handle.scan.clear();
    }
}

/// # Safety
/// The decoder is NULL or was allocated by `pg_datalake_delta_rows_stream`
/// and has no remaining users.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_delta_decoder_close(decoder: *mut DeltaDecoder) {
    if !decoder.is_null() {
        drop(unsafe { Box::from_raw(decoder) });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "host-integration")]
    #[test]
    fn staged_store_declines_retention_without_a_live_owner() {
        use crate::memory::front;
        assert_eq!(front::retain_prefix(1, 64 * 1024).0, 64 * 1024);
        front::set_enabled(true);
        let allowed = front::retain_prefix(1, 64 * 1024).0;
        front::set_enabled(false);
        assert_eq!(allowed, 0);
    }

    #[test]
    fn staged_ipc_replay_and_refusal() {
        extern "C" fn sink(ctx: *mut std::ffi::c_void, data: *const u8, len: usize) -> bool {
            if data.is_null() {
                return true;
            }
            let bytes = unsafe { &mut *ctx.cast::<Vec<u8>>() };
            if !bytes.is_empty() {
                return false;
            }
            bytes.extend_from_slice(unsafe { std::slice::from_raw_parts(data, len) });
            true
        }
        let schema = cr#"[{"name":"id","type":"long"},{"name":"s","type":"string"}]"#;
        let mut decoder = std::ptr::null_mut();
        let mut bytes = Vec::<u8>::new();
        let mut count = 0;
        let mut err = [0 as c_char; 256];
        let payload = br#"[[1,"a"],[2,null]]"#;
        let mut append = |handle: &mut *mut DeltaDecoder, data: &mut Vec<u8>, count: &mut i64| unsafe {
            pg_datalake_delta_rows_stream(
                handle,
                0,
                schema.as_ptr(),
                [true, true].as_ptr(),
                2,
                payload.as_ptr(),
                payload.len(),
                Some(sink),
                std::ptr::from_mut(data).cast(),
                count,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        assert!(append(&mut decoder, &mut bytes, &mut count));
        assert_eq!(count, 2);
        unsafe {
            let handle = &mut *decoder;
            assert_eq!(handle.materialize(0, None).unwrap().rows, 0);
            assert_eq!(handle.materialize(0, Some(&bytes)).unwrap().rows, 2);
            assert_eq!(handle.view.as_ref().unwrap().cols[1].nulls, [0, 1]);
            assert!(handle.materialize(0, Some(&bytes[..8])).is_err());
        }
        assert!(!append(&mut decoder, &mut bytes, &mut count));
        unsafe { pg_datalake_delta_decoder_close(decoder) };
    }

    /// A decoder of `columns` staged columns that holds the four rows of
    /// `payload` and has no current batch.
    fn holding(schema: &CStr, columns: usize, payload: &[u8]) -> *mut DeltaDecoder {
        extern "C" fn sink(_: *mut std::ffi::c_void, _: *const u8, _: usize) -> bool {
            true
        }
        let mut decoder = std::ptr::null_mut();
        let mut count = 0;
        let mut err = [0 as c_char; 256];
        assert!(unsafe {
            pg_datalake_delta_rows_stream(
                &raw mut decoder,
                1024,
                schema.as_ptr(),
                vec![true; columns].as_ptr(),
                columns,
                payload.as_ptr(),
                payload.len(),
                Some(sink),
                std::ptr::null_mut(),
                &raw mut count,
                err.as_mut_ptr(),
                err.len(),
            )
        });
        assert_eq!(count, 4);
        decoder
    }

    /// Make the first retained batch the current one.
    fn first_batch(decoder: *mut DeltaDecoder) -> PgDatalakeRowBatch {
        let mut out = PgDatalakeRowBatch::default();
        let mut err = [0 as c_char; 256];
        let (spill, err_buf) = (std::ptr::null(), err.as_mut_ptr());
        assert!(unsafe {
            pg_datalake_delta_batch(decoder, 0, spill, 0, &raw mut out, err_buf, 256)
        });
        out
    }

    /// What the export returns for one cell, and what it left in the error
    /// buffer. Without a cell to read it returns NULL and writes no error. A
    /// contained panic returns NULL too, with its text in the buffer.
    fn answer(decoder: *mut DeltaDecoder, column: usize, row: usize) -> (Option<String>, String) {
        let mut err = [0 as c_char; 256];
        unsafe {
            let cell = pg_datalake_delta_cell_text(decoder, column, row, err.as_mut_ptr(), 256);
            let owned = |text: *const c_char| CStr::from_ptr(text).to_str().unwrap().to_owned();
            ((!cell.is_null()).then(|| owned(cell)), owned(err.as_ptr()))
        }
    }

    fn text(decoder: *mut DeltaDecoder, column: usize, row: usize) -> String {
        let (text, error) = answer(decoder, column, row);
        assert_eq!(error, "", "column {column}, row {row}");
        text.unwrap()
    }

    /// The text of a staged cell, as C asks for it. A staged date and a
    /// staged time are read from the 64-bit values of the view and formatted
    /// here. Every other type goes through `render_batch_cell`.
    #[test]
    fn staged_cell_text_reads_dates_and_times_from_the_view() {
        let schema = cr#"[{"name":"d","type":"date"},{"name":"t","type":"time"},
            {"name":"n","type":"long"},{"name":"s","type":"string"},
            {"name":"at","type":"timestamp"},{"name":"b","type":"boolean"},
            {"name":"f","type":"double"},
            {"name":"i","type":"int"},{"name":"g","type":"float"}]"#;
        let payload = br#"[[{"d":0},{"t":0},7,"first",{"ts":0},true,1.5,-2147483648,0.1],
            [null,null,null,null,null,null,null,null,null],
            [{"d":11016},{"t":3723000004},-5,"",{"ts":951782400000001},false,-0.25,-1,-0.25],
            [{"d":-1},{"t":86399999999},9223372036854775807,"last",{"ts":-1},true,2.0,
             2147483647,16777216]]"#;
        let no_cell = (None, String::new());
        let decoder = holding(schema, 9, payload);
        // No batch yet: there is no cell to read.
        assert_eq!(answer(decoder, 0, 0), no_cell);
        let out = first_batch(decoder);
        assert_eq!((out.rows, out.live_count, out.n_cols), (4, 4, 9));
        // A staged batch holds every integer, a date and a time in 64 bits and
        // every float in 64: no staged column has one of the 32-bit kinds.
        let kinds: Vec<i32> = unsafe { std::slice::from_raw_parts(out.cols, 9) }
            .iter()
            .map(|column| column.kind)
            .collect();
        assert_eq!(kinds, [2, 2, 2, 5, 4, 1, 3, 2, 3]);
        let column = |column: usize| {
            (0..4)
                .map(|row| text(decoder, column, row))
                .collect::<Vec<_>>()
        };
        // Row 1 is NULL in every column. C reads its NULL byte and never
        // asks for its text; the slot holds what the builder left there.
        assert_eq!(
            column(0),
            ["1970-01-01", "1970-01-01", "2000-02-29", "1969-12-31"]
        );
        assert_eq!(
            column(1),
            [
                "00:00:00.000000",
                "00:00:00.000000",
                "01:02:03.000004",
                "23:59:59.999999"
            ]
        );
        assert_eq!(column(2), ["7", "0", "-5", "9223372036854775807"]);
        assert_eq!(column(3), ["first", "", "", "last"]);
        assert_eq!(
            column(4),
            [
                "1970-01-01 00:00:00.000000+00",
                "1970-01-01 00:00:00.000000+00",
                "2000-02-29 00:00:00.000001+00",
                "1969-12-31 23:59:59.999999+00"
            ]
        );
        assert_eq!(column(5), ["t", "f", "f", "t"]);
        assert_eq!(column(6), ["1.5", "0", "-0.25", "2"]);
        assert_eq!(column(7), ["-2147483648", "0", "-1", "2147483647"]);
        assert_eq!(column(8), ["0.1", "0", "-0.25", "16777216"]);
        let view = unsafe { (*decoder).view.as_ref().unwrap() };
        for nulls in view.cols.iter().map(|col| &col.nulls) {
            assert_eq!(nulls, &[0, 1, 0, 0]);
        }
        // A row or a column outside the batch, and no decoder, give no text
        // and no error: nothing was read.
        for (column, row) in [(0, 4), (1, usize::MAX), (3, 4), (9, 0), (usize::MAX, 0)] {
            assert_eq!(answer(decoder, column, row), no_cell, "{column}, {row}");
        }
        assert_eq!(answer(std::ptr::null_mut(), 0, 0), no_cell);
        // The text belongs to the handle until its next call.
        assert_eq!(text(decoder, 1, 3), "23:59:59.999999");
        unsafe {
            pg_datalake_delta_clear(decoder);
            assert_eq!(answer(decoder, 0, 0), no_cell);
            pg_datalake_delta_decoder_close(decoder);
        }
    }

    /// A staged date or time whose column holds no 64-bit integers is a
    /// defect of the reader. The export contains it: NULL and the error, never
    /// the text of a buffer the column does not have.
    #[test]
    fn a_staged_date_or_time_of_another_kind_is_an_error() {
        use crate::parquet::ColumnData;
        let schema = cr#"[{"name":"d","type":"date"},{"name":"t","type":"time"}]"#;
        let payload = br#"[[{"d":0},{"t":0}],[{"d":1},{"t":1}],
            [{"d":2},{"t":2}],[{"d":3},{"t":3}]]"#;
        let decoder = holding(schema, 2, payload);
        assert_eq!(first_batch(decoder).rows, 4);
        for column in [0, 1] {
            for data in [
                ColumnData::Int32(vec![1; 4].into()),
                ColumnData::Float32(vec![1.5; 4].into()),
                ColumnData::Date32Days(vec![1; 4].into()),
                ColumnData::Bool(vec![1; 4]),
                ColumnData::Float64(vec![1.5; 4].into()),
                ColumnData::Text(Vec::new()),
                ColumnData::Bytes(Vec::new()),
                ColumnData::Rendered {
                    spans: Vec::new(),
                    text: vec!["1970-01-02".into(); 4],
                },
            ] {
                let context = format!("{column}: {data:?}");
                let view = unsafe { (*decoder).view.as_mut().unwrap() };
                view.cols[column].data = data;
                for row in [0, 3] {
                    let error = format!(
                        "delta cell: internal panic: index out of bounds: \
                         the len is 0 but the index is {row}"
                    );
                    assert_eq!(answer(decoder, column, row), (None, error), "{context}");
                }
            }
        }
        unsafe { pg_datalake_delta_decoder_close(decoder) };
    }
}
