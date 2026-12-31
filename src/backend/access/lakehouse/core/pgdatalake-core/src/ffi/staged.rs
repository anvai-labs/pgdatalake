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
            IT::Date => CString::new(crate::writer::format_date_days(col.i64s[row])).expect("date"),
            IT::Time => CString::new(crate::writer::format_time_us(col.i64s[row])).expect("time"),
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
}
