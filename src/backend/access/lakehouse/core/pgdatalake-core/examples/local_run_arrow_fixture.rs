//! Test host for in-process Arrow transfer to Python on Linux.
#![cfg(target_os = "linux")]

use arrow::{
    array::{Array, StructArray},
    ffi::{to_ffi, FFI_ArrowArray, FFI_ArrowSchema},
};
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        local_run::{LocalPublishedTable, LocalRunBinding},
        run::{RecordedRun, RunAccess, RunEnrollment, RunReadLimits},
        ReadCancellation, VisibleReadError,
    },
};
use serde::Deserialize;
use std::{
    ffi::{c_char, CStr},
    fs::File,
    os::fd::{BorrowedFd, RawFd},
};

#[derive(Deserialize)]
struct Fixture {
    request: String,
    record: String,
    published_root: String,
    table_uuid: uuid::Uuid,
    metadata_uri: String,
    metadata_sha256: String,
}

type Grant = extern "C" fn() -> i32;
type Deliver = extern "C" fn(*mut FFI_ArrowArray, *mut FFI_ArrowSchema) -> i32;

fn run(
    f: Fixture,
    directory: File,
    grant: Grant,
    deliver: Deliver,
) -> Result<(), VisibleReadError> {
    let wire_error = |e: pgdatalake_core::catalog::run_input::RunInputError| {
        VisibleReadError::BindingChanged(e.to_string())
    };
    let request = RunRequest::decode(f.request.as_bytes()).map_err(wire_error)?;
    let record = RunRecord::decode(f.record.as_bytes()).map_err(wire_error)?;
    let table = LocalPublishedTable::new(directory, f.published_root)?;
    let binding = LocalRunBinding {
        table: &table,
        enrollment: RunEnrollment {
            installation: "trial",
            authority: "warehouse",
            profile: "linux-local",
            binding_id: "orders",
            generation: 1,
            reference: "main",
            table_uuid: f.table_uuid,
        },
        metadata_uri: &f.metadata_uri,
        metadata_sha256: &f.metadata_sha256,
    };
    let cancellation = ReadCancellation::default();
    let mut stream = binding.open(
        RecordedRun {
            request: &request,
            record: &record,
            run_id: "job",
            alias: "orders",
        },
        RunReadLimits {
            max_outstanding_batches: 16,
            max_retained_bytes: 1024 * 1024,
            cancellation: cancellation.clone(),
        },
        |_| match grant() {
            // Simulate cancellation inside an otherwise successful grant callback.
            -1 => {
                cancellation.cancel();
                Ok(RunAccess::Direct { generation: 1 })
            }
            0 => Err(VisibleReadError::PermissionDenied(
                "fixture grant revoked".into(),
            )),
            1 => Ok(RunAccess::Direct { generation: 1 }),
            2 => Ok(RunAccess::Governed),
            generation => Ok(RunAccess::Direct {
                generation: i64::from(generation),
            }),
        },
    )?;
    while let Some(batch) = stream.next_batch()? {
        let data = StructArray::from(batch.record_batch().clone()).to_data();
        let (mut array, mut schema) =
            to_ffi(&data).map_err(|e| VisibleReadError::Unavailable(e.to_string()))?;
        if deliver(&raw mut array, &raw mut schema) != 0 {
            cancellation.cancel();
        }
    }
    Ok(())
}

/// Run the Rust worker synchronously on the calling Python thread.
///
/// # Safety
/// The caller supplies a live directory fd, a NUL-terminated fixture JSON
/// string and synchronous callbacks. The receiver must move the C Data
/// structures during the callback to retain a batch.
#[no_mangle]
pub unsafe extern "C" fn local_run_arrow_fixture(
    directory: RawFd,
    config: *const c_char,
    grant: Grant,
    deliver: Deliver,
) -> i32 {
    let Ok(f) = serde_json::from_slice(unsafe { CStr::from_ptr(config) }.to_bytes()) else {
        return -1;
    };
    let Ok(fd) = (unsafe { BorrowedFd::borrow_raw(directory) }).try_clone_to_owned() else {
        return -1;
    };
    match run(f, File::from(fd), grant, deliver) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("{e}");
            match e {
                VisibleReadError::PermissionDenied(_)
                | VisibleReadError::Storage(pgdatalake_core::storage::StorageError::ReadDenied(
                    _,
                )) => 1,
                VisibleReadError::BindingChanged(_) => 2,
                VisibleReadError::PinUnavailable(_) => 3,
                VisibleReadError::Unsupported(_) => 4,
                VisibleReadError::Storage(
                    pgdatalake_core::storage::StorageError::ReadInterrupted,
                ) => 5,
                VisibleReadError::Unavailable(_) => 6,
                VisibleReadError::Storage(pgdatalake_core::storage::StorageError::NotFound(_)) => 7,
                _ => -1,
            }
        }
    }
}
