//! The orphan-candidate report of one table (module retention, step 2).
//!
//! Read-only: one listing under the table's location, one walk of what the
//! table's metadata references, and the difference older than a cutoff. It
//! deletes nothing and proves nothing about who owns a listed object.

use std::ffi::{c_char, CString};
use std::time::Duration;

use super::{borrow_string, contained, return_read_handle, PgDatalakeReadStatus};
use crate::read_root::{ReadError, SCOPED_METADATA_BYTES, SCOPED_METADATA_DEADLINE};
use crate::retention::{
    list_table_objects, orphan_candidates, reachable_objects, TableObject, WalkLimits,
};
use crate::storage::{
    expand_metadata_bounded, parse_location, BoundedReadErrors, Location, ReadInterruptProbe,
    S3ClientOptions, S3Options, StorageError,
};
use crate::table_reader::TableReader;

/// The most one manifest list or manifest may hold, and how long one may
/// take. A table with a larger one is refused, as a walk over its object
/// limit is.
const MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
const MANIFEST_DEADLINE: Duration = Duration::from_secs(30);

/// What the host resolved for the table after its own permission checks.
#[repr(C)]
pub struct PgDatalakeOrphanOptions {
    pub endpoint: *const c_char,
    pub warehouse: *const c_char,
    pub token: *const c_char,
    pub table_namespace: *const c_char,
    pub table: *const c_char,
    pub s3_endpoint: *const c_char,
    pub s3_access_key: *const c_char,
    pub s3_secret_key: *const c_char,
    /// Only objects last modified before this instant are candidates.
    pub older_than_ms: i64,
    /// The most objects the listing and the walk may each hold.
    pub max_objects: i64,
}

/// The size of the two sets the candidates were taken from.
#[repr(C)]
pub struct PgDatalakeOrphanSummary {
    pub candidates: i64,
    pub listed: i64,
    pub referenced: i64,
}

#[repr(C)]
pub struct PgDatalakeOrphanRow {
    pub path: *const c_char,
    pub bytes: i64,
    pub last_modified_ms: i64,
}

pub struct OrphanReport {
    rows: Vec<(CString, i64, i64)>,
}

/// A table the walk or the listing refuses is not a transport failure: the
/// same call will refuse it again.
fn refusal(error: StorageError) -> ReadError {
    match error {
        StorageError::Decode(m) | StorageError::Config(m) => {
            ReadError(PgDatalakeReadStatus::ReadUnsupported, m)
        }
        other => other.into(),
    }
}

/// One whole object, through a handle opened for its own URI.
fn fetch(
    uri: &str,
    s3: &S3Options,
    max_bytes: u64,
    deadline: Duration,
    interrupt: Option<ReadInterruptProbe>,
) -> Result<Vec<u8>, StorageError> {
    let (io, key) = crate::scan::open_for(uri, Some(s3))?;
    io.with_read_interrupt(interrupt)
        .get_bytes_bounded_with_errors(&key, max_bytes, deadline, BoundedReadErrors::Provider)
}

/// Where the catalog says the table's current metadata file is. Always a
/// catalog request, never a kept answer.
fn current_metadata(
    client: &TableReader,
    levels: &[&str],
    table: &str,
) -> Result<(String, S3Options), ReadError> {
    let (config, asked) = client.lent_config()?;
    let (loaded, s3) = match client.catalog().load_table(levels, table) {
        Ok(loaded) => (loaded, client.merged_storage(&config)),
        Err(error) => match client.after_failed_load(levels, table, &error, asked) {
            Ok(retried) => (retried.answer, retried.s3),
            Err(_) => return Err(error.into()),
        },
    };
    Ok((loaded.metadata_location, s3))
}

/// A metadata file over the limit, or at an address that is not an S3 one,
/// refuses the table as a manifest in that state does. A handle that cannot
/// be opened for a sound address, as with a mapping that holds no storage
/// keys, is not a property of the table and stays a failure to read.
fn metadata_bytes(
    uri: &str,
    s3: &S3Options,
    interrupt: Option<ReadInterruptProbe>,
) -> Result<Vec<u8>, ReadError> {
    if !matches!(parse_location(uri), Ok(Location::S3 { .. })) {
        return Err(ReadError::unsupported(
            "the metadata file is not at an S3 address",
        ));
    }
    let (io, key) = crate::scan::open_for(uri, Some(s3))?;
    io.with_read_interrupt(interrupt)
        .get_bytes_bounded_with_errors(
            &key,
            SCOPED_METADATA_BYTES as u64,
            SCOPED_METADATA_DEADLINE,
            BoundedReadErrors::Provider,
        )
        .map_err(refusal)
}

fn table_location(metadata: &[u8]) -> Result<String, ReadError> {
    #[derive(serde::Deserialize)]
    struct Located {
        location: String,
    }
    let json =
        expand_metadata_bounded(metadata.to_vec(), SCOPED_METADATA_BYTES).map_err(refusal)?;
    serde_json::from_slice::<Located>(&json)
        .map(|located| located.location)
        .map_err(|e| ReadError(PgDatalakeReadStatus::ReadUnsupported, e.to_string()))
}

unsafe fn candidates(
    input: &PgDatalakeOrphanOptions,
    interrupt: Option<ReadInterruptProbe>,
) -> Result<(Vec<TableObject>, usize, usize), ReadError> {
    let text = |p| unsafe { borrow_string(p) };
    let optional = |p| Some(text(p)).filter(|s| !s.is_empty());
    let namespace = text(input.table_namespace);
    let levels: Vec<_> = namespace.split('.').collect();
    let table = text(input.table);
    let limit = usize::try_from(input.max_objects)
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| ReadError::unsupported("the object limit must be positive"))?;
    let s3 = S3ClientOptions {
        endpoint: optional(input.s3_endpoint),
        region: None,
        access_key_id: optional(input.s3_access_key),
        secret_access_key: optional(input.s3_secret_key),
        path_style: true,
    };
    let _scope = crate::reuse::scope::implicit();
    let client = TableReader::new(
        &text(input.endpoint),
        &text(input.warehouse),
        &text(input.token),
        &s3,
    )?;

    // The listing comes first and the metadata that is walked is loaded
    // after it, so a file committed while the listing ran is referenced by
    // the walk and is not reported. The location has to be known before
    // the listing, hence the first load.
    let (first_location, s3) = current_metadata(&client, &levels, &table)?;
    let first = metadata_bytes(&first_location, &s3, interrupt)?;
    let location = table_location(&first)?;
    let listed = list_table_objects(&location, Some(&s3), limit, interrupt).map_err(refusal)?;
    let (metadata_location, s3) = current_metadata(&client, &levels, &table)?;
    // A metadata file is written once, so the same address is the same file.
    let metadata = if metadata_location == first_location {
        first
    } else {
        metadata_bytes(&metadata_location, &s3, interrupt)?
    };
    let limits = WalkLimits {
        metadata_bytes: SCOPED_METADATA_BYTES,
        objects: limit,
    };
    let reachable = reachable_objects(&metadata, &metadata_location, limits, &mut |uri| {
        fetch(uri, &s3, MANIFEST_BYTES, MANIFEST_DEADLINE, interrupt)
    })
    .map_err(refusal)?;
    // A table that moved since the listing is refused by the difference
    // itself: it refuses a listed object outside the location the walk found.
    let found = orphan_candidates(&reachable, &listed, input.older_than_ms).map_err(refusal)?;
    Ok((found, listed.len(), reachable.objects.len()))
}

/// The orphan candidates of one table. All strings in output rows borrow
/// the returned handle.
///
/// # Safety
/// Input and its C strings must be valid for the call. Output arguments
/// must point to writable storage. Release success exactly once with
/// `pg_datalake_orphans_free`.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_orphans_open(
    input: *const PgDatalakeOrphanOptions,
    interrupt: Option<extern "C" fn() -> bool>,
    summary: *mut PgDatalakeOrphanSummary,
    status: *mut PgDatalakeReadStatus,
) -> *mut OrphanReport {
    let result = std::panic::catch_unwind(|| -> Result<OrphanReport, ReadError> {
        let input = unsafe { input.as_ref() }
            .ok_or_else(|| ReadError::unsupported("missing orphan report input"))?;
        let (found, listed, referenced) = unsafe { candidates(input, interrupt) }?;
        let count = |n: usize| {
            i64::try_from(n).map_err(|_| ReadError::unsupported("object count overflow"))
        };
        let mut rows = Vec::with_capacity(found.len());
        for object in found {
            let path = CString::new(object.uri)
                .map_err(|_| ReadError::unsupported("invalid object path"))?;
            let bytes = i64::try_from(object.size)
                .map_err(|_| ReadError::unsupported("object size overflow"))?;
            rows.push((path, bytes, object.last_modified_ms));
        }
        unsafe {
            summary.write(PgDatalakeOrphanSummary {
                candidates: count(rows.len())?,
                listed: count(listed)?,
                referenced: count(referenced)?,
            });
        };
        Ok(OrphanReport { rows })
    })
    .unwrap_or_else(|_| Err(ReadError::unsupported("orphan report failure")));
    // Do not propagate provider text, which can contain signed object URIs.
    unsafe { return_read_handle(result, status, std::ptr::null_mut(), 0) }
}

/// # Safety
/// The report must be live and output must be writable for one row.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_orphans_row(
    report: *const OrphanReport,
    index: i64,
    out: *mut PgDatalakeOrphanRow,
) -> bool {
    contained("orphans row", false, || {
        let Some(report) = (unsafe { report.as_ref() }) else {
            return false;
        };
        let Some((path, bytes, modified)) =
            usize::try_from(index).ok().and_then(|i| report.rows.get(i))
        else {
            return false;
        };
        unsafe {
            out.write(PgDatalakeOrphanRow {
                path: path.as_ptr(),
                bytes: *bytes,
                last_modified_ms: *modified,
            });
        };
        true
    })
}

/// # Safety
/// The pointer must be NULL or a live report handle, freed only once.
#[no_mangle]
pub unsafe extern "C" fn pg_datalake_orphans_free(report: *mut OrphanReport) {
    contained("orphans free", (), || {
        if !report.is_null() {
            drop(unsafe { Box::from_raw(report) });
        }
    });
}
