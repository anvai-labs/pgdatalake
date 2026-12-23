//! The C entry points of the cache owner, as PostgreSQL calls them: on the
//! calling thread, with the table and the address function of the host.

use super::{
    markers_stored, pg_datalake_instance_owner, pg_datalake_instance_start,
    pg_datalake_instance_stop,
};
use crate::memory::front::{acquire, Credit};
use crate::memory::host::table_bytes;
use std::ffi::{CStr, CString};
use std::sync::atomic::{AtomicU64, Ordering};

const SLOTS: usize = 8;
const MIB: u64 = 1024 * 1024;
static NEXT: AtomicU64 = AtomicU64::new(0);

/// A table that outlives one owner, as the shared memory segment does.
fn table() -> &'static mut [u8] {
    Box::leak(vec![0; table_bytes(SLOTS).unwrap()].into_boxed_slice())
}

fn start(path: &CStr, table: &mut [u8], epoch: u64) -> bool {
    let dirs = CString::new("none").unwrap();
    let data_dir = CString::new("/pgdata").unwrap();
    // SAFETY: every string is NUL-terminated. The owner keeps the table
    // until it stops: `table` leaks it, and each test stops one owner before
    // it starts the next or reads the table.
    unsafe {
        pg_datalake_instance_start(
            path.as_ptr(),
            4,
            dirs.as_ptr(),
            7,
            data_dir.as_ptr(),
            table.as_mut_ptr(),
            table.len(),
            epoch,
            MIB,
            0,
        )
    }
}

#[test]
fn the_start_call_attaches_the_table_with_the_hosts_store() {
    let path = CString::new(format!(
        "/tmp/lh-instance-start-{}-{}.sock",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
    .unwrap();
    let table = table();
    let stop = || {
        pg_datalake_instance_stop();
        let _ = std::fs::remove_file(path.to_str().unwrap());
    };
    assert!(start(&path, table, 7), "the first owner did not start");
    stop();
    let before = markers_stored();
    assert!(start(&path, table, 8), "the next owner did not start");
    let after = markers_stored();
    stop();
    // A later owner publishes its epoch before it serves. Only the host's
    // store may publish, so a start that went around it leaves no mark.
    assert!(
        after > before,
        "the owner published its epoch without the host's store"
    );
}

#[test]
fn the_owner_call_fills_and_clears_the_published_address() {
    thread_local! {
        static LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    extern "C" fn unpublished(_: *mut u8, _: usize) -> usize {
        LOOKUPS.set(LOOKUPS.get() + 1);
        0
    }
    let owner = |enabled, refresh| {
        // SAFETY: a NULL path names no owner, and the callback writes nothing.
        unsafe { pg_datalake_instance_owner(std::ptr::null(), enabled, refresh) }
    };
    // Without a known owner, a claim asks the host for the current address.
    owner(true, Some(unpublished));
    assert_eq!(acquire(1), Credit::Refused);
    assert_eq!(
        LOOKUPS.get(),
        1,
        "the claim did not reach the host's function"
    );
    owner(true, None);
    assert_eq!(acquire(1), Credit::Refused);
    assert_eq!(
        LOOKUPS.get(),
        1,
        "the claim used a function the host withdrew"
    );
    owner(false, None);
}
