//! One-shot faults for tests, armed per thread and tripped inside real work.

use crate::storage::StorageError;
use std::cell::Cell;

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    Panic(&'static str),
    Error(&'static str),
}

thread_local! {
    static ARMED: Cell<Option<Fault>> = const { Cell::new(None) };
}

/// Make the next [`trip`] or [`check`] of `point` on this thread panic.
pub(crate) fn arm(point: &'static str) {
    ARMED.set(Some(Fault::Panic(point)));
}

/// Make the next [`check`] of `point` on this thread return an error.
pub(crate) fn arm_error(point: &'static str) {
    ARMED.set(Some(Fault::Error(point)));
}

/// Whether the armed fault was reached; a test must check that it was.
pub(crate) fn fired() -> bool {
    ARMED.get().is_none()
}

pub(crate) fn trip(point: &'static str) {
    if ARMED.get() == Some(Fault::Panic(point)) {
        ARMED.set(None);
        panic!("injected fault: {point}");
    }
}

/// Like [`trip`], where the surrounding work can also fail with an error.
pub(crate) fn check(point: &'static str) -> Result<(), StorageError> {
    trip(point);
    if ARMED.get() == Some(Fault::Error(point)) {
        ARMED.set(None);
        return Err(StorageError::Config(format!("injected fault: {point}")));
    }
    Ok(())
}
