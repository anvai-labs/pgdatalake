//! One-shot panics for tests, armed per thread and tripped inside real work.

use std::cell::Cell;

thread_local! {
    static ARMED: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// Make the next [`trip`] of `point` on this thread panic.
pub(crate) fn arm(point: &'static str) {
    ARMED.set(Some(point));
}

/// Whether the armed fault was reached; a test must check that it was.
pub(crate) fn fired() -> bool {
    ARMED.get().is_none()
}

pub(crate) fn trip(point: &'static str) {
    if ARMED.get() == Some(point) {
        ARMED.set(None);
        panic!("injected fault: {point}");
    }
}
