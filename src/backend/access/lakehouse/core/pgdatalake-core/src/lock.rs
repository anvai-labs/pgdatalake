//! Locks that outlive one call.
//!
//! The C boundary contains a panic, but a lock the panicking code held
//! stays poisoned. Unwrapping it later panics again, perhaps in a
//! destructor or in an export that has no guard, and ends the backend after
//! all. These helpers take the lock anyway. Use them where the value stays
//! valid whatever its holder was doing; a value that can be left
//! inconsistent needs its own repair, as the block cache has.

use std::sync::{Mutex, MutexGuard, PoisonError};

pub(crate) fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
