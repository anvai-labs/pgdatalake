//! Poison a lock as a contained panic does: while its guard is held.

/// `hold` takes the lock on a thread that then panics with the guard.
pub(crate) fn poison<G>(hold: impl FnOnce() -> G + Send) {
    std::thread::scope(|scope| {
        let holder = scope.spawn(|| {
            let _guard = hold();
            panic!("injected panic under a lock");
        });
        assert!(holder.join().is_err());
    });
}
