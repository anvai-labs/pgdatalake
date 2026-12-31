//! One request can stop independently of the host's authorization grant.

use super::{copies::CopyPin, fill, Binding, Error, Owner, OVERHEAD};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Default)]
pub(super) struct Cancellation(Option<Arc<AtomicBool>>);

struct Signal(Arc<AtomicBool>);

impl Cancellation {
    // Only the test driver allocates a signal. Ordinary requests carry None.
    fn handle(&mut self) -> Signal {
        Signal(self.0.get_or_insert_default().clone())
    }

    pub(super) fn cancelled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
    }
}

impl Signal {
    fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

fn paired(limit: usize, slots: usize) -> Owner {
    let mut owner = Owner::hosted(32_768, slots, 25).unwrap();
    owner.set_limit(limit);
    for scope in [1, 2] {
        fill(&mut owner, scope, 0, b"abcd").unwrap();
    }
    owner
}

#[test]
fn cancellation_after_comparison_preserves_the_sibling_publication() {
    for limit in [0, 3] {
        let mut owner = paired(limit, 16);
        let mut pending = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        let signal = pending.cancellation.handle();
        let compared = pending.compare();
        let mut sibling = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        let late = sibling.cancellation.handle();
        let sibling = sibling.compare();

        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        owner.physical.delay_releases(true);
        signal.cancel();
        assert_eq!(owner.commit(compared), Err(Error::Cancelled));
        assert!(!owner.files.contains_key(&3));
        assert_eq!(owner.order, [1, 2]);
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
        assert_eq!(owner.logical.pending(), [4, 4, OVERHEAD, OVERHEAD]);
        assert_eq!(owner.physical.pending(), [4, OVERHEAD, OVERHEAD]);
        owner.physical.delay_releases(false);
        assert_eq!(owner.physical.retry_releases(), 3);

        owner.commit(sibling).unwrap();
        late.cancel();
        assert_eq!(fill(&mut owner, 3, 0, b"abcd"), Err(Error::Covered));
        assert_eq!(owner.order, [1, 2, 3]);
        assert_eq!(
            owner.deliver(owner.hold(3, 0, 4).unwrap()).unwrap(),
            b"abcd"
        );
        owner.restart();
        assert_eq!(owner.logical.snapshot(), Vec::new());
        assert_eq!(owner.physical.snapshot(), Vec::new());
    }
}

#[test]
fn cancellation_cannot_hide_a_comparison_conflict() {
    for limit in [0, 3] {
        let mut owner = paired(limit, 16);
        let mut pending = owner.stage(3, &Binding::approved(), 0, b"abcX").unwrap();
        let signal = pending.cancellation.handle();
        signal.cancel();
        assert!(owner.commit(pending.compare()).is_err());
        assert!(!owner.files.contains_key(&3));
        assert!(owner.hold(1, 0, 4).is_none());
        owner.restart();
        assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
    }
}

fn check_copy_cancellation(cancel: impl Fn(&Owner, CopyPin, Signal)) {
    for limit in [0, 3] {
        // Six retention records, two copies and one reserved drain slot.
        let owner = paired(limit, 9);
        let retained = (owner.logical.snapshot(), owner.physical.snapshot());
        let mut pin = owner.hold(1, 0, 4).unwrap();
        let signal = pin.cancellation.handle();
        let sibling = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        owner.physical.delay_releases(true);
        cancel(&owner, pin, signal);
        assert_eq!(owner.pins.receipts(), [1]);
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
        assert_eq!(owner.order, [1, 2]);
        assert!(owner.hold(2, 0, 1).is_none());
        owner.physical.delay_releases(false);
        assert_eq!(owner.physical.retry_releases(), 1);
        assert!(owner.hold(2, 0, 1).is_some());
        assert_eq!(owner.finish(sibling).unwrap(), b"abcd");
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
        assert_eq!(owner.logical.snapshot(), retained.0);
        assert_eq!(owner.physical.snapshot(), retained.1);
    }
}

#[test]
fn cancellation_before_assembly_stops_only_one_copy() {
    check_copy_cancellation(|owner, pin, signal| {
        signal.cancel();
        assert!(owner.prepare(pin).is_none());
    });
}

#[test]
fn cancellation_before_handoff_stops_only_one_copy() {
    check_copy_cancellation(|owner, pin, signal| {
        let ready = owner.prepare(pin).unwrap();
        signal.cancel();
        assert_eq!(owner.finish(ready), None);
    });
}
