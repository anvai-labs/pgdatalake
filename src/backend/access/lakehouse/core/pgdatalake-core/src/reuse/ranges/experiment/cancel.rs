//! One request can stop independently of the host's authorization grant.

use super::{copies::CopyPin, fill, Binding, Error, Owner, OVERHEAD};
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc, Barrier,
};

const OPEN: u8 = 0;
const CANCELLED: u8 = 1;
const COMMITTED: u8 = 2;

// Only the winning transition can retire an open operation. Comparing
// and assembling bytes remain provisional until the final claim.
fn claim(state: &AtomicU8, outcome: u8) -> bool {
    state
        .compare_exchange(OPEN, outcome, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}

#[derive(Default)]
pub(super) struct Cancellation(Option<Arc<AtomicU8>>);

pub(super) struct Signal(Arc<AtomicU8>);

impl Cancellation {
    // Only the test driver allocates a signal. Ordinary requests carry None.
    pub(super) fn handle(&mut self) -> Signal {
        let state = self.0.get_or_insert_with(|| Arc::new(AtomicU8::new(OPEN)));
        Signal(Arc::clone(state))
    }

    pub(super) fn cancelled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|state| state.load(Ordering::Acquire) == CANCELLED)
    }

    pub(super) fn try_commit(&self) -> bool {
        self.0.as_ref().is_none_or(|state| claim(state, COMMITTED))
    }
}

impl Signal {
    pub(super) fn cancel(&self) -> bool {
        claim(&self.0, CANCELLED)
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
        assert!(signal.cancel());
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
        assert!(!late.cancel());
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
        assert!(signal.cancel());
        assert_eq!(owner.commit(pending.compare()), Err(Error::Conflict));
        assert!(!owner.files.contains_key(&3));
        assert!(owner.hold(1, 0, 4).is_none());
        owner.restart();
        assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
    }
}

#[test]
fn cancellation_cannot_hide_revoked_authority() {
    for limit in [0, 3] {
        let mut owner = paired(limit, 16);
        let mut pending = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        let signal = pending.cancellation.handle();
        let compared = pending.compare();
        owner.revoke(3);
        assert!(signal.cancel());
        assert_eq!(owner.commit(compared), Err(Error::Denied));
        assert!(!owner.files.contains_key(&3));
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
        assert!(signal.cancel());
        assert!(owner.prepare(pin).is_none());
    });
}

#[test]
fn cancellation_between_parts_stops_before_the_next_extent() {
    for limit in [0, 3] {
        let mut owner = paired(limit, 16);
        fill(&mut owner, 1, 4, b"efgh").unwrap();
        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        let mut pin = owner.hold(1, 1, 7).unwrap();
        let signal = pin.cancellation.handle();
        let mut copied = 0;
        let result = owner.prepare_with(pin, |len| {
            copied = len;
            assert!(signal.cancel());
        });
        assert!(result.is_none());
        assert_eq!(copied, 3);
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
        assert_eq!(
            owner.deliver(owner.hold(1, 1, 7).unwrap()).unwrap(),
            b"bcdefg"
        );
    }
}

#[test]
fn cancellation_before_handoff_stops_only_one_copy() {
    check_copy_cancellation(|owner, pin, signal| {
        let ready = owner.prepare(pin).unwrap();
        assert!(signal.cancel());
        assert_eq!(owner.finish(ready), None);
    });
}

#[test]
fn cancellation_after_handoff_cannot_claim_the_output() {
    for limit in [0, 3] {
        let owner = paired(limit, 9);
        let mut pin = owner.hold(1, 0, 4).unwrap();
        let late = pin.cancellation.handle();
        let ready = owner.prepare(pin).unwrap();
        let delivered = owner.finish(ready).unwrap();
        assert!(!late.cancel());
        assert_eq!(delivered, b"abcd");
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
    }
}

// Race the real owner transition against a signal on a separate thread.
// The two sequential orders above cover both outcomes without depending
// on the scheduler to pick a particular winner here.
fn race<T>(signal: &Signal, finish: impl FnOnce() -> T) -> (bool, T) {
    let start = Barrier::new(2);
    std::thread::scope(|threads| {
        let cancel = threads.spawn(|| {
            start.wait();
            signal.cancel()
        });
        start.wait();
        let result = finish();
        let stopped = cancel.join().unwrap();
        assert!(!signal.cancel());
        (stopped, result)
    })
}

#[test]
fn concurrent_cancellation_and_publication_have_one_winner() {
    for limit in [0, 3] {
        let mut owner = paired(limit, 16);
        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        let mut pending = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        let signal = pending.cancellation.handle();
        let compared = pending.compare();
        let (stopped, publication) = race(&signal, || owner.commit(compared));
        if stopped {
            assert_eq!(publication, Err(Error::Cancelled));
            assert!(!owner.files.contains_key(&3));
        } else {
            publication.unwrap();
            assert_eq!(
                owner.deliver(owner.hold(3, 0, 4).unwrap()).unwrap(),
                b"abcd"
            );
            owner.discard(3);
        }
        assert_eq!(owner.order, [1, 2]);
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
    }
}

#[test]
fn concurrent_cancellation_and_handoff_have_one_winner() {
    for limit in [0, 3] {
        let owner = paired(limit, 9);
        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        let mut pin = owner.hold(1, 0, 4).unwrap();
        let signal = pin.cancellation.handle();
        let ready = owner.prepare(pin).unwrap();
        let (stopped, delivery) = race(&signal, || owner.finish(ready));
        assert_eq!(
            delivery.as_deref(),
            (!stopped).then_some(b"abcd".as_slice())
        );
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
    }
}
