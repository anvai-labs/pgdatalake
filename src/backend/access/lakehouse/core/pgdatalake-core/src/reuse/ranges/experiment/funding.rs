//! Test-only owner receipts for logical, physical and execution budgets.

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};

use crate::memory::admission::{
    AdmissionError, AdmissionLedger, Class, Holder, Limits, ReservationId,
};

#[derive(Clone, Copy, PartialEq)]
enum Settlement {
    Live,
    Pending,
    // The physical release batch has not been reconciled. Preserve an
    // independent logical delay if the two faults overlap.
    Held { delayed: bool },
}

struct Grant {
    bytes: u64,
    settlement: Settlement,
}

struct State {
    ledger: AdmissionLedger,
    epoch: u64,
    limits: Limits,
    slots: NonZeroUsize,
    delay: bool,
    hold: bool,
    // The ledger exposes aggregate usage only. Keep the individual
    // grants for comparison with the independent event trace.
    grants: BTreeMap<ReservationId, Grant>,
}

impl State {
    fn pending_ids(&self) -> impl Iterator<Item = ReservationId> + '_ {
        self.grants
            .iter()
            .filter_map(|(&id, grant)| (grant.settlement == Settlement::Pending).then_some(id))
    }

    fn acknowledge(&mut self, epoch: u64, id: ReservationId) -> Result<bool, AdmissionError> {
        let settled = self.ledger.acknowledge_release(epoch, Holder::Owner, id)?;
        if settled {
            assert!(self.grants.remove(&id).unwrap().settlement == Settlement::Pending);
        }
        Ok(settled)
    }
}

// Only a physical book has a logical partner. Always lock physical
// before logical. A receipt never needs to take a second lock.
pub struct Book {
    state: Arc<Mutex<State>>,
    logical: Option<Arc<Mutex<State>>>,
}

pub struct Receipt {
    state: Arc<Mutex<State>>,
    id: ReservationId,
}

impl Drop for Receipt {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        let settlement = if state.hold {
            Settlement::Held {
                delayed: state.delay,
            }
        } else {
            Settlement::Pending
        };
        state.grants.get_mut(&self.id).unwrap().settlement = settlement;
        if !state.delay && !state.hold {
            let epoch = state.epoch;
            assert!(state.acknowledge(epoch, self.id).unwrap());
        }
    }
}

// Only a freed allocation yields this message. Keep both the destination
// and the original epoch so a late delivery cannot target another grant.
pub(super) struct Release {
    state: Arc<Mutex<State>>,
    epoch: u64,
    id: ReservationId,
}

impl Release {
    pub(super) fn acknowledge(&self) -> Result<bool, AdmissionError> {
        self.state.lock().unwrap().acknowledge(self.epoch, self.id)
    }
}

impl Book {
    pub fn new(total: u64, execution_reserve: u64, slots: usize) -> Self {
        let limits = Limits::new(total, execution_reserve).unwrap();
        let epoch = 1;
        let slots = NonZeroUsize::new(slots).unwrap();
        let ledger = AdmissionLedger::new(epoch, limits, slots);
        Self {
            state: Arc::new(Mutex::new(State {
                ledger,
                epoch,
                limits,
                slots,
                delay: false,
                hold: false,
                grants: BTreeMap::new(),
            })),
            logical: None,
        }
    }

    pub(super) fn pair(total: u64, slots: usize) -> (Self, Self) {
        let logical = Self::new(total, 0, slots);
        let mut physical = Self::new(total, 0, slots);
        physical.logical = Some(Arc::clone(&logical.state));
        (logical, physical)
    }

    pub fn reserve(&self, bytes: u64) -> Option<Receipt> {
        self.grant(Class::Retention, bytes)
    }

    // One synthetic unit per simultaneous copy, independent of retained bytes.
    pub fn copy_slot(&self) -> Option<Receipt> {
        self.execution(1)
    }

    pub fn execution(&self, bytes: u64) -> Option<Receipt> {
        self.grant(Class::Execution, bytes)
    }

    fn grant(&self, class: Class, bytes: u64) -> Option<Receipt> {
        let mut state = self.state.lock().unwrap();
        let epoch = state.epoch;
        let id = state
            .ledger
            .reserve(epoch, Holder::Owner, class, NonZeroU64::new(bytes)?)
            .ok()?;
        let grant = Grant {
            bytes,
            settlement: Settlement::Live,
        };
        assert!(state.grants.insert(id, grant).is_none());
        Some(Receipt {
            state: Arc::clone(&self.state),
            id,
        })
    }

    pub fn resize(&self, total: u64, execution_reserve: u64) {
        let limits = Limits::new(total, execution_reserve).unwrap();
        let mut state = self.state.lock().unwrap();
        let epoch = state.epoch;
        state.ledger.set_limits(epoch, limits).unwrap();
        state.limits = limits;
    }

    // Hold automatic acknowledgements and bulk retries. Tests can still
    // deliver individual messages out of order or replay a lost reply.
    pub(super) fn delay_releases(&self, delay: bool) {
        let mut state = self.state.lock().unwrap();
        state.delay = delay;
        if let Some(logical) = &self.logical {
            logical.lock().unwrap().hold = delay;
        }
    }

    pub(super) fn pending_releases(&self) -> Vec<Release> {
        let state = self.state.lock().unwrap();
        state
            .pending_ids()
            .map(|id| Release {
                state: Arc::clone(&self.state),
                epoch: state.epoch,
                id,
            })
            .collect()
    }

    pub(super) fn retry_releases(&self) -> usize {
        let mut state = self.state.lock().unwrap();
        if state.delay {
            return 0;
        }
        let epoch = state.epoch;
        let pending: Vec<_> = state.pending_ids().collect();
        for &id in &pending {
            assert!(state.acknowledge(epoch, id).unwrap());
        }
        // A batch can contain zero physical releases in one arm. Only
        // this explicit barrier can return held quota in either arm.
        if let Some(logical) = &self.logical {
            let mut logical = logical.lock().unwrap();
            let epoch = logical.epoch;
            let mut ready = Vec::new();
            for (&id, grant) in &mut logical.grants {
                if let Settlement::Held { delayed } = grant.settlement {
                    grant.settlement = Settlement::Pending;
                    if !delayed {
                        ready.push(id);
                    }
                }
            }
            for id in ready {
                assert!(logical.acknowledge(epoch, id).unwrap());
            }
        }
        pending.len()
    }

    // A fresh ledger restarts its IDs. This is a drained replacement,
    // distinct from recovery of a book with outstanding reservations.
    pub(super) fn replace_epoch(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.ledger.records() != 0
            || self.logical.as_ref().is_some_and(|partner| {
                partner
                    .lock()
                    .unwrap()
                    .grants
                    .values()
                    .any(|g| matches!(g.settlement, Settlement::Held { .. }))
            })
        {
            return false;
        }
        let Some(epoch) = state.epoch.checked_add(1) else {
            return false;
        };
        state.ledger = AdmissionLedger::new(epoch, state.limits, state.slots);
        state.epoch = epoch;
        true
    }

    pub(super) fn snapshot(&self) -> Vec<(ReservationId, u64)> {
        let state = self.state.lock().unwrap();
        assert_eq!(state.grants.len(), state.ledger.records());
        assert_eq!(
            state.grants.values().map(|g| g.bytes).sum::<u64>(),
            state.ledger.usage().total()
        );
        state.grants.iter().map(|(&id, g)| (id, g.bytes)).collect()
    }

    pub(super) fn pending(&self) -> Vec<u64> {
        let state = self.state.lock().unwrap();
        let mut bytes: Vec<_> = state
            .grants
            .values()
            .filter(|g| g.settlement != Settlement::Live)
            .map(|g| g.bytes)
            .collect();
        bytes.sort_unstable();
        bytes
    }

    pub fn receipts(&self) -> Vec<u64> {
        let mut bytes: Vec<_> = self
            .snapshot()
            .into_iter()
            .map(|(_, bytes)| bytes)
            .collect();
        bytes.sort_unstable();
        bytes
    }
}

#[test]
fn slot_reuse_ignores_the_old_receipt_and_leaves_execution_room() {
    let book = Book::new(8192, 256, 4);
    assert!(book.reserve(0).is_none());
    let file = book.reserve(1024).unwrap();
    let extent = book.reserve(1024).unwrap();
    let body = book.reserve(1).unwrap();
    assert_eq!(book.receipts(), [1, 1024, 1024]);
    assert!(book.reserve(1).is_none());
    let copy = book.execution(256).unwrap();

    book.delay_releases(true);
    drop(body);
    let old = book.pending_releases().pop().unwrap();
    book.delay_releases(false);
    assert_eq!(book.retry_releases(), 1);
    let replacement = book.reserve(1).unwrap();
    assert_ne!(old.id, replacement.id);
    assert_eq!(old.acknowledge(), Ok(false));
    assert_eq!(book.receipts(), [1, 256, 1024, 1024]);
    drop((file, extent, replacement, copy));
    assert_eq!(book.receipts(), Vec::<u64>::new());
}

#[test]
fn reserve_change_blocks_both_classes_until_debt_clears() {
    // Replay the 21e headroom examples with ledger grants only.
    const GIB: u64 = 1 << 30;
    let book = Book::new(8 * GIB, 2 * GIB, 8);
    let pinned = book.reserve(4 * GIB).unwrap();
    let other = book.reserve(GIB).unwrap();
    let read = book.grant(Class::Execution, GIB).unwrap();
    let extra = book.grant(Class::Execution, 3 * GIB / 2).unwrap();
    for class in [Class::Retention, Class::Execution] {
        assert!(book.grant(class, GIB / 2 + 1).is_none());
        drop(book.grant(class, GIB / 2).unwrap());
    }
    drop(extra);
    book.resize(8 * GIB, 4 * GIB);
    assert_eq!(book.receipts(), [GIB, GIB, 4 * GIB]);
    assert_eq!(book.state.lock().unwrap().ledger.debt().retention, GIB);
    assert!(book.reserve(1).is_none());
    assert!(book.grant(Class::Execution, 1).is_none());
    drop(other);
    assert!(book.reserve(1).is_none());
    let copy = book.grant(Class::Execution, 3 * GIB).unwrap();
    book.resize(0, 0);
    assert_eq!(book.receipts(), [GIB, 3 * GIB, 4 * GIB]);
    drop((read, pinned, copy));
    assert_eq!(book.receipts(), Vec::<u64>::new());
    assert!(book.reserve(1).is_none());
}

#[test]
fn delayed_releases_hold_bytes_and_slots_until_retry() {
    let book = Book::new(8, 2, 2);
    let body = book.reserve(6).unwrap();
    let copy = book.execution(2).unwrap();
    let grants = vec![(body.id, 6), (copy.id, 2)];
    assert_eq!(book.snapshot(), grants);
    book.delay_releases(true);
    drop((body, copy));
    assert_eq!(book.pending(), [2, 6]);
    assert_eq!(book.snapshot(), grants);
    assert_eq!(book.receipts(), [2, 6]);
    assert_eq!(book.retry_releases(), 0);
    book.resize(16, 2);
    assert!(book.reserve(1).is_none());
    assert!(book.copy_slot().is_none());
    book.delay_releases(false);
    assert_eq!(book.retry_releases(), 2);
    assert_eq!(book.retry_releases(), 0);
    assert_eq!(book.receipts(), Vec::<u64>::new());
}

#[test]
fn replay_after_lost_reply_cannot_settle_a_reused_id() {
    let book = Book::new(8, 0, 3);
    let body = book.reserve(6).unwrap();
    assert!(!book.replace_epoch());
    book.delay_releases(true);
    drop(body);
    assert!(!book.replace_epoch());
    let old = book.pending_releases().pop().unwrap();

    // Apply the release but lose its reply. Retry after reusing the slot.
    assert_eq!(old.acknowledge(), Ok(true));
    let copy = book.execution(8).unwrap();
    assert_eq!(old.acknowledge(), Ok(false));
    assert_eq!(book.receipts(), [8]);
    assert_eq!(book.pending(), Vec::<u64>::new());
    book.delay_releases(false);
    drop(copy);

    book.resize(5, 1);
    assert!(book.replace_epoch());
    assert!(book.reserve(5).is_none());
    let replacement = book.reserve(4).unwrap();
    assert_eq!(replacement.id, old.id);
    assert_eq!(old.acknowledge(), Err(AdmissionError::StaleEpoch));
    assert_eq!(book.receipts(), [4]);
    drop(replacement);
    assert_eq!(book.receipts(), Vec::<u64>::new());
}

#[test]
fn selective_retry_preserves_debt_and_identical_peer_grants() {
    let book = Book::new(8, 2, 4);
    let peer = Book::new(8, 2, 4);
    let body = book.reserve(6).unwrap();
    let other = peer.reserve(6).unwrap();
    assert_eq!(body.id, other.id);
    book.delay_releases(true);
    drop((body, book.execution(2).unwrap()));
    book.resize(8, 3);
    let mut releases = book.pending_releases();
    let copy = releases.pop().unwrap();
    assert_eq!(copy.acknowledge(), Ok(true));
    assert_eq!(book.pending(), [6]);
    // Available bytes and a free slot cannot cover retention debt.
    assert!(book.copy_slot().is_none());
    assert_eq!(releases.pop().unwrap().acknowledge(), Ok(true));
    assert_eq!(book.receipts(), Vec::<u64>::new());
    assert_eq!(peer.receipts(), [6]);
    book.delay_releases(false);
    drop(book.copy_slot().unwrap());
    drop(other);
    assert_eq!(peer.receipts(), Vec::<u64>::new());
}

#[test]
fn individual_replies_cannot_bypass_a_delayed_batch_or_lose_a_second_delay() {
    for delayed in [false, true] {
        let (logical, physical) = Book::pair(8, 3);
        let scoped = logical.reserve(8).unwrap();
        let backing = physical.reserve(8).unwrap();
        physical.delay_releases(true);
        logical.delay_releases(delayed);
        drop((scoped, backing));
        let reply = physical.pending_releases().pop().unwrap();
        assert_eq!(reply.acknowledge(), Ok(true));
        assert_eq!(reply.acknowledge(), Ok(false));
        assert!(!physical.replace_epoch());
        assert_eq!(logical.retry_releases(), 0);
        assert_eq!(logical.pending_releases().len(), 0);
        assert!(logical.execution(1).is_none());
        physical.delay_releases(false);
        assert_eq!(physical.retry_releases(), 0);
        assert!(physical.replace_epoch());
        assert_eq!(logical.pending().len(), usize::from(delayed));
        logical.delay_releases(false);
        assert_eq!(logical.retry_releases(), usize::from(delayed));
        assert!(logical.reserve(8).is_some());
    }
}
