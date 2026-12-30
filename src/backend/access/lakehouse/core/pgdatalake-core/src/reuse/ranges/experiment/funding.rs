//! Test-only owner receipts for one logical or physical budget.

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};

use crate::memory::admission::{AdmissionLedger, Class, Holder, Limits, ReservationId};

const EPOCH: u64 = 1;

struct State {
    ledger: AdmissionLedger,
    // The ledger exposes aggregate usage only. Keep the individual
    // grants for comparison with the independent event trace.
    live: BTreeMap<ReservationId, u64>,
}

pub struct Book(Arc<Mutex<State>>);

pub struct Receipt {
    state: Arc<Mutex<State>>,
    id: ReservationId,
}

impl Drop for Receipt {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        assert!(state
            .ledger
            .acknowledge_release(EPOCH, Holder::Owner, self.id)
            .unwrap());
        assert!(state.live.remove(&self.id).is_some());
    }
}

impl Book {
    pub fn new(total: u64, execution_reserve: u64, slots: usize) -> Self {
        let limits = Limits::new(total, execution_reserve).unwrap();
        let ledger = AdmissionLedger::new(EPOCH, limits, NonZeroUsize::new(slots).unwrap());
        Self(Arc::new(Mutex::new(State {
            ledger,
            live: BTreeMap::new(),
        })))
    }

    pub fn reserve(&self, bytes: u64) -> Option<Receipt> {
        self.grant(Class::Retention, bytes)
    }

    // One synthetic unit per simultaneous copy, independent of retained bytes.
    pub fn copy_slot(&self) -> Option<Receipt> {
        self.grant(Class::Execution, 1)
    }

    fn grant(&self, class: Class, bytes: u64) -> Option<Receipt> {
        let mut state = self.0.lock().unwrap();
        let id = state
            .ledger
            .reserve(EPOCH, Holder::Owner, class, NonZeroU64::new(bytes)?)
            .ok()?;
        assert!(state.live.insert(id, bytes).is_none());
        Some(Receipt {
            state: Arc::clone(&self.0),
            id,
        })
    }

    pub fn resize(&self, total: u64, execution_reserve: u64) {
        let limits = Limits::new(total, execution_reserve).unwrap();
        let mut state = self.0.lock().unwrap();
        state.ledger.set_limits(EPOCH, limits).unwrap();
    }

    pub fn receipts(&self) -> Vec<u64> {
        let state = self.0.lock().unwrap();
        let mut bytes: Vec<_> = state.live.values().copied().collect();
        assert_eq!(bytes.len(), state.ledger.records());
        assert_eq!(bytes.iter().sum::<u64>(), state.ledger.usage().total());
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
    let copy = book.grant(Class::Execution, 256).unwrap();

    let old = body.id;
    drop(body);
    let replacement = book.reserve(1).unwrap();
    assert_ne!(old, replacement.id);
    let replay = book
        .0
        .lock()
        .unwrap()
        .ledger
        .acknowledge_release(EPOCH, Holder::Owner, old);
    assert_eq!(replay, Ok(false));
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
    assert_eq!(book.0.lock().unwrap().ledger.debt().retention, GIB);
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
