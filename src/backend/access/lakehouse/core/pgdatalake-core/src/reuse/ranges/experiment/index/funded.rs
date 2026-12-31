//! Account separately for the vector backing and the values it contains.
use super::super::{Book, Receipt};
use super::{check, funded, Flat, Owner, RangeIndex};

pub(in super::super) struct FundedFlat<'a> {
    // Drop the backing before returning capacity credit.
    index: Flat,
    _capacity: Option<Receipt>,
    book: &'a Book,
}

impl<'a> FundedFlat<'a> {
    pub(in super::super) fn bytes(slots: usize) -> Option<u64> {
        u64::try_from(Flat::bytes(slots)?).ok()
    }

    pub(in super::super) fn new(book: &'a Book, slots: usize) -> Option<Self> {
        let mut funded = Self {
            index: Flat(Vec::new()),
            _capacity: None,
            book,
        };
        funded.resize(slots)?;
        Some(funded)
    }

    pub(in super::super) fn resize(&mut self, slots: usize) -> Option<()> {
        self.resize_with(slots, || true)
    }

    fn resize_with(&mut self, slots: usize, proceed: impl FnOnce() -> bool) -> Option<()> {
        if slots < self.index.0.len() {
            return None;
        }
        if slots == self.index.0.capacity() {
            return Some(());
        }
        let bytes = Self::bytes(slots)?;
        // Even shrinking needs room for both buffers. Never spend the
        // old receipt or move entries until the entire replacement fits.
        let credit = if bytes == 0 {
            None
        } else {
            Some(self.book.reserve(bytes)?)
        };
        if !proceed() {
            return None;
        }
        let mut next = Flat::new(slots, usize::try_from(bytes).ok()?)?;
        next.0.append(&mut self.index.0);
        *self = Self {
            index: next,
            _capacity: credit,
            book: self.book,
        };
        Some(())
    }
}

#[test]
fn capacity_is_funded_even_when_empty() {
    let bytes = FundedFlat::bytes(3).unwrap();
    let book = Book::new(bytes - 1, 0, 4);
    assert!(FundedFlat::new(&book, 3).is_none());
    assert!(FundedFlat::new(&book, usize::MAX).is_none());
    assert_eq!(book.snapshot(), Vec::new());
    book.resize(bytes, 0);
    let mut vector = FundedFlat::new(&book, 3).unwrap();
    let grant = book.snapshot();
    assert_eq!(book.receipts(), [bytes]);
    vector.resize(3).unwrap();
    assert_eq!(book.snapshot(), grant);
    vector.resize(0).unwrap();
    assert_eq!(book.snapshot(), Vec::new());
}

#[test]
fn replacement_cannot_borrow_the_last_execution_slot() {
    let bytes = FundedFlat::bytes(3).unwrap();
    let book = Book::new(bytes, 0, 2);
    let mut vector = FundedFlat::new(&book, 2).unwrap();
    let grant = book.snapshot();
    assert!(vector.resize(1).is_none());
    assert_eq!(book.snapshot(), grant);
    let peer = book.execution(FundedFlat::bytes(1).unwrap()).unwrap();
    assert_eq!(book.stats().1.total(), bytes);
    book.resize(0, 0);
    vector.resize(0).unwrap();
    assert_eq!(book.stats().2.total, FundedFlat::bytes(1).unwrap());
    drop(peer);
    assert_eq!(book.snapshot(), Vec::new());
}

#[test]
fn replacement_funds_both_buffers_before_touching_live_entries() {
    let old = FundedFlat::bytes(2).unwrap();
    let new = FundedFlat::bytes(4).unwrap();
    let book = Book::new(old + new - 1, 0, 4);
    let mut vector = FundedFlat::new(&book, 2).unwrap();
    let owner = Owner::hosted(16384, 16, 0).unwrap();
    let mut oracle = [None; 16];
    for (start, byte) in [(9, b'j'), (2, b'c')] {
        vector
            .index
            .add_gap(start, funded(&owner, start, &[byte]))
            .unwrap();
        oracle[usize::try_from(start).unwrap()] = Some(byte);
    }
    let grant = book.snapshot();
    let values = owner.physical.snapshot();
    assert!(vector.resize(1).is_none());
    assert!(vector
        .resize_with(4, || panic!("allocated before admission"))
        .is_none());
    assert_eq!(book.snapshot(), grant);
    check(&vector.index, &oracle);

    book.resize(old + new, 0);
    assert!(vector
        .resize_with(4, || {
            assert_eq!(book.receipts(), [old, new]);
            false
        })
        .is_none());
    assert_eq!(book.snapshot(), grant);
    assert_eq!(vector.index.0.capacity(), 2);
    check(&vector.index, &oracle);

    book.delay_releases(true);
    vector.resize(4).unwrap();
    assert_eq!(vector.index.0.capacity(), 4);
    assert_eq!(book.receipts(), [old, new]);
    assert_eq!(book.pending(), [old]);
    assert!(vector.resize(2).is_none());
    assert_eq!(owner.physical.snapshot(), values);
    check(&vector.index, &oracle);
    book.delay_releases(false);
    assert_eq!(book.retry_releases(), 1);
    vector.resize(2).unwrap();
    assert_eq!(book.receipts(), [old]);
    check(&vector.index, &oracle);
    for start in [2, 9] {
        drop(vector.index.retire_at(start).unwrap());
        oracle[usize::try_from(start).unwrap()] = None;
        check(&vector.index, &oracle);
    }
    assert_eq!(owner.physical.snapshot(), Vec::new());
    assert_eq!(owner.logical.snapshot(), Vec::new());
    assert_eq!(book.receipts(), [old]);
    drop(vector);
    assert_eq!(book.snapshot(), Vec::new());
}
