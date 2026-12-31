//! Ordered operations on already verified, disjoint gaps. Authorization,
//! gap selection and receipt lifetime stay with the owner.
use super::{BTreeMap, Binding, Error, Extent, Owner};
use std::ops::Range;

#[cfg(all(feature = "host-integration", target_os = "linux"))]
mod churn;
mod funded;
#[cfg(all(feature = "host-integration", target_os = "linux"))]
pub(super) use funded::FundedFlat;

pub(super) trait RangeIndex {
    fn floor(&self, offset: u64) -> Option<(u64, &Extent)>;
    fn starting_in(&self, span: Range<u64>) -> impl Iterator<Item = (u64, &Extent)>;
    fn add_gap(&mut self, start: u64, extent: Extent) -> Result<(), Error>;
    fn retire_at(&mut self, start: u64) -> Option<Extent>;

    // A predecessor may cross the left edge of a nonempty request.
    fn overlaps(&self, start: u64, end: u64) -> impl Iterator<Item = (u64, &Extent)> {
        let first = self.floor(start).map_or(start, |(k, _)| k);
        self.starting_in(first..end)
            .filter(move |(base, e)| *base + e.len() as u64 > start)
    }
}

impl RangeIndex for BTreeMap<u64, Extent> {
    fn floor(&self, offset: u64) -> Option<(u64, &Extent)> {
        self.range(..=offset).next_back().map(|(&k, e)| (k, e))
    }
    fn starting_in(&self, span: Range<u64>) -> impl Iterator<Item = (u64, &Extent)> {
        self.range(span).map(|(&k, e)| (k, e))
    }
    fn add_gap(&mut self, start: u64, extent: Extent) -> Result<(), Error> {
        let std::collections::btree_map::Entry::Vacant(entry) = self.entry(start) else {
            return Err(Error::Covered);
        };
        entry.insert(extent);
        Ok(())
    }
    fn retire_at(&mut self, start: u64) -> Option<Extent> {
        self.remove(&start)
    }
}

// Tiny-file control. Fixed backing, linear shifts and no growth on insert.
struct Flat(Vec<(u64, Extent)>);

impl Flat {
    fn bytes(slots: usize) -> Option<usize> {
        slots.checked_mul(size_of::<(u64, Extent)>())
    }

    // Only take ownership of the value after checking the slot. A
    // caller with an already funded value can keep it on refusal.
    fn add_with(&mut self, start: u64, take: impl FnOnce() -> Extent) -> Result<(), Error> {
        let Err(i) = self.0.binary_search_by_key(&start, |(k, _)| *k) else {
            return Err(Error::Covered);
        };
        if self.0.len() == self.0.capacity() {
            return Err(Error::Full);
        }
        self.0.insert(i, (start, take()));
        Ok(())
    }

    fn new(slots: usize, budget: usize) -> Option<Self> {
        if Self::bytes(slots)? > budget {
            return None;
        }
        let mut entries = Vec::new();
        entries.try_reserve_exact(slots).ok()?;
        (entries.capacity() == slots).then_some(Self(entries))
    }
}

impl RangeIndex for Flat {
    fn floor(&self, offset: u64) -> Option<(u64, &Extent)> {
        let i = self.0.partition_point(|(k, _)| *k <= offset);
        let (k, e) = self.0.get(i.checked_sub(1)?)?;
        Some((*k, e))
    }
    fn starting_in(&self, span: Range<u64>) -> impl Iterator<Item = (u64, &Extent)> {
        let i = self.0.partition_point(|(k, _)| *k < span.start);
        self.0[i..]
            .iter()
            .take_while(move |(k, _)| *k < span.end)
            .map(|(k, e)| (*k, e))
    }
    fn add_gap(&mut self, start: u64, extent: Extent) -> Result<(), Error> {
        self.add_with(start, || extent)
    }
    fn retire_at(&mut self, start: u64) -> Option<Extent> {
        let i = self.0.binary_search_by_key(&start, |(k, _)| *k).ok()?;
        Some(self.0.remove(i).1)
    }
}

// Extract an extent with its own metadata and byte receipts. The
// unattached plan drops the file header, outside the index comparison.
fn funded(owner: &Owner, start: u64, bytes: &[u8]) -> Extent {
    let mut plan = owner.stage(1, &Binding::approved(), start, bytes).unwrap();
    plan.extents.remove(&start).unwrap()
}

fn check(index: &impl RangeIndex, oracle: &[Option<u8>; 16]) {
    for start in 0..16_u64 {
        for end in start + 1..=16 {
            let mut seen = [None; 16];
            let mut last_end = 0;
            for (base, e) in index.overlaps(start, end) {
                assert!(base >= last_end && base < end);
                last_end = base + e.len() as u64;
                assert!(last_end > start);
                for (i, &byte) in e.payload.body.bytes.iter().enumerate() {
                    let at = usize::try_from(base).unwrap() + i;
                    assert!(seen[at].replace(byte).is_none());
                }
            }
            let span = usize::try_from(start).unwrap()..usize::try_from(end).unwrap();
            assert_eq!(seen[span.clone()], oracle[span]);
        }
    }
}

fn exercise(mut index: impl RangeIndex) {
    let owner = Owner::hosted(65536, 64, 0).unwrap();
    let mut oracle = [None; 16];
    for (k, bytes) in [(12, b"mnop"), (0, b"abcd"), (8, b"ijkl")] {
        index.add_gap(k, funded(&owner, k, bytes)).unwrap();
        assert_eq!(index.floor(k).unwrap().0, k);
        let i = usize::try_from(k).unwrap();
        oracle[i..i + 4].copy_from_slice(&bytes.map(Some));
        check(&index, &oracle);
    }
    assert_eq!(
        index.add_gap(8, funded(&owner, 8, b"xxxx")),
        Err(Error::Covered)
    );
    assert!(index.retire_at(9).is_none());
    let held = index.retire_at(8).unwrap();
    oracle[8..12].fill(None);
    check(&index, &oracle);
    index.add_gap(4, funded(&owner, 4, b"efgh")).unwrap();
    oracle[4..8].copy_from_slice(&(*b"efgh").map(Some));
    check(&index, &oracle);
    assert_eq!(&*held.payload.body.bytes, b"ijkl");
    drop((held, index));
    assert_eq!(owner.logical.snapshot(), Vec::new());
    assert_eq!(owner.physical.snapshot(), Vec::new());
}

#[test]
fn ordered_indexes_agree_with_every_subrange_through_retirement() {
    exercise(BTreeMap::new());
    exercise(Flat::new(3, 3 * size_of::<(u64, Extent)>()).unwrap());
}

#[test]
fn fixed_index_refuses_before_growth_and_returns_the_incoming_credit() {
    let bytes = size_of::<(u64, Extent)>();
    assert!(Flat::new(1, bytes - 1).is_none());
    assert!(Flat::new(usize::MAX, usize::MAX).is_none());
    let mut index = Flat::new(1, bytes).unwrap();
    let owner = Owner::hosted(16384, 16, 0).unwrap();
    index.add_gap(1, funded(&owner, 1, b"x")).unwrap();
    let before = (owner.logical.snapshot(), owner.physical.snapshot());
    assert_eq!(index.add_gap(2, funded(&owner, 2, b"y")), Err(Error::Full));
    assert_eq!(
        (owner.logical.snapshot(), owner.physical.snapshot()),
        before
    );
    assert_eq!(index.0.capacity(), 1);
    assert_eq!(index.floor(2).unwrap().0, 1);
}
