//! Repeat the inner-tree churn schedules with one funded, fixed backing.
//! Keep the reference tree, payloads and accounting outside the probe.
use super::super::Book;
use super::{BTreeMap, Binding, Error, Extent, Flat, Owner, RangeIndex};
use crate::ffi::allocation_probe::measure;

const WIDTH: u8 = 128;

fn stage(owner: &Owner) -> Vec<Option<Extent>> {
    // The final key is valid in the file but exceeds the index capacity.
    let binding = Binding {
        len: u64::from(WIDTH) + 1,
        ..Binding::approved()
    };
    (0..=WIDTH)
        .map(|i| {
            let key = u64::from(i);
            let mut plan = owner.stage(1, &binding, key, &[i]).unwrap();
            Some(plan.extents.remove(&key).unwrap())
        })
        .collect()
}

fn apply(index: &mut impl RangeIndex, parked: &mut [Option<Extent>], keys: &[u8], add: bool) {
    for &key in keys {
        let slot = &mut parked[usize::from(key)];
        let offset = u64::from(key);
        if add {
            index.add_gap(offset, slot.take().unwrap()).unwrap();
        } else {
            assert!(slot.is_none());
            *slot = Some(index.retire_at(offset).unwrap());
        }
    }
}

fn body((key, extent): (u64, &Extent)) -> (u64, &[u8]) {
    (key, &extent.payload.body.bytes)
}

fn compare(flat: &Flat, tree: &BTreeMap<u64, Extent>) {
    for start in 0..=u64::from(WIDTH) {
        assert_eq!(flat.floor(start).map(body), tree.floor(start).map(body));
        for end in start + 1..=u64::from(WIDTH) + 1 {
            assert!(flat
                .overlaps(start, end)
                .map(body)
                .eq(tree.overlaps(start, end).map(body)));
        }
    }
}

fn replay(alternate: bool) {
    let slots = usize::from(WIDTH);
    let bytes = Flat::bytes(slots).unwrap();
    let charge = u64::try_from(bytes).unwrap();
    let book = Book::new(charge, 0, 4);
    let capacity = book.reserve(charge).unwrap();
    let (mut flat, initial) = measure(|| Flat::new(slots, bytes).unwrap());
    assert_eq!(initial.live, bytes);
    assert_eq!(initial.peak, bytes);
    assert_eq!(initial.allocations, 1);
    let owner = Owner::new(524_288, 1024);
    let mut entries = stage(&owner);
    let mut reference = stage(&owner);
    let mut tree = BTreeMap::new();
    let all: Vec<_> = (0..WIDTH).collect();
    let half: Vec<_> = (0..WIDTH / 2)
        .map(|i| if alternate { 2 * i } else { i })
        .collect();
    for (keys, add) in [(&all, true), (&half, false), (&half, true), (&all, false)] {
        apply(&mut tree, &mut reference, keys, add);
        let ((), sample) = measure(|| {
            apply(&mut flat, &mut entries, keys, add);
            if add {
                let extra = &mut entries[slots];
                assert_eq!(
                    flat.add_with(u64::from(WIDTH), || extra.take().unwrap()),
                    Err(Error::Full)
                );
                assert!(extra.is_some());
            }
            compare(&flat, &tree);
        });
        assert_eq!(sample.allocations, 0);
        assert_eq!(sample.peak, 0);
        assert_eq!(flat.0.capacity(), slots);
        assert_eq!(book.receipts(), [charge]);
    }
    eprintln!("alternate={alternate} fixed_slots={slots} {initial:?}");
    drop((entries, reference));
    assert_eq!(owner.physical.snapshot(), Vec::new());
    assert_eq!(owner.logical.snapshot(), Vec::new());
    drop(flat);
    drop(capacity);
    assert_eq!(book.snapshot(), Vec::new());
}

#[test]
fn fixed_churn_needs_no_additional_layout_for_any_mutation() {
    replay(false);
    replay(true);
}
