//! Isolate node requests from payload and receipt lifetimes. Use the
//! same funded keys and operation counts for both retirement schedules.
use super::{BTreeMap, Binding, Extent, Owner, RangeIndex, OVERHEAD};
use crate::ffi::allocation_probe::{checkpoint, measure, Sample};

const WIDTH: usize = 128;

#[derive(Clone, Copy)]
enum Step {
    Add(usize),
    Remove(usize),
}

// Hold removed extents until after the final sample. Neither receipt
// settlement nor staging vector growth should appear as a tree request.
fn replay(alternate: bool) -> (usize, usize) {
    let owner = Owner::new(262_144, 512);
    let binding = Binding {
        len: WIDTH as u64,
        ..Binding::approved()
    };
    assert!(binding.candidate(binding.len - 1, 1).is_some());
    assert!(binding.candidate(binding.len, 1).is_none());
    let mut parked: Vec<_> = (0..WIDTH)
        .map(|i| {
            let key = i as u64;
            let mut plan = owner
                .stage(1, &binding, key, &[u8::try_from(i).unwrap()])
                .unwrap();
            Some(plan.extents.remove(&key).unwrap())
        })
        .collect();
    let half = (0..WIDTH / 2).map(|i| if alternate { 2 * i } else { i });
    let steps: Vec<_> = (0..WIDTH)
        .map(Step::Add)
        .chain(half.clone().map(Step::Remove))
        .chain(half.map(Step::Add))
        .chain((0..WIDTH).map(Step::Remove))
        .collect();
    let mut samples = vec![Sample::default(); steps.len()];

    let ((), end) = measure(|| {
        let mut tree = BTreeMap::<u64, Extent>::new();
        for (&step, sample) in steps.iter().zip(&mut samples) {
            match step {
                Step::Add(i) => {
                    tree.add_gap(i as u64, parked[i].take().unwrap()).unwrap();
                }
                Step::Remove(i) => {
                    parked[i] = Some(tree.retire_at(i as u64).unwrap());
                }
            }
            *sample = checkpoint();
        }
        std::hint::black_box(&tree);
        drop(tree);
    });
    assert_eq!(end.live, 0);
    for (i, extent) in parked.iter().enumerate() {
        assert_eq!(
            &*extent.as_ref().unwrap().payload.body.bytes,
            &[u8::try_from(i).unwrap()]
        );
    }
    for book in [&owner.logical, &owner.physical] {
        assert_eq!(book.stats().1.retention, WIDTH as u64 * (OVERHEAD + 1));
    }
    drop(parked);
    for book in [&owner.logical, &owner.physical] {
        assert_eq!(book.stats().1.retention, 0);
    }

    let mut before = Sample::default();
    // Peak is cumulative, so use differences of live layouts for net
    // growth. A prior high-water mark can hide an intervening request.
    let mut largest = (0, 0, 0);
    let mut no_growth = 0;
    for (&step, after) in steps.iter().zip(&samples) {
        if let Step::Add(i) = step {
            let growth = after.live.saturating_sub(before.live);
            if growth > largest.0 {
                largest = (growth, i, after.allocations - before.allocations);
            }
            no_growth += usize::from(after.allocations == before.allocations);
        }
        before = *after;
    }
    let initial = samples[WIDTH - 1];
    let sparse = samples[WIDTH + WIDTH / 2 - 1];
    let rebuilt = samples[WIDTH * 2 - 1];
    let (growth, key, requests) = largest;
    eprintln!(
        "alternate={alternate} initial={initial:?} sparse={sparse:?} rebuilt={rebuilt:?} \
         empty={before:?} released={end:?} max_growth={growth} key={key} \
         requests={requests} no_growth={no_growth}"
    );
    // Observe both spare capacity and a multi-allocation growth step,
    // without relying on a particular branching factor or layout.
    assert!(no_growth > 0);
    assert!(requests > 1);
    assert!(growth > samples[0].live);
    assert!(sparse.live < initial.live);
    assert!(rebuilt.live > sparse.live);
    assert!(before.live > 0 && before.live < sparse.live);
    assert_eq!(before.peak, end.peak);
    (sparse.live, rebuilt.live)
}

#[test]
fn index_retirement_and_reinsertion_change_node_demand() {
    // Same cardinality at both checkpoints, different removal order.
    let contiguous = replay(false);
    let alternating = replay(true);
    assert_ne!(contiguous, alternating);
}
