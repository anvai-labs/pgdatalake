//! Local replay of one partial refresh. Only the arrival order is simulated.
use super::*;
use crate::managed_visibility::refresh::{Decision, Identity, Inputs};
use anvai_io_plan::refresh::Assessment;

type Pair = (i64, i32);
type Counts = BTreeMap<Pair, usize>;

pub(super) fn check(
    ancestry: &ManagedAncestry<'_>,
    prior: Inputs<'_>,
    identity: &Identity,
    costs: &Assessment,
) {
    let keep = SECOND + 1;
    let add = [SECOND, SECOND + 2, SECOND + 3];
    let base = [(7, 1), (7, 2)];
    let rows = BTreeMap::from([
        (FIRST, [(7, 1), (8, 2)]),
        (keep, [(9, 2), (7, 2)]),
        (add[0], [(7, 2), (7, 2)]),
        (add[1], [(7, 1), (9, 2)]),
        (add[2], [(8, 1), (7, 2)]),
    ]);
    let ids = [add[2], keep, add[0], add[1]];
    let visible = ids.map(retained);
    let overlay = ids.map(|segment_id| SealedPendingMember {
        segment_id,
        row_count: 2,
        payload_digest: [7; 32],
    });
    let current = Inputs {
        visible: &visible,
        overlay: &overlay,
        ..prior
    };
    // Recount raw rows independently of the delta and worker summaries.
    let mut oracle = Counts::new();
    for key in base.iter().chain(ids.iter().flat_map(|id| &rows[id])) {
        *oracle.entry(*key).or_default() += 1;
    }

    let saved: BTreeMap<_, _> = prior
        .visible
        .iter()
        .map(|s| (s.segment_id, frequencies(&rows[&s.segment_id])))
        .collect();
    for width in 1..=3 {
        let (_, decision) = ancestry
            .shadow_refresh(current, Some(identity), *costs)
            .unwrap();
        let Decision::Partial { remove, load } = decision else {
            panic!("expected partial refresh");
        };
        assert_eq!(remove, [FIRST]);
        assert_eq!(load, add);
        let completed = summarize(&load, &rows, width);
        assert!(completed.keys().copied().eq(add));
        let mut retained = saved.clone();
        for id in remove {
            retained.remove(&id).unwrap();
        }
        assert!(retained.keys().copied().eq([keep]));
        let apply = |order: &[i64]| {
            let arrivals = order.iter().map(|id| (*id, &completed[id]));
            reconcile(&base, &retained, &load, arrivals)
        };
        let [a, b, c] = add;
        for order in [
            [a, b, c],
            [a, c, b],
            [b, a, c],
            [b, c, a],
            [c, a, b],
            [c, b, a],
        ] {
            assert_eq!(apply(&order).as_ref(), Some(&oracle), "{width} {order:?}");
        }
        assert!(apply(&[a, b]).is_none());
        assert!(apply(&[a, b, b]).is_none());
        assert!(apply(&[a, b, c, c]).is_none());
        assert!(reconcile(
            &base,
            &retained,
            &load,
            completed
                .iter()
                .map(|(&id, counts)| (id, counts))
                .chain([(FIRST, &frequencies(&rows[&FIRST]))])
        )
        .is_none());
    }
}

fn frequencies(rows: &[Pair]) -> Counts {
    let mut counts = Counts::new();
    for &key in rows {
        *counts.entry(key).or_default() += 1;
    }
    counts
}

// Assign each load position to one worker. Replay the returned messages
// explicitly so that every order is exercised without relying on timing.
fn summarize(load: &[i64], rows: &BTreeMap<i64, [Pair; 2]>, width: usize) -> BTreeMap<i64, Counts> {
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..width)
            .map(|index| {
                scope.spawn(move || {
                    load.iter()
                        .skip(index)
                        .step_by(width)
                        .map(|id| (*id, frequencies(&rows[id])))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut completed = BTreeMap::new();
        for worker in workers {
            for (id, counts) in worker.join().unwrap() {
                assert!(completed.insert(id, counts).is_none());
            }
        }
        completed
    })
}

fn reconcile<'a>(
    base: &[Pair],
    retained: &BTreeMap<i64, Counts>,
    load: &[i64],
    arrivals: impl Iterator<Item = (i64, &'a Counts)>,
) -> Option<Counts> {
    let mut pending: BTreeSet<_> = load.iter().copied().collect();
    let mut counts = frequencies(base);
    let mut merge = |piece: &Counts| {
        for (&key, &n) in piece {
            *counts.entry(key).or_default() += n;
        }
    };
    for piece in retained.values() {
        merge(piece);
    }
    for (id, piece) in arrivals {
        if !pending.remove(&id) {
            return None;
        }
        merge(piece);
    }
    pending.is_empty().then_some(counts)
}
