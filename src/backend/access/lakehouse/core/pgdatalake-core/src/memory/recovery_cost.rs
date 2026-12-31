//! Allocation requests made by real `Host::attach_with`. The table and
//! synthetic receipts already exist when each measurement starts.
use super::{
    backend, limits, plain, sized, table_bytes, Class, Holder, Host, Liveness, NonZeroUsize,
};
use crate::ffi::allocation_probe::{measure, Sample};

fn reattach(slots: usize, filled: bool, liveness: Liveness) -> Sample {
    let mut table = vec![0; table_bytes(slots).unwrap()];
    let count = NonZeroUsize::new(slots).unwrap();
    let mut grants = Vec::new();
    {
        let mut previous =
            Host::attach_with(&mut table, 1, limits(slots as u64, 0), count, plain, |_| {
                Liveness::Alive
            })
            .unwrap();
        if filled {
            // Occupy ordinary records plus the drain. Use a different
            // backend generation for every row, including the last one.
            for i in 1..=slots {
                let holder = Holder::Backend(backend(u32::try_from(i).unwrap(), 100));
                let id = if i == slots {
                    previous.reserve_drain(holder, sized(1))
                } else {
                    previous.reserve(holder, Class::Execution, sized(1), 1)
                }
                .unwrap();
                grants.push((holder, id));
            }
        }
    }
    let (mut next, sample) = measure(|| {
        Host::attach_with(&mut table, 2, limits(1, 0), count, plain, |_| liveness).unwrap()
    });
    let kept = if liveness == Liveness::Gone {
        0
    } else {
        grants.len()
    };
    assert_eq!(next.records(), kept);
    assert_eq!(next.usage().execution, kept as u64);
    assert_eq!(next.debt().total, kept.saturating_sub(1) as u64);
    assert_eq!(next.drain_free(), kept == 0);
    // The table itself is excluded. The temporary normalized record vector
    // alone must fit at peak, even when nothing survives reconciliation.
    let rows = slots * size_of::<super::super::Record>();
    assert!(sample.peak >= rows);
    assert!(sample.peak > sample.live);
    assert!(sample.live >= kept * size_of::<super::super::Record>());
    assert!(sample.allocations > 0);
    for (holder, id) in grants {
        assert_eq!(next.release(holder, id).unwrap(), kept != 0);
    }
    assert_eq!(next.records(), 0);
    assert_eq!(next.debt().total, 0);
    eprintln!("slots={slots} filled={filled} liveness={liveness:?} table={} retained_records={kept} {sample:?}",table.len());
    sample
}

#[test]
fn recovery_costs_depend_on_slots_and_survive_zero_booked_bytes() {
    for slots in [8, 64, 1024] {
        let empty = reattach(slots, false, Liveness::Unknown);
        let held = reattach(slots, true, Liveness::Unknown);
        let retired = reattach(slots, true, Liveness::Gone);
        assert!(held.live > empty.live);
        assert!(retired.peak > empty.peak);
    }
}

#[path = "recovery_cost/bounded.rs"]
mod bounded;
