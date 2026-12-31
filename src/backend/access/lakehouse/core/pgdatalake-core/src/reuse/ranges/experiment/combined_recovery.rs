//! One external budget for a live flat index, a pre-existing host
//! image and the successor's private recovery heap. The recovering
//! ledger cannot authorize its own scratch before it exists.
mod aggregate;
mod contenders;
mod pressure;

use super::{index::FundedFlat, Book, Receipt};
use crate::ffi::allocation_probe::measure;
use crate::memory::admission::{BackendGeneration, Class, Holder, Limits};
use crate::memory::host::{table_bytes, Fenced, Host, Liveness};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::atomic::AtomicU64;

// Synthetic allowances, deliberately split between private capacity
// and temporary recovery space. The observer checks this trace only.
#[derive(Clone, Copy)]
struct Plan {
    slots: usize,
    retained: u64,
    extra: u64,
}

impl Plan {
    fn for_slots(slots: usize) -> Option<Self> {
        if !matches!(slots, 8 | 64 | 1024) {
            return None;
        }
        let count = u64::try_from(slots).ok()?;
        let retained = count.checked_mul(384)?;
        let extra = count.checked_mul(128)?;
        retained.checked_add(extra)?;
        Some(Self {
            slots,
            retained,
            extra,
        })
    }
}

fn attach(
    bytes: &mut [u8],
    slots: usize,
    epoch: u64,
    probe: impl FnMut(BackendGeneration) -> Liveness,
) -> Result<Host<'_>, Fenced> {
    Host::attach_with(
        bytes,
        epoch,
        Limits::new(slots as u64, 0).unwrap(),
        NonZeroUsize::new(slots).unwrap(),
        |word, value| *word = value.to_le_bytes(),
        probe,
    )
}

fn populate(bytes: &mut [u8], slots: usize) {
    let mut host = attach(bytes, slots, 1, |_| Liveness::Alive).unwrap();
    for i in 1..=slots {
        let holder = Holder::Backend(BackendGeneration {
            pid: NonZeroU32::new(u32::try_from(i).unwrap()).unwrap(),
            started_at: 10,
        });
        let size = NonZeroU64::new(1).unwrap();
        if i == slots {
            host.reserve_drain(holder, size).unwrap();
        } else {
            host.reserve(holder, Class::Execution, size, 1).unwrap();
        }
    }
}

// Drop the private indexes before returning their floor.
struct Recovered<'a> {
    host: Host<'a>,
    _floor: Receipt,
}

#[derive(Debug)]
enum Refusal {
    Budget,
    Cancelled,
    Table(Fenced),
}

fn recover<'a>(
    book: &Book,
    bytes: &'a mut [u8],
    probe: Liveness,
    plan: Plan,
) -> Result<Recovered<'a>, Refusal> {
    recover_with(book, bytes, probe, plan, || true)
}

fn recover_with<'a>(
    book: &Book,
    bytes: &'a mut [u8],
    probe: Liveness,
    plan: Plan,
    proceed: impl FnOnce() -> bool,
) -> Result<Recovered<'a>, Refusal> {
    recover_probing(book, bytes, |_| probe, plan, proceed)
}

fn recover_probing<'a>(
    book: &Book,
    bytes: &'a mut [u8],
    probe: impl FnMut(BackendGeneration) -> Liveness,
    plan: Plan,
    proceed: impl FnOnce() -> bool,
) -> Result<Recovered<'a>, Refusal> {
    let floor = book.execution(plan.retained).ok_or(Refusal::Budget)?;
    let extra = book.execution(plan.extra).ok_or(Refusal::Budget)?;
    if !proceed() {
        return Err(Refusal::Cancelled);
    }
    let (host, sample) = measure(|| attach(bytes, plan.slots, 2, probe));
    assert!(
        sample.peak as u64 <= plan.retained + plan.extra,
        "{sample:?}"
    );
    assert!(sample.live as u64 <= plan.retained, "{sample:?}");
    let host = host.map_err(Refusal::Table)?;
    drop(extra);
    Ok(Recovered {
        host,
        _floor: floor,
    })
}

#[test]
fn recovery_and_capacity_compete_before_any_table_mutation() {
    for slots in [0, 1, 1025, usize::MAX] {
        assert!(Plan::for_slots(slots).is_none());
    }
    for slots in [8, 64, 1024] {
        for probe in [Liveness::Unknown, Liveness::Gone] {
            overlap(slots, probe);
        }
    }
}

fn overlap(slots: usize, probe: Liveness) {
    let plan = Plan::for_slots(slots).unwrap();
    let table = table_bytes(slots).unwrap();
    let fixed = table + align_of::<AtomicU64>() - 1;
    let index_bytes = FundedFlat::bytes(4).unwrap();
    let base = fixed as u64 + index_bytes;
    let total = base + plan.retained + plan.extra;
    let book = Book::new(total, 0, 16);

    // The populated image is an input. The old owner is already gone
    // when the successor competes with the independent index.
    let storage = book.execution(fixed as u64).unwrap();
    let mut buffer = vec![0; fixed].into_boxed_slice();
    let start = buffer.as_ptr().align_offset(align_of::<AtomicU64>());
    let bytes = &mut buffer[start..start + table];
    populate(bytes, slots);
    let mut index = FundedFlat::new(&book, 4).unwrap();
    let before = book.snapshot();
    let image = bytes.to_vec();
    book.resize(total - 1, 0);
    assert!(matches!(
        recover(&book, bytes, probe, plan),
        Err(Refusal::Budget)
    ));
    assert_eq!(bytes, image);
    assert_eq!(book.snapshot(), before);

    book.resize(total, 0);
    // A host refusal after both grants must also restore the budget.
    assert!(matches!(
        recover(&book, &mut bytes[..table - 1], probe, plan),
        Err(Refusal::Table(Fenced::Layout))
    ));
    assert_eq!(book.snapshot(), before);
    assert_eq!(bytes, image);
    drop(image);

    book.delay_releases(true);
    let recovered = recover(&book, bytes, probe, plan).unwrap();
    assert_eq!(recovered.host.epoch(), 2);
    assert_eq!(
        recovered.host.records(),
        if probe == Liveness::Gone { 0 } else { slots }
    );
    assert_eq!(book.stats().1.total(), total);
    assert_eq!(book.pending(), vec![plan.extra]);
    assert!(index.resize(5).is_none());
    book.delay_releases(false);
    assert_eq!(book.retry_releases(), 1);
    assert_eq!(book.stats().1.total(), base + plan.retained);

    // A lower target does not deallocate the owner's surviving heap.
    book.resize(base, 0);
    assert_eq!(book.stats().2.total, plan.retained);
    assert!(book.execution(1).is_none());
    drop(recovered);
    assert_eq!(book.stats().2.total, 0);
    assert_eq!(book.stats().1.total(), base);
    let next = FundedFlat::bytes(5).unwrap();
    book.resize(base + next, 0);
    index.resize(5).unwrap();
    assert_eq!(book.stats().1.total(), fixed as u64 + next);
    drop(index);
    drop(buffer);
    drop(storage);
    assert_eq!(book.stats().1.total(), 0);
}
