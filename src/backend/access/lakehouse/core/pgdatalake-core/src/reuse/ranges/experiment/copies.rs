//! The owner pays for both vectors through cancellation or caller handoff.
use super::*;
use std::ops::Range;

type Part = (Arc<Payload>, Range<usize>);

// A separate execution book isolates the cost of copies. The combined
// control applies the same total to each view of the same allocations.
pub(super) enum CopyBudget {
    Separate(Book),
    Combined { reserve_percent: u8 },
}

enum CopyCredit {
    Separate {
        _bytes: Receipt,
    },
    Combined {
        _logical: Receipt,
        _physical: Receipt,
    },
}

pub(super) struct CopyPin {
    pub(super) cancellation: cancel::Cancellation,
    binding: Binding,
    scope: u8,
    grant: u64,
    epoch: Arc<()>,
    // Drop the storage before either receipt on cancellation or refusal.
    pub(super) parts: Vec<Part>,
    pub(super) output: Vec<u8>,
    _bytes: CopyCredit,
    _slot: Receipt,
}

pub(super) struct Prepared(CopyPin);

impl Prepared {
    pub(super) fn capacity(&self) -> usize {
        self.0.output.capacity()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Allocation {
    Parts,
    Output,
}

fn allocate<T>(count: usize, fail: bool) -> Option<Vec<T>> {
    if fail {
        return None;
    }
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(count).ok()?;
    (buffer.capacity() == count).then_some(buffer)
}

impl File {
    // Both passes borrow the same immutable coverage. Count before taking
    // any references so a hole, overflow or refusal cannot strand pins.
    fn walk(
        &self,
        mut start: u64,
        end: u64,
        mut visit: impl FnMut(&Arc<Payload>, Range<usize>),
    ) -> Option<usize> {
        let mut count = 0usize;
        while start < end {
            let (base, extent) = self.extents.floor(start)?;
            let limit = end.min(base.checked_add(extent.len() as u64)?);
            if limit <= start {
                return None;
            }
            count = count.checked_add(1)?;
            visit(
                &extent.payload,
                usize::try_from(start - base).unwrap()..usize::try_from(limit - base).unwrap(),
            );
            start = limit;
        }
        Some(count)
    }
}

impl Owner {
    pub(super) fn hold(&self, scope: u8, start: u64, end: u64) -> Option<CopyPin> {
        self.hold_with(scope, start, end, None)
    }

    fn hold_with(
        &self,
        scope: u8,
        start: u64,
        end: u64,
        fail: Option<Allocation>,
    ) -> Option<CopyPin> {
        self.authorize_scope(scope).ok()?;
        let file = self.files.get(&scope)?;
        self.check_fence(scope, &file.binding).ok()?;
        self.pin_file(scope, file, start, end, fail)
    }

    fn pin_file(
        &self,
        scope: u8,
        file: &File,
        start: u64,
        end: u64,
        fail: Option<Allocation>,
    ) -> Option<CopyPin> {
        if start >= end || end > file.binding.len {
            return None;
        }
        let len = usize::try_from(end - start).ok()?;
        let count = file.walk(start, end, |_, _| {})?;
        let cost = count.checked_mul(size_of::<Part>())?.checked_add(len)?;
        let slot = self.pins.copy_slot()?;
        let cost = u64::try_from(cost).ok()?;
        let bytes = match &self.copies {
            CopyBudget::Separate(book) => CopyCredit::Separate {
                _bytes: book.execution(cost)?,
            },
            CopyBudget::Combined { .. } => CopyCredit::Combined {
                _logical: self.logical.execution(cost)?,
                _physical: self.physical.execution(cost)?,
            },
        };
        let mut parts = allocate(count, fail == Some(Allocation::Parts))?;
        file.walk(start, end, |payload, range| {
            parts.push((payload.clone(), range));
        })?;
        let output = allocate(len, fail == Some(Allocation::Output))?;
        Some(CopyPin {
            cancellation: cancel::Cancellation::default(),
            binding: file.binding,
            scope,
            grant: self.grants.generation(scope),
            epoch: self.epoch.clone(),
            parts,
            output,
            _bytes: bytes,
            _slot: slot,
        })
    }

    // The typed dispatch checks its pinned identity even on a cold miss.
    // Resolve the directory once and share the same copy funding path.
    pub(super) fn access_bound(
        &mut self,
        scope: u8,
        binding: &Binding,
        start: u64,
        end: u64,
    ) -> Result<Option<CopyPin>, Error> {
        self.authorized(scope, binding)?;
        let Some(file) = self.files.get(&scope) else {
            return Ok(None);
        };
        if file.binding != *binding {
            return Err(Error::Denied);
        }
        let pin = self.pin_file(scope, file, start, end, None);
        if pin.is_some() {
            self.touch(scope);
        }
        Ok(pin)
    }

    fn check_copy(&self, pin: &CopyPin) -> Option<()> {
        self.authorized(pin.scope, &pin.binding).ok()?;
        (Arc::ptr_eq(&self.epoch, &pin.epoch) && self.grants.generation(pin.scope) == pin.grant)
            .then_some(())
    }

    pub(super) fn prepare(&self, pin: CopyPin) -> Option<Prepared> {
        self.prepare_with(pin, |_| {})
    }

    pub(super) fn prepare_with(
        &self,
        mut pin: CopyPin,
        mut after_part: impl FnMut(usize),
    ) -> Option<Prepared> {
        self.check_copy(&pin)?;
        for (payload, range) in &pin.parts {
            if pin.cancellation.cancelled() {
                return None;
            }
            pin.output
                .extend_from_slice(&payload.body.bytes[range.clone()]);
            after_part(pin.output.len());
        }
        Some(Prepared(pin))
    }

    pub(super) fn finish(&self, Prepared(pin): Prepared) -> Option<Vec<u8>> {
        self.check_copy(&pin)?;
        pin.cancellation.try_commit().then_some(pin.output)
    }

    pub(super) fn deliver(&self, pin: CopyPin) -> Option<Vec<u8>> {
        self.finish(self.prepare(pin)?)
    }
}

fn drained(owner: &Owner) {
    for book in [
        &owner.logical,
        &owner.physical,
        owner.separate_copies(),
        &owner.pins,
    ] {
        assert_eq!(book.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn fragmented_copy_charges_parts_and_destination_before_hold() {
    let mut owner = Owner::new(8192, 16);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    fill(&mut owner, 1, 3, b"def").unwrap();
    let cost = 2 * size_of::<Part>() as u64 + 4;
    owner.separate_copies().resize(cost - 1, 0);
    assert!(owner.hold(1, 1, 5).is_none());
    assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
    assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
    owner.separate_copies().resize(cost, 0);
    let pin = owner.hold(1, 1, 5).unwrap();
    assert_eq!(owner.separate_copies().receipts(), [cost]);
    assert_eq!(pin.parts.capacity(), 2);
    assert_eq!(pin.output.capacity(), 4);
    owner.discard(1);
    let result = owner.deliver(pin).unwrap();
    assert_eq!(result, b"bcde");
    assert_eq!(result.capacity(), 4);
    drained(&owner);
}

#[test]
fn allocation_failure_releases_the_full_grant_and_every_pin() {
    let mut owner = Owner::new(8192, 16);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    for failure in [Allocation::Parts, Allocation::Output] {
        // Stall the acknowledgement to observe what was funded before
        // the failed allocation, even when no handle escaped.
        owner.separate_copies().delay_releases(true);
        assert!(owner.hold_with(1, 0, 3, Some(failure)).is_none());
        assert_eq!(
            owner.separate_copies().receipts(),
            [size_of::<Part>() as u64 + 3]
        );
        owner.separate_copies().delay_releases(false);
        assert_eq!(owner.separate_copies().retry_releases(), 1);
        assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
    }
    let pin = owner.hold(1, 0, 3).unwrap();
    owner.discard(1);
    drop(pin);
    drained(&owner);
}

#[test]
fn prepared_output_keeps_debt_until_cancel_or_refused_handoff() {
    for restart in [false, true] {
        let mut owner = Owner::new(8192, 16);
        fill(&mut owner, 1, 0, b"abc").unwrap();
        let prepare = || owner.prepare(owner.hold(1, 0, 3).unwrap()).unwrap();
        let first = prepare();
        let second = prepare();
        let cost = size_of::<Part>() as u64 + 3;
        owner.separate_copies().resize(cost - 1, 0);
        assert_eq!(owner.separate_copies().receipts(), [cost, cost]);
        drop(first);
        assert!(owner.hold(1, 0, 1).is_none());
        if restart {
            owner.restart();
        } else {
            assert_eq!(fill(&mut owner, 1, 2, b"X"), Err(Error::Conflict));
            owner.discard(1);
        }
        assert_eq!(owner.physical.receipts(), [3]);
        assert_eq!(owner.separate_copies().receipts(), [cost]);
        assert_eq!(owner.pins.receipts(), [1]);
        assert!(owner.finish(second).is_none());
        drained(&owner);
    }
}

#[test]
fn simultaneous_deliveries_use_equal_capacity_with_or_without_links() {
    use std::thread;
    for limit in [0, 2] {
        let mut owner = Owner::new(8192, 16);
        owner.set_limit(limit);
        for scope in [1, 2] {
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        let cost = size_of::<Part>() as u64 + 4;
        owner.separate_copies().resize(2 * cost, 0);
        let [a, b] = thread::scope(|threads| {
            let workers = [1, 2].map(|scope| {
                let owner = &owner;
                threads.spawn(move || owner.prepare(owner.hold(scope, 0, 4).unwrap()).unwrap())
            });
            workers.map(|worker| worker.join().unwrap())
        });
        assert_eq!(owner.separate_copies().receipts(), [cost, cost]);
        assert!(owner.hold(2, 0, 1).is_none());
        owner.discard(1);
        owner.discard(2);
        assert_eq!(owner.logical.receipts(), [4, 4]);
        assert_eq!(
            owner.physical.receipts(),
            if limit == 0 { vec![4, 4] } else { vec![4] }
        );
        thread::scope(|threads| {
            let first = threads.spawn(|| owner.finish(a));
            let second = threads.spawn(|| owner.finish(b));
            for worker in [first, second] {
                assert_eq!(worker.join().unwrap().unwrap(), b"abcd");
            }
        });
        drained(&owner);
    }
}

// Select the budget before staging work. A live switch could leave old
// copies outside the new total.
fn pooled(total: u64, slots: usize, reserve_percent: u8) -> Owner {
    assert!(reserve_percent <= 100);
    let mut owner = Owner::new(total, slots);
    owner.copies = CopyBudget::Combined { reserve_percent };
    owner.resize(total);
    owner
}

#[test]
fn equal_retention_savings_cannot_purchase_a_private_copy() {
    for limit in [0, 2] {
        let cost = size_of::<Part>() as u64 + 4;
        let mut owner = pooled(4104 + cost - 1, 16, 0);
        owner.set_limit(limit);
        for scope in [1, 2] {
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        assert!(owner.hold(1, 0, 4).is_none());
        owner.resize(4104 + cost);
        let pin = owner.hold(1, 0, 4).unwrap();
        assert!(owner.hold(2, 0, 1).is_none());
        owner.resize(4104);
        assert_eq!(owner.deliver(pin).unwrap(), b"abcd");
        assert!(owner.hold(2, 0, 1).is_none());
        owner.discard(1);
        assert!(owner.hold(2, 0, 4).is_some());
    }
}

#[test]
fn resize_scales_execution_reserve_and_blocks_growth_into_retention_debt() {
    let mut owner = pooled(5472, 16, 25);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    fill(&mut owner, 2, 0, b"abcd").unwrap();
    let copy = owner.hold(2, 0, 4).unwrap();
    owner.resize(5468); // retention ceiling falls from 4,104 to 4,101
    assert!(owner.hold(2, 0, 4).is_none());
    assert_eq!(owner.deliver(copy).unwrap(), b"abcd");
    assert!(owner.hold(2, 0, 4).is_none());
    owner.resize(5472);
    assert!(owner.hold(2, 0, 4).is_some());
    assert_eq!(fill(&mut owner, 2, 4, b"e"), Err(Error::Full));
}

#[test]
fn stalled_physical_copy_release_still_blocks_the_next_transfer() {
    let cost = size_of::<Part>() as u64 + 4;
    let mut owner = pooled(2052 + cost, 8, 0);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    owner.physical.delay_releases(true);
    drop(owner.hold(1, 0, 4).unwrap());
    assert_eq!(owner.physical.pending(), [cost]);
    assert!(owner.hold(1, 0, 4).is_none());
    assert_eq!(owner.logical.receipts(), [4, cost, 1024, 1024]);
    owner.physical.delay_releases(false);
    assert_eq!(owner.physical.retry_releases(), 1);
    assert!(owner.hold(1, 0, 4).is_some());
}

#[test]
fn the_final_record_is_available_to_execution_after_reserve_rounding() {
    // Floor 25% of 2,735 to 683. Exactly 2,052 retention bytes and
    // three records remain for one scope. A fourth record can fund a copy.
    let mut owner = pooled(2734, 4, 25);
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Full));
    owner.resize(2735);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    let copy = owner.hold(1, 0, 4).unwrap();
    assert!(owner.hold(1, 0, 4).is_none());
    assert_eq!(owner.deliver(copy).unwrap(), b"abcd");
    assert!(owner.hold(1, 0, 4).is_some());
}

#[test]
fn delayed_unlink_cannot_buy_an_extra_copy_with_shared_bytes() {
    let cost = size_of::<Part>() as u64 + 4;
    for limit in [0, 2] {
        let mut owner = pooled(4100 + cost, 16, 0);
        owner.set_limit(limit);
        for scope in [1, 2] {
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        owner.physical.delay_releases(true);
        owner.discard(1);
        assert!(owner.hold(2, 0, 4).is_none());
        owner.physical.delay_releases(false);
        owner.physical.retry_releases();
        assert!(owner.hold(2, 0, 4).is_some());
    }
}

#[test]
fn delayed_comparison_release_cannot_identify_a_link() {
    let cost = size_of::<Part>() as u64 + 4;
    for limit in [0, 2] {
        let mut owner = pooled(8192, 16, 0);
        owner.set_limit(limit);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        owner.physical.delay_releases(true);
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        owner.physical.delay_releases(false);
        owner.discard(1);
        owner.resize(2052 + cost);
        assert!(owner.hold(2, 0, 4).is_none());
        owner.physical.retry_releases();
        assert!(owner.hold(2, 0, 4).is_some());
    }
}

#[test]
fn delayed_releases_preserve_copy_and_retention_decisions_across_phase_changes() {
    // Delay at any combination of compare, publish, unlink and last pin.
    // A delayed physical batch can have a different length in each arm.
    for mask in 0..16 {
        for slots in [8, 16] {
            for total in [2080, 2084, 4112, 4128, 4132, 8192] {
                let [control, linked] = [0, 2].map(|limit| {
                    let mut owner = pooled(8192, slots, 0);
                    owner.set_limit(limit);
                    fill(&mut owner, 1, 0, b"abcd").unwrap();
                    let held = owner.hold(1, 0, 4).unwrap();
                    let staged = owner.stage(2, &Binding::approved(), 0, b"abcd").unwrap();
                    owner.physical.delay_releases(mask & 1 != 0);
                    let compared = staged.compare();
                    owner.physical.delay_releases(mask & 2 != 0);
                    owner.commit(compared).unwrap();
                    owner.physical.delay_releases(mask & 4 != 0);
                    owner.discard(1);
                    owner.physical.delay_releases(mask & 8 != 0);
                    drop(held);
                    owner.physical.delay_releases(false);
                    owner.resize(total);
                    let copy = owner.hold(2, 0, 4).is_some();
                    let fill = fill(&mut owner, 3, 0, b"abcd");
                    let before = owner.logical.receipts();
                    owner.physical.retry_releases();
                    (copy, fill, before, owner.logical.receipts())
                });
                assert_eq!(control, linked, "mask={mask}, slots={slots}, total={total}");
            }
        }
    }
}
