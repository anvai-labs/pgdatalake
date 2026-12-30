//! The owner pays for both vectors through cancellation or caller handoff.
use super::*;
use std::ops::Range;

type Part = (Arc<Payload>, Range<usize>);

pub(super) struct CopyPin {
    binding: Binding,
    scope: u8,
    grant: u64,
    epoch: Arc<()>,
    // Drop the storage before either receipt on cancellation or refusal.
    parts: Vec<Part>,
    output: Vec<u8>,
    _bytes: Receipt,
    _slot: Receipt,
}

pub(super) struct Prepared(CopyPin);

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
            let (&base, extent) = self.extents.range(..=start).next_back()?;
            let limit = end.min(base.checked_add(extent.len() as u64)?);
            if limit <= start {
                return None;
            }
            count = count.checked_add(1)?;
            visit(
                &extent.payload,
                (start - base) as usize..(limit - base) as usize,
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
        let file = self.files.get(&scope)?;
        self.authorized(scope, &file.binding).ok()?;
        if start >= end || end > file.binding.len {
            return None;
        }
        let len = usize::try_from(end - start).ok()?;
        let count = file.walk(start, end, |_, _| {})?;
        let cost = count.checked_mul(size_of::<Part>())?.checked_add(len)?;
        let slot = self.pins.copy_slot()?;
        let bytes = self.copy_bytes.execution(u64::try_from(cost).ok()?)?;
        let mut parts = allocate(count, fail == Some(Allocation::Parts))?;
        file.walk(start, end, |payload, range| {
            parts.push((payload.clone(), range));
        })?;
        let output = allocate(len, fail == Some(Allocation::Output))?;
        Some(CopyPin {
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

    fn check_copy(&self, pin: &CopyPin) -> Option<()> {
        self.authorized(pin.scope, &pin.binding).ok()?;
        (Arc::ptr_eq(&self.epoch, &pin.epoch) && self.grants.generation(pin.scope) == pin.grant)
            .then_some(())
    }

    pub(super) fn prepare(&self, mut pin: CopyPin) -> Option<Prepared> {
        self.check_copy(&pin)?;
        for (payload, range) in &pin.parts {
            pin.output
                .extend_from_slice(&payload.body.bytes[range.clone()]);
        }
        Some(Prepared(pin))
    }

    pub(super) fn finish(&self, Prepared(pin): Prepared) -> Option<Vec<u8>> {
        self.check_copy(&pin)?;
        Some(pin.output)
    }

    pub(super) fn deliver(&self, pin: CopyPin) -> Option<Vec<u8>> {
        self.finish(self.prepare(pin)?)
    }
}

fn drained(owner: &Owner) {
    for book in [
        &owner.logical,
        &owner.physical,
        &owner.copy_bytes,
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
    owner.copy_bytes.resize(cost - 1, 0);
    assert!(owner.hold(1, 1, 5).is_none());
    assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
    assert_eq!(owner.copy_bytes.receipts(), Vec::<u64>::new());
    owner.copy_bytes.resize(cost, 0);
    let pin = owner.hold(1, 1, 5).unwrap();
    assert_eq!(owner.copy_bytes.receipts(), [cost]);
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
        owner.copy_bytes.delay_releases(true);
        assert!(owner.hold_with(1, 0, 3, Some(failure)).is_none());
        assert_eq!(owner.copy_bytes.receipts(), [size_of::<Part>() as u64 + 3]);
        owner.copy_bytes.delay_releases(false);
        assert_eq!(owner.copy_bytes.retry_releases(), 1);
        assert_eq!(owner.copy_bytes.receipts(), Vec::<u64>::new());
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
        owner.copy_bytes.resize(cost - 1, 0);
        assert_eq!(owner.copy_bytes.receipts(), [cost, cost]);
        drop(first);
        assert!(owner.hold(1, 0, 1).is_none());
        if restart {
            owner.restart();
        } else {
            assert_eq!(fill(&mut owner, 1, 2, b"X"), Err(Error::Conflict));
            owner.discard(1);
        }
        assert_eq!(owner.physical.receipts(), [3]);
        assert_eq!(owner.copy_bytes.receipts(), [cost]);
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
        owner.copy_bytes.resize(2 * cost, 0);
        let [a, b] = thread::scope(|threads| {
            let workers = [1, 2].map(|scope| {
                let owner = &owner;
                threads.spawn(move || owner.prepare(owner.hold(scope, 0, 4).unwrap()).unwrap())
            });
            workers.map(|worker| worker.join().unwrap())
        });
        assert_eq!(owner.copy_bytes.receipts(), [cost, cost]);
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
