//! Real host records in a private buffer. Each operation restores the
//! committed book, including grants whose releases have been delayed.
use crate::memory::admission::{AdmissionError, Class, Debt, Holder, Limits, ReservationId, Usage};
use crate::memory::host::{table_bytes, Host, HostError, Liveness};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::AtomicU64;

const ALIGNMENT: usize = std::mem::align_of::<AtomicU64>();

pub(super) fn storage_bytes(slots: usize) -> Option<usize> {
    // Bound this fixture by MEMORY_SLOTS in instance_cache.c.
    if !(1..=1024).contains(&slots) {
        return None;
    }
    table_bytes(slots)?.checked_add(ALIGNMENT - 1)
}

pub(super) struct Table {
    bytes: Vec<u8>,
    start: usize,
    epoch: u64,
    limits: Limits,
    slots: NonZeroUsize,
}

impl Table {
    pub(super) fn new(epoch: u64, limits: Limits, slots: NonZeroUsize) -> Option<Self> {
        let budget = storage_bytes(slots.get())?;
        let mut bytes = Vec::<u8>::new();
        bytes.try_reserve_exact(budget).ok()?;
        if bytes.capacity() > budget {
            return None;
        }
        let start = bytes.as_ptr().align_offset(ALIGNMENT);
        bytes.resize(start.checked_add(table_bytes(slots.get())?)?, 0);
        let mut table = Self {
            bytes,
            start,
            epoch,
            limits,
            slots,
        };
        table.attach();
        Some(table)
    }

    pub(super) fn attach(&mut self) -> Host<'_> {
        Host::attach_with(
            &mut self.bytes[self.start..],
            self.epoch,
            self.limits,
            self.slots,
            |word, value| *word = value.to_le_bytes(),
            |_| Liveness::Unknown,
        )
        .expect("valid private host table")
    }

    pub(super) fn reserve(&mut self, class: Class, bytes: NonZeroU64) -> Option<ReservationId> {
        self.attach().reserve_for_owner(class, bytes).ok()
    }

    pub(super) fn drain(&mut self, bytes: NonZeroU64) -> Option<ReservationId> {
        // The host replays a matching live drain. Only a new record
        // can fund another independently dropped receipt.
        let mut host = self.attach();
        let before = host.records();
        let id = host.reserve_drain(Holder::Owner, bytes).ok()?;
        (host.records() > before).then_some(id)
    }

    pub(super) fn release(
        &mut self,
        epoch: u64,
        id: ReservationId,
    ) -> Result<bool, AdmissionError> {
        self.attach()
            .release_at_epoch(epoch, Holder::Owner, id)
            .map_err(|error| match error {
                HostError::Ledger(error) => error,
                other => panic!("unexpected release failure: {other:?}"),
            })
    }

    pub(super) fn resize(&mut self, limits: Limits) {
        self.limits = limits;
        self.attach();
    }

    pub(super) fn advance(&mut self, epoch: u64) -> bool {
        if epoch <= self.epoch {
            return false;
        }
        self.epoch = epoch;
        self.attach();
        true
    }

    pub(super) fn stats(&mut self) -> (usize, Usage, Debt) {
        let host = self.attach();
        (host.records(), host.usage(), host.debt())
    }
}

#[test]
fn storage_covers_the_header_records_and_alignment_within_the_host_size() {
    assert_eq!(storage_bytes(0), None);
    assert_eq!(storage_bytes(1025), None);
    assert_eq!(storage_bytes(usize::MAX), None);
    for slots in [1, 8, 1024] {
        let layout = table_bytes(slots).unwrap();
        let budget = storage_bytes(slots).unwrap();
        assert_eq!(budget, layout + std::mem::align_of::<AtomicU64>() - 1);
        let limits = Limits::new(0, 0).unwrap();
        let table = Table::new(1, limits, NonZeroUsize::new(slots).unwrap()).unwrap();
        assert!(table.bytes.capacity() <= budget);
        assert_eq!(table.bytes[table.start..].len(), layout);
    }
}

#[test]
fn one_slot_only_funds_a_drain_and_replay_cannot_create_another_receipt() {
    let limits = Limits::new(2, 0).unwrap();
    assert!(Table::new(1, limits, NonZeroUsize::MAX).is_none());
    let mut table = Table::new(1, limits, NonZeroUsize::MIN).unwrap();
    let byte = NonZeroU64::MIN;
    assert_eq!(table.reserve(Class::Retention, byte), None);
    assert_eq!(table.reserve(Class::Execution, byte), None);
    let first = table.drain(byte).unwrap();
    assert!(table.advance(2));
    assert_eq!(table.drain(byte), None);
    assert_eq!(table.release(1, first), Err(AdmissionError::StaleEpoch));
    assert_eq!(table.release(2, first), Ok(true));
    let next = table.drain(byte).unwrap();
    assert_ne!(first, next);
    assert_eq!(table.release(2, first), Ok(false));
    assert_eq!(table.stats().1.execution, 1);
    assert_eq!(table.release(2, next), Ok(true));
}

#[test]
fn retention_and_execution_stop_at_the_host_record_limits() {
    let limits = Limits::new(2048, 0).unwrap();
    let byte = NonZeroU64::MIN;
    let mut table = Table::new(1, limits, NonZeroUsize::new(1024).unwrap()).unwrap();
    for _ in 0..991 {
        table.reserve(Class::Retention, byte).unwrap();
    }
    assert_eq!(table.reserve(Class::Retention, byte), None);
    for _ in 0..32 {
        table.reserve(Class::Execution, byte).unwrap();
    }
    assert_eq!(table.reserve(Class::Execution, byte), None);
    table.drain(byte).unwrap();
    assert_eq!(
        table.stats(),
        (
            1024,
            Usage {
                retention: 991,
                execution: 33
            },
            Debt::default()
        )
    );
}

#[test]
fn shrink_and_reattach_keep_ids_and_debt_until_settlement() {
    let limits = Limits::new(8, 2).unwrap();
    let mut table = Table::new(1, limits, NonZeroUsize::new(8).unwrap()).unwrap();
    let three = NonZeroU64::new(3).unwrap();
    let first = table.reserve(Class::Retention, three).unwrap();
    let second = table.reserve(Class::Retention, three).unwrap();
    assert_ne!(first, second);
    let byte = NonZeroU64::MIN;
    assert_eq!(table.reserve(Class::Retention, byte), None);
    table.resize(Limits::new(7, 2).unwrap());
    assert!(table.advance(3));
    assert!(!table.advance(3));
    assert!(!table.advance(2));
    assert_eq!(
        table.stats().2,
        Debt {
            total: 0,
            retention: 1
        }
    );
    assert_eq!(table.reserve(Class::Execution, byte), None);
    assert_eq!(table.drain(byte), None);
    assert_eq!(table.release(3, first), Ok(true));
    let drain = table.drain(byte).unwrap();
    assert_eq!(table.drain(byte), None);
    assert_eq!(table.drain(three), None);
    assert_eq!(table.release(3, second), Ok(true));
    assert_eq!(table.release(3, drain), Ok(true));
    assert_eq!(table.stats(), (0, Usage::default(), Debt::default()));
}
