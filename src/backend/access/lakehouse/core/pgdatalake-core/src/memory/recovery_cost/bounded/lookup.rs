//! Fixed-capacity shadow of the two host indexes and FIFO. Consume
//! committed records only. Admission and publication stay with the host.
use super::*;
use crate::memory::admission::{AdmissionError, Debt, Limits};
use crate::memory::host::tests::{
    attach, backend, limits, sized, table, BackendGeneration, NonZeroUsize, ReservationId,
};
use crate::memory::host::Liveness;
use std::collections::VecDeque;

fn layout(slots: usize) -> Option<NonZeroU64> {
    let rows = price(slots)?.get();
    let offsets = u64::try_from(slots.checked_mul(3 * size_of::<usize>())?).ok()?;
    NonZeroU64::new(rows.checked_add(offsets)?)
}

struct Lookup {
    rows: Vec<Record>,
    by_id: Vec<usize>,
    by_key: Vec<usize>,
    free: VecDeque<usize>,
    backing: ReservationId,
    usage: Usage,
    retention_slots: usize,
}

fn key(row: Record) -> (Holder, BackendGeneration, u32) {
    (row.holder, row.generation.expect("funded row"), row.key)
}

impl Lookup {
    fn open(
        image: &[u8],
        slots: usize,
        ledger: &mut AdmissionLedger,
        holder: Holder,
    ) -> Result<Self, Failure> {
        let cost = layout(slots).ok_or(Failure::Layout)?;
        check_image(image, slots)?;
        let backing = ledger
            .reserve(1, holder, Class::Execution, cost)
            .map_err(|_| Failure::Budget)?;
        let (result, sample) = measure(|| Self::build(image, slots, backing));
        assert!(u64::try_from(sample.peak).unwrap() <= cost.get());
        if result.is_err() {
            assert_eq!(sample.live, 0);
            assert!(ledger.acknowledge_release(1, holder, backing).unwrap());
        } else {
            assert_eq!(sample.allocations, 4);
            assert_eq!(u64::try_from(sample.live).unwrap(), cost.get());
            assert_eq!(sample.peak, sample.live);
        }
        result
    }

    fn build(image: &[u8], slots: usize, backing: ReservationId) -> Result<Self, Failure> {
        let (rows, usage, retention_slots) = decode(image, slots)?;
        let mut by_id = storage(slots)?;
        let mut by_key = storage(slots)?;
        let mut free = VecDeque::from(storage(slots)?);
        for row in &rows {
            if row.state == STATE_FUNDED {
                by_id.push(row.slot);
                by_key.push(row.slot);
            } else {
                free.push_back(row.slot);
            }
        }
        sort_unique(&mut by_id, |&i| rows[i].id)?;
        sort_unique(&mut by_key, |&i| key(rows[i]))?;
        Ok(Self {
            rows,
            by_id,
            by_key,
            free,
            backing,
            usage,
            retention_slots,
        })
    }

    fn len(&self) -> usize {
        self.by_id.len()
    }

    fn position(&self, id: u64) -> Result<usize, usize> {
        self.by_id.binary_search_by_key(&id, |&i| self.rows[i].id)
    }

    fn replay(&self, identity: (Holder, BackendGeneration, u32)) -> Result<usize, usize> {
        self.by_key
            .binary_search_by_key(&identity, |&i| key(self.rows[i]))
    }

    fn get(&self, id: ReservationId) -> Option<Record> {
        let at = self.position(id.get()).ok()?;
        Some(self.rows[self.by_id[at]])
    }

    fn find(
        &self,
        holder: Holder,
        generation: BackendGeneration,
        request: u32,
    ) -> Option<ReservationId> {
        let at = self.replay((holder, generation, request)).ok()?;
        Some(ReservationId::from(self.rows[self.by_key[at]].id))
    }

    // Mirror a new grant after the host has validated the transition.
    // Reject capacity and identity conflicts before touching any column.
    fn insert(&mut self, row: Record) -> Result<(), Failure> {
        let &slot = self.free.front().ok_or(Failure::Full)?;
        if row.slot != slot || row.state != STATE_FUNDED || row.generation.is_none() {
            return Err(Failure::Records);
        }
        let Err(id) = self.position(row.id) else {
            return Err(Failure::Records);
        };
        let Err(identity) = self.replay(key(row)) else {
            return Err(Failure::Records);
        };
        charge(
            &mut self.usage,
            &mut self.retention_slots,
            self.rows.len(),
            row,
        )?;
        self.free.pop_front();
        self.rows[slot] = row;
        self.by_id.insert(id, slot);
        self.by_key.insert(identity, slot);
        Ok(())
    }

    // Host::book returns its popped slot at the tail if prepare fails.
    // An admission refusal occurs before that pop and needs no event.
    fn abort_grant(&mut self, slot: usize) -> Result<(), Failure> {
        if self.free.front() != Some(&slot) {
            return Err(Failure::Records);
        }
        self.free.rotate_left(1);
        Ok(())
    }

    fn remove(&mut self, holder: Holder, id: ReservationId) -> Result<bool, AdmissionError> {
        let Ok(at) = self.position(id.get()) else {
            return Ok(false);
        };
        let slot = self.by_id[at];
        let row = self.rows[slot];
        if row.holder != holder {
            return Err(AdmissionError::WrongHolder);
        }
        let identity = self
            .replay(key(row))
            .map_err(|_| AdmissionError::Inconsistent)?;
        self.by_key.remove(identity);
        self.by_id.remove(at);
        self.clear_slot(slot);
        self.free.push_back(slot);
        Ok(true)
    }

    fn clear_slot(&mut self, slot: usize) {
        let row = std::mem::replace(&mut self.rows[slot], Record::empty(slot));
        match row.class {
            Class::Retention => {
                self.retention_slots -= 1;
                self.usage.retention -= row.bytes;
            }
            Class::Execution => self.usage.execution -= row.bytes,
        }
    }

    fn debt(&self, limits: Limits) -> Debt {
        let retained = limits.total() - limits.execution_reserve();
        Debt {
            total: self.usage.total().saturating_sub(limits.total()),
            retention: self.usage.retention.saturating_sub(retained),
        }
    }

    fn retire(self) -> ReservationId {
        let receipt = self.backing;
        drop(self);
        receipt
    }
}

// Run the census corpus against the persistent representation too.
// Recount indexed rows rather than relying on the decoder's totals.
pub(super) fn check_replay(image: &[u8], slots: usize, expected: &Result<Census, Failure>) {
    let cost = layout(slots).unwrap().get();
    let mut ledger = AdmissionLedger::new(1, limits(cost, 0), NonZeroUsize::new(1).unwrap());
    let actual = Lookup::open(image, slots, &mut ledger, Holder::Owner).map(|index| {
        let mut usage = Usage::default();
        for &slot in &index.by_id {
            let row = index.rows[slot];
            match row.class {
                Class::Retention => usage.retention += row.bytes,
                Class::Execution => usage.execution += row.bytes,
            }
        }
        assert_eq!(index.usage, usage);
        let records = index.len();
        assert_eq!(index.by_key.len(), records);
        assert_eq!(index.free.len(), slots - records);
        assert!(ledger
            .acknowledge_release(1, Holder::Owner, index.retire())
            .unwrap());
        Census { records, usage }
    });
    assert_eq!(&actual, expected);
    assert_eq!(ledger.records(), 0);
}

#[test]
fn fund_rows_both_directories_and_all_free_slots() {
    for slots in [1, 8, 64, 1024] {
        let per_slot = size_of::<Record>() + 3 * size_of::<usize>();
        assert_eq!(layout(slots).unwrap().get(), (slots * per_slot) as u64);
    }
    for slots in [0, 1025, usize::MAX] {
        assert_eq!(layout(slots), None);
    }
}

#[test]
fn failed_updates_preserve_the_slot_and_both_lookups() {
    let mut image = table();
    let mut host = attach(&mut image, 1);
    let owner = Holder::Backend(backend(22, 100));
    let id = host.reserve(owner, Class::Execution, sized(9), 7).unwrap();
    let row = host.by_id[&id];
    let mut ledger = AdmissionLedger::new(
        1,
        limits(layout(8).unwrap().get(), 0),
        NonZeroUsize::new(1).unwrap(),
    );
    let mut index = Lookup::open(&host.checkpoint(), 8, &mut ledger, Holder::Owner).unwrap();
    let fresh = Record {
        slot: 1,
        id: row.id + 1,
        key: 8,
        ..row
    };
    let generation = row.generation.unwrap();
    let ((), sample) = measure(|| {
        for invalid in [
            Record {
                id: row.id,
                ..fresh
            },
            Record {
                key: row.key,
                ..fresh
            },
            Record { slot: 2, ..fresh },
            Record { slot: 0, ..fresh },
        ] {
            assert_eq!(index.insert(invalid), Err(Failure::Records));
        }
        assert_eq!(index.abort_grant(2), Err(Failure::Records));
        assert_eq!(
            index.remove(Holder::Owner, id),
            Err(AdmissionError::WrongHolder)
        );
        assert_eq!(index.len(), 1);
        assert_eq!(index.free.len(), 7);
        assert_eq!(index.get(id).unwrap().bytes, 9);
        assert_eq!(index.find(owner, generation, 7), Some(id));
        assert_eq!(index.find(owner, generation, 8), None);
        assert!(index.get(ReservationId::from(fresh.id)).is_none());
        for slot in 1..8 {
            index
                .insert(Record {
                    slot,
                    id: row.id + slot as u64,
                    key: u32::try_from(slot).unwrap() + 7,
                    ..row
                })
                .unwrap();
        }
        assert_eq!(
            index.insert(Record {
                slot: 8,
                id: row.id + 8,
                key: 15,
                ..row
            }),
            Err(Failure::Full)
        );
        assert_eq!(index.len(), 8);
        assert!(index.free.is_empty());
        for i in 0..8_u32 {
            let current = ReservationId::from(row.id + u64::from(i));
            assert_eq!(index.find(owner, generation, 7 + i), Some(current));
            assert_eq!(index.get(current).unwrap().slot, i as usize);
            assert_eq!(index.remove(owner, current), Ok(true));
        }
        assert_eq!(index.len(), 0);
        assert!(index.free.iter().copied().eq(0..8));
    });
    assert_eq!(sample.allocations, 0);
    assert_eq!(ledger.usage().execution, layout(8).unwrap().get());
    assert!(ledger
        .acknowledge_release(1, Holder::Owner, index.retire())
        .unwrap());
}

#[path = "lookup/funding.rs"]
mod funding;
#[path = "lookup/oracle.rs"]
mod oracle;

#[path = "lookup/balances.rs"]
mod balances;

#[path = "lookup/overlap.rs"]
mod overlap;
#[path = "lookup/settle.rs"]
mod settle;
#[path = "lookup/takeover.rs"]
mod takeover;

#[path = "lookup/admission.rs"]
mod admission;
