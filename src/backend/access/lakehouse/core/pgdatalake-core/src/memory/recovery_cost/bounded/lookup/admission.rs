//! A test-only shadow for the ledger's fresh admissions. The host
//! supplies an initialized, validated table and a resolved owner.
//! Replay lookup and host-specific drain limits precede this boundary.
use super::*;
use crate::memory::admission::ReconciledReservation;
use crate::memory::host::tests::{plain, Host};

struct Gate {
    index: Lookup,
    own: BackendGeneration,
    next_id: u64,
    limits: Limits,
    epoch: u64,
    frozen: bool,
}

impl Gate {
    fn open(
        image: &[u8],
        slots: usize,
        epoch: u64,
        limits: Limits,
        own: BackendGeneration,
        funding: &mut AdmissionLedger,
    ) -> Result<Self, Failure> {
        let index = Lookup::open(image, slots, funding, Holder::Owner)?;
        Ok(Self {
            index,
            own,
            next_id: u64_at(image, O_NEXT_ID),
            limits,
            epoch,
            frozen: false,
        })
    }

    fn records(&self) -> usize {
        self.index.len()
    }
    fn usage(&self) -> Usage {
        self.index.usage
    }
    fn debt(&self) -> Debt {
        self.index.debt(self.limits)
    }
    fn recovering(&self) -> bool {
        self.frozen
    }
    fn retire(self) -> ReservationId {
        self.index.retire()
    }

    fn check(&self, epoch: u64) -> Result<(), AdmissionError> {
        if self.epoch != epoch {
            return Err(AdmissionError::StaleEpoch);
        }
        Ok(())
    }

    fn set_limits(&mut self, epoch: u64, limits: Limits) -> Result<(), AdmissionError> {
        self.check(epoch)?;
        self.limits = limits;
        Ok(())
    }

    fn generation_of(&self, holder: Holder) -> BackendGeneration {
        match holder {
            Holder::Owner => self.own,
            Holder::Backend(generation) => generation,
        }
    }

    fn reserve(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
        key: u32,
    ) -> Result<ReservationId, AdmissionError> {
        self.check(epoch)?;
        if self.frozen {
            return Err(AdmissionError::Recovering);
        }
        let &slot = self.index.free.front().ok_or(AdmissionError::LedgerFull)?;
        if class == Class::Retention && self.index.retention_slots == self.index.rows.len() - 1 {
            return Err(AdmissionError::LedgerFull);
        }
        let amount = bytes.get();
        let retained = if class == Class::Retention { amount } else { 0 };
        // An outstanding retention debt also blocks new execution.
        let usage = self.usage();
        if amount > self.limits.total().saturating_sub(usage.total())
            || usage.retention.saturating_add(retained)
                > self.limits.total() - self.limits.execution_reserve()
        {
            return Err(AdmissionError::BudgetExceeded);
        }
        let next = self
            .next_id
            .checked_add(1)
            .ok_or(AdmissionError::IdentifierExhausted)?;
        let row = Record {
            slot,
            id: self.next_id,
            bytes: amount,
            class,
            state: STATE_FUNDED,
            holder,
            generation: Some(self.generation_of(holder)),
            key,
        };
        self.index
            .insert(row)
            .map_err(|_| AdmissionError::Inconsistent)?;
        self.next_id = next;
        Ok(ReservationId::from(row.id))
    }

    fn acknowledge_release(
        &mut self,
        epoch: u64,
        holder: Holder,
        id: ReservationId,
    ) -> Result<bool, AdmissionError> {
        self.check(epoch)?;
        self.index.remove(holder, id)
    }

    fn begin_recovery(&mut self, epoch: u64) -> Result<(), AdmissionError> {
        if epoch <= self.epoch {
            return Err(AdmissionError::StaleEpoch);
        }
        self.epoch = epoch;
        self.frozen = true;
        Ok(())
    }

    fn finish_recovery(
        &mut self,
        epoch: u64,
        confirmed: &[ReconciledReservation],
    ) -> Result<(), AdmissionError> {
        self.check(epoch)?;
        if !self.frozen {
            return Ok(());
        }
        // During this exclusive operation there is one spare queue
        // position per booked row. Index flags by sorted ID position.
        let start = self.index.free.len();
        self.index.free.resize(self.index.rows.len(), 0);
        for receipt in confirmed {
            if let Ok(pos) = self.index.position(receipt.id.get()) {
                let slot = self.index.by_id[pos];
                if self.index.rows[slot].holder == Holder::Backend(receipt.backend) {
                    self.index.free[start + pos] = 1;
                }
            }
        }
        let ready = self.index.by_id.iter().enumerate().all(|(pos, &slot)| {
            self.index.rows[slot].holder == Holder::Owner || self.index.free[start + pos] == 1
        });
        self.index.free.truncate(start);
        if !ready {
            return Err(AdmissionError::UnconfirmedReservation);
        }
        self.frozen = false;
        Ok(())
    }
}

fn empty(slots: usize, next: u64) -> (Vec<u8>, BackendGeneration) {
    let mut image = vec![0; table_bytes(slots).unwrap()];
    let own = Host::attach_with(
        &mut image,
        1,
        limits(1024, 0),
        NonZeroUsize::new(slots).unwrap(),
        plain,
        |_| Liveness::Unknown,
    )
    .unwrap()
    .owner_generation;
    crate::memory::host::put_u64(&mut image, O_NEXT_ID, next);
    (image, own)
}

#[test]
fn a_frozen_book_reopens_without_a_second_membership_set() {
    let holder = backend(31, 500);
    let mut actual = AdmissionLedger::new(1, limits(12, 0), NonZeroUsize::new(8).unwrap());
    let id = actual
        .reserve(1, Holder::Backend(holder), Class::Retention, sized(4))
        .unwrap();
    actual.begin_recovery(2).unwrap();
    let confirmations = [ReconciledReservation {
        backend: holder,
        id,
    }];
    let (result, sample) = measure(|| actual.finish_recovery(2, &confirmations));
    assert_eq!(result, Ok(()));
    assert!(sample.allocations > 0);
    let (image, own) = empty(8, 0);
    let mut funding = AdmissionLedger::new(
        1,
        limits(layout(8).unwrap().get(), 0),
        NonZeroUsize::new(1).unwrap(),
    );
    let mut gate = Gate::open(&image, 8, 1, limits(12, 0), own, &mut funding).unwrap();
    assert_eq!(
        gate.reserve(1, Holder::Backend(holder), Class::Retention, sized(4), 1),
        Ok(id)
    );
    gate.begin_recovery(2).unwrap();
    let (answer, bounded) = measure(|| gate.finish_recovery(2, &confirmations));
    assert_eq!(answer, result);
    assert_eq!(bounded.allocations, 0);
    assert_eq!(gate.usage(), actual.usage());
    assert_eq!(gate.recovering(), actual.recovering());
    assert!(funding
        .acknowledge_release(1, Holder::Owner, gate.retire())
        .unwrap());
}

#[path = "admission/freeze.rs"]
mod freeze;
#[path = "admission/pressure.rs"]
mod pressure;

#[path = "admission/restart.rs"]
mod restart;

#[path = "admission/routing.rs"]
mod routing;
