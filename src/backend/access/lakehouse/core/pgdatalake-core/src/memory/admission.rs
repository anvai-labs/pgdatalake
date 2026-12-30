//! Admission accounting for explicitly tracked memory.
//!
//! The ledger serializes accounting transitions through a mutable reference.
//! The host supplies the owner epoch and authenticates release, backend exit
//! and recovery observations. A caller must acquire credit before allocating
//! and acknowledge a reservation only when its last allocation is free.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

/// A PostgreSQL process identity with its start time in host timestamp units.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BackendGeneration {
    pub pid: NonZeroU32,
    pub started_at: i64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Holder {
    Owner,
    Backend(BackendGeneration),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Class {
    Retention,
    Execution,
}

/// A reservation identifier scoped to one ledger. Identifiers survive an
/// owner change and are never reused within that ledger.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReservationId(u64);

impl From<u64> for ReservationId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl ReservationId {
    /// The identifier as the table and the wire carry it.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A backend's authenticated reconciliation of one booked reservation.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ReconciledReservation {
    pub backend: BackendGeneration,
    pub id: ReservationId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    total: u64,
    execution_reserve: u64,
}

impl Limits {
    /// Construct a limit and its execution reserve, in bytes. Zero total
    /// allows an empty ledger while refusing every new reservation.
    #[must_use]
    pub fn new(total: u64, execution_reserve: u64) -> Option<Self> {
        (execution_reserve <= total).then_some(Self {
            total,
            execution_reserve,
        })
    }

    const fn retention(self) -> u64 {
        self.total - self.execution_reserve
    }

    /// Free bytes under both the overall and retention caps, including
    /// after a reload that left outstanding debt.
    #[cfg(all(feature = "host-integration", target_os = "linux"))]
    pub(crate) fn retention_available(self, usage: Usage) -> u64 {
        self.total
            .saturating_sub(usage.total())
            .min(self.retention().saturating_sub(usage.retention))
    }

    /// The total in bytes.
    #[must_use]
    pub const fn total(self) -> u64 {
        self.total
    }

    /// The execution reserve in bytes.
    #[must_use]
    pub const fn execution_reserve(self) -> u64 {
        self.execution_reserve
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub retention: u64,
    pub execution: u64,
}

impl Usage {
    #[must_use]
    pub const fn total(self) -> u64 {
        self.retention + self.execution
    }

    fn class_mut(&mut self, class: Class) -> &mut u64 {
        match class {
            Class::Retention => &mut self.retention,
            Class::Execution => &mut self.execution,
        }
    }
}

/// The bytes already funded above each bound after a limit change.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Debt {
    pub total: u64,
    pub retention: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionError {
    StaleEpoch,
    Recovering,
    UnconfirmedReservation,
    BudgetExceeded,
    LedgerFull,
    IdentifierExhausted,
    WrongHolder,
    /// A book to restore does not describe a state this ledger could have
    /// reached: the table is unreadable and nothing may be admitted on it.
    Inconsistent,
}

struct Reservation {
    holder: Holder,
    class: Class,
    bytes: u64,
}

/// Bounded accounting state for owner and backend reservations. Execution
/// may borrow unused retention capacity. Retention leaves the execution
/// byte reserve and one reservation slot available.
pub struct AdmissionLedger {
    epoch: u64,
    limits: Limits,
    slots: NonZeroUsize,
    retention_slots: usize,
    recovering: bool,
    next_id: u64,
    funded: Usage,
    reservations: BTreeMap<ReservationId, Reservation>,
}

impl AdmissionLedger {
    #[must_use]
    pub fn new(epoch: u64, limits: Limits, slots: NonZeroUsize) -> Self {
        Self {
            epoch,
            limits,
            slots,
            retention_slots: 0,
            recovering: false,
            next_id: 0,
            funded: Usage::default(),
            reservations: BTreeMap::new(),
        }
    }

    /// Rebuild a ledger from the reservations an authoritative table
    /// committed, continuing the identifier sequence at `next_id`. Restored
    /// reservations are already charged in the supplied epoch.
    ///
    /// # Errors
    /// Fails when the book could not have been reached: an identifier at or
    /// past `next_id`, a duplicate identifier, more records than slots, or
    /// retention holding no record free for execution.
    pub fn restore(
        epoch: u64,
        limits: Limits,
        slots: NonZeroUsize,
        next_id: u64,
        reservations: impl IntoIterator<Item = (ReservationId, Holder, Class, NonZeroU64)>,
    ) -> Result<Self, AdmissionError> {
        let mut ledger = Self::new(epoch, limits, slots);
        let mut total = 0u64;
        for (id, holder, class, bytes) in reservations {
            if id.get() >= next_id
                || ledger.reservations.contains_key(&id)
                || ledger.reservations.len() == slots.get()
            {
                return Err(AdmissionError::Inconsistent);
            }
            ledger.reservations.insert(
                id,
                Reservation {
                    holder,
                    class,
                    bytes: bytes.get(),
                },
            );
            ledger.retention_slots += usize::from(class == Class::Retention);
            total = total
                .checked_add(bytes.get())
                .ok_or(AdmissionError::Inconsistent)?;
            *ledger.funded.class_mut(class) += bytes.get();
        }
        if ledger.retention_slots == slots.get() {
            return Err(AdmissionError::Inconsistent);
        }
        ledger.next_id = next_id;
        Ok(ledger)
    }

    #[must_use]
    pub const fn usage(&self) -> Usage {
        self.funded
    }

    /// The records booked now, the unit the table's slot limit bounds.
    #[must_use]
    pub fn records(&self) -> usize {
        self.reservations.len()
    }

    /// Whether grants are frozen pending reconciliation with each booked
    /// backend.
    #[must_use]
    pub const fn recovering(&self) -> bool {
        self.recovering
    }

    #[must_use]
    pub const fn debt(&self) -> Debt {
        Debt {
            total: self.funded.total().saturating_sub(self.limits.total),
            retention: self
                .funded
                .retention
                .saturating_sub(self.limits.retention()),
        }
    }

    fn check_epoch(&self, epoch: u64) -> Result<(), AdmissionError> {
        if self.epoch == epoch {
            Ok(())
        } else {
            Err(AdmissionError::StaleEpoch)
        }
    }

    /// Fund an allocation or a backend grant before the holder spends it.
    /// Copies held by different processes require separate reservations.
    ///
    /// # Errors
    /// Fails on a stale epoch, during recovery, after the slot or budget
    /// limit is reached, or when no reservation identifiers remain.
    pub fn reserve(
        &mut self,
        epoch: u64,
        holder: Holder,
        class: Class,
        bytes: NonZeroU64,
    ) -> Result<ReservationId, AdmissionError> {
        self.check_epoch(epoch)?;
        if self.recovering {
            return Err(AdmissionError::Recovering);
        }
        if self.reservations.len() == self.slots.get()
            || (class == Class::Retention && self.retention_slots == self.slots.get() - 1)
        {
            return Err(AdmissionError::LedgerFull);
        }

        let bytes = bytes.get();
        if self
            .funded
            .total()
            .checked_add(bytes)
            .is_none_or(|total| total > self.limits.total)
        {
            return Err(AdmissionError::BudgetExceeded);
        }
        let mut next = self.funded;
        *next.class_mut(class) += bytes;
        if next.retention > self.limits.retention() {
            return Err(AdmissionError::BudgetExceeded);
        }

        let id = ReservationId(self.next_id);
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or(AdmissionError::IdentifierExhausted)?;
        self.reservations.insert(
            id,
            Reservation {
                holder,
                class,
                bytes,
            },
        );
        self.retention_slots += usize::from(class == Class::Retention);
        self.funded = next;
        Ok(id)
    }

    /// Process an authenticated acknowledgement that the reservation's
    /// allocations have all been released. A repeated receipt is a no-op.
    ///
    /// # Errors
    /// Fails on a stale epoch or a receipt from a different holder.
    pub fn acknowledge_release(
        &mut self,
        epoch: u64,
        holder: Holder,
        id: ReservationId,
    ) -> Result<bool, AdmissionError> {
        self.check_epoch(epoch)?;
        let std::collections::btree_map::Entry::Occupied(entry) = self.reservations.entry(id)
        else {
            return Ok(false);
        };
        if entry.get().holder != holder {
            return Err(AdmissionError::WrongHolder);
        }
        let reservation = entry.remove();
        self.retention_slots -= usize::from(reservation.class == Class::Retention);
        *self.funded.class_mut(reservation.class) -= reservation.bytes;
        Ok(true)
    }

    /// Recover reservations after the host confirms the exact process
    /// generation has exited. A timeout alone supplies no such observation.
    ///
    /// # Errors
    /// Fails on a stale epoch.
    pub fn confirm_exit(
        &mut self,
        epoch: u64,
        backend: BackendGeneration,
    ) -> Result<Usage, AdmissionError> {
        self.check_epoch(epoch)?;
        let mut released = Usage::default();
        let mut released_slots = 0;
        self.reservations.retain(|_, reservation| {
            if reservation.holder == Holder::Backend(backend) {
                *released.class_mut(reservation.class) += reservation.bytes;
                released_slots += usize::from(reservation.class == Class::Retention);
                false
            } else {
                true
            }
        });
        self.retention_slots -= released_slots;
        self.funded.retention -= released.retention;
        self.funded.execution -= released.execution;
        Ok(released)
    }

    /// Apply new limits without reclaiming existing reservations.
    ///
    /// # Errors
    /// Fails on a stale epoch.
    pub fn set_limits(&mut self, epoch: u64, limits: Limits) -> Result<(), AdmissionError> {
        self.check_epoch(epoch)?;
        self.limits = limits;
        Ok(())
    }

    /// Adopt a newer owner epoch and freeze new grants. Existing credit and
    /// reservation identifiers remain booked while ownership is reconciled.
    ///
    /// # Errors
    /// Fails when the proposed epoch does not exceed the current epoch.
    pub fn begin_recovery(&mut self, epoch: u64) -> Result<(), AdmissionError> {
        if epoch <= self.epoch {
            return Err(AdmissionError::StaleEpoch);
        }
        self.epoch = epoch;
        self.recovering = true;
        Ok(())
    }

    /// Allow grants again after each still-booked backend reservation has
    /// been reconciled with its exact holder and identifier. The ledger
    /// keeps those reservations and owner credit. The host acknowledges
    /// releases or confirmed exits separately.
    ///
    /// # Errors
    /// Fails on a stale epoch or an unconfirmed booked reservation.
    pub fn finish_recovery(
        &mut self,
        epoch: u64,
        confirmed: &[ReconciledReservation],
    ) -> Result<(), AdmissionError> {
        self.check_epoch(epoch)?;
        if self.recovering {
            let reconciled: BTreeSet<_> = confirmed.iter().copied().collect();
            for (&id, reservation) in &self.reservations {
                if matches!(reservation.holder, Holder::Backend(backend)
                    if !reconciled.contains(&ReconciledReservation { backend, id }))
                {
                    return Err(AdmissionError::UnconfirmedReservation);
                }
            }
            self.recovering = false;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "admission_tests.rs"]
mod tests;
