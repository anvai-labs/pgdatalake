//! Host decisions for an attached, unfenced book. The host still owns
//! counters, publication, reclamation and handling lost replies.
use super::*;
use crate::memory::host::{HostError, DRAIN_KEY};

#[derive(Clone, Copy, Debug)]
enum Request {
    Ordinary(Class, u32),
    Drain,
}

impl Request {
    // Count every occupied record against the relevant ceiling. Even
    // a one-slot table keeps its last record available to the drain.
    fn record_limit(self, slots: usize) -> usize {
        match self {
            Self::Ordinary(Class::Retention, _) => {
                (slots - 1).saturating_sub((slots / 16).clamp(1, 32))
            }
            Self::Ordinary(Class::Execution, _) => slots - 1,
            Self::Drain => slots,
        }
    }
}

// Own the gate while enforcing key separation. A reopened execution row
// cannot tell a real drain from an ordinary reservation with the same
// key. Use the validated next ID to recognize only our own new drains.
struct Separated {
    gate: Gate,
    first_id: u64,
}

impl Separated {
    fn new(gate: Gate) -> Self {
        Self {
            first_id: gate.next_id,
            gate,
        }
    }

    fn route(
        &mut self,
        epoch: u64,
        holder: Holder,
        bytes: NonZeroU64,
        request: Request,
    ) -> Result<ReservationId, HostError> {
        self.gate
            .decide(epoch, holder, bytes, request, Some(self.first_id))
    }
}

impl Gate {
    fn route(
        &mut self,
        epoch: u64,
        holder: Holder,
        bytes: NonZeroU64,
        request: Request,
    ) -> Result<ReservationId, HostError> {
        self.decide(epoch, holder, bytes, request, None)
    }

    fn decide(
        &mut self,
        epoch: u64,
        holder: Holder,
        bytes: NonZeroU64,
        request: Request,
        separated_since: Option<u64>,
    ) -> Result<ReservationId, HostError> {
        self.check(epoch).map_err(HostError::Ledger)?;
        let (class, key) = match request {
            Request::Ordinary(_, DRAIN_KEY) if separated_since.is_some() => {
                return Err(HostError::ReplayMismatch);
            }
            Request::Ordinary(class, key) => (class, key),
            Request::Drain => (Class::Execution, DRAIN_KEY),
        };
        // The sorted entry already identifies the row. A replay consumes
        // neither a fresh record nor new credit, even under debt.
        let identity = (holder, self.generation_of(holder), key);
        if let Ok(pos) = self.index.replay(identity) {
            let row = self.index.rows[self.index.by_key[pos]];
            // The raw host checks only size for a drain. Under separation,
            // keep every earlier sentinel row charged until settlement.
            let conflict = match request {
                Request::Ordinary(..) => row.class != class,
                Request::Drain => {
                    separated_since.is_some_and(|first| row.id < first || row.class != class)
                }
            };
            if conflict || row.bytes != bytes.get() {
                return Err(HostError::ReplayMismatch);
            }
            return Ok(ReservationId::from(row.id));
        }
        if self.records() >= request.record_limit(self.index.rows.len()) {
            return Err(HostError::Ledger(AdmissionError::LedgerFull));
        }
        self.reserve(epoch, holder, class, bytes, key)
            .map_err(HostError::Ledger)
    }
}

#[path = "routing/parity.rs"]
mod parity;

#[path = "routing/separation.rs"]
mod separation;
