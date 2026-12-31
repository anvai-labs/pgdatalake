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

impl Gate {
    fn route(
        &mut self,
        epoch: u64,
        holder: Holder,
        bytes: NonZeroU64,
        request: Request,
    ) -> Result<ReservationId, HostError> {
        self.check(epoch).map_err(HostError::Ledger)?;
        let (class, key) = match request {
            Request::Ordinary(class, key) => (class, key),
            Request::Drain => (Class::Execution, DRAIN_KEY),
        };
        // The sorted entry already identifies the row. A replay consumes
        // neither a fresh record nor new credit, even under debt.
        let identity = (holder, self.generation_of(holder), key);
        if let Ok(pos) = self.index.replay(identity) {
            let row = self.index.rows[self.index.by_key[pos]];
            // The host compares only size for a drain. A direct caller
            // using its reserved key for ordinary credit can alias it.
            let wrong_class = matches!(request, Request::Ordinary(..)) && row.class != class;
            if wrong_class || row.bytes != bytes.get() {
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
