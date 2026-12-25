//! Execution credit for raw Parquet buffers. An open reserves one demand
//! window. Independent or overlapping reads debit it before allocation;
//! larger requests get their own exact credit. Bytes carries each receipt
//! through slices, decoder handoff, and early cancellation.

use crate::memory::front::{self, ExecutionPermit, MINIMUM_WINDOW};
use crate::storage::{ReadInterrupt, StorageError};
use bytes::Bytes;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

#[derive(Debug)]
pub(crate) struct ReadBudget {
    available: AtomicU64,
    _permit: ExecutionPermit,
}

impl ReadBudget {
    #[cfg(test)]
    pub(crate) fn for_test(bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            available: AtomicU64::new(bytes),
            _permit: ExecutionPermit::take(0).unwrap(),
        })
    }

    #[cfg(test)]
    pub(crate) fn free(&self) -> u64 {
        self.available.load(Ordering::Relaxed)
    }

    pub(crate) fn start(
        interrupt: Option<&ReadInterrupt>,
    ) -> Result<Option<Arc<Self>>, StorageError> {
        if !front::enabled() {
            return Ok(None);
        }
        if let Some(interrupt) = interrupt {
            interrupt.check()?;
        }
        Self::reserve(MINIMUM_WINDOW).map(Some)
    }

    /// One enclosing reservation funds all outstanding local debits.
    pub(crate) fn reserve(bytes: u64) -> Result<Arc<Self>, StorageError> {
        Ok(Arc::new(Self {
            available: AtomicU64::new(bytes),
            _permit: ExecutionPermit::take(bytes)?,
        }))
    }

    /// Optional assembly must fit its destination inside the existing
    /// window. Never ask the owner for credit just to keep a prefix alive.
    pub(crate) fn claim_local(self: &Arc<Self>, bytes: u64) -> Option<BufferPermit> {
        Some(BufferPermit {
            _debit: Some(self.debit(bytes)?),
            _extra: None,
        })
    }

    /// All or nothing. The counter publishes no data other than availability.
    pub(super) fn debit(self: &Arc<Self>, bytes: u64) -> Option<WindowDebit> {
        self.available
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
                free.checked_sub(bytes)
            })
            .ok()?;
        Some(WindowDebit {
            budget: Arc::clone(self),
            bytes,
        })
    }

    pub(crate) fn claim(self: &Arc<Self>, bytes: u64) -> Result<BufferPermit, StorageError> {
        let free = self
            .available
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |free| {
                Some(free.saturating_sub(bytes))
            })
            .expect("a debit always has a result");
        let from_window = free.min(bytes);
        let debit = WindowDebit {
            budget: Arc::clone(self),
            bytes: from_window,
        };
        let extra = if bytes > from_window {
            Some(ExecutionPermit::take(bytes - from_window)?)
        } else {
            None
        };
        Ok(BufferPermit {
            _debit: Some(debit),
            _extra: extra,
        })
    }
}

pub(crate) struct BufferPermit {
    _debit: Option<WindowDebit>,
    _extra: Option<ExecutionPermit>,
}

impl BufferPermit {
    pub(crate) fn exact(bytes: u64) -> Result<Self, StorageError> {
        Ok(Self {
            _debit: None,
            _extra: Some(ExecutionPermit::take(bytes)?),
        })
    }

    pub(crate) fn into_bytes(self, bytes: Vec<u8>) -> Bytes {
        Bytes::from_owner(FundedBuffer {
            bytes,
            _permit: self,
        })
    }
}

#[derive(Debug)]
pub(crate) struct WindowDebit {
    budget: Arc<ReadBudget>,
    bytes: u64,
}

impl Drop for WindowDebit {
    fn drop(&mut self) {
        self.budget
            .available
            .fetch_add(self.bytes, Ordering::Relaxed);
    }
}

/// Charge optional read-ahead (including the socket tier byte) before
/// fetching. Only a refused reservation permits falling back to demand I/O.
pub(crate) fn retain_projection(
    length: u64,
    read: impl FnOnce() -> Result<Vec<u8>, StorageError>,
) -> Result<Option<Bytes>, StorageError> {
    let front::Credit::Granted(id) = front::acquire(length.saturating_add(1)) else {
        return Ok(None);
    };
    let permit = front::ReleaseOnDrop::new(id);
    Ok(Some(Bytes::from_owner(FundedBuffer {
        bytes: read()?,
        _permit: permit,
    })))
}

struct FundedBuffer<P> {
    bytes: Vec<u8>,
    _permit: P,
}

impl<P> AsRef<[u8]> for FundedBuffer<P> {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
