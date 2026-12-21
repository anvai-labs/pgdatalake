//! Process-local admission at the range boundary. No object identity or
//! grant is stored here. A reservation covers one operation until its
//! body is collected or its future is dropped.
use crate::storage::StorageError;
use std::sync::{Arc, Mutex};
use tokio::sync::{Semaphore, SemaphorePermit};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RangeStats {
    /// Operations admitted, including failures. A provider can retry within one.
    pub admitted: u64,
    pub active_requests: usize,
    pub active_bytes: usize,
    pub peak_requests: usize,
    pub peak_bytes: usize,
}

#[derive(Debug)]
struct Pool {
    slots: Semaphore,
    bytes: Semaphore,
    max_bytes: usize,
    stats: Mutex<RangeStats>,
}

/// Shared limit on active range operations and their requested body lengths.
/// Separate from decoded output, file admission and resident cache bytes.
#[derive(Clone, Debug)]
pub struct RangeAdmission(Arc<Pool>);

impl RangeAdmission {
    /// Both dimensions must be positive and fit the runtime. A range length
    /// is acquired in a single weighted semaphore operation.
    #[must_use]
    pub fn new(max_requests: usize, max_bytes: usize) -> Option<Self> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&max_requests)
            || !(1..=Semaphore::MAX_PERMITS.min(u32::MAX as usize)).contains(&max_bytes)
        {
            return None;
        }
        Some(Self(Arc::new(Pool {
            slots: Semaphore::new(max_requests),
            bytes: Semaphore::new(max_bytes),
            max_bytes,
            stats: Mutex::default(),
        })))
    }

    #[must_use]
    pub fn stats(&self) -> RangeStats {
        *self
            .0
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn max_bytes(&self) -> u64 {
        self.0.max_bytes as u64
    }

    pub(crate) async fn acquire(&self, len: u64) -> Result<RangePermit<'_>, StorageError> {
        if len > self.max_bytes() {
            return Err(StorageError::Config(
                "range exceeds the parent byte limit".into(),
            ));
        }
        // Always acquire in this order. Neither semaphore is held while
        // waiting for a child operation. Partial acquisitions drop on cancel.
        let slots = self
            .0
            .slots
            .acquire()
            .await
            .map_err(|_| StorageError::ReadInterrupted)?;
        let bytes = self
            .0
            .bytes
            .acquire_many(len as u32)
            .await
            .map_err(|_| StorageError::ReadInterrupted)?;
        let mut stats = self
            .0
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stats.admitted = stats.admitted.saturating_add(1);
        stats.active_requests += 1;
        stats.active_bytes += len as usize;
        stats.peak_requests = stats.peak_requests.max(stats.active_requests);
        stats.peak_bytes = stats.peak_bytes.max(stats.active_bytes);
        Ok(RangePermit {
            _slots: slots,
            _bytes: bytes,
            stats: &self.0.stats,
            len: len as usize,
        })
    }
}

pub(crate) struct RangePermit<'a> {
    _slots: SemaphorePermit<'a>,
    _bytes: SemaphorePermit<'a>,
    stats: &'a Mutex<RangeStats>,
    len: usize,
}

impl Drop for RangePermit<'_> {
    fn drop(&mut self) {
        // Update before waking waiters so peak counts cannot double charge.
        let mut stats = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stats.active_requests -= 1;
        stats.active_bytes -= self.len;
    }
}
