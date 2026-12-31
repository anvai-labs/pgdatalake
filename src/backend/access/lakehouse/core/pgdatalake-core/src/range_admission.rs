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
        // `new` keeps the limit, and so `len`, within `u32`.
        let weight = u32::try_from(len)
            .map_err(|_| StorageError::Config("range exceeds the parent byte limit".into()))?;
        let held = crate::num::addressable(len, "range length")?;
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
            .acquire_many(weight)
            .await
            .map_err(|_| StorageError::ReadInterrupted)?;
        let mut stats = self
            .0
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stats.admitted = stats.admitted.saturating_add(1);
        stats.active_requests += 1;
        stats.active_bytes += held;
        stats.peak_requests = stats.peak_requests.max(stats.active_requests);
        stats.peak_bytes = stats.peak_bytes.max(stats.active_bytes);
        Ok(RangePermit {
            _slots: slots,
            _bytes: bytes,
            stats: &self.0.stats,
            len: held,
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

#[cfg(test)]
mod tests {
    use super::{RangeAdmission, RangeStats};
    use futures_util::FutureExt;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};

    #[derive(Default)]
    struct Signal(AtomicBool);

    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn queued<F: Future>(operation: F) -> (Pin<Box<F>>, Arc<Signal>) {
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(signal.clone());
        let mut operation = Box::pin(operation);
        assert!(operation
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        (operation, signal)
    }

    #[test]
    fn dropping_a_range_waiter_passes_capacity_to_its_queued_successor() {
        // With one slot both wait for a slot. With three slots both wait
        // for bytes: the first waiter already holds the three free bytes.
        for slots in [1, 3] {
            for after_wake in [false, true] {
                let pool = RangeAdmission::new(slots, 8).unwrap();
                let mut held = Some(pool.acquire(5).now_or_never().unwrap().unwrap());
                let (cancelled, first) = queued(pool.acquire(8));
                assert_eq!(
                    pool.0.bytes.available_permits(),
                    if slots == 1 { 3 } else { 0 }
                );
                let (next, second) = queued(pool.acquire(3));

                if after_wake {
                    drop(held.take());
                }
                assert_eq!(first.0.load(Ordering::Relaxed), after_wake);
                assert!(!second.0.load(Ordering::Relaxed));
                // Cancel before the first waiter can poll again.
                drop(cancelled);
                if slots == 1 && !after_wake {
                    assert!(!second.0.load(Ordering::Relaxed));
                    drop(held.take());
                }
                assert!(second.0.load(Ordering::Relaxed), "successor not woken");

                // Even an assigned permit is not an admission until polled.
                let active = usize::from(held.is_some());
                assert_eq!(
                    pool.stats(),
                    RangeStats {
                        admitted: 1,
                        active_requests: active,
                        active_bytes: active * 5,
                        peak_requests: 1,
                        peak_bytes: 5,
                    }
                );
                let permit = next.now_or_never().unwrap().unwrap();
                let running = pool.stats();
                assert_eq!(running.active_requests, active + 1);
                assert_eq!(running.active_bytes, active * 5 + 3);
                drop((held, permit));
                assert_eq!(
                    pool.stats(),
                    RangeStats {
                        admitted: 2,
                        peak_requests: active + 1,
                        peak_bytes: 5 + active * 3,
                        ..RangeStats::default()
                    }
                );
                assert_eq!(pool.0.slots.available_permits(), slots);
                assert_eq!(pool.0.bytes.available_permits(), 8);
            }
        }
    }
}
