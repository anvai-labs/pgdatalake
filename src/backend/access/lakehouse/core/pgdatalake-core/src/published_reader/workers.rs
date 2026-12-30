//! Optional host dispatch for blocking recorded reads (06h F6).
//!
//! The host supplies and joins the threads. A reserved stream can wait for
//! its consumer without preventing another member of its group from starting.
//! Queueing behind such a stream would make that guarantee impossible.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use tokio::sync::oneshot;

use super::ReadCancellation;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerError {
    InvalidWidth,
    Busy,
    Closed,
    WrongThread,
    Cancelled,
    Panicked,
}

impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidWidth => "a worker group needs at least one worker",
            Self::Busy => "insufficient reserved reader workers",
            Self::Closed => "reader workers closed",
            Self::WrongThread => "reader worker needs a dedicated synchronous thread",
            Self::Cancelled => "reader job cancelled",
            Self::Panicked => "reader job panicked",
        })
    }
}

impl std::error::Error for WorkerError {}

enum Phase {
    Idle,
    Reserved,
    Assigned(ReadCancellation, Box<dyn FnOnce() + Send>),
    Running(ReadCancellation),
}

struct Worker {
    wake: Arc<Condvar>,
    phase: Phase,
}

#[derive(Default)]
struct State {
    closed: bool,
    // Every index belongs to one serving thread until shutdown.
    workers: Vec<Worker>,
}

/// One owner per host scheduling domain. No implicit threads or task queue.
/// Call [`Self::close`] explicitly before joining the serving threads.
#[derive(Clone, Default)]
pub struct ReaderWorkers(Arc<Mutex<State>>);

impl ReaderWorkers {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Register the current thread and serve jobs until shutdown. Use a
    /// dedicated, clean Rust thread. No PostgreSQL or Python callbacks.
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::WrongThread` when called inside an entered Tokio
    /// runtime or on a memory helper thread, and `WorkerError::Closed` when the
    /// pool was already shut down. A shutdown while serving is `Ok`.
    pub fn serve(&self) -> Result<(), WorkerError> {
        super::require_blocking_thread().map_err(|_| WorkerError::WrongThread)?;
        #[cfg(feature = "host-integration")]
        if crate::memory::front::on_helper() {
            return Err(WorkerError::WrongThread);
        }

        let wake = Arc::new(Condvar::new());
        let mut state = self.lock();
        if state.closed {
            return Err(WorkerError::Closed);
        }
        let index = state.workers.len();
        state.workers.push(Worker {
            wake: wake.clone(),
            phase: Phase::Idle,
        });
        loop {
            let phase = &mut state.workers[index].phase;
            if let Phase::Assigned(token, _) = phase {
                let running = Phase::Running(token.clone());
                let Phase::Assigned(_, run) = std::mem::replace(phase, running) else {
                    unreachable!()
                };
                drop(state);
                // Unwinding drops the sender. The receiver reports Panicked.
                // No grant, result destructor or waker runs under our lock.
                if let Err(payload) = catch_unwind(AssertUnwindSafe(run)) {
                    // panic_any can carry a destructor that itself panics.
                    // Drop the original outside the lock. Only leak a second
                    // payload, whose destructor could repeat this indefinitely.
                    if let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                        std::mem::forget(second);
                    }
                }
                state = self.lock();
                state.workers[index].phase = Phase::Idle;
            } else if state.closed {
                return Ok(());
            } else {
                state = wake
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }

    /// Snapshot for diagnostics. Only a reservation promises capacity.
    #[must_use]
    pub fn available(&self) -> usize {
        let state = self.lock();
        if state.closed {
            return 0;
        }
        state
            .workers
            .iter()
            .filter(|w| matches!(w.phase, Phase::Idle))
            .count()
    }

    /// Reserve all simultaneously live inputs together or change nothing.
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::InvalidWidth` when `count` is zero,
    /// `WorkerError::Closed` after shutdown, and `WorkerError::Busy` when fewer
    /// than `count` workers are idle.
    pub fn try_reserve(&self, count: usize) -> Result<WorkerReservation, WorkerError> {
        if count == 0 {
            return Err(WorkerError::InvalidWidth);
        }
        let mut state = self.lock();
        if state.closed {
            return Err(WorkerError::Closed);
        }
        let idle = state
            .workers
            .iter()
            .enumerate()
            .filter_map(|(i, w)| matches!(w.phase, Phase::Idle).then_some(i))
            .take(count);
        // Prove the width before allocating any slots. The lock keeps
        // both passes on the same workers, even across concurrent closes.
        if count > state.workers.len() || idle.clone().count() != count {
            return Err(WorkerError::Busy);
        }
        let mut slots = Vec::with_capacity(count);
        slots.extend(idle);
        for &i in &slots {
            state.workers[i].phase = Phase::Reserved;
        }
        Ok(WorkerReservation {
            owner: self.clone(),
            slots,
        })
    }

    /// Stop admission and signal every accepted job. Jobs must observe
    /// cancellation during their own waits. This method never joins.
    pub fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        for worker in &state.workers {
            match &worker.phase {
                Phase::Running(token) | Phase::Assigned(token, _) => token.cancel(),
                Phase::Idle | Phase::Reserved => {}
            }
            worker.wake.notify_one();
        }
    }
}

/// Exclusive workers. Dropping the reservation releases any unused ones.
pub struct WorkerReservation {
    owner: ReaderWorkers,
    slots: Vec<usize>,
}

impl WorkerReservation {
    /// Workers still held, one per job that can be spawned.
    #[must_use]
    pub fn width(&self) -> usize {
        self.slots.len()
    }

    /// Move one owned job to one reserved worker. Pass a fresh token for
    /// each attempt and use a clone in the read and any host-side waits.
    /// Open and drop the borrowed stream within the job. Keep the returned
    /// completion alive until the job ends or cancellation is intended.
    /// The job's captures are dropped before its result is available.
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::Closed` after shutdown, and `WorkerError::Busy`
    /// when every worker of this reservation already has a job.
    pub fn spawn<T: Send + 'static>(
        &mut self,
        token: ReadCancellation,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Result<ReaderCompletion<T>, WorkerError> {
        let mut state = self.owner.lock();
        if state.closed {
            return Err(WorkerError::Closed);
        }
        let index = self.slots.pop().ok_or(WorkerError::Busy)?;
        let worker = &mut state.workers[index];
        let (send, result) = oneshot::channel();
        let signal = token.clone();
        let run = move || {
            let value = if signal.is_cancelled() {
                // As after a run, what the job owned goes before the result.
                drop(work);
                Err(WorkerError::Cancelled)
            } else {
                let output = work();
                if signal.is_cancelled() {
                    Err(WorkerError::Cancelled)
                } else {
                    Ok(output)
                }
            };
            let _ = send.send(value);
        };
        worker.phase = Phase::Assigned(token.clone(), Box::new(run));
        worker.wake.notify_one();
        Ok(ReaderCompletion { token, result })
    }
}

impl Drop for WorkerReservation {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        for &i in &self.slots {
            state.workers[i].phase = Phase::Idle;
        }
    }
}

/// One result, independent of the worker's lifecycle. Drop requests
/// cancellation while a job is pending. Shutdown still requires a join.
#[must_use]
pub struct ReaderCompletion<T> {
    token: ReadCancellation,
    result: oneshot::Receiver<Result<T, WorkerError>>,
}

impl<T> ReaderCompletion<T> {
    pub fn cancel(&self) {
        self.token.cancel();
    }

    /// Wait for the job outcome. A read's own Result is returned inside Ok.
    ///
    /// # Errors
    ///
    /// Returns `WorkerError::Cancelled` when the token was cancelled before or
    /// during the job, and `WorkerError::Panicked` when the job panicked or its
    /// worker went away without a result.
    pub async fn finish(mut self) -> Result<T, WorkerError> {
        (&mut self.result)
            .await
            .unwrap_or(Err(WorkerError::Panicked))
    }
}

impl<T> Drop for ReaderCompletion<T> {
    fn drop(&mut self) {
        if !self.result.is_terminated() && self.result.is_empty() {
            self.cancel();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
