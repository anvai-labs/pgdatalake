//! Recorded object I/O on a host-selected reactor.
use std::sync::Arc;

use tokio::runtime::{Builder, Runtime};

/// A runtime shared by a host and its recorded reads. Build once at service
/// startup. Blocking opens and pulls still run outside an entered runtime.
/// A current-thread driver progresses while a caller drives it. Hosts that
/// require background progress should supply a multi-thread builder.
#[derive(Clone, Debug)]
pub struct ReaderIoRuntime(Arc<Owner>);

#[derive(Debug)]
struct Owner {
    runtime: Option<Runtime>,
}

impl ReaderIoRuntime {
    /// Keep the host's scheduler and enable the socket and timer drivers
    /// needed for object requests, timeouts and cooperative cancellation.
    ///
    /// # Errors
    ///
    /// Returns the I/O error of the runtime's construction, for instance when
    /// the operating system refuses its I/O driver.
    ///
    /// # Panics
    ///
    /// Panics when the operating system refuses a worker thread of a
    /// multi-thread builder: the pinned tokio panics there and does not return
    /// the error.
    pub fn build(builder: &mut Builder) -> std::io::Result<Self> {
        let runtime = builder.enable_io().enable_time().build()?;
        Ok(Self(Arc::new(Owner {
            runtime: Some(runtime),
        })))
    }

    /// The host can run its own work on this same runtime. Drain that work
    /// before releasing the last owner. Shutdown does not join blocking jobs.
    ///
    /// # Panics
    ///
    /// Does not panic: the runtime is taken out only when the last owner is
    /// dropped, and then no `&self` exists.
    #[must_use]
    pub fn runtime(&self) -> &Runtime {
        self.0
            .runtime
            .as_ref()
            .expect("runtime present until final drop")
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        // The final reference can be released by an async host task.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
