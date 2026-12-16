//! A backend's front-end of the tracked budget (memory plan M1): credit
//! taken from the owner before a cache allocates, and returned as the
//! cache's entries die. A request asks for exactly what the allocation
//! needs, in its own class: a grant always covers the whole entry, and
//! retention never draws on execution credit.
//!
//! Whether the budget is enabled is the server's word, carried apart from
//! the owner's address. Enabled, nothing is retained without a grant: a
//! lost owner, a fenced table or a refusal
//! all decline that optional retention, and the backend never falls back
//! to its own cap. Not enabled, the caches keep their caps, as before the
//! budget existed. A release that no owner acknowledged, or that the owner
//! could not yet apply, stays pending and is sent again, to the current
//! owner, until one completes it.

#[cfg(feature = "host-integration")]
use crate::reuse::ranges::instance::{owner_client, Budget, Client, GrantClass, ReleaseOutcome};

#[cfg(feature = "host-integration")]
type ReleaseQueue = std::sync::Arc<std::sync::Mutex<Vec<u64>>>;

#[cfg(feature = "host-integration")]
thread_local! {
    static PENDING: ReleaseQueue = std::sync::Arc::default();
    static STATE: std::cell::Cell<State> = const { std::cell::Cell::new(State::Unknown) };
    /// The server's word that the budget is on, kept apart from the owner's
    /// address: an enabled budget with no owner declines retention, it does
    /// not fall back to the backend's own cap.
    static ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Record whether this server runs the tracked budget.
#[cfg(feature = "host-integration")]
pub(crate) fn set_enabled(enabled: bool) {
    ENABLED.with(|known| known.set(enabled));
    STATE.with(|known| known.set(State::Unknown));
}

#[cfg(feature = "host-integration")]
#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    /// Not yet asked; the next request registers first.
    Unknown,
    /// The owner has no budget: nothing is granted.
    Off,
    /// The owner cannot read its table: nothing is granted until it can.
    Fenced,
    On,
}

/// Releases are sent in batches of this many before the next acquisition.
#[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
const BATCH: usize = 16;

#[cfg(feature = "host-integration")]
fn client() -> Option<Client> {
    owner_client()
}

/// Ask the owner whether it grants. An owner that has yet to publish its
/// restored book stays unknown.
#[cfg(feature = "host-integration")]
fn register(client: &Client) -> State {
    match client.register() {
        Some(Budget::On) => State::On,
        Some(Budget::Off) => State::Off,
        Some(Budget::Fenced) => State::Fenced,
        None => State::Unknown,
    }
}

/// What a request for credit came to.
#[derive(Debug, Eq, PartialEq)]
#[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
pub(crate) enum Credit {
    /// No budget is enabled: the cache keeps its own cap, as before.
    Unbudgeted,
    /// The budget is enabled and funds nothing for it: optional retention
    /// is skipped.
    Refused,
    /// The reservation that funds the whole allocation, released when it dies.
    Granted(u64),
}

/// Whether this backend was configured to use the cluster ledger.
pub(crate) fn enabled() -> bool {
    #[cfg(feature = "host-integration")]
    return ENABLED.get();
    #[cfg(not(feature = "host-integration"))]
    false
}

#[cfg(feature = "host-integration")]
fn reserve(class: GrantClass, bytes: u64) -> Option<u64> {
    let client = client()?;
    if STATE.get() != State::On {
        let state = register(&client);
        STATE.set(state);
        if state != State::On {
            return None;
        }
    }
    // A dead cursor may hold the last available record or last bytes.
    flush(&client);
    let grant = client.reserve(class, bytes);
    if grant.is_none() {
        STATE.set(State::Unknown);
    }
    grant.map(|grant| grant.id)
}

/// Credit for exactly `bytes` of optional retention.
#[must_use = "a granted reservation must be released when its entries die"]
#[cfg(feature = "host-integration")]
pub(crate) fn acquire(bytes: u64) -> Credit {
    if !enabled() {
        return Credit::Unbudgeted;
    }
    reserve(GrantClass::Retention, bytes).map_or(Credit::Refused, Credit::Granted)
}

/// Without the host integration there is no owner and no budget.
#[cfg(not(feature = "host-integration"))]
pub(crate) fn acquire(bytes: u64) -> Credit {
    let _ = bytes;
    Credit::Unbudgeted
}

/// An entry died: its reservation goes back at the next flush.
#[cfg(feature = "host-integration")]
pub(crate) fn release(reservation: u64) {
    let ready = PENDING.with(|pending| {
        let mut pending = pending.lock().unwrap();
        pending.push(reservation);
        pending.len() >= BATCH
    });
    if ready {
        flush_all();
    }
}

/// Without the host integration no reservation was ever granted.
#[cfg(not(feature = "host-integration"))]
pub(crate) fn release(reservation: u64) {
    let _ = reservation;
}

/// The minimum usable demand window for a projected open.
pub(crate) const MINIMUM_WINDOW: u64 = 256 * 1024;

/// Returns credit to the queue of the thread that acquired it. A buffer's
/// final owner may drop elsewhere. This destructor does no socket I/O.
#[derive(Debug)]
pub(crate) struct ReleaseOnDrop {
    #[cfg(feature = "host-integration")]
    id: u64,
    #[cfg(feature = "host-integration")]
    queue: ReleaseQueue,
}

impl ReleaseOnDrop {
    pub(crate) fn new(id: u64) -> Self {
        #[cfg(feature = "host-integration")]
        return Self {
            id,
            queue: PENDING.with(std::sync::Arc::clone),
        };
        #[cfg(not(feature = "host-integration"))]
        {
            let _ = id;
            Self {}
        }
    }
}

#[cfg(feature = "host-integration")]
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.queue.lock().unwrap().push(self.id);
    }
}

/// A permit for an exact number of execution bytes.
#[derive(Debug)]
pub(crate) struct ExecutionPermit {
    _grant: Option<ReleaseOnDrop>,
}

impl ExecutionPermit {
    #[cfg_attr(not(feature = "host-integration"), allow(clippy::unnecessary_wraps))]
    pub(crate) fn take(bytes: u64) -> Result<Self, crate::storage::StorageError> {
        #[cfg(feature = "host-integration")]
        {
            let grant = if enabled() && bytes != 0 {
                let id = reserve(GrantClass::Execution, bytes).ok_or_else(|| {
                    crate::storage::StorageError::MemoryBudgetExhausted(format!(
                        "{bytes} bytes for a Parquet buffer"
                    ))
                })?;
                Some(ReleaseOnDrop::new(id))
            } else {
                None
            };
            Ok(Self { _grant: grant })
        }
        #[cfg(not(feature = "host-integration"))]
        {
            let _ = bytes;
            Ok(Self { _grant: None })
        }
    }
}

/// Send every pending release to the current owner. A receipt the owner
/// has not completed — none answered, a stale epoch, a fenced table —
/// stays pending; a completed one, released or replayed, is done; one the
/// owner declares another holder's is dropped, since it can never succeed.
pub(crate) fn flush_all() {
    #[cfg(feature = "host-integration")]
    if let Some(client) = client() {
        client.resolve_abandoned();
        flush(&client);
    }
}

/// A successful PostgreSQL statement end can arrange a successor when its
/// releases could not reach an owner.
#[cfg(feature = "host-integration")]
pub(crate) fn has_pending_releases() -> bool {
    enabled() && PENDING.with(|pending| !pending.lock().unwrap().is_empty())
}

#[cfg(feature = "host-integration")]
fn flush(client: &Client) {
    let mut pending = PENDING.with(|pending| std::mem::take(&mut *pending.lock().unwrap()));
    let sent = pending
        .iter()
        .take_while(|&&reservation| {
            !matches!(
                client.release(reservation),
                None | Some(ReleaseOutcome::Retry)
            )
        })
        .count();
    // What no owner completed stays at the front, older than anything
    // released meanwhile.
    pending.drain(..sent);
    PENDING.with(|rest| {
        let mut rest = rest.lock().unwrap();
        pending.append(&mut rest);
        *rest = pending;
    });
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    #[test]
    fn without_an_owner_nothing_is_granted_and_nothing_panics() {
        super::set_enabled(true);
        assert_eq!(super::acquire(1024), super::Credit::Refused);
        super::set_enabled(false);
        assert_eq!(super::acquire(1024), super::Credit::Unbudgeted);
        super::release(7);
        super::flush_all();
        assert_eq!(
            super::PENDING.with(|pending| pending.lock().unwrap().len()),
            1,
            "kept for an owner"
        );
    }
}
