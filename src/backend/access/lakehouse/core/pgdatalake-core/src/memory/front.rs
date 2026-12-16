//! A backend's front-end of the tracked budget (memory plan M1): credit
//! taken from the owner before a cache allocates, and returned as the
//! cache's entries die. A request asks for exactly what the allocation
//! needs, in its own class: a grant always covers the whole entry, and
//! retention never draws on execution credit.
//!
//! Whether the budget is enabled is the server's word, carried apart from
//! the owner's address. Enabled, nothing is retained without a grant: a
//! lost owner, a book still being reconciled, a fenced table or a refusal
//! all decline that optional retention, and the backend never falls back
//! to its own cap. Not enabled, the caches keep their caps, as before the
//! budget existed. A release that no owner acknowledged, or that the owner
//! could not yet apply, stays pending and is sent again, to the current
//! owner, until one completes it.

#[cfg(feature = "host-integration")]
use crate::reuse::ranges::instance::{owner_client, Budget, Client, GrantClass, ReleaseOutcome};

#[cfg(feature = "host-integration")]
thread_local! {
    static PENDING: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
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

/// Ask the owner whether it grants; an owner still reconciling its book
/// stays unknown, to be asked again.
#[cfg(feature = "host-integration")]
fn register(client: &Client) -> State {
    match client.register() {
        Some(Budget::On) => State::On,
        Some(Budget::Off) => State::Off,
        Some(Budget::Fenced) => State::Fenced,
        Some(Budget::Recovering) | None => State::Unknown,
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

/// Credit for `bytes` of retention, exactly: the whole amount in the
/// retention class, or nothing.
#[must_use = "a granted reservation must be released when its entries die"]
#[cfg(feature = "host-integration")]
pub(crate) fn acquire(bytes: u64) -> Credit {
    if !ENABLED.with(std::cell::Cell::get) {
        return Credit::Unbudgeted;
    }
    let mut state = STATE.with(std::cell::Cell::get);
    if state == State::Unknown {
        let Some(client) = client() else {
            // Enabled with no owner to ask: nothing is retained until one
            // answers, never the backend's own cap.
            return Credit::Refused;
        };
        state = register(&client);
        STATE.with(|known| known.set(state));
    }
    let State::On = state else {
        return match state {
            State::Off => Credit::Unbudgeted,
            State::Unknown | State::Fenced => Credit::Refused,
            State::On => unreachable!(),
        };
    };
    let Some(client) = client() else {
        STATE.with(|known| known.set(State::Unknown));
        return Credit::Refused;
    };
    flush(&client);
    let granted = client
        .reserve(GrantClass::Retention, bytes)
        .map_or(Credit::Refused, |grant| Credit::Granted(grant.id));
    if granted == Credit::Refused {
        // A refusal may be the owner's loss as much as its book: the next
        // request asks again before treating it as either.
        STATE.with(|known| known.set(State::Unknown));
    }
    granted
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
    PENDING.with_borrow_mut(|pending| pending.push(reservation));
    if PENDING.with_borrow(Vec::len) >= BATCH {
        flush_all();
    }
}

/// Without the host integration no reservation was ever granted.
#[cfg(not(feature = "host-integration"))]
pub(crate) fn release(reservation: u64) {
    let _ = reservation;
}

/// The smallest read window the reader will run with: below it a scan
/// fails rather than read unvalidated or thrash.
pub(crate) const MINIMUM_WINDOW: u64 = 256 * 1024;

/// A stream's read window, funded as execution credit for the open's life
/// and released when the stream ends. `bytes` is what was funded, which
/// the reader scales its window slots to.
#[derive(Debug)]
pub(crate) struct WindowPermit {
    #[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
    reservation: Option<u64>,
    bytes: u64,
}

#[cfg(feature = "host-integration")]
impl WindowPermit {
    /// Take execution credit for a read window of `want` bytes: the whole
    /// amount, then half, down to [`MINIMUM_WINDOW`]. `Err` when even that
    /// is unfunded, or when no owner can be asked under an enabled budget.
    pub(crate) fn take(want: u64) -> Result<Self, ()> {
        if !ENABLED.with(std::cell::Cell::get) {
            return Ok(Self::unfunded(want));
        }
        let mut state = STATE.with(std::cell::Cell::get);
        if state == State::Unknown {
            let Some(client) = client() else {
                return if ENABLED.with(std::cell::Cell::get) {
                    Err(())
                } else {
                    Ok(Self::unfunded(want))
                };
            };
            state = register(&client);
            STATE.with(|known| known.set(state));
        }
        match state {
            State::Off => return Ok(Self::unfunded(want)),
            State::On => {}
            State::Unknown | State::Fenced => return Err(()),
        }
        let Some(client) = client() else {
            STATE.with(|known| known.set(State::Unknown));
            return Err(());
        };
        let mut ask = want.max(MINIMUM_WINDOW);
        loop {
            if let Some(grant) = client.reserve(GrantClass::Execution, ask) {
                return Ok(Self {
                    reservation: Some(grant.id),
                    bytes: ask,
                });
            }
            if ask <= MINIMUM_WINDOW {
                STATE.with(|known| known.set(State::Unknown));
                return Err(());
            }
            ask = (ask / 2).max(MINIMUM_WINDOW);
        }
    }

    /// The bytes funded.
    #[must_use]
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    fn unfunded(want: u64) -> Self {
        Self {
            reservation: None,
            bytes: want,
        }
    }
}

#[cfg(feature = "host-integration")]
impl Drop for WindowPermit {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation {
            release(reservation);
        }
    }
}

#[cfg(not(feature = "host-integration"))]
impl WindowPermit {
    #[allow(clippy::unnecessary_wraps)]
    pub(crate) fn take(want: u64) -> Result<Self, ()> {
        Ok(Self {
            reservation: None,
            bytes: want,
        })
    }

    #[must_use]
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }
}

/// Send every pending release to the current owner. A receipt the owner
/// has not completed — none answered, a stale epoch, a fenced table —
/// stays pending; a completed one, released or replayed, is done; one the
/// owner declares another holder's is dropped, since it can never succeed.
pub(crate) fn flush_all() {
    #[cfg(feature = "host-integration")]
    if let Some(client) = client() {
        flush(&client);
    }
}

#[cfg(feature = "host-integration")]
fn flush(client: &Client) {
    let mut pending: Vec<u64> = PENDING.with_borrow_mut(std::mem::take);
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
    PENDING.with_borrow_mut(|rest| {
        let mut older = pending;
        older.extend(rest.iter().copied());
        *rest = older;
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
        assert_eq!(super::PENDING.with_borrow(Vec::len), 1, "kept for an owner");
    }
}
