//! A backend's front-end of the tracked budget (memory plan M1): credit
//! taken from the owner before a cache allocates, and returned as the
//! cache's entries die. Exact requests first; a preferred chunk size that
//! fails falls back to a smaller one; the sizes themselves are a choice the
//! measurements make (M2).
//!
//! With no owner, or no budget configured, `acquire` answers `None` and a
//! cache keeps its own cap, as before the budget existed. A refusal is also
//! `None`: optional retention is the first thing pressure gives up. A
//! release that no owner acknowledged stays pending and is sent again, to
//! the current owner, until one acknowledges it.

#[cfg(feature = "host-integration")]
use crate::reuse::ranges::instance::{owner_client, Budget, Client, GrantClass};

#[cfg(feature = "host-integration")]
thread_local! {
    static PENDING: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
    static STATE: std::cell::Cell<State> = const { std::cell::Cell::new(State::Unknown) };
}

#[cfg(feature = "host-integration")]
#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    /// Not yet asked; the next request registers first.
    Unknown,
    /// The owner has no budget: nothing is granted.
    Off,
    On,
}

/// Releases are sent in batches of this many before the next acquisition.
#[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
const BATCH: usize = 16;

#[cfg(feature = "host-integration")]
fn client() -> Option<Client> {
    owner_client()
}

/// Ask the owner whether it grants. No owner is `Off`; an owner still
/// reconciling its book stays unknown, to be asked again.
#[cfg(feature = "host-integration")]
fn register(client: &Client) -> State {
    match client.register() {
        Some(Budget::On) => State::On,
        Some(Budget::Off) | None => State::Off,
        Some(Budget::Recovering) => State::Unknown,
    }
}

/// What a request for credit came to.
#[derive(Debug, Eq, PartialEq)]
#[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
pub(crate) enum Credit {
    /// No budget is configured: the cache keeps its own cap, as before.
    Unbudgeted,
    /// The owner funds nothing for it: optional retention is skipped.
    Refused,
    /// The reservation that funds the allocation, to be released when it dies.
    Granted(u64),
}

/// Credit for `bytes` of retention. The whole amount is asked for first,
/// then half, down to one byte.
#[must_use = "a granted reservation must be released when its entries die"]
#[cfg(feature = "host-integration")]
pub(crate) fn acquire(bytes: u64) -> Credit {
    let Some(client) = client() else {
        return Credit::Unbudgeted;
    };
    let mut state = STATE.with(std::cell::Cell::get);
    if state == State::Unknown {
        state = register(&client);
        STATE.with(|known| known.set(state));
    }
    if state != State::On {
        return Credit::Unbudgeted;
    }
    flush(&client);
    let mut ask = bytes;
    loop {
        let granted = client
            .reserve(GrantClass::Retention, ask)
            .or_else(|| client.reserve(GrantClass::Execution, ask));
        if let Some(grant) = granted {
            return Credit::Granted(grant.id);
        }
        // A refusal may be the owner's absence as much as its book. Ask
        // again before treating it as either; an owner still reconciling
        // grants nothing now and may grant later.
        match register(&client) {
            State::On => {}
            state => {
                STATE.with(|known| known.set(state));
                return Credit::Unbudgeted;
            }
        }
        if ask <= bytes / 2 || ask == 1 {
            return Credit::Refused;
        }
        ask = (ask / 2).max(1);
    }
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

/// Send every pending release to the current owner. A release no owner
/// acknowledges stays pending.
pub(crate) fn flush_all() {
    #[cfg(feature = "host-integration")]
    if let Some(client) = client() {
        flush(&client);
    }
}

#[cfg(feature = "host-integration")]
fn flush(client: &Client) {
    let mut pending: Vec<u64> = PENDING.with_borrow_mut(std::mem::take);
    let mut sent = 0;
    for &reservation in &pending {
        if client.release(reservation).is_none() {
            break;
        }
        sent += 1;
    }
    // What no owner acknowledged stays at the front, older than anything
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
        assert_eq!(super::acquire(1024), super::Credit::Unbudgeted);
        super::release(7);
        super::flush_all();
        assert_eq!(super::PENDING.with_borrow(Vec::len), 1, "kept for an owner");
    }
}
