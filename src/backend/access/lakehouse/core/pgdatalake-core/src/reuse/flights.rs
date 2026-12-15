//! Reservations coordinate a miss, never grant access or carry payloads.
//! The cache owns both the map and the only retained copy of the bytes.
use super::{locked, Id, Pool, OVERHEAD};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::watch;

const MAX_RANGES: usize = 64;
const MAX_DEMAND: u64 = 32 << 20;
const MAX_FOLLOWERS: usize = 16;
const MAX_WAIT: Duration = Duration::from_millis(250);

#[derive(Clone, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Key {
    pub id: Id,
    pub len: u64,
    pub pin: Arc<str>,
    pub start: u64,
    pub size: u64,
}

#[derive(Default)]
pub(super) struct Flights {
    active: BTreeMap<Key, watch::Sender<()>>,
    demand: u64,
}

pub(super) enum Claim<'a> {
    Lead(Leader<'a>),
    Follow(watch::Receiver<()>),
    Bypass,
}

pub(super) struct Leader<'a> {
    pool: &'a Pool,
    key: Key,
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // Closing the sole sender wakes every subscriber, including a
        // waiter that has not yet polled. Release the lock before waking.
        let sender = {
            let mut index = locked(self.pool);
            let Some(flights) = &mut index.flights else {
                return;
            };
            flights.demand -= self.key.size;
            flights.active.remove(&self.key)
        };
        drop(sender);
    }
}

pub(super) fn claim(pool: &Pool, key: Key) -> Claim<'_> {
    let mut index = locked(pool);
    let capacity = index.capacity;
    let Some(flights) = &mut index.flights else {
        return Claim::Bypass;
    };
    if let Some(sender) = flights.active.get(&key) {
        return if sender.receiver_count() < MAX_FOLLOWERS {
            Claim::Follow(sender.subscribe())
        } else {
            Claim::Bypass
        };
    }
    if flights.active.len() >= MAX_RANGES
        || key.size > capacity.saturating_sub(2 * OVERHEAD)
        || key.size > capacity.min(MAX_DEMAND).saturating_sub(flights.demand)
    {
        return Claim::Bypass;
    }
    let (sender, _) = watch::channel(());
    flights.demand += key.size;
    flights.active.insert(key.clone(), sender);
    Claim::Lead(Leader { pool, key })
}

pub(super) async fn wait(mut receiver: watch::Receiver<()>) {
    // One bounded wait only. Both timeout and producer loss lead to the
    // same cache recheck and, if necessary, a caller-owned conditional GET.
    let _ = tokio::time::timeout(MAX_WAIT, receiver.changed()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ReaderCache, ValidationProbe};

    fn key(start: u64) -> Key {
        Key {
            id: [1; 32],
            len: 1 << 30,
            pin: Arc::from("version"),
            start,
            size: 16,
        }
    }

    #[test]
    fn exact_identity_only_and_saturated_owners_bypass_until_drop() {
        let cache = ReaderCache::new_with_coalescing(64 << 20, 0, ValidationProbe::OneByte);
        let pool = &cache.pool;
        let guard = claim(pool, key(0));
        assert!(matches!(guard, Claim::Lead(_)));
        let mut followers: Vec<_> = (0..MAX_FOLLOWERS).map(|_| claim(pool, key(0))).collect();
        assert!(followers.iter().all(|c| matches!(c, Claim::Follow(_))));
        assert!(matches!(claim(pool, key(0)), Claim::Bypass));
        followers.pop();
        assert!(matches!(claim(pool, key(0)), Claim::Follow(_)));
        for other in [
            key(1),
            Key { size: 17, ..key(0) },
            Key {
                len: 4096,
                ..key(0)
            },
            Key {
                pin: Arc::from("different"),
                ..key(0)
            },
            Key {
                id: [2; 32],
                ..key(0)
            },
        ] {
            assert!(matches!(claim(pool, other), Claim::Lead(_)));
        }
        let rest: Vec<_> = (1..MAX_RANGES)
            .map(|n| claim(pool, key(n as u64)))
            .collect();
        assert!(matches!(claim(pool, key(900)), Claim::Bypass));
        drop(rest);
        drop(guard);
        assert!(matches!(claim(pool, key(0)), Claim::Lead(_)));
        assert!(matches!(claim(pool, key(900)), Claim::Lead(_)));
        let big = claim(
            pool,
            Key {
                size: MAX_DEMAND,
                ..key(0)
            },
        );
        assert!(matches!(big, Claim::Lead(_)));
        assert!(matches!(claim(pool, key(999)), Claim::Bypass));
        drop(big);
        assert!(matches!(claim(pool, key(999)), Claim::Lead(_)));
        assert!(matches!(
            claim(&ReaderCache::new(4096, 0).pool, key(0)),
            Claim::Bypass
        ));
        let tiny = ReaderCache::new_with_coalescing(2 * OVERHEAD + 15, 0, ValidationProbe::OneByte);
        assert!(matches!(claim(&tiny.pool, key(0)), Claim::Bypass));
    }
}
