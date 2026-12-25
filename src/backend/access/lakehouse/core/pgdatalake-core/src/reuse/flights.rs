//! Reservations coordinate a miss, never grant access or carry payloads.
//! The cache owns both the map and the only retained copy of the bytes.
use super::wait_meter::{Outcome, Registration};
use super::{locked, Id, Pool, RangeWaitMeter, OVERHEAD};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{sync::watch, time::Instant};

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
    active: BTreeMap<Key, Reservation>,
    demand: u64,
}

// Expiry stops new shared waits without detaching a producer that
// still owns the range and its demand charge.
struct Reservation {
    closed: watch::Sender<()>,
    deadline: Option<Instant>,
}

pub(super) struct Follower {
    closed: watch::Receiver<()>,
    deadline: Instant,
    // Rust drops fields in declaration order. Release the watch slot
    // before accounting for retirement, including unpolled cancellation.
    registration: Option<Registration>,
}

pub(super) enum Claim<'a> {
    Lead(Leader<'a>),
    Follow(Follower),
    Bypass,
    Expired,
}

pub(super) struct Leader<'a> {
    pool: &'a Pool,
    key: Key,
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // Closing the sole sender wakes every subscriber, including a
        // waiter that has not yet polled. Release the lock before waking.
        let reservation = {
            let mut index = locked(self.pool);
            let Some(flights) = &mut index.flights else {
                return;
            };
            flights.demand -= self.key.size;
            flights.active.remove(&self.key)
        };
        drop(reservation);
    }
}

pub(super) fn claim_observed<'a>(
    pool: &'a Pool,
    key: Key,
    meter: Option<&RangeWaitMeter>,
) -> Claim<'a> {
    // Do not acquire the meter while holding the pool lock.
    let mut claim = claim(pool, key);
    if let Some(meter) = meter {
        match &mut claim {
            Claim::Follow(follower) => follower.registration = Some(meter.register()),
            Claim::Expired => meter.bypass(true),
            Claim::Bypass => meter.bypass(false),
            Claim::Lead(_) => {}
        }
    }
    claim
}

pub(super) fn claim(pool: &Pool, key: Key) -> Claim<'_> {
    let mut index = locked(pool);
    let capacity = index.capacity;
    let Some(flights) = &mut index.flights else {
        return Claim::Bypass;
    };
    if let Some(entry) = flights.active.get(&key) {
        let now = Instant::now();
        let deadline = entry.deadline.unwrap_or(now + MAX_WAIT);
        if now >= deadline {
            return Claim::Expired;
        }
        if entry.closed.receiver_count() >= MAX_FOLLOWERS {
            return Claim::Bypass;
        }
        return Claim::Follow(Follower {
            closed: entry.closed.subscribe(),
            registration: None,
            deadline,
        });
    }
    if flights.active.len() >= MAX_RANGES
        || key.size > capacity.saturating_sub(2 * OVERHEAD)
        || key.size > capacity.min(MAX_DEMAND).saturating_sub(flights.demand)
    {
        return Claim::Bypass;
    }
    let (closed, _) = watch::channel(());
    flights.demand += key.size;
    flights.active.insert(
        key.clone(),
        Reservation {
            closed,
            // If even one contiguous copy cannot fit, a follower
            // racing ahead can evict the slower scan's next ranges.
            // Keep the per-waiter budget for those objects.
            deadline: (key.len <= capacity.saturating_sub(2 * OVERHEAD))
                .then(|| Instant::now() + MAX_WAIT),
        },
    );
    Claim::Lead(Leader { pool, key })
}

pub(super) async fn wait(mut follower: Follower) {
    // One bounded wait only. Both timeout and producer loss lead to the
    // same cache recheck and, if necessary, a caller-owned conditional GET.
    let result = tokio::time::timeout_at(follower.deadline, follower.closed.changed()).await;
    if let Some(registration) = &mut follower.registration {
        registration.outcome = Some(if result.is_err() {
            Outcome::TimedOut
        } else {
            Outcome::Notified
        });
    }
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

    #[tokio::test(start_paused = true)]
    async fn exact_identity_only_and_saturated_owners_bypass_until_drop() {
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

    #[tokio::test(start_paused = true)]
    async fn late_followers_share_the_producers_remaining_wait_budget() {
        let owner = ReaderCache::new_with_coalescing(2 << 30, 0, ValidationProbe::OneByte);
        let pool = &owner.pool;
        let Claim::Lead(leader) = claim(pool, key(0)) else {
            panic!("expected a cold reservation");
        };
        let start = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_millis(200)).await;
        let Claim::Follow(late) = claim(pool, key(0)) else {
            panic!("an unexpired reservation should still admit a follower");
        };
        // A delayed first poll must not reset the wait either.
        tokio::time::advance(Duration::from_millis(20)).await;
        wait(late).await;
        assert!(start.elapsed() >= MAX_WAIT);
        assert!(start.elapsed() <= MAX_WAIT + Duration::from_millis(1));
        assert!(matches!(claim(pool, key(0)), Claim::Expired));
        // The timeout does not transfer ownership. Only the original
        // producer can retire its charge, then a new miss gets a fresh window.
        drop(leader);
        let next = claim(pool, key(0));
        assert!(matches!(next, Claim::Lead(_)));
        assert!(matches!(claim(pool, key(0)), Claim::Follow(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_reservations_stay_charged_without_blocking_other_keys() {
        let owner = ReaderCache::new_with_coalescing(2 << 30, 0, ValidationProbe::OneByte);
        let pool = &owner.pool;
        let large = Key {
            size: MAX_DEMAND - 16,
            ..key(0)
        };
        let Claim::Lead(old) = claim(pool, large.clone()) else {
            panic!("expected a cold reservation");
        };
        tokio::time::advance(MAX_WAIT).await;
        assert!(matches!(claim(pool, large.clone()), Claim::Expired));
        let sibling = claim(pool, key(MAX_DEMAND));
        assert!(matches!(sibling, Claim::Lead(_)));
        assert!(matches!(claim(pool, key(MAX_DEMAND)), Claim::Follow(_)));
        assert!(matches!(claim(pool, key(MAX_DEMAND + 16)), Claim::Bypass));
        drop(old);
        assert!(matches!(claim(pool, large), Claim::Lead(_)));
        drop(sibling);
        let index = locked(pool);
        let flights = index.flights.as_ref().unwrap();
        assert!(flights.active.is_empty());
        assert_eq!(flights.demand, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn saturated_waiters_release_independently_and_share_one_cutoff() {
        let owner = ReaderCache::new_with_coalescing(2 << 30, 0, ValidationProbe::OneByte);
        let (_, meter) = owner.with_wait_meter();
        let pool = &owner.pool;
        let observe = || claim_observed(pool, key(0), Some(&meter));
        let leader = observe();
        let start = Instant::now();
        let mut waiters = Vec::new();
        for _ in 0..MAX_FOLLOWERS {
            let Claim::Follow(follower) = observe() else {
                panic!("missing waiter slot");
            };
            let mut waiting = Box::pin(wait(follower));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            waiters.push(waiting);
            tokio::time::advance(Duration::from_millis(10)).await;
        }
        assert!(matches!(observe(), Claim::Bypass));
        assert_eq!(meter.stats().pending, 16);
        waiters.pop();
        assert_eq!(meter.stats().pending, 15);
        let Claim::Follow(replacement) = observe() else {
            panic!("cancelled waiter kept its slot");
        };
        let mut waiting = Box::pin(wait(replacement));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        waiters.push(waiting);
        assert!(matches!(observe(), Claim::Bypass));
        // All pending timers, including the replacement, expire together.
        tokio::time::sleep_until(start + MAX_WAIT + Duration::from_millis(1)).await;
        for mut waiting in waiters {
            assert!(futures_util::poll!(&mut waiting).is_ready());
        }
        assert!(matches!(observe(), Claim::Expired));
        let stats = meter.stats();
        assert_eq!((stats.joined, stats.pending, stats.abandoned), (17, 0, 1));
        assert_eq!((stats.timed_out, stats.limited, stats.expired), (16, 2, 1));
        assert_eq!(stats.notified, 0);
        drop(leader);
        assert!(matches!(observe(), Claim::Lead(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn constrained_owner_gives_a_late_waiter_its_own_bounded_window() {
        let range = Key {
            len: 8192,
            ..key(0)
        };
        let minimum = range.len + 2 * OVERHEAD;
        for capacity in [minimum - 1, minimum] {
            let owner = ReaderCache::new_with_coalescing(capacity, 0, ValidationProbe::OneByte);
            let pool = &owner.pool;
            let leader = claim(pool, range.clone());
            tokio::time::advance(MAX_WAIT).await;
            let late = claim(pool, range.clone());
            if capacity < minimum {
                let Claim::Follow(waiter) = late else {
                    panic!("a small cache should still coordinate with the slow reader");
                };
                let start = Instant::now();
                wait(waiter).await;
                assert!(start.elapsed() >= MAX_WAIT);
                assert!(start.elapsed() <= MAX_WAIT + Duration::from_millis(1));
                // A fresh waiter can still benefit from an imminent publication.
                let Claim::Follow(again) = claim(pool, range.clone()) else {
                    panic!("the original producer lost its reservation");
                };
                drop(leader);
                let now = Instant::now();
                wait(again).await;
                assert_eq!(now, Instant::now());
            } else {
                assert!(matches!(late, Claim::Expired));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn mixed_waiter_retirement_is_charged_to_each_opening_once() {
        let owner = ReaderCache::new_with_coalescing(2 << 30, 0, ValidationProbe::OneByte);
        let (_, a) = owner.with_wait_meter();
        let (_, b) = owner.with_wait_meter();
        let pool = &owner.pool;
        let leader = claim_observed(pool, key(0), Some(&a));
        let Claim::Follow(first) = claim_observed(pool, key(0), Some(&a)) else {
            panic!("missing first waiter");
        };
        let Claim::Follow(second) = claim_observed(pool, key(0), Some(&b)) else {
            panic!("missing second waiter");
        };
        tokio::time::advance(Duration::from_millis(10)).await;
        drop(first);
        assert_eq!(a.stats().abandoned, 1);
        assert_eq!(a.stats().elapsed, Duration::from_millis(10));
        assert_eq!(b.stats().pending, 1);
        tokio::time::advance(Duration::from_millis(20)).await;
        drop(leader);
        wait(second).await;
        let stats = b.stats();
        assert_eq!((stats.joined, stats.pending, stats.notified), (1, 0, 1));
        assert_eq!(stats.elapsed, Duration::from_millis(30));
        assert_eq!(a.stats().notified, 0);
        assert_eq!(locked(pool).flights.as_ref().unwrap().demand, 0);
    }

    #[test]
    fn over_budget_misses_do_not_register_waiters_or_consume_capacity() {
        let (owner, meter) =
            ReaderCache::new_with_coalescing(2 * OVERHEAD + 16, 0, ValidationProbe::OneByte)
                .with_wait_meter();
        let claim = |range| claim_observed(&owner.pool, range, Some(&meter));
        assert!(matches!(claim(Key { size: 17, ..key(0) }), Claim::Bypass));
        assert!(matches!(claim(key(0)), Claim::Lead(_)));
        let stats = meter.stats();
        assert_eq!((stats.limited, stats.joined, stats.pending), (1, 0, 0));
    }
}
