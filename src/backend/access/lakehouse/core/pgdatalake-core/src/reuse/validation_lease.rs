//! Validation freshness is independent of retention. A trusted host owns the
//! grant for one principal and revokes it when that principal's authority changes.
use super::Id;
use crate::cache::recency::RecencyMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Maximum interval starting at a successful conditional request's dispatch.
/// Zero requires validation on each independent opening.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidationMaxAge(u32);

/// Fallback for every adapter; seconds, independent of catalog config age.
pub const PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS: u32 = 300;

impl ValidationMaxAge {
    /// A call overrides a host policy, which otherwise inherits the core default.
    #[must_use]
    pub const fn resolve(host: Option<u32>, invocation: Option<u32>) -> Self {
        Self(match invocation {
            Some(seconds) => seconds,
            None => match host {
                Some(seconds) => seconds,
                None => PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS,
            },
        })
    }

    #[must_use]
    pub const fn seconds(self) -> u32 {
        self.0
    }

    pub(super) fn contains(self, start: Instant, now: Instant) -> bool {
        now.checked_duration_since(start)
            .is_some_and(|age| age < Duration::from_secs(u64::from(self.0)))
    }
}

impl Default for ValidationMaxAge {
    fn default() -> Self {
        Self::resolve(None, None)
    }
}

struct Confirmed {
    tag: Arc<str>,
    len: u64,
    start: Instant,
}

const CONFIRMATIONS_MAX: usize = 4096;

struct State {
    until: Instant,
    confirmed: RecencyMap<Id, Confirmed>,
    revoked: bool,
}

/// An explicit host permission to reuse a recent body-access check for an
/// immutable, enrolled S3 object. Use a separate instance per effective
/// principal and grant generation. Clones share expiry and revocation.
/// The callback authorizing the recorded stream is still required.
#[derive(Clone)]
pub struct ValidationGrant(Arc<Mutex<State>>);

impl ValidationGrant {
    #[must_use]
    pub fn new(expires_at: Instant) -> Self {
        Self(Arc::new(Mutex::new(State {
            until: expires_at,
            confirmed: RecencyMap::default(),
            revoked: false,
        })))
    }

    /// Permanently retire this permission to skip probes, including all clones.
    pub fn revoke(&self) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.revoked = true;
        state.confirmed.clear();
    }

    pub(super) fn begin(&self) -> PendingCheck<'_> {
        PendingCheck {
            grant: self,
            start: Instant::now(),
            completed: false,
        }
    }

    pub(super) fn permits(&self, age: ValidationMaxAge, id: &Id, len: u64, tag: &str) -> bool {
        let state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        !state.revoked
            && now < state.until
            && state.confirmed.peek(id).is_some_and(|check| {
                check.len == len && check.tag.as_ref() == tag && age.contains(check.start, now)
            })
    }

    pub(super) fn confirm(&self, id: Id, len: u64, tag: &Arc<str>, start: Instant) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.revoked || Instant::now() >= state.until {
            return;
        }
        if state
            .confirmed
            .peek(&id)
            .is_none_or(|entry| entry.start <= start)
        {
            state.confirmed.record(
                id,
                Confirmed {
                    tag: tag.clone(),
                    len,
                    start,
                },
                CONFIRMATIONS_MAX,
            );
        }
    }
}

/// Cancellation can drop a provider future without returning an error.
pub(super) struct PendingCheck<'a> {
    grant: &'a ValidationGrant,
    start: Instant,
    completed: bool,
}

impl PendingCheck<'_> {
    pub(super) fn verified(mut self, id: Id, len: u64, tag: &Arc<str>) {
        self.grant.confirm(id, len, tag, self.start);
        self.completed = true;
    }
}

impl Drop for PendingCheck<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.grant.revoke();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelled_validation_retires_grant_across_inflight_checks() {
        let grant = ValidationGrant::new(Instant::now() + Duration::from_secs(60));
        let tag = Arc::from("etag");
        let key = [0; 32];
        let outstanding = grant.begin();
        drop(grant.begin());
        outstanding.verified(key, 10, &tag);
        assert!(!grant.permits(ValidationMaxAge::default(), &key, 10, &tag));
    }

    #[test]
    fn pressure_evicts_one_confirmation_without_renewing_hits() {
        let now = Instant::now();
        let grant = ValidationGrant::new(now + Duration::from_secs(60));
        let earlier = now.checked_sub(Duration::from_secs(1)).unwrap();
        let tag = Arc::from("etag");
        let id = |n: u32| {
            let mut key = [0; 32];
            key[..4].copy_from_slice(&n.to_be_bytes());
            key
        };
        let live = |n| grant.permits(ValidationMaxAge::default(), &id(n), 10, &tag);
        for n in 0..4096 {
            grant.confirm(id(n), 10, &tag, earlier);
        }
        grant.confirm(id(0), 10, &tag, now);
        grant.confirm(id(0), 11, &tag, earlier);
        assert!(live(1));
        grant.confirm(id(4096), 10, &tag, now);
        assert!(live(0));
        assert!(!live(1));
        assert!(live(2) && live(4096));
        grant.revoke();
        assert!(!live(0) && !live(4096));
    }

    #[test]
    fn only_confirmations_renew_and_grant_expiry_caps_every_override() {
        let now = Instant::now();
        let grant = ValidationGrant::new(now + Duration::from_secs(60));
        let age = ValidationMaxAge::resolve(None, Some(1));
        let key = [0; 32];
        let tag = Arc::from("etag");
        grant.confirm(
            key,
            10,
            &tag,
            now.checked_sub(Duration::from_secs(2)).unwrap(),
        );
        assert!(!grant.permits(age, &key, 10, &tag));
        grant.confirm(key, 10, &tag, now);
        assert!(grant.permits(age, &key, 10, &tag));
        assert!(!grant.permits(age, &key, 9, &tag));
        assert!(!grant.permits(age, &key, 10, "other"));
        assert!(!grant.permits(age, &[1; 32], 10, &tag));
        let expired = ValidationGrant::new(now);
        expired.confirm(key, 10, &tag, now);
        assert!(!expired.permits(ValidationMaxAge::default(), &key, 10, &tag));
        grant.revoke();
        grant.confirm(key, 10, &tag, now);
        assert!(!grant.permits(age, &key, 10, &tag));
    }
}
