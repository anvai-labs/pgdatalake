//! Host-neutral ownership and policy. Neither a session nor a cache entry
//! carries authority to serve bytes to the next open.
use super::{
    cold, locked, Id, Index, Insert, Pool, RangeWaitMeter, RetentionReservation, Tier,
    ValidationProbe,
};
use std::sync::Arc;

/// One budget per host. Clone this handle into independent reader threads.
/// The shared pool stores immutable bytes. Each view carries its own validation policy.
#[derive(Clone)]
pub struct ReaderCache {
    pub(super) pool: Pool,
    pub(super) validation_grant: Option<super::ValidationGrant>,
    pub(super) max_age: super::ValidationMaxAge,
    pub(super) shadow: Option<super::ValidationAgeShadow>,
    pub(super) meter: Option<RangeWaitMeter>,
    /// A backend-private pool asks the owner for credit before it retains
    /// (memory plan M1); the owner's own pool is funded through its ledger.
    budgeted: bool,
    /// Whether a cold hit promotes itself on read. An owner with a ledger
    /// promotes through its serve path instead, funded as its own retention.
    promotes_on_read: bool,
}

/// Return credit of entries that died to the owner, outside any pool's
/// lock: the private pool's front-end acknowledges over the socket.
pub(super) fn credit_back(reservations: impl IntoIterator<Item = u64>) {
    for reservation in reservations {
        crate::memory::front::release(reservation);
    }
}

impl ReaderCache {
    /// Byte ceilings. Disk storage is lazy and requires a supported volume.
    #[must_use]
    pub fn new(memory: u64, disk: u64) -> Self {
        Self::new_with_probe(memory, disk, ValidationProbe::default())
    }

    /// Select the conditional verification range for this owner's data leases.
    /// It does not change metadata validation, range admission or retention.
    #[must_use]
    pub fn new_with_probe(memory: u64, disk: u64, probe: ValidationProbe) -> Self {
        let index = Index {
            capacity: memory,
            probe,
            ..Index::default()
        };
        cold(&index.disk).resize(disk);
        Self {
            pool: Arc::new(std::sync::Mutex::new(index)),
            validation_grant: None,
            max_age: super::ValidationMaxAge::default(),
            shadow: None,
            meter: None,
            budgeted: false,
            promotes_on_read: true,
        }
    }

    /// Opt in to bounded waits for identical, already validated Parquet
    /// ranges. Configure once per shared owner. Each handle still issues
    /// its own first provider request. This does not cover metadata.
    #[must_use]
    pub fn new_with_coalescing(memory: u64, disk: u64, probe: ValidationProbe) -> Self {
        let owner = Self::new_with_probe(memory, disk, probe);
        locked(&owner.pool).flights = Some(super::flights::Flights::default());
        owner
    }

    /// A caller-specific view of the same byte cache. Only enrolled recorded
    /// reads with trusted per-file validators can consult the grant.
    #[must_use]
    pub fn with_validation_grant(&self, grant: &super::ValidationGrant) -> Self {
        Self {
            validation_grant: Some(grant.clone()),
            ..self.clone()
        }
    }

    pub(crate) fn validation_grant(&self) -> Option<&super::ValidationGrant> {
        self.validation_grant.as_ref()
    }

    /// Override the revalidation interval without extending the host grant.
    #[must_use]
    pub fn with_validation_max_age(&self, age: super::ValidationMaxAge) -> Self {
        let shadow = self
            .shadow
            .as_ref()
            .map(|_| super::ValidationAgeShadow::with_max_age(age));
        Self {
            max_age: age,
            shadow,
            ..self.clone()
        }
    }

    /// Effective host or call-specific revalidation interval.
    #[must_use]
    pub fn validation_max_age(&self) -> super::ValidationMaxAge {
        self.max_age
    }

    /// Counterfactual hits and conflicts under the observer's configured window.
    #[must_use]
    pub fn validation_selected_stats(&self) -> Option<(u64, u64)> {
        self.shadow
            .as_ref()
            .map(super::ValidationAgeShadow::selected_stats)
    }

    /// Observe real Parquet validation probes across clones of this view.
    /// Use a fresh observer per authority and experiment; it cannot authorize reads.
    #[must_use]
    pub fn with_validation_age_shadow(&self, shadow: super::ValidationAgeShadow) -> Self {
        Self {
            shadow: Some(shadow),
            ..self.clone()
        }
    }

    /// Current counters for this view's study, when enabled.
    #[must_use]
    pub fn validation_age_stats(&self) -> Option<super::ValidationAgeStats> {
        self.shadow.as_ref().map(super::ValidationAgeShadow::stats)
    }

    /// Return a view of this same cache with a fresh range-wait meter.
    /// Call once per opening, then clone the view across that opening's tasks.
    /// The original handle and previous meters are unchanged. This does
    /// not enable coalescing or affect validation, budgets or retention.
    #[must_use]
    pub fn with_wait_meter(&self) -> (Self, RangeWaitMeter) {
        let meter = RangeWaitMeter::default();
        (
            Self {
                meter: Some(meter.clone()),
                ..self.clone()
            },
            meter,
        )
    }

    /// The instance owner: resident ranges here and cold ranges on mounted
    /// directories. The private spool is never used.
    #[cfg(feature = "host-integration")]
    #[must_use]
    pub(crate) fn with_store(memory: u64, store: super::segments::Store) -> Self {
        let disk = Arc::new(std::sync::Mutex::new(super::spill::Disk::Mounts(Box::new(
            store,
        ))));
        let index = Index {
            capacity: memory,
            disk,
            ..Index::default()
        };
        Self {
            pool: Arc::new(std::sync::Mutex::new(index)),
            validation_grant: None,
            max_age: super::ValidationMaxAge::default(),
            shadow: None,
            meter: None,
            budgeted: false,
            promotes_on_read: true,
        }
    }

    pub(super) fn from_pool(pool: &Pool) -> Self {
        Self {
            pool: pool.clone(),
            validation_grant: None,
            max_age: super::ValidationMaxAge::default(),
            shadow: None,
            meter: None,
            budgeted: true,
            promotes_on_read: false,
        }
    }

    pub(super) fn candidate(&self, id: &Id) -> Option<(u64, Arc<str>)> {
        let index = locked(&self.pool);
        if let Some(file) = index.files.get(id) {
            return Some((file.len, file.tag.clone()));
        }
        let disk = index.disk.clone();
        drop(index);
        let result = cold(&disk).candidate(id);
        result
    }

    // The original owner protocol's shape, which returns only the payload;
    // tests use it. The owner serves both shapes through one charged path.
    #[cfg(test)]
    pub(super) fn lookup(
        &self,
        id: &Id,
        len: u64,
        tag: &str,
        start: u64,
        size: u64,
    ) -> Option<Vec<u8>> {
        self.lookup_tier(id, len, tag, start, size)
            .map(|(_, bytes)| bytes)
    }

    pub(super) fn lookup_tier(
        &self,
        id: &Id,
        len: u64,
        tag: &str,
        start: u64,
        size: u64,
    ) -> Option<(Tier, Vec<u8>)> {
        if size == 0 || start.checked_add(size)? > len {
            return None;
        }
        let mut index = locked(&self.pool);
        if let Some(file) = index.files.get(id) {
            if file.len != len || &*file.tag != tag {
                return None;
            }
            if let Some(hit) = index.lookup(id, tag, start, size) {
                return Some((Tier::Memory, hit));
            }
        }
        let disk = index.disk.clone();
        drop(index);
        let data = {
            let mut tier = cold(&disk);
            let (length, identity) = tier.candidate(id)?;
            if length != len || &*identity != tag {
                return None;
            }
            tier.lookup(id, tag, start, size)?
        };
        // Release the disk lock before promotion. A partial or corrupt read
        // never enters the resident tier. Existing cold coverage stays valid.
        locked(&self.pool).served_disk += data.len() as u64;
        if self.promotes_on_read {
            self.publish(*id, len, &Arc::from(tag), start, &data);
        }
        // Under a ledger, promotion is not the lookup's: the serve path
        // funds it as the owner's own retention through `publish_funded`,
        // or serves the verified cold bytes without a resident copy.
        Some((Tier::Disk, data))
    }

    /// Tracked memory of the owner (memory plan M0): what it holds, what it
    /// retired, and what it served by tier. The host reads it through the
    /// status operation on the owner's socket. That document is taken between
    /// requests: the owner serves one request at a time, and a publish sets
    /// and clears `pending` within its own request, so a status poll never
    /// sees a spill in flight — `pending` is what a finished request left
    /// unwritten, not a live sample (memory plan M0; the M2 matrix times the
    /// service classes from inside the owner).
    #[cfg(any(test, feature = "host-integration"))]
    #[must_use]
    pub fn memory_stats(&self) -> crate::memory::MemoryStats {
        let index = locked(&self.pool);
        crate::memory::MemoryStats {
            charged: index.used,
            entries: index.files.len(),
            served: index.served,
            served_disk: index.served_disk,
            rejected: index.rejected_bytes,
            evicted: index.retired_bytes,
            released: index.released_bytes,
            pending: index.pending_spill,
            ..Default::default()
        }
    }

    /// The status document served over the socket: the counters above plus
    /// the cold tier's budget and charged bytes (memory plan M0).
    #[cfg(feature = "host-integration")]
    #[must_use]
    pub fn status_json(&self) -> String {
        let stats = self.memory_stats();
        let (budget, charged) = cold(&locked(&self.pool).disk).usage();
        format!(
            "{{{}, \"cold_budget\": {budget}, \"cold_charged\": {charged}}}",
            stats.to_json()[1..].trim_end_matches('}')
        )
    }

    /// The exact charge a publish of this range would add to the pool:
    /// the uncovered extents and a new file's record. None when nothing
    /// would be retained (covered, mismatched, oversize, disqualified, or
    /// a spill pending in this pool).
    pub(super) fn plan(
        &self,
        id: Id,
        len: u64,
        tag: &Arc<str>,
        offset: u64,
        data: &[u8],
    ) -> Option<u64> {
        if data.is_empty()
            || offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > len)
        {
            return None;
        }
        let index = locked(&self.pool);
        (index.pending_spill == 0)
            .then(|| index.plan(id, len, tag, offset, data))
            .flatten()
    }

    /// Retain a range, asking the owner for credit for the exact charge
    /// first when this is a backend-private pool. Returns the credit of
    /// files that died outright or were spilled, for the caller to
    /// acknowledge; a retired file's credit stays with it until its spill.
    pub(super) fn publish(
        &self,
        id: Id,
        len: u64,
        tag: &Arc<str>,
        offset: u64,
        data: &[u8],
    ) -> Vec<u64> {
        if !self.budgeted {
            return self.publish_funded(id, len, tag, offset, data, None);
        }
        // Credit before the allocation, asked outside the pool's lock: the
        // owner's answer is a socket round trip, for exactly what will be
        // retained.
        let Some(charge) = self.plan(id, len, tag, offset, data) else {
            return Vec::new();
        };
        let reservation = match crate::memory::front::acquire(charge) {
            crate::memory::front::Credit::Granted(id) => {
                Some(RetentionReservation { id, bytes: charge })
            }
            // Optional retention is the first thing pressure gives up.
            crate::memory::front::Credit::Refused => {
                locked(&self.pool).rejected_bytes += charge;
                return Vec::new();
            }
            crate::memory::front::Credit::Unbudgeted => None,
        };
        self.publish_funded(id, len, tag, offset, data, reservation)
    }

    /// Retain a range funded by a reservation the caller took for the
    /// pool's exact plan: the owner funds its own pool through its ledger.
    /// Same returns as `publish`.
    pub(super) fn publish_funded(
        &self,
        id: Id,
        len: u64,
        tag: &Arc<str>,
        offset: u64,
        data: &[u8],
        reservation: Option<RetentionReservation>,
    ) -> Vec<u64> {
        let mut dead = Vec::new();
        if data.is_empty()
            || offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > len)
        {
            dead.extend(reservation.map(|credit| credit.id));
            return dead;
        }
        let mut index = locked(&self.pool);
        // A slow disk must not leave a retired cache per publisher. Misses
        // racing the spill may still return their authorized provider data.
        if index.pending_spill != 0 {
            drop(index);
            dead.extend(reservation.map(|credit| credit.id));
            return dead;
        }
        loop {
            match index.insert(id, len, tag, offset, data, reservation) {
                Insert::Retained | Insert::Returned => break,
                // A spill is pending in this pool: the reservation is
                // carried to the retry, funded once.
                Insert::Carried => {}
            }
            dead.append(&mut index.reservations);
            if index.evicted.is_empty() {
                break;
            }
            let disk = index.disk.clone();
            let retired = std::mem::take(&mut index.evicted);
            index.pending_spill = retired.iter().map(|(_, file)| file.cost).sum();
            drop(index);
            for (key, file) in retired {
                cold(&disk).spill(key, &file);
                // The spilled file's bytes are gone: its credit goes back.
                dead.extend(file.reservations);
            }
            index = locked(&self.pool);
            index.pending_spill = 0;
        }
        dead.append(&mut index.reservations);
        dead
    }

    /// Reclaim up to `bytes` of this pool's resident data, oldest first,
    /// for an allocation the ledger cannot fund or a lower limit. Returns
    /// the credit of the files dropped, for the caller to acknowledge.
    #[cfg(feature = "host-integration")]
    pub(super) fn reclaim(&self, bytes: u64) -> Vec<u64> {
        let mut index = locked(&self.pool);
        let mut freed = 0u64;
        while freed < bytes {
            let Some(&(_, id)) = index.order.first() else {
                break;
            };
            if let Some(file) = index.files.remove(&id) {
                index.order.remove(&(file.tick, id));
                index.used -= file.cost;
                index.released_bytes += file.cost;
                freed += file.cost;
                index.reservations.extend(file.reservations);
            }
        }
        std::mem::take(&mut index.reservations)
    }
}
