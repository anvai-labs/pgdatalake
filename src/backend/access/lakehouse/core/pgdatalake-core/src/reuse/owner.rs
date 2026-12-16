//! Host-neutral ownership and policy. Neither a session nor a cache entry
//! carries authority to serve bytes to the next open.
use super::{cold, locked, Id, Index, Pool, RangeWaitMeter, Tier, ValidationProbe};
use std::sync::Arc;

/// One budget per host. Clone this handle into independent reader threads.
/// The owner stores immutable bytes only, never credentials or access grants.
#[derive(Clone)]
pub struct ReaderCache {
    pub(super) pool: Pool,
    pub(super) meter: Option<RangeWaitMeter>,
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
            meter: None,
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

    /// Return a view of this same cache with a fresh range-wait meter.
    /// Call once per opening, then clone the view across that opening's tasks.
    /// The original handle and previous meters are unchanged. This does
    /// not enable coalescing or affect validation, budgets or retention.
    #[must_use]
    pub fn with_wait_meter(&self) -> (Self, RangeWaitMeter) {
        let meter = RangeWaitMeter::default();
        (
            Self {
                pool: self.pool.clone(),
                meter: Some(meter.clone()),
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
            meter: None,
        }
    }

    pub(super) fn from_pool(pool: &Pool) -> Self {
        Self {
            pool: pool.clone(),
            meter: None,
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

    // Compatibility for the original owner protocol, which returns only the payload.
    #[cfg(any(test, feature = "host-integration"))]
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
        self.publish(*id, len, &Arc::from(tag), start, &data);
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

    pub(super) fn publish(&self, id: Id, len: u64, tag: &Arc<str>, offset: u64, data: &[u8]) {
        if data.is_empty()
            || offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > len)
        {
            return;
        }
        let mut index = locked(&self.pool);
        // A slow disk must not leave a retired cache per publisher. Misses
        // racing the spill may still return their authorized provider data.
        if index.pending_spill != 0 {
            return;
        }
        loop {
            index.insert(id, len, tag, offset, data);
            if index.evicted.is_empty() {
                return;
            }
            let disk = index.disk.clone();
            let retired = std::mem::take(&mut index.evicted);
            index.pending_spill = retired.iter().map(|(_, file)| file.cost).sum();
            drop(index);
            for (key, file) in retired {
                cold(&disk).spill(key, &file);
            }
            index = locked(&self.pool);
            index.pending_spill = 0;
        }
    }
}
