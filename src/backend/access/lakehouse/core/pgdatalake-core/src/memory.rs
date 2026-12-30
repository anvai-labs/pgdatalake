//! Tracked memory of the reader's caches, per component (memory plan M0).
//!
//! One accounting type for every cache, and one JSON surface for the host.
//! These counters describe the instrumented caches. The admission ledger
//! records reservations made before allocations.
//!
//! - `charged`: bytes held now (payload, plus the range cache's bookkeeping).
//! - `copied`: bytes handed out as private copies, cumulative.
//! - `served`: bytes handed out of a shared buffer, cumulative.
//! - `evicted`: bytes dropped to stay under a capacity, cumulative.
//! - `released`: bytes dropped for another reason (a handle's scope, a
//!   replacement, a discard, an unqualification, a reset or a capacity
//!   change), cumulative.
//! - `rejected`: bytes never taken because they could not fit, cumulative.
//! - `pending`: bytes retired but not yet released (a spill in flight).
//! - `held`: bytes of resident entries weighted by their outside references
//!   (sampled; resident sharing only).

pub mod admission;
pub mod front;
pub mod host;
pub(crate) mod read;

/// The per-component counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryStats {
    pub charged: u64,
    pub entries: usize,
    pub copied: u64,
    /// Bytes handed to a caller out of a shared buffer: a range served by
    /// a resident file, or a metadata candidate lookup before validation. A
    /// private copy made for the caller — of a cached block, or of stored
    /// metadata by a validated read — is counted under `copied`, not here.
    pub served: u64,
    /// Bytes served from the cold tier, apart from `served`, which counts
    /// the resident tier: the two are disjoint by tier.
    pub served_disk: u64,
    pub evicted: u64,
    pub released: u64,
    pub rejected: u64,
    pub pending: u64,
    /// Bytes of entries still in a cache weighted by their outside
    /// references, once per outstanding reference (sampled, not
    /// cumulative): resident sharing only. A payload removed while a reader
    /// still holds it is not counted; allocation-lifetime accounting through
    /// the last reference belongs to the ledger of the admission prototype.
    pub held: u64,
}

impl MemoryStats {
    /// The counters as one JSON object, keys in a fixed (alphabetical) order.
    #[must_use]
    pub fn to_json(self) -> String {
        self.to_value().to_string()
    }

    #[must_use]
    pub fn to_value(self) -> serde_json::Value {
        serde_json::json!({
            "charged": self.charged,
            "entries": self.entries,
            "copied_bytes": self.copied,
            "served_bytes": self.served,
            "served_disk_bytes": self.served_disk,
            "evicted_bytes": self.evicted,
            "released_bytes": self.released,
            "rejected_bytes": self.rejected,
            "pending_bytes": self.pending,
            "held_bytes": self.held,
        })
    }
}
/// Every tracked component of this process as one JSON object, with the
/// owner's status document under `owner` when the host obtained one (null
/// when no owner is published or it did not answer).
#[must_use]
pub fn global_json(owner: Option<&str>) -> String {
    let (spool_budget, spool_charged) = crate::reuse::ranges::spool_usage();
    let doc = serde_json::json!({
        "version": 1,
        "parquet_metadata": crate::read_profile::metadata_work(),
        "parquet_retention": crate::cache::global().metadata_stats(),
        "block_cache": crate::cache::global().memory_stats().to_value(),
        "metadata_store": crate::reuse::store::global().memory_stats().to_value(),
        "private_ranges": crate::reuse::ranges::private_memory_stats().to_value(),
        "private_spool": {"budget": spool_budget, "charged": spool_charged},
        "owner": owner
            .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
            .unwrap_or(serde_json::Value::Null),
    });
    doc.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_render_in_a_fixed_shape() {
        let stats = MemoryStats {
            charged: 10,
            entries: 1,
            copied: 20,
            served: 30,
            served_disk: 35,
            evicted: 40,
            released: 50,
            rejected: 60,
            pending: 70,
            held: 80,
        };
        assert_eq!(
            stats.to_json(),
            r#"{"charged":10,"copied_bytes":20,"entries":1,"evicted_bytes":40,"held_bytes":80,"pending_bytes":70,"rejected_bytes":60,"released_bytes":50,"served_bytes":30,"served_disk_bytes":35}"#
        );
    }

    #[test]
    fn the_global_surface_names_every_component() {
        let doc: serde_json::Value = serde_json::from_str(&global_json(None)).unwrap();
        for key in [
            "version",
            "block_cache",
            "metadata_store",
            "private_ranges",
            "private_spool",
            "owner",
        ] {
            assert!(doc.get(key).is_some(), "{key} missing from {doc}");
        }
        assert!(doc["owner"].is_null(), "no owner published");
    }

    #[test]
    fn an_owners_document_joins_under_owner() {
        let doc: serde_json::Value =
            serde_json::from_str(&global_json(Some(r#"{"charged": 7, "cold_budget": 10}"#)))
                .unwrap();
        assert_eq!(doc["owner"]["charged"], 7);
        assert_eq!(doc["owner"]["cold_budget"], 10);
        let broken: serde_json::Value =
            serde_json::from_str(&global_json(Some("not json"))).unwrap();
        assert!(
            broken["owner"].is_null(),
            "a broken document is no document"
        );
    }
}
