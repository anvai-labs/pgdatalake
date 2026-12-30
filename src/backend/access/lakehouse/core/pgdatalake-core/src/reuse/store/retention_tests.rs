//! Deterministic grant boundaries. No PostgreSQL or provider is required.
use super::*;

fn authority() -> Authority {
    Authority {
        fingerprint: [7; 32],
        bucket: Arc::from("test"),
    }
}

fn proof() -> Proof {
    crate::reuse::metadata_age::asking()
}

#[test]
fn unfundable_metadata_skips_owner_and_refusal_preserves_neighbors() {
    let auth = authority();
    let store = Store::new(4);
    let attempt = |name, bytes| {
        store
            .begin_fill(&auth, name)
            .insert_with(bytes, "v", proof(), |_| panic!("unexpected credit request"));
    };
    store.insert(&auth, "a", b"keep", "v1", proof());
    store.mark_unqualified(&auth, "plain");
    attempt("plain", b"a");
    attempt("a", b"late");
    attempt("empty", b"");
    attempt("big", b"12345");
    store
        .begin_fill(&auth, "b")
        .insert_with(b"try", "v", proof(), |cost| {
            assert_eq!(cost, 3);
            assert!(store.inner.try_lock().is_ok());
            Credit::Refused
        });
    let stats = store.memory_stats();
    assert_eq!((stats.charged, stats.evicted, stats.rejected), (4, 0, 8));
    assert!(matches!(store.held(&auth,"a"), Held::Stored { bytes, .. } if &*bytes == b"keep"));
}

#[test]
fn earlier_probe_and_fill_cannot_displace_a_new_publication() {
    let auth = authority();
    let store = Store::new(8);
    store.insert(&auth, "a", b"old", "v1", proof());
    let Held::Stored { bytes: pin, .. } = store.held(&auth, "a") else {
        panic!("missing entry")
    };
    store.retire_changed(&auth, "a", &pin);
    store
        .begin_fill(&auth, "a")
        .insert_with(b"late", "v2", proof(), |_| {
            store.discard(&auth, "a");
            store.insert(&auth, "a", b"winner", "v3", proof());
            Credit::Unbudgeted
        });
    store.retire_changed(&auth, "a", &pin);
    assert!(
        matches!(store.held(&auth, "a"), Held::Stored { bytes, e_tag, .. } if &*bytes == b"winner" && &*e_tag=="v3")
    );
    assert_eq!(&*pin, b"old");
    assert_eq!(store.memory_stats().released, 3);
}

#[test]
fn in_flight_metadata_fill_observes_disqualification() {
    let auth = authority();
    let store = Store::new(4);
    store
        .begin_fill(&auth, "a")
        .insert_with(b"old", "v", proof(), |_| {
            store.mark_unqualified(&auth, "a");
            Credit::Unbudgeted
        });
    assert!(matches!(store.held(&auth, "a"), Held::Unqualified));
    assert_eq!(store.memory_stats().charged, 0);
}

#[cfg(feature = "host-integration")]
#[test]
fn metadata_shrink_returns_grant_and_charges_one_refusal() {
    let auth = authority();
    let store = Store::new(4);
    let ledger = crate::reuse::ranges::instance::ledger();
    let before = ledger.pending_count();
    store
        .begin_fill(&auth, "a")
        .insert_with(b"body", "v", proof(), |_| {
            store.set_max_bytes(3);
            Credit::Granted(73)
        });
    assert_eq!(ledger.pending_count(), before + 1);
    assert_eq!(store.memory_stats().rejected, 4);
    assert!(matches!(store.held(&auth, "a"), Held::Absent));
}

#[test]
fn discard_fences_a_grant_in_flight_for_only_that_authority() {
    let auth = authority();
    let peer = Authority {
        fingerprint: [8; 32],
        ..authority()
    };
    let store = Store::new(8);
    store
        .begin_fill(&auth, "a")
        .insert_with(b"old", "v", proof(), |_| {
            store
                .begin_fill(&peer, "a")
                .insert_with(b"peer", "v", proof(), |_| {
                    store.discard(&auth, "a");
                    Credit::Unbudgeted
                });
            Credit::Unbudgeted
        });
    assert!(matches!(store.held(&auth, "a"), Held::Absent));
    assert!(matches!(store.held(&peer, "a"), Held::Stored { .. }));
}

#[test]
fn only_the_active_load_can_publish_and_cancellation_releases_the_key() {
    let auth = authority();
    let store = Store::new(8);
    let first = store.begin_fill(&auth, "a");
    store
        .begin_fill(&auth, "a")
        .insert_with(b"racing", "v1", proof(), |_| panic!("second grant"));
    drop(first);
    assert!(store.lock().pending.is_empty());
    let canceled = store.begin_fill(&auth, "a");
    store.discard(&auth, "a");
    let current = store.begin_fill(&auth, "a");
    canceled.insert_with(b"stale", "v1", proof(), |_| panic!("stale grant"));
    current.insert(b"current", "v2", proof());
    assert!(matches!(store.held(&auth, "a"), Held::Stored { bytes, .. } if &*bytes == b"current"));
    assert!(store.lock().pending.is_empty());
}

#[cfg(feature = "host-integration")]
#[test]
fn disabling_retention_cancels_a_pending_fill_even_after_reenable() {
    let auth = authority();
    let store = Store::new(4);
    let pending = store.begin_fill(&auth, "a");
    store.set_max_bytes(0);
    let disabled = store.begin_fill(&auth, "a");
    store.insert(&auth, "b", b"body", "v1", proof());
    assert_eq!(store.memory_stats().rejected, 4);
    store.set_max_bytes(4);
    disabled.insert_with(b"old", "v1", proof(), |_| panic!("disabled grant"));
    pending.insert_with(b"old", "v1", proof(), |_| panic!("revived grant"));
    assert!(matches!(store.held(&auth, "a"), Held::Absent));
}
