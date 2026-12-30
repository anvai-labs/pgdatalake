//! Tests for the store of metadata objects (specs/lakehouse/23-reader-reuse.md
//! §6). A store of its own for each test: the per-backend store is
//! process-global here and the harness runs tests in parallel.

use super::store::{Authority, Held, Store};
use crate::reuse::test_origin::etag;
use crate::storage::S3Options;

fn options() -> S3Options {
    S3Options {
        endpoint: Some("http://origin-a".into()),
        region: Some("us-east-1".into()),
        access_key_id: Some("key-a".into()),
        secret_access_key: Some("secret-a".into()),
        path_style: true,
    }
}

fn kept(store: &Store, authority: &Authority, key: &str, bytes: &[u8]) {
    store.insert(
        authority,
        key,
        bytes,
        &etag(bytes),
        crate::reuse::metadata_age::asking(),
    );
}

// Match the validator's two steps when a probe detects a new object.
fn replace(store: &Store, authority: &Authority, key: &str, bytes: &[u8]) {
    let Held::Stored { bytes: checked, .. } = store.held(authority, key) else {
        panic!("replacement requires a stored generation");
    };
    store.retire_changed(authority, key, &checked);
    kept(store, authority, key, bytes);
}

#[test]
fn tracked_memory_counts_served_released_evicted_rejected_and_held() {
    let authority = Authority::s3("bucket", &options());
    let store = Store::new(250);
    kept(&store, &authority, "a", b"12345678");
    assert_eq!(store.memory_stats().charged, 8);
    assert!(matches!(store.held(&authority, "a"), Held::Stored { .. }));
    assert_eq!(store.memory_stats().served, 8);
    // A replacement releases the old payload.
    replace(&store, &authority, "a", b"1234");
    assert_eq!(
        (store.memory_stats().charged, store.memory_stats().released),
        (4, 8)
    );
    // Past the cap: never taken.
    kept(&store, &authority, "big", &[7u8; 300]);
    assert_eq!(store.memory_stats().rejected, 300);
    // A discard releases.
    assert!(store.discard(&authority, "a"));
    assert_eq!(store.memory_stats().released, 12);
    kept(&store, &authority, "x", &[1u8; 100]);
    kept(&store, &authority, "y", &[2u8; 100]);
    // A reader outside the store still holds y's buffer: sampled as held.
    let Held::Stored { bytes, .. } = store.held(&authority, "y") else {
        unreachable!();
    };
    assert_eq!(store.memory_stats().held, 100);
    drop(bytes);
    assert_eq!(store.memory_stats().held, 0);
    // A lower cap evicts the longest unused, x.
    store.set_max_bytes(150);
    let stats = store.memory_stats();
    assert_eq!((stats.charged, stats.evicted, stats.entries), (100, 100, 1));
}

fn is_stored(store: &Store, authority: &Authority, key: &str) -> bool {
    matches!(store.held(authority, key), Held::Stored { .. })
}

/// The cap counts payload bytes. Past it the entry used longest ago goes;
/// what is kept is touched by a lookup. An object larger than the cap is
/// never kept, and lowering the cap evicts until what is held fits.
#[test]
fn reuse_store_evicts_by_byte_cap() {
    let authority = Authority::s3("bucket", &options());
    let store = Store::new(250);
    kept(&store, &authority, "a", &[0u8; 100]);
    kept(&store, &authority, "b", &[1u8; 100]);
    // a is used again; b is now the entry used longest ago
    assert!(is_stored(&store, &authority, "a"));
    kept(&store, &authority, "c", &[2u8; 100]);
    assert_eq!(store.stats(), (2, 200), "c evicted b, a survives");
    assert!(is_stored(&store, &authority, "a"));
    assert!(matches!(store.held(&authority, "b"), Held::Absent));
    assert!(is_stored(&store, &authority, "c"));

    // larger than the whole cap: passed over, nothing evicted
    kept(&store, &authority, "d", &[3u8; 300]);
    assert_eq!(store.stats(), (2, 200));
    assert!(matches!(store.held(&authority, "d"), Held::Absent));

    // replacing an entry charges the new bytes only
    replace(&store, &authority, "a", &[4u8; 120]);
    assert_eq!(store.stats(), (2, 220));
    match store.held(&authority, "a") {
        Held::Stored { bytes, e_tag, .. } => {
            assert_eq!(bytes.len(), 120);
            assert_eq!(&*e_tag, etag(&[4u8; 120]));
        }
        _ => panic!("a is kept"),
    }

    // lowering the cap evicts the entry used longest ago first
    store.set_max_bytes(150);
    assert_eq!(store.stats(), (1, 120), "c goes, a was looked at last");
    assert!(is_stored(&store, &authority, "a"));
    store.set_max_bytes(0);
    assert_eq!(store.stats(), (0, 0));
    assert!(matches!(store.held(&authority, "a"), Held::Absent));
}

/// What a provider answered unqualified is remembered: its reads never fill
/// the store again, and what was held for it is dropped. The memory is
/// bounded: past its capacity the oldest is forgotten and may be probed
/// again by a later read.
#[test]
fn an_unqualified_object_is_never_filled_again() {
    let authority = Authority::s3("bucket", &options());
    let store = Store::new(1 << 20);
    kept(&store, &authority, "a", &[0u8; 10]);
    store.mark_unqualified(&authority, "a");
    assert!(matches!(store.held(&authority, "a"), Held::Unqualified));
    kept(&store, &authority, "a", &[0u8; 10]);
    assert!(matches!(store.held(&authority, "a"), Held::Unqualified));
    assert_eq!(store.stats(), (0, 0));

    for number in 0..=super::store::UNQUALIFIED_MEMORY {
        store.mark_unqualified(&authority, &format!("q{number}"));
    }
    assert!(
        matches!(store.held(&authority, "a"), Held::Absent),
        "the oldest unqualified object is forgotten"
    );
    assert!(
        matches!(store.held(&authority, "q0"), Held::Absent),
        "and the next one after it"
    );
    assert!(
        matches!(store.held(&authority, "q1"), Held::Unqualified),
        "later ones are remembered"
    );
}

/// Unqualification is a removal like any other: its bytes leave `charged`
/// and are counted as released. `held` is resident sharing only, so a reader
/// that still holds the removed payload keeps valid bytes that the document
/// no longer weighs; the ledger of M1 charges them through their last
/// reference.
#[test]
fn unqualification_releases_what_a_surviving_reader_still_holds() {
    let authority = Authority::s3("bucket", &options());
    let store = Store::new(1 << 20);
    kept(&store, &authority, "a", b"12345678");
    let Held::Stored { bytes, .. } = store.held(&authority, "a") else {
        unreachable!();
    };
    assert_eq!(store.memory_stats().held, 8);
    store.mark_unqualified(&authority, "a");
    let stats = store.memory_stats();
    assert_eq!(
        (stats.charged, stats.released, stats.held, stats.entries),
        (0, 8, 0, 0)
    );
    // The reader's buffer outlives the entry.
    assert_eq!(&*bytes, b"12345678");
}

/// A discard drops exactly the entry named, and says whether there was one.
#[test]
fn discard_drops_the_entry_named() {
    let authority = Authority::s3("bucket", &options());
    let store = Store::new(1 << 20);
    kept(&store, &authority, "a", &[0u8; 10]);
    kept(&store, &authority, "b", &[0u8; 10]);
    assert!(store.discard(&authority, "a"));
    assert!(!store.discard(&authority, "a"));
    assert!(is_stored(&store, &authority, "b"));
    assert_eq!(store.stats(), (1, 10));
}

/// The entry key's principal is the whole connection identity and the
/// bucket: each part alone makes another principal, so nothing is shared
/// across credentials, endpoints, regions or buckets.
#[test]
fn the_store_key_changes_with_every_part_of_the_principal() {
    let base = options();
    let authority = Authority::s3("bucket", &base);
    assert_ne!(authority, Authority::s3("another-bucket", &base));
    for other in [
        S3Options {
            endpoint: Some("http://origin-b".into()),
            ..base.clone()
        },
        S3Options {
            region: Some("eu-west-1".into()),
            ..base.clone()
        },
        S3Options {
            access_key_id: Some("key-b".into()),
            ..base.clone()
        },
        S3Options {
            secret_access_key: Some("secret-b".into()),
            ..base.clone()
        },
    ] {
        assert_ne!(authority, Authority::s3("bucket", &other), "{other:?}");
    }
    // the same principal twice is the same key, and holds no credential
    assert_eq!(authority, Authority::s3("bucket", &base));
    let shown = format!("{authority:?}");
    assert!(
        !shown.contains("key-a") && !shown.contains("secret-a"),
        "{shown}"
    );
}

#[test]
fn an_oversized_replacement_must_not_leave_the_old_generation_visible() {
    let auth = Authority::s3("bucket", &options());
    let store = Store::new(4);
    kept(&store, &auth, "k", b"old");
    let Held::Stored { bytes, .. } = store.held(&auth, "k") else {
        panic!("missing first generation")
    };
    replace(&store, &auth, "k", b"newer");
    assert!(matches!(store.held(&auth, "k"), Held::Absent));
    let stats = store.memory_stats();
    assert_eq!((stats.charged, stats.released, stats.rejected), (0, 3, 5));
    assert_eq!(&*bytes, b"old");
}
