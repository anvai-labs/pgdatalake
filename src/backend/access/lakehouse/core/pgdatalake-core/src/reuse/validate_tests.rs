//! Tests for the validator of stored metadata (specs/lakehouse/23-reader-reuse.md
//! §6), the denial tests in the order spec 21 §6.3 sets.
//!
//! The origin's own record is the oracle for requests; the validator's
//! ledger is process-global, so an exact count comes from this thread's
//! capture. The store is process-global too: every origin listens on a
//! port of its own, so no test's entries reach another's principal.

use crate::reuse::meter::RequestCounters;
use crate::reuse::scope::{self, ReuseScope};
use crate::reuse::store::{self, Authority, Counters, Held, ReuseMetadata};
use crate::reuse::test_origin::{
    self, Answer, Origin, Served, DEFAULT_KEY, DEFAULT_WAREHOUSE, LIST, MANIFEST, METADATA,
    METADATA_V2, WALK,
};
use crate::reuse::validate;
use crate::session::{CatalogClient, S3ClientOptions};
use crate::storage::{Location, S3Options, StorageError, StorageIo};

/// A valid manifest other than the table's own: the second of a two-manifest
/// table, naming a file of its own.
fn other_manifest() -> Vec<u8> {
    test_origin::table_objects_with(2)
        .remove("/fixture/table/metadata/mn2.avro")
        .unwrap()
}

fn catalog(config: u64, load_table: u64) -> RequestCounters {
    RequestCounters {
        config,
        load_table,
        ..RequestCounters::default()
    }
}

fn ledger(
    validate_gets: u64,
    validated_reuses: u64,
    invalidated_discards: u64,
    auth_failures: u64,
) -> Counters {
    Counters {
        validate_gets,
        validated_reuses,
        invalidated_discards,
        auth_failures,
        ..Counters::default()
    }
}

/// Validate mode on this thread for the test's duration.
fn validated() -> store::ModeOverride {
    // Every test here plans scans that share nothing unless it says so: a
    // fresh backend's `lakehouse.reuse_scope` is not relied on.
    scope::set_mode(ReuseScope::Off);
    store::test_mode(ReuseMetadata::Validate)
}

/// The storage options a scan of `origin` through `access_key` reads with.
fn options(origin: &Origin, access_key: &str, secret: &str) -> S3Options {
    S3Options {
        endpoint: Some(origin.endpoint.clone()),
        region: Some("us-east-1".into()),
        access_key_id: Some(access_key.into()),
        secret_access_key: Some(secret.into()),
        path_style: true,
    }
}

fn authority(origin: &Origin, access_key: &str, secret: &str) -> Authority {
    Authority::s3("fixture", &options(origin, access_key, secret))
}

/// The object key of a `s3://fixture/...` location.
fn key(uri: &str) -> String {
    uri.trim_start_matches("s3://fixture/").to_string()
}

fn held(origin: &Origin, uri: &str) -> Held {
    store::global().held(&authority(origin, DEFAULT_KEY, "secret-a"), &key(uri))
}

fn scan(origin: &Origin) -> (i64, usize, RequestCounters) {
    origin.scan("", "secret-a", None)
}

fn try_scan(origin: &Origin) -> Result<(i64, usize), StorageError> {
    origin.try_scan_in(DEFAULT_KEY, "secret-a")
}

fn probes(served: &[Served]) -> Vec<&Served> {
    served.iter().filter(|served| served.is_probe()).collect()
}

fn whole_gets(served: &[Served]) -> Vec<&Served> {
    served
        .iter()
        .filter(|served| served.is_whole_get())
        .collect()
}

/// Warms the table's objects in validate mode: a cold walk.
fn warm(origin: &Origin) {
    let _validated = validated();
    assert_eq!(scan(origin).0, 42);
}

/// The control: with the setting off every walk is a plain one, whatever
/// the store holds, and the validator counts nothing.
#[test]
fn reuse_off_reproduces_the_baseline_request_counts() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    scope::set_mode(ReuseScope::Off);
    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).2, catalog(1, 1));
    assert_eq!(scan(&origin).2, catalog(1, 1));
    let served = origin.since(mark);
    assert_eq!(served.len(), 2 * WALK);
    assert!(
        served
            .iter()
            .all(|served| served.is_whole_get() || served.path.starts_with("/v1/")),
        "no conditional header and no range with the setting off: {served:?}"
    );
    assert_eq!(store::end_capture(), Counters::default());
    assert!(
        matches!(held(&origin, METADATA), Held::Absent),
        "nothing is kept"
    );

    // Warm under validate, then off again: the next walk is plain, and the
    // one under validate asks the provider.
    warm(&origin);
    scope::set_mode(ReuseScope::Off);
    let mark = origin.mark();
    assert_eq!(scan(&origin).0, 42);
    assert_eq!(
        origin.since(mark).len(),
        WALK,
        "a plain walk with the setting off, the store notwithstanding"
    );
    let served = origin.since(mark);
    assert_eq!(probes(&served).len(), 0);
    {
        let _validated = validated();
        let mark = origin.mark();
        assert_eq!(scan(&origin).0, 42);
        assert_eq!(probes(&origin.since(mark)).len(), WALK - 2);
    }
}

/// The happy path, and spec 21 §6.1's probe: a cold walk fetches whole;
/// every later walk asks the provider with one signed byte per object,
/// `Range: bytes=0-0` and `If-None-Match`, never a HEAD, and serves the
/// stored bytes only on the 304. The rows are the cold walk's.
#[test]
fn a_stored_object_is_served_only_after_its_one_byte_validation() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let _validated = validated();
    store::begin_capture();
    let mark = origin.mark();
    let cold = scan(&origin);
    assert_eq!((cold.0, cold.1), (42, 1));
    assert_eq!(cold.2, catalog(1, 1));
    let served = origin.since(mark);
    assert_eq!(probes(&served).len(), 0, "a cold walk probes nothing");
    assert_eq!(whole_gets(&served).len(), WALK - 2);
    assert_eq!(store::end_capture(), Counters::default());

    for _ in 0..2 {
        store::begin_capture();
        let mark = origin.mark();
        // A validated read copies the stored bytes out to the scan: counted
        // apart from the candidate lookups (memory plan M0). The store is
        // process-wide and tests run in parallel, so only growth is asserted.
        let copied = store::global().memory_stats().copied;
        let warm = scan(&origin);
        assert!(store::global().memory_stats().copied > copied);
        assert_eq!(
            (warm.0, warm.1),
            (42, 1),
            "the stored bytes plan the same scan"
        );
        assert_eq!(warm.2, catalog(1, 1), "the catalog is still walked");
        let served = origin.since(mark);
        assert_eq!(served.len(), WALK, "one request per object, none saved");
        assert!(
            whole_gets(&served).is_empty(),
            "no object is fetched whole: {served:?}"
        );
        let asked = probes(&served);
        assert_eq!(asked.len(), WALK - 2, "{served:?}");
        assert_eq!(store::end_capture(), ledger(3, 3, 0, 0));
        for probe in asked {
            assert_eq!(probe.method, tiny_http::Method::Get);
            assert_eq!(probe.byte_range, Some((0, Some(0))));
            assert_eq!(probe.status, 304);
            assert_eq!(
                probe.access_key, DEFAULT_KEY,
                "signed by the scan's credentials"
            );
            assert!(probe.if_match.is_none());
            let object = origin.object(&probe.path).expect("the object probed");
            assert_eq!(
                probe.if_none_match.as_deref(),
                Some(test_origin::etag(&object).as_str()),
                "the validator the object was served with"
            );
        }
    }
    for uri in [METADATA, LIST, MANIFEST] {
        assert!(matches!(held(&origin, uri), Held::Stored { .. }), "{uri}");
    }
    // A 304 is a ranged read with no body. Capture this scan only. Another
    // test can reset the process counters while the provider is replying.
    crate::storage::begin_origin_capture();
    assert_eq!(scan(&origin).0, 42);
    let counted = crate::storage::end_origin_capture();
    assert_eq!(counted.range_gets, 3);
    assert_eq!(counted.range_bytes, 0);
}

/// Spec 21 §6.3 (1): unchanged-credential revocation. The provider revokes
/// access between two statements, credentials unchanged. The next
/// statement's probe is refused, and the statement returns nothing: an
/// error, before a row or a plan. The entry is dropped, so a statement
/// after access returns fetches the object again.
#[test]
fn validated_reuse_fails_closed_when_the_provider_revokes_between_statements() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    assert_eq!(scan(&origin).0, 42);

    origin.revoke(true);
    store::begin_capture();
    let mark = origin.mark();
    let denied = try_scan(&origin);
    assert!(
        matches!(&denied, Err(StorageError::ReadDenied(message)) if message == "object provider denied access"),
        "{denied:?}"
    );
    let served = origin.since(mark);
    assert_eq!(
        served.len(),
        3,
        "config, loadTable and one probe: {served:?}"
    );
    let probe = probes(&served).first().copied().expect("one probe");
    assert_eq!(
        (probe.path.as_str(), probe.status),
        (test_origin::object_path(METADATA).as_str(), 403)
    );
    assert_eq!(store::end_capture(), ledger(1, 0, 0, 1));
    assert!(
        matches!(held(&origin, METADATA), Held::Absent),
        "the refused entry is dropped"
    );
    assert!(
        matches!(held(&origin, LIST), Held::Stored { .. }),
        "the others are not"
    );

    // access returns: the dropped object is fetched again, the others validated
    origin.revoke(false);
    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).0, 42);
    let served = origin.since(mark);
    assert_eq!(probes(&served).len(), 2, "{served:?}");
    assert_eq!(
        whole_gets(&served)
            .iter()
            .map(|served| served.path.as_str())
            .collect::<Vec<_>>(),
        [test_origin::object_path(METADATA).as_str()]
    );
    assert_eq!(store::end_capture(), ledger(2, 2, 0, 0));
    store::begin_capture();
    scan(&origin);
    assert_eq!(store::end_capture(), ledger(3, 3, 0, 0), "all three again");
}

/// Spec 21 §6.3 (2): single-object denial. Of a two-manifest snapshot the
/// provider refuses one manifest's probe. That object's contribution is
/// nothing: the scan has no plan, so it returns no rows at all. The refused
/// manifest's entry is dropped and only that one.
#[test]
fn validated_reuse_denies_a_single_object() {
    let origin = Origin::start(test_origin::table_objects_with(2), METADATA);
    let refused = "s3://fixture/table/metadata/mn2.avro";
    let kept_manifest = "s3://fixture/table/metadata/mn1.avro";
    warm(&origin);
    let _validated = validated();
    assert_eq!(scan(&origin).1, 2);

    origin.script(&test_origin::object_path(refused), Answer::Status(403));
    store::begin_capture();
    let mark = origin.mark();
    assert!(matches!(
        try_scan(&origin),
        Err(StorageError::ReadDenied(_))
    ));
    let served = origin.since(mark);
    let asked = probes(&served);
    assert_eq!(asked.len(), 4, "{served:?}");
    assert_eq!(
        asked.iter().map(|probe| probe.status).collect::<Vec<_>>(),
        [304, 304, 304, 403]
    );
    assert_eq!(asked[3].path, test_origin::object_path(refused));
    assert_eq!(store::end_capture(), ledger(4, 3, 0, 1));
    assert!(matches!(held(&origin, refused), Held::Absent));
    assert!(matches!(held(&origin, kept_manifest), Held::Stored { .. }));
    assert!(matches!(held(&origin, METADATA), Held::Stored { .. }));

    // the refusal over, the denied manifest is fetched and the scan is whole
    store::begin_capture();
    assert_eq!(scan(&origin).1, 2);
    assert_eq!(store::end_capture(), ledger(3, 3, 0, 0));
}

/// Spec 21 §6.3 (3): sibling root and credentials. An entry belongs to the
/// principal that obtained it. Other storage keys, another endpoint with
/// byte-identical objects, another bucket: each fetches for itself and
/// probes nothing it did not store. A bound read's handle has no principal
/// in the store at all.
#[test]
fn validated_reuse_never_crosses_sibling_roots_or_credentials() {
    let objects = test_origin::table_objects();
    let origin = Origin::start(objects.clone(), METADATA);
    {
        let _validated = validated();
        assert_eq!(
            origin
                .scan_in(DEFAULT_WAREHOUSE, "key-a", "", "secret-a", None)
                .1,
            1
        );
    }

    // other storage keys: a plain walk, signed by them, and its own entries
    let _validated = validated();
    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(
        origin
            .scan_in(DEFAULT_WAREHOUSE, "key-b", "", "secret-b", None)
            .1,
        1
    );
    let served = origin.since(mark);
    assert_eq!(served.len(), WALK, "{served:?}");
    assert!(
        probes(&served).is_empty(),
        "nothing of key-a's is asked about"
    );
    for served in served
        .iter()
        .filter(|served| !served.path.starts_with("/v1/"))
    {
        assert_eq!(served.access_key, "key-b", "{}", served.path);
        assert!(served.is_whole_get());
    }
    assert_eq!(store::end_capture(), Counters::default());
    assert!(matches!(
        store::global().held(&authority(&origin, "key-a", "secret-a"), &key(MANIFEST)),
        Held::Stored { .. }
    ));
    assert!(
        matches!(
            store::global().held(&authority(&origin, "key-b", "secret-b"), &key(MANIFEST)),
            Held::Stored { .. }
        ),
        "the other credentials hold an entry of their own"
    );
    // the first principal's entries are its own, and still serve it
    store::begin_capture();
    let mark = origin.mark();
    origin.scan_in(DEFAULT_WAREHOUSE, "key-a", "", "secret-a", None);
    let served = origin.since(mark);
    let asked = probes(&served);
    assert_eq!(asked.len(), WALK - 2);
    assert!(asked.iter().all(|probe| probe.access_key == "key-a"));
    assert_eq!(store::end_capture(), ledger(3, 3, 0, 0));

    // a sibling root: another endpoint with byte-identical objects
    let twin = Origin::start(objects, METADATA);
    store::begin_capture();
    let mark = twin.mark();
    assert_eq!(
        twin.scan_in(DEFAULT_WAREHOUSE, "key-a", "", "secret-a", None)
            .1,
        1
    );
    let served = twin.since(mark);
    assert_eq!(whole_gets(&served).len(), WALK - 2, "{served:?}");
    assert!(
        probes(&served).is_empty(),
        "the twin root's objects are fetched for themselves"
    );
    assert_eq!(store::end_capture(), Counters::default());
    assert_ne!(
        authority(&origin, "key-a", "secret-a"),
        authority(&twin, "key-a", "secret-a")
    );
}

/// Spec 21 §6.3 (4): replacement after validation. The provider replaces
/// an object under its name; the probe sees the new validator (206), and
/// the read behind it is bound to that generation with `If-Match`. Replaced
/// again before the read: the `If-Match` fails and the statement errors,
/// never reading two generations of one object. The entry is dropped.
#[test]
fn validated_reuse_errors_when_an_object_is_replaced_after_validation() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(METADATA);
    let first = origin.object(&path).expect("the metadata object");
    // in place, under the name it had: the version whose snapshot is 43
    origin.replace(
        &path,
        origin
            .object(&test_origin::object_path(METADATA_V2))
            .unwrap(),
    );
    let second = origin.object(&path).unwrap();
    // the probe is answered as usual; the read behind `If-Match` is not
    origin.script(&path, Answer::Natural);
    origin.script(&path, Answer::Status(412));

    store::begin_capture();
    let mark = origin.mark();
    let error = try_scan(&origin);
    assert!(
        matches!(&error, Err(StorageError::Decode(message)) if message.contains("replaced after its validation")),
        "{error:?}"
    );
    let served = origin.since(mark);
    let probe = probes(&served).first().copied().expect("the probe");
    assert_eq!(probe.status, 206);
    assert_eq!(
        probe.if_none_match.as_deref(),
        Some(test_origin::etag(&first).as_str())
    );
    let pinned = served
        .iter()
        .find(|served| served.if_match.is_some())
        .expect("the pinned read");
    assert_eq!(pinned.status, 412);
    assert_eq!(
        pinned.if_match.as_deref(),
        Some(test_origin::etag(&second).as_str())
    );
    assert_eq!(
        served.len(),
        4,
        "config, loadTable, probe, pinned read: {served:?}"
    );
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    assert!(matches!(held(&origin, METADATA), Held::Absent));

    // the next statement fetches what is there now: snapshot 43, no tasks
    let mark = origin.mark();
    assert_eq!(try_scan(&origin).unwrap(), (43, 0));
    assert!(
        probes(&origin.since(mark)).is_empty(),
        "a plain walk after the error"
    );
}

/// The replacement without the race: the probe's 206 names the new
/// validator, the read behind `If-Match` brings the new bytes, the entry is
/// replaced and the scan sees the new content.
#[test]
fn a_replaced_object_is_fetched_again_and_replaces_its_entry() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(METADATA);
    let second = origin
        .object(&test_origin::object_path(METADATA_V2))
        .unwrap();
    origin.replace(&path, second.clone());

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).0, 43, "the scan plans the replaced metadata");
    let served = origin.since(mark);
    let probe = probes(&served).first().copied().expect("the probe");
    assert_eq!(probe.status, 206);
    let pinned = served
        .iter()
        .find(|served| served.if_match.is_some())
        .expect("the pinned read");
    assert_eq!(
        pinned.if_match.as_deref(),
        Some(test_origin::etag(&second).as_str())
    );
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    match held(&origin, METADATA) {
        Held::Stored { bytes, e_tag, .. } => {
            assert_eq!(&*bytes, second.as_slice());
            assert_eq!(&*e_tag, test_origin::etag(&second));
        }
        _ => panic!("the new bytes replace the entry"),
    }
    // and the new entries, this snapshot's empty manifest list included, are
    // validated like any other
    store::begin_capture();
    assert_eq!(scan(&origin).0, 43);
    assert_eq!(store::end_capture(), ledger(2, 2, 0, 0));
}

/// A read behind `If-Match` that fails for no reason the validator knows
/// still leaves nothing stale behind: the 206 showed what was held is not
/// the object, so the entry goes whatever the failure was. (A store that
/// does not retry, so the failure is immediate.)
#[test]
fn a_failed_refetch_drops_the_entry_the_probe_showed_stale() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(METADATA);
    origin.replace(
        &path,
        origin
            .object(&test_origin::object_path(METADATA_V2))
            .unwrap(),
    );
    let s3 = options(&origin, DEFAULT_KEY, "secret-a");
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("fixture")
        .with_endpoint(origin.endpoint.clone())
        .with_region("us-east-1")
        .with_access_key_id(DEFAULT_KEY)
        .with_secret_access_key("secret-a")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_retry(object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let io = StorageIo::test_handle(Box::new(store), "test-failing-refetch")
        .test_with_authority("fixture", &s3);
    // the probe is answered as usual (206: replaced); the read behind
    // If-Match fails
    origin.script(&path, Answer::Natural);
    origin.script(&path, Answer::Status(503));

    store::begin_capture();
    assert!(matches!(
        validate::read(&io, &key(METADATA)),
        Err(StorageError::Http(_))
    ));
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    assert!(
        matches!(held(&origin, METADATA), Held::Absent),
        "nothing stale is kept"
    );
    // the next read is a plain one, of what is there now
    assert_eq!(
        validate::read(&io, &key(METADATA)).unwrap(),
        origin.object(&path).unwrap()
    );
    assert!(matches!(held(&origin, METADATA), Held::Stored { .. }));
}

/// A provider that answers a ranged conditional GET with the full object
/// is unqualified for the validator: the plain fetch follows, the entry is
/// dropped, and the object is never filled, so no later statement pays the
/// probe again.
#[test]
fn full_body_answer_to_a_ranged_probe_is_unqualified_not_reused() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    origin.script(&test_origin::object_path(MANIFEST), Answer::FullBody);

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    let probe = *probes(&served).last().expect("the probe");
    assert_eq!(probe.status, 200, "the full body to the ranged probe");
    assert_eq!(
        whole_gets(&served)
            .iter()
            .map(|served| served.path.as_str())
            .collect::<Vec<_>>(),
        [test_origin::object_path(MANIFEST).as_str()],
        "then the plain fetch: {served:?}"
    );
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Unqualified));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(
        probes(&served).len(),
        2,
        "the unqualified object is not probed again"
    );
    assert_eq!(whole_gets(&served).len(), 1);
    assert_eq!(store::end_capture(), ledger(2, 2, 0, 0));
    assert!(
        matches!(held(&origin, MANIFEST), Held::Unqualified),
        "never filled"
    );
}

/// A probe the provider cannot answer as a validator: the object is gone
/// (404). The statement fails not-found, as a plain read would, and the
/// entry is dropped.
#[test]
fn an_object_the_provider_no_longer_has_is_not_found_and_dropped() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    let bytes = origin.object(&path).unwrap();
    origin.remove(&path);

    store::begin_capture();
    assert!(matches!(try_scan(&origin), Err(StorageError::NotFound(_))));
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));

    origin.replace(&path, bytes);
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(whole_gets(&served).len(), 1, "fetched again, not probed");
}

/// A range the object cannot satisfy (416) is not a validator's answer: the
/// entry is dropped and the object fetched plainly, and it is never filled.
#[test]
fn a_range_the_object_cannot_satisfy_drops_the_entry_and_refetches() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    origin.script(&path, Answer::Status(416));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(probes(&served).last().unwrap().status, 416);
    assert_eq!(
        whole_gets(&served)
            .iter()
            .map(|served| served.path.as_str())
            .collect::<Vec<_>>(),
        [path.as_str()]
    );
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Unqualified));
}

/// A probe answered with 206 for another range than the one asked is not
/// the validator's answer either: unqualified, plain fetch, never filled.
#[test]
fn a_probe_answered_with_another_range_is_unqualified() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    origin.script(&path, Answer::Partial("bytes 0-4/8", vec![0; 5]));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(probes(&served).last().unwrap().status, 206);
    assert_eq!(whole_gets(&served).len(), 1, "the plain fetch follows");
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Unqualified));
}

/// A 206 that names the byte the probe asked for but carries another body
/// is not the validator's answer either: nothing is read behind `If-Match`,
/// a plain fetch of that object follows, the probe is not a ranged read in
/// `origin_stats()`, and the object is unqualified from there on (spec 23
/// §6).
#[test]
fn a_206_with_another_body_than_the_byte_it_asked_for_is_unqualified() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    let length = origin.object(&path).expect("the manifest is served").len();
    let content_range = Box::leak(format!("bytes 0-0/{length}").into_boxed_str());
    origin.script(&path, Answer::Partial(content_range, vec![0; 2]));

    store::begin_capture();
    crate::storage::begin_origin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    let counted = crate::storage::end_origin_capture();
    assert_eq!(probes(&served).last().unwrap().status, 206);
    // not a replaced object: nothing is read behind `If-Match`
    assert!(
        served.iter().all(|served| served.if_match.is_none()),
        "{served:?}"
    );
    assert_eq!(
        whole_gets(&served)
            .iter()
            .map(|served| served.path.as_str())
            .collect::<Vec<_>>(),
        [path.as_str()],
        "the plain fetch follows, of that object: {served:?}"
    );
    // The two probes answered 304 count as ranged reads. This one, which
    // failed before its body was read, does not.
    assert_eq!(
        (counted.range_gets, counted.whole_gets),
        (2, 1),
        "a probe with another body is not a ranged read: {counted:?}"
    );
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Unqualified));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(
        probes(&served).len(),
        2,
        "the unqualified object is not probed again"
    );
    assert_eq!(
        whole_gets(&served)
            .iter()
            .map(|served| served.path.as_str())
            .collect::<Vec<_>>(),
        [path.as_str()],
        "it is fetched plainly: {served:?}"
    );
    assert_eq!(store::end_capture(), ledger(2, 2, 0, 0));
}

/// A provider that fails the probe and the plain read alike taught nothing:
/// the statement fails with the provider's error, and the entry stays for a
/// later probe. (A store that does not retry, so the failure is immediate.)
#[test]
fn a_failed_provider_raises_and_the_entry_stays() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let s3 = options(&origin, DEFAULT_KEY, "secret-a");
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("fixture")
        .with_endpoint(origin.endpoint.clone())
        .with_region("us-east-1")
        .with_access_key_id(DEFAULT_KEY)
        .with_secret_access_key("secret-a")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_retry(object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let io = StorageIo::test_handle(Box::new(store), "test-failing-provider")
        .test_with_authority("fixture", &s3);
    let path = test_origin::object_path(MANIFEST);
    crate::storage::begin_origin_capture();

    origin.script(&path, Answer::Status(503));
    origin.script(&path, Answer::Status(503));
    store::begin_capture();
    assert!(matches!(
        validate::read(&io, &key(MANIFEST)),
        Err(StorageError::Http(_))
    ));
    assert_eq!(
        store::end_capture(),
        ledger(1, 0, 0, 0),
        "a failed probe has no outcome"
    );
    assert!(
        matches!(held(&origin, MANIFEST), Held::Stored { .. }),
        "nothing was learned"
    );
    let counted = crate::storage::end_origin_capture();
    assert_eq!(counted.range_gets, 0, "a failed probe is no ranged read");
    assert_eq!(counted.range_bytes, 0);

    // the provider is back: the entry is asked about, and serves
    let mark = origin.mark();
    assert_eq!(
        validate::read(&io, &key(MANIFEST)).unwrap(),
        origin.object(&path).unwrap()
    );
    let served = origin.since(mark);
    assert_eq!(served.len(), 1, "{served:?}");
    assert_eq!((served[0].status, served[0].is_probe()), (304, true));
}

/// A probe counts when it is sent, not once its exchange completes: to a
/// provider that cannot be reached it counts with no exchange at all, and
/// has no outcome, because the plain fetch that follows fails the same
/// way. Nothing was learned, so the entry stays. (A store that does not
/// retry, so the failure is immediate.)
#[test]
fn a_probe_to_an_unreachable_provider_counts_with_no_exchange() {
    let s3 = S3Options {
        endpoint: Some("http://127.0.0.1:9".into()),
        region: Some("us-east-1".into()),
        access_key_id: Some(DEFAULT_KEY.into()),
        secret_access_key: Some("secret-a".into()),
        path_style: true,
    };
    let authority = Authority::s3("fixture", &s3);
    let bytes = test_origin::table_objects()
        .remove(&test_origin::object_path(MANIFEST))
        .unwrap();
    let e_tag = test_origin::etag(&bytes);
    store::global().insert(
        &authority,
        &key(MANIFEST),
        &bytes,
        &e_tag,
        crate::reuse::metadata_age::asking(),
    );
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name("fixture")
        .with_endpoint("http://127.0.0.1:9")
        .with_region("us-east-1")
        .with_access_key_id(DEFAULT_KEY)
        .with_secret_access_key("secret-a")
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_retry(object_store::RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let io = StorageIo::test_handle(Box::new(store), "test-unreachable-provider")
        .test_with_authority("fixture", &s3);
    let _validated = validated();
    store::begin_capture();
    let error = validate::read(&io, &key(MANIFEST)).unwrap_err();
    assert!(
        !matches!(
            error,
            StorageError::ReadDenied(_) | StorageError::NotFound(_)
        ),
        "no answer came back: {error:?}"
    );
    assert_eq!(
        store::end_capture(),
        ledger(1, 0, 0, 0),
        "one probe, sent; no exchange, no outcome"
    );
    assert!(
        matches!(
            store::global().held(&authority, &key(MANIFEST)),
            Held::Stored { .. }
        ),
        "nothing was learned: the entry stays"
    );
}

/// A 5xx the client retries is one probe to the ledger, and the stored
/// bytes are served only once a retry is answered 304.
#[test]
fn a_probe_the_client_retries_is_one_probe_to_the_ledger() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    origin.script(&test_origin::object_path(MANIFEST), Answer::Status(503));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    let asked = probes(&served);
    assert_eq!(
        asked.iter().map(|probe| probe.status).collect::<Vec<_>>(),
        [304, 304, 503, 304],
        "the manifest's probe is retried"
    );
    assert_eq!(store::end_capture(), ledger(3, 3, 0, 0));
}

/// An object served without a strong `ETag` is fetched and never stored:
/// a weak validator compares representations that are merely equivalent.
#[test]
fn an_object_without_a_strong_etag_is_fetched_and_never_stored() {
    for tag in [None, Some("W/\"equivalent\"")] {
        let origin = Origin::start(test_origin::table_objects(), METADATA);
        let _validated = validated();
        origin.script(&test_origin::object_path(MANIFEST), Answer::Tag(tag));
        let mark = origin.mark();
        assert_eq!(scan(&origin).1, 1);
        assert!(probes(&origin.since(mark)).is_empty(), "cold");
        assert!(matches!(held(&origin, MANIFEST), Held::Absent), "{tag:?}");
        let mark = origin.mark();
        assert_eq!(scan(&origin).1, 1);
        let served = origin.since(mark);
        assert_eq!(probes(&served).len(), 2, "the others, not this one");
        assert_eq!(whole_gets(&served).len(), 1);
    }
}

/// An object replaced by one without a strong `ETag`: the 206 has nothing
/// to validate the new bytes by. What was held is dropped, the object is
/// fetched plainly, and the new bytes are not stored.
#[test]
fn a_replacement_without_a_strong_etag_ends_the_objects_reuse() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    origin.replace(&path, other_manifest());
    origin.script(&path, Answer::Tag(Some("W/\"equivalent\"")));

    store::begin_capture();
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    let served = origin.since(mark);
    assert_eq!(probes(&served).last().unwrap().status, 206);
    assert_eq!(whole_gets(&served).len(), 1, "{served:?}");
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));

    // the next walk fetches it plainly, under its strong tag, and keeps it
    let mark = origin.mark();
    scan(&origin);
    assert_eq!(whole_gets(&origin.since(mark)).len(), 1);
    assert!(matches!(held(&origin, MANIFEST), Held::Stored { .. }));
    // and the walk after that asks about it again: only the 206's read
    // declined to fill, not the object for good
    store::begin_capture();
    assert_eq!(scan(&origin).1, 1);
    assert_eq!(store::end_capture(), ledger(3, 3, 0, 0), "probed again");
}

/// A read behind `If-Match` whose body is not the length the probe named is
/// not the generation the probe validated: an error, and the entry drops.
#[test]
fn a_body_that_is_not_the_length_the_probe_named_is_an_error() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    let replacement = other_manifest();
    origin.replace(&path, replacement.clone());
    // the probe is answered as usual; the body behind If-Match is one byte
    // longer than the probe said
    let mut longer = replacement.clone();
    longer.push(0);
    origin.script(&path, Answer::Natural);
    origin.script(&path, Answer::Body(longer));

    store::begin_capture();
    let error = try_scan(&origin);
    assert!(
        matches!(&error, Err(StorageError::Decode(message)) if message.contains("not the bytes its validation named")),
        "{error:?}"
    );
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));
}

/// A read behind `If-Match` that is answered 200 under another strong
/// `ETag` is not the generation the probe named, its length notwithstanding:
/// an error, and the entry drops. Only a body of the named length under the
/// named validator replaces the entry (spec 21 §6.2: a replacement of a
/// pinned object is an error, never a silent refresh).
#[test]
fn a_refetch_answered_under_another_etag_is_an_error() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    origin.replace(&path, other_manifest());
    // the probe is answered as usual (206, the replacement's validator and
    // length); the read behind If-Match returns those bytes at that length,
    // under another strong tag
    origin.script(&path, Answer::Natural);
    origin.script(&path, Answer::Tag(Some("\"another-generation\"")));

    store::begin_capture();
    let mark = origin.mark();
    let error = try_scan(&origin);
    assert!(
        matches!(&error, Err(StorageError::Decode(message)) if message.contains("not the bytes its validation named")),
        "{error:?}"
    );
    let served = origin.since(mark);
    let pinned = served
        .iter()
        .find(|served| served.if_match.is_some())
        .expect("the pinned read");
    assert_eq!(
        (pinned.status, pinned.e_tag.as_deref()),
        (200, Some("\"another-generation\"")),
        "the answer is 200 at the right length, under another tag"
    );
    assert_eq!(store::end_capture(), ledger(3, 2, 1, 0));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));
}

/// How a validated entry meets the statement scope's block cache: the bytes
/// served after a 304 are kept under the handle that asked, so the handle's
/// next read of the object is no request (I1: the probe was its first read).
/// Another handle asks for itself.
#[test]
fn a_validated_read_is_kept_in_the_handles_block_cache() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    warm(&origin);
    let _validated = validated();
    let s3 = options(&origin, DEFAULT_KEY, "secret-a");
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: key(MANIFEST),
    };
    let expected = origin.object(&test_origin::object_path(MANIFEST)).unwrap();

    let io = StorageIo::open(&location, Some(&s3)).unwrap();
    let mark = origin.mark();
    assert_eq!(validate::read(&io, &key(MANIFEST)).unwrap(), expected);
    assert_eq!(origin.since(mark).len(), 1, "the probe");
    assert_eq!(validate::read(&io, &key(MANIFEST)).unwrap(), expected);
    assert_eq!(
        origin.since(mark).len(),
        1,
        "the handle's second read is no request"
    );
    assert_eq!(validate::read(&io, &key(MANIFEST)).unwrap(), expected);

    let other = StorageIo::open(&location, Some(&s3)).unwrap();
    assert_eq!(validate::read(&other, &key(MANIFEST)).unwrap(), expected);
    let served = origin.since(mark);
    assert_eq!(served.len(), 2, "another handle asks for itself");
    assert_eq!(served[1], served[0], "the same probe, answered the same");
}

/// A client that binds no statement (a token provider's) cannot leave its
/// observation in the statement's scope, so its second scan of a table
/// inside one statement walks again, through the statement's one handle.
fn unbound_client(origin: &Origin) -> CatalogClient {
    CatalogClient::with_provider(
        &origin.endpoint,
        DEFAULT_WAREHOUSE,
        Box::new(crate::catalog::rest::StaticToken(String::new())),
        &S3ClientOptions {
            endpoint: Some(origin.endpoint.clone()),
            region: Some("us-east-1".into()),
            access_key_id: Some(DEFAULT_KEY.into()),
            secret_access_key: Some("secret-a".into()),
            path_style: true,
        },
    )
    .unwrap()
}

/// With the setting off `metadata.json` is read as it always was: a GET on
/// every read, never from the block cache. Its path may be served with new
/// content (spec 15 §2a), and the statement's handle would otherwise serve
/// the first walk's bytes to the second. The provider replaces the object
/// in place between two scans of one statement: the second must see it.
#[test]
fn reuse_off_reads_metadata_json_by_a_get_never_from_the_block_cache() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    let _off = store::test_mode(ReuseMetadata::Off);
    let client = unbound_client(&origin);
    scope::enter(1);
    let mark = origin.mark();
    let first = client
        .scan_table(&["analytics"], "events", None, None)
        .unwrap()
        .0;
    assert_eq!((first.snapshot_id, first.tasks.len()), (42, 1));
    assert_eq!(origin.since(mark).len(), WALK, "a plain walk");

    // in place, under the name it had: the version whose snapshot is 43
    origin.replace(
        &test_origin::object_path(METADATA),
        origin
            .object(&test_origin::object_path(METADATA_V2))
            .unwrap(),
    );
    let mark = origin.mark();
    let second = client
        .scan_table(&["analytics"], "events", None, None)
        .unwrap()
        .0;
    let served = origin.since(mark);
    assert_eq!(
        (second.snapshot_id, second.tasks.len()),
        (43, 0),
        "the second scan reads the pointer's target as it is now"
    );
    assert!(
        served.iter().any(
            |served| served.path == test_origin::object_path(METADATA) && served.is_whole_get()
        ),
        "metadata.json is fetched, not served from the statement's handle: {served:?}"
    );
    assert_eq!(
        served.iter().filter(|served| served.is_whole_get()).count(),
        2,
        "metadata.json and the list it names, fetched whole: {served:?}"
    );
    scope::leave(1);
    scope::set_mode(ReuseScope::Off);
}

/// With `validate`, `metadata.json` is the validator's read, block cache
/// included: inside one statement the statement's handle serves what it
/// fetched or validated earlier in that statement, so a client that binds
/// no statement observes one snapshot in both its walks. The next
/// statement's walk asks the provider and sees the replacement.
#[test]
fn under_validate_a_statement_handle_serves_metadata_json_to_its_second_walk() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let _validated = validated();
    scope::set_mode(ReuseScope::Statement);
    let client = unbound_client(&origin);
    scope::enter(1);
    let first = client
        .scan_table(&["analytics"], "events", None, None)
        .unwrap()
        .0;
    assert_eq!((first.snapshot_id, first.tasks.len()), (42, 1));
    origin.replace(
        &test_origin::object_path(METADATA),
        origin
            .object(&test_origin::object_path(METADATA_V2))
            .unwrap(),
    );
    let mark = origin.mark();
    let second = client
        .scan_table(&["analytics"], "events", None, None)
        .unwrap()
        .0;
    let served = origin.since(mark);
    assert_eq!(
        (second.snapshot_id, second.tasks.len()),
        (42, 1),
        "one statement, one snapshot"
    );
    assert_eq!(
        served
            .iter()
            .filter(|served| !served.path.starts_with("/v1/"))
            .count(),
        0,
        "the handle serves what it read: {served:?}"
    );
    scope::leave(1);

    scope::enter(2);
    store::begin_capture();
    let mark = origin.mark();
    let next = client
        .scan_table(&["analytics"], "events", None, None)
        .unwrap()
        .0;
    assert_eq!(
        (next.snapshot_id, next.tasks.len()),
        (43, 0),
        "the next statement asks"
    );
    let served = origin.since(mark);
    assert_eq!(served.iter().filter(|served| served.is_probe()).count(), 1);
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    scope::leave(2);
    scope::set_mode(ReuseScope::Off);
}

/// Under the statement scope the second scan of a table shares the first's
/// observation and asks nothing; the next statement's first scan asks.
#[test]
fn under_the_statement_scope_only_the_first_scan_asks() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let _validated = validated();
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(scan(&origin).1, 1);
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    assert_eq!(origin.since(mark).len(), 0, "the statement's observation");
    scope::leave(1);

    scope::enter(2);
    let mark = origin.mark();
    assert_eq!(scan(&origin).1, 1);
    assert_eq!(
        probes(&origin.since(mark)).len(),
        WALK - 2,
        "the next statement validates"
    );
    scope::leave(2);
    scope::set_mode(ReuseScope::Off);
}

/// Only an unbound S3 handle carries a storage authority: a bound read's
/// objects are admitted by the read's root and never reach the store, and a
/// local store has no provider to validate with.
#[test]
fn only_an_unbound_s3_handle_carries_a_store_authority() {
    let s3 = S3Options {
        endpoint: Some("http://127.0.0.1:9".into()),
        region: Some("us-east-1".into()),
        access_key_id: Some("key".into()),
        secret_access_key: Some("secret".into()),
        path_style: true,
    };
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: "table/metadata/mn1.avro".into(),
    };
    let unbound = StorageIo::open(&location, Some(&s3)).unwrap();
    assert_eq!(
        unbound.reuse_authority(),
        Some(&Authority::s3("fixture", &s3))
    );
    assert_eq!(
        unbound.clone().reuse_authority(),
        unbound.reuse_authority(),
        "clones carry it"
    );
    assert!(StorageIo::open_bound_s3(&location, &s3)
        .unwrap()
        .reuse_authority()
        .is_none());
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let local = StorageIo::open(
        &Location::Local {
            root: dir.path().display().to_string(),
        },
        None,
    )
    .unwrap();
    assert!(local.reuse_authority().is_none());
}

#[test]
fn automatic_metadata_removal_is_one_discard_and_no_authorization_failure() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let _mode = store::test_mode(ReuseMetadata::Auto);
    scope::set_mode(ReuseScope::Off);
    assert_eq!(scan(&origin).0, 42);
    origin.remove(&test_origin::object_path(METADATA));
    store::begin_capture();
    assert!(matches!(try_scan(&origin), Err(StorageError::NotFound(_))));
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    assert!(matches!(held(&origin, METADATA), Held::Absent));
}

fn read_new_handle(origin: &Origin) -> Result<Vec<u8>, StorageError> {
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: key(MANIFEST),
    };
    let io = StorageIo::open(&location, Some(&options(origin, DEFAULT_KEY, "secret-a")))?;
    validate::read(&io, &key(MANIFEST))
}

/// Exercise the host policy code, including a change between two handles.
#[test]
fn auto_prefix_checks_each_new_handle_and_compares_the_last_byte() {
    let _restore = store::test_mode(ReuseMetadata::Auto);
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let path = test_origin::object_path(MANIFEST);
    let read = || read_new_handle(&origin);
    let body = vec![7; 2049];
    origin.replace(&path, body.clone());
    assert_eq!(read().unwrap(), body);
    let mark = origin.mark();
    crate::ffi::pg_datalake_core_reuse_metadata_set_mode(
        crate::ffi::PG_DATALAKE_REUSE_METADATA_AUTO_PREFIX,
    );
    assert_eq!(read().unwrap(), body);
    let served = origin.since(mark);
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].byte_range, Some((0, Some(2047))));
    assert_eq!(served[0].if_match, Some(test_origin::etag(&body)));
    origin.script(&path, Answer::DamagedRange);
    store::begin_capture();
    assert_eq!(read().unwrap(), body);
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    assert!(origin.since(mark)[2].is_whole_get());

    let shorter = vec![9; 2048];
    origin.replace(&path, shorter.clone());
    let mark = origin.mark();
    assert_eq!(read().unwrap(), shorter);
    assert_eq!(read().unwrap(), shorter);
    let served = origin.since(mark);
    assert_eq!(served.len(), 3);
    assert_eq!(served[0].status, 412);
    assert!(served[1].is_whole_get());
    assert_eq!(served[2].byte_range, Some((0, Some(0))));

    origin.revoke(true);
    store::begin_capture();
    assert!(matches!(read(), Err(StorageError::ReadDenied(_))));
    assert_eq!(store::end_capture(), ledger(1, 0, 0, 1));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));
}

#[test]
fn auto_prefix_rejects_ambiguous_proof_followed_by_partial_reload() {
    let _restore = store::test_mode(ReuseMetadata::Auto);
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let path = test_origin::object_path(MANIFEST);
    let read = || read_new_handle(&origin);
    origin.replace(&path, vec![7; 4096]);
    assert_eq!(read().unwrap().len(), 4096);
    crate::ffi::pg_datalake_core_reuse_metadata_set_mode(
        crate::ffi::PG_DATALAKE_REUSE_METADATA_AUTO_PREFIX,
    );
    origin.script(&path, Answer::Additional("etag", "\"other\""));
    origin.script(&path, Answer::PartialWhole(2048));
    assert!(matches!(read(), Err(StorageError::Precondition(_))));
    assert!(matches!(held(&origin, MANIFEST), Held::Absent));
}

#[test]
fn auto_prefix_checks_whole_reads_even_after_validate_disqualified_a_key() {
    let _restore = store::test_mode(ReuseMetadata::AutoPrefix);
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let auth = authority(&origin, DEFAULT_KEY, "secret-a");
    store::global().mark_unqualified(&auth, &key(MANIFEST));
    origin.script(&test_origin::object_path(MANIFEST), Answer::PartialWhole(2));
    assert!(matches!(
        read_new_handle(&origin),
        Err(StorageError::Precondition(_))
    ));
    assert!(matches!(held(&origin, MANIFEST), Held::Unqualified));
}

mod manifest_window {
    use super::*;
    use crate::reuse::authority::ReadAuthority;
    use crate::storage::ReadCancellation;
    use std::sync::mpsc;
    use std::time::Duration;

    fn setup() -> Origin {
        let origin = Origin::start(test_origin::table_objects_with(5), METADATA);
        let _mode = store::test_mode(ReuseMetadata::AutoPrefix);
        assert_eq!(scan(&origin).1, 5);
        origin
    }

    /// A validated copy is counted once at delivery, whatever the manifest
    /// validation width: the concurrent walk (width above one) delivers the
    /// manifests it retained through the same helper as the sequential path.
    #[test]
    fn validated_copies_are_counted_at_every_width() {
        let origin = setup();
        let _mode = store::test_mode(ReuseMetadata::AutoPrefix);
        let mut copied = Vec::new();
        for width in [1, 4] {
            crate::ffi::pg_datalake_core_manifest_validation_set_width(width);
            // One scope per plan: the block cache's entries die with it, as
            // a statement's do, so both plans read the same warm store.
            let _scope = scope::implicit();
            let obs = origin
                .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                .observe(&["analytics"], "events")
                .unwrap();
            let mut authority = obs.authority().clone();
            let ReadAuthority::Shared { handle, .. } = &mut authority else {
                panic!("expected a shared handle");
            };
            *handle = handle
                .as_ref()
                .clone()
                .with_cancellation(ReadCancellation::default())
                .into();
            store::begin_copied_capture();
            let tasks =
                crate::scan::plan_observed(obs.metadata(), None, Some(obs.s3()), None, &authority)
                    .unwrap()
                    .tasks
                    .len();
            let bytes = store::end_copied_capture();
            assert_eq!(tasks, 5, "width {width}");
            copied.push(bytes);
        }
        crate::ffi::pg_datalake_core_manifest_validation_set_width(1);
        assert!(
            copied[0] > 0,
            "a warm plan copies its validated metadata: {copied:?}"
        );
        assert_eq!(copied[0], copied[1]);
    }

    fn plan(origin: &Origin, token: ReadCancellation) -> Result<Vec<String>, StorageError> {
        let _mode = store::test_mode(ReuseMetadata::AutoPrefix);
        let _scope = scope::implicit();
        let obs = origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .observe(&["analytics"], "events")?;
        crate::ffi::pg_datalake_core_manifest_validation_set_width(2);
        let mut authority = obs.authority().clone();
        let ReadAuthority::Shared { handle, .. } = &mut authority else {
            panic!("expected a shared handle")
        };
        *handle = handle.as_ref().clone().with_cancellation(token).into();
        let scan =
            || crate::scan::plan_observed(obs.metadata(), None, Some(obs.s3()), None, &authority);
        let result = scan()?;
        let mark = origin.mark();
        assert_eq!(scan()?.tasks.len(), result.tasks.len());
        assert_eq!(
            origin.mark(),
            mark,
            "a handle hit must not send another request"
        );
        Ok(result
            .tasks
            .into_iter()
            .map(|task| task.entry.data_file.file_path)
            .collect())
    }

    #[test]
    fn host_interrupt_is_local_to_the_opted_in_call() {
        extern "C" fn stop() -> bool {
            true
        }
        let origin = setup();
        let _mode = store::test_mode(ReuseMetadata::AutoPrefix);
        let _scope = scope::implicit();
        let obs = origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .observe(&["analytics"], "events")
            .unwrap();
        crate::ffi::pg_datalake_core_manifest_validation_set_width(4);
        assert!(matches!(
            obs.plan_interruptible(None, None, Some(stop)),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(obs.plan(None, None).unwrap().tasks.len(), 5);
        crate::ffi::pg_datalake_core_manifest_validation_set_width(1);
        assert_eq!(
            obs.plan_interruptible(None, None, Some(stop))
                .unwrap()
                .tasks
                .len(),
            5
        );
    }

    fn path(n: usize) -> String {
        format!("/fixture/table/metadata/mn{n}.avro")
    }

    #[test]
    fn bounded_overlap_preserves_list_order_and_handle_hits() {
        let origin = setup();
        let mark = origin.mark();
        let (send, recv) = mpsc::channel();
        for i in 1..=5 {
            origin.script(&path(i), Answer::Hold(send.clone()));
        }
        std::thread::scope(|s| {
            let job = s.spawn(|| plan(&origin, ReadCancellation::default()));
            let next = || {
                recv.recv_timeout(Duration::from_secs(3))
                    .expect("missing concurrent probe")
            };
            let first = next();
            let second = next();
            assert!(
                recv.recv_timeout(Duration::from_millis(100)).is_err(),
                "exceeded width two"
            );
            second.send(()).unwrap();
            first.send(()).unwrap();
            for _ in 0..3 {
                next().send(()).unwrap();
            }
            assert_eq!(
                job.join().unwrap().unwrap(),
                (1..=5)
                    .map(|n| format!("{}/data/a{n}.parquet", test_origin::TABLE))
                    .collect::<Vec<_>>()
            );
        });
        let requests = origin.since(mark);
        for n in 1..=5 {
            let calls: Vec<_> = requests.iter().filter(|r| r.path == path(n)).collect();
            assert_eq!(calls.len(), 1);
            assert!(calls[0].if_match.is_some());
        }
    }

    #[test]
    fn interrupted_checks_drop_the_window_before_the_provider_replies() {
        let origin = setup();
        let token = ReadCancellation::default();
        let (send, recv) = mpsc::channel();
        for i in 1..=2 {
            origin.script(&path(i), Answer::Hold(send.clone()));
        }
        let (done, wait) = mpsc::channel();
        std::thread::scope(|s| {
            s.spawn(|| done.send(plan(&origin, token.clone())).unwrap());
            let _first = recv.recv_timeout(Duration::from_secs(3)).unwrap();
            let _second = recv.recv_timeout(Duration::from_secs(3)).unwrap();
            token.cancel();
            assert!(matches!(
                wait.recv_timeout(Duration::from_secs(2)),
                Ok(Err(StorageError::ReadInterrupted))
            ));
        });
    }

    #[test]
    fn omitted_specs_authorize_only_zero_even_during_lookahead() {
        let origin = setup();
        let path_list = test_origin::object_path(LIST);
        let mut entries =
            crate::manifest::parse_manifest_list(&test_origin::table_objects_with(5)[&path_list])
                .unwrap();
        entries[1].partition_spec_id = 5;
        origin.replace(
            &path_list,
            crate::manifest::encode::build_manifest_list_bytes(&entries).unwrap(),
        );
        let mark = origin.mark();
        assert!(matches!(
            plan(&origin, ReadCancellation::default()),
            Err(StorageError::Decode(message)) if message.contains("partition spec 5 missing")
        ));
        let requests = origin.since(mark);
        assert!(requests.iter().any(|r| r.path == path(1)));
        assert!(!requests
            .iter()
            .any(|r| r.path == path(2) || r.path == path(3)));
    }

    #[test]
    fn failed_reload_preserves_later_outcomes_and_evicts_only_failed_proofs() {
        for denied in [true, false] {
            let origin = setup();
            origin.script(&path(1), Answer::DamagedRange);
            origin.script(&path(1), Answer::PartialWhole(2));
            if denied {
                origin.script(&path(2), Answer::Status(403));
            }
            let mark = origin.mark();
            store::begin_capture();
            assert!(matches!(
                plan(&origin, ReadCancellation::default()),
                Err(StorageError::Precondition(_))
            ));
            // Metadata, manifest list, then two completed manifest probes.
            assert_eq!(
                store::end_capture(),
                if denied {
                    ledger(4, 2, 1, 1)
                } else {
                    ledger(4, 3, 1, 0)
                }
            );
            let requests = origin.since(mark);
            assert!(requests
                .iter()
                .any(|r| r.path == path(1) && r.is_whole_get()));
            assert!(requests
                .iter()
                .any(|r| r.path == path(2) && r.if_match.is_some()));
            assert!(!requests.iter().any(|r| r.path == path(3)));
            let mark = origin.mark();
            assert_eq!(plan(&origin, ReadCancellation::default()).unwrap().len(), 5);
            let requests = origin.since(mark);
            assert!(requests
                .iter()
                .any(|r| r.path == path(1) && r.is_whole_get()));
            assert_eq!(
                requests
                    .iter()
                    .any(|r| r.path == path(2) && r.is_whole_get()),
                denied
            );
        }
    }

    #[test]
    fn account_for_demand_on_denial_and_interruption_but_not_speculation() {
        for cancel in [false, true] {
            let origin = setup();
            let token = ReadCancellation::default();
            let (send, recv) = mpsc::channel();
            if cancel {
                origin.script(&path(1), Answer::Hold(send));
            } else {
                origin.script(&path(2), Answer::Status(403));
            }
            // Per-test instance because the process ledger also sees parallel tests.
            let cache = crate::cache::BlockCache::new(1 << 20);
            std::thread::scope(|s| {
                let job = s.spawn(|| {
                    let _mode = store::test_mode(ReuseMetadata::AutoPrefix);
                    let _scope = scope::implicit();
                    let obs = origin
                        .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                        .observe(&["analytics"], "events")
                        .unwrap();
                    let (io, first) = obs
                        .authority()
                        .open(MANIFEST, Some(obs.s3()), None)
                        .unwrap();
                    let io = io.with_cancellation(token.clone());
                    let second = key(&format!("{}/metadata/mn2.avro", test_origin::TABLE));
                    crate::ffi::pg_datalake_core_manifest_validation_set_width(2);
                    let mut window = validate::window::Window::new(&cache);
                    window.read(
                        &io,
                        &first,
                        std::iter::once(Ok((io.clone(), second.clone()))),
                    )?;
                    window.read(&io, &second, std::iter::empty())
                });
                if cancel {
                    let _release = recv.recv_timeout(Duration::from_secs(3)).unwrap();
                    token.cancel();
                    assert!(matches!(
                        job.join().unwrap(),
                        Err(StorageError::ReadInterrupted)
                    ));
                    assert_eq!(cache.counters(), (0, 1));
                } else {
                    assert!(matches!(
                        job.join().unwrap(),
                        Err(StorageError::ReadDenied(_))
                    ));
                    assert_eq!(cache.counters(), (0, 2));
                }
            });
        }
    }

    #[test]
    fn denial_stops_before_next_window_and_recovery_refetches() {
        let origin = setup();
        origin.script(&path(2), Answer::Status(403));
        let mark = origin.mark();
        assert!(matches!(
            plan(&origin, ReadCancellation::default()),
            Err(StorageError::ReadDenied(_))
        ));
        assert!(!origin.since(mark).iter().any(|r| r.path == path(3)));
        let mark = origin.mark();
        assert_eq!(plan(&origin, ReadCancellation::default()).unwrap().len(), 5);
        assert!(origin
            .since(mark)
            .iter()
            .any(|r| r.path == path(2) && r.is_whole_get()));
    }
}

/// A changed validator ends lookup visibility before the pinned body
/// arrives. A reader already holding the old allocation keeps its bytes.
#[test]
fn changed_metadata_retires_before_the_pinned_fetch_completes() {
    let origin = Origin::start(test_origin::table_objects(), METADATA);
    let _validated = validated();
    let path = test_origin::object_path(MANIFEST);
    let old = read_new_handle(&origin).unwrap();
    let Held::Stored { bytes: pin, .. } = held(&origin, MANIFEST) else {
        panic!("cold read should fill");
    };
    let next = other_manifest();
    assert_ne!(old, next);
    origin.replace(&path, next.clone());
    let (held_reply, waiting) = std::sync::mpsc::channel();
    origin.script(&path, Answer::Natural);
    origin.script(&path, Answer::Hold(held_reply));
    let auth = authority(&origin, DEFAULT_KEY, "secret-a");
    let observer = std::thread::spawn(move || {
        let release = waiting
            .recv_timeout(std::time::Duration::from_secs(15))
            .unwrap();
        let during = store::global().held(&auth, &key(MANIFEST));
        let holders = pin.holders();
        release.send(()).unwrap();
        (matches!(during, Held::Absent), holders, pin)
    });
    store::begin_capture();
    assert_eq!(read_new_handle(&origin).unwrap(), next);
    assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
    let (absent, holders, pin) = observer.join().unwrap();
    assert!(absent, "old generation still discoverable during refetch");
    assert_eq!(
        holders, 1,
        "only the existing reader should pin the old body"
    );
    assert_eq!(&*pin, old.as_slice());
    assert!(matches!(held(&origin, MANIFEST), Held::Stored { bytes, .. } if *bytes == next));
}

#[test]
fn refused_cold_read_cancels_pending_retention_without_a_probe_event() {
    let _validated = validated();
    for status in [403, 404] {
        let origin = Origin::start(test_origin::table_objects(), METADATA);
        let auth = authority(&origin, DEFAULT_KEY, "secret-a");
        let fill = store::global().begin_fill(&auth, &key(MANIFEST));
        origin.script(&test_origin::object_path(MANIFEST), Answer::Status(status));
        store::begin_capture();
        let error = read_new_handle(&origin).unwrap_err();
        assert!(matches!(
            (status, error),
            (403, StorageError::ReadDenied(_)) | (404, StorageError::NotFound(_))
        ));
        assert_eq!(store::end_capture(), ledger(0, 0, 0, 0));
        fill.insert(b"late", "v1", crate::reuse::metadata_age::asking());
        assert!(matches!(held(&origin, MANIFEST), Held::Absent));
        read_new_handle(&origin).unwrap();
        assert!(matches!(held(&origin, MANIFEST), Held::Stored { .. }));
    }
}

/// The 206 already retired the old entry. A concurrent reader can now
/// start a fill while the unpinned whole read is still outstanding.
#[test]
fn refused_untagged_refetch_cancels_a_concurrent_fill() {
    let _validated = validated();
    for (tag, status) in [(None, 404), (Some("W/\"weak\""), 403)] {
        let origin = Origin::start(test_origin::table_objects(), METADATA);
        let path = test_origin::object_path(MANIFEST);
        read_new_handle(&origin).unwrap();
        origin.replace(&path, other_manifest());
        let (hold, wait) = std::sync::mpsc::channel();
        origin.script(&path, Answer::Tag(tag));
        origin.script(&path, Answer::HoldStatus(status, hold));
        let auth = authority(&origin, DEFAULT_KEY, "secret-a");
        let observer = std::thread::spawn(move || {
            let release = wait
                .recv_timeout(std::time::Duration::from_secs(15))
                .unwrap();
            let fill = store::global().begin_fill(&auth, &key(MANIFEST));
            release.send(()).unwrap();
            fill
        });
        store::begin_capture();
        let error = read_new_handle(&origin).unwrap_err();
        assert!(matches!(
            (status, error),
            (403, StorageError::ReadDenied(_)) | (404, StorageError::NotFound(_))
        ));
        assert_eq!(store::end_capture(), ledger(1, 0, 1, 0));
        observer
            .join()
            .unwrap()
            .insert(b"late", "v1", crate::reuse::metadata_age::asking());
        assert!(matches!(held(&origin, MANIFEST), Held::Absent));
        read_new_handle(&origin).unwrap();
        assert!(matches!(held(&origin, MANIFEST), Held::Stored { .. }));
    }
}
