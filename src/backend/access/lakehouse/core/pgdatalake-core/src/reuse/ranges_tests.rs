use super::*;
#[cfg(feature = "host-integration")]
use crate::reuse::test_origin::{self, Answer, Origin, DATA, METADATA};
#[cfg(feature = "host-integration")]
use crate::storage::Location;

const KEY: &str = "table/data/a1.parquet";

#[cfg(feature = "host-integration")]
fn source() -> Origin {
    set_validation_probe(ValidationProbe::OneByte);
    set_capacity(0);
    set_disk_capacity(0);
    set_capacity(64 * 1024);
    Origin::start(test_origin::table_objects(), METADATA)
}

#[cfg(feature = "host-integration")]
fn open(origin: &Origin, key: &str, snapshot: i64) -> StorageIo {
    let s3 = S3Options {
        endpoint: Some(origin.endpoint.clone()),
        region: Some("us-east-1".into()),
        access_key_id: Some(key.into()),
        secret_access_key: Some("fixture".into()),
        path_style: true,
    };
    let loc = Location::S3 {
        bucket: "fixture".into(),
        key: KEY.into(),
    };
    let mut io = StorageIo::open(&loc, Some(&s3))
        .unwrap()
        .with_declared_len(origin.object(DATA).unwrap().len() as u64);
    bind(
        &mut io,
        &s3,
        KEY,
        (uuid::Uuid::from_u128(1), snapshot, 1),
        None,
        Host::current(),
        None,
    )
    .unwrap();
    io
}

#[cfg(feature = "host-integration")]
pub(crate) fn funded_range_fixture() -> (Origin, StorageIo, &'static str) {
    let origin = source();
    origin.replace(DATA, vec![17; 65_536]);
    let io = open(&origin, "a", 42);
    io.get_range(KEY, 0, 4096).unwrap();
    (origin, io, KEY)
}

#[test]
#[cfg(feature = "host-integration")]
fn abandoning_partial_range_releases_gap_credit() {
    let (_origin, io, _) = funded_range_fixture();
    let lease = io.data_lease.as_ref().unwrap();
    let tag = lease.pin.get().unwrap().as_ref().unwrap().as_ref().unwrap();
    let window = ReadBudget::for_test(8192);
    let demand = window.claim_local(6144).unwrap();
    let pending = lease.partial(tag, 0, 6144, Some(&window)).unwrap();
    assert_eq!(window.free(), 0);
    assert!(lease.partial(tag, 0, 6144, Some(&window)).is_none());
    drop(pending);
    assert_eq!(window.free(), 2048);
    drop(demand);
    assert_eq!(window.free(), 8192);
}

#[test]
#[cfg(feature = "host-integration")]
fn probe_is_bound_on_open_bounded_and_never_used_as_data() {
    for (file_len, end) in [(64, 0), (2048, 0), (2049, 2047), (8192, 2047)] {
        let origin = source();
        origin.replace(DATA, vec![3; file_len]);
        let demand = (file_len - 16) as u64;
        let expected = open(&origin, "a", 42).get_range(KEY, demand, 16).unwrap();
        assert_eq!(
            origin.since(0)[0].byte_range,
            Some((demand, Some(demand + 15)))
        );
        let ordinary = open(&origin, "a", 42);
        set_validation_probe(ValidationProbe::Prefix2KiB);
        let wide = open(&origin, "a", 42);
        set_validation_probe(ValidationProbe::OneByte);
        let mark = origin.mark();
        for handle in [&ordinary, &wide] {
            assert_eq!(handle.get_range(KEY, demand, 16).unwrap(), expected);
            assert_eq!(handle.get_range(KEY, demand, 8).unwrap(), expected[..8]);
        }
        let requests = origin.since(mark);
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].byte_range, Some((0, Some(0))));
        assert_eq!(requests[1].byte_range, Some((0, Some(end))));
        assert!(requests
            .iter()
            .all(|r| r.status == 206 && r.if_match.is_some()));
        // The bytes fetched to validate the handle cannot satisfy a new miss.
        let mark = origin.mark();
        assert_eq!(wide.get_range(KEY, 0, 8).unwrap(), vec![3; 8]);
        let miss = origin.since(mark);
        assert_eq!(miss.len(), 1);
        assert_eq!(miss[0].byte_range, Some((0, Some(7))));
        assert_eq!(miss[0].if_match, requests[1].if_match);
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn prefix_requires_exact_body_range_generation_and_access() {
    for answer in [
        Answer::FullBody,
        Answer::Partial("bytes 1-2048/4096", vec![1; 2048]),
        Answer::Partial("bytes 0-2047/4096", vec![1; 2047]),
        Answer::Partial("bytes 0-2047/4096", vec![1; 2049]),
        Answer::Partial("bytes 0-2047/4097", vec![1; 2048]),
        Answer::Tag(Some("\"00000000000000000000000000000000\"")),
        Answer::Tag(None),
        Answer::Status(403),
        Answer::Status(412),
    ] {
        let origin = source();
        origin.replace(DATA, vec![1; 4096]);
        set_validation_probe(ValidationProbe::Prefix2KiB);
        open(&origin, "a", 42).get_range(KEY, 8, 12).unwrap();
        let mark = origin.mark();
        origin.script(DATA, answer.clone());
        assert!(
            open(&origin, "a", 42).get_range(KEY, 8, 12).is_err(),
            "{answer:?}"
        );
        let requests = origin.since(mark);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].byte_range, Some((0, Some(2047))));
        assert!(requests[0].if_match.is_some());
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn retry_before_success_is_distinct_from_resuming_a_validation_body() {
    let origin = source();
    origin.replace(DATA, vec![3; 4096]);
    set_validation_probe(ValidationProbe::Prefix2KiB);
    open(&origin, "a", 42).get_range(KEY, 32, 16).unwrap();
    let mark = origin.mark();
    origin.script(DATA, Answer::Status(503));
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 32, 16).unwrap(), vec![3; 16]);
    let requests = origin.since(mark);
    assert_eq!(requests.len(), 2);
    assert_eq!((requests[0].status, requests[1].status), (503, 206));
    assert!(requests
        .iter()
        .all(|r| r.byte_range == Some((0, Some(2047)))));
    assert!(requests[0].if_match.is_some());
    assert_eq!(requests[0].if_match, requests[1].if_match);
}

#[test]
#[cfg(feature = "host-integration")]
fn repeat_validates_once_and_replacement_cannot_supply_a_miss() {
    let origin = source();
    let cold = open(&origin, "a", 42);
    let body = cold.get_range(KEY, 0, 16).unwrap();
    let tag = test_origin::etag(&origin.object(DATA).unwrap());
    cold.get_range(KEY, 20, 8).unwrap();
    assert_eq!(origin.since(0)[1].if_match.as_deref(), Some(tag.as_str()));
    drop(cold);

    let mark = origin.mark();
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 0, 16).unwrap(), body);
    assert_eq!(warm.get_range(KEY, 4, 6).unwrap(), body[4..10]);
    let requests = origin.since(mark);
    assert_eq!(requests.len(), 1);
    assert!(requests[0].if_match.is_some() && requests[0].status == 206);

    set_capacity(0);
    let mut replacement = origin.object(DATA).unwrap();
    replacement[32] ^= 1;
    origin.replace(DATA, replacement);
    assert!(matches!(
        warm.get_range(KEY, 32, 10),
        Err(StorageError::Precondition(_))
    ));
    assert_eq!(
        origin.since(mark)[1].if_match.as_deref(),
        Some(tag.as_str())
    );
}

#[test]
#[cfg(feature = "host-integration")]
fn warm_range_never_outlives_its_authorization() {
    let origin = source();
    open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
    for (key, pin) in [("b", 42), ("a", 43)] {
        let mark = origin.mark();
        open(&origin, key, pin).get_range(KEY, 0, 12).unwrap();
        let requests = origin.since(mark);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].status, 206);
        assert!(requests[0].if_match.is_none());
    }
    store::begin_capture();
    origin.revoke(true);
    let mark = origin.mark();
    assert!(matches!(
        open(&origin, "a", 42).get_range(KEY, 0, 12),
        Err(StorageError::ReadDenied(_))
    ));
    assert_eq!(origin.since(mark)[0].status, 403);
    let totals = store::end_capture();
    assert_eq!(
        (
            totals.validate_gets,
            totals.auth_failures,
            totals.invalidated_discards
        ),
        (1, 1, 0)
    );
    origin.revoke(false);
    for answer in [Answer::Status(403), Answer::Status(412), Answer::FullBody] {
        let mark = origin.mark();
        open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
        assert!(origin.since(mark)[0].if_match.is_none());
        origin.script(DATA, answer);
        assert!(open(&origin, "a", 42).get_range(KEY, 0, 12).is_err());
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn disabled_reads_and_bad_validators_cannot_seed_reuse() {
    let origin = source();
    set_capacity(0);
    open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
    set_capacity(64 * 1024);
    for tag in [None, Some("W/\"weak\""), Some("*")] {
        origin.script(DATA, Answer::Tag(tag));
        assert!(open(&origin, "a", 42).get_range(KEY, 0, 12).is_ok());
    }
    assert!(origin.since(0).iter().all(|r| r.if_match.is_none()));
}

#[test]
#[cfg(feature = "host-integration")]
fn concurrent_demands_share_admission_and_interrupts_cannot_consume_a_hit() {
    let origin = source();
    let expected = open(&origin, "a", 42).get_range(KEY, 0, 16).unwrap();
    let warm = open(&origin, "a", 42);
    let mark = origin.mark();
    let token = crate::storage::ReadCancellation::default();
    let interrupted = warm.clone().with_cancellation(token.clone());
    token.cancel();
    assert!(matches!(
        interrupted.get_range(KEY, 0, 8),
        Err(StorageError::ReadInterrupted)
    ));
    assert_eq!(origin.mark(), mark);
    let (one, two) = warm
        .read(async {
            Ok(tokio::join!(
                warm.get_range_async(KEY, 0, 8),
                warm.get_range_async(KEY, 8, 8)
            ))
        })
        .unwrap();
    assert_eq!(one.unwrap(), expected[..8]);
    assert_eq!(two.unwrap(), expected[8..]);
    assert_eq!(origin.since(mark).len(), 1);
    assert!(origin.since(mark)[0].if_match.is_some());
    assert!(warm.get_range("table/data/sibling.parquet", 0, 8).is_err());
}

#[test]
#[cfg(feature = "host-integration")]
fn capacity_evicts_files_and_refuses_oversize_or_incorrect_ranges() {
    let origin = source();
    set_capacity(2 * OVERHEAD + 16);
    for snapshot in [1, 2, 1] {
        open(&origin, "a", snapshot).get_range(KEY, 0, 16).unwrap();
    }
    set_capacity(2 * OVERHEAD);
    for _ in 0..2 {
        open(&origin, "a", 1).get_range(KEY, 0, 16).unwrap();
    }
    assert!(origin.since(0).iter().all(|r| r.if_match.is_none()));
    for answer in [
        Answer::Partial("bytes 1-8/100", vec![1; 8]),
        Answer::Partial("bytes 0-7/100", vec![1; 4]),
    ] {
        origin.script(DATA, answer);
        assert!(open(&origin, "a", 1).get_range(KEY, 0, 8).is_err());
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn exact_fit_charges_the_file_once_and_preserves_both_ranges() {
    let origin = source();
    set_capacity(3 * OVERHEAD + 16);
    let cold = open(&origin, "a", 42);
    let first = cold.get_range(KEY, 0, 8).unwrap();
    let second = cold.get_range(KEY, 16, 8).unwrap();
    drop(cold);
    let mark = origin.mark();
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 0, 8).unwrap(), first);
    assert_eq!(warm.get_range(KEY, 16, 8).unwrap(), second);
    assert_eq!(origin.since(mark).len(), 1);
}

#[test]
#[cfg(feature = "host-integration")]
fn overlapping_demands_cover_the_union_and_skip_holes() {
    let origin = source();
    // Three pieces occupy 32 payload bytes, even after a spanning fill.
    set_capacity(4 * OVERHEAD + 32);
    let cold = open(&origin, "a", 42);
    let bytes = origin.object(DATA).unwrap();
    cold.get_range(KEY, 24, 8).unwrap();
    cold.get_range(KEY, 0, 8).unwrap();
    let partial = origin.mark();
    assert_eq!(cold.get_range(KEY, 4, 24).unwrap(), bytes[4..28]);
    let requests = origin.since(partial);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].byte_range, Some((8, Some(23))));
    assert!(requests[0].if_match.is_some());
    let mark = origin.mark();
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 0, 32).unwrap(), bytes[..32]);
    assert_eq!(warm.get_range(KEY, 6, 21).unwrap(), bytes[6..27]);
    assert_eq!(origin.since(mark).len(), 1);
}

#[test]
#[cfg(feature = "host-integration")]
fn single_gap_uses_one_conditional_read_and_multiple_holes_fall_back() {
    let origin = source();
    let bytes = origin.object(DATA).unwrap();
    let cold = open(&origin, "a", 42);
    cold.get_range(KEY, 8, 8).unwrap();
    for (start, size, interval) in [
        (0, 24, (0, Some(23))),  // two gaps
        (20, 8, (24, Some(27))), // suffix missing
        (31, 4, (31, Some(34))),
        (28, 6, (28, Some(30))), // prefix missing
    ] {
        let mark = origin.mark();
        let got = cold.get_range(KEY, start, size).unwrap();
        assert_eq!(
            got,
            bytes[usize::try_from(start).unwrap()..usize::try_from(start + size).unwrap()]
        );
        let requests = origin.since(mark);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].byte_range, Some(interval));
        assert!(requests[0].if_match.is_some());
    }
    origin.replace(DATA, vec![99; bytes.len()]);
    assert!(
        cold.get_range(KEY, 32, 8).is_err(),
        "a failed gap read must discard the cached prefix"
    );
}

#[test]
#[cfg(feature = "host-integration")]
fn evicted_bytes_reopen_only_after_body_access_and_reset_discards_disk() {
    let origin = source();
    set_capacity(2 * OVERHEAD + 64);
    set_disk_capacity(1024 * 1024);
    let bytes = open(&origin, "a", 42).get_range(KEY, 0, 32).unwrap();
    open(&origin, "a", 43).get_range(KEY, 0, 32).unwrap();
    let mark = origin.mark();
    assert_eq!(
        open(&origin, "a", 42).get_range(KEY, 4, 20).unwrap(),
        bytes[4..24]
    );
    let requests = origin.since(mark);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].status, 206);
    // Busy, full and memory-backed temporary volumes must keep ordinary
    // provider reads usable. Exercise both environments in the fixture matrix.
    let eligible = tempfile::tempfile().is_ok_and(|file| spill::can_write(&file, 32));
    assert_eq!(requests[0].if_match.is_some(), eligible);
    origin.revoke(true);
    assert!(matches!(
        open(&origin, "a", 42).get_range(KEY, 0, 16),
        Err(StorageError::ReadDenied(_))
    ));
    origin.revoke(false);
    open(&origin, "a", 44).get_range(KEY, 0, 32).unwrap();
    set_disk_capacity(0);
    let mark = origin.mark();
    open(&origin, "a", 43).get_range(KEY, 0, 8).unwrap();
    assert!(origin.since(mark)[0].if_match.is_none());
}

#[test]
fn automatic_validator_requires_a_quoted_s3_digest() {
    for tag in [
        "*",
        "\"fixture\"",
        "\"dd123456789012345678901234567890-01\"",
        "\"dd123456789012345678901234567890-10001\"",
        "W/\"dd123456789012345678901234567890\"",
        "\"dd123456789012345678901234567890-0\"",
    ] {
        assert!(!store::s3_validator(tag));
    }
    assert!(store::s3_validator(
        "\"dd123456789012345678901234567890-12\""
    ));
}

#[cfg(feature = "host-integration")]
#[test]
fn the_owner_counts_what_it_serves_by_tier_and_what_it_retires() {
    let cache = ReaderCache::new(4096, 16384);
    let tag: Arc<str> = Arc::from("\"12345678901234567890123456789012\"");
    let a = [1; 32];
    let b = [2; 32];
    cache.publish(a, 8192, &tag, 12, &[7; 1800]);
    cache.publish(b, 8192, &tag, 12, &[8; 1800]);
    let stats = cache.memory_stats();
    assert_eq!(
        (stats.entries, stats.charged, stats.pending),
        (1, 1024 + 1024 + 1800, 0)
    );
    assert_eq!(stats.evicted, 1024 + 1024 + 1800);
    assert_eq!(cache.lookup(&b, 8192, &tag, 12, 100).unwrap().len(), 100);
    let stats = cache.memory_stats();
    assert_eq!((stats.served, stats.served_disk), (100, 0));
    if spill::can_write(&tempfile::tempfile().unwrap(), 1800) {
        assert_eq!(
            cache.lookup(&a, 8192, &tag, 12, 1800).unwrap(),
            vec![7; 1800]
        );
        let stats = cache.memory_stats();
        assert_eq!((stats.served, stats.served_disk), (100, 1800));
        // Promoted into a resident tier that holds one file: a is resident
        // now and b, the least recently used, was retired in its place.
        assert!(locked(&cache.pool).files.contains_key(&a));
        assert_eq!(
            (stats.entries, stats.evicted),
            (1, 2 * (1024 + 1024 + 1800))
        );
    }
}

#[cfg(feature = "host-integration")]
#[test]
fn the_range_index_counts_hits_refusals_and_clears() {
    let cache = ReaderCache::new(4096, 0);
    let tag: Arc<str> = Arc::from("\"12345678901234567890123456789012\"");
    cache.publish([1; 32], 8192, &tag, 12, &[7; 1800]);
    assert_eq!(
        cache.lookup(&[1; 32], 8192, &tag, 20, 100).unwrap().len(),
        100
    );
    assert_eq!(cache.memory_stats().served, 100, "a resident hit is served");
    // A range whose charge cannot fit the capacity is refused and counted.
    cache.publish([2; 32], 8192, &tag, 12, &[8; 4096]);
    assert_eq!(cache.memory_stats().rejected, 1024 + 4096);
    // The private pool's reset releases everything it held.
    let before = super::private_memory_stats();
    super::set_capacity(4096);
    let mut held = 0;
    super::with_test_pool(|index| {
        assert_eq!(
            index.insert(
                &Fill::new([3; 32], 8192, &tag, 12, &[9; 1800]).unwrap(),
                None
            ),
            Insert::Retained
        );
        held = index.used;
    });
    assert!(held > 3000);
    super::set_capacity(3000);
    let shrunk = super::private_memory_stats();
    assert_eq!(
        (shrunk.released - before.released, shrunk.charged),
        (held, 0)
    );
    assert_eq!(shrunk.evicted, before.evicted);

    super::set_capacity(4096);
    super::with_test_pool(|index| {
        assert_eq!(
            index.insert(
                &Fill::new([3; 32], 8192, &tag, 12, &[9; 1800]).unwrap(),
                None
            ),
            Insert::Retained
        );
    });
    super::set_capacity(0);
    let after = super::private_memory_stats();
    assert_eq!((after.released - shrunk.released, after.charged), (held, 0));
    assert_eq!(after.evicted, shrunk.evicted);
}

#[cfg(feature = "host-integration")]
#[test]
fn tracked_memory_counts_retired_and_released_ranges() {
    let cache = ReaderCache::new(4096, 16384);
    let tag: Arc<str> = Arc::from("\"12345678901234567890123456789012\"");
    let a = [1; 32];
    let b = [2; 32];
    cache.publish(a, 8192, &tag, 12, &[7; 1800]);
    cache.publish(b, 8192, &tag, 12, &[8; 1800]);
    // The second file retired the first (1 KiB per file, per range, payload)
    // and the spill completed: nothing stays pending.
    let index = locked(&cache.pool);
    assert!(!index.files.contains_key(&a));
    assert_eq!(index.retired_bytes, 1024 + 1024 + 1800);
    assert_eq!(index.pending_spill, 0);
    drop(index);
    assert!(locked(&cache.pool).discard(&b));
    assert_eq!(locked(&cache.pool).released_bytes, 1024 + 1024 + 1800);
}

/// A backend-private pool's legacy administrator reset — a persistent HTTP
/// error on a data read — is a clear path like any other: every entry it
/// drops is counted as released, not only the failing lease's own.
#[cfg(feature = "host-integration")]
#[test]
fn an_http_error_purge_releases_everything_the_private_pool_held() {
    let origin = source();
    set_validation_probe(ValidationProbe::Prefix2KiB);
    origin.replace(DATA, vec![3; 4096]);
    open(&origin, "a", 42).get_range(KEY, 8, 16).unwrap();
    open(&origin, "b", 43).get_range(KEY, 32, 16).unwrap();
    let before = super::private_memory_stats();
    assert_eq!(
        before.entries, 2,
        "two snapshots' entries in one private pool"
    );
    assert!(before.charged > 0);
    // object_store retries a scripted answer; the 503 keeps coming.
    for _ in 0..15 {
        origin.script(DATA, Answer::Status(503));
    }
    let warm = open(&origin, "a", 42);
    assert!(matches!(
        warm.get_range(KEY, 8, 16),
        Err(StorageError::Http(_))
    ));
    let after = super::private_memory_stats();
    assert_eq!(
        (after.charged, after.entries),
        (0, 0),
        "the pool was purged"
    );
    assert_eq!(
        after.released - before.released,
        before.charged,
        "every dropped entry is counted"
    );
}

#[test]
fn shared_owner_promotes_only_complete_verified_ranges() {
    let cache = ReaderCache::new(4096, 16384);
    let tag: Arc<str> = Arc::from("\"12345678901234567890123456789012\"");
    let a = [1; 32];
    let b = [2; 32];
    cache.publish(a, 8192, &tag, 12, &[7; 1800]);
    let other = cache.clone();
    let second_tag = tag.clone();
    std::thread::spawn(move || {
        other.publish(b, 8192, &second_tag, 12, &[8; 1800]);
    })
    .join()
    .unwrap();
    assert!(!locked(&cache.pool).files.contains_key(&a));
    if !spill::can_write(&tempfile::tempfile().unwrap(), 1800) {
        return;
    }
    assert!(cache.lookup(&a, 8192, &tag, 11, 2).is_none());
    assert!(cache.lookup(&a, 8192, "other", 12, 2).is_none());
    assert!(cache.lookup(&a, 8191, &tag, 12, 2).is_none());
    assert_eq!(
        cache.lookup(&a, 8192, &tag, 12, 1800).unwrap(),
        vec![7; 1800]
    );
    assert!(locked(&cache.pool).files.contains_key(&a));
    assert_eq!(cache.lookup(&b, 8192, &tag, 12, 2).unwrap(), vec![8; 2]);
}

/// Keep the endpoint, grant, domain, pin, key, length, validator and bytes
/// identical. A cold fetch in each bucket followed by a probe on each reopen
/// distinguishes bucket isolation from disabling reuse entirely.
#[test]
fn scoped_range_reuse_separates_buckets_on_one_endpoint() {
    use std::time::Duration;
    use tiny_http::{Header, Method, Response, Server};

    const TAG: &str = "\"12345678901234567890123456789012\"";
    const BUCKETS: [&str; 4] = ["first", "second", "first", "second"];
    let server = Server::http("127.0.0.1:0").unwrap();
    let s3 = S3Options {
        endpoint: Some(format!("http://{}", server.server_addr())),
        region: Some("us-east-1".into()),
        access_key_id: Some("fixture-id".into()),
        secret_access_key: Some("fixture".into()),
        path_style: true,
    };
    let responder = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for _ in BUCKETS {
            let request = server
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
                .expect("each fresh handle checks the origin");
            assert_eq!(request.method(), &Method::Get);
            let header = |name: &'static str| {
                request
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv(name))
                    .map(|h| h.value.as_str())
            };
            let (range, body) = match header("Range") {
                Some("bytes=4-7") => ("bytes 4-7/16", "wxyz"),
                Some("bytes=0-0") => ("bytes 0-0/16", "a"),
                other => panic!("unexpected range: {other:?}"),
            };
            requests.push((
                request.url().to_owned(),
                range,
                header("If-Match").map(str::to_owned),
            ));
            let mut response = Response::from_string(body).with_status_code(206);
            for (name, value) in [
                ("ETag", TAG),
                ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
                ("Content-Range", range),
            ] {
                response.add_header(Header::from_bytes(name, value).unwrap());
            }
            request.respond(response).unwrap();
        }
        requests
    });
    let data = RecordedData {
        owner: ReaderCache::new_with_probe(65536, 0, ValidationProbe::OneByte),
        domain: [1; 32],
        validators: None,
    };
    let mut authorities = Vec::new();
    for bucket in BUCKETS {
        let loc = crate::storage::Location::S3 {
            bucket: bucket.into(),
            key: KEY.into(),
        };
        let mut io = StorageIo::open_bound_s3(&loc, &s3)
            .unwrap()
            .with_declared_len(16);
        bind_embedded(
            &mut io,
            &s3,
            KEY,
            (uuid::Uuid::from_u128(41), 42, 1),
            &data,
            &format!("s3://{bucket}/{KEY}"),
        )
        .unwrap();
        assert_eq!(io.get_range(KEY, 4, 4).unwrap(), b"wxyz");
        authorities.push(io.scoped_data_authority.unwrap().bucket);
    }
    let requests = responder.join().unwrap();
    for (i, bucket) in BUCKETS.iter().enumerate() {
        let (path, range, condition) = &requests[i];
        assert_eq!(path, &format!("/{bucket}/{KEY}"));
        assert_eq!(
            *range,
            if i < 2 {
                "bytes 4-7/16"
            } else {
                "bytes 0-0/16"
            }
        );
        assert_eq!(condition.as_deref(), (i >= 2).then_some(TAG));
        assert_eq!(authorities[i].as_ref(), *bucket);
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn embedded_threads_share_data_but_each_open_checks_provider_access() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let cache = ReaderCache::new(65536, 0);
    let s3 = S3Options {
        endpoint: Some(origin.endpoint.clone()),
        region: Some("us-east-1".into()),
        access_key_id: Some("fixture-id".into()),
        secret_access_key: Some("fixture".into()),
        path_style: true,
    };
    let len = origin.object(DATA).unwrap().len() as u64;
    let read = |owner: &ReaderCache, domain: &Id| {
        let loc = Location::S3 {
            bucket: "fixture".into(),
            key: KEY.into(),
        };
        let mut io = StorageIo::open_bound_s3(&loc, &s3)
            .unwrap()
            .with_declared_len(len);
        assert!(io.reuse_authority().is_none());
        bind_embedded(
            &mut io,
            &s3,
            KEY,
            (uuid::Uuid::from_u128(41), 42, 1),
            &RecordedData {
                owner: owner.clone(),
                domain: *domain,
                validators: None,
            },
            DATA,
        )
        .unwrap();
        io.get_range(KEY, 0, 16).unwrap()
    };
    let bytes = read(&cache, &[0; 32]);
    let mark = origin.mark();
    let other = cache.clone();
    let next =
        std::thread::scope(|threads| threads.spawn(|| read(&other, &[0; 32])).join().unwrap());
    assert_eq!(next, bytes);
    let repeat = origin.since(mark);
    assert_eq!(repeat.len(), 1);
    assert!(repeat[0].if_match.is_some());
    assert_eq!(repeat[0].byte_range, Some((0, Some(0))));
    let prefix = ReaderCache::new_with_probe(65536, 0, ValidationProbe::Prefix2KiB);
    let mark = origin.mark();
    assert_eq!(read(&prefix, &[0; 32]), bytes);
    assert!(origin.since(mark)[0].if_match.is_none());
    let mark = origin.mark();
    let worker = prefix.clone();
    assert_eq!(
        std::thread::scope(|threads| threads.spawn(|| read(&worker, &[0; 32])).join().unwrap()),
        bytes
    );
    let requests = origin.since(mark);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].byte_range, Some((0, Some(2047))));
    assert!(requests[0].if_match.is_some());
    // An independent owner on this thread still uses the default.
    let mark = origin.mark();
    assert_eq!(read(&cache, &[0; 32]), bytes);
    assert_eq!(origin.since(mark)[0].byte_range, Some((0, Some(0))));
    let mark = origin.mark();
    assert_eq!(read(&cache, &[1; 32]), bytes);
    assert!(origin.since(mark)[0].if_match.is_none());
}

#[test]
fn rotation_discards_old_extents_and_respects_both_ceilings() {
    let cache = ReaderCache::new(4096, 1800);
    let tag = Arc::<str>::from("stable");
    for id in 0..6 {
        cache.publish([id; 32], 1800, &tag, 0, &[id; 1800]);
        let state = locked(&cache.pool);
        assert!(state.used <= 4096);
        assert_eq!(state.files.len(), 1);
    }
    assert!(cache.candidate(&[0; 32]).is_none());
    assert!(cache.candidate(&[3; 32]).is_none());
    if spill::can_write(&tempfile::tempfile().unwrap(), 1800) {
        assert_eq!(
            cache.lookup(&[4; 32], 1800, &tag, 0, 1800).unwrap(),
            vec![4; 1800]
        );
    }
    let cache = ReaderCache::new(4096, 0);
    for id in 0..4 {
        cache.publish([id; 32], 1800, &tag, 0, &[id; 1800]);
    }
    assert!(cache.candidate(&[2; 32]).is_none());
}

#[test]
fn pending_spill_stays_charged_and_concurrent_admissions_decline() {
    let budget = 4096;
    let cache = ReaderCache::new(budget, 16384);
    let tag = Arc::<str>::from("stable");
    cache.publish([0; 32], 2048, &tag, 0, &[0; 2048]);
    let disk = locked(&cache.pool).disk.clone();
    let stopped = cold(&disk);
    let publisher = cache.clone();
    let first_tag = tag.clone();
    let writer =
        std::thread::spawn(move || publisher.publish([1; 32], 2048, &first_tag, 0, &[1; 2048]));
    let limit = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while locked(&cache.pool).pending_spill == 0 {
        assert!(std::time::Instant::now() < limit);
        std::thread::yield_now();
    }
    let (done, completed) = std::sync::mpsc::channel();
    let mut racers = Vec::new();
    for id in 2..=16 {
        let cache = cache.clone();
        let tag = tag.clone();
        let done = done.clone();
        racers.push(std::thread::spawn(move || {
            cache.publish([id; 32], 2048, &tag, 0, &[id; 2048]);
            let _ = done.send(());
        }));
    }
    drop(done);
    let all_declined = (0..racers.len()).all(|_| {
        completed
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_ok()
    });
    let charges = {
        let index = locked(&cache.pool);
        (index.pending_spill, index.used)
    };
    drop(stopped);
    for racer in racers {
        racer.join().unwrap();
    }
    assert!(all_declined);
    assert_eq!(charges, (budget, 0));
    writer.join().unwrap();
    assert_eq!(locked(&cache.pool).pending_spill, 0);
    assert_eq!(cache.lookup(&[1; 32], 2048, &tag, 0, 1).unwrap(), vec![1]);
}

#[test]
#[cfg(feature = "host-integration")]
fn catalog_fields_are_framed_and_independent_of_owner_location() {
    let ids = [1, 2, 3, 4];
    let route: [&[u8]; 4] = [b"a", b"b", b"cd", b"e"];
    let key = |address: Option<&str>, ids, route| {
        instance::attach_catalog(address.map(String::from), ids, route);
        current_client().unwrap().partition
    };
    let original = key(None, ids, route);
    assert_eq!(original, key(Some("first.sock"), ids, route));
    assert_eq!(original, key(Some("second.sock"), ids, route));
    assert_ne!(original, key(None, ids, [b"a", b"b", b"c", b"de"]));
    for i in 0..4 {
        let mut other = ids;
        other[i] += 10;
        assert_ne!(original, key(None, other, route));
        let mut changed = route;
        changed[i] = b"other";
        assert_ne!(original, key(None, ids, changed));
    }
    instance::attach_catalog(None, [0; 4], [b""; 4]);
    assert!(current_client().is_none());
}

#[test]
fn identical_block_coordinates_do_not_alias_across_hierarchies() {
    use RangeDomain::{Embedded, Verified};
    #[cfg(feature = "host-integration")]
    use RangeDomain::{Postgres, Unscoped};
    let table = uuid::Uuid::from_u128(1);
    let parent = (table, 10, 11);
    let base = Embedded([1; 32]);
    let key = |domain, storage, identity, path: &str| {
        range_id(domain, storage, identity, identity::fingerprint(&[path]))
    };
    let storage = [2; 32];
    let ids = [
        key(base, storage, parent, KEY),
        key(Verified([1; 32]), storage, parent, KEY),
        #[cfg(feature = "host-integration")]
        key(Postgres([1; 32]), storage, parent, KEY),
        #[cfg(feature = "host-integration")]
        key(Postgres([9; 32]), storage, parent, KEY),
        key(Embedded([9; 32]), storage, parent, KEY),
        #[cfg(feature = "host-integration")]
        key(Unscoped, storage, parent, KEY),
        key(base, [3; 32], parent, KEY),
        key(base, storage, (uuid::Uuid::from_u128(2), 10, 11), KEY),
        key(base, storage, (table, 12, 11), KEY),
        key(base, storage, (table, 10, 12), KEY),
        key(base, storage, parent, "other/data/a1.parquet"),
        key(base, storage, parent, "table/data/a2.parquet"),
    ];
    assert_eq!(ids.into_iter().collect::<BTreeSet<_>>().len(), ids.len());
    let tag: Arc<str> = Arc::from("\"0123456789abcdef0123456789abcdef\"");
    // Force the same tag, length and offsets with deliberately different payloads.
    // A single resident slot forces demotion and re-promotion on a real volume.
    let spill = tempfile::tempfile().is_ok_and(|file| spill::can_write(&file, 16));
    for bytes in [1024 * 1024, 2 * OVERHEAD + 16] {
        if !spill && bytes < 1024 * 1024 {
            continue;
        }
        let cache = ReaderCache::new(bytes, 1024 * 1024);
        for (i, id) in ids.iter().enumerate() {
            assert!(cache.candidate(id).is_none());
            cache.publish(*id, 64, &tag, 12, &[u8::try_from(i).unwrap(); 16]);
        }
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                cache.lookup(id, 64, &tag, 14, 5),
                Some(vec![u8::try_from(i).unwrap(); 5])
            );
            assert_eq!(cache.lookup(id, 64, &tag, 11, 5), None);
            assert_eq!(cache.lookup(id, 65, &tag, 14, 5), None);
            assert_eq!(cache.lookup(id, 64, "changed", 14, 5), None);
        }
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn delivery_counts_only_served_ranges_and_separates_validation() {
    use crate::storage::{begin_origin_capture, end_origin_capture};
    let origin = source();
    begin_origin_capture();
    let payload = open(&origin, "a", 42).get_range(KEY, 0, 16).unwrap();
    let cold = end_origin_capture();
    assert_eq!(cold.range_bytes, 16);
    assert_eq!(cold.delivery, crate::storage::DeliveryCounters::default());

    begin_origin_capture();
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 4, 8).unwrap(), payload[4..12]);
    assert_eq!(warm.get_range(KEY, 0, 16).unwrap(), payload);
    warm.get_range(KEY, 20, 3).unwrap();
    let sample = end_origin_capture();
    assert_eq!((sample.range_gets, sample.range_bytes), (2, 4));
    assert_eq!(sample.delivery.validation_probes, 1);
    assert_eq!(sample.delivery.validated_objects, 1);
    assert_eq!(sample.delivery.memory_hits, 2);
    assert_eq!(sample.delivery.memory_bytes, 24);
    assert_eq!(sample.delivery.disk_hits, 0);
}

#[test]
fn disk_promotion_attributes_only_the_first_read_to_disk() {
    if !spill::can_write(&tempfile::tempfile().unwrap(), 1800) {
        return;
    }
    let cache = ReaderCache::new(4096, 16384);
    let tag = Arc::from("\"12345678901234567890123456789012\"");
    for i in 0..2 {
        cache.publish([i; 32], 8192, &tag, 12, &[i; 1800]);
    }
    let read = || cache.lookup_tier(&[0; 32], 8192, &tag, 14, 5).unwrap();
    assert_eq!(read(), (Tier::Disk, vec![0; 5]));
    assert_eq!(read(), (Tier::Memory, vec![0; 5]));
}

#[cfg(feature = "host-integration")]
pub(super) fn recorded_handle(origin: &Origin, len: u64) -> (StorageIo, S3Options) {
    let s3 = S3Options {
        endpoint: Some(origin.endpoint.clone()),
        region: Some("us-east-1".into()),
        access_key_id: Some("fixture-id".into()),
        secret_access_key: Some("fixture".into()),
        path_style: true,
    };
    let loc = Location::S3 {
        bucket: "fixture".into(),
        key: KEY.into(),
    };
    let io = StorageIo::open_bound_s3(&loc, &s3)
        .unwrap()
        .with_declared_len(len);
    (io, s3)
}

#[test]
#[cfg(feature = "host-integration")]
fn required_generations_survive_disabled_and_full_optional_admissions() {
    let origin = source();
    let bytes = [9; 32];
    let tag = test_origin::etag(&bytes);
    let uri = format!("s3://fixture/{KEY}");

    for (capacity, slots) in [(0, 0), (65536, 4096)] {
        let (base, s3) = recorded_handle(&origin, bytes.len() as u64);
        let optional = RecordedData {
            owner: ReaderCache::new(capacity, 0),
            domain: [1; 32],
            validators: None,
        };
        let task = |options: &S3Options, data: &RecordedData, snapshot| {
            let mut io = base.clone();
            let identity = (uuid::Uuid::from_u128(41), snapshot, 1);
            bind_embedded(&mut io, options, KEY, identity, data, &uri).map(|()| io)
        };
        let mark = origin.mark();
        for snapshot in 1..=slots {
            assert!(task(&s3, &optional, snapshot).unwrap().data_lease.is_some());
        }
        let next = slots + 1;
        assert!(task(&s3, &optional, next).unwrap().data_lease.is_none());

        let required = RecordedData {
            owner: optional.owner.clone(),
            domain: optional.domain,
            validators: Some(BTreeMap::from([(uri.clone(), tag.clone())])),
        };
        let mut other = s3.clone();
        other.access_key_id = Some("other".into());
        assert!(matches!(
            task(&other, &required, next),
            Err(StorageError::Precondition(_))
        ));
        assert_eq!(origin.mark(), mark);

        // Each task needs its own first decision, shared only with its clones.
        let first = task(&s3, &required, next).unwrap();
        let clone = first.clone();
        let second = task(&s3, &required, next).unwrap();
        origin.replace(DATA, vec![7; bytes.len()]);
        assert!(matches!(
            first.get_range(KEY, 4, 8),
            Err(StorageError::Precondition(_))
        ));
        origin.replace(DATA, bytes.to_vec());
        assert_eq!(second.get_range(KEY, 4, 8).unwrap(), bytes[4..12]);
        assert!(matches!(
            clone.get_range(KEY, 4, 8),
            Err(StorageError::Precondition(_))
        ));

        let requests = origin.since(mark);
        assert_eq!(requests.len(), 2);
        assert_eq!((requests[0].status, requests[1].status), (412, 206));
        for request in requests {
            assert_eq!(request.path, DATA);
            assert_eq!(request.byte_range, Some((4, Some(11))));
            assert_eq!(request.if_match.as_ref(), Some(&tag));
        }
    }
}

#[cfg(feature = "host-integration")]
fn verified_handle(origin: &Origin, owner: &ReaderCache, domain: Id) -> StorageIo {
    let bytes = origin.object(DATA).unwrap();
    let (mut io, s3) = recorded_handle(origin, bytes.len() as u64);
    bind_embedded(
        &mut io,
        &s3,
        KEY,
        (uuid::Uuid::from_u128(41), 42, 1),
        &RecordedData {
            owner: owner.clone(),
            domain,
            validators: Some(BTreeMap::from([(DATA.into(), test_origin::etag(&bytes))])),
        },
        DATA,
    )
    .unwrap();
    io
}

// The fixture records each GET before responding. Hold that barrier
// through both first polls so an immediate loopback reply cannot turn
// the second miss into a sequential cache hit. Never await under the lock.
#[cfg(feature = "host-integration")]
fn start_pair<A: std::future::Future, B: std::future::Future>(
    origin: &Origin,
    first: A,
    second: B,
) -> (std::pin::Pin<Box<A>>, std::pin::Pin<Box<B>>) {
    use futures_util::FutureExt;

    let mut first = Box::pin(first);
    let mut second = Box::pin(second);
    let barrier = origin.requests.lock().unwrap();
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    drop(barrier);
    (first, second)
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_overlapping_misses_keep_both_probes_and_share_the_next_range() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let owner = ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte);
    let (opening, first_meter) = owner.with_wait_meter();
    let (other, second_meter) = opening.with_wait_meter();
    let a = verified_handle(&origin, &opening, [1; 32]);
    let b = verified_handle(&origin, &other, [1; 32]);
    let mark = origin.mark();
    for handle in [&a, &b] {
        assert_eq!(handle.get_range(KEY, 0, 16).unwrap(), vec![9; 16]);
    }
    let checks = origin.since(mark);
    assert_eq!(checks.len(), 2);
    assert!(checks
        .iter()
        .all(|r| r.status == 206 && r.if_match.is_some()));
    let mark = origin.mark();
    let (first, second) = a
        .read(async {
            let (first, second) = start_pair(
                &origin,
                a.get_range_async(KEY, 128, 256),
                b.get_range_async(KEY, 128, 256),
            );
            assert_eq!(second_meter.stats().pending, 1);
            assert_eq!(first_meter.stats(), RangeWaitStats::default());
            Ok(tokio::join!(biased; first, second))
        })
        .unwrap();
    assert_eq!(first.unwrap(), vec![9; 256]);
    assert_eq!(second.unwrap(), vec![9; 256]);
    assert_eq!(origin.since(mark).len(), 1);
    assert_eq!(first_meter.stats(), RangeWaitStats::default());
    let stats = second_meter.stats();
    assert_eq!((stats.joined, stats.pending, stats.notified), (1, 0, 1));
    assert_eq!((stats.recheck_hits, stats.recheck_misses), (1, 0));
    assert_eq!(b.get_range(KEY, 128, 256).unwrap(), vec![9; 256]);
    assert_eq!(second_meter.stats(), stats);
}

#[cfg(feature = "host-integration")]
fn stall_verified_miss<'a>(owner: &'a ReaderCache, handle: &StorageIo) -> flights::Leader<'a> {
    let lease = handle.data_lease.as_ref().unwrap();
    let key = flights::Key {
        id: lease.id,
        len: lease.len,
        pin: lease.required.clone().unwrap(),
        start: 128,
        size: 256,
    };
    let flights::Claim::Lead(guard) = flights::claim(&owner.pool, key) else {
        panic!("expected a free slot")
    };
    guard
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_waiter_cancellation_and_timeout_do_not_steal_the_producers_slot() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let (owner, meter) =
        ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte).with_wait_meter();
    let handle = verified_handle(&origin, &owner, [1; 32]);
    handle.get_range(KEY, 0, 16).unwrap();
    let guard = stall_verified_miss(&owner, &handle);
    let mark = origin.mark();
    let token = crate::storage::ReadCancellation::default();
    let interrupted = handle.clone().with_cancellation(token.clone());
    handle
        .read(async {
            let mut read = Box::pin(interrupted.get_range_async(KEY, 128, 256));
            assert!(futures_util::poll!(&mut read).is_pending());
            token.cancel();
            assert_eq!(meter.stats().pending, 1);
            drop(read);
            let stats = meter.stats();
            assert_eq!((stats.pending, stats.abandoned), (0, 1));
            Ok(())
        })
        .unwrap();
    assert_eq!(origin.mark(), mark);
    // Elapsed time depends on the age of the producer. The paused-clock
    // tests cover the deadline. Here check the actual fallback and its pin.
    assert_eq!(handle.get_range(KEY, 128, 256).unwrap(), vec![9; 256]);
    let reads = origin.since(mark);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].byte_range, Some((128, Some(383))));
    assert!(reads[0].if_match.is_some());
    assert_eq!(handle.get_range(KEY, 128, 256).unwrap(), vec![9; 256]);
    assert_eq!(origin.since(mark).len(), 1);
    drop(guard);
    drop(stall_verified_miss(&owner, &handle));
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_waiter_rechecks_cancellation_on_wakeup_before_using_cached_bytes() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let (owner, meter) =
        ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte).with_wait_meter();
    let handle = verified_handle(&origin, &owner, [1; 32]);
    handle.get_range(KEY, 0, 16).unwrap();
    let guard = stall_verified_miss(&owner, &handle);
    let mark = origin.mark();
    let token = crate::storage::ReadCancellation::default();
    let interrupted = handle.clone().with_cancellation(token.clone());
    handle
        .read(async {
            let mut read = Box::pin(interrupted.get_range_async(KEY, 128, 256));
            assert!(futures_util::poll!(&mut read).is_pending());
            let lease = handle.data_lease.as_ref().unwrap();
            owner.publish(
                lease.id,
                lease.len,
                lease.required.as_ref().unwrap(),
                128,
                &[9; 256],
            );
            token.cancel();
            drop(guard);
            assert!(matches!(read.await, Err(StorageError::ReadInterrupted)));
            Ok(())
        })
        .unwrap();
    assert_eq!(handle.get_range(KEY, 128, 256).unwrap(), vec![9; 256]);
    assert_eq!(origin.mark(), mark);
    let stats = meter.stats();
    assert_eq!((stats.pending, stats.notified), (0, 1));
    assert_eq!(stats.recheck_hits + stats.recheck_misses, 0);
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_abandoned_fetch_releases_the_waiter_but_never_lends_a_grant() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let (owner, meter) =
        ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte).with_wait_meter();
    let a = verified_handle(&origin, &owner, [1; 32]);
    let b = verified_handle(&origin, &owner, [1; 32]);
    for handle in [&a, &b] {
        handle.get_range(KEY, 0, 16).unwrap();
    }
    let mark = origin.mark();
    a.read(async {
        let (first, second) = start_pair(
            &origin,
            a.get_range_async(KEY, 128, 256),
            b.get_range_async(KEY, 128, 256),
        );
        drop(first);
        assert_eq!(second.await?, vec![9; 256]);
        Ok(())
    })
    .unwrap();
    // The cancelled request may already have reached the provider.
    let reads = origin.since(mark);
    assert!((1..=2).contains(&reads.len()));
    assert!(reads
        .iter()
        .all(|r| r.byte_range == Some((128, Some(383))) && r.if_match.is_some()));
    drop(stall_verified_miss(&owner, &a));
    let stats = meter.stats();
    assert_eq!((stats.joined, stats.pending, stats.notified), (1, 0, 1));
    assert_eq!((stats.recheck_hits, stats.recheck_misses), (0, 1));
    let fresh = verified_handle(&origin, &owner, [1; 32]);
    let mark = origin.mark();
    origin.revoke(true);
    assert!(fresh.get_range(KEY, 128, 256).is_err());
    assert_eq!(origin.since(mark).len(), 1);
    assert_eq!(meter.stats(), stats);
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_bad_response_never_becomes_a_shared_answer() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let owner = ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte);
    let a = verified_handle(&origin, &owner, [1; 32]);
    let b = verified_handle(&origin, &owner, [1; 32]);
    for handle in [&a, &b] {
        handle.get_range(KEY, 0, 16).unwrap();
    }
    let mark = origin.mark();
    origin.script(DATA, Answer::FullBody);
    let (first, second) = a
        .read(async {
            let (first, second) = start_pair(
                &origin,
                a.get_range_async(KEY, 128, 256),
                b.get_range_async(KEY, 128, 256),
            );
            Ok(tokio::join!(biased; first, second))
        })
        .unwrap();
    assert!(first.is_err());
    assert_eq!(second.unwrap(), vec![9; 256]);
    assert_eq!(origin.since(mark).len(), 2);
    origin.replace(DATA, vec![7; 4096]);
    let fresh = verified_handle(&origin, &owner, [1; 32]);
    assert!(fresh.get_range(KEY, 128, 256).is_err());
    let isolated = verified_handle(&origin, &owner, [2; 32]);
    assert_eq!(isolated.get_range(KEY, 128, 256).unwrap(), vec![7; 256]);
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_misses_remain_independent_by_default_and_across_domains() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let normal = ReaderCache::new(65536, 0);
    let shared = ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte);
    let disabled = ReaderCache::new_with_coalescing(0, 0, ValidationProbe::OneByte);
    for (cache, other_domain) in [(&normal, 1), (&shared, 2), (&disabled, 1)] {
        let (view, meter) = cache.with_wait_meter();
        let a = verified_handle(&origin, &view, [1; 32]);
        let b = verified_handle(&origin, &view, [other_domain; 32]);
        let mark = origin.mark();
        for handle in [&a, &b] {
            handle.get_range(KEY, 0, 16).unwrap();
        }
        let (x, y) = a
            .read(async {
                let (first, second) = start_pair(
                    &origin,
                    a.get_range_async(KEY, 128, 256),
                    b.get_range_async(KEY, 128, 256),
                );
                Ok(tokio::join!(biased; first, second))
            })
            .unwrap();
        assert_eq!(x.unwrap(), vec![9; 256]);
        assert_eq!(y.unwrap(), vec![9; 256]);
        assert_eq!(origin.since(mark).len(), 4);
        assert_eq!(meter.stats(), RangeWaitStats::default());
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn multiple_verified_waiters_retire_independently_on_one_opening() {
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let owner = ReaderCache::new_with_coalescing(65536, 0, ValidationProbe::OneByte);
    let (opening, meter) = owner.with_wait_meter();
    let first = verified_handle(&origin, &opening, [1; 32]);
    let second = verified_handle(&origin, &opening.clone(), [1; 32]);
    let third = verified_handle(&origin, &opening, [1; 32]);
    let mark = origin.mark();
    for handle in [&first, &second, &third] {
        handle.get_range(KEY, 0, 16).unwrap();
    }
    assert_eq!(origin.since(mark).len(), 3);
    let mark = origin.mark();
    let guard = stall_verified_miss(&owner, &first);
    first
        .read(async {
            let (one, two) = start_pair(
                &origin,
                first.get_range_async(KEY, 128, 256),
                second.get_range_async(KEY, 128, 256),
            );
            let mut three = Box::pin(third.get_range_async(KEY, 128, 256));
            assert!(futures_util::poll!(&mut three).is_pending());
            assert_eq!(meter.stats().pending, 3);
            drop(two);
            assert_eq!(meter.stats().pending, 2);
            let lease = first.data_lease.as_ref().unwrap();
            owner.publish(
                lease.id,
                lease.len,
                lease.required.as_ref().unwrap(),
                128,
                &[9; 256],
            );
            drop(guard);
            let (first_result, third_result) = tokio::join!(one, three);
            assert_eq!(first_result?, vec![9; 256]);
            assert_eq!(third_result?, vec![9; 256]);
            Ok(())
        })
        .unwrap();
    let stats = meter.stats();
    assert_eq!((stats.joined, stats.pending, stats.abandoned), (3, 0, 1));
    assert_eq!(
        (stats.notified, stats.recheck_hits, stats.recheck_misses),
        (2, 2, 0)
    );
    assert_eq!(origin.mark(), mark);
}

#[test]
fn a_spill_retry_cannot_replace_a_file_with_partial_credit() {
    let owner = ReaderCache::new(2 * OVERHEAD + 8, 0);
    let tag = Arc::<str>::from(r#""0123456789abcdef0123456789abcdef""#);
    let id = [1; 32];
    owner.publish(id, 8, &tag, 0, &[1; 4]);
    let charge = owner.plan(id, 8, &tag, 0, &[1; 8]).unwrap();
    assert_eq!(charge, OVERHEAD + 4);
    let dead = owner.publish_funded(
        id,
        8,
        &tag,
        0,
        &[1; 8],
        Some(RetentionReservation {
            id: 7,
            bytes: charge,
        }),
    );
    assert_eq!(dead, [7]);
    assert_eq!(owner.memory_stats().charged, 0);
}

#[test]
#[cfg(feature = "host-integration")]
fn validation_age_shadow_observes_without_serving() {
    let origin = source();
    let shadow = ValidationAgeShadow::default();
    set_shadow(Some(shadow.clone()));
    let read = || open(&origin, "a", 42).get_range(KEY, 0, 8);
    let original = read().unwrap();
    let mark = origin.mark();
    assert_eq!(read().unwrap(), original);
    assert_eq!(read().unwrap(), original);
    assert_eq!(origin.since(mark).len(), 2);
    let stats = shadow.stats();
    assert_eq!((stats.probes, stats.hits_300s, stats.hits_600s), (2, 1, 1));
    origin.script(DATA, Answer::Status(403));
    assert!(read().is_err());
    assert_eq!(origin.since(mark).last().unwrap().status, 403);
    let stats = shadow.stats();
    assert_eq!(
        (stats.failures, stats.conflicts_300s, stats.conflicts_600s),
        (1, 1, 1)
    );
    set_shadow(None);
}

#[test]
#[cfg(feature = "host-integration")]
fn validation_age_distinguishes_origin_evidence_from_incomplete_proof() {
    for (answer, conflict) in [
        (Answer::Status(412), 1),
        (Answer::Status(404), 1),
        (
            Answer::Tag(Some(r#""00000000000000000000000000000000""#)),
            1,
        ),
        (Answer::Partial("bytes 0-0/999999", vec![1]), 1),
        (Answer::Tag(None), 0),
        (Answer::SignedRange, 0),
    ] {
        let origin = source();
        let shadow = ValidationAgeShadow::default();
        set_shadow(Some(shadow.clone()));
        let read = || open(&origin, "a", 42).get_range(KEY, 0, 8);
        read().unwrap();
        read().unwrap();
        origin.script(DATA, answer);
        assert!(read().is_err());
        let stats = shadow.stats();
        assert_eq!((stats.probes, stats.failures), (2, 1));
        assert_eq!(
            (stats.conflicts_300s, stats.conflicts_600s),
            (conflict, conflict)
        );
        assert_eq!(stats.inconclusive, 1 - conflict);
        set_shadow(None);
    }
}

#[test]
#[cfg(feature = "host-integration")]
fn dropping_an_inflight_probe_invalidates_both_windows() {
    let origin = source();
    let shadow = ValidationAgeShadow::default();
    set_shadow(Some(shadow.clone()));
    let read = || open(&origin, "a", 42).get_range(KEY, 0, 8);
    let expected = read().unwrap();
    assert_eq!(read().unwrap(), expected);
    let (entered, held) = std::sync::mpsc::channel();
    origin.script(DATA, Answer::Hold(entered));
    let handle = open(&origin, "a", 42);
    handle.read(async {
        let mut probe = Box::pin(handle.get_range_async(KEY, 0, 8));
        let release = tokio::select! {
            result = &mut probe => panic!("expected an inflight probe: {result:?}"),
            release = tokio::task::spawn_blocking(move || held.recv_timeout(std::time::Duration::from_secs(5))) =>
                release.unwrap().unwrap(),
        };
        drop(probe);
        release.send(()).unwrap();
        Ok(())
    }).unwrap();
    assert_eq!(read().unwrap(), expected);
    assert_eq!(
        shadow.stats(),
        ValidationAgeStats {
            probes: 3,
            failures: 1,
            inconclusive: 1,
            ..Default::default()
        }
    );
    set_shadow(None);
}

#[test]
#[cfg(feature = "host-integration")]
fn verified_cached_reads_need_a_live_grant_and_use_the_fixed_max_age() {
    use std::time::{Duration, Instant};
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let cache = ReaderCache::new(65536, 0);
    let expires = Instant::now() + Duration::from_secs(300);
    let grant = ValidationGrant::new(expires);
    let allowed = cache.with_validation_grant(&grant);
    let read = |view: &ReaderCache, domain: u8| {
        verified_handle(&origin, view, [domain; 32])
            .get_range(KEY, 0, 16)
            .unwrap()
    };
    assert_eq!(read(&allowed, 1), vec![9; 16]);
    let mark = origin.mark();
    assert_eq!(read(&allowed, 1), vec![9; 16]);
    assert_eq!(origin.since(mark).len(), 0);
    assert_eq!(read(&cache, 1), vec![9; 16]);
    assert_eq!(
        read(
            &allowed.with_validation_max_age(ValidationMaxAge::resolve(None, Some(0))),
            1
        ),
        vec![9; 16]
    );
    assert_eq!(read(&allowed, 2), vec![9; 16]);
    assert_eq!(origin.since(mark).len(), 3);
    let active = verified_handle(&origin, &allowed, [1; 32]);
    assert_eq!(active.get_range(KEY, 0, 16).unwrap(), vec![9; 16]);
    grant.revoke();
    assert_eq!(active.get_range(KEY, 0, 16).unwrap(), vec![9; 16]);
    assert_eq!(origin.since(mark).len(), 4);
}

#[cfg(feature = "host-integration")]
#[test]
fn a_confirmed_body_still_saves_its_probe_after_pressure() {
    use std::time::{Duration, Instant};
    let origin = source();
    origin.replace(DATA, vec![9; 4096]);
    let grant = ValidationGrant::new(Instant::now() + Duration::from_secs(300));
    let allowed = ReaderCache::new(65536, 0).with_validation_grant(&grant);
    let read = || {
        let io = verified_handle(&origin, &allowed, [1; 32]);
        assert_eq!(io.get_range(KEY, 0, 16).unwrap(), vec![9; 16]);
    };
    // Keep one older confirmation ahead of the real read, then admit
    // enough distinct files to displace just that older confirmation.
    let tag = Arc::from("other");
    grant.confirm([0; 32], 10, &tag, Instant::now());
    read();
    let mark = origin.mark();
    for n in 1_u32..4096 {
        let mut key = [0; 32];
        key[..4].copy_from_slice(&n.to_be_bytes());
        grant.confirm(key, 10, &tag, Instant::now());
    }
    read();
    assert_eq!(origin.since(mark).len(), 0);
    grant.revoke();
    read();
    assert_eq!(origin.since(mark).len(), 1);
}

#[test]
fn funded_extent_at_the_last_valid_offset_charges_its_length() {
    let owner = ReaderCache::new(4 * OVERHEAD, 0);
    let id = [1; 32];
    let tag: Arc<str> = "generation".into();
    let end = u64::MAX;
    let start = end - 4;
    let bytes = owner.plan(id, end, &tag, start, b"last").unwrap();
    assert_eq!(bytes, 2 * OVERHEAD + 4);
    let credit = RetentionReservation { id: 1, bytes };
    assert_eq!(
        owner.publish_funded(id, end, &tag, start, b"last", Some(credit)),
        Vec::<u64>::new()
    );
    assert_eq!(owner.memory_stats().charged, bytes);
    assert_eq!(owner.lookup(&id, end, &tag, start, 4).unwrap(), b"last");
    assert_eq!(owner.plan(id, end, &tag, start, b"extra"), None);
    assert_eq!(
        owner.plan(id, end, &tag, start - 1, b"first"),
        Some(OVERHEAD + 1)
    );
}

#[test]
fn funded_extent_reprices_all_gaps_after_a_competing_fill() {
    let owner = ReaderCache::new(8 * OVERHEAD, 0);
    let id = [2; 32];
    let tag: Arc<str> = "generation".into();
    let data = b"abcdefghi";
    let bytes = owner.plan(id, 9, &tag, 0, data).unwrap();
    // Another publisher creates three holes. Their bookkeeping costs
    // more than the original full-file reservation.
    let other = owner.clone();
    for start in [2, 5] {
        let pos = usize::try_from(start).unwrap();
        let credit = RetentionReservation {
            id: start,
            bytes: other.plan(id, 9, &tag, start, &data[pos..=pos]).unwrap(),
        };
        assert_eq!(
            other.publish_funded(id, 9, &tag, start, &data[pos..=pos], Some(credit)),
            Vec::<u64>::new()
        );
    }
    let fresh = owner.plan(id, 9, &tag, 0, data).unwrap();
    assert_eq!(fresh, 3 * OVERHEAD + 7);
    let before = owner.memory_stats().charged;
    let credit = RetentionReservation { id: 9, bytes };
    assert_eq!(
        owner.publish_funded(id, 9, &tag, 0, data, Some(credit)),
        [9]
    );
    assert_eq!(owner.memory_stats().charged, before);
    assert_eq!(owner.lookup(&id, 9, &tag, 0, 2), None);
    let retry = RetentionReservation {
        id: 10,
        bytes: fresh,
    };
    assert_eq!(
        owner.publish_funded(id, 9, &tag, 0, data, Some(retry)),
        Vec::<u64>::new()
    );
    assert_eq!(owner.memory_stats().charged, before + fresh);
    assert_eq!(owner.lookup(&id, 9, &tag, 0, 9).unwrap(), data);
    let mut index = locked(&owner.pool);
    assert!(index.discard(&id));
    assert_eq!(index.reservations, [2, 5, 10]);
    assert_eq!(index.used, 0);
}

#[test]
fn funded_range_publication_matches_a_byte_map() {
    let owner = ReaderCache::new(64 * 1024, 0);
    let id = [1; 32];
    let tag = Arc::<str>::from(r#""0123456789abcdef0123456789abcdef""#);
    let object = b"0123456789abcdef";
    let len = object.len() as u64;
    let mut resident = [None; 16];
    let mut total = 0;

    // Form islands, extend from either side, bridge several gaps in one
    // publish, then replay a fully covered range across extent boundaries.
    let trace = [2..5, 8..11, 13..15, 4..7, 12..14, 9..10, 1..16, 0..4, 0..16];
    for (step, range) in trace.into_iter().enumerate() {
        let offset = range.start as u64;
        let data = &object[range.clone()];
        // One file record, then a record per run of newly covered bytes.
        let mut charge = u64::from(total == 0) * 1024;
        let mut in_gap = false;
        for (slot, &byte) in resident[range].iter_mut().zip(data) {
            let missing = slot.is_none();
            if missing {
                charge += 1 + u64::from(!in_gap) * 1024;
                *slot = Some(byte);
            }
            in_gap = missing;
        }
        let expected = (charge != 0).then_some(charge);
        assert_eq!(owner.plan(id, len, &tag, offset, data), expected);
        let credit = expected.map(|bytes| RetentionReservation {
            id: step as u64 + 1,
            bytes,
        });
        let dead = owner.publish_funded(id, len, &tag, offset, data, credit);
        assert_eq!(dead, Vec::<u64>::new());
        total += charge;
        assert_eq!(owner.memory_stats().charged, total);

        for start in 0..resident.len() {
            for end in start + 1..=resident.len() {
                let expected: Option<Vec<_>> = resident[start..end].iter().copied().collect();
                let actual = owner.lookup(&id, len, &tag, start as u64, (end - start) as u64);
                assert_eq!(actual, expected, "step {step}, {start}..{end}");
            }
        }
    }
}

#[test]
fn malformed_fill_returns_only_its_own_credit() {
    let owner = ReaderCache::new(4096, 0);
    let tag = Arc::from("generation");
    // A previous release pass has work queued. Invalid input should
    // never enter the index or take ownership of that work.
    locked(&owner.pool).reservations.push(17);
    for (start, data) in [(0, &b""[..]), (9, &b"a"[..]), (u64::MAX, &b"ab"[..])] {
        let credit = RetentionReservation {
            id: 18,
            bytes: 2050,
        };
        assert_eq!(
            owner.publish_funded([2; 32], 9, &tag, start, data, Some(credit)),
            [18]
        );
        assert_eq!(locked(&owner.pool).reservations, [17]);
    }
}

#[cfg(feature = "host-integration")]
#[path = "ranges_tests/routes.rs"]
mod routes;
