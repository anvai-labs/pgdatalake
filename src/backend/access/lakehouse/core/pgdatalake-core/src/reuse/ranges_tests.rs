use super::*;
use crate::reuse::test_origin::{self, Answer, Origin, DATA, METADATA};
use crate::storage::Location;

const KEY: &str = "table/data/a1.parquet";

fn source() -> Origin {
    set_capacity(0);
    set_capacity(64 * 1024);
    Origin::start(test_origin::table_objects(), METADATA)
}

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
    bind(&mut io, &s3, KEY, uuid::Uuid::from_u128(1), snapshot, 1).unwrap();
    io
}

#[test]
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
    assert!(requests[0].is_probe() && requests[0].status == 304);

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
fn warm_range_never_outlives_its_authorization() {
    let origin = source();
    open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
    for (key, pin) in [("b", 42), ("a", 43)] {
        let mark = origin.mark();
        open(&origin, key, pin).get_range(KEY, 0, 12).unwrap();
        let requests = origin.since(mark);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].status, 206);
        assert!(!requests[0].is_probe());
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
    for answer in [Answer::Status(403), Answer::Natural, Answer::FullBody] {
        let mark = origin.mark();
        open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
        assert!(!origin.since(mark)[0].is_probe());
        origin.script(DATA, answer);
        assert!(open(&origin, "a", 42).get_range(KEY, 0, 12).is_err());
    }
}

#[test]
fn disabled_reads_and_bad_validators_cannot_seed_reuse() {
    let origin = source();
    set_capacity(0);
    open(&origin, "a", 42).get_range(KEY, 0, 12).unwrap();
    set_capacity(64 * 1024);
    for tag in [None, Some("W/\"weak\""), Some("*")] {
        origin.script(DATA, Answer::Tag(tag));
        assert!(open(&origin, "a", 42).get_range(KEY, 0, 12).is_err());
    }
    assert!(origin.since(0).iter().all(|r| !r.is_probe()));
}

#[test]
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
    assert!(origin.since(mark)[0].is_probe());
    assert!(warm.get_range("table/data/sibling.parquet", 0, 8).is_err());
}

#[test]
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
    assert!(origin.since(0).iter().all(|r| !r.is_probe()));
    for answer in [
        Answer::Partial("bytes 1-8/100", vec![1; 8]),
        Answer::Partial("bytes 0-7/100", vec![1; 4]),
    ] {
        origin.script(DATA, answer);
        assert!(open(&origin, "a", 1).get_range(KEY, 0, 8).is_err());
    }
}

#[test]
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
fn overlapping_demands_cover_the_union_and_skip_holes() {
    let origin = source();
    // Three pieces occupy 32 payload bytes, even after a spanning fill.
    set_capacity(4 * OVERHEAD + 32);
    let cold = open(&origin, "a", 42);
    let bytes = origin.object(DATA).unwrap();
    cold.get_range(KEY, 24, 8).unwrap();
    cold.get_range(KEY, 0, 8).unwrap();
    cold.get_range(KEY, 4, 24).unwrap();
    let mark = origin.mark();
    let warm = open(&origin, "a", 42);
    assert_eq!(warm.get_range(KEY, 0, 32).unwrap(), bytes[..32]);
    assert_eq!(warm.get_range(KEY, 6, 21).unwrap(), bytes[6..27]);
    assert_eq!(origin.since(mark).len(), 1);
}
