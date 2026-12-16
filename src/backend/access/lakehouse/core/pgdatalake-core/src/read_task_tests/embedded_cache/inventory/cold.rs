use super::*;
use std::{sync::mpsc, time::Duration};

fn window(cache: InventoryCache, bytes: u64) -> InventoryCache {
    cache.with_cold_manifest_window(NonZeroUsize::new(4).unwrap(), bytes)
}

fn overlap(f: &Fixture) {
    let (send, arrivals) = mpsc::channel();
    for path in [DATA_MANIFEST, DELETE_MANIFEST] {
        f.origin.script(path, Answer::Hold(send.clone()));
    }
    std::thread::scope(|scope| {
        let read = scope.spawn(|| f.check(false));
        let first = arrivals.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = arrivals.recv_timeout(Duration::from_secs(3));
        first.send(()).unwrap();
        if let Ok(other) = &second {
            other.send(()).unwrap();
        } else {
            arrivals
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .send(())
                .unwrap();
        }
        read.join().unwrap();
        assert!(
            second.is_ok(),
            "both child GETs must start before either response"
        );
    });
}

#[test]
fn bounded_cold_children_overlap_then_validate_each_warm_proof() {
    for rest in [false, true] {
        let mut f = Fixture::new(1 << 20);
        f.rest = rest;
        let total = [DATA_MANIFEST, DELETE_MANIFEST]
            .iter()
            .map(|path| f.origin.object(path).unwrap().len() as u64)
            .sum();
        f.cache = window(f.cache, total);
        overlap(&f);
        f.check(true);
        assert_eq!(f.cache.stats().fills, 1);
        assert_eq!(f.cache.stats().hits, 1);
    }
}

fn fail_first_without_lookahead(f: &Fixture) {
    let mark = f.origin.mark();
    f.origin.script(DATA_MANIFEST, Answer::Status(403));
    assert!(f.read().is_err());
    let calls = f.origin.since(mark);
    assert!(calls
        .iter()
        .any(|r| r.path == DATA_MANIFEST && r.status == 403));
    assert!(!calls
        .iter()
        .any(|r| r.path == DELETE_MANIFEST || r.path.ends_with(".parquet")));
    assert_eq!(f.cache.stats().entries, 0);
}

#[test]
fn disabled_or_one_byte_short_preserves_demand_reads() {
    for mode in 0..5 {
        let mut f = Fixture::new(1 << 20);
        let bytes = [DATA_MANIFEST, DELETE_MANIFEST]
            .iter()
            .map(|p| f.origin.object(p).unwrap().len() as u64)
            .sum::<u64>();
        f.cache = match mode {
            0 => f.cache,
            1 => window(f.cache, 0),
            2 => f.cache.with_cold_manifest_window(NonZeroUsize::MIN, bytes),
            3 => window(f.cache, bytes - 1),
            _ => window(InventoryCache::new(0), bytes),
        };
        fail_first_without_lookahead(&f);
        f.check(false);
    }
}

#[test]
fn cancellation_or_decode_error_drops_held_sibling_and_restores_shared_budget() {
    for cancel in [true, false] {
        let mut f = Fixture::new(1 << 20);
        f.cache = f
            .cache
            .with_cold_manifest_window(NonZeroUsize::new(2).unwrap(), 1 << 20);
        let mut sibling = Fixture::new(1 << 20);
        sibling.cache = f.cache.clone();
        if !cancel {
            let n = f.origin.object(DATA_MANIFEST).unwrap().len();
            f.origin.replace(DATA_MANIFEST, vec![0; n]);
        }
        let (one, a) = mpsc::channel();
        let (two, b) = mpsc::channel();
        f.origin.script(DATA_MANIFEST, Answer::Hold(one));
        f.origin.script(DELETE_MANIFEST, Answer::Hold(two));
        let meter = S3RequestMeter::default();
        let mark = f.origin.mark();
        std::thread::scope(|scope| {
            let (sent, done) = mpsc::channel();
            let table = &f;
            let measured = &meter;
            let reader = scope.spawn(move || {
                let result = table.with_stream(
                    table.key,
                    &table.token,
                    measured,
                    || Ok(RunAccess::Direct { generation: 1 }),
                    |_| panic!("admitted a failed walk"),
                );
                sent.send(result.is_err()).unwrap();
            });
            let first = a.recv_timeout(Duration::from_secs(5)).unwrap();
            let other = b.recv_timeout(Duration::from_secs(5)).unwrap();
            // Both slots of the clone family are occupied. An independent
            // demand read must still run without starting its second GET.
            fail_first_without_lookahead(&sibling);
            if cancel {
                f.token.cancel();
            } else {
                first.send(()).unwrap();
            }
            assert!(done.recv_timeout(Duration::from_secs(4)).unwrap());
            reader.join().unwrap();
            drop(other);
        });
        let whole = meter.snapshot().whole_get;
        assert_eq!(whole.in_flight, 0);
        assert_eq!(whole.attempts(), 2);
        assert_eq!(whole.unknown, if cancel { 2 } else { 1 });
        assert!(!f
            .origin
            .since(mark)
            .iter()
            .any(|r| r.path.ends_with(".parquet")));
        assert_eq!(f.cache.stats().entries, 0);
        overlap(&sibling);
    }
}

#[test]
fn later_bad_or_denied_child_cannot_publish_an_inventory() {
    for answer in [
        Answer::Status(403),
        Answer::PartialWhole(12),
        Answer::Additional("ETag", "\"other\""),
    ] {
        let mut f = Fixture::new(1 << 20);
        f.cache = window(f.cache, 1 << 20);
        let start = f.origin.mark();
        f.origin.script(DELETE_MANIFEST, answer);
        assert!(f.read().is_err());
        assert!(!f
            .origin
            .since(start)
            .iter()
            .any(|r| r.path.ends_with(".parquet")));
        assert_eq!(f.cache.stats().entries, 0);
        overlap(&f);
    }
}

#[test]
fn a_revoked_grant_after_overlapping_reads_prevents_fill() {
    let mut f = Fixture::new(1 << 20);
    f.cache = window(f.cache, 1 << 20);
    let denied = f.read_guarded(|| {
        if f.origin.since(0).iter().any(|r| r.path == DELETE_MANIFEST) {
            return Err(VisibleReadError::PermissionDenied("revoked".into()));
        }
        Ok(RunAccess::Direct { generation: 1 })
    });
    assert!(matches!(denied, Err(VisibleReadError::PermissionDenied(_))));
    assert_eq!(f.cache.stats().entries, 0);
    overlap(&f);
}

#[test]
fn later_scope_spec_duplicate_and_length_boundaries_stop_lookahead() {
    for change in 0..4 {
        let mut f = Fixture::new(1 << 20);
        f.cache = window(f.cache, 1 << 20);
        let mut list =
            crate::manifest::parse_manifest_list(&f.origin.object(LIST).unwrap()).unwrap();
        match change {
            0 => list[1].manifest_path = "s3://warehouse/ns/other/outside.avro".into(),
            1 => list[1].partition_spec_id = i32::MAX,
            2 => list[1].manifest_path = list[0].manifest_path.clone(),
            _ => list[1].manifest_length = 0,
        }
        let body = build_manifest_list_bytes(&list).unwrap();
        f.witness = hex_digest(sha256(&body));
        f.origin.replace(LIST, body);
        let mark = f.origin.mark();
        fail_first_without_lookahead(&f);
        let requests = f.origin.since(mark);
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.path != METADATA && r.path != LIST)
                .count(),
            1
        );
    }
}
