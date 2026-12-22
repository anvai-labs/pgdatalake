//! Recorded read isolation at the intersection of verified ranges, admission and grants.
use super::*;
use crate::storage::S3RequestMetrics;

fn verified_fixture(rest: bool, bytes: u64) -> Fixture {
    let mut f = Fixture::new(1 << 20);
    f.rest = rest;
    f.validators = Some(trusted_data(&f));
    f.ranges = Some(ReaderCache::new_with_coalescing(
        bytes,
        0,
        crate::ValidationProbe::OneByte,
    ));
    f.admission = Some(crate::published_reader::ReaderAdmission::new(
        2,
        2,
        BYTE_BUDGET,
    ));
    f
}

fn grant(allowed: bool) -> Result<RunAccess, VisibleReadError> {
    if allowed {
        Ok(RunAccess::Direct { generation: 1 })
    } else {
        Err(VisibleReadError::PermissionDenied("revoked".into()))
    }
}

fn consume_all(
    stream: &mut crate::published_reader::run::RunStream<'_>,
) -> Result<(), VisibleReadError> {
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
    }
    assert_eq!(rows, [11, 12, 20, 21, 22]);
    assert!(stream.completed_observation().is_some());
    Ok(())
}

// Two storage identities share the host budget and immutable publication.
// Keep separate live grants and meters even when both read the same offsets.
#[test]
fn verified_concurrent_storage_identities_keep_separate_ranges_and_meters() {
    for rest in [false, true] {
        let mut f = verified_fixture(rest, 1 << 20);
        // Compare each principal with a complete independent cold scan.
        // Even partial cross-identity reuse would omit a conditional range.
        let (rows, cold) = f.read().unwrap();
        assert_eq!(rows, [11, 12, 20, 21, 22]);
        let begin = f.origin.mark();
        let keys = ["east-reader", "west-reader"];
        let start = std::sync::Barrier::new(2);
        let meters = std::thread::scope(|scope| {
            let handles = keys.map(|key| {
                let start = &start;
                let f = &f;
                scope.spawn(move || {
                    start.wait();
                    let meter = S3RequestMeter::default();
                    f.with_stream(key, &f.token, &meter, || grant(true), consume_all)
                        .unwrap();
                    meter.snapshot()
                })
            });
            handles.map(|h| h.join().unwrap())
        });
        let calls = f.origin.since(begin);
        for (key, meter) in keys.into_iter().zip(meters) {
            let signed: Vec<_> = calls
                .iter()
                .filter(|r| r.path.starts_with("/warehouse/") && r.access_key == key)
                .collect();
            let mut expected = S3RequestMetrics::default();
            for request in &signed {
                assert_eq!(request.method, Method::Get);
                if request.byte_range.is_some() {
                    expected.range_get.http_2xx += 1;
                } else {
                    expected.whole_get.http_2xx += 1;
                }
            }
            assert_eq!(meter, expected);
            for path in [FIRST_PATH, SECOND_PATH] {
                let reads: Vec<_> = signed.iter().filter(|r| r.path == path).collect();
                let initial: Vec<_> = cold
                    .iter()
                    .filter(|r| r.path == path)
                    .map(|r| r.byte_range)
                    .collect();
                assert!(initial.len() > 1);
                assert_eq!(
                    reads.iter().map(|r| r.byte_range).collect::<Vec<_>>(),
                    initial
                );
                assert!(reads
                    .iter()
                    .all(|r| r.if_match.is_some() && r.status == 206));
            }
            f.key = key;
            let (rows, warm) = f.read().unwrap();
            assert_eq!(rows, [11, 12, 20, 21, 22]);
            for path in [FIRST_PATH, SECOND_PATH] {
                let reads: Vec<_> = warm.iter().filter(|r| r.path == path).collect();
                assert_eq!(reads.len(), 1);
                assert_eq!(reads[0].access_key, key);
                assert_eq!(reads[0].byte_range, Some((0, Some(0))));
                assert!(reads[0].if_match.is_some());
            }
        }
    }
}

// Two independently authorized opens use the same provider identity.
// A revoked stream releases its stream slot, but cannot invalidate or
// prematurely uncharge the Arrow array that its caller already retained.
#[test]
fn verified_revocation_after_partial_delivery_releases_only_the_stream_slot() {
    use std::cell::Cell;
    for rest in [false, true] {
        let f = verified_fixture(rest, 1 << 20);
        let pool = f.admission.as_ref().unwrap();
        let mark = f.origin.mark();
        let revoked = S3RequestMeter::default();
        let sibling = S3RequestMeter::default();
        let retry = S3RequestMeter::default();
        let allowed = Cell::new(true);
        f.with_stream(
            f.key,
            &f.token,
            &revoked,
            || grant(allowed.get()),
            |first| {
                let held = first
                    .next_batch()?
                    .unwrap()
                    .record_batch()
                    .column(0)
                    .clone();
                assert_eq!(pool.retained_batches(), 1);
                let held_bytes = pool.retained_bytes();
                assert!(held_bytes > 0);
                f.with_stream(f.key, &f.token, &sibling, || grant(true), |other| {
                assert_eq!(pool.active_streams(), 2);
                let before = f.origin.mark();
                assert!(matches!(
                    f.with_stream(f.key, &f.token, &retry, || grant(true), consume_all),
                    Err(VisibleReadError::Unavailable(detail)) if detail.contains("stream limit")
                ));
                assert_eq!(
                    retry.snapshot(),
                    S3RequestMetrics::default()
                );
                let first_meter = revoked.snapshot();
                let other_meter = sibling.snapshot();
                allowed.set(false);
                for _ in 0..2 {
                    assert!(matches!(
                        first.next_batch(),
                        Err(VisibleReadError::PermissionDenied(_))
                    ));
                    assert!(first.completed_observation().is_none());
                }
                assert_eq!(f.origin.mark(), before);
                assert_eq!(pool.active_streams(), 1);
                assert_eq!(pool.retained_bytes(), held_bytes);
                f.with_stream(f.key, &f.token, &retry, || grant(true), consume_all)?;
                assert_eq!(sibling.snapshot(), other_meter);
                let last = retry.snapshot();
                consume_all(other)?;
                assert_eq!(retry.snapshot(), last);
                assert_eq!(revoked.snapshot(), first_meter);
                assert_eq!(pool.active_streams(), 0);
                assert_eq!(pool.retained_batches(), 1);
                assert_eq!(pool.retained_bytes(), held_bytes);
                assert_eq!(
                    held.as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>(),
                    [Some(11), Some(12)]
                );
                drop(held);
                assert_eq!(pool.retained_bytes(), 0);
                assert_eq!(pool.retained_batches(), 0);
                Ok(())
            })
            },
        )
        .unwrap();
        let physical = f
            .origin
            .since(mark)
            .into_iter()
            .filter(|r| r.path.starts_with("/warehouse/"))
            .count();
        let metered: u64 = [revoked, sibling, retry]
            .iter()
            .map(|m| {
                let s = m.snapshot();
                assert!(s.range_get.http_2xx > 0);
                s.range_get.http_2xx + s.whole_get.http_2xx
            })
            .sum();
        assert_eq!(physical as u64, metered);
    }
}

// Starve the range cache (even one indexed block needs more than 1 KiB).
// The caller must still get conditional reads and a private cancellation
// token. A retry must not resume from the abandoned stream's second file.
#[test]
fn verified_tiny_owner_cancelled_after_first_file_keeps_peer_and_retry_live() {
    for rest in [false, true] {
        let f = verified_fixture(rest, 1024);
        let pool = f.admission.as_ref().unwrap();
        let token = ReadCancellation::default();
        let cancelled = S3RequestMeter::default();
        let peer = S3RequestMeter::default();
        f.with_stream(
            f.key,
            &token,
            &cancelled,
            || grant(true),
            |first| {
                let batch = first.next_batch()?.unwrap();
                assert_eq!(
                    long_column(batch.record_batch(), 0)
                        .iter()
                        .collect::<Vec<_>>(),
                    [Some(11), Some(12)]
                );
                drop(batch);
                f.with_stream(
                    f.key,
                    &f.token,
                    &peer,
                    || grant(true),
                    |second| {
                        let before = f.origin.mark();
                        let stopped = cancelled.snapshot();
                        token.cancel();
                        for _ in 0..2 {
                            assert!(matches!(
                                first.next_batch(),
                                Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
                            ));
                            assert!(first.completed_observation().is_none());
                        }
                        assert_eq!(f.origin.mark(), before);
                        assert_eq!(pool.active_streams(), 1);
                        consume_all(second)?;
                        assert_eq!(cancelled.snapshot(), stopped);
                        assert_eq!(pool.active_streams(), 0);
                        Ok(())
                    },
                )
            },
        )
        .unwrap();
        let (rows, retry) = f.read().unwrap();
        assert_eq!(rows, [11, 12, 20, 21, 22]);
        for path in [FIRST_PATH, SECOND_PATH] {
            let calls: Vec<_> = retry.iter().filter(|r| r.path == path).collect();
            assert!(calls.len() > 1);
            assert!(calls
                .iter()
                .all(|r| r.if_match.is_some() && r.status == 206));
        }
        assert_eq!(pool.retained_bytes(), 0);
    }
}

#[test]
fn funded_stream_refusal_and_cancellation_never_publish() {
    use crate::published_reader::ReaderAdmission;
    use std::sync::Arc;

    for cancel in [false, true] {
        let mut f = verified_fixture(false, 1 << 20);
        let lease = Arc::new(());
        let token = f.token.clone();
        let weak = Arc::downgrade(&lease);
        let owner = ReaderAdmission::funded(1, 1, BYTE_BUDGET, move |_| {
            if cancel {
                token.cancel();
                weak.upgrade()
            } else {
                None
            }
        });
        f.admission = Some(owner.clone());
        f.with_stream(
            f.key,
            &f.token,
            &S3RequestMeter::default(),
            || grant(true),
            |stream| {
                for _ in 0..2 {
                    let error = stream.next_batch().unwrap_err();
                    if cancel {
                        assert!(matches!(
                            error,
                            VisibleReadError::Storage(StorageError::ReadInterrupted)
                        ));
                    } else {
                        assert!(matches!(error, VisibleReadError::Unavailable(_)));
                        assert_eq!(owner.peak_retained_bytes(), 0);
                    }
                    assert!(stream.completed_observation().is_none());
                    assert_eq!(
                        (
                            owner.active_streams(),
                            owner.retained_batches(),
                            owner.retained_bytes()
                        ),
                        (0, 0, 0)
                    );
                    assert_eq!(Arc::strong_count(&lease), 1);
                }
                Ok(())
            },
        )
        .unwrap();
    }
}

#[test]
fn funded_recorded_stream_release_follows_last_buffer() {
    use crate::published_reader::ReaderAdmission;
    use std::sync::Arc;

    let mut f = verified_fixture(true, 1 << 20);
    let grant_state = Arc::new(());
    let weak = Arc::downgrade(&grant_state);
    let owner = ReaderAdmission::funded(1, 1, BYTE_BUDGET, move |_| weak.upgrade());
    f.admission = Some(owner.clone());
    let mut retained = None;
    f.with_stream(
        f.key,
        &f.token,
        &S3RequestMeter::default(),
        || grant(true),
        |stream| {
            let batch = stream.next_batch()?.unwrap();
            retained = Some(batch.record_batch().column(0).slice(0, 1));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(owner.active_streams(), 0);
    assert_eq!(owner.retained_batches(), 1);
    assert_eq!(Arc::strong_count(&grant_state), 2);
    drop(retained);
    assert_eq!(Arc::strong_count(&grant_state), 1);
    assert_eq!(owner.retained_bytes(), 0);
    f.read().unwrap();
}

#[test]
fn attempt_events_reconcile_with_signed_origin_after_reuse_retry_and_refusal() {
    use crate::published_reader::{S3Operation, S3ResponseBytes};
    for rest in [false, true] {
        let f = verified_fixture(rest, 1 << 20);
        let (tx, rx) = std::sync::mpsc::sync_channel(256);
        let meter = S3RequestMeter::forwarding(tx);
        let read = |allowed| f.with_stream(f.key, &f.token, &meter, || grant(allowed), consume_all);
        let mut summary = S3RequestMetrics::default();
        let mut data_gets = Vec::new();
        for warm in [false, true] {
            if warm {
                f.origin.script(DATA_MANIFEST, Answer::Status(503));
            }
            let start = f.origin.mark();
            read(true).unwrap();
            let calls: Vec<_> = f
                .origin
                .since(start)
                .into_iter()
                .filter(|r| r.path.starts_with("/warehouse/"))
                .collect();
            let mut expected = Vec::new();
            for call in &calls {
                let kind = if call.method == Method::Head {
                    S3Operation::Head
                } else if call.byte_range.is_some() {
                    S3Operation::RangeGet
                } else {
                    S3Operation::WholeGet
                };
                expected.push((kind, Some(call.status)));
            }
            let mut actual = Vec::new();
            for event in rx.try_iter() {
                actual.push((event.operation, event.status));
                summary.record_attempt(event);
                if event.status == Some(206) {
                    assert!(matches!(event.response_bytes,S3ResponseBytes::Declared(n) if n>0));
                }
            }
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected);
            assert_eq!(summary, meter.snapshot());
            data_gets.push(
                calls
                    .iter()
                    .filter(|c| [FIRST_PATH, SECOND_PATH].contains(&c.path.as_str()))
                    .count(),
            );
        }
        assert!(data_gets[1] < data_gets[0]);
        assert_eq!(summary.range_get.http_5xx, 1);
        let before = f.origin.mark();
        assert!(matches!(
            read(false),
            Err(VisibleReadError::PermissionDenied(_))
        ));
        assert_eq!(before, f.origin.mark());
        assert_eq!(summary, meter.snapshot());
        assert!(rx.try_recv().is_err());
        assert!(!meter.attempts_lost());
    }
}
