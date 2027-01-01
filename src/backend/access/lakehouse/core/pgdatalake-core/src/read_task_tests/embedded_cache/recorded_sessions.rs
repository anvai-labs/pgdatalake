//! Recorded read isolation at the intersection of verified ranges, admission and grants.
use super::*;
use crate::read_task_tests::embedded_cache::portable::portable_table;
use crate::storage::S3RequestMetrics;

fn verified_fixture(rest: bool, bytes: u64) -> Fixture {
    verify(Fixture::new(1 << 20), rest, bytes)
}

fn verify(mut f: Fixture, rest: bool, bytes: u64) -> Fixture {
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

// Change only the live grant, keeping the record and enrollment fixed.
// The two observed manifest requests anchor the check on both routes,
// which need different numbers of callbacks to resolve the table.
#[test]
fn a_grant_lost_after_the_manifest_walk_stops_before_delete_io() {
    for rest in [false, true] {
        let f = verified_fixture(rest, 1 << 20);
        let pool = f.admission.as_ref().unwrap();
        for warm in [false, true] {
            for changed in [false, true] {
                let before = f.origin.mark();
                let cache = f.cache.stats();
                let mut checked = false;
                let authorize = || {
                    let calls = f.origin.since(before);
                    let seen = |path: &str| calls.iter().any(|r| r.path == path);
                    if !seen(DATA_MANIFEST) || !seen(DELETE_MANIFEST) {
                        return grant(true);
                    }
                    checked = true;
                    if changed {
                        Ok(RunAccess::Direct {
                            generation: f.generation + 1,
                        })
                    } else {
                        grant(false)
                    }
                };
                let error = f
                    .with_stream(
                        f.key,
                        &f.token,
                        &S3RequestMeter::default(),
                        authorize,
                        |_| panic!("opened a stream after losing the grant"),
                    )
                    .unwrap_err();
                assert!(checked);
                if changed {
                    assert!(matches!(error, VisibleReadError::BindingChanged(_)));
                } else {
                    assert!(matches!(error, VisibleReadError::PermissionDenied(_)));
                }
                let calls = f.origin.since(before);
                assert_eq!(calls.iter().any(|r| r.path == CATALOG), rest);
                for r in &calls {
                    assert!(
                        !r.path.ends_with(".parquet"),
                        "unexpected {} {}",
                        r.method,
                        r.path
                    );
                }
                for path in [DATA_MANIFEST, DELETE_MANIFEST] {
                    let mut reads = calls.iter().filter(|r| r.path == path);
                    let read = reads.next().unwrap();
                    assert!(reads.next().is_none());
                    assert_eq!(read.method, Method::Get);
                    assert_eq!(read.if_match.is_some(), warm);
                    assert_eq!(read.byte_range, warm.then_some((0, Some(0))));
                    assert_eq!(read.status, if warm { 206 } else { 200 });
                }
                assert_eq!(pool.active_streams(), 0);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
                let after = f.cache.stats();
                assert_eq!((after.fills, after.hits), (cache.fills, cache.hits));
            }
            // A fresh grant reads the delete and both files. The first
            // successful open also supplies the warm inventory.
            f.check(warm);
        }
    }
}

// An eager delete fetch runs under the stream permit, before the first pull.
#[test]
fn cancellation_during_an_eager_delete_returns_the_stream_slot() {
    let delete = format!("/warehouse/ns/events/{DELETE}");
    for rest in [false, true] {
        let mut f = verified_fixture(rest, 1 << 20);
        let pool = f.admission.as_ref().unwrap();
        for warm in [false, true] {
            let before = f.origin.mark();
            let cache = f.cache.stats();
            let meter = S3RequestMeter::default();
            let (hold_reports, held) = mpsc::channel();
            f.origin.script(&delete, Answer::Hold(hold_reports));
            let (done, result) = mpsc::channel();
            let release = std::thread::scope(|scope| {
                scope.spawn(|| {
                    let open = f.with_stream(
                        f.key,
                        &f.token,
                        &meter,
                        || grant(true),
                        |_| panic!("opened a stream before the delete returned"),
                    );
                    done.send(open).unwrap();
                });
                let reply = held.recv_timeout(Duration::from_secs(5));
                let active = pool.active_streams();
                let in_flight = meter.snapshot().whole_get.in_flight;
                f.token.cancel();
                let release = reply.unwrap();
                let error = result
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap_err();
                assert!(
                    matches!(
                        error,
                        VisibleReadError::Storage(StorageError::ReadInterrupted)
                    ),
                    "{error:?}"
                );
                assert_eq!((active, in_flight), (1, 1));
                release
            });
            let calls = f.origin.since(before);
            assert_eq!(calls.iter().any(|r| r.path == CATALOG), rest);
            for path in [DATA_MANIFEST, DELETE_MANIFEST] {
                let read = calls.iter().find(|r| r.path == path).unwrap();
                assert_eq!(read.byte_range, warm.then_some((0, Some(0))));
            }
            for r in &calls {
                assert!(
                    r.path != FIRST_PATH && r.path != SECOND_PATH,
                    "unexpected {} {}",
                    r.method,
                    r.path
                );
            }
            let held = calls.last().unwrap();
            assert_eq!(held.path, delete);
            assert_eq!(held.method, Method::Get);
            assert_eq!(held.byte_range, None);
            assert_eq!(pool.active_streams(), 0);
            assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
            let whole = meter.snapshot().whole_get;
            assert_eq!((whole.in_flight, whole.unknown), (0, 1));
            let after = f.cache.stats();
            assert_eq!((after.fills, after.hits), (cache.fills, cache.hits));

            release.send(()).unwrap();
            f.token = ReadCancellation::default();
            f.check(warm);
        }
    }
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

// Grant changes during a pull take effect before delivery. The second
// batch is already funded when the worker rechecks the grant.
#[test]
fn a_grant_lost_during_a_range_discards_only_the_pending_batch() {
    use crate::published_reader::RangeAdmission;
    use crate::read_task_tests::embedded_cache::finite_tiles::assert_ranges_returned;
    use std::sync::atomic::{AtomicBool, Ordering};

    for rest in [false, true] {
        for changed in [false, true] {
            let mut f = verified_fixture(rest, 1 << 20);
            f.max_outstanding_batches = 2;
            let ranges = RangeAdmission::new(2, 1 << 20).unwrap();
            let pool = f.admission.take().unwrap().with_range_admission(&ranges);
            f.admission = Some(pool.clone());
            let meter = S3RequestMeter::default();
            let lost = AtomicBool::new(false);
            let denied_at = std::cell::Cell::new(None);
            let authorize = || {
                assert_eq!(denied_at.get(), None, "rechecked a refused stream");
                if !lost.load(Ordering::Acquire) {
                    return grant(true);
                }
                assert_eq!(pool.retained_batches(), 2);
                denied_at.set(Some(f.origin.mark()));
                if changed {
                    Ok(RunAccess::Direct {
                        generation: f.generation + 1,
                    })
                } else {
                    grant(false)
                }
            };

            let start = f.origin.mark();
            f.with_stream(f.key, &f.token, &meter, authorize, |stream| {
                let first = stream.next_batch()?.unwrap();
                let slice = first.record_batch().column(0).slice(1, 1);
                let bytes = pool.retained_bytes();
                assert!(bytes > 0);
                drop(first);

                let mut refuse = || {
                    let refusal = stream.next_batch().unwrap_err();
                    assert!(matches!(
                        (changed, refusal),
                        (true, VisibleReadError::BindingChanged(_))
                            | (false, VisibleReadError::PermissionDenied(_))
                    ));
                    assert!(stream.completed_observation().is_none());
                };
                let (hold_reports, held) = mpsc::channel();
                f.origin.script(SECOND_PATH, Answer::Hold(hold_reports));
                std::thread::scope(|scope| {
                    let (lost, pool, ranges, meter) = (&lost, &pool, &ranges, &meter);
                    scope.spawn(move || {
                        let release = held.recv_timeout(Duration::from_secs(5)).unwrap();
                        assert_eq!(pool.active_streams(), 1);
                        assert_eq!((pool.retained_batches(), pool.retained_bytes()), (1, bytes));
                        assert!(ranges.stats().active_bytes > 0);
                        assert!(meter.snapshot().range_get.in_flight > 0);
                        lost.store(true, Ordering::Release);
                        release.send(()).unwrap();
                    });
                    refuse();
                });
                assert_eq!(pool.active_streams(), 0);
                assert_ranges_returned(&ranges, 2);
                let stopped = meter.snapshot();
                assert_eq!(stopped.range_get.in_flight, 0);
                // Restoring access must not revive this attempt.
                lost.store(false, Ordering::Release);
                refuse();
                assert_eq!(denied_at.get(), Some(f.origin.mark()));
                assert_eq!(meter.snapshot(), stopped);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (1, bytes));
                let keys = slice.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(keys.iter().collect::<Vec<_>>(), [Some(12)]);
                drop(slice);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
                Ok(())
            })
            .unwrap();
            let calls = f.origin.since(start);
            assert_eq!(calls.iter().any(|r| r.path == CATALOG), rest);
            let held = calls.iter().find(|r| r.path == SECOND_PATH).unwrap();
            assert_eq!(held.method, Method::Get);
            assert_eq!(held.status, 206);
            assert!(held.if_match.is_some());
            assert!(matches!(held.byte_range, Some((a, Some(b))) if a < b));
            f.check(true);
            assert_ranges_returned(&ranges, 2);
        }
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
fn empty_inventory_finishes_without_a_batch_slot_but_count_only_rows_cannot() {
    use crate::published_reader::{
        FileOpenStats, ReaderAdmission, RetainedBatchError, RowGroupStats,
    };

    let owner = ReaderAdmission::new(1, 0, 0);
    let mut empty = Fixture::new(1 << 20);
    let list = build_manifest_list_bytes(&[]).unwrap();
    empty.witness = hex_digest(sha256(&list));
    empty.origin.replace(LIST, list);
    let mut rows = Fixture::new(1 << 20);
    for f in [&mut empty, &mut rows] {
        f.fields.clear();
        f.admission = Some(owner.clone());
    }

    // Retry the empty assignment on the same owner after the refused delivery.
    for (f, no_files) in [(&empty, true), (&rows, false), (&empty, true)] {
        let start = f.origin.mark();
        let terminal = std::cell::Cell::new(false);
        f.with_stream(
            f.key,
            &f.token,
            &S3RequestMeter::default(),
            || {
                assert!(!terminal.get(), "terminal pull rechecked the grant");
                grant(true)
            },
            |stream| {
                assert_eq!(owner.active_streams(), 1);
                assert_eq!(stream.completed_observation(), None);
                let mut pull = || {
                    let result = stream.next_batch();
                    if no_files {
                        assert!(result.unwrap().is_none());
                        let observed = stream.completed_observation().unwrap();
                        assert_eq!(observed.scan.groups, RowGroupStats::default());
                        assert_eq!(observed.scan.file_open_queue, FileOpenStats::default());
                    } else {
                        assert!(matches!(
                            result,
                            Err(VisibleReadError::Resource(
                                RetainedBatchError::LimitExceeded {
                                    max_batches: 0,
                                    requested_bytes: 0,
                                    ..
                                }
                            ))
                        ));
                        assert_eq!(stream.completed_observation(), None);
                    }
                    assert_eq!(owner.active_streams(), 0);
                    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
                    stream.completed_observation()
                };
                let observed = pull();
                terminal.set(true);
                let before = f.origin.mark();
                assert_eq!(pull(), observed);
                assert_eq!(f.origin.mark(), before);
                Ok(())
            },
        )
        .unwrap();
        if no_files {
            let calls = f.origin.since(start);
            assert_eq!(
                calls.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
                [METADATA, LIST]
            );
        }
    }
}

#[test]
fn count_only_stream_and_batch_release_independently() {
    use crate::published_reader::ReaderAdmission;

    let mut f = verified_fixture(false, 1 << 20);
    f.fields.clear();
    let owner = ReaderAdmission::new(1, 1, 0);
    f.admission = Some(owner.clone());
    let usage = || {
        (
            owner.active_streams(),
            owner.retained_batches(),
            owner.retained_bytes(),
        )
    };
    for stream_first in [true, false] {
        let mut held = None;
        f.with_stream(
            f.key,
            &f.token,
            &S3RequestMeter::default(),
            || grant(true),
            |stream| {
                let batch = stream.next_batch()?.unwrap();
                assert_eq!(batch.record_batch().num_columns(), 0);
                assert_eq!(batch.record_batch().num_rows(), 2);
                // With no buffers, only the retained wrapper carries the slot.
                held = Some(batch.clone());
                drop(batch);
                assert_eq!(usage(), (1, 1, 0));
                if !stream_first {
                    drop(held.take());
                    assert_eq!(usage(), (1, 0, 0));
                }
                assert!(stream.completed_observation().is_none());
                Ok(())
            },
        )
        .unwrap();
        if stream_first {
            assert_eq!(usage(), (0, 1, 0));
            let batch = held.unwrap();
            assert_eq!(batch.record_batch().num_rows(), 2);
        }
        assert_eq!(usage(), (0, 0, 0));
    }

    f.with_stream(
        f.key,
        &f.token,
        &S3RequestMeter::default(),
        || grant(true),
        |stream| {
            for rows in [2, 3] {
                let batch = stream.next_batch()?.unwrap();
                assert_eq!(batch.record_batch().num_columns(), 0);
                assert_eq!(batch.record_batch().num_rows(), rows);
                assert!(stream.completed_observation().is_none());
            }
            assert!(stream.next_batch()?.is_none());
            assert!(stream.completed_observation().is_some());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(usage(), (0, 0, 0));
}

#[test]
fn recorded_projection_keeps_nullable_scores_until_the_last_alias_drops() {
    use crate::published_reader::ReaderAdmission;

    // The native producer must match both F1 batches before any C Stream handoff.
    #[derive(serde::Deserialize)]
    struct Projection {
        batches: [Vec<[Option<i64>; 3]>; 2],
    }
    let json = include_str!("../../../tests/fixtures/reader-f1-v1.json");
    let oracle: Projection = serde_json::from_str(json).unwrap();

    // The two files use different physical names and column orders.
    // Field 11 is needed for equality deletes but must stay hidden.
    let mut f = Fixture::from_objects(1 << 20, fixture_objects(Some(7)));
    f.fields = vec![7, 17, 7];
    f.max_outstanding_batches = 2;
    let owner = ReaderAdmission::new(1, 2, BYTE_BUDGET);
    f.admission = Some(owner.clone());
    let expected = ArrowSchema::new(
        [("score", "7"), ("prefix", "17"), ("score", "7")]
            .map(|(name, id)| {
                Field::new(name, DataType::Int64, true).with_metadata(
                    std::collections::HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_owned(),
                        id.to_owned(),
                    )]),
                )
            })
            .to_vec(),
    );
    for rest in [false, true] {
        f.rest = rest;
        let mut rows = Vec::new();
        let mut held = None;
        f.with_stream(
            f.key,
            &f.token,
            &S3RequestMeter::default(),
            || grant(true),
            |stream| {
                for expected_rows in &oracle.batches {
                    let batch = stream.next_batch()?.expect("missing projected batch");
                    let view = batch.record_batch();
                    assert_eq!(view.schema().as_ref(), &expected);
                    assert!(Arc::ptr_eq(view.column(0), view.column(2)));
                    assert_eq!(view.num_rows(), expected_rows.len());
                    for column in 0..view.num_columns() {
                        let actual = long_column(view, column).iter().collect::<Vec<_>>();
                        let wanted: Vec<_> = expected_rows.iter().map(|row| row[column]).collect();
                        assert_eq!(actual, wanted, "projected column {column}");
                    }
                    rows.extend(long_column(view, 0).iter().zip(long_column(view, 1)));
                    held = Some((view.column(0).clone(), view.column(2).clone()));
                }
                assert!(stream.next_batch()?.is_none(), "extra projected batch");
                assert!(stream.completed_observation().is_some());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            rows,
            [
                (Some(20), Some(11)),
                (Some(20), Some(12)),
                (Some(99), Some(20)),
                (Some(20), Some(21)),
                (None, Some(22)),
            ]
        );
        assert_eq!(owner.active_streams(), 0);
        assert_eq!(owner.retained_batches(), 1);
        let charge = owner.retained_bytes();
        assert!(charge > 0);
        let (first, last) = held.unwrap();
        drop(first);
        assert_eq!(owner.retained_bytes(), charge);
        let scores = last.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            scores.iter().collect::<Vec<_>>(),
            [Some(99), Some(20), None]
        );
        drop(last);
        assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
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

#[test]
fn host_runtime_drives_recorded_objects_and_keeps_grants_on_the_worker() {
    use crate::published_reader::ReaderIoRuntime;
    for rest in [false, true] {
        let mut f = verified_fixture(rest, 1 << 20);
        let host =
            ReaderIoRuntime::build(&mut tokio::runtime::Builder::new_current_thread()).unwrap();
        f.runtime = Some(host.clone());
        let worker = std::thread::current().id();
        let (tx, rx) = std::sync::mpsc::channel();
        let marker = host
            .runtime()
            .spawn(async move { tx.send(std::thread::current().id()).unwrap() });
        let (cold_rows, cold) = f
            .read_guarded(|| {
                assert_eq!(worker, std::thread::current().id());
                assert!(tokio::runtime::Handle::try_current().is_err());
                grant(true)
            })
            .unwrap();
        assert_eq!(rx.try_recv().unwrap(), worker);
        assert!(marker.is_finished());
        assert_eq!(cold_rows, [11, 12, 20, 21, 22]);
        let before = f.origin.mark();
        assert!(matches!(
            f.read_guarded(|| grant(false)),
            Err(VisibleReadError::PermissionDenied(_))
        ));
        assert_eq!(before, f.origin.mark());
        f.runtime = None;
        let (warm_rows, warm) = f.read().unwrap();
        assert_eq!(cold_rows, warm_rows);
        assert!(warm.len() < cold.len());
    }
}

#[test]
fn host_runtime_cancel_during_fill_releases_capacity_before_origin_replies() {
    cancel_during_fill(None);
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainFirst {
    version: u8,
    max_outstanding_batches: usize,
    first_keys: [i64; 2],
    slice_index: usize,
}

fn retain_first() -> RetainFirst {
    let json = include_str!("../../../tests/fixtures/reader-f5-f6-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let retain: RetainFirst = serde_json::from_str(json).unwrap();
    assert_eq!(retain.version, 1);
    assert_eq!(retain.max_outstanding_batches, 2);
    assert_eq!(retain.slice_index, 1);
    retain
}

#[test]
fn host_runtime_cancel_during_fill_keeps_the_delivered_slice_charged() {
    cancel_during_fill(Some(&retain_first()));
}

fn read_until_interrupted(f: &Fixture, retain: Option<&RetainFirst>) -> Option<(ArrayRef, usize)> {
    let pool = f.admission.as_ref().unwrap();
    let meter = S3RequestMeter::default();
    let mut retained = None;
    f.with_stream(
        f.key,
        &f.token,
        &meter,
        || grant(true),
        |stream| {
            if let Some(v) = retain {
                let batch = stream.next_batch()?.unwrap();
                let keys = long_column(batch.record_batch(), 0);
                assert_eq!(keys.iter().collect::<Vec<_>>(), v.first_keys.map(Some));
                let slice = batch.record_batch().column(0).slice(v.slice_index, 1);
                retained = Some((slice, pool.retained_bytes()));
            }
            for _ in 0..2 {
                let error = stream.next_batch().unwrap_err();
                assert!(
                    matches!(
                        error,
                        VisibleReadError::Storage(StorageError::ReadInterrupted)
                    ),
                    "{error:?}"
                );
                assert!(stream.completed_observation().is_none());
                assert_eq!(pool.active_streams(), 0);
            }
            Ok(())
        },
    )
    .unwrap();
    let attempts = meter.snapshot().range_get;
    assert_eq!((attempts.unknown, attempts.in_flight), (1, 0));
    retained
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct F6Publication {
    version: u8,
    bindings: [String; 2],
    table_uuid: String,
    snapshot_id: String,
    field_ids: [i64; 2],
    retry_keys: [i64; 5],
}

fn f6_publication() -> (F6Publication, Fixture) {
    let json = include_str!("../../../tests/fixtures/reader-f6-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let case: F6Publication = serde_json::from_str(json).unwrap();
    assert_eq!(case.version, 1);
    assert_eq!(case.bindings, ["direct", "rest"]);
    assert_eq!(case.table_uuid, UUID);
    assert_eq!(case.snapshot_id, PIN.to_string());

    // Reuse the exact manifest witness and data generations on both routes.
    let mut f = Fixture::from_objects(1 << 20, portable_table().0);
    f.data = [
        "/warehouse/ns/events/first.parquet",
        "/warehouse/ns/events/later.parquet",
    ];
    let f = verify(f, false, 1 << 20);
    assert_eq!(case.field_ids, f.fields.as_slice());
    (case, f)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    version: u8,
    cancel_at_retained_batches: usize,
    terminal_pulls: usize,
}

fn delivery() -> (Delivery, RetainFirst) {
    let json = include_str!("../../../tests/fixtures/reader-f5-f6-delivery-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let v: Delivery = serde_json::from_str(json).unwrap();
    let retain = retain_first();
    assert_eq!(v.version, 1);
    assert_eq!(v.cancel_at_retained_batches, retain.max_outstanding_batches);
    assert_eq!(v.terminal_pulls, 2);
    (v, retain)
}

// Observe each host lease independently of the Reader's counters.
fn funded_delivery(
    slots: usize,
    ranges: &crate::published_reader::RangeAdmission,
) -> (
    crate::published_reader::ReaderAdmission,
    mpsc::Receiver<std::sync::Weak<usize>>,
) {
    use crate::published_reader::ReaderAdmission;
    use std::sync::Arc;

    let (issued, leases) = mpsc::channel();
    let pool = ReaderAdmission::funded(1, slots, BYTE_BUDGET, move |bytes| {
        let lease = Arc::new(bytes.get());
        issued.send(Arc::downgrade(&lease)).unwrap();
        Some(lease)
    });
    (pool.with_range_admission(ranges), leases)
}

#[test]
fn cancellation_in_the_delivery_grant_discards_only_the_pending_output() {
    use crate::published_reader::{RangeAdmission, ReaderIoRuntime};
    use crate::read_task_tests::embedded_cache::finite_tiles::assert_ranges_returned;
    use std::cell::Cell;

    let (v, retain) = delivery();
    let (case, mut f) = f6_publication();
    assert_eq!(retain.first_keys, case.retry_keys[..2]);
    f.max_outstanding_batches = retain.max_outstanding_batches;
    let host = ReaderIoRuntime::build(&mut tokio::runtime::Builder::new_current_thread()).unwrap();
    f.runtime = Some(host.clone());

    for binding in case.bindings {
        f.rest = binding == "rest";
        let ranges = RangeAdmission::new(2, BYTE_BUDGET).unwrap();
        let (pool, leases) = funded_delivery(f.max_outstanding_batches, &ranges);
        f.admission = Some(pool.clone());
        let start = f.origin.mark();
        let meter = S3RequestMeter::default();
        let snapshot = || (f.origin.mark(), meter.snapshot(), ranges.stats());
        let cancelled = Cell::new(None);
        let pending = Cell::new(None);
        let authorize = || {
            assert!(cancelled.get().is_none(), "rechecked a cancelled stream");
            if pool.retained_batches() == v.cancel_at_retained_batches {
                assert_eq!(pool.active_streams(), 1);
                let lease = leases.try_recv().unwrap();
                assert_eq!(lease.strong_count(), 1);
                pending.set(Some(lease));
                cancelled.set(Some(snapshot()));
                // The final grant succeeds. Cancellation must still prevent publication.
                f.token.cancel();
            }
            grant(true)
        };
        f.with_stream(f.key, &f.token, &meter, authorize, |stream| {
            let batch = stream.next_batch()?.unwrap();
            let keys = long_column(batch.record_batch(), 0);
            assert_eq!(keys.iter().collect::<Vec<_>>(), retain.first_keys.map(Some));
            let slice = batch.record_batch().column(0).slice(retain.slice_index, 1);
            drop(batch);
            let first = leases.try_recv().unwrap();
            let bytes = *first.upgrade().unwrap();
            assert_eq!((pool.retained_batches(), pool.retained_bytes()), (1, bytes));

            let mut interrupted = || {
                assert!(
                    matches!(
                        stream.next_batch(),
                        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
                    ),
                    "second batch escaped cancellation at delivery"
                );
                assert!(stream.completed_observation().is_none());
                assert_eq!(cancelled.get(), Some(snapshot()));
                assert_eq!(pool.active_streams(), 0);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (1, bytes));
                assert_eq!(first.strong_count(), 1);
            };
            interrupted();
            assert_eq!(pending.take().unwrap().strong_count(), 0);
            // Nested entry would give a different error on a live stream.
            for _ in 0..v.terminal_pulls {
                host.runtime().block_on(async { interrupted() });
            }
            assert_ranges_returned(&ranges, 2);
            let keys = slice.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(
                keys.iter().collect::<Vec<_>>(),
                [Some(case.retry_keys[retain.slice_index])]
            );
            drop(slice);
            assert_eq!(first.strong_count(), 0);
            assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            f.origin.since(start).iter().any(|r| r.path == CATALOG),
            f.rest
        );
        assert!(leases.try_recv().is_err());
        f.token = ReadCancellation::default();
        assert_eq!(f.read().unwrap().0, case.retry_keys);
        assert_eq!(
            leases
                .try_iter()
                .map(|lease| lease.strong_count())
                .collect::<Vec<_>>(),
            [0, 0]
        );
        assert_eq!(pool.active_streams(), 0);
        assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
        assert_ranges_returned(&ranges, 2);
    }
}

fn check_validation_reopens(f: &Fixture, expected: &[i64], revoked: bool) {
    let validators = &f.validators.as_ref().unwrap().files;
    for _ in 0..2 {
        let (retry, requests) = f.read().unwrap();
        assert_eq!(retry, expected);
        for path in [FIRST_PATH, SECOND_PATH] {
            let reads: Vec<_> = requests.iter().filter(|r| r.path == path).collect();
            assert_eq!(reads.len(), usize::from(revoked));
            for read in reads {
                assert_eq!(read.method, Method::Get);
                assert_eq!(read.status, 206);
                assert_eq!(read.byte_range, Some((0, Some(0))));
                assert_eq!(
                    read.if_match.as_ref(),
                    Some(&validators[&format!("s3:/{path}")])
                );
            }
        }
    }
}

// A delivery callback can both cancel this read and refuse its grant.
// Only the refusal should retire the permission to skip validation probes.
#[test]
fn a_refused_delivery_grant_still_revokes_validation_on_cancellation() {
    use std::cell::Cell;
    use std::time::Instant;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Outcome {
        Cancelled,
        Denied,
        Rotated,
    }
    use Outcome::{Cancelled, Denied, Rotated};

    for rest in [false, true] {
        for outcome in [Cancelled, Denied, Rotated] {
            let mut f = verified_fixture(rest, 1 << 20);
            let cache = f.ranges.take().unwrap();
            let validation = crate::ValidationGrant::new(Instant::now() + Duration::from_secs(300));
            f.ranges = Some(cache.with_validation_grant(&validation));
            f.max_outstanding_batches = 2;
            let pool = f.admission.as_ref().unwrap();
            let (rows, cold) = f.read().unwrap();
            assert_eq!(rows, [11, 12, 20, 21, 22]);
            for path in [FIRST_PATH, SECOND_PATH] {
                assert!(cold.iter().any(|r| r.path == path && r.status == 206));
            }

            let start = f.origin.mark();
            let meter = S3RequestMeter::default();
            let snapshot = || (f.origin.mark(), meter.snapshot());
            let stopped = Cell::new(None);
            let authorize = || {
                assert!(stopped.get().is_none(), "rechecked a terminal grant");
                if pool.retained_batches() != 2 {
                    return grant(true);
                }
                stopped.set(Some(snapshot()));
                f.token.cancel();
                match outcome {
                    Cancelled => grant(true),
                    Denied => grant(false),
                    Rotated => Ok(RunAccess::Direct {
                        generation: f.generation + 1,
                    }),
                }
            };
            f.with_stream(f.key, &f.token, &meter, authorize, |stream| {
                let batch = stream.next_batch()?.unwrap();
                let first = long_column(batch.record_batch(), 0);
                assert_eq!(first.iter().collect::<Vec<_>>(), [Some(11), Some(12)]);
                let slice = batch.record_batch().column(0).slice(1, 1);
                drop(batch);
                let bytes = pool.retained_bytes();
                assert!(bytes > 0);
                for _ in 0..3 {
                    let actual = match stream.next_batch().unwrap_err() {
                        VisibleReadError::Storage(StorageError::ReadInterrupted) => Cancelled,
                        VisibleReadError::PermissionDenied(_) => Denied,
                        VisibleReadError::BindingChanged(_) => Rotated,
                        other => panic!("unexpected delivery failure: {other:?}"),
                    };
                    assert_eq!(actual, outcome);
                    assert_eq!(stopped.get(), Some(snapshot()));
                    assert!(f.token.is_cancelled());
                    assert!(stream.completed_observation().is_none());
                    assert_eq!(pool.active_streams(), 0);
                    assert_eq!((pool.retained_batches(), pool.retained_bytes()), (1, bytes));
                }
                let keys = slice.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(keys.iter().collect::<Vec<_>>(), [Some(12)]);
                drop(slice);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
                Ok(())
            })
            .unwrap();
            let warm = f.origin.since(start);
            assert_eq!(warm.iter().any(|r| r.path == CATALOG), rest);
            assert!(!warm
                .iter()
                .any(|r| r.path == FIRST_PATH || r.path == SECOND_PATH));

            // A separately constructed view observes the same grant. A
            // successful probe must not renew a previously revoked grant.
            f.ranges = Some(cache.with_validation_grant(&validation));
            f.token = ReadCancellation::default();
            check_validation_reopens(&f, &rows, outcome != Cancelled);
        }
    }
}

// Both cases replay the same F6 publication. The F5 extension holds a
// slice from the first file and cancels a cold range on the second.
fn cancel_during_fill(retain: Option<&RetainFirst>) {
    use crate::published_reader::{RangeAdmission, ReaderIoRuntime};
    use crate::read_task_tests::embedded_cache::finite_tiles::assert_ranges_returned;

    let (case, mut f) = f6_publication();
    let path = if let Some(v) = retain {
        assert_eq!(v.first_keys, case.retry_keys[..2]);
        f.max_outstanding_batches = v.max_outstanding_batches;
        f.data[1]
    } else {
        f.data[0]
    };
    let ranges = RangeAdmission::new(2, 1 << 20).unwrap();
    let pool = f.admission.take().unwrap().with_range_admission(&ranges);
    f.admission = Some(pool.clone());
    let host = ReaderIoRuntime::build(&mut tokio::runtime::Builder::new_current_thread()).unwrap();
    f.runtime = Some(host.clone());

    // A one-byte validation probe does not exercise a cold fill.
    let fill = |r: &Served| {
        r.method == Method::Get
            && r.status == 206
            && r.if_match.is_some()
            && matches!(r.byte_range, Some((start, Some(end))) if start < end)
    };
    for binding in case.bindings {
        let rest = binding == "rest";
        f.rest = rest;
        let before = f.origin.mark();
        let (tx, rx) = mpsc::channel();
        f.origin.script(path, Answer::Hold(tx));
        let (done, result) = mpsc::channel();
        let (release, retained) = std::thread::scope(|scope| {
            scope.spawn(|| done.send(read_until_interrupted(&f, retain)).unwrap());
            let held = rx.recv_timeout(Duration::from_secs(5));
            let active = ranges.stats().active_bytes;
            let streams = pool.active_streams();
            let charged = pool.retained_bytes();
            let sent = f.origin.mark();
            // Even on timeout cancel before unwinding. Dropping the release
            // sender unblocks the origin before the scope joins the worker.
            f.token.cancel();
            let release = held.unwrap();
            assert!(active > 0);
            assert_eq!(streams, 1);
            let retained = result.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(f.origin.mark(), sent);
            assert_eq!(charged, retained.as_ref().map_or(0, |(_, bytes)| *bytes));
            (release, retained)
        });
        let calls = f.origin.since(before);
        assert_eq!(calls.iter().any(|r| r.path == CATALOG), rest);
        let held = calls.iter().find(|r| r.path == path).unwrap();
        assert!(fill(held));
        assert_eq!(calls.iter().any(|r| r.path == f.data[1]), retain.is_some());
        assert_eq!(pool.active_streams(), 0);
        assert_ranges_returned(&ranges, 2);
        assert_eq!(retained.is_some(), retain.is_some());
        if let Some((slice, bytes)) = retained {
            assert!(bytes > 0);
            assert_eq!(pool.retained_batches(), 1);
            assert_eq!(pool.retained_bytes(), bytes);
            let keys = slice.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(keys.iter().collect::<Vec<_>>(), [Some(case.retry_keys[1])]);
            drop(slice);
        }
        assert_eq!(pool.retained_batches(), 0);
        assert_eq!(pool.retained_bytes(), 0);
        release.send(()).unwrap();
        f.token = ReadCancellation::default();
        let before = f.origin.mark();
        let (rows, retry) = f.read().unwrap();
        let calls = f.origin.since(before);
        assert_eq!(calls.iter().any(|r| r.path == CATALOG), rest);
        assert_eq!(rows, case.retry_keys);
        for path in f.data {
            // A delivered first file may already be cached. Require a
            // conditional check even then, and a fresh fill otherwise.
            let first = retry.iter().find(|r| r.path == path).unwrap();
            if path == f.data[0] && retain.is_some() {
                assert_eq!(first.method, Method::Get);
                assert_eq!(first.status, 206);
                assert!(first.if_match.is_some());
            } else {
                assert!(fill(first));
            }
        }
        assert_ranges_returned(&ranges, 2);
    }
}

#[test]
fn host_runtime_refuses_nested_admission_and_last_drop_is_safe() {
    use crate::published_reader::ReaderIoRuntime;
    let outer = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (case, mut f) = f6_publication();
    for binding in case.bindings {
        f.rest = binding == "rest";
        let pool = f.admission.as_ref().unwrap().clone();
        f.runtime = Some(
            ReaderIoRuntime::build(&mut tokio::runtime::Builder::new_current_thread()).unwrap(),
        );
        let before = f.origin.mark();
        outer.block_on(async {
            assert!(matches!(
                f.read_guarded(|| panic!("nested grant")),
                Err(VisibleReadError::Unsupported(_))
            ));
            assert_eq!(before, f.origin.mark());
            assert_eq!(pool.active_streams(), 0);
            assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
            drop(f.runtime.take());
        });
    }
}

#[test]
fn host_runtime_nested_pull_refuses_before_grant_and_closes_stream() {
    use crate::published_reader::{RangeAdmission, ReaderIoRuntime};
    use crate::read_task_tests::embedded_cache::finite_tiles::assert_ranges_returned;

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct RuntimeVector {
        version: u8,
        nested_pulls: usize,
        outside_pulls: usize,
    }

    let json = include_str!("../../../tests/fixtures/reader-f6-nested-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let pulls: RuntimeVector = serde_json::from_str(json).unwrap();
    assert_eq!(pulls.version, 1);
    assert_eq!((pulls.nested_pulls, pulls.outside_pulls), (2, 1));

    let (case, mut f) = f6_publication();
    let host = ReaderIoRuntime::build(&mut tokio::runtime::Builder::new_current_thread()).unwrap();
    f.runtime = Some(host.clone());
    let ranges = RangeAdmission::new(2, 1 << 20).unwrap();
    let pool = f.admission.take().unwrap().with_range_admission(&ranges);
    f.admission = Some(pool.clone());
    for binding in case.bindings {
        f.rest = binding == "rest";
        let start = f.origin.mark();
        let grants = std::cell::Cell::new(0);
        let meter = S3RequestMeter::default();
        let authorize = || {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "nested grant"
            );
            grants.set(grants.get() + 1);
            grant(true)
        };
        f.with_stream(f.key, &f.token, &meter, authorize, |stream| {
            let calls = f.origin.since(start);
            assert_eq!(calls.iter().any(|r| r.path == CATALOG), f.rest);
            assert_eq!(pool.active_streams(), 1);
            let checked = grants.get();
            assert!(checked > 0);
            let before = f.origin.mark();
            let attempts = meter.snapshot();
            let admissions = ranges.stats();
            let mut refusal = None;
            let mut refuse = || {
                let error = stream.next_batch().unwrap_err();
                let VisibleReadError::Unsupported(detail) = error else {
                    panic!("unexpected error {error:?}");
                };
                assert_eq!(&detail, refusal.get_or_insert_with(|| detail.clone()));
                assert!(stream.completed_observation().is_none());
                assert_eq!(grants.get(), checked);
                assert_eq!(f.origin.mark(), before);
                assert_eq!(meter.snapshot(), attempts);
                assert_eq!(ranges.stats(), admissions);
                assert_eq!(pool.active_streams(), 0);
                assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
            };
            host.runtime().block_on(async {
                for _ in 0..pulls.nested_pulls {
                    refuse();
                }
            });
            // The refusal survives leaving Tokio on this stream.
            for _ in 0..pulls.outside_pulls {
                refuse();
            }
            Ok(())
        })
        .unwrap();
        assert_ranges_returned(&ranges, 2);
        let retry = f.origin.mark();
        assert_eq!(f.read().unwrap().0, case.retry_keys);
        assert_eq!(
            f.origin.since(retry).iter().any(|r| r.path == CATALOG),
            f.rest
        );
        assert_eq!(pool.active_streams(), 0);
        assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
        assert_ranges_returned(&ranges, 2);
    }
}

#[test]
fn reserved_worker_closes_a_held_recorded_read_and_reopens() {
    use crate::published_reader::workers::{
        tests::{finish, Host},
        WorkerError,
    };
    use std::{
        sync::{mpsc, Arc},
        time::Duration,
    };
    let host = Host::new(1);
    let f = Arc::new(verified_fixture(false, 1 << 20));
    let pool = f.admission.as_ref().unwrap();
    let (tx, rx) = mpsc::channel();
    f.origin.script(FIRST_PATH, Answer::Hold(tx));
    let open = || {
        let f = f.clone();
        let token = ReadCancellation::default();
        let meter = S3RequestMeter::default();
        host.workers.try_reserve(1)?.spawn(token.clone(), move || {
            let calls = std::cell::Cell::new(0);
            f.with_stream(
                f.key,
                &token,
                &meter,
                || {
                    calls.set(calls.get() + 1);
                    grant(true)
                },
                consume_all,
            )?;
            assert!(calls.get() > 1);
            Ok::<_, VisibleReadError>(meter.snapshot())
        })
    };
    let pending = open().unwrap();
    let release = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(pool.active_streams(), 1);
    let before = f.origin.mark();
    assert!(matches!(open(), Err(WorkerError::Busy)));
    assert_eq!(f.origin.mark(), before);
    pending.cancel();
    assert!(matches!(finish(pending), Err(WorkerError::Cancelled)));
    host.wait_for(1);
    assert_eq!(pool.active_streams(), 0);
    assert_eq!(pool.retained_bytes(), 0);
    release.send(()).unwrap();
    let meter = finish(open().unwrap()).unwrap().unwrap();
    assert!(meter.range_get.http_2xx > 0);
    assert_eq!(pool.active_streams(), 0);
}

/// Each range is one recorded open. Two streams serve four opens on two
/// workers. With a single one the second open is refused before it sends
/// anything, and the first gives its stream, its batch and its range permits
/// back. So do both when the work of one panics with its stream open.
#[test]
fn a_finite_stage_of_recorded_opens_keeps_the_stream_limit() {
    use crate::published_reader::{
        finite::{run_finite, StageError},
        workers::{tests::Host, WorkerError},
        RangeAdmission, ReaderAdmission,
    };
    use crate::read_task_tests::embedded_cache::finite_tiles::{
        assert_ranges_returned, block_on, one_request_per_connection, until, until_cancelled,
        Meeting,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let host = Host::new(2);
    for (streams, panics) in [(2, false), (1, false), (2, true)] {
        let mut f = verified_fixture(false, 1 << 20);
        let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
        let pool = ReaderAdmission::new(streams, 2, BYTE_BUDGET).with_range_admission(&ranges);
        f.admission = Some(pool.clone());
        one_request_per_connection(&mut f.origin);
        // The evidence names the endpoint, which has just changed.
        f.validators = Some(trusted_data(&f));
        let f = Arc::new(f);
        let (reader, seen) = (f.clone(), pool.clone());
        let meters: Arc<Vec<_>> = Arc::new((0..4).map(|_| S3RequestMeter::default()).collect());
        let used = meters.clone();
        let both = Meeting::default();
        let injected = Arc::new(AtomicBool::new(false));
        let panicking = injected.clone();
        let token = ReadCancellation::default();
        let group = host.workers.try_reserve(2).unwrap();
        let stage = run_finite(
            group,
            4,
            NonZeroUsize::MIN,
            token.clone(),
            move |range, token| {
                let refused = streams == 1 && range.start == 1;
                if refused {
                    both.wait(2);
                }
                let mut rows = Vec::new();
                let consume = |stream: &mut crate::published_reader::run::RunStream<'_>| {
                    while let Some(batch) = stream.next_batch()? {
                        if rows.is_empty() && range.start < 2 {
                            both.wait(2);
                            assert_eq!(seen.active_streams(), streams);
                            if streams == 2 {
                                // Both have counted before either may close.
                                both.wait(4);
                            }
                            if panics && range.start == 1 {
                                panicking.store(true, Ordering::SeqCst);
                                panic!("injected");
                            }
                            if streams == 1 || panics {
                                until_cancelled(token);
                            }
                        }
                        rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
                    }
                    Ok(())
                };
                let meter = &used[range.start];
                reader.with_stream(reader.key, token, meter, || grant(true), consume)?;
                assert!(!refused, "a second stream was admitted");
                Ok(rows)
            },
        );
        let result = block_on(stage);
        // An assertion that fails in a job is a panic as well.
        assert_eq!(injected.load(Ordering::SeqCst), panics);
        if panics {
            assert!(matches!(
                result,
                Err(StageError::Worker(WorkerError::Panicked))
            ));
        } else if streams == 2 {
            assert_eq!(result.unwrap(), vec![vec![11, 12, 20, 21, 22]; 4]);
        } else {
            assert!(matches!(
                result,
                Err(StageError::Work(VisibleReadError::Unavailable(detail)))
                    if detail.contains("stream limit")
            ));
            for idle in &meters[1..] {
                assert_eq!(idle.snapshot(), S3RequestMetrics::default());
            }
        }
        assert_eq!(pool.active_streams(), 0);
        assert_eq!((pool.retained_batches(), pool.retained_bytes()), (0, 0));
        assert!(ranges.stats().admitted > 0);
        assert_ranges_returned(&ranges, 8);
        until("the workers are idle", || host.workers.available() == 2);
    }
}
