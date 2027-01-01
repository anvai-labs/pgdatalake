//! Let the scoped HTTP client's own request deadline expire mid-body.
use super::*;
use crate::storage::transport::REQUEST_TIMEOUT;
use crate::storage::{
    begin_origin_capture, end_origin_capture, Location, OriginCounters, S3RequestMeter,
};
use std::future::{poll_fn, Future};
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;
use tokio::time;

const GUARD: Duration = Duration::from_secs(10);

#[test]
fn stalled_bodies_cannot_supply_data_or_validation() {
    let file = Binding {
        len: 2049,
        ..Binding::approved()
    };
    partial::with_origin(file, |origin, cut| {
        for limit in [0, 2] {
            let (mut host, [a, b]) = Host::with_enrolled_files(limit, [file; 2]);
            let peer = host.issue(&a, &file).unwrap();
            assert_eq!(read(origin, &mut host, &peer, file, true).unwrap(), b"efgh");
            let opened = host.issue(&b, &file).unwrap();
            for warm in [false, true] {
                assert_eq!(opened.candidate(&host.owner), Ok(warm));
                let mark = origin.mark();
                begin_origin_capture();
                let reply = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(stall(origin, file, warm, cut));
                let mut expected = OriginCounters::default();
                expected.delivery.validation_probes = u64::from(warm);
                assert_eq!(end_origin_capture(), expected);
                unchanged(&mut host, |h| {
                    let result = finish(h, &opened, file, true, reply);
                    assert!(
                        matches!(result, Err(Failure::Provider(StorageError::Http(_)))),
                        "{result:?}"
                    );
                });
                request(origin, mark, file, warm, 206);
                let mark = origin.mark();
                assert_eq!(
                    read(origin, &mut host, &opened, file, true).unwrap(),
                    b"efgh"
                );
                request(origin, mark, file, warm, 206);
                let saved =
                    host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total();
                assert_eq!(saved, if limit == 2 { 4 } else { 0 });
            }
        }
    });
}

async fn stall(
    origin: &Origin,
    file: Binding,
    warm: bool,
    cut: &partial::Cut,
) -> Result<Option<Vec<u8>>, StorageError> {
    let (key, body) = object(file);
    let tag = etag(&body);
    let (_, s3) = recorded_handle(origin, file.len);
    let meter = S3RequestMeter::default();
    let loc = Location::S3 {
        bucket: "fixture".into(),
        key: key.clone(),
    };
    let io = StorageIo::open_host_s3(&loc, &s3, Some(&meter))
        .unwrap()
        .with_declared_len(file.len);
    let io = bind(io, &s3, file, &key, &tag);
    let (entered, waiting) = mpsc::channel();
    cut.send(entered).unwrap();
    let dispatched = time::Instant::now();
    let mut pending = std::pin::pin!(async {
        if warm {
            let lease = io.data_lease.as_ref().unwrap();
            lease.probe(&io, &key, Arc::from(tag)).await?;
            Ok(None)
        } else {
            io.get_range_async(&key, 4, 4).await.map(Some)
        }
    });

    // Observe headers at the HTTP client before moving its clock. The
    // relay keeps the socket open after forwarding only two body bytes.
    time::timeout(
        GUARD,
        poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            if meter.snapshot().range_get.http_2xx == 1 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .unwrap();
    let socket = waiting.recv_timeout(GUARD).unwrap();
    time::pause();
    // A body error, EOF or cancellation before the deadline must fail
    // the test. The first guard borrows the same future and keeps it live.
    assert!(time::timeout_at(
        dispatched + REQUEST_TIMEOUT - Duration::from_secs(1),
        &mut pending
    )
    .await
    .is_err());
    time::advance(Duration::from_secs(1)).await;
    let result = time::timeout(GUARD, pending)
        .await
        .expect("HTTP client must fail the stalled body while the socket is open");
    assert!(time::Instant::now() >= dispatched + REQUEST_TIMEOUT);
    drop(socket);
    assert_eq!(meter.snapshot().range_get.attempts(), 1);
    result
}
