use super::*;
use crate::published_reader::{S3Operation, S3ResponseBytes};
use object_store::client::HttpRequestBody;
use std::sync::mpsc::sync_channel;

fn response(body: &str, status: u16, length: Option<u64>) -> HttpResponse {
    let mut r = HttpResponse::new(body.to_owned().into());
    *r.status_mut() = status.try_into().unwrap();
    if let Some(n) = length {
        r.headers_mut().insert("content-length", n.into());
    }
    r
}

#[test]
fn attempt_events_classify_requests_without_exposing_signed_fields() {
    let mut request = HttpRequest::new(HttpRequestBody::empty());
    *request.uri_mut() = "/private?list-type=2&continuation-token=opaque"
        .parse()
        .unwrap();
    assert_eq!(classify(&request), S3Operation::List);
    *request.uri_mut() = "/private".parse().unwrap();
    assert_eq!(classify(&request), S3Operation::WholeGet);
    request
        .headers_mut()
        .insert("range", "bytes=0-0".parse().unwrap());
    assert_eq!(classify(&request), S3Operation::RangeGet);
    *request.method_mut() = "HEAD".parse().unwrap();
    assert_eq!(classify(&request), S3Operation::Head);
    *request.method_mut() = "POST".parse().unwrap();
    assert_eq!(classify(&request), S3Operation::Other);
}

#[test]
fn attempt_events_distinguish_lengths_from_consumption() {
    use S3Operation::{Head, WholeGet};
    use S3ResponseBytes::{Declared, NoBody, Observed};
    let (tx, rx) = sync_channel(8);
    let meter = S3RequestMeter::forwarding(tx);
    for (kind, status, bytes) in [
        (Head, 200, NoBody),
        (WholeGet, 304, NoBody),
        (WholeGet, 204, NoBody),
        (WholeGet, 200, Declared(3)),
    ] {
        let response = meter.start(kind).received(response("abc", status, Some(3)));
        let event = rx.try_recv().unwrap();
        assert_eq!(
            (event.operation, event.status, event.response_bytes),
            (kind, Some(status), bytes)
        );
        drop(response);
    }
    let streamed = meter.start(WholeGet).received(response("abc", 200, None));
    assert_eq!(meter.snapshot().whole_get.in_flight, 0);
    assert!(rx.try_recv().is_err());
    let bytes = super::super::runtime()
        .block_on(streamed.into_body().bytes())
        .unwrap();
    assert_eq!(&bytes[..], b"abc");
    assert_eq!(rx.try_recv().unwrap().response_bytes, Observed(3));
    drop(meter.start(WholeGet).received(response("abc", 200, None)));
    assert_eq!(rx.try_recv().unwrap().response_bytes, Observed(0));
    assert!(rx.try_recv().is_err());
    assert!(!meter.attempts_lost());
}

#[test]
fn attempt_events_backpressure_never_changes_counts_or_blocks() {
    let (tx, rx) = sync_channel(1);
    let meter = S3RequestMeter::forwarding(tx);
    let send = || drop(meter.start(S3Operation::RangeGet));
    send();
    assert!(!meter.attempts_lost());
    send();
    assert!(meter.clone().attempts_lost());
    let event = rx.try_recv().unwrap();
    assert_eq!(event.status, None);
    assert_eq!(event.response_bytes, S3ResponseBytes::NoResponse);
    send();
    assert!(meter.attempts_lost());
    assert_eq!(meter.snapshot().range_get.unknown, 3);
    drop(rx);
    let (tx, rx) = sync_channel(1);
    drop(rx);
    let disconnected = S3RequestMeter::forwarding(tx);
    drop(disconnected.start(S3Operation::Head));
    assert!(disconnected.attempts_lost());
    assert_eq!(disconnected.snapshot().head.unknown, 1);
}

#[test]
fn attempt_events_explicit_owner_wins_and_unpolled_work_is_free() {
    let (tx, rx) = sync_channel(1);
    let meter = S3RequestMeter::forwarding(tx);
    let client = MeteredService {
        inner: reqwest_s3::Client::new(),
        meter: Some(meter.clone()),
    };
    let request = || {
        let mut request = HttpRequest::new(HttpRequestBody::empty());
        *request.uri_mut() = "fixture://local/unsupported".parse().unwrap();
        request
    };
    drop(client.call(request()));
    assert_eq!(meter.snapshot(), S3RequestMetrics::default());
    assert!(rx.try_recv().is_err());

    let ambient = S3RequestMeter::default();
    ACTIVE_CAPTURE.with_borrow_mut(|slot| *slot = Some(ambient.clone()));
    // An unsupported URL scheme fails locally inside the HTTP service.
    assert!(super::super::runtime()
        .block_on(client.call(request()))
        .is_err());
    ACTIVE_CAPTURE.with_borrow_mut(|slot| *slot = None);
    assert_eq!(ambient.snapshot(), S3RequestMetrics::default());
    assert_eq!(meter.snapshot().whole_get.unknown, 1);
    assert_eq!(rx.try_recv().unwrap().status, None);
}

#[test]
fn attempt_events_partial_body_releases_once_on_another_thread() {
    use bytes::Bytes;
    use futures_util::StreamExt;
    use http_body::{Body, Frame};
    use object_store::client::HttpResponseBody;
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };

    struct Chunks;
    impl Body for Chunks {
        type Data = Bytes;
        type Error = HttpError;
        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"chunk")))))
        }
    }
    let (tx, rx) = sync_channel(1);
    let meter = S3RequestMeter::forwarding(tx);
    let mut r = HttpResponse::new(HttpResponseBody::new(Chunks));
    r.headers_mut().append("content-length", 12.into());
    r.headers_mut().append("content-length", 19.into());
    let mut stream = meter
        .start(S3Operation::List)
        .received(r)
        .into_body()
        .bytes_stream();
    for _ in 0..2 {
        assert_eq!(
            super::super::runtime()
                .block_on(stream.next())
                .unwrap()
                .unwrap(),
            Bytes::from_static(b"chunk")
        );
        assert!(rx.try_recv().is_err());
    }
    std::thread::spawn(move || drop(stream)).join().unwrap();
    let event = rx.try_recv().unwrap();
    assert_eq!(event.response_bytes, S3ResponseBytes::Observed(10));
    let mut summary = S3RequestMetrics::default();
    summary.record_attempt(event);
    assert_eq!(summary, meter.snapshot());
    assert_eq!(summary.list.http_2xx, 1);
    assert!(!meter.attempts_lost());
}

#[test]
fn a_poisoned_meter_still_closes_its_attempts() {
    let meter = S3RequestMeter::default();
    let attempt = meter.start(S3Operation::WholeGet);
    crate::test_poison::poison(|| meter.metrics.lock());
    drop(attempt);
    let _next = meter.start(S3Operation::WholeGet);
    assert_eq!(meter.snapshot().whole_get.in_flight, 1);
}
