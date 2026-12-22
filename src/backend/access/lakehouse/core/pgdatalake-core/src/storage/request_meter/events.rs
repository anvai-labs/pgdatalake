//! One redacted record per service attempt. No host callback runs in
//! a transport future or while dropping an interrupted response.
use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use object_store::client::{HttpError, HttpResponse, HttpResponseBody};
use std::{
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::SyncSender,
        Arc,
    },
    task::{Context, Poll},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum S3Operation {
    WholeGet,
    RangeGet,
    Head,
    List,
    Other,
}

/// These counts do not include wire overhead or measure useful rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3ResponseBytes {
    /// Cancelled or failed before response headers.
    NoResponse,
    /// HEAD or a status that carries no body.
    NoBody,
    /// Content-Length, even if the body is subsequently discarded.
    Declared(u64),
    /// Data frames consumed without a usable length, through EOF or drop.
    Observed(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct S3RequestAttempt {
    pub operation: S3Operation,
    /// None when no response headers were observed.
    pub status: Option<u16>,
    pub response_bytes: S3ResponseBytes,
}

#[derive(Debug)]
pub(super) struct Events {
    tx: SyncSender<S3RequestAttempt>,
    lost: AtomicBool,
}

impl Events {
    pub(super) fn new(tx: SyncSender<S3RequestAttempt>) -> Self {
        Self {
            tx,
            lost: AtomicBool::new(false),
        }
    }

    pub(super) fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    pub(super) fn send(&self, event: S3RequestAttempt) {
        if self.tx.try_send(event).is_err() {
            self.lost.store(true, Ordering::Relaxed);
        }
    }

    pub(super) fn response(
        self: &Arc<Self>,
        operation: S3Operation,
        response: HttpResponse,
    ) -> HttpResponse {
        let status = response.status().as_u16();
        let mut lengths = response.headers().get_all("content-length").iter();
        let length = lengths
            .next()
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| lengths.next().is_none() && s.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|s| s.parse::<u64>().ok());
        let response_bytes =
            if operation == S3Operation::Head || matches!(status, 100..=199 | 204 | 304) {
                S3ResponseBytes::NoBody
            } else if let Some(n) = length {
                S3ResponseBytes::Declared(n)
            } else {
                return response.map(|inner| {
                    HttpResponseBody::new(ObservedBody {
                        inner,
                        operation,
                        status,
                        bytes: 0,
                        events: Some(self.clone()),
                    })
                });
            };
        self.send(S3RequestAttempt {
            operation,
            status: Some(status),
            response_bytes,
        });
        response
    }
}

struct ObservedBody {
    inner: HttpResponseBody,
    operation: S3Operation,
    status: u16,
    bytes: u64,
    events: Option<Arc<Events>>,
}

impl ObservedBody {
    fn finish(&mut self) {
        if let Some(events) = self.events.take() {
            events.send(S3RequestAttempt {
                operation: self.operation,
                status: Some(self.status),
                response_bytes: S3ResponseBytes::Observed(self.bytes),
            });
        }
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        self.finish();
    }
}

impl Body for ObservedBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        let frame = Pin::new(&mut self.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(Some(Ok(f))) => {
                if let Some(data) = f.data_ref() {
                    self.bytes = self.bytes.saturating_add(data.len() as u64);
                }
            }
            Poll::Ready(None) => self.finish(),
            _ => {}
        }
        frame
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
