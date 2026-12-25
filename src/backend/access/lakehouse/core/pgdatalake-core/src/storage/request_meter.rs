//! Optional measurements at the S3 HTTP service boundary.
//!
//! Object-store retries call this service again. Retries within the HTTP
//! client are outside this observation. Only explicit event forwarding
//! tracks data frames on responses without a usable length.
mod events;
use events::Events;
pub use events::{S3Operation, S3RequestAttempt, S3ResponseBytes};

use std::{
    cell::RefCell,
    sync::{Arc, Mutex},
};

use futures_util::future::BoxFuture;
use object_store::client::{HttpClient, HttpError, HttpRequest, HttpResponse, HttpService};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[repr(C)]
pub struct RequestOutcomes {
    pub in_flight: u64,
    pub http_2xx: u64,
    pub http_3xx: u64,
    pub http_4xx: u64,
    pub http_5xx: u64,
    /// No final response status was observed, including cancellation.
    pub unknown: u64,
}

impl RequestOutcomes {
    fn record(&mut self, status: Option<u16>) {
        match status {
            Some(200..=299) => self.http_2xx += 1,
            Some(300..=399) => self.http_3xx += 1,
            Some(400..=499) => self.http_4xx += 1,
            Some(500..=599) => self.http_5xx += 1,
            _ => self.unknown += 1,
        }
    }

    #[must_use]
    pub fn attempts(self) -> u64 {
        self.in_flight
            + self.http_2xx
            + self.http_3xx
            + self.http_4xx
            + self.http_5xx
            + self.unknown
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[repr(C)]
pub struct S3RequestMetrics {
    pub whole_get: RequestOutcomes,
    pub range_get: RequestOutcomes,
    pub head: RequestOutcomes,
    pub list: RequestOutcomes,
    pub other: RequestOutcomes,
}

impl S3RequestMetrics {
    /// Fold one received event into a separate diagnostic snapshot for
    /// reconciliation. Never add this total to the service's counters.
    pub fn record_attempt(&mut self, event: S3RequestAttempt) {
        event.operation.outcomes(self).record(event.status);
    }
}

/// Host-owned counter for one enrolled read or an intentional group of reads.
/// Share a handle across tiles and retain it when a read fails or is cancelled.
#[derive(Clone, Debug, Default)]
pub struct S3RequestMeter {
    metrics: Arc<Mutex<S3RequestMetrics>>,
    events: Option<Arc<Events>>,
}

thread_local! {
    // A synchronous host activates the meter only while it drives the reader.
    // Embedded readers that dispatch across threads pass an explicit meter.
    static ACTIVE_CAPTURE: RefCell<Option<S3RequestMeter>> = const { RefCell::new(None) };
}

#[cfg(feature = "host-integration")]
pub(crate) fn begin_request_capture() -> bool {
    ACTIVE_CAPTURE.with_borrow_mut(|current| {
        if current.is_some() {
            return false;
        }
        *current = Some(S3RequestMeter::default());
        true
    })
}

#[cfg(feature = "host-integration")]
pub(crate) fn end_request_capture() -> Option<S3RequestMetrics> {
    ACTIVE_CAPTURE
        .with_borrow_mut(Option::take)
        .map(|meter| meter.snapshot())
}

impl S3Operation {
    fn outcomes(self, metrics: &mut S3RequestMetrics) -> &mut RequestOutcomes {
        match self {
            Self::WholeGet => &mut metrics.whole_get,
            Self::RangeGet => &mut metrics.range_get,
            Self::Head => &mut metrics.head,
            Self::List => &mut metrics.list,
            Self::Other => &mut metrics.other,
        }
    }
}

impl S3RequestMeter {
    /// Use a dedicated bounded channel per trace. Drain concurrently for
    /// large reads. Snapshot counters and events describe the same traffic.
    #[must_use]
    pub fn forwarding(tx: std::sync::mpsc::SyncSender<S3RequestAttempt>) -> Self {
        Self {
            events: Some(Arc::new(Events::new(tx))),
            ..Self::default()
        }
    }

    /// Sticky across clones on full or disconnected queues. Reconcile only
    /// after all bodies have finished or dropped and the queue has drained.
    /// Zero in-flight attempts can still have open response bodies.
    #[must_use]
    pub fn attempts_lost(&self) -> bool {
        self.events.as_ref().is_some_and(|events| events.lost())
    }

    #[must_use]
    pub fn snapshot(&self) -> S3RequestMetrics {
        *crate::lock::lock(&self.metrics)
    }

    fn start(&self, operation: S3Operation) -> Attempt<'_> {
        operation
            .outcomes(&mut crate::lock::lock(&self.metrics))
            .in_flight += 1;
        Attempt {
            meter: self,
            operation,
            status: None,
        }
    }
}

struct Attempt<'a> {
    meter: &'a S3RequestMeter,
    operation: S3Operation,
    status: Option<u16>,
}

impl Attempt<'_> {
    fn received(mut self, response: HttpResponse) -> HttpResponse {
        self.status = Some(response.status().as_u16());
        let operation = self.operation;
        let meter = self.meter;
        drop(self);
        match &meter.events {
            Some(events) => events.response(operation, response),
            None => response,
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let mut metrics = crate::lock::lock(&self.meter.metrics);
        let outcomes = self.operation.outcomes(&mut metrics);
        outcomes.in_flight -= 1;
        outcomes.record(self.status);
        drop(metrics);
        if self.status.is_none() {
            if let Some(events) = &self.meter.events {
                events.send(S3RequestAttempt {
                    operation: self.operation,
                    status: None,
                    response_bytes: S3ResponseBytes::NoResponse,
                });
            }
        }
    }
}

fn classify(request: &HttpRequest) -> S3Operation {
    match request.method().as_str() {
        "HEAD" => S3Operation::Head,
        "GET"
            if request
                .uri()
                .query()
                .is_some_and(|query| query.split('&').any(|part| part == "list-type=2")) =>
        {
            S3Operation::List
        }
        "GET" if request.headers().contains_key("range") => S3Operation::RangeGet,
        "GET" => S3Operation::WholeGet,
        _ => S3Operation::Other,
    }
}

#[derive(Debug)]
struct MeteredService {
    inner: reqwest_s3::Client,
    meter: Option<S3RequestMeter>,
}

pub(super) fn metered_client(
    inner: reqwest_s3::Client,
    meter: Option<S3RequestMeter>,
) -> HttpClient {
    HttpClient::new(MeteredService { inner, meter })
}

impl HttpService for MeteredService {
    // Match HttpService's async-trait signature so capture-off can return
    // the underlying future directly, without an additional allocation.
    fn call<'service, 'future>(
        &'service self,
        request: HttpRequest,
    ) -> BoxFuture<'future, Result<HttpResponse, HttpError>>
    where
        'service: 'future,
        Self: 'future,
    {
        let Some(meter) = self
            .meter
            .clone()
            .or_else(|| ACTIVE_CAPTURE.with_borrow(Clone::clone))
        else {
            return self.inner.call(request);
        };
        Box::pin(async move {
            let attempt = meter.start(classify(&request));
            let response = self.inner.call(request).await?;
            Ok(attempt.received(response))
        })
    }
}

#[cfg(test)]
mod tests;
