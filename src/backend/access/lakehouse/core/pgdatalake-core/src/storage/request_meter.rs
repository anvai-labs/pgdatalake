//! Optional measurements at the S3 HTTP service boundary.
//!
//! Object-store retries call this service again. Retries within the HTTP
//! client and consumption of response bodies are outside this observation.

use std::{
    cell::RefCell,
    sync::{Arc, Mutex},
};

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
};
use object_store::ClientOptions;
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

/// Host-owned counter for one enrolled read or an intentional group of reads.
/// Share a handle across tiles and retain it when a read fails or is cancelled.
#[derive(Clone, Debug, Default)]
pub struct S3RequestMeter(Arc<Mutex<S3RequestMetrics>>);

thread_local! {
    // A synchronous host activates the meter only while it drives the reader.
    // Embedded readers that dispatch across threads pass an explicit meter.
    static ACTIVE_CAPTURE: RefCell<Option<S3RequestMeter>> = const { RefCell::new(None) };
}

pub(crate) fn begin_request_capture() -> bool {
    ACTIVE_CAPTURE.with_borrow_mut(|current| {
        if current.is_some() {
            return false;
        }
        *current = Some(S3RequestMeter::default());
        true
    })
}

pub(crate) fn end_request_capture() -> Option<S3RequestMetrics> {
    ACTIVE_CAPTURE
        .with_borrow_mut(Option::take)
        .map(|meter| meter.snapshot())
}

#[derive(Clone, Debug)]
pub(super) enum RequestCapture {
    Meter(S3RequestMeter),
    Active,
}

impl RequestCapture {
    pub(super) fn for_handle(meter: Option<&S3RequestMeter>) -> Option<Self> {
        if let Some(meter) = meter {
            return Some(Self::Meter(meter.clone()));
        }
        ACTIVE_CAPTURE.with_borrow(|current| current.is_some().then_some(Self::Active))
    }

    fn meter(&self) -> Option<S3RequestMeter> {
        match self {
            Self::Meter(meter) => Some(meter.clone()),
            Self::Active => ACTIVE_CAPTURE.with_borrow(Clone::clone),
        }
    }
}

type Operation = fn(&mut S3RequestMetrics) -> &mut RequestOutcomes;

impl S3RequestMeter {
    #[must_use]
    pub fn snapshot(&self) -> S3RequestMetrics {
        *self.0.lock().unwrap()
    }

    fn start(&self, operation: Operation) -> Attempt<'_> {
        operation(&mut self.0.lock().unwrap()).in_flight += 1;
        Attempt {
            meter: self,
            operation,
            status: None,
        }
    }
}

struct Attempt<'a> {
    meter: &'a S3RequestMeter,
    operation: Operation,
    status: Option<u16>,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let mut metrics = self.meter.0.lock().unwrap();
        let outcomes = (self.operation)(&mut metrics);
        outcomes.in_flight -= 1;
        match self.status {
            Some(200..=299) => outcomes.http_2xx += 1,
            Some(300..=399) => outcomes.http_3xx += 1,
            Some(400..=499) => outcomes.http_4xx += 1,
            Some(500..=599) => outcomes.http_5xx += 1,
            _ => outcomes.unknown += 1,
        }
    }
}

fn classify(request: &HttpRequest) -> Operation {
    match request.method().as_str() {
        "HEAD" => |m| &mut m.head,
        "GET"
            if request
                .uri()
                .query()
                .is_some_and(|query| query.split('&').any(|part| part == "list-type=2")) =>
        {
            |m| &mut m.list
        }
        "GET" if request.headers().contains_key("range") => |m| &mut m.range_get,
        "GET" => |m| &mut m.whole_get,
        _ => |m| &mut m.other,
    }
}

#[derive(Debug)]
pub(super) struct MeteredConnector<C>(pub(super) C, pub(super) RequestCapture);

impl<C: HttpConnector> HttpConnector for MeteredConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(MeteredService {
            inner: self.0.connect(options)?,
            capture: self.1.clone(),
        }))
    }
}

#[derive(Debug)]
struct MeteredService {
    inner: HttpClient,
    capture: RequestCapture,
}

#[async_trait::async_trait]
impl HttpService for MeteredService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let Some(meter) = self.capture.meter() else {
            return self.inner.execute(request).await;
        };
        let mut attempt = meter.start(classify(&request));
        let response = self.inner.execute(request).await;
        attempt.status = response.as_ref().ok().map(|res| res.status().as_u16());
        response
    }
}
