//! Backend-local S3 connection reuse. Signing remains in each object store.

use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use object_store::ClientOptions;

use super::request_meter::{metered_client, S3RequestMeter};

/// `object_store` may resume a truncated response with another range and
/// expose only the first response's metadata. A manifest fill or any
/// validation probe needs a single complete response. Extensions are never
/// sent as headers. Each independent proof gets its own one-use permit.
#[derive(Clone, Debug, Default)]
pub(super) struct SingleResponse(Arc<AtomicBool>);

impl SingleResponse {
    pub(super) fn observed(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Local request extension, copied by the SDK on range resumes. Carries
/// only the charged byte count, never the reservation or access authority.
#[derive(Clone, Copy, Debug)]
pub(super) struct FundedRange(pub(super) u64);

#[derive(Debug)]
pub(super) struct ProofConnector<C>(pub(super) C);

impl<C: HttpConnector> HttpConnector for ProofConnector<C> {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(ProofService(self.0.connect(options)?)))
    }
}

#[derive(Debug)]
struct ProofService(HttpClient);

// HTTP range positions are ASCII digits. Rust's unsigned integer parser
// alone also accepts a leading '+'. Check the inclusive end here, before
// object_store converts it to an exclusive bound with an unchecked +1.
fn decimal(value: &str) -> Option<u64> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

fn range_length(value: &str) -> Option<u64> {
    let (bounds, size) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (first, last) = bounds.split_once('-')?;
    let (first, last, size) = (decimal(first)?, decimal(last)?, decimal(size)?);
    if last >= size {
        return None;
    }
    last.checked_sub(first)?.checked_add(1)
}

fn validate_range(
    response: &HttpResponse,
    proof: bool,
    funded: Option<FundedRange>,
) -> Result<(), HttpError> {
    let headers = response.headers();
    let length = headers
        .get("content-range")
        .and_then(|v| v.to_str().ok())
        .and_then(range_length);
    let declared = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(decimal);
    // Unfunded ordinary reads retain collect_range_body's distinct short
    // and long body diagnostics. After these headers the SDK exposes
    // only the range span, so check the declared body size here.
    if headers.get_all("content-range").iter().count() != 1
        || headers.get_all("content-length").iter().count() != 1
        || length.is_none()
        || declared.is_none()
        || ((proof || funded.is_some()) && length != declared)
        || funded.is_some_and(|limit| declared.is_some_and(|bytes| bytes > limit.0))
    {
        return Err(HttpError::new(
            HttpErrorKind::Decode,
            std::io::Error::other("invalid object range response"),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl HttpService for ProofService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let proof = request.extensions().get::<SingleResponse>().cloned();
        let funded = request.extensions().get::<FundedRange>().copied();
        // A 503 before a body is available may still be retried. Once the
        // body has started, never send a second request to splice a tail.
        if proof.as_ref().is_some_and(SingleResponse::observed) {
            return Err(HttpError::new(
                HttpErrorKind::Decode,
                std::io::Error::other("interrupted object validation response"),
            ));
        }
        let ranged = request.headers().contains_key("range");
        let response = self.0.execute(request).await?;
        let status = response.status().as_u16();
        if status == 206 {
            validate_range(&response, proof.is_some(), funded)?;
        } else if funded.is_some() {
            if !response.status().is_success() {
                // The SDK collects error text even for a one-byte probe.
                // Preserve status and headers for retries and classification,
                // but never poll an unfunded diagnostic body.
                return Ok(response.map(|_| Vec::new().into()));
            }
            // A resumed body may bypass the SDK's initial status check.
            return Err(HttpError::new(
                HttpErrorKind::Decode,
                std::io::Error::other("expected a partial object response"),
            ));
        }
        let Some(proof) = proof else {
            return Ok(response);
        };
        // The SDK exposes an unsolicited partial GET's Content-Length as
        // the object size. A manifest read requires a whole response.
        // HeaderMap::get (used by the SDK) selects the first value even
        // when the provider also sent a contradictory identity or span.
        // A whole read may lack a tag, in which case it cannot be cached.
        let headers = response.headers();
        let count = |name: &'static str| headers.get_all(name).iter().count();
        let unambiguous =
            count("content-length") <= 1 && count("x-amz-version-id") <= 1 && count("etag") <= 1;
        let shape = if ranged {
            status == 206 && count("etag") == 1
        } else {
            status == 200 && !headers.contains_key("content-range")
        };
        if unambiguous && shape {
            proof.0.store(true, Ordering::Relaxed);
        }
        Ok(response)
    }
}

const IDLE_TTL: Duration = Duration::from_secs(30);
const MAX_ROUTES: usize = 8;
const MAX_IDLE_SOCKETS_PER_ROUTE: usize = 2;

static ENABLED: AtomicBool = AtomicBool::new(false);
static TRANSPORTS: Mutex<VecDeque<IdleTransport>> = Mutex::new(VecDeque::new());

pub(super) fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

#[cfg(feature = "host-integration")]
pub(crate) fn set_enabled(enabled: bool) {
    ENABLED.store(enabled, Ordering::Relaxed);
}

#[derive(Debug)]
pub(super) struct ReadTransport {
    origin: String,
    meter: Option<S3RequestMeter>,
}

struct IdleTransport {
    origin: String,
    client: reqwest_s3::Client,
    used: Instant,
}

impl ReadTransport {
    pub(super) fn for_endpoint(
        endpoint: &str,
        scoped: bool,
        meter: Option<&S3RequestMeter>,
    ) -> Option<Self> {
        // Reuse only connections that already use the direct scoped policy.
        if !scoped {
            return None;
        }
        let url = reqwest_s3::Url::parse(endpoint).ok()?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
        {
            return None;
        }
        let loopback = url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if url.scheme() != "https" && !loopback {
            return None;
        }
        Some(Self {
            origin: url.origin().ascii_serialization(),
            meter: meter.cloned(),
        })
    }
}

impl HttpConnector for ReadTransport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        let now = Instant::now();
        let mut transports = crate::lock::lock(&TRANSPORTS);
        transports.retain(|entry| now.saturating_duration_since(entry.used) < IDLE_TTL);
        let entry = if let Some(index) = transports
            .iter()
            .position(|entry| entry.origin == self.origin)
        {
            let mut entry = transports.remove(index).expect("located transport");
            entry.used = now;
            entry
        } else {
            let client = direct_client(true)?;
            if transports.len() == MAX_ROUTES {
                transports.pop_front();
            }
            IdleTransport {
                origin: self.origin.clone(),
                client,
                used: now,
            }
        };
        let client = entry.client.clone();
        transports.push_back(entry);
        Ok(metered_client(client, self.meter.clone()))
    }
}

/// How long one direct request may take, from connecting until its body
/// has finished.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Fresh and pooled scoped clients share the direct connection policy.
fn direct_client(pooled: bool) -> object_store::Result<reqwest_s3::Client> {
    let mut builder = reqwest_s3::Client::builder()
        .redirect(reqwest_s3::redirect::Policy::none())
        .no_proxy()
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .timeout(REQUEST_TIMEOUT);
    if pooled {
        builder = builder
            .pool_idle_timeout(IDLE_TTL)
            .pool_max_idle_per_host(MAX_IDLE_SOCKETS_PER_ROUTE);
    }
    builder
        .build()
        .map_err(|source| object_store::Error::Generic {
            store: "direct S3 transport",
            source: Box::new(source),
        })
}

// An explicit endpoint bounds scoped reads and writes.
#[derive(Debug)]
pub(super) struct ScopedS3Connector(pub(super) Option<S3RequestMeter>);

impl HttpConnector for ScopedS3Connector {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(metered_client(direct_client(false)?, self.0.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::range_length;

    #[test]
    fn a_poisoned_transport_pool_still_connects() {
        use object_store::client::HttpConnector;
        crate::test_poison::poison(|| super::TRANSPORTS.lock());
        let transport = super::ReadTransport {
            origin: "https://poisoned.invalid".into(),
            meter: None,
        };
        assert!(transport
            .connect(&object_store::ClientOptions::new())
            .is_ok());
    }

    #[test]
    fn single_range_requires_bounded_decimal_positions() {
        for (value, length) in [
            ("bytes 0-0/1", 1),
            ("bytes 10-15/16", 6),
            ("bytes 00-09/010", 10),
            (
                "bytes 18446744073709551614-18446744073709551614/18446744073709551615",
                1,
            ),
        ] {
            assert_eq!(range_length(value), Some(length), "{value}");
        }
        for bad in [
            "bytes +0-0/1",
            "bytes 0-+0/1",
            "bytes 0-0/+1",
            "bytes 0-0/0",
            "bytes 1-0/2",
            "bytes 0-1/1",
            "bytes 00-0/*",
            "bytes 1-2/3,bytes 0-1/2",
            "bytes 0-18446744073709551615/18446744073709551615",
            "bytes 0-0/18446744073709551616",
            "bytes 0-/4",
            "bytes -0/1",
            "bytes 0-0/",
        ] {
            assert_eq!(range_length(bad), None, "{bad}");
        }
    }
}
