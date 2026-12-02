//! Backend-local S3 connection reuse. Signing remains in each object store.

use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use std::time::{Duration, Instant};

use object_store::client::{HttpClient, HttpConnector};
use object_store::ClientOptions;

const IDLE_TTL: Duration = Duration::from_secs(30);
const MAX_ROUTES: usize = 8;
const MAX_IDLE_SOCKETS_PER_ROUTE: usize = 2;

static ENABLED: AtomicBool = AtomicBool::new(false);
static TRANSPORTS: Mutex<VecDeque<IdleTransport>> = Mutex::new(VecDeque::new());

pub(super) fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub(crate) fn set_enabled(enabled: bool) {
    ENABLED.store(enabled, Ordering::Relaxed);
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ReadTransport {
    origin: String,
}

struct IdleTransport {
    key: ReadTransport,
    client: HttpClient,
    used: Instant,
}

impl ReadTransport {
    pub(super) fn for_endpoint(endpoint: &str, scoped: bool) -> Option<Self> {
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
        })
    }
}

impl HttpConnector for ReadTransport {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        let now = Instant::now();
        let mut transports = TRANSPORTS.lock().unwrap();
        transports.retain(|entry| now.saturating_duration_since(entry.used) < IDLE_TTL);
        let entry = if let Some(index) = transports.iter().position(|entry| entry.key == *self) {
            let mut entry = transports.remove(index).expect("located transport");
            entry.used = now;
            entry
        } else {
            let client = direct_client(true)?;
            if transports.len() == MAX_ROUTES {
                transports.pop_front();
            }
            IdleTransport {
                key: Self {
                    origin: self.origin.clone(),
                },
                client,
                used: now,
            }
        };
        let client = entry.client.clone();
        transports.push_back(entry);
        Ok(client)
    }
}

/// Fresh and pooled scoped clients share the direct connection policy.
fn direct_client(pooled: bool) -> object_store::Result<HttpClient> {
    let mut builder = reqwest_s3::Client::builder()
        .redirect(reqwest_s3::redirect::Policy::none())
        .no_proxy()
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .timeout(Duration::from_secs(30));
    if pooled {
        builder = builder
            .pool_idle_timeout(IDLE_TTL)
            .pool_max_idle_per_host(MAX_IDLE_SOCKETS_PER_ROUTE);
    }
    builder
        .build()
        .map(HttpClient::new)
        .map_err(|source| object_store::Error::Generic {
            store: "direct S3 transport",
            source: Box::new(source),
        })
}

// An explicit endpoint bounds scoped reads and writes.
#[derive(Debug)]
pub(super) struct ScopedS3Connector;

impl HttpConnector for ScopedS3Connector {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        direct_client(false)
    }
}
