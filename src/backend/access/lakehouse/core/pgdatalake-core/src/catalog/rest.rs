//! REST catalog client (specs/lakehouse/03-catalog.md §2, tier 1).
//!
//! M1 slice 1: `GET /v1/config`. Auth model: bearer token from a
//! `TokenProvider` (`OAuth2` client-credentials flow with proactive refresh
//! lands in the next slice; `SigV4` profiles after that). Since the first
//! step of module 09's AWS Glue profile a request is authorized by a [`RequestAuthorizer`]: a bearer
//! token, or a signature over the request (`super::sigv4`).

use std::error::Error;
use std::io;
#[cfg(feature = "host-integration")]
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;

use super::types::CatalogConfig;
use crate::reuse::meter::{self, CatalogCall};
use crate::storage::{wait_for_read, ReadInterrupt};

const CATALOG_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Source of the `Authorization: Bearer …` value for each request.
pub trait TokenProvider: Send + Sync {
    /// Resolve the bearer token for one request. Loud failure: a provider
    /// that cannot produce a usable token errors the request instead of
    /// degrading to an empty (or stale-expired) bearer (13-review #6).
    ///
    /// # Errors
    ///
    /// An implementation returns an error whenever it has no usable token to
    /// give, for instance when a refresh failed and the token it holds has
    /// expired. The request is then not sent.
    fn token(&self) -> Result<String, RestError>;
}

/// What a request shows the party that authorizes it: everything a
/// signature can cover. The query is part of the URL.
pub struct RequestView<'a> {
    pub method: &'a str,
    pub url: &'a reqwest::Url,
    pub body: &'a [u8],
}

/// Authorizes each catalog request by the headers it adds to it: a bearer
/// token, or a signature over the request (`super::sigv4`). Called once per
/// request, after its URL, query and body are final.
pub trait RequestAuthorizer: Send + Sync {
    /// The headers to add to `request`, each in place of a header of that name.
    ///
    /// # Errors
    ///
    /// An implementation returns an error when it cannot authorize the request,
    /// for instance when no token is available or the request cannot be signed.
    /// The request is then not sent.
    fn headers(
        &self,
        request: &RequestView<'_>,
    ) -> Result<Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>, RestError>;
}

/// `Authorization: Bearer …` from a [`TokenProvider`].
pub struct Bearer(pub Box<dyn TokenProvider>);

impl RequestAuthorizer for Bearer {
    fn headers(
        &self,
        _: &RequestView<'_>,
    ) -> Result<Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>, RestError> {
        let token = self
            .0
            .token()
            .map_err(|e| RestError::Http(format!("token provider: {e}")))?;
        let mut value = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| RestError::Http("token provider: the token is not header text".into()))?;
        value.set_sensitive(true);
        Ok(vec![(reqwest::header::AUTHORIZATION, value)])
    }
}

/// The headers `auth` adds to a request of this method, URL and body.
fn added_headers(
    auth: &dyn RequestAuthorizer,
    method: &reqwest::Method,
    url: &reqwest::Url,
    body: &[u8],
) -> Result<reqwest::header::HeaderMap, RestError> {
    Ok(auth
        .headers(&RequestView {
            method: method.as_str(),
            url,
            body,
        })?
        .into_iter()
        .collect())
}

/// A body that is not in memory cannot be shown to the authorizer and is
/// refused: a signature over it would be a signature over nothing.
fn not_in_memory() -> RestError {
    RestError::Http("a request body that is not in memory cannot be authorized".into())
}

/// `request` with the headers its authorizer adds, each in place of a header
/// of that name the request already had. Everything a signature covers must
/// be set on the builder before this call. A request that does not build
/// fails with the client's own text, its URL included, as the sites that
/// call this printed it at send.
pub(crate) fn authorized(
    auth: &dyn RequestAuthorizer,
    request: reqwest::blocking::RequestBuilder,
) -> Result<reqwest::blocking::RequestBuilder, RestError> {
    authorized_as(auth, request, |e| e.to_string())
}

/// [`authorized`] for the commit, where the HTTP client's own errors leave
/// the URL out.
#[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
pub(crate) fn authorized_without_url(
    auth: &dyn RequestAuthorizer,
    request: reqwest::blocking::RequestBuilder,
) -> Result<reqwest::blocking::RequestBuilder, RestError> {
    authorized_as(auth, request, |e| e.without_url().to_string())
}

fn authorized_as(
    auth: &dyn RequestAuthorizer,
    request: reqwest::blocking::RequestBuilder,
    unbuilt: impl FnOnce(reqwest::Error) -> String,
) -> Result<reqwest::blocking::RequestBuilder, RestError> {
    let (client, built) = request.build_split();
    let mut built = built.map_err(|e| RestError::Http(unbuilt(e)))?;
    let body = match built.body() {
        Some(body) => body.as_bytes().ok_or_else(not_in_memory)?,
        None => &[],
    };
    let added = added_headers(auth, built.method(), built.url(), body)?;
    built.headers_mut().extend(added);
    Ok(reqwest::blocking::RequestBuilder::from_parts(client, built))
}

/// [`authorized`] for the asynchronous client.
#[cfg(feature = "host-integration")]
fn authorized_async(
    auth: &dyn RequestAuthorizer,
    request: reqwest::RequestBuilder,
) -> Result<reqwest::RequestBuilder, RestError> {
    let (client, built) = request.build_split();
    let mut built = built.map_err(|e| RestError::Http(e.to_string()))?;
    let body = match built.body() {
        Some(body) => body.as_bytes().ok_or_else(not_in_memory)?,
        None => &[],
    };
    let added = added_headers(auth, built.method(), built.url(), body)?;
    built.headers_mut().extend(added);
    Ok(reqwest::RequestBuilder::from_parts(client, built))
}

/// Static bearer token (env-provided or pre-fetched); the trivial provider.
pub struct StaticToken(pub String);

impl TokenProvider for StaticToken {
    fn token(&self) -> Result<String, RestError> {
        Ok(self.0.clone())
    }
}

/// Mask anything credential-shaped in a URL before it lands in an error
/// message (13-review #6): userinfo (`user:pass@`) and query VALUES are
/// redacted; scheme/host/path stay for diagnosis.
#[must_use]
pub fn redact_url(url: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    // userinfo: everything between "://" and the next "/"
    let base = match base.split_once("://") {
        Some((scheme, rest)) => match rest.split_once('/') {
            Some((authority, path)) => {
                let authority = match authority.split_once('@') {
                    Some((_, host)) => host,
                    None => authority,
                };
                format!("{scheme}://{authority}/{path}")
            }
            None => base.to_string(),
        },
        None => base.to_string(),
    };
    match query {
        Some(q) => {
            let redacted = q
                .split('&')
                .map(|kv| match kv.split_once('=') {
                    Some((k, _)) => format!("{k}=***"),
                    None => kv.to_string(),
                })
                .collect::<Vec<_>>()
                .join("&");
            format!("{base}?{redacted}")
        }
        None => base,
    }
}

/// Same-origin redirect policy (13-review #6): each hop must keep the
/// previous hop's scheme/host/port. A catalog that redirects off-origin
/// fails the request instead of silently sending credentials elsewhere.
fn same_origin_redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let prev = attempt.previous().last().cloned();
        let target = attempt.url().clone();
        let same_origin = match &prev {
            Some(p) => {
                let (a, b) = (p.origin(), target.origin());
                a == b && !a.ascii_serialization().is_empty()
            }
            None => true,
        };
        if same_origin {
            attempt.follow()
        } else {
            attempt.error(format!(
                "catalog redirect crosses origins: {} -> {} (refused)",
                redact_url(prev.as_ref().map_or_default(reqwest::Url::as_str)),
                redact_url(target.as_str())
            ))
        }
    })
}

fn table_url(endpoint: &str, namespace: &[&str], table: &str, prefix: Option<&str>) -> String {
    let ns = namespace
        .iter()
        .map(|c| urlencoding::encode(c))
        .collect::<Vec<_>>()
        .join("%1F");
    format!(
        "{endpoint}/v1{}/namespaces/{ns}/tables/{}",
        prefix.map_or_default(|p| format!("/{p}")),
        urlencoding::encode(table),
    )
}

fn check_table_status(
    status: reqwest::StatusCode,
    url: &str,
    scoped: bool,
) -> Result<(), RestError> {
    use reqwest::StatusCode;
    let message = || format!("GET {} -> {status}", redact_url(url));
    match status {
        StatusCode::NOT_FOUND => Err(RestError::NotFound(message())),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN if scoped => {
            Err(RestError::Denied(message()))
        }
        _ if !status.is_success() => Err(RestError::Http(message())),
        _ => Ok(()),
    }
}

/// Retry config discovery only on transient socket errors during connection setup.
fn retryable_config_connect(error: &reqwest::Error) -> bool {
    if !error.is_connect() || error.is_timeout() {
        return false;
    }
    let mut cause = error.source();
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<io::Error>() {
            return matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::HostUnreachable
                    | io::ErrorKind::NetworkUnreachable
            );
        }
        cause = error.source();
    }
    false
}

fn send_config(
    timeout: Duration,
    send: impl Fn(Duration) -> Result<reqwest::blocking::Response, reqwest::Error>,
) -> Result<reqwest::blocking::Response, reqwest::Error> {
    let started = Instant::now();
    let response = send(timeout);
    if response.as_ref().is_err_and(retryable_config_connect) {
        if let Some(remaining) = timeout
            .checked_sub(started.elapsed())
            .filter(|d| !d.is_zero())
        {
            return send(remaining);
        }
    }
    response
}

/// Read only the metadata pointer within the enrolled route and byte budget.
/// The asynchronous transport lets an FDW drop the entire response wait on
/// its backend thread. Publication uses the separate commit client.
pub(crate) struct ScopedCatalogReader {
    endpoint: String,
    token: String,
    client: reqwest::Client,
}

impl ScopedCatalogReader {
    pub(crate) fn new(endpoint: &str, token: String) -> Result<Self, RestError> {
        // this client sends a bearer token and cannot sign
        if token.starts_with(super::credential::FIELD) {
            return Err(RestError::Http(
                "a scoped catalog load takes a bearer token, not a signing credential".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .build()
            .map_err(|e| RestError::Http(e.to_string()))?;
        Ok(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            token,
            client,
        })
    }

    pub(crate) fn load_metadata_location(
        &self,
        namespace: &[&str],
        table: &str,
        prefix: Option<&str>,
        max_bytes: usize,
        deadline: Duration,
        interrupt: Option<&ReadInterrupt>,
    ) -> Result<String, RestError> {
        #[derive(Deserialize)]
        struct MetadataPointer {
            #[serde(rename = "metadata-location")]
            location: String,
        }

        let _profile = crate::read_profile::Timer::new(|p| &mut p.catalog_ns);
        if deadline.is_zero() || max_bytes == 0 {
            return Err(RestError::Http("invalid scoped catalog load budget".into()));
        }
        let too_large =
            || RestError::Decode("scoped catalog response exceeds its size limit".into());
        let url = table_url(&self.endpoint, namespace, table, prefix);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| RestError::Http(format!("start scoped catalog runtime: {error}")))?;
        let result = runtime.block_on(wait_for_read(interrupt, async {
            let mut response = self
                .client
                .get(&url)
                .bearer_auth(&self.token)
                .timeout(deadline)
                .send()
                .await
                .map_err(|error| RestError::Http(error.without_url().to_string()))?;
            meter::record(CatalogCall::LoadTable);
            check_table_status(response.status(), &url, true)?;
            if response
                .content_length()
                .is_some_and(|length| length > max_bytes as u64)
            {
                return Err(too_large());
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| {
                RestError::Http("scoped catalog body read failed or exceeded its deadline".into())
            })? {
                if chunk.len() > max_bytes - bytes.len() {
                    return Err(too_large());
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(bytes)
        }));
        // Reqwest can have a connection task in the runtime even after the
        // request future is dropped. Close its socket before returning to an
        // idle backend, without waiting on blocking DNS work.
        runtime.shutdown_background();
        let bytes = result.map_err(|error| RestError::Http(error.to_string()))??;
        let pointer: MetadataPointer = serde_json::from_slice(&bytes)
            .map_err(|_| RestError::Decode("invalid scoped catalog metadata pointer".into()))?;
        Ok(pointer.location)
    }
}

/// HTTP client for one REST catalog endpoint.
#[derive(Clone)]
pub struct RestCatalog {
    pub(crate) endpoint: String,
    pub(crate) auth: Arc<dyn RequestAuthorizer>,
    pub(crate) inner: reqwest::blocking::Client,
    // Reads follow approved redirects. Commit POSTs may be sent only once.
    scoped: bool,
    #[cfg(feature = "host-integration")]
    commit_client: Arc<OnceLock<Result<reqwest::blocking::Client, String>>>,
    /// Table-route prefix from the config response (`overrides.prefix` in
    /// the Iceberg REST spec); set via `with_prefix()` or `fetch_config()`.
    pub(crate) prefix: Arc<Mutex<Option<String>>>,
}

/// Wire type for the config response; alias to the domain type.
#[derive(Deserialize)]
struct ConfigWire {
    #[serde(default)]
    defaults: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    overrides: std::collections::BTreeMap<String, String>,
}

#[derive(Debug)]
pub enum RestError {
    Http(String),
    /// 404 from loadTable/dropTable etc. — distinct because the caller can
    /// react (doc 03 §5: remote table deleted under us → rel invalid).
    NotFound(String),
    /// Explicit authentication or authorization refusal from a scoped load.
    Denied(String),
    /// commitTable returned a 409 whose type says that nothing was applied: a
    /// requirement we sent failed server-side, or another commit won while the
    /// catalog handled ours. The ONLY retryable error class (doc 03 §5):
    /// `commit_with_retry` re-plans from a fresh loadTable; everything else
    /// aborts the transaction.
    Conflict(String),
    CommitStateUnknown(String),
    /// Spec 15 §4.3.2: the freshly loaded base carries a snapshot stamped by
    /// the bound transport; a legacy carrier above it is refused (see
    /// `StorageError::CertifiedTarget`).
    CertifiedTarget(String),
    Decode(String),
    /// Spec 15 §4.3.1 rule 3: the freshly loaded base already carries this
    /// operation (both marker keys) as `snapshot_id` — an earlier attempt of
    /// the same set landed. Not an error condition; `commit_with_retry`
    /// returns it so the caller finalizes instead of committing again.
    AlreadyCommitted(i64),
    /// Spec 15 §4.3.1 rule 3: the base carries some of this set's segment ids
    /// under another operation — a concurrent publisher covered part of the
    /// set. The caller restarts at rule 1 with a fresh selection.
    SegmentOverlap(i64),
}

impl std::fmt::Display for RestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RestError::Http(m) => write!(f, "REST catalog HTTP error: {m}"),
            RestError::NotFound(m) => write!(f, "REST catalog object not found: {m}"),
            RestError::Denied(m) => write!(f, "REST catalog access denied: {m}"),
            RestError::AlreadyCommitted(id) => {
                write!(
                    f,
                    "REST catalog already carries this operation as snapshot {id}"
                )
            }
            RestError::SegmentOverlap(id) => {
                write!(
                    f,
                    "REST catalog snapshot {id} already carries some of this publication's segments"
                )
            }
            RestError::Conflict(m) => {
                write!(f, "REST catalog commit conflict (stale base): {m}")
            }
            RestError::CommitStateUnknown(m) => write!(f, "catalog commit outcome unknown: {m}"),
            RestError::CertifiedTarget(m) => {
                write!(f, "the table carries certified publications: {m}")
            }
            RestError::Decode(m) => write!(f, "REST catalog decode error: {m}"),
        }
    }
}

impl std::error::Error for RestError {}

impl RestCatalog {
    /// A catalog at `endpoint` whose requests carry a bearer token of `tokens`.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::Http`] when the HTTP client cannot be created.
    pub fn new(endpoint: &str, tokens: Box<dyn TokenProvider>) -> Result<Self, RestError> {
        Self::with_authorizer(endpoint, Arc::new(Bearer(tokens)))
    }

    /// A catalog whose requests `auth` authorizes: a bearer token or a
    /// request signature.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::Http`] when the HTTP client cannot be created.
    pub fn with_authorizer(
        endpoint: &str,
        auth: Arc<dyn RequestAuthorizer>,
    ) -> Result<Self, RestError> {
        Self::with_read_client(
            endpoint,
            auth,
            reqwest::blocking::Client::builder().redirect(same_origin_redirect_policy()),
            false,
        )
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn new_scoped(
        endpoint: &str,
        tokens: Box<dyn TokenProvider>,
    ) -> Result<Self, RestError> {
        Self::new_scoped_with(endpoint, Arc::new(Bearer(tokens)))
    }

    /// As [`Self::new_scoped`], authorized by `auth`.
    #[cfg(feature = "host-integration")]
    pub(crate) fn new_scoped_with(
        endpoint: &str,
        auth: Arc<dyn RequestAuthorizer>,
    ) -> Result<Self, RestError> {
        Self::with_read_client(
            endpoint,
            auth,
            reqwest::blocking::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_proxy(),
            true,
        )
    }

    fn with_read_client(
        endpoint: &str,
        auth: Arc<dyn RequestAuthorizer>,
        client: reqwest::blocking::ClientBuilder,
        scoped: bool,
    ) -> Result<Self, RestError> {
        Ok(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            auth,
            scoped,
            #[cfg(feature = "host-integration")]
            commit_client: Arc::default(),
            inner: client
                .timeout(CATALOG_REQUEST_TIMEOUT)
                .build()
                .map_err(|e| RestError::Http(e.to_string()))?,
            prefix: Arc::default(),
        })
    }

    #[cfg(feature = "host-integration")]
    pub(super) fn commit_client(&self) -> Result<&reqwest::blocking::Client, RestError> {
        self.commit_client
            .get_or_init(|| {
                let client = reqwest::blocking::Client::builder();
                let client = if self.scoped {
                    client.no_proxy()
                } else {
                    client
                };
                client
                    .timeout(CATALOG_REQUEST_TIMEOUT)
                    .retry(reqwest::retry::never())
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|e| e.to_string())
            })
            .as_ref()
            .map_err(|e| RestError::Http(e.clone()))
    }

    /// The table-route prefix every clone of this client uses now.
    pub(crate) fn current_prefix(&self) -> Option<String> {
        crate::lock::lock(&self.prefix).clone()
    }

    fn set_prefix(&self, prefix: Option<String>) {
        *crate::lock::lock(&self.prefix) = prefix;
    }

    /// Set the table-route prefix explicitly (normally stored automatically
    /// by `fetch_config` from the response's `overrides.prefix`).
    #[must_use]
    pub fn with_prefix(self, prefix: &str) -> Self {
        self.set_prefix(Some(prefix.to_string()));
        self
    }

    /// `GET /v1/{prefix}/namespaces/{ns}/tables/{table}` — loadTable
    /// (doc 03 §2). Namespace levels are URL-encoded and joined by %1F per
    /// the Iceberg REST spec; the table name is URL-encoded too. Uses the
    /// stored prefix when present.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::NotFound`] for a 404, [`RestError::Denied`] for a
    /// 401 or 403 on a scoped client, and [`RestError::Http`] for any other
    /// status that is not a success, or when the request cannot be built or
    /// sent. Returns the authorizer's error when it refuses the request, and
    /// [`RestError::Decode`] when the body is not a loadTable result.
    pub fn load_table(
        &self,
        namespace: &[&str],
        table: &str,
    ) -> Result<super::types::LoadTableResult, RestError> {
        let prefix = self.current_prefix();
        self.load_table_at_prefix(namespace, table, prefix.as_deref())
    }

    pub(crate) fn load_table_at_prefix(
        &self,
        namespace: &[&str],
        table: &str,
        prefix: Option<&str>,
    ) -> Result<super::types::LoadTableResult, RestError> {
        let _profile = crate::read_profile::Timer::new(|p| &mut p.catalog_ns);
        self.get_table_response(namespace, table, prefix)?
            .json()
            .map_err(|e| RestError::Decode(e.to_string()))
    }

    fn get_table_response(
        &self,
        namespace: &[&str],
        table: &str,
        prefix: Option<&str>,
    ) -> Result<reqwest::blocking::Response, RestError> {
        let url = table_url(&self.endpoint, namespace, table, prefix);
        let resp = authorized(&*self.auth, self.inner.get(&url))?
            .send()
            .map_err(|e| RestError::Http(e.to_string()))?;
        meter::record(CatalogCall::LoadTable);
        check_table_status(resp.status(), &url, self.scoped)?;
        Ok(resp)
    }

    /// The asynchronous client a batch of concurrent table lookups shares
    /// (`crate::catalog_batch`): the read policy of [`Self::new`], same-origin
    /// redirects and the same request timeout. Scoped imports use a separate client.
    #[cfg(feature = "host-integration")]
    pub(crate) fn batch_client() -> Result<reqwest::Client, RestError> {
        reqwest::Client::builder()
            .redirect(same_origin_redirect_policy())
            .timeout(CATALOG_REQUEST_TIMEOUT)
            .build()
            .map_err(|e| RestError::Http(e.to_string()))
    }

    /// IMPORT never enters the planning batch. Use the same transport
    /// restrictions as `new_scoped_with`, even for concurrently issued reads.
    #[cfg(feature = "host-integration")]
    pub(crate) fn import_client() -> Result<reqwest::Client, RestError> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .timeout(CATALOG_REQUEST_TIMEOUT)
            .build()
            .map_err(|e| RestError::Http(e.to_string()))
    }

    /// [`Self::load_table`] through the asynchronous `client`, so the lookups
    /// of one statement can be in flight together. The route, prefix,
    /// authorization, status mapping and request count are the blocking request's:
    /// one counted request per completed exchange.
    #[cfg(feature = "host-integration")]
    pub(crate) async fn load_table_async(
        &self,
        client: &reqwest::Client,
        namespace: &[&str],
        table: &str,
    ) -> Result<super::types::LoadTableResult, RestError> {
        let prefix = self.current_prefix();
        let url = table_url(&self.endpoint, namespace, table, prefix.as_deref());
        let resp = authorized_async(&*self.auth, client.get(&url))?
            .send()
            .await
            .map_err(|e| RestError::Http(e.to_string()))?;
        meter::record(CatalogCall::LoadTable);
        check_table_status(resp.status(), &url, self.scoped)?;
        resp.json()
            .await
            .map_err(|e| RestError::Decode(e.to_string()))
    }

    /// Whether this client reads through the scoped policy (no redirects, no
    /// retries, no proxy); such a client never joins a batch.
    #[cfg(feature = "host-integration")]
    pub(crate) fn is_scoped(&self) -> bool {
        self.scoped
    }

    /// `GET /v1/{prefix}/namespaces/{ns}/tables` — listTables in a namespace.
    /// Returns the table names (the `name` component of each identifier).
    /// Follows `next-page-token` to completion so paginated catalogs do not
    /// yield a silently partial listing.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::NotFound`] for a 404, [`RestError::Denied`] for a
    /// 401 or 403 on a scoped client, and [`RestError::Http`] for any other
    /// status that is not a success, or when a request cannot be built or sent.
    /// Returns the authorizer's error when it refuses a request. Returns
    /// [`RestError::Decode`] when a page does not decode, when a page token
    /// repeats, or when the listing runs past 1000 pages.
    pub fn list_tables(&self, namespace: &[&str]) -> Result<Vec<String>, RestError> {
        const MAX_PAGES: usize = 1000;
        #[derive(serde::Deserialize)]
        struct TableIdent {
            /// Present in REST responses; unread here because the caller
            /// already scoped the request to one namespace.
            #[serde(default)]
            #[allow(dead_code)]
            namespace: Vec<String>,
            name: String,
        }
        #[derive(serde::Deserialize)]
        struct ListTablesResponse {
            #[serde(default)]
            identifiers: Vec<TableIdent>,
            #[serde(default, rename = "next-page-token")]
            next_page_token: Option<String>,
        }

        let prefix = self.current_prefix();
        let ns = namespace
            .iter()
            .map(|c| urlencoding::encode(c))
            .collect::<Vec<_>>()
            .join("%1F");
        let base = format!(
            "{}/v1{}/namespaces/{ns}/tables",
            self.endpoint,
            prefix.as_ref().map_or_default(|p| format!("/{p}"))
        );
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_tokens = std::collections::HashSet::new();
        for page in 0..MAX_PAGES {
            let mut req = self.inner.get(&base);
            if let Some(tok) = &page_token {
                req = req.query(&[("page-token", tok)]);
            }
            let resp = authorized(&*self.auth, req)?
                .send()
                .map_err(|e| RestError::Http(e.to_string()))?;
            meter::record(CatalogCall::ListTables);
            check_table_status(resp.status(), &base, self.scoped)?;

            let body: ListTablesResponse =
                resp.json().map_err(|e| RestError::Decode(e.to_string()))?;
            out.extend(body.identifiers.into_iter().map(|i| i.name));
            match body.next_page_token {
                Some(next) if !next.is_empty() => {
                    // A token seen before means the catalog is cycling.
                    if !seen_tokens.insert(next.clone()) {
                        return Err(RestError::Decode(format!(
                            "listTables page token repeated after {page} pages"
                        )));
                    }
                    // Never return a silently partial listing.
                    if page + 1 == MAX_PAGES {
                        return Err(RestError::Decode(format!(
                            "listTables exceeded {MAX_PAGES} pages; refusing a partial listing"
                        )));
                    }
                    page_token = Some(next);
                }
                _ => break,
            }
        }
        Ok(out)
    }
}

#[cfg(feature = "host-integration")]
impl RestCatalog {
    /// `POST /v1/{prefix}/namespaces` — createNamespace; 409 (already
    /// exists) surfaces as Conflict so callers can upsert.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::Conflict`] for a 409 and [`RestError::Http`] for
    /// any other status that is not a success, or when the request cannot be
    /// built or sent. Returns the authorizer's error when it refuses the
    /// request.
    pub fn create_namespace(&self, namespace: &[&str]) -> Result<(), RestError> {
        let prefix = self.current_prefix();
        let ns_json = namespace
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(",");
        let url = format!(
            "{}/v1{}/namespaces",
            self.endpoint,
            prefix.as_ref().map_or_default(|p| format!("/{p}"))
        );
        let body = format!("{{\"namespace\": [{ns_json}]}}");
        let resp = authorized(
            &*self.auth,
            self.inner
                .post(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body),
        )?
        .send()
        .map_err(|e| RestError::Http(e.to_string()))?;
        let status = resp.status();
        if status == reqwest::StatusCode::CONFLICT {
            return Err(RestError::Conflict(format!(
                "POST {} -> {status}",
                redact_url(&url)
            )));
        }
        if !status.is_success() {
            return Err(RestError::Http(format!(
                "POST {} -> {status}",
                redact_url(&url)
            )));
        }
        Ok(())
    }

    /// `POST /v1/{prefix}/namespaces/{ns}/tables` — createTable with the
    /// schema (server assigns metadata location + uuid).
    ///
    /// # Errors
    ///
    /// Returns [`RestError::Conflict`] for a 409 and [`RestError::Http`] for
    /// any other status that is not a success, or when the request cannot be
    /// serialized, built or sent. Returns the authorizer's error when it
    /// refuses the request, and [`RestError::Decode`] when the body is not a
    /// loadTable result.
    pub fn create_table(
        &self,
        namespace: &[&str],
        table: &str,
        schema: &super::metadata::Schema,
    ) -> Result<super::types::LoadTableResult, RestError> {
        let prefix = self.current_prefix();
        let ns = namespace
            .iter()
            .map(|c| urlencoding::encode(c))
            .collect::<Vec<_>>()
            .join("%1F");
        let url = format!(
            "{}/v1{}/namespaces/{ns}/tables",
            self.endpoint,
            prefix.as_ref().map_or_default(|p| format!("/{p}"))
        );
        let payload = serde_json::json!({
            "name": table,
            "schema": schema,
            "properties": {},
        });
        let sent = authorized(
            &*self.auth,
            self.inner
                .post(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(serde_json::to_vec(&payload).map_err(|e| RestError::Http(e.to_string()))?),
        )?
        .send();
        // A table created by this instance: no backend uses an answer kept
        // before (spec 23 §4, "Table answers across statements").
        #[cfg(feature = "host-integration")]
        crate::reuse::table_answers::moved();
        let resp = sent.map_err(|e| RestError::Http(e.to_string()))?;
        let status = resp.status();
        // 409 (table already exists) surfaces as Conflict — typed, so the
        // create_remote caller reacts by error KIND, never by searching
        // messages for "409" (13-review #6)
        if status == reqwest::StatusCode::CONFLICT {
            return Err(RestError::Conflict(format!(
                "POST {} -> {status}",
                redact_url(&url)
            )));
        }
        if !status.is_success() {
            return Err(RestError::Http(format!(
                "POST {} -> {status}",
                redact_url(&url)
            )));
        }
        let text = resp.text().unwrap_or_default();
        serde_json::from_str(&text).map_err(|e| {
            RestError::Decode(format!(
                "createTable response: {e}; body starts: {:?}",
                text.chars().take(200).collect::<String>()
            ))
        })
    }
}

impl RestCatalog {
    /// `GET /v1/config` — server capabilities and config defaults/overrides.
    ///
    /// `warehouse` is optional per the REST spec but some profiles (e.g.
    /// Lakekeeper) require it — doc 03 §2: profile quirks are data, and the
    /// caller supplies the right value per profile.
    ///
    /// # Errors
    ///
    /// Returns [`RestError::Denied`] for a 401 or 403 on a scoped client and
    /// [`RestError::Http`] for any other status that is not a success, or when
    /// the request cannot be built or gets no answer within the request
    /// timeout. Returns the authorizer's error when it refuses the request, and
    /// [`RestError::Decode`] when the body is not a configuration object.
    pub fn fetch_config(&self, warehouse: Option<&str>) -> Result<CatalogConfig, RestError> {
        let _profile = crate::read_profile::Timer::new(|p| &mut p.catalog_ns);
        let mut url = format!("{}/v1/config", self.endpoint);
        if let Some(w) = warehouse {
            use std::fmt::Write as _;
            let _ = write!(url, "?warehouse={}", urlencoding::encode(w));
        }
        // Authorized once: a retried configuration request carries the same
        // headers, as it carried the same token.
        let probe = self.inner.get(&url).build().map_err(|e| {
            RestError::Http(format!("GET {}: {}", redact_url(&url), e.without_url()))
        })?;
        let added = added_headers(&*self.auth, probe.method(), probe.url(), &[])?;
        let resp = send_config(CATALOG_REQUEST_TIMEOUT, |remaining| {
            self.inner
                .get(&url)
                .headers(added.clone())
                .timeout(remaining)
                .send()
        })
        .map_err(|e| RestError::Http(format!("GET {}: {}", redact_url(&url), e.without_url())))?;
        meter::record(CatalogCall::Config);
        let status = resp.status();
        if self.scoped
            && (status == reqwest::StatusCode::UNAUTHORIZED
                || status == reqwest::StatusCode::FORBIDDEN)
        {
            // Bad or expired credentials on a scoped/import client are a
            // refusal, not a transport failure, so callers can map SQLSTATE 28000.
            return Err(RestError::Denied(format!(
                "GET {} -> {status}",
                redact_url(&url)
            )));
        }
        if !status.is_success() {
            return Err(RestError::Http(format!(
                "GET {} -> {status}",
                redact_url(&url)
            )));
        }
        let wire: ConfigWire = resp
            .json()
            .map_err(|e| RestError::Decode(e.without_url().to_string()))?;
        let cfg = CatalogConfig {
            defaults: wire.defaults,
            overrides: wire.overrides,
        };
        // The response is the route's authority: a prefix it does not name
        // is no longer the route, whatever the client used before.
        self.set_prefix(cfg.value("prefix").cloned());
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_poisoned_route_prefix_can_still_be_replaced() {
        let catalog =
            RestCatalog::new("http://127.0.0.1:9", Box::new(StaticToken("t".into()))).unwrap();
        crate::test_poison::poison(|| catalog.prefix.lock());
        let catalog = catalog.with_prefix("next");
        assert_eq!(catalog.current_prefix().as_deref(), Some("next"));
    }

    /// 13-review #6: credential-shaped URL parts never reach error
    /// messages — userinfo is stripped, query VALUES masked, scheme/host/
    /// path kept for diagnosis.
    #[test]
    fn redact_url_masks_userinfo_and_query_values() {
        assert_eq!(
            redact_url("https://user:secret@cat.example.com/v1/config"),
            "https://cat.example.com/v1/config"
        );
        assert_eq!(
            redact_url("http://cat.example.com/v1/config?warehouse=smoke&token=abc123"),
            "http://cat.example.com/v1/config?warehouse=***&token=***"
        );
        // bare query keys and plain URLs pass through
        assert_eq!(
            redact_url("http://cat.example.com/v1/config?flag"),
            "http://cat.example.com/v1/config?flag"
        );
        assert_eq!(
            redact_url("https://cat.example.com/v1/namespaces/ns/tables/t"),
            "https://cat.example.com/v1/namespaces/ns/tables/t"
        );
    }

    /// 13-review #6: a catalog redirect that crosses origins fails the
    /// request loudly instead of silently following (and sending the
    /// bearer token) elsewhere; same-origin hops still follow.
    #[test]
    fn cross_origin_redirects_are_refused() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let handle = std::thread::spawn(move || {
            // one request: 302 to a DIFFERENT origin (closed port)
            let rq = server.recv().unwrap();
            let resp = tiny_http::Response::empty(302);
            rq.respond(
                resp.with_header(
                    tiny_http::Header::from_bytes(
                        &b"Location"[..],
                        &b"http://127.0.0.1:9/v1/config"[..],
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
        });
        let client =
            RestCatalog::new(&format!("http://{addr}"), Box::new(StaticToken("t".into()))).unwrap();
        let err = client.fetch_config(None).unwrap_err();
        handle.join().unwrap();
        let msg = err.to_string();
        assert!(
            msg.contains("crosses origins") || msg.contains("redirect"),
            "cross-origin redirect must be refused loudly: {msg}"
        );
    }

    /// Both clients show the authorizer the method, URL and body of the
    /// request they send.
    #[cfg(feature = "host-integration")]
    #[test]
    fn both_clients_show_the_authorizer_the_whole_request() {
        struct Echo;
        impl RequestAuthorizer for Echo {
            fn headers(
                &self,
                request: &RequestView<'_>,
            ) -> Result<Vec<(reqwest::header::HeaderName, reqwest::header::HeaderValue)>, RestError>
            {
                let seen = format!(
                    "{} {} {}",
                    request.method,
                    request.url,
                    String::from_utf8_lossy(request.body)
                );
                Ok(vec![(
                    reqwest::header::HeaderName::from_static("x-seen"),
                    reqwest::header::HeaderValue::from_str(&seen).unwrap(),
                )])
            }
        }
        const URL: &str = "http://catalog.test/v1/x?a=1";
        const SEEN: &str = "POST http://catalog.test/v1/x?a=1 body";
        let blocking = authorized(
            &Echo,
            reqwest::blocking::Client::new().post(URL).body("body"),
        )
        .unwrap()
        .build()
        .unwrap();
        assert_eq!(blocking.headers()["x-seen"], SEEN);
        let asynchronous = authorized_async(&Echo, reqwest::Client::new().post(URL).body("body"))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(asynchronous.headers()["x-seen"], SEEN);
    }

    /// The bearer header is hidden from debug output, and an authorizer's
    /// header takes the place of one the request already had: an endpoint
    /// with a user name sends the bearer token alone.
    #[test]
    fn the_bearer_header_is_sensitive_and_replaces_another() {
        let client = reqwest::blocking::Client::new();
        let auth = Bearer(Box::new(StaticToken("tok-123".into())));
        let request = authorized(&auth, client.get("http://user:pass@catalog.test/v1/config"))
            .unwrap()
            .build()
            .unwrap();
        let sent: Vec<_> = request
            .headers()
            .get_all(reqwest::header::AUTHORIZATION)
            .iter()
            .collect();
        assert_eq!(sent, ["Bearer tok-123"]);
        assert!(sent[0].is_sensitive());

        // a request that does not build: the client's text, with the URL
        // for every site but the commit
        let refused = authorized(&auth, client.get("catalog.test:8181/v1/config")).unwrap_err();
        assert!(
            matches!(&refused, RestError::Http(text)
                if text == "builder error for url (catalog.test:8181/v1/config)"),
            "{refused}"
        );
        let refused =
            authorized_without_url(&auth, client.get("catalog.test:8181/v1/config")).unwrap_err();
        assert!(
            matches!(&refused, RestError::Http(text) if text == "builder error"),
            "{refused}"
        );

        // a token that is not header text
        let refused = authorized(
            &Bearer(Box::new(StaticToken("a\nb".into()))),
            client.get("http://catalog.test/v1/config"),
        )
        .unwrap_err();
        assert!(
            matches!(&refused, RestError::Http(text)
                if text == "token provider: the token is not header text"),
            "{refused}"
        );

        // a body that is not in memory
        let refused = authorized(
            &auth,
            client
                .post("http://catalog.test/v1/x")
                .body(reqwest::blocking::Body::new(std::io::Cursor::new(
                    b"body".to_vec(),
                ))),
        )
        .unwrap_err();
        assert!(
            matches!(&refused, RestError::Http(text)
                if text == "a request body that is not in memory cannot be authorized"),
            "{refused}"
        );
    }

    /// The asynchronous client replaces a header as the blocking one does.
    #[cfg(feature = "host-integration")]
    #[test]
    fn the_asynchronous_client_replaces_a_header_too() {
        let auth = Bearer(Box::new(StaticToken("tok-123".into())));
        let request = authorized_async(
            &auth,
            reqwest::Client::new().get("http://user:pass@catalog.test/v1/config"),
        )
        .unwrap()
        .build()
        .unwrap();
        let sent: Vec<_> = request
            .headers()
            .get_all(reqwest::header::AUTHORIZATION)
            .iter()
            .collect();
        assert_eq!(sent, ["Bearer tok-123"]);
        assert!(sent[0].is_sensitive());
    }

    /// Mock of `GET /v1/config` on an in-process server (doc 10 §1: no
    /// network at unit-test time). Asserts the client hits the spec path and
    /// sends the bearer token, then returns a canned config response.
    #[test]
    fn fetch_config_sends_auth_and_parses_response() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let path_seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let auth_seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));

        let server_thread = {
            let path_seen = std::sync::Arc::clone(&path_seen);
            let auth_seen = std::sync::Arc::clone(&auth_seen);
            std::thread::spawn(move || {
                let req = server.recv().unwrap();
                *path_seen.lock().unwrap() = req.url().to_string();
                for h in req.headers() {
                    if h.field
                        .as_str()
                        .to_string()
                        .eq_ignore_ascii_case("Authorization")
                    {
                        *auth_seen.lock().unwrap() = h.value.as_str().to_string();
                    }
                }
                let body = r#"{"defaults": {"s3.endpoint": "http://s3:9000"},
                                "overrides": {}}"#;
                let resp = tiny_http::Response::from_string(body).with_header(
                    tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                        .unwrap(),
                );
                let _ = req.respond(resp);
            })
        };

        let catalog = RestCatalog::new(
            &format!("http://{addr}"),
            Box::new(StaticToken("tok-123".into())),
        )
        .unwrap();
        let cfg = catalog.fetch_config(None).expect("fetch_config");

        server_thread.join().unwrap();
        assert_eq!(*path_seen.lock().unwrap(), "/v1/config", "spec path");
        assert_eq!(*auth_seen.lock().unwrap(), "Bearer tok-123", "auth header");
        assert_eq!(
            cfg.defaults.get("s3.endpoint").map(String::as_str),
            Some("http://s3:9000")
        );
    }

    /// Answers the config, table, list and pointer requests, in that order,
    /// and checks that no fifth request arrives.
    fn answer_the_four_calls(server: tiny_http::Server) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            for (url, body) in [
                (
                    "/v1/config?warehouse=wh",
                    r#"{"defaults": {}, "overrides": {}}"#,
                ),
                (
                    "/v1/namespaces/analytics/tables/events",
                    r#"{"metadata-location": "file:///tmp/00001.metadata.json"}"#,
                ),
                (
                    "/v1/namespaces/analytics/tables",
                    r#"{"identifiers": [{"namespace": ["analytics"], "name": "events"}]}"#,
                ),
                (
                    "/v1/namespaces/analytics/tables/events",
                    r#"{"metadata-location": "file:///tmp/00001.metadata.json"}"#,
                ),
            ] {
                let req = server
                    .recv_timeout(Duration::from_secs(4))
                    .unwrap()
                    .expect("one request per catalog call");
                assert_eq!(req.url(), url);
                let _ = req.respond(tiny_http::Response::from_string(body));
            }
            assert!(server
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .is_none());
        })
    }

    /// Spec 23 §2: every catalog request the reader issues is counted by
    /// purpose, so a claim about request counts can be reconciled with an
    /// independent wire recorder. Only a completed exchange counts: a
    /// request that never got a response did not reach the ledger. The
    /// ledger is process-global and tests run in parallel, so attribution
    /// uses this thread's capture.
    #[test]
    fn rest_calls_are_counted_in_the_request_ledger() {
        use crate::reuse::meter::RequestCounters;

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let responder = answer_the_four_calls(server);

        let catalog = RestCatalog::new(
            &format!("http://{addr}"),
            Box::new(StaticToken("tok-123".into())),
        )
        .unwrap();

        crate::reuse::meter::begin_capture();
        catalog.fetch_config(Some("wh")).expect("fetch_config");
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters {
                config: 1,
                ..RequestCounters::default()
            }
        );

        crate::reuse::meter::begin_capture();
        catalog
            .load_table(&["analytics"], "events")
            .expect("load_table");
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters {
                load_table: 1,
                ..RequestCounters::default()
            }
        );

        crate::reuse::meter::begin_capture();
        catalog.list_tables(&["analytics"]).expect("list_tables");
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters {
                list_tables: 1,
                ..RequestCounters::default()
            }
        );

        let scoped = ScopedCatalogReader::new(&format!("http://{addr}"), "tok-123".into()).unwrap();
        crate::reuse::meter::begin_capture();
        scoped
            .load_metadata_location(
                &["analytics"],
                "events",
                None,
                4096,
                Duration::from_secs(4),
                None,
            )
            .expect("scoped pointer");
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters {
                load_table: 1,
                ..RequestCounters::default()
            }
        );
        responder.join().unwrap();

        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead = closed.local_addr().unwrap();
        drop(closed);
        let catalog = RestCatalog::new(
            &format!("http://{dead}"),
            Box::new(StaticToken("tok-123".into())),
        )
        .unwrap();
        crate::reuse::meter::begin_capture();
        assert!(catalog.fetch_config(None).is_err());
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters::default()
        );
    }

    /// The ledger counts the requests the client sends, not the exchanges
    /// on the wire: a same-origin redirect the client follows is one
    /// request. A redirecting catalog therefore shows more on the wire than
    /// in the ledger (spec 23 §2 names this limit).
    #[test]
    fn a_followed_redirect_is_one_ledger_request() {
        use crate::reuse::meter::RequestCounters;

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let responder = std::thread::spawn(move || {
            // two exchanges on the wire for one client request
            let req = server.recv().unwrap();
            assert_eq!(req.url(), "/v1/config");
            let _ = req.respond(tiny_http::Response::empty(302).with_header(
                tiny_http::Header::from_bytes(&b"Location"[..], &b"/v1/config-moved"[..]).unwrap(),
            ));
            let req = server.recv().unwrap();
            assert_eq!(req.url(), "/v1/config-moved");
            let _ = req.respond(tiny_http::Response::from_string(
                r#"{"defaults": {}, "overrides": {}}"#,
            ));
        });

        let catalog = RestCatalog::new(
            &format!("http://{addr}"),
            Box::new(StaticToken("tok-123".into())),
        )
        .unwrap();
        crate::reuse::meter::begin_capture();
        catalog
            .fetch_config(None)
            .expect("follows a same-origin redirect");
        assert_eq!(
            crate::reuse::meter::end_capture(),
            RequestCounters {
                config: 1,
                ..RequestCounters::default()
            }
        );
        responder.join().unwrap();
    }

    /// Count actual connection attempts, with one address per resolution.
    struct ConfigResolver {
        lookups: std::sync::atomic::AtomicUsize,
        refused: std::net::SocketAddr,
        live: std::net::SocketAddr,
        refusals: usize,
    }

    impl reqwest::dns::Resolve for ConfigResolver {
        fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            use std::sync::atomic::Ordering::Relaxed;

            assert_eq!(name.as_str(), "catalog.test");
            let attempt = self.lookups.fetch_add(1, Relaxed);
            let addr = if attempt < self.refusals {
                self.refused
            } else {
                self.live
            };
            Box::pin(async move { Ok(Box::new(std::iter::once(addr)) as reqwest::dns::Addrs) })
        }
    }

    #[test]
    fn fetch_config_recovers_from_one_connection_refusal() {
        use std::sync::atomic::Ordering::Relaxed;

        for refusals in [1, 2] {
            let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
            let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let resolver = Arc::new(ConfigResolver {
                lookups: std::sync::atomic::AtomicUsize::new(0),
                refused: closed.local_addr().unwrap(),
                live: server.server_addr().to_ip().unwrap(),
                refusals,
            });
            drop(closed);
            let catalog = RestCatalog::with_read_client(
                "http://catalog.test",
                Arc::new(Bearer(Box::new(StaticToken("fixture-token".into())))),
                reqwest::blocking::Client::builder()
                    .no_proxy()
                    .dns_resolver(resolver.clone()),
                false,
            )
            .unwrap();
            let worker = std::thread::spawn(move || {
                if refusals == 2 {
                    assert!(server
                        .recv_timeout(Duration::from_millis(150))
                        .unwrap()
                        .is_none());
                    return;
                }
                let req = server
                    .recv_timeout(Duration::from_secs(3))
                    .unwrap()
                    .unwrap();
                assert_eq!(req.method(), &tiny_http::Method::Get);
                assert_eq!(req.url(), "/v1/config?warehouse=fixture%2Fwarehouse");
                assert!(req.headers().iter().any(|h| h.field.equiv("Authorization")
                    && h.value.as_str() == "Bearer fixture-token"));
                req.respond(tiny_http::Response::from_string(
                    r#"{"overrides":{"prefix":"site"}}"#,
                ))
                .unwrap();
            });

            let result = catalog.fetch_config(Some("fixture/warehouse"));
            worker.join().unwrap();
            assert_eq!(resolver.lookups.load(Relaxed), 2, "{result:?}");
            if refusals == 1 {
                assert_eq!(result.unwrap().overrides["prefix"], "site");
                assert_eq!(catalog.prefix.lock().unwrap().as_deref(), Some("site"));
            } else {
                let message = result.unwrap_err().to_string();
                assert!(message.contains("warehouse=***"), "{message}");
                assert!(!message.contains("fixture"), "{message}");
                assert!(catalog.prefix.lock().unwrap().is_none());
            }
        }
    }

    #[test]
    fn config_retry_uses_only_the_remaining_timeout() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/config", closed.local_addr().unwrap());
        drop(closed);
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .unwrap();
        let attempted = std::cell::RefCell::new(Vec::new());
        let send = |timeout| {
            attempted.borrow_mut().push(timeout);
            client.get(&url).timeout(Duration::from_secs(1)).send()
        };
        let budget = Duration::from_secs(3);
        assert!(send_config(budget, send).is_err());
        {
            let attempted = attempted.borrow();
            assert_eq!(attempted.len(), 2);
            assert_eq!(attempted[0], budget);
            assert!(attempted[1] < attempted[0] && !attempted[1].is_zero());
        }
        attempted.borrow_mut().clear();
        let budget = Duration::from_millis(5);
        assert!(send_config(budget, |timeout| {
            let response = send(timeout);
            std::thread::sleep(budget);
            response
        })
        .is_err());
        assert_eq!(*attempted.borrow(), [budget]);
    }

    #[test]
    fn config_request_does_not_retry_a_response_timeout() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/config", server.server_addr());
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .unwrap();
        let calls = std::cell::Cell::new(0);
        // The listener accepts TCP connections but supplies no HTTP headers.
        let result = send_config(Duration::from_millis(50), |timeout| {
            calls.set(calls.get() + 1);
            client.get(&url).timeout(timeout).send()
        });
        assert!(result.unwrap_err().is_timeout());
        assert_eq!(calls.get(), 1);
    }

    /// Warehouse parameter is appended and URL-encoded (Lakekeeper requires
    /// it; doc 03 §2 profile quirk handled by the caller).
    #[test]
    fn fetch_config_warehouse_param_appended_and_encoded() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let url_seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));

        let server_thread = {
            let url_seen = std::sync::Arc::clone(&url_seen);
            std::thread::spawn(move || {
                let req = server.recv().unwrap();
                *url_seen.lock().unwrap() = req.url().to_string();
                let resp = tiny_http::Response::from_string("{}");
                let _ = req.respond(resp);
            })
        };

        let catalog =
            RestCatalog::new(&format!("http://{addr}"), Box::new(StaticToken("t".into()))).unwrap();
        let cfg = catalog
            .fetch_config(Some("analytics/eu table"))
            .expect("fetch_config");
        server_thread.join().unwrap();
        assert_eq!(
            *url_seen.lock().unwrap(),
            "/v1/config?warehouse=analytics%2Feu%20table"
        );
        assert!(cfg.defaults.is_empty());
    }

    /// loadTable (doc 03 §2): GET /v1/{prefix}/namespaces/{ns}/tables/{tbl}
    /// with namespace levels joined by %1F and components URL-encoded; the
    /// catalog prefix comes from the config response (`fetch_config` stores it).
    #[test]
    fn load_table_builds_spec_path_and_parses_result() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let url_seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));

        let server_thread = {
            let url_seen = std::sync::Arc::clone(&url_seen);
            std::thread::spawn(move || {
                let req = server.recv().unwrap();
                *url_seen.lock().unwrap() = req.url().to_string();
                let body = r#"{
                    "metadata-location": "s3://warehouse/analytics/events/metadata/00001-abc.metadata.json",
                    "config": {"s3.endpoint": "http://s3:9000"}
                }"#;
                let resp = tiny_http::Response::from_string(body).with_header(
                    tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                        .unwrap(),
                );
                let _ = req.respond(resp);
            })
        };

        let catalog =
            RestCatalog::new(&format!("http://{addr}"), Box::new(StaticToken("t".into())))
                .unwrap()
                .with_prefix("01a1f4b1-b095-7361");
        let lt = catalog
            .load_table(&["analytics", "eu"], "events 2026")
            .expect("load_table");

        server_thread.join().unwrap();
        assert_eq!(
            *url_seen.lock().unwrap(),
            "/v1/01a1f4b1-b095-7361/namespaces/analytics%1Feu/tables/events%202026"
        );
        assert_eq!(
            lt.metadata_location,
            "s3://warehouse/analytics/events/metadata/00001-abc.metadata.json"
        );
        assert_eq!(
            lt.config.get("s3.endpoint").map(String::as_str),
            Some("http://s3:9000")
        );
    }

    /// A remote-dropped table (404, doc 03 §5) is a distinct error so the
    /// caller can mark the rel invalid instead of surfacing a generic error.
    #[test]
    fn load_table_404_is_not_found() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_thread = std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let resp = tiny_http::Response::from_string(
                r#"{"error": {"message": "table not found", "type": "NoSuchTableException"}}"#,
            )
            .with_status_code(404);
            let _ = req.respond(resp);
        });

        let catalog =
            RestCatalog::new(&format!("http://{addr}"), Box::new(StaticToken("t".into()))).unwrap();
        let err = catalog.load_table(&["ns"], "gone").unwrap_err();
        server_thread.join().unwrap();
        assert!(matches!(err, RestError::NotFound(_)), "{err}");
    }

    #[test]
    fn scoped_load_distinguishes_missing_table_from_unavailable_publication() {
        for status in [404, 500] {
            let fixture = tiny_http::Server::http("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", fixture.server_addr().to_ip().unwrap());
            let worker = std::thread::spawn(move || {
                let request = fixture
                    .recv_timeout(Duration::from_secs(2))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.url(), "/v1/namespaces/ns/tables/events");
                let response = tiny_http::Response::from_string(
                    r#"{"metadata-location":"s3://warehouse/events/metadata/md.json"}"#,
                )
                .with_status_code(status);
                request.respond(response).unwrap();
            });

            let catalog = ScopedCatalogReader::new(&endpoint, "test".into()).unwrap();
            let error = catalog
                .load_metadata_location(&["ns"], "events", None, 256, Duration::from_secs(2), None)
                .unwrap_err();
            worker.join().unwrap();
            match (status, error) {
                (404, RestError::NotFound(_)) | (500, RestError::Http(_)) => {}
                (status, other) => panic!("unexpected error for {status}: {other}"),
            }
        }
    }

    #[test]
    fn scoped_metadata_pointer_caps_declared_and_streamed_responses() {
        use std::io::Cursor;

        for known_length in [true, false] {
            let fixture = tiny_http::Server::http("127.0.0.1:0").unwrap();
            let endpoint = format!("http://{}", fixture.server_addr().to_ip().unwrap());
            let worker = std::thread::spawn(move || {
                let request = fixture.recv().unwrap();
                assert_eq!(request.url(), "/v1/fixed/namespaces/ns/tables/events");
                let body = format!(
                    r#"{{"metadata-location":"s3://warehouse/events/metadata/md.json","metadata":"{}"}}"#,
                    "x".repeat(2048)
                );
                let len = known_length.then_some(body.len());
                let _ = request.respond(tiny_http::Response::new(
                    200.into(),
                    vec![],
                    Cursor::new(body),
                    len,
                    None,
                ));
            });

            let catalog = ScopedCatalogReader::new(&endpoint, "test".into()).unwrap();
            let error = catalog
                .load_metadata_location(
                    &["ns"],
                    "events",
                    Some("fixed"),
                    256,
                    Duration::from_secs(2),
                    None,
                )
                .unwrap_err();
            assert!(
                matches!(error, RestError::Decode(ref reason) if reason.contains("size limit"))
            );
            worker.join().unwrap();
        }
    }

    #[test]
    fn scoped_metadata_pointer_deadline_covers_the_body() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (finished, completed) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut headers = [0u8; 2048];
            assert!(stream.read(&mut headers).unwrap() > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 60\r\n\r\n{\"metadata-location\":")
                .unwrap();
            assert!(completed.recv_timeout(Duration::from_secs(3)).is_ok());
        });

        let catalog = ScopedCatalogReader::new(&endpoint, "test".into()).unwrap();
        let error = catalog
            .load_metadata_location(
                &["ns"],
                "events",
                None,
                256,
                Duration::from_millis(250),
                None,
            )
            .unwrap_err();
        finished.send(()).unwrap();
        assert!(matches!(error, RestError::Http(ref reason) if reason.contains("deadline")));
        worker.join().unwrap();
    }

    /// Non-2xx responses surface as Http errors with the status code.
    #[test]
    fn fetch_config_surfaces_http_status() {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_string();
        let server_thread = std::thread::spawn(move || {
            let req = server.recv().unwrap();
            let resp = tiny_http::Response::from_string("not found").with_status_code(404);
            req.respond(resp).unwrap();
            assert!(server
                .recv_timeout(Duration::from_millis(150))
                .unwrap()
                .is_none());
        });

        let catalog =
            RestCatalog::new(&format!("http://{addr}"), Box::new(StaticToken("t".into()))).unwrap();
        let err = catalog.fetch_config(None).unwrap_err();
        server_thread.join().unwrap();
        assert!(
            matches!(err, RestError::Http(ref m) if m.contains("404")),
            "{err}"
        );
    }

    /// Trailing slashes on the endpoint don't produce `//v1/config`.
    #[test]
    fn endpoint_trailing_slash_normalized() {
        let catalog =
            RestCatalog::new("http://example.com/", Box::new(StaticToken("t".into()))).unwrap();
        assert_eq!(catalog.endpoint, "http://example.com");
        let url = format!("{}/v1/config", catalog.endpoint);
        assert!(!url.contains("com//v1"), "no doubled slash: {url}");
    }
}
