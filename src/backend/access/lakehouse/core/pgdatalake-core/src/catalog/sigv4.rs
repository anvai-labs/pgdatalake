//! AWS Signature Version 4 for catalog requests (module 09b, the AWS Glue
//! Iceberg REST profile).
//!
//! A catalog behind AWS takes no bearer token: each request carries a
//! signature over its method, path, query, a few headers and its body, made
//! with a key derived from the caller's secret for one day, region and
//! service. This module computes that signature and nothing else: it reads
//! no environment, no file and no instance metadata, and it refreshes
//! nothing. The caller hands it the credentials.

use std::time::{SystemTime, UNIX_EPOCH};

use reqwest::header::{HeaderName, HeaderValue, AUTHORIZATION};
use ring::{digest, hmac};

use super::rest::{RequestAuthorizer, RequestView, RestError};

/// The credentials a signature is made with. A temporary credential has a
/// session token, which is sent and signed as a header.
#[derive(Clone)]
pub struct SigV4Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

/// Signs each request for one region and one service (`glue` for the AWS
/// Glue Iceberg REST endpoint, `s3tables` for the S3 Tables one).
pub struct SigV4 {
    credentials: SigV4Credentials,
    region: String,
    service: String,
    now: Box<dyn Fn() -> SystemTime + Send + Sync>,
}

impl SigV4 {
    #[must_use]
    pub fn new(credentials: SigV4Credentials, region: &str, service: &str) -> Self {
        Self::at(credentials, region, service, SystemTime::now)
    }

    /// As [`Self::new`], reading the time from `now`.
    pub fn at(
        credentials: SigV4Credentials,
        region: &str,
        service: &str,
        now: impl Fn() -> SystemTime + Send + Sync + 'static,
    ) -> Self {
        Self {
            credentials,
            region: region.to_string(),
            service: service.to_string(),
            now: Box::new(now),
        }
    }
}

const AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-date");
const AMZ_SECURITY_TOKEN: HeaderName = HeaderName::from_static("x-amz-security-token");

impl RequestAuthorizer for SigV4 {
    fn headers(
        &self,
        request: &RequestView<'_>,
    ) -> Result<Vec<(HeaderName, HeaderValue)>, RestError> {
        let refused = |what: &str| RestError::Http(format!("request signature: {what}"));
        let seconds = (self.now)()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| refused("the clock is before 1970"))?
            .as_secs();
        let stamp = amz_date(seconds);
        let day = &stamp[..8];
        let host = host_header(request.url).ok_or_else(|| refused("the URL has no host"))?;

        // The headers that are signed, in the order of their names.
        let mut signed = vec![("host", host), ("x-amz-date", stamp.clone())];
        if let Some(token) = &self.credentials.session_token {
            signed.push(("x-amz-security-token", token.trim().to_string()));
        }
        let names = signed
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let mut canonical = format!(
            "{}\n{}\n{}\n",
            request.method,
            canonical_path(request.url.path()),
            canonical_query(request.url.query().unwrap_or(""))
        );
        for (name, value) in &signed {
            canonical.push_str(name);
            canonical.push(':');
            canonical.push_str(value);
            canonical.push('\n');
        }
        canonical.push('\n');
        canonical.push_str(&names);
        canonical.push('\n');
        canonical.push_str(&hex(digest::digest(&digest::SHA256, request.body).as_ref()));

        let scope = format!("{day}/{}/{}/aws4_request", self.region, self.service);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hex(digest::digest(&digest::SHA256, canonical.as_bytes()).as_ref())
        );
        let mut key = mac(
            format!("AWS4{}", self.credentials.secret_access_key).as_bytes(),
            day,
        );
        for part in [self.region.as_str(), self.service.as_str(), "aws4_request"] {
            key = mac(&key, part);
        }
        let signature = hex(&mac(&key, &to_sign));

        let secret = |value: String, what: &str| {
            let mut value = HeaderValue::from_str(&value).map_err(|_| refused(what))?;
            value.set_sensitive(true);
            Ok::<_, RestError>(value)
        };
        let mut headers = vec![
            (
                AMZ_DATE,
                HeaderValue::from_str(&stamp).map_err(|_| refused("the date"))?,
            ),
            (
                AUTHORIZATION,
                secret(
                    format!(
                        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={names}, Signature={signature}",
                        self.credentials.access_key_id
                    ),
                    "the access key, region or service is not header text",
                )?,
            ),
        ];
        if let Some(token) = &self.credentials.session_token {
            headers.push((
                AMZ_SECURITY_TOKEN,
                secret(
                    token.trim().to_string(),
                    "the session token is not header text",
                )?,
            ));
        }
        Ok(headers)
    }
}

fn mac(key: &[u8], message: &str) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), message.as_bytes())
        .as_ref()
        .to_vec()
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// The `Host` header the HTTP client sends for `url`: the port only when it
/// is not the scheme's own.
fn host_header(url: &reqwest::Url) -> Option<String> {
    let host = url.host_str()?;
    Some(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

/// The path as it is signed for every service but S3: the path as sent,
/// percent-encoded once more, so a `%` of the sent path becomes `%25`.
fn canonical_path(sent: &str) -> String {
    if sent.is_empty() {
        return "/".into();
    }
    let mut out = String::with_capacity(sent.len());
    for byte in sent.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// The query as it is signed: its pairs as sent, in the order of their
/// names and then their values, each with an `=`.
fn canonical_query(sent: &str) -> String {
    let mut pairs: Vec<(&str, &str)> = sent
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .collect();
    pairs.sort_unstable();
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// `YYYYMMDDTHHMMSSZ` for a count of seconds since 1970, in UTC.
fn amz_date(seconds: u64) -> String {
    let days = seconds / 86_400;
    let rest = seconds % 86_400;
    // Days to a civil date (Howard Hinnant's algorithm), for dates from 1970.
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    // 2015-08-30T12:36:00Z, the instant of the examples AWS publishes.
    const EXAMPLE: u64 = 1_440_938_160;

    fn signer(service: &str, token: Option<&str>, seconds: u64) -> SigV4 {
        SigV4::at(
            SigV4Credentials {
                access_key_id: "AKIDEXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".into(),
                session_token: token.map(str::to_string),
            },
            "us-east-1",
            service,
            move || UNIX_EPOCH + Duration::from_secs(seconds),
        )
    }

    fn authorization(signer: &SigV4, method: &str, url: &str, body: &[u8]) -> String {
        let url = reqwest::Url::parse(url).unwrap();
        signer
            .headers(&RequestView {
                method,
                url: &url,
                body,
            })
            .unwrap()
            .into_iter()
            .find(|(name, _)| name == AUTHORIZATION)
            .map(|(_, value)| value.to_str().unwrap().to_string())
            .unwrap()
    }

    #[test]
    fn dates_are_utc_calendar_dates() {
        assert_eq!(amz_date(0), "19700101T000000Z");
        assert_eq!(amz_date(EXAMPLE), "20150830T123600Z");
        // a leap day, the day after it, and a year's last second
        assert_eq!(amz_date(1_709_164_800), "20240229T000000Z");
        assert_eq!(amz_date(1_709_251_200), "20240301T000000Z");
        assert_eq!(amz_date(1_798_761_599), "20261231T235959Z");
        // a century year that is not a leap year
        assert_eq!(amz_date(4_107_542_400), "21000301T000000Z");
    }

    // The signing key AWS publishes for this secret, day, region and service
    // ("Examples of how to derive a signing key for Signature Version 4").
    #[test]
    fn the_signing_key_is_the_published_one() {
        let mut key = mac(b"AWS4wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "20150830");
        for part in ["us-east-1", "iam", "aws4_request"] {
            key = mac(&key, part);
        }
        assert_eq!(
            hex(&key),
            "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
        );
    }

    // `get-vanilla` and `post-vanilla` of the AWS Signature Version 4 test
    // suite: service `service`, host `example.amazonaws.com`, no body.
    #[test]
    fn the_test_suite_vanilla_requests_sign_as_published() {
        let signer = signer("service", None, EXAMPLE);
        assert_eq!(
            authorization(&signer, "GET", "https://example.amazonaws.com/", b""),
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
        assert_eq!(
            authorization(&signer, "POST", "https://example.amazonaws.com/", b""),
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"
        );
    }

    // Three requests of the shapes this client sends, signed by botocore
    // 1.41.5 (`SigV4Auth`) with the same key and instant: a session token, a
    // body under a path with an encoded separator, and a port with a query
    // out of order.
    #[test]
    fn catalog_requests_sign_as_botocore_signs_them() {
        const GLUE: &str = "https://glue.us-east-1.amazonaws.com/iceberg/v1";
        let scope = "Credential=AKIDEXAMPLE/20150830/us-east-1/glue/aws4_request";
        let temporary = signer("glue", Some("session-token"), EXAMPLE);
        assert_eq!(
            authorization(
                &temporary,
                "GET",
                &format!("{GLUE}/config?warehouse=123456789012"),
                b""
            ),
            format!(
                "AWS4-HMAC-SHA256 {scope}, SignedHeaders=host;x-amz-date;x-amz-security-token, \
                 Signature=549e0dd5d3648d1cb1ed1873bb0b5e8e9248189e4102ae4e7f6a161eec84cda3"
            )
        );
        assert_eq!(
            authorization(
                &temporary,
                "POST",
                &format!("{GLUE}/catalogs/123456789012/namespaces/a%1Fb/tables/t"),
                br#"{"name":"t"}"#
            ),
            format!(
                "AWS4-HMAC-SHA256 {scope}, SignedHeaders=host;x-amz-date;x-amz-security-token, \
                 Signature=399c7ce4cb23428279d8479371dcfa51016bd2699cdc9fd5f59ab65b6dfec6cf"
            )
        );
        assert_eq!(
            authorization(
                &signer("glue", None, EXAMPLE),
                "GET",
                "http://127.0.0.1:8181/iceberg/v1/catalogs/c/namespaces/n/tables?page-token=b&a=1",
                b""
            ),
            format!(
                "AWS4-HMAC-SHA256 {scope}, SignedHeaders=host;x-amz-date, \
                 Signature=5998383ad1fcc8cc0f0a89e997e6be22da33617f656ba52e07d2ad9b5f0cbee3"
            )
        );
    }

    #[test]
    fn the_path_is_encoded_once_more_and_the_query_is_sorted() {
        assert_eq!(canonical_path(""), "/");
        assert_eq!(
            canonical_path("/iceberg/v1/catalogs/123%3Ab/namespaces/a%1Fb/tables/t-1_~."),
            "/iceberg/v1/catalogs/123%253Ab/namespaces/a%251Fb/tables/t-1_~."
        );
        assert_eq!(canonical_query(""), "");
        assert_eq!(
            canonical_query("warehouse=123&b=2&a=1&flag"),
            "a=1&b=2&flag=&warehouse=123"
        );
        assert_eq!(canonical_query("a=2&a=1&A=3"), "A=3&a=1&a=2");
    }

    #[test]
    fn a_session_token_is_sent_and_signed() {
        let url =
            reqwest::Url::parse("https://glue.us-east-1.amazonaws.com/iceberg/v1/config").unwrap();
        let view = RequestView {
            method: "GET",
            url: &url,
            body: b"",
        };
        let plain = signer("glue", None, EXAMPLE).headers(&view).unwrap();
        let temporary = signer("glue", Some("token"), EXAMPLE)
            .headers(&view)
            .unwrap();
        assert_eq!(plain.len(), 2);
        assert_eq!(temporary.len(), 3);
        assert_eq!(temporary[2].0, AMZ_SECURITY_TOKEN);
        assert_eq!(temporary[2].1, "token");
        assert!(temporary[2].1.is_sensitive() && temporary[1].1.is_sensitive());
        let text = temporary[1].1.to_str().unwrap();
        assert!(
            text.contains("SignedHeaders=host;x-amz-date;x-amz-security-token,"),
            "{text}"
        );
        assert_ne!(plain[1].1, temporary[1].1);
    }

    // What reaches the origin is what was signed. The origin signs each
    // request again from the method, target, Host header and body it
    // received, and must arrive at the Authorization header it was sent.
    #[cfg(feature = "host-integration")]
    #[test]
    fn the_request_on_the_wire_is_the_one_that_was_signed() {
        use crate::catalog::rest::RestCatalog;

        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/iceberg", server.server_addr());
        let origin = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..5 {
                let mut request = server.recv().unwrap();
                let header = |name: &str| {
                    request
                        .headers()
                        .iter()
                        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
                        .map(|h| h.value.as_str().to_string())
                };
                let (host, date, sent, token) = (
                    header("host").unwrap(),
                    header("x-amz-date").unwrap(),
                    header("authorization").unwrap(),
                    header("x-amz-security-token"),
                );
                let mut body = Vec::new();
                request.as_reader().read_to_end(&mut body).unwrap();
                assert_eq!(date, "20150830T123600Z");
                assert_eq!(token.as_deref(), Some("session-token"));
                let again = authorization(
                    &signer("glue", Some("session-token"), EXAMPLE),
                    request.method().as_str(),
                    &format!("http://{host}{}", request.url()),
                    &body,
                );
                assert_eq!(sent, again, "{} {}", request.method(), request.url());
                seen.push(format!(
                    "{} {} {}",
                    request.method(),
                    request.url(),
                    body.len()
                ));
                // the first page of the listing names a second one
                let next = if request.url().ends_with("/tables") {
                    r#""p2""#
                } else {
                    "null"
                };
                let _ = request.respond(tiny_http::Response::from_string(format!(
                    r#"{{"defaults": {{}}, "overrides": {{}}, "identifiers": [], "next-page-token": {next}}}"#
                )));
            }
            seen
        });

        let catalog = RestCatalog::with_authorizer(
            &endpoint,
            std::sync::Arc::new(signer("glue", Some("session-token"), EXAMPLE)),
        )
        .unwrap();
        catalog.fetch_config(Some("123:bucket/a b")).unwrap();
        // the answers are not tables or namespaces: only the requests matter
        let _ = catalog.load_table(&["a", "b"], "t");
        let _ = catalog.list_tables(&["a", "b"]);
        let _ = catalog.create_namespace(&["a", "b"]);
        assert_eq!(
            origin.join().unwrap(),
            [
                "GET /iceberg/v1/config?warehouse=123%3Abucket%2Fa%20b 0",
                "GET /iceberg/v1/namespaces/a%1Fb/tables/t 0",
                "GET /iceberg/v1/namespaces/a%1Fb/tables 0",
                "GET /iceberg/v1/namespaces/a%1Fb/tables?page-token=p2 0",
                "POST /iceberg/v1/namespaces 24",
            ]
        );
    }

    #[test]
    fn a_port_that_is_not_the_scheme_s_own_is_signed() {
        let with = |url: &str| host_header(&reqwest::Url::parse(url).unwrap()).unwrap();
        assert_eq!(with("https://h.example/x"), "h.example");
        assert_eq!(with("https://h.example:443/x"), "h.example");
        assert_eq!(with("http://127.0.0.1:8181/x"), "127.0.0.1:8181");
    }
}
