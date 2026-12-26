//! The credential a catalog client is opened with (module 09).
//!
//! Every entry point that opens a catalog takes one credential string. For
//! most catalogs it is a bearer token, sent as it is. A catalog behind AWS
//! takes a signature instead, so the caller that wants one sends a signing
//! credential in the same string: the lead byte `0x01`, which no header value
//! and so no usable bearer token can hold, the word `sigv4`, then region,
//! service, access key, secret key and session token, each after one more
//! such byte. PostgreSQL builds that string from a server's and a user
//! mapping's options (`lakehouse_catalog_credential` in `fdw.c`). A user
//! could type one as a token, so PostgreSQL refuses an ASCII control character in
//! every token it takes (`lakehouse_check_bearer_token`): this module trusts
//! its caller for that and does not check where the string came from.
//!
//! The string is as secret as a token and is treated as one: it is part of
//! the keys a client is kept under, so two mappings never share a client,
//! and no error names any part of it.

use std::sync::Arc;

use super::rest::{Bearer, RequestAuthorizer, RestError, StaticToken};
use super::sigv4::{SigV4, SigV4Credentials};

/// The byte that starts a credential that is not a bearer token and
/// separates its fields.
pub const FIELD: char = '\u{1}';

const SIGV4: &str = "sigv4";

/// A signing credential as one string. `None` where a part cannot be
/// carried: an empty region, service, access key or secret key, or the
/// field byte inside any part.
#[must_use]
pub fn sigv4(
    region: &str,
    service: &str,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: Option<&str>,
) -> Option<String> {
    let session_token = session_token.unwrap_or("");
    let parts = [
        region,
        service,
        access_key_id,
        secret_access_key,
        session_token,
    ];
    if parts.iter().any(|part| part.contains(FIELD))
        || parts[..4].iter().any(|part| part.is_empty())
    {
        return None;
    }
    let mut credential = format!("{FIELD}{SIGV4}");
    for part in parts {
        credential.push(FIELD);
        credential.push_str(part);
    }
    Some(credential)
}

/// What authorizes the requests of a client opened with `credential`.
///
/// # Errors
/// A string that starts with the field byte and is not a complete signing
/// credential. It is never sent as a bearer token.
pub fn authorizer(credential: &str) -> Result<Arc<dyn RequestAuthorizer>, RestError> {
    let Some(rest) = credential.strip_prefix(FIELD) else {
        return Ok(Arc::new(Bearer(Box::new(StaticToken(
            credential.to_string(),
        )))));
    };
    let malformed = || RestError::Http("the catalog credential is malformed".to_string());
    let parts: Vec<&str> = rest.split(FIELD).collect();
    let [kind, region, service, access_key_id, secret_access_key, session_token] = parts[..] else {
        return Err(malformed());
    };
    if kind != SIGV4
        || [region, service, access_key_id, secret_access_key]
            .iter()
            .any(|part| part.is_empty())
    {
        return Err(malformed());
    }
    Ok(Arc::new(SigV4::new(
        SigV4Credentials {
            access_key_id: access_key_id.to_string(),
            secret_access_key: secret_access_key.to_string(),
            session_token: (!session_token.is_empty()).then(|| session_token.to_string()),
        },
        region,
        service,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::rest::RequestView;

    fn headers(credential: &str) -> Vec<(String, String)> {
        let url =
            reqwest::Url::parse("https://glue.us-east-1.amazonaws.com/iceberg/v1/config").unwrap();
        authorizer(credential)
            .unwrap()
            .headers(&RequestView {
                method: "GET",
                url: &url,
                body: b"",
            })
            .unwrap()
            .into_iter()
            .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_string()))
            .collect()
    }

    fn header<'a>(headers: &'a [(String, String)], name: &str) -> Vec<&'a str> {
        headers
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
            .collect()
    }

    #[test]
    fn a_plain_string_is_a_bearer_token() {
        for token in ["tok-123", "", "sigv4", "a b"] {
            assert_eq!(
                headers(token),
                [("authorization".to_string(), format!("Bearer {token}"))]
            );
        }
    }

    #[test]
    fn a_signing_credential_signs_for_its_region_and_service() {
        let credential = sigv4("eu-west-3", "glue", "AKIDEXAMPLE", "secret", None).unwrap();
        let sent = headers(&credential);
        let authorization = header(&sent, "authorization");
        assert_eq!(authorization.len(), 1);
        assert!(
            authorization[0].starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"),
            "{authorization:?}"
        );
        assert!(
            authorization[0].contains("/eu-west-3/glue/aws4_request, "),
            "{authorization:?}"
        );
        assert_eq!(header(&sent, "x-amz-date").len(), 1);
        assert_eq!(header(&sent, "x-amz-security-token"), [] as [&str; 0]);
        // nothing of it goes out as a bearer token
        assert!(sent.iter().all(|(_, value)| !value.contains("secret")));
    }

    #[test]
    fn a_session_token_is_sent_and_an_empty_one_is_none() {
        let with = sigv4("r", "s3tables", "k", "s", Some("session")).unwrap();
        assert_eq!(header(&headers(&with), "x-amz-security-token"), ["session"]);
        assert_eq!(
            sigv4("r", "s", "k", "s", Some("")),
            sigv4("r", "s", "k", "s", None)
        );
    }

    #[test]
    fn a_part_that_cannot_be_carried_makes_no_credential() {
        assert!(sigv4("", "glue", "k", "s", None).is_none());
        assert!(sigv4("r", "", "k", "s", None).is_none());
        assert!(sigv4("r", "glue", "", "s", None).is_none());
        assert!(sigv4("r", "glue", "k", "", None).is_none());
        for i in 0..5 {
            let mut parts = ["r", "glue", "k", "s", "t"];
            let bad = format!("x{FIELD}y");
            parts[i] = &bad;
            assert!(
                sigv4(parts[0], parts[1], parts[2], parts[3], Some(parts[4])).is_none(),
                "part {i}"
            );
        }
    }

    // A string that starts as a credential and is not one is refused; it is
    // never sent as a bearer token, and the error holds none of it.
    #[test]
    fn a_malformed_credential_is_refused_and_not_sent() {
        let f = FIELD;
        for credential in [
            format!("{f}"),
            format!("{f}sigv4"),
            format!("{f}sigv4{f}r{f}glue{f}k{f}hunter2"),
            format!("{f}sigv4{f}r{f}glue{f}k{f}hunter2{f}t{f}more"),
            format!("{f}sigv4{f}{f}glue{f}k{f}hunter2{f}"),
            format!("{f}sigv4{f}r{f}{f}k{f}hunter2{f}"),
            format!("{f}sigv4{f}r{f}glue{f}{f}hunter2{f}"),
            format!("{f}sigv4{f}r{f}glue{f}k{f}{f}hunter2"),
            format!("{f}other{f}r{f}glue{f}k{f}hunter2{f}"),
            format!("{f}SIGV4{f}r{f}glue{f}k{f}hunter2{f}"),
        ] {
            let Err(error) = authorizer(&credential) else {
                panic!("accepted {credential:?}");
            };
            assert!(!error.to_string().contains("hunter2"), "{error}");
        }
    }
}
