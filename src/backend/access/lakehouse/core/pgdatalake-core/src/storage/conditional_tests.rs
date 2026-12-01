use std::time::Duration;

use object_store::{Error, GetOptions, GetRange};
use tiny_http::{Header, Method, Response, Server};

use super::{runtime, Location, S3Options, StorageIo};

const CASES: [(&str, u16, Option<&str>, &str); 6] = [
    ("If-None-Match", 304, None, ""),
    ("If-None-Match", 206, Some("bytes 0-0/8"), "a"),
    ("If-None-Match", 403, None, ""),
    ("If-Match", 412, None, ""),
    ("If-None-Match", 200, None, "abcdefgh"),
    ("If-None-Match", 206, Some("bytes 1-1/8"), "b"),
];

#[test]
fn scoped_conditional_range_classifies_wire_outcomes() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let responder = std::thread::spawn(move || {
        for (condition, status, content_range, body) in CASES {
            let request = server
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .expect("one signed range GET for each probe");
            assert_eq!(request.method(), &Method::Get);
            assert_eq!(request.url(), "/fixture/table/data.parquet");
            let header = |name: &'static str| {
                request
                    .headers()
                    .iter()
                    .find(|h| h.field.equiv(name))
                    .map(|h| h.value.as_str())
            };
            assert_eq!(header("Range"), Some("bytes=0-0"));
            assert_eq!(header(condition), Some("\"old\""));
            let authorization = header("Authorization").expect("signed request");
            assert!(authorization.contains("Credential=read-fixture/"));
            let (signed, _) = authorization
                .split_once("SignedHeaders=")
                .unwrap()
                .1
                .split_once(',')
                .unwrap();
            let signed_header = condition.to_ascii_lowercase();
            assert!(signed.split(';').any(|name| name == signed_header));
            assert!(signed.split(';').any(|name| name == "range"));

            let mut response = Response::from_string(body).with_status_code(status);
            let validator = if status == 304 {
                "\"old\""
            } else {
                "\"current\""
            };
            for (name, value) in [
                ("ETag", validator),
                ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
            ] {
                response.add_header(Header::from_bytes(name, value).unwrap());
            }
            if let Some(value) = content_range {
                response.add_header(Header::from_bytes("Content-Range", value).unwrap());
            }
            request.respond(response).unwrap();
        }
        assert!(server
            .recv_timeout(Duration::from_millis(100))
            .unwrap()
            .is_none());
    });

    let location = Location::S3 {
        bucket: "fixture".into(),
        key: "table/data.parquet".into(),
    };
    let s3 = S3Options {
        endpoint: Some(endpoint),
        region: Some("us-east-1".into()),
        access_key_id: Some("read-fixture".into()),
        secret_access_key: Some("fixture-secret".into()),
        path_style: true,
    };
    let key = StorageIo::full_path("table/data.parquet");
    for (condition, status, content_range, _) in CASES {
        let io = StorageIo::open_bound_s3(&location, &s3).unwrap();
        let mut options = GetOptions {
            range: Some(GetRange::Bounded(0..1)),
            ..Default::default()
        };
        if condition == "If-Match" {
            options.if_match = Some("\"old\"".into());
        } else {
            options.if_none_match = Some("\"old\"".into());
        }
        let result = runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(4), io.store.get_opts(&key, options))
                .await
                .expect("fixture responds within the deadline")
        });
        match (status, content_range, result) {
            (304, _, Err(Error::NotModified { .. }))
            | (403, _, Err(Error::PermissionDenied { .. }))
            | (412, _, Err(Error::Precondition { .. }))
            | (200, None, Err(Error::Generic { .. }))
            | (206, Some("bytes 1-1/8"), Err(Error::Generic { .. })) => {}
            (206, Some("bytes 0-0/8"), Ok(result)) => {
                assert_eq!(result.range, 0..1);
                assert_eq!(result.meta.size, 8);
                assert_eq!(result.meta.e_tag.as_deref(), Some("\"current\""));
                assert_eq!(runtime().block_on(result.bytes()).unwrap(), b"a"[..]);
            }
            (status, _, result) => {
                panic!("unexpected response classification for {status}: {result:?}")
            }
        }
    }
    responder.join().unwrap();
}
