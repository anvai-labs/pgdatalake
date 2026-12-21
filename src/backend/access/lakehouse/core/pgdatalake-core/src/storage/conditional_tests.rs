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

fn range_response(
    status: u16,
    content_range: Option<&str>,
    body: &str,
) -> Response<std::io::Cursor<Vec<u8>>> {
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
    response
}

fn open_bound_fixture(endpoint: String) -> StorageIo {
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
    StorageIo::open_bound_s3(&location, &s3).unwrap()
}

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

            request
                .respond(range_response(status, content_range, body))
                .unwrap();
        }
        assert!(server
            .recv_timeout(Duration::from_millis(100))
            .unwrap()
            .is_none());
    });

    let key = StorageIo::full_path("table/data.parquet");
    for (condition, status, content_range, _) in CASES {
        let io = open_bound_fixture(endpoint.clone());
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

#[test]
fn malformed_range_bodies_never_fill_the_block_cache() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let io = open_bound_fixture(format!("http://{}", server.server_addr()));
    let responder = std::thread::spawn(move || {
        for body in ["abcdefgh", "", "abcdefgh", "", "a"] {
            let request = server
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .expect("one origin fetch per attempted fill");
            assert_eq!(request.method(), &Method::Get);
            assert_eq!(request.url(), "/fixture/table/data.parquet");
            assert!(request
                .headers()
                .iter()
                .any(|h| h.field.equiv("Range") && h.value.as_str() == "bytes=0-0"));
            request
                .respond(range_response(206, Some("bytes 0-0/8"), body))
                .unwrap();
        }
    });

    let cache = crate::cache::BlockCache::new(64);
    let read = || cache.get_range(&io, "", "table/data.parquet", 0, 1);
    for message in [
        "exceeds its declared range",
        "ends before its declared range",
    ] {
        let result = read();
        assert!(
            matches!(&result, Err(super::StorageError::Decode(reason)) if reason.contains(message)),
            "{result:?}"
        );
        assert_eq!(cache.stats().3, 0);
    }
    // Funded reads must reject the same bad lengths at the headers.
    let owner = crate::published_reader::RangeAdmission::new(1, 1).unwrap();
    let io = io.with_cancellation(super::ReadCancellation::default().with_range_admission(&owner));
    let read = || cache.get_range(&io, "", "table/data.parquet", 0, 1);
    for _ in 0..2 {
        assert!(read().is_err());
        assert_eq!(owner.stats().active_requests, 0);
        assert_eq!(owner.stats().active_bytes, 0);
        assert_eq!(cache.stats().3, 0);
    }
    assert_eq!(read().unwrap(), b"a");
    assert_eq!(read().unwrap(), b"a");
    assert_eq!(cache.stats(), (1, 5, 1, 1, 1));
    assert_eq!(owner.stats().admitted, 3);
    assert_eq!(owner.stats().active_bytes, 0);
    responder.join().unwrap();
}

#[test]
fn local_range_returns_an_error_if_the_open_file_shrinks() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("data.parquet");
    std::fs::write(&file, b"abcd").unwrap();
    let store = object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    let path = object_store::path::Path::from("data.parquet");

    runtime().block_on(async {
        use object_store::ObjectStore;
        let range = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Bounded(0..4)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(range.range, 0..4);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(2)
            .unwrap();

        let result = tokio::time::timeout(Duration::from_secs(1), super::collect_range_body(range))
            .await
            .expect("an incomplete local range must return promptly");
        assert!(result.is_err(), "{result:?}");
    });
}

/// What a ranged read's response carries about the whole object (spec 23
/// §5): an S3 answer names the full length in `Content-Range` and sends its
/// `ETag`; a `file://` answer is the opened file's stat, with an `ETag` the
/// store builds from inode, mtime and length.
#[test]
fn ranged_read_returns_the_object_length_and_etag() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let io = open_bound_fixture(format!("http://{}", server.server_addr()));
    let responder = std::thread::spawn(move || {
        let request = server
            .recv_timeout(Duration::from_secs(4))
            .unwrap()
            .expect("one signed range GET");
        request
            .respond(range_response(206, Some("bytes 4-7/16"), "wxyz"))
            .unwrap();
    });
    let (bytes, meta) = io.get_range_with_meta("table/data.parquet", 4, 4).unwrap();
    assert_eq!(bytes, b"wxyz");
    assert_eq!(
        meta,
        super::ObjectMetadata {
            size: 16,
            e_tag: Some("\"current\"".into())
        }
    );
    responder.join().unwrap();

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.parquet"), b"0123456789abcdef").unwrap();
    let local = super::StorageIo::test_handle(
        Box::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
        "test-local-meta",
    );
    let (bytes, meta) = local.get_range_with_meta("data.parquet", 4, 4).unwrap();
    assert_eq!(bytes, b"4567");
    assert_eq!(meta.size, 16);
    let etag = meta.e_tag.expect("the local store builds an ETag");
    // `"<inode>-<mtime>-<length>"`: the length is the object's, in hex
    let parts: Vec<&str> = etag.trim_matches('"').split('-').collect();
    assert_eq!(parts.len(), 3, "{etag}");
    assert_eq!(parts[2], "10", "{etag}");
}

// The process high-water mark is only attributable in a fresh test process.
// Use a sparse object so the fixture itself never allocates a payload buffer.
#[cfg(target_os = "linux")]
#[test]
fn exact_parquet_body_fits_one_resident_file() {
    const CHILD: &str = "ANVAI_TEST_EXACT_BODY_CHILD";
    const SIZE: u64 = 32 << 20;
    if std::env::var_os(CHILD).is_none() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::conditional_tests::exact_parquet_body_fits_one_resident_file",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&result.stderr);
        assert!(
            result.status.success() && log.contains("peak growth"),
            "{log}"
        );
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::File::create_new(dir.path().join("part.parquet"))
        .unwrap()
        .set_len(SIZE)
        .unwrap();
    super::test_allow_local_stores();
    let io = StorageIo::open(
        &Location::Local {
            root: dir.path().display().to_string(),
        },
        None,
    )
    .unwrap();
    let high_water = || {
        std::fs::read_to_string("/proc/self/status")
            .unwrap()
            .lines()
            .find(|line| line.starts_with("VmHWM:"))
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    let initial = high_water();
    let bytes = io
        .get_parquet_bytes_exact("part.parquet", SIZE, None)
        .unwrap();
    assert_eq!(bytes.len() as u64, SIZE);
    let growth = high_water().saturating_sub(initial);
    eprintln!("peak growth {growth} KiB");
    // Allow half a file of headroom for runtime overhead, never a second file.
    assert!(growth < 48 * 1024);
}

#[test]
fn exact_parquet_body_requires_a_whole_response() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let io = open_bound_fixture(format!("http://{}", server.server_addr()));
    let responder = std::thread::spawn(move || {
        for (status, range) in [
            (200, None),
            (206, Some("bytes 0-7/9")),
            (200, Some("bytes 0-7/9")),
        ] {
            let req = server
                .recv_timeout(Duration::from_secs(4))
                .unwrap()
                .unwrap();
            assert_eq!(req.method(), &Method::Get);
            assert!(!req.headers().iter().any(|h| h.field.equiv("range")));
            req.respond(range_response(status, range, "abcdefgh"))
                .unwrap();
        }
    });
    let read = || io.get_parquet_bytes_exact("table/data.parquet", 8, None);
    assert_eq!(read().unwrap(), b"abcdefgh");
    let partial = read();
    let contradictory = read();
    responder.join().unwrap();
    for result in [partial, contradictory] {
        assert!(
            matches!(result, Err(super::StorageError::Precondition(_))),
            "{result:?}"
        );
    }
}

#[test]
fn range_parent_rejects_oversized_headers_before_body_and_releases_sibling() {
    use crate::published_reader::RangeAdmission;
    use std::io::Write;

    use super::StorageError;

    for (status, validate) in [
        (206, false),
        (206, true),
        (403, false),
        (412, false),
        (404, true),
    ] {
        let server = Server::http("127.0.0.1:0").unwrap();
        let owner = RangeAdmission::new(1, 1).unwrap();
        let io = open_bound_fixture(format!("http://{}", server.server_addr()))
            .with_cancellation(super::ReadCancellation::default().with_range_admission(&owner));
        let responder = std::thread::spawn(move || {
            let next = || {
                server
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap()
            };
            let mut stalled = next().into_writer();
            write!(
                stalled,
                "HTTP/1.1 {status} Response\r\nContent-Length: 8\r\nConnection: close\r\n"
            )
            .unwrap();
            if status == 206 {
                stalled
                    .write_all(
                        b"Content-Range: bytes 0-0/8\r\n\
                    ETag: \"current\"\r\nLast-Modified: Sat, 21 Nov 2026 14:00:00 GMT\r\n",
                    )
                    .unwrap();
            }
            stalled.write_all(b"\r\n").unwrap();
            stalled.flush().unwrap();
            // No body or EOF before the sibling gets the only permit.
            // The SDK still retries a transient status within that admission.
            if status == 403 {
                next().respond(range_response(503, None, "busy")).unwrap();
            }
            next()
                .respond(range_response(206, Some("bytes 1-1/8"), "b"))
                .unwrap();
            next().respond(range_response(304, None, "")).unwrap();
            drop(stalled);
        });
        runtime().block_on(async {
            tokio::time::timeout(Duration::from_secs(4), async {
                let key = "table/data.parquet";
                let error = if validate {
                    io.validate_async(key, "\"old\"").await.map(|_| ())
                } else if status == 412 {
                    io.checked_range(key, 0, 1, "\"old\"").await.map(|_| ())
                } else {
                    io.get_range_async(key, 0, 1).await.map(|_| ())
                }
                .unwrap_err();
                assert!(
                    matches!(
                        (status, &error),
                        (206, StorageError::Http(_))
                            | (403, StorageError::ReadDenied(_))
                            | (412, StorageError::Precondition(_))
                            | (404, StorageError::NotFound(_))
                    ),
                    "{status} {error:?}"
                );
                assert_eq!(owner.stats().active_requests, 0);
                assert_eq!(owner.stats().active_bytes, 0);
                assert_eq!(io.get_range_async(key, 1, 1).await.unwrap(), b"b");
                assert!(matches!(
                    io.validate_async(key, "\"old\"").await,
                    Ok(super::Validation::NotModified)
                ));
            })
            .await
            .expect("must release the grant without reading the stalled body");
        });
        responder.join().unwrap();
        assert_eq!(owner.stats().admitted, 3);
        assert_eq!(owner.stats().active_requests, 0);
    }
}

#[test]
fn range_parent_holds_slots_and_bytes_to_body_and_releases_on_cancel() {
    use super::{ReadCancellation, StorageError};
    use crate::published_reader::RangeAdmission;
    use futures_util::FutureExt;
    for (slots, bytes) in [(1, 16), (3, 4)] {
        let server = Server::http("127.0.0.1:0").unwrap();
        let owner = RangeAdmission::new(slots, bytes).unwrap();
        let handle = open_bound_fixture(format!("http://{}", server.server_addr()));
        let token = ReadCancellation::default();
        let first = handle
            .clone()
            .with_cancellation(token.clone().with_range_admission(&owner));
        let second =
            handle.with_cancellation(ReadCancellation::default().with_range_admission(&owner));
        let held = std::thread::spawn(move || first.get_range("table/data.parquet", 0, 4));
        let request = server
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(
            (owner.stats().active_requests, owner.stats().active_bytes),
            (1, 4)
        );
        // Exercise both request paths against the held provider without sleeps.
        runtime().block_on(async {
            assert!(second
                .get_range_async("table/data.parquet", 4, 4)
                .now_or_never()
                .is_none());
            assert!(second
                .validate_async("table/data.parquet", "\"old\"")
                .now_or_never()
                .is_none());
        });
        assert_eq!(owner.stats().admitted, 1);
        token.cancel();
        assert!(matches!(
            held.join().unwrap(),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(
            (owner.stats().active_requests, owner.stats().active_bytes),
            (0, 0)
        );
        drop(request);
        let responder = std::thread::spawn(move || {
            let next = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            next.respond(range_response(206, Some("bytes 4-7/16"), "wxyz"))
                .unwrap();
        });
        assert_eq!(
            second.get_range("table/data.parquet", 4, 4).unwrap(),
            b"wxyz"
        );
        responder.join().unwrap();
        let stats = owner.stats();
        assert_eq!(
            (stats.admitted, stats.peak_requests, stats.peak_bytes),
            (2, 1, 4)
        );
        assert_eq!((stats.active_requests, stats.active_bytes), (0, 0));
    }
}

#[test]
fn range_parent_preserves_usable_concurrency_and_drops_partial_reservations() {
    use crate::published_reader::RangeAdmission;
    use futures_util::FutureExt;
    let owner = RangeAdmission::new(2, 8).unwrap();
    let first = owner.acquire(5).now_or_never().unwrap().unwrap();
    // The second operation has a slot and waits for a fourth byte. Dropping
    // it must immediately let a smaller sibling consume the remaining three.
    assert!(owner.acquire(4).now_or_never().is_none());
    let other = owner.acquire(3).now_or_never().unwrap().unwrap();
    let stats = owner.stats();
    assert_eq!((stats.peak_requests, stats.peak_bytes), (2, 8));
    drop((first, other));
    assert!(owner.acquire(8).now_or_never().unwrap().is_ok());
    assert_eq!(owner.stats().active_bytes, 0);
}
