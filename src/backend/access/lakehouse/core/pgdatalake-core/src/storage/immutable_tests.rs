use std::{fs::File, io::Write, time::Duration};

use super::{test_allow_local_stores, Location, S3Options, StorageError, StorageIo};
use tiny_http::{Header, Method, Response, Server};

fn spool(bytes: &[u8]) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    file
}

#[test]
fn local_create_rewinds_and_refuses_collisions() {
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let io = StorageIo::open(
        &Location::Local {
            root: dir.path().display().to_string(),
        },
        None,
    )
    .unwrap();
    let bytes = vec![42; 3 * 64 * 1024 + 7];
    io.put_file_new("data/f", spool(&bytes)).unwrap();
    assert!(matches!(
        io.put_file_new("data/f", spool(b"other")),
        Err(StorageError::Conflict(_))
    ));
    assert_eq!(io.get_bytes("data/f").unwrap(), bytes);
    assert_eq!(dir.path().join("data").read_dir().unwrap().count(), 1);
}

#[test]
fn signed_put_uses_exact_length_create_only_and_never_follows_redirects() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.server_addr());
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: String::new(),
    };
    let opts = S3Options {
        endpoint: Some(endpoint.clone()),
        region: Some("us-east-1".into()),
        access_key_id: Some("write-fixture".into()),
        secret_access_key: Some("fixture-secret".into()),
        path_style: true,
    };
    let scoped = StorageIo::open_bound_s3(&location, &opts).unwrap();
    assert!(matches!(
        scoped.put_file_new("data/f", spool(b"no write")),
        Err(StorageError::Config(_))
    ));
    let io = StorageIo::open(&location, Some(&opts)).unwrap();
    let bytes = (0..220_001)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect::<Vec<_>>();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for (index, status) in [200, 412, 307, 500, 200].into_iter().enumerate() {
                let mut request = server
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.method(), &Method::Put);
                assert!(
                    !request.url().contains('?'),
                    "signed query must not reach the origin"
                );
                assert_eq!(request.url(), "/fixture/data/f");
                assert_eq!(request.body_length(), Some(bytes.len()));
                assert!(request
                    .headers()
                    .iter()
                    .any(|h| h.field.equiv("If-None-Match") && h.value.as_str() == "*"));
                let header = |name: &'static str| {
                    request
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv(name))
                        .unwrap()
                        .value
                        .as_str()
                };
                let signed = header("Authorization")
                    .split_once("SignedHeaders=")
                    .unwrap()
                    .1
                    .split_once(',')
                    .unwrap()
                    .0;
                assert!(signed.split(';').any(|h| h == "if-none-match"));
                let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
                let expected = digest.as_ref().iter().fold(String::new(), |mut s, b| {
                    use std::fmt::Write;
                    write!(s, "{b:02x}").unwrap();
                    s
                });
                assert_eq!(header("x-amz-content-sha256"), expected);
                let mut data = Vec::new();
                request.as_reader().read_to_end(&mut data).unwrap();
                assert_eq!(data, bytes);
                let mut response = Response::empty(status);
                if index == 0 {
                    response.add_header(Header::from_bytes("ETag", "\"new\"").unwrap());
                }
                if status == 307 {
                    response.add_header(
                        Header::from_bytes("Location", format!("{endpoint}/redirect")).unwrap(),
                    );
                }
                request.respond(response).unwrap();
            }
            assert!(server
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .is_none());
        });
        let put = || io.put_file_new("data/f", spool(&bytes));
        put().unwrap();
        assert!(matches!(put(), Err(StorageError::Conflict(_))));
        for _ in 0..3 {
            let error = put().unwrap_err();
            assert!(matches!(error, StorageError::Http(_)));
            assert!(!error.to_string().contains("X-Amz-"));
        }
    });
}

#[test]
fn file_chunks_are_bounded_and_refuse_a_short_spool() {
    use super::immutable::FileChunks;
    let file = spool(&vec![7; 2 * 64 * 1024 + 1]);
    let alias = file.try_clone().unwrap();
    let chunks = FileChunks::new(file).unwrap();
    let lengths: Vec<_> = chunks.map(|chunk| chunk.unwrap().len()).collect();
    assert_eq!(lengths, [64 * 1024, 64 * 1024, 1]);
    let mut chunks = FileChunks::new(alias.try_clone().unwrap()).unwrap();
    assert_eq!(chunks.next().unwrap().unwrap().len(), 65_536);
    alias.set_len(65_536).unwrap();
    assert_eq!(
        chunks.next().unwrap().unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn arbitrary_store_cannot_receive_spooled_uploads() {
    let io = StorageIo::test_handle(Box::new(object_store::memory::InMemory::new()), "fixture");
    assert!(matches!(
        io.put_file_new("data/f", spool(&[3])),
        Err(StorageError::Config(_))
    ));
}

#[test]
fn local_interrupt_drops_incomplete_sibling() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    extern "C" fn stop_after_chunk() -> bool {
        static POLLS: AtomicUsize = AtomicUsize::new(0);
        POLLS.fetch_add(1, Ordering::SeqCst) >= 1
    }
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let location = Location::Local {
        root: dir.path().display().to_string(),
    };
    let io = StorageIo::open(&location, None)
        .unwrap()
        .with_read_interrupt(Some(stop_after_chunk));
    assert!(matches!(
        io.put_file_new("f", spool(&vec![1; 3 * 64 * 1024])),
        Err(StorageError::ReadInterrupted)
    ));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn interrupted_remote_wait_cannot_confirm_an_upload() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: String::new(),
    };
    let opts = S3Options {
        endpoint: Some(format!("http://{}", server.server_addr())),
        region: Some("us-east-1".into()),
        access_key_id: Some("write-fixture".into()),
        secret_access_key: Some("fixture-secret".into()),
        path_style: true,
    };
    let token = super::ReadCancellation::default();
    let io = StorageIo::open(&location, Some(&opts))
        .unwrap()
        .with_cancellation(token.clone());
    std::thread::scope(|scope| {
        let (done, wait) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let mut request = server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            let mut data = Vec::new();
            request.as_reader().read_to_end(&mut data).unwrap();
            assert_eq!(data, b"unconfirmed");
            token.cancel();
            // Hold the reply until the waiting caller observes cancellation.
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            drop(request);
        });
        let result = io.put_file_new("data/f", spool(b"unconfirmed"));
        done.send(()).unwrap();
        assert!(matches!(result, Err(StorageError::ReadInterrupted)));
    });
}

#[test]
fn spool_upload_and_store_get_address_the_same_escaped_key() {
    let server = Server::http("127.0.0.1:0").unwrap();
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: String::new(),
    };
    let opts = S3Options {
        endpoint: Some(format!("http://{}/prefix/", server.server_addr())),
        region: Some("us-east-1".into()),
        access_key_id: Some("write-fixture".into()),
        secret_access_key: Some("fixture-secret".into()),
        path_style: true,
    };
    let io = StorageIo::open(&location, Some(&opts)).unwrap();
    let key = "folder +#/%/~data/é.parquet";
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let next = || {
                server
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap()
                    .unwrap()
            };
            let mut put = next();
            assert_eq!(put.method(), &Method::Put);
            assert!(!put.url().contains('?'));
            let path = put.url().to_owned();
            assert!(path.starts_with("/prefix/fixture/"));
            let mut data = Vec::new();
            put.as_reader().read_to_end(&mut data).unwrap();
            let etag = Header::from_bytes("ETag", "\"fixture\"").unwrap();
            put.respond(Response::empty(200).with_header(etag.clone()))
                .unwrap();
            let get = next();
            assert_eq!(get.method(), &Method::Get);
            assert_eq!(get.url(), path);
            get.respond(Response::from_data(data).with_header(etag).with_header(
                Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT").unwrap(),
            ))
            .unwrap();
        });
        io.put_file_new(key, spool(b"round trip")).unwrap();
        assert_eq!(io.get_bytes(key).unwrap(), b"round trip");
    });
}
