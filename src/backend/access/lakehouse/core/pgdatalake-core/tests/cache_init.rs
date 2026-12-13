//! Separate process because the first global cache configuration wins.
use pgdatalake_core::{
    cache,
    storage::{Location, S3Options, StorageIo},
};

#[test]
fn dropping_an_unused_remote_handle_preserves_the_first_cache_configuration() {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let location = Location::S3 {
        bucket: "fixture".into(),
        key: "table".into(),
    };
    let options = S3Options {
        endpoint: Some(format!("http://{}", server.server_addr())),
        region: Some("us-east-1".into()),
        access_key_id: Some("test".into()),
        secret_access_key: Some("test".into()),
        path_style: true,
    };
    drop(StorageIo::open(&location, Some(&options)).unwrap());
    cache::global_init(0);
    let handle = StorageIo::open(&location, Some(&options)).unwrap();
    let reply = std::thread::spawn(move || {
        server
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap()
            .unwrap()
            .respond(tiny_http::Response::from_data(b"rows".to_vec()))
            .unwrap();
    });
    assert_eq!(
        cache::cached_get_bytes(&handle, "table/object").unwrap(),
        b"rows"
    );
    reply.join().unwrap();
    let stats = cache::global().stats();
    assert_eq!((stats.3, stats.4), (0, 0));
}
