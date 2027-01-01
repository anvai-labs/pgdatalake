//! Interrupt a real conditional response before its declared end.
use super::*;
use crate::storage::{begin_origin_capture, end_origin_capture, OriginCounters};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn interrupted_bodies_cannot_supply_data_or_validation() {
    // The prefix probe needs a file strictly larger than 2 KiB.
    let file = Binding {
        len: 2049,
        ..Binding::approved()
    };
    with_origin(file, |origin, cut| {
        for limit in [0, 2] {
            for warm in [false, true] {
                for restart in [false, true] {
                    interrupt(origin, file, limit, warm, restart, cut);
                }
            }
        }
    });
}

pub(super) type Cut = mpsc::Sender<mpsc::Sender<TcpStream>>;

pub(super) fn with_origin<T>(file: Binding, run: impl FnOnce(&Origin, &Cut) -> T) -> T {
    let mut origin = Origin::start(BTreeMap::from([(DATA.into(), object(file).1)]), METADATA);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend = origin
        .endpoint
        .strip_prefix("http://")
        .unwrap()
        .parse()
        .unwrap();
    origin.endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::scope(|scope| {
        let (cut, next) = mpsc::channel();
        let (_stop, stopped) = tokio::sync::oneshot::channel();
        scope.spawn(move || relay(listener, backend, &next, stopped));
        run(&origin, &cut)
    })
}

#[cfg(target_os = "linux")]
pub(super) fn cut_probe(
    origin: &Origin,
    file: Binding,
    cut: &Cut,
) -> Result<Option<Vec<u8>>, StorageError> {
    let (entered, waiting) = mpsc::channel();
    cut.send(entered).unwrap();
    std::thread::scope(|scope| {
        let task = scope.spawn(|| fetch(origin, file, true));
        drop(waiting.recv_timeout(TIMEOUT).unwrap());
        task.join().unwrap()
    })
}

fn interrupt(origin: &Origin, file: Binding, limit: usize, warm: bool, restart: bool, cut: &Cut) {
    let (mut host, [reader, peer]) = Host::with_enrolled_files(limit, [file; 2]);
    let old = host.issue(&reader, &file).unwrap();
    let demand = |h: &mut Host, opened: &Opened, probe| {
        let mark = origin.mark();
        begin_origin_capture();
        assert_eq!(read(origin, h, opened, file, true).unwrap(), b"efgh");
        let counters = end_origin_capture();
        assert_eq!(counters.range_gets, 1);
        assert_eq!(counters.range_bytes, if probe { 2048 } else { 4 });
        assert_eq!(counters.delivery.validation_probes, u64::from(probe));
        assert_eq!(counters.delivery.validated_objects, u64::from(probe));
        request(origin, mark, file, probe, 206);
    };
    let other = host.issue(&peer, &file).unwrap();
    demand(&mut host, &other, false);
    if warm {
        demand(&mut host, &old, false);
    }

    let (entered, waiting) = mpsc::channel();
    cut.send(entered).unwrap();
    let mark = origin.mark();
    assert_eq!(old.candidate(&host.owner), Ok(warm));
    let (replacement, reply, counters) = std::thread::scope(|scope| {
        let task = scope.spawn(|| {
            begin_origin_capture();
            (fetch(origin, file, warm), end_origin_capture())
        });
        let partial = waiting.recv_timeout(TIMEOUT).unwrap();
        request(origin, mark, file, warm, 206);
        let replacement = restart.then(|| {
            host.owner.restart();
            let other = host.issue(&peer, &file).unwrap();
            demand(&mut host, &other, false);
            let current = host.issue(&reader, &file).unwrap();
            if warm {
                demand(&mut host, &current, false);
            }
            current
        });
        assert!(!task.is_finished());
        let held = origin.mark();
        drop(partial); // EOF after two bytes, with the original Content-Length.
        let (reply, counters) = task.join().unwrap();
        assert_eq!(origin.mark(), held, "no tail request or retry");
        (replacement, reply, counters)
    });

    let mark = origin.mark();
    unchanged(&mut host, |h| {
        let result = finish(h, &old, file, true, reply);
        assert!(
            matches!(result, Err(Failure::Provider(StorageError::Http(_)))),
            "{result:?}"
        );
        if restart {
            assert!(matches!(
                read(origin, h, &old, file, true),
                Err(Failure::Owner(Error::Denied))
            ));
        }
    });
    assert_eq!(origin.mark(), mark);
    let mut expected = OriginCounters::default();
    expected.delivery.validation_probes = u64::from(warm);
    assert_eq!(counters, expected);
    let current = replacement.as_ref().unwrap_or(&old);
    assert_eq!(current.candidate(&host.owner), Ok(warm));
    demand(&mut host, current, warm);
    let saved = host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total();
    assert_eq!(saved, if limit == 0 { 0 } else { 4 });
}

// Keep the same endpoint and normal Origin trace throughout. A raw socket
// lets us close mid-body without waiting for tiny_http's keepalive timeout.
fn relay(
    listener: TcpListener,
    backend: SocketAddr,
    next: &mpsc::Receiver<mpsc::Sender<TcpStream>>,
    mut stopped: tokio::sync::oneshot::Receiver<()>,
) {
    listener.set_nonblocking(true).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        loop {
            let stream = tokio::select! {
                _ = &mut stopped => return,
                incoming = listener.accept() => incoming.unwrap().0.into_std().unwrap(),
            };
            stream.set_nonblocking(false).unwrap();
            let mut client = socket(stream);
            let mut server = socket(TcpStream::connect_timeout(&backend, TIMEOUT).unwrap());
            forward_headers(&mut client, server.get_mut());
            forward_headers(&mut server, client.get_mut());
            if let Ok(entered) = next.try_recv() {
                let mut prefix = [0; 2];
                server.read_exact(&mut prefix).unwrap();
                client.get_mut().write_all(&prefix).unwrap();
                entered.send(client.into_inner()).unwrap();
            } else {
                std::io::copy(&mut server, client.get_mut()).unwrap();
            }
        }
    });
}

fn socket(stream: TcpStream) -> BufReader<TcpStream> {
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    BufReader::new(stream)
}

fn forward_headers(input: &mut impl BufRead, output: &mut TcpStream) {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert_ne!(input.read_line(&mut head).unwrap(), 0);
    }
    head.insert_str(head.len() - 2, "Connection: close\r\n");
    output.write_all(head.as_bytes()).unwrap();
}
