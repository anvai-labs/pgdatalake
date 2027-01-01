//! One recorded Reader with three pinned files. Only the separate group
//! uses synthetic registrations. The embedded cache tracks retention alone.
use super::*;
use crate::memory::MemoryStats;
use crate::reuse::ranges::{locked, Id, OVERHEAD};
use crate::reuse::test_origin::Served;
use crate::storage::{begin_origin_capture, end_origin_capture, OriginCounters};

const FILE_COST: u64 = 4 * OVERHEAD + 12;
const DEMAND: [(u64, u64); 3] = [(12, 15), (0, 3), (6, 9)];

#[derive(Clone, Copy)]
enum Pass {
    Cold,
    Repeat,
    Reopen,
    Denied,
    Replaced,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    wire: Vec<Served>,
    counters: OriginCounters,
    reply: Result<Vec<u8>, std::mem::Discriminant<StorageError>>,
    memory: MemoryStats,
    order: Vec<Id>,
}

fn observe(origin: &Origin, io: &StorageIo, key: &str, body: &[u8], pass: Pass) -> Observation {
    let mark = origin.mark();
    begin_origin_capture();
    let reply: Result<Vec<u8>, StorageError> =
        DEMAND
            .into_iter()
            .try_fold(Vec::new(), |mut bytes, (start, _)| {
                bytes.extend(io.get_range(key, start, 4)?);
                Ok(bytes)
            });
    let counters = end_origin_capture();
    let wire = origin.since(mark);
    let mut expected = OriginCounters::default();
    let (ranges, status): (&[_], _) = match pass {
        Pass::Cold => {
            expected.range_gets = 3;
            expected.range_bytes = 12;
            (&DEMAND, 206)
        }
        Pass::Repeat => (&[], 206),
        Pass::Reopen => {
            expected.range_gets = 1;
            expected.range_bytes = 1;
            expected.delivery.validated_objects = 1;
            (&[(0, 0)], 206)
        }
        Pass::Denied => (&DEMAND[..1], 403),
        Pass::Replaced => (&[(0, 0)], 412),
    };
    if matches!(pass, Pass::Reopen | Pass::Repeat) {
        expected.delivery.memory_hits = 3;
        expected.delivery.memory_bytes = 12;
    }
    if matches!(pass, Pass::Reopen | Pass::Replaced) {
        expected.delivery.validation_probes = 1;
    }
    assert_eq!(counters, expected);
    assert_eq!(wire.len(), ranges.len());
    for (get, &(lo, hi)) in wire.iter().zip(ranges) {
        assert_eq!(get.method, tiny_http::Method::Get);
        assert_eq!(get.path, format!("/fixture/{key}"));
        assert_eq!(get.if_match.as_ref(), Some(&etag(body)));
        assert_eq!(get.byte_range, Some((lo, Some(hi))));
        assert_eq!(get.status, status);
    }
    match pass {
        Pass::Denied => assert!(matches!(&reply, Err(StorageError::ReadDenied(_)))),
        Pass::Replaced => assert!(matches!(&reply, Err(StorageError::Precondition(_)))),
        _ => assert_eq!(
            reply.as_ref().unwrap(),
            &[&body[12..16], &body[..4], &body[6..10]].concat()
        ),
    }
    let lease = io.data_lease.as_ref().unwrap();
    let memory = ReaderCache::from_pool(&lease.pool).memory_stats();
    let order = locked(&lease.pool)
        .order
        .iter()
        .map(|&(_, id)| id)
        .collect();
    Observation {
        wire,
        counters,
        reply: reply.map_err(|e| discriminant(&e)),
        memory,
        order,
    }
}

fn replay(origin: &Origin, files: &[(String, Vec<u8>); 3], pressure: bool) -> Vec<Observation> {
    use Pass::{Cold, Denied, Reopen, Repeat, Replaced};

    let data = RecordedData {
        owner: ReaderCache::new_with_probe(2 * FILE_COST, 0, ValidationProbe::OneByte)
            .with_validation_max_age(ValidationMaxAge::resolve(None, Some(0))),
        domain: [1; 32],
        validators: Some(
            files
                .iter()
                .map(|(key, body)| (format!("s3://fixture/{key}"), etag(body)))
                .collect(),
        ),
    };
    let open = |i: usize| {
        let (key, body) = &files[i];
        let (io, s3) = recorded_handle(origin, body.len() as u64);
        bind_recorded(io, &s3, key, &data)
    };
    let first = open(0);
    let second = open(1);
    let third = open(2);
    let [a, b, c] = [&first, &second, &third].map(|io| io.data_lease.as_ref().unwrap().id);
    let mut trace = Vec::new();
    let mut served = 0;
    let mut step = |i: usize, io: &StorageIo, pass, order: &[Id], evicted, released| {
        let (key, body) = &files[i];
        let seen = observe(origin, io, key, body, pass);
        assert_eq!(seen.order, order);
        served += seen.counters.delivery.memory_bytes;
        assert_eq!(
            seen.memory,
            MemoryStats {
                charged: order.len() as u64 * FILE_COST,
                entries: order.len(),
                served,
                evicted,
                released,
                ..Default::default()
            }
        );
        trace.push(seen);
    };
    step(0, &first, Cold, &[a], 0, 0);
    step(0, &first, Repeat, &[a], 0, 0);
    let mut group = pressure.then(|| {
        let (mut host, contexts) = Host::new(2);
        let [peer, _] = contexts.map(|context| {
            let issued = host.issue(&context, &Binding::approved()).unwrap();
            issued.acquire(&mut host.owner);
            issued
        });
        assert_eq!(
            host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total(),
            4
        );
        let pin = peer.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
        let copy = host.owner.prepare(pin).unwrap();
        host.owner.resize(0);
        assert!(host.owner.physical.stats().2.total > 0);
        (host, copy)
    });
    step(1, &second, Cold, &[a, b], 0, 0);
    step(0, &open(0), Reopen, &[b, a], 0, 0);
    if let Some((host, _)) = &mut group {
        host.close_group();
        assert!(host.owner.physical.stats().2.total > 0);
    }
    step(2, &third, Cold, &[a, c], FILE_COST, 0);
    origin.script(&format!("/fixture/{}", files[1].0), Answer::Status(403));
    step(1, &open(1), Denied, &[a, c], FILE_COST, 0);
    if let Some((host, copy)) = group {
        assert!(host.owner.finish(copy).is_none());
        assert_eq!(host.owner.physical.stats().2.total, 0);
    }
    origin.replace(DATA, vec![b'x'; BODY.len()]);
    step(0, &open(0), Replaced, &[c], FILE_COST, FILE_COST);
    origin.replace(DATA, BODY.to_vec());
    step(0, &open(0), Cold, &[c, a], FILE_COST, FILE_COST);
    trace
}

#[test]
fn group_pressure_cannot_change_private_reader_demand() {
    let files = [1, 2, 3].map(|path| {
        object(Binding {
            path,
            tag: path,
            ..Binding::approved()
        })
    });
    let objects = files
        .iter()
        .map(|(key, body)| (format!("/fixture/{key}"), body.clone()))
        .collect();
    let origin = Origin::start(objects, METADATA);
    assert_eq!(
        replay(&origin, &files, false),
        replay(&origin, &files, true)
    );
}
