//! Fixed demand through a recorded Reader. Its verified domains share
//! retention credit on the socket ledger. No staged prefix is requested.
use super::*;
use crate::memory::{front, read::ReadBudget, MemoryStats};
use crate::reuse::ranges::instance::instance_tests::{Server, Table};
use crate::reuse::ranges::{instance, owner, Id, OVERHEAD};
use crate::reuse::test_origin::Served;

const DEMAND: u64 = 4;
const FILL: u64 = 2 * OVERHEAD + DEMAND;

fn open(origin: &Origin, cache: &ReaderCache, domain: u8, file: Binding) -> StorageIo {
    let (key, body) = object(file);
    let data = RecordedData {
        owner: cache.clone(),
        domain: [domain; 32],
        validators: Some(BTreeMap::from([(
            format!("s3://fixture/{key}"),
            etag(&body),
        )])),
    };
    let (io, s3) = recorded_handle(origin, file.len);
    bind_recorded(io, &s3, &key, &data)
}

fn demand(io: &StorageIo, file: Binding, window: &Arc<ReadBudget>) {
    let (key, body) = object(file);
    let permit = window.claim_local(DEMAND).unwrap();
    let bytes = io
        .get_range_in_window(&key, 4, DEMAND, Some(window))
        .unwrap();
    let reply = permit.into_bytes(bytes);
    assert_eq!(window.free(), 0);
    assert_eq!(&reply[..], &body[4..8]);
    drop(reply);
    assert_eq!(window.free(), DEMAND);
}

#[derive(Clone, Copy)]
enum Pressure {
    Idle,
    Held(Binding),
    Resident(Binding),
}

fn seed(
    origin: &Origin,
    server: &Server,
    other: &ReaderCache,
    pressure: Pressure,
    id: Id,
) -> Option<Id> {
    // The socket owner can reclaim one of its own residents. It cannot
    // reclaim another verified domain's allocation in the local Reader.
    let client = server.client();
    let mut shared = None;
    if let Pressure::Held(peer) | Pressure::Resident(peer) = pressure {
        let io = open(origin, other, 2, peer);
        let peer_id = io.data_lease.as_ref().unwrap().id;
        assert_ne!(peer_id, id);
        if matches!(pressure, Pressure::Held(_)) {
            let before = origin.mark();
            demand(&io, peer, &ReadBudget::reserve(DEMAND).unwrap());
            request(origin, before, peer, false, 206);
            front::flush_all();
            assert!(other.candidate(&peer_id).is_some());
        } else {
            let (_, body) = object(peer);
            client.publish(peer_id, peer.len, &etag(&body), 4, &body[4..8]);
            assert!(client.candidate(peer_id).is_some());
            shared = Some(peer_id);
        }
        let memory = server.memory();
        assert_eq!(memory["records"], 1);
        assert_eq!(memory["execution_bytes"], 0);
        assert_eq!(memory["retention_bytes"], FILL);
        assert_eq!(memory["refused"], 0);
    }
    shared
}

fn replay(origin: &Origin, pressure: Pressure) -> Vec<Served> {
    let table = Table::new();
    let server = Server::start(1, FILL + DEMAND, DEMAND, table.bytes(), &table);
    instance::set_owner(Some(&server.path));
    front::set_enabled(true);
    // Each private pool can hold the requested extent and both records.
    let pool = || {
        ReaderCache::new(FILL, 0).with_validation_max_age(ValidationMaxAge::resolve(None, Some(0)))
    };
    let cache = pool();
    let other = pool();
    let file = Binding::approved();
    let first = open(origin, &cache, 1, file);
    let id = first.data_lease.as_ref().unwrap().id;

    let shared = seed(origin, &server, &other, pressure, id);
    let held = matches!(pressure, Pressure::Held(_));
    let window = ReadBudget::reserve(DEMAND).unwrap();
    let mark = origin.mark();
    let retained = MemoryStats {
        charged: FILL,
        entries: 1,
        ..Default::default()
    };
    let mut stats = if held {
        MemoryStats::default()
    } else {
        retained
    };
    for step in 0..3 {
        let before = origin.mark();
        if step == 2 {
            demand(&open(origin, &cache, 1, file), file, &window);
        } else {
            demand(&first, file, &window);
        }
        if held {
            stats.rejected += FILL;
            request(origin, before, file, false, 206);
        } else if step == 0 {
            request(origin, before, file, false, 206);
        } else {
            stats.served += DEMAND;
            if step == 1 {
                assert_eq!(origin.mark(), before);
            } else {
                request(origin, before, file, true, 206);
            }
        }
        assert_eq!(cache.memory_stats(), stats);
        if held {
            assert_eq!(other.memory_stats(), retained);
        }
        assert_eq!(cache.candidate(&id).is_some(), !held);
        let memory = server.memory();
        assert_eq!(memory["records"], 2);
        assert_eq!(memory["execution_bytes"], DEMAND);
        assert_eq!(memory["retention_bytes"], FILL);
        assert_eq!(
            memory["refused"],
            stats.rejected / FILL + u64::from(shared.is_some())
        );
    }

    if let Some(peer_id) = shared {
        assert!(server.client().candidate(peer_id).is_none());
    }
    let funded = if held { &other } else { &cache };
    owner::credit_back(funded.reclaim(FILL));
    front::flush_all();
    assert_eq!(funded.memory_stats().released, FILL);
    assert_eq!(funded.memory_stats().charged, 0);
    assert_eq!(server.memory()["retention_bytes"], 0);
    drop(window);
    front::flush_all();
    let memory = server.memory();
    assert_eq!(memory["records"], 0);
    assert_eq!(memory["execution_bytes"], 0);
    assert!(!front::has_pending_releases());
    front::set_enabled(false);
    instance::set_owner(None);
    origin.since(mark)
}

#[test]
fn peer_reclamation_changes_requests_at_equal_charge_regardless_of_content() {
    use Pressure::{Held, Idle, Resident};
    let file = Binding::approved();
    let other = Binding {
        path: 2,
        tag: 2,
        ..file
    };
    let (key, body) = object(other);
    assert_ne!(&body[4..8], &BODY[4..8]);
    let origin = Origin::start(
        BTreeMap::from([
            (DATA.into(), BODY.to_vec()),
            (format!("/fixture/{key}"), body),
        ]),
        METADATA,
    );
    let idle = replay(&origin, Idle);
    let same = replay(&origin, Held(file));
    let unrelated = replay(&origin, Held(other));
    assert_ne!(same, idle);
    assert_eq!(same, unrelated);
    assert_eq!(replay(&origin, Resident(file)), idle);
    assert_eq!(replay(&origin, Resident(other)), idle);
}
