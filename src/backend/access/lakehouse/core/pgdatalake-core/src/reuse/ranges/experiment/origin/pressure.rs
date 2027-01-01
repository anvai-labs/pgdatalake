//! Exact fills through a recorded Reader. Compare verified domains on one
//! socket ledger with the same demand on two independently funded ledgers.
use super::*;
use crate::memory::{front, read::ReadBudget, MemoryStats};
use crate::reuse::ranges::instance::instance_tests::{domains::Domains, Server, Table};
use crate::reuse::ranges::{instance, owner, Id, OVERHEAD};
use crate::reuse::test_origin::Served;

const DEMAND: u64 = 4;
const FILL: u64 = 2 * OVERHEAD + DEMAND;
const TOTAL: u64 = FILL + DEMAND;

fn pool() -> ReaderCache {
    ReaderCache::new(FILL, 0).with_validation_max_age(ValidationMaxAge::resolve(None, Some(0)))
}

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
    ShortByOne,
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
    let server = Server::start(1, TOTAL, DEMAND, table.bytes(), &table);
    replay_on(origin, &server, pressure)
}

fn replay_on(origin: &Origin, server: &Server, pressure: Pressure) -> Vec<Served> {
    instance::set_owner(Some(&server.path));
    front::set_enabled(true);
    let refused = server.memory()["refused"].as_u64().unwrap();
    let cache = pool();
    let other = pool();
    let file = Binding::approved();
    let first = open(origin, &cache, 1, file);
    let id = first.data_lease.as_ref().unwrap().id;

    let shared = seed(origin, server, &other, pressure, id);
    let short = matches!(pressure, Pressure::ShortByOne).then(|| {
        let front::Credit::Granted(id) = front::acquire(1) else {
            panic!("expected one private retention byte");
        };
        front::ReleaseOnDrop::new(id)
    });
    let held = matches!(pressure, Pressure::Held(_));
    let rejected = held || short.is_some();
    let window = ReadBudget::reserve(DEMAND).unwrap();
    let mark = origin.mark();
    let retained = MemoryStats {
        charged: FILL,
        entries: 1,
        ..Default::default()
    };
    let mut stats = if rejected {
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
        if rejected {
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
        assert_eq!(cache.candidate(&id).is_some(), !rejected);
        let memory = server.memory();
        assert_eq!(memory["records"], 2);
        assert_eq!(memory["execution_bytes"], DEMAND);
        assert_eq!(
            memory["retention_bytes"],
            if short.is_some() { 1 } else { FILL }
        );
        assert_eq!(
            memory["refused"],
            refused + stats.rejected / FILL + u64::from(shared.is_some())
        );
    }

    if let Some(peer_id) = shared {
        assert!(server.client().candidate(peer_id).is_none());
    }
    if short.is_some() {
        drop(short);
        front::flush_all();
    } else {
        release(if held { &other } else { &cache });
    }
    assert_eq!(server.memory()["retention_bytes"], 0);
    drop(window);
    front::flush_all();
    finish_owner(server);
    origin.since(mark)
}

fn release(cache: &ReaderCache) {
    owner::credit_back(cache.reclaim(FILL));
    front::flush_all();
    assert_eq!(cache.memory_stats().released, FILL);
    assert_eq!(cache.memory_stats().charged, 0);
}

fn finish_owner(server: &Server) {
    let memory = server.memory();
    assert_eq!(memory["records"], 0);
    assert_eq!(memory["retention_bytes"], 0);
    assert_eq!(memory["execution_bytes"], 0);
    assert!(!front::has_pending_releases());
    front::set_enabled(false);
    instance::set_owner(None);
}

fn fixture() -> (Origin, Binding, Binding) {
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
    (origin, file, other)
}

#[test]
fn peer_reclamation_changes_requests_at_equal_charge_regardless_of_content() {
    use Pressure::{Held, Idle, Resident};
    let (origin, file, other) = fixture();
    let idle = replay(&origin, Idle);
    let same = replay(&origin, Held(file));
    let unrelated = replay(&origin, Held(other));
    assert_ne!(same, idle);
    assert_eq!(same, unrelated);
    assert_eq!(replay(&origin, Resident(file)), idle);
    assert_eq!(replay(&origin, Resident(other)), idle);
}

fn compare_group(origin: &Origin, private: Pressure, group: Pressure, idle: &[Served]) {
    let pair = Domains::fixed(TOTAL, DEMAND, TOTAL, DEMAND);
    instance::set_owner(Some(&pair.group.path));
    front::set_enabled(true);

    // Each thread keeps its epoch and pending releases on one socket.
    let check = || {
        let trace = std::thread::scope(|scope| {
            scope
                .spawn(|| replay_on(origin, &pair.private, private))
                .join()
                .unwrap()
        });
        assert_eq!(trace, idle);
    };
    let empty = pair.group.memory();
    check();
    assert_eq!(pair.group.memory(), empty);

    let before = pair.private.memory();
    let other = pool();
    let first = open(origin, &pool(), 1, Binding::approved());
    let id = first.data_lease.as_ref().unwrap().id;
    let resident = seed(origin, &pair.group, &other, group, id);
    assert_eq!(pair.private.memory(), before);
    let funded = pair.group.memory();
    check();
    assert_eq!(pair.group.memory(), funded);

    let before = pair.private.memory();
    if let Some(peer) = resident {
        let client = pair.group.client();
        assert!(client.candidate(peer).is_some());
        // Reclaim on the group owner by requesting its entire allowance.
        let grant = client
            .reserve(instance::GrantClass::Execution, TOTAL)
            .unwrap();
        assert!(client.candidate(peer).is_none());
        assert_eq!(
            client.release(grant.id),
            Some(instance::ReleaseOutcome::Released)
        );
    } else {
        release(&other);
    }
    finish_owner(&pair.group);
    assert_eq!(pair.private.memory(), before);
    let empty = pair.group.memory();
    check();
    assert_eq!(pair.group.memory(), empty);
}

#[test]
fn private_gets_match_idle_under_group_pressure_and_after_release() {
    use Pressure::{Held, Idle, Resident, ShortByOne};
    let (origin, file, other) = fixture();
    for private in [Idle, ShortByOne] {
        let idle = replay(&origin, private);
        for group in [Held(file), Held(other), Resident(file), Resident(other)] {
            compare_group(&origin, private, group, &idle);
        }
    }
}
