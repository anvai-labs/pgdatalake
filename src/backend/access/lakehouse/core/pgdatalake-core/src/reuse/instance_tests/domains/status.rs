//! A9: compare requester admission separately from the internal owner
//! document. SQL visibility and privileges are host tests.
use super::{Budget, Domains, GrantClass, ReleaseOutcome, Server};
use crate::reuse::ranges::{experiment::PeerState, range_id, RangeDomain};
use serde_json::Value;

const TOTAL: u64 = 8192;
const CHARGE: u64 = 2052;

#[derive(Clone, Copy)]
enum Ledger {
    Common,
    Separate,
}

fn key(partition: u8, object: u8) -> [u8; 32] {
    range_id(
        RangeDomain::Postgres([partition; 32]),
        [7; 32],
        (uuid::Uuid::nil(), 1, 1),
        [object; 32],
    )
}

fn seed(server: &Server, peer: PeerState) {
    let (id, tag, body) = match peer {
        PeerState::Absent => return,
        PeerState::Matching | PeerState::Evicted => {
            (key(2, 1), r#""12345678901234567890123456789012""#, b"data")
        }
        PeerState::Unrelated => (key(2, 2), r#""abcdefabcdefabcdefabcdefabcdefab""#, b"else"),
    };
    let client = server.client();
    client.publish(id, 4, tag, 0, body);
    assert!(client.candidate(id).is_some());
    assert_eq!(server.memory()["retention_bytes"], CHARGE);
    if matches!(peer, PeerState::Evicted) {
        reclaim(server);
        assert!(client.candidate(id).is_none());
    }
}

fn reclaim(server: &Server) {
    let client = server.client();
    let grant = client.reserve(GrantClass::Execution, TOTAL).unwrap();
    assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
    assert_eq!(server.memory()["records"], 0);
}

#[derive(PartialEq)]
struct Observation {
    admitted: usize,
    before: Value,
    peak: Value,
    after: Value,
}

fn replay(peer: PeerState, ledger: Ledger) -> Observation {
    let domains = Domains::fixed(TOTAL, 2048, TOTAL, 2048);
    let server = &domains.private;
    let pressure = match ledger {
        Ledger::Common => server,
        Ledger::Separate => &domains.group,
    };
    seed(pressure, peer);
    let group = domains.group.status();
    let client = server.client();
    assert_eq!(client.register(), Some(Budget::On));
    assert!(client.candidate(key(1, 1)).is_none());
    let before = server.status();
    // The first fourteen records can retain data. No exact byte deficit
    // here: a refused one-byte request is caused by record pressure.
    let mut grants = Vec::new();
    for _ in 0..15 {
        if let Some(grant) = client.reserve(GrantClass::Retention, 1) {
            grants.push(grant);
        }
    }
    let admitted = grants.len();
    grants.push(client.reserve(GrantClass::Execution, 1).unwrap());
    grants.push(client.reserve(GrantClass::Drain, 1).unwrap());
    let peak = server.status();
    let memory = &peak["memory"];
    assert_eq!(memory["slots"], 16);
    assert_eq!(memory["records"], 16);
    assert_eq!(memory["drain_free"], false);
    assert_eq!(memory["execution_bytes"], 2);
    let refused = before["memory"]["refused"].as_u64().unwrap();
    assert_eq!(memory["refused"], refused + 15 - admitted as u64);
    for grant in grants {
        assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
    }
    let after = server.status();
    assert_eq!(after["memory"]["records"], before["memory"]["records"]);
    assert_eq!(
        after["memory"]["retention_bytes"],
        before["memory"]["retention_bytes"]
    );
    assert_eq!(after["memory"]["drain_free"], true);
    let group_unchanged = domains.group.status() == group;
    assert!(group_unchanged, "private demand changed group status");
    reclaim(server);
    reclaim(&domains.group);
    Observation {
        admitted,
        before,
        peak,
        after,
    }
}

#[test]
fn a9_private_status_and_admission_survive_peer_occupancy() {
    let idle = replay(PeerState::Absent, Ledger::Separate);
    assert_eq!(idle.admitted, 14);
    assert_eq!(idle.peak["memory"]["retention_bytes"], 14);
    assert_eq!(idle.peak["memory"]["holders_total"], 1);
    for peer in [
        PeerState::Matching,
        PeerState::Unrelated,
        PeerState::Evicted,
    ] {
        let active = replay(peer, Ledger::Separate);
        assert_eq!(active.admitted, idle.admitted);
        // Compare all owner fields without logging sensitive holder details.
        assert!(active == idle);
    }
}

#[test]
fn a9_common_status_distinguishes_eviction_even_after_credit_returns() {
    let idle = replay(PeerState::Absent, Ledger::Common);
    let matching = replay(PeerState::Matching, Ledger::Common);
    assert!(matching == replay(PeerState::Unrelated, Ledger::Common));
    assert_eq!(matching.before["charged"], CHARGE);
    assert_eq!(matching.before["memory"]["records"], 1);
    assert_eq!(matching.admitted, 13);
    assert_eq!(matching.peak["memory"]["holders_total"], 2);
    assert_eq!(matching.peak["memory"]["retention_bytes"], CHARGE + 13);
    let evicted = replay(PeerState::Evicted, Ledger::Common);
    assert_eq!(evicted.admitted, idle.admitted);
    assert_eq!(evicted.before["charged"], 0);
    assert_eq!(idle.before["released_bytes"], 0);
    assert_eq!(evicted.before["released_bytes"], CHARGE);
}
