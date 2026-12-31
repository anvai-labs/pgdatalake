//! Keep an actual socket reply in the receiver through two lost replies
//! on another request. The parent never maps the reservation table.
use super::super::{Check, REPLY, RETAINED};
use super::{
    replace_at, reply, start, Budget, Edge, GrantClass, Mapped, Operation, ReleaseOutcome, Request,
    ID, TAG,
};
use crate::reuse::ranges::instance::Grant;

const CLASS: GrantClass = GrantClass::Execution;
const HELD: u32 = 61;
const PENDING: u32 = 62;

fn reserve() -> Request {
    Request {
        size: REPLY,
        ..Request::ledger(Operation::Reserve, PENDING, 0, CLASS)
    }
}

#[test]
fn paused_receiver_reconciles_interrupted_reserve_and_release() {
    for edge in [Edge::Prepared, Edge::Published] {
        interrupted(edge);
    }
}

fn interrupted(edge: Edge) {
    let (temp, table, owner) = start();
    let root = temp.path();
    let client = owner.client.clone();
    assert_eq!(client.register(), Some(Budget::On));
    client.publish(ID, 4, TAG, 0, b"data");
    let check = Check { at: 123, writes: 7 };
    client.checked(ID, 4, TAG, check);
    assert_eq!(client.candidate_checked(ID).unwrap().2, check);
    let live = client.reserve_with_key(CLASS, REPLY, HELD).unwrap();
    let (_, paused) = client.lookup(ID, 4, TAG, 0, 4).unwrap();
    assert_eq!(paused.capacity() as u64, REPLY);
    assert_eq!(owner.memory()["retention_bytes"], RETAINED);

    // The second reservation committed, but the receiver never got an
    // ID or allocated the second response. The first copy stays live.
    let request = reserve();
    assert_eq!(request.epoch, 1);
    let second = replace_at(root, owner, &table, &request, Edge::Published);
    assert!(!client.private());
    assert!(client.lookup(ID, 4, TAG, 0, 4).is_none());
    let next = &second.client;
    assert_eq!(next.exchange_raw(&request), Some(vec![reply::RETRY]));
    assert_eq!(next.register(), Some(Budget::On));
    assert_eq!(reserve().epoch, 2);
    assert!(next.candidate_checked(ID).is_none());
    let changed = Request {
        size: REPLY - 1,
        ..reserve()
    };
    assert_eq!(next.exchange_raw(&changed), Some(vec![reply::MISMATCH]));
    assert_eq!(next.reserve_with_key(CLASS, REPLY, HELD), Some(live));
    let pending = next.reserve_with_key(CLASS, REPLY, PENDING).unwrap();
    assert_ne!(pending.id, live.id);
    assert_eq!(next.reserve_with_key(CLASS, REPLY, PENDING), Some(pending));
    let memory = second.memory();
    assert_eq!(memory["records"], 2);
    assert_eq!(memory["execution_bytes"], REPLY * 2);
    assert_eq!(memory["debt_bytes"], REPLY * 2 - 7);
    assert_eq!(memory["retention_bytes"], 0);
    assert_eq!(memory["holders"][0]["pid"], std::process::id());

    // Cancel only the undelivered request. A stale epoch must never
    // settle it, even if the preceding owner committed the release.
    let release = Request::ledger(Operation::Release, 0, pending.id, CLASS);
    let third = replace_at(root, second, &table, &release, edge);
    let current = &third.client;
    assert_eq!(
        current.exchange_raw(&release),
        Some(vec![reply::RELEASE_RETRY])
    );
    let (records, outcome) = match edge {
        Edge::Prepared => (2, ReleaseOutcome::Released),
        Edge::Published => (1, ReleaseOutcome::AlreadyReleased),
    };
    let memory = third.memory();
    assert_eq!(memory["records"], records);
    assert_eq!(memory["execution_bytes"], records * REPLY);
    assert_eq!(memory["debt_bytes"], (records * REPLY).saturating_sub(7));
    // Exercise the client's registration and retry on RELEASE_RETRY.
    assert_eq!(current.release(pending.id), Some(outcome));
    assert_eq!(reserve().epoch, 3);
    assert_eq!(
        current.release(pending.id),
        Some(ReleaseOutcome::AlreadyReleased)
    );
    assert_eq!(current.reserve_with_key(CLASS, REPLY, HELD), Some(live));
    assert_eq!(current.exchange_raw(&reserve()), Some(vec![reply::REFUSED]));
    assert_eq!(third.memory()["execution_bytes"], REPLY);
    assert_eq!(paused, b"data");
    drop(paused);
    assert_eq!(current.release(live.id), Some(ReleaseOutcome::Released));
    assert_eq!(third.memory()["records"], 0);

    // Reuse the cancelled key and keep that credit across one more
    // owner replacement. Late releases cannot free the new allocation.
    let fresh = current.reserve_with_key(CLASS, REPLY, PENDING).unwrap();
    assert_ne!(fresh.id, pending.id);
    assert_ne!(fresh.id, live.id);
    third.child.terminate();
    let last = Mapped::with_budget(root, &table, 4, super::super::LIMIT);
    refill(&last, fresh, [live.id, pending.id]);
}

fn refill(owner: &Mapped, fresh: Grant, retired: [u64; 2]) {
    let client = &owner.client;
    assert_eq!(client.register(), Some(Budget::On));
    assert_eq!(reserve().epoch, 4);
    assert_eq!(client.reserve_with_key(CLASS, REPLY, PENDING), Some(fresh));
    for id in retired {
        assert_eq!(client.release(id), Some(ReleaseOutcome::AlreadyReleased));
    }
    assert_eq!(owner.memory()["records"], 1);
    assert_eq!(owner.memory()["execution_bytes"], REPLY);
    assert!(client.candidate_checked(ID).is_none());
    client.publish(ID, 4, TAG, 0, b"data");
    assert_eq!(
        client.candidate_checked(ID).unwrap().2,
        Check { at: 0, writes: 0 }
    );
    let (_, output) = client.lookup(ID, 4, TAG, 0, 4).unwrap();
    assert_eq!(output.capacity() as u64, REPLY);
    assert_eq!(output, b"data");
    drop(output);
    assert_eq!(client.release(fresh.id), Some(ReleaseOutcome::Released));
    let memory = owner.memory();
    assert_eq!(memory["execution_bytes"], 0);
    assert_eq!(memory["retention_bytes"], RETAINED);
    assert_eq!(memory["records"], 1);
}
