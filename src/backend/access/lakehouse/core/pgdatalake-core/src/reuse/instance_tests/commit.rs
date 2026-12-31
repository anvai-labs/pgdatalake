//! Kill a Linux owner inside a socket request or the next owner during recovery.
use super::super::super::{reply, Operation, Request};
#[path = "mapped.rs"]
mod mapped;
#[path = "receiver.rs"]
mod receiver;
use super::{Budget, Child, Client, GrantClass, ReleaseOutcome, ID, TAG};
use crate::memory::host::commit_probe::{Edge, OBSERVER};
use mapped::{start, Mapped};
use std::{fs, path::Path};

const DIRECTORY: &str = "PGDL_TEST_MAPPED_OWNER";
const TEST: &str =
    "reuse::ranges::instance::instance_tests::owner_loss::commit::lost_reply_at_each_ledger_edge";

fn trigger(edge: Edge) -> &'static str {
    match edge {
        Edge::Prepared => "prepared",
        Edge::Published => "published",
    }
}

fn stop_at(edge: Edge) {
    let dir = std::env::var_os(DIRECTORY).unwrap();
    let dir = Path::new(&dir);
    if dir.join(trigger(edge)).exists() {
        let skip = dir.join("skip-first");
        if skip.exists() {
            fs::remove_file(skip).unwrap();
            return;
        }
        fs::write(dir.join("parked"), []).unwrap();
        // Never resume the operation. The parent kills this process.
        std::thread::sleep(std::time::Duration::from_secs(20));
        panic!("owner was not reaped");
    }
}

#[test]
fn lost_reply_at_each_ledger_edge() {
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        return mapped::serve(Path::new(&dir));
    }
    for edge in [Edge::Prepared, Edge::Published] {
        interrupted(false, edge);
        interrupted(true, edge);
        interrupted_batch(edge);
    }
}

fn replace_at(
    dir: &Path,
    mut owner: Mapped,
    table: &fs::File,
    request: &Request,
    edge: Edge,
) -> Mapped {
    let first = dir.join(request.epoch.to_string());
    fs::write(first.join(trigger(edge)), []).unwrap();
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| owner.client.exchange_raw(request));
        owner.child.until(|| first.join("parked").exists());
        owner.child.terminate();
        assert_eq!(pending.join().unwrap(), None);
    });

    Mapped::spawn(dir, table, request.epoch + 1)
}

fn interrupted(release: bool, edge: Edge) {
    let (temp, table, owner) = start();
    let client = &owner.client;
    let dir = temp.path();
    let class = GrantClass::Execution;
    assert_eq!(client.register(), Some(Budget::On));
    client.publish(ID, 4, TAG, 0, b"data");
    assert_eq!(client.lookup(ID, 4, TAG, 0, 4).unwrap().1, b"data");
    assert_eq!(owner.memory()["retention_bytes"], super::RETAINED);
    let live = client.reserve_with_key(class, 3, 41).unwrap();
    let original = release.then(|| client.reserve_with_key(class, 5, 42).unwrap());
    let request = match original {
        Some(grant) => Request::ledger(Operation::Release, 0, grant.id, class),
        None => Request {
            size: 5,
            ..Request::ledger(Operation::Reserve, 42, 0, class)
        },
    };
    let successor = replace_at(dir, owner, &table, &request, edge);
    let published = edge == Edge::Published;
    let booked = release != published;
    let memory = successor.memory();
    // Only client credit survives. Five plus three exceeds the new
    // seven-byte limit when the middle grant remains booked.
    assert_eq!(memory["epoch"], 2);
    assert_eq!(memory["retention_bytes"], 0);
    assert_eq!(memory["records"], 1 + u64::from(booked));
    assert_eq!(memory["execution_bytes"], if booked { 8 } else { 3 });
    assert_eq!(memory["debt_bytes"], u64::from(booked));
    let next = &successor.client;
    assert_eq!(next.reserve_with_key(class, 3, 41), Some(live));
    if let Some(grant) = original {
        let result = if published {
            ReleaseOutcome::AlreadyReleased
        } else {
            ReleaseOutcome::Released
        };
        assert_eq!(next.release(grant.id), Some(result));
        assert_eq!(
            next.release(grant.id),
            Some(ReleaseOutcome::AlreadyReleased)
        );
    } else if published {
        let changed = Request {
            size: 4,
            ..Request::ledger(Operation::Reserve, 42, 0, class)
        };
        assert_eq!(next.exchange_raw(&changed), Some(vec![reply::MISMATCH]));
        let retry = next.reserve_with_key(class, 5, 42).unwrap();
        assert_eq!(successor.memory()["records"], 2);
        assert_eq!(next.release(retry.id), Some(ReleaseOutcome::Released));
    } else {
        let retry = Request {
            size: 5,
            ..Request::ledger(Operation::Reserve, 42, 0, class)
        };
        assert_eq!(retry.epoch, 2);
        assert_eq!(next.exchange_raw(&retry), Some(vec![reply::REFUSED]));
        assert_eq!(successor.memory()["records"], 1);
    }
    // Reuse the room and reattach again to detect resurrected pending rows.
    let final_grant = next.reserve_with_key(class, 4, 43).unwrap();
    successor.child.terminate();
    let third = Mapped::spawn(dir, &table, 3);
    assert_eq!(third.memory()["execution_bytes"], 7);
    let current = &third.client;
    for grant in [live, final_grant] {
        assert_eq!(current.release(grant.id), Some(ReleaseOutcome::Released));
    }
    assert_eq!(third.memory()["records"], 0);
}

// Each receipt in one release message has its own commit point.
// The first must be gone and the third still live at both stops.
fn interrupted_batch(edge: Edge) {
    let (temp, table, owner) = start();
    let client = &owner.client;
    let dir = temp.path();
    let class = GrantClass::Execution;
    assert_eq!(client.register(), Some(Budget::On));
    let ids = [1, 2, 4].map(|bytes| {
        client
            .reserve_with_key(class, bytes, u32::try_from(bytes).unwrap())
            .unwrap()
            .id
    });
    let request = || Request {
        following: ids[1..].to_vec(),
        ..Request::ledger(Operation::Release, 0, ids[0], class)
    };
    fs::write(dir.join("1/skip-first"), []).unwrap();
    let successor = replace_at(dir, owner, &table, &request(), edge);
    let next = &successor.client;
    assert_eq!(next.register(), Some(Budget::On));
    let (charged, middle) = match edge {
        Edge::Prepared => (6, reply::RELEASED),
        Edge::Published => (4, reply::ALREADY_RELEASED),
    };
    assert_eq!(successor.memory()["execution_bytes"], charged);
    assert_eq!(
        next.exchange_raw(&request()),
        Some(vec![reply::ALREADY_RELEASED, middle, reply::RELEASED])
    );
    assert_eq!(
        next.exchange_raw(&request()),
        Some(vec![reply::ALREADY_RELEASED; 3])
    );
    assert_eq!(successor.memory()["records"], 0);
}

// The first owner dies with two retained ranges and a live peer grant.
// Interrupt the first cleanup transition, then retry either the same
// recovering epoch or a later one. The parent never maps the table.
#[test]
fn interrupted_takeover_replays_only_the_remaining_cleanup() {
    for edge in [Edge::Prepared, Edge::Published] {
        for epoch in [2, 3] {
            resume_takeover(edge, epoch);
        }
    }
}

fn resume_takeover(edge: Edge, epoch: u64) {
    let (temp, table, owner) = start();
    let root = temp.path();
    let class = GrantClass::Execution;
    let client = &owner.client;
    assert_eq!(client.register(), Some(Budget::On));
    let live = client.reserve_with_key(class, 8, 51).unwrap();
    client.publish(ID, 8, TAG, 0, b"data");
    client.publish(ID, 8, TAG, 4, b"more");
    let before = owner.memory();
    assert_eq!(before["retention_bytes"], super::RETAINED + 1_024 + 4);
    assert_eq!(before["records"], 3);
    owner.child.terminate();
    mapped::interrupt_recovery(root, &table, edge);

    let recovered = Mapped::spawn(root, &table, epoch);
    let remaining = if edge == Edge::Prepared { 2 } else { 1 };
    assert_eq!(recovered.cleanup_commits, remaining, "retry epoch {epoch}");
    let memory = recovered.memory();
    assert_eq!(memory["epoch"], epoch);
    assert_eq!(memory["recovering"], false);
    assert_eq!(memory["retention_bytes"], 0);
    assert_eq!(memory["records"], 1);
    assert_eq!(memory["execution_bytes"], 8);
    assert_eq!(memory["debt_bytes"], 1);
    let next = &recovered.client;
    assert_eq!(next.register(), Some(Budget::On));
    assert_eq!(next.reserve_with_key(class, 8, 51), Some(live));
    let one = Request {
        size: 1,
        ..Request::ledger(Operation::Reserve, 52, 0, class)
    };
    assert_eq!(next.exchange_raw(&one), Some(vec![reply::REFUSED]));
    assert_eq!(next.release(live.id), Some(ReleaseOutcome::Released));
    let new = next.reserve_with_key(class, 7, 53).unwrap();
    assert_ne!(new.id, live.id);
    recovered.child.terminate();

    // Reattach after more commits. Neither old retention nor the peer
    // grant may return, even if the old release is sent again.
    let last = Mapped::spawn(root, &table, epoch + 1);
    assert_eq!(last.cleanup_commits, 0);
    let client = &last.client;
    assert_eq!(client.register(), Some(Budget::On));
    assert_eq!(
        client.release(live.id),
        Some(ReleaseOutcome::AlreadyReleased)
    );
    assert_eq!(client.reserve_with_key(class, 7, 53), Some(new));
    let memory = last.memory();
    assert_eq!(memory["records"], 1);
    assert_eq!(memory["execution_bytes"], 7);
    assert_eq!(memory["debt_bytes"], 0);
    assert_eq!(client.release(new.id), Some(ReleaseOutcome::Released));
    assert_eq!(last.memory()["records"], 0);
}
