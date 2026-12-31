//! Kill the owner while a real socket request is waiting for its reply.
use super::super::super::{reply, Operation, Request};
use super::{
    freeze, serve, start, Budget, Child, Client, GrantClass, ReleaseOutcome, Server, Table,
    DIRECTORY,
};
use crate::memory::host::commit_probe::{Edge, OBSERVER};
use std::{fs, path::Path};

const TEST: &str =
    "reuse::ranges::instance::instance_tests::owner_loss::commit::lost_reply_at_each_ledger_edge";

fn trigger(edge: Edge) -> &'static str {
    match edge {
        Edge::Prepared => "prepared",
        Edge::Published => "published",
    }
}

fn stop_at(edge: Edge, image: &[u8]) {
    let dir = std::env::var_os(DIRECTORY).unwrap();
    let dir = Path::new(&dir);
    if dir.join(trigger(edge)).exists() {
        let skip = dir.join("skip-first");
        if skip.exists() {
            fs::remove_file(skip).unwrap();
            return;
        }
        freeze(dir, image);
    }
}

#[test]
fn lost_reply_at_each_ledger_edge() {
    if let Some(dir) = std::env::var_os(DIRECTORY) {
        OBSERVER.set(Some(stop_at));
        return serve(Path::new(&dir));
    }
    for edge in [Edge::Prepared, Edge::Published] {
        interrupted(false, edge);
        interrupted(true, edge);
        interrupted_batch(edge);
    }
}

fn replace_owner(
    dir: &Path,
    mut owner: Child,
    client: &Client,
    request: &Request,
    edge: Edge,
) -> (Server, Table) {
    fs::write(dir.join(trigger(edge)), []).unwrap();
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| client.exchange_raw(request));
        owner.until(|| dir.join("parked").exists());
        owner.terminate();
        assert_eq!(pending.join().unwrap(), None);
    });

    // Reattach under a lower limit. A published reserve or an unpublished
    // release must carry the extra five bytes as debt, even without a reply.
    let back = Table::new();
    let image = back.bytes().unwrap();
    image.copy_from_slice(&fs::read(dir.join("image")).unwrap());
    let successor = Server::start(2, 7, 0, Some(image), &back);
    (successor, back)
}

fn interrupted(release: bool, edge: Edge) {
    let (temp, owner, client) = start(TEST);
    let dir = temp.path();
    let class = GrantClass::Execution;
    assert_eq!(client.register(), Some(Budget::On));
    let live = client.reserve_with_key(class, 3, 41).unwrap();
    let original = release.then(|| client.reserve_with_key(class, 5, 42).unwrap());
    let request = match original {
        Some(grant) => Request::ledger(Operation::Release, 0, grant.id, class),
        None => Request {
            size: 5,
            ..Request::ledger(Operation::Reserve, 42, 0, class)
        },
    };
    let (successor, back) = replace_owner(dir, owner, &client, &request, edge);
    let published = edge == Edge::Published;
    let booked = release != published;
    let memory = successor.memory();
    assert_eq!(memory["epoch"], 2);
    assert_eq!(memory["records"], 1 + u64::from(booked));
    assert_eq!(memory["execution_bytes"], if booked { 8 } else { 3 });
    assert_eq!(memory["debt_bytes"], u64::from(booked));
    let next = successor.client();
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
    drop(successor);
    let third = Server::start(3, 7, 0, back.bytes(), &back);
    assert_eq!(third.memory()["execution_bytes"], 7);
    let current = third.client();
    for grant in [live, final_grant] {
        assert_eq!(current.release(grant.id), Some(ReleaseOutcome::Released));
    }
    assert_eq!(third.memory()["records"], 0);
}

// Each receipt in one release message has its own commit point.
// The first must be gone and the third still live at both stops.
fn interrupted_batch(edge: Edge) {
    let (temp, owner, client) = start(TEST);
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
    fs::write(dir.join("skip-first"), []).unwrap();
    let (successor, _back) = replace_owner(dir, owner, &client, &request(), edge);
    let next = successor.client();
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
