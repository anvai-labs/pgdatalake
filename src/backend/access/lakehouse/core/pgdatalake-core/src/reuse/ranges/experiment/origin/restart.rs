//! Hold an actual HTTP reply across an in-process owner restart.
use super::*;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn stale_registration_cannot_retry_after_owner_replacement() {
    let origin = Origin::start(BTreeMap::from([(DATA.into(), BODY.to_vec())]), METADATA);
    for limit in [0, 2] {
        for warm in [false, true] {
            for status in [206, 403] {
                interrupt(&origin, limit, warm, status);
            }
        }
    }
}

fn interrupt(origin: &Origin, limit: usize, warm: bool, status: u16) {
    let file = Binding::approved();
    let (mut host, [reader, peer]) = Host::new(limit);
    let old = host.issue(&reader, &file).unwrap();
    let demand = |h: &mut Host, opened: &Opened, probe| {
        let mark = origin.mark();
        assert_eq!(read(origin, h, opened, file, true).unwrap(), b"efgh");
        request(origin, mark, file, probe, 206);
    };
    if warm {
        demand(&mut host, &old, false);
    }
    let (entered, waiting) = mpsc::channel();
    let hold = if status == 206 {
        Answer::Hold(entered)
    } else {
        Answer::HoldStatus(status, entered)
    };
    origin.script(DATA, hold);
    let mark = origin.mark();
    let hit = old.candidate(&host.owner).unwrap();
    let (current, reply) = std::thread::scope(|scope| {
        let task = scope.spawn(|| fetch(origin, file, hit));
        let release = waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        request(origin, mark, file, warm, status);

        host.owner.restart();
        let other = host.issue(&peer, &file).unwrap();
        demand(&mut host, &other, false);
        let current = host.issue(&reader, &file).unwrap();
        if warm {
            // A stale probe must not unlock even an identical replacement.
            demand(&mut host, &current, false);
        }
        release.send(()).unwrap();
        (current, task.join().unwrap())
    });
    let mark = origin.mark();
    unchanged(&mut host, |h| {
        let result = finish(h, &old, file, true, reply);
        if status == 206 {
            assert!(matches!(result, Err(Failure::Owner(Error::Denied))));
        } else {
            assert!(matches!(
                result,
                Err(Failure::Provider(StorageError::ReadDenied(_)))
            ));
        }
        assert!(matches!(
            read(origin, h, &old, file, true),
            Err(Failure::Owner(Error::Denied))
        ));
    });
    assert_eq!(origin.mark(), mark);
    assert_eq!(current.candidate(&host.owner), Ok(warm));
    demand(&mut host, &current, warm);
}
