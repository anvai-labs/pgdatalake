//! Hold the ninth requester's file fixed while changing all eight peers.
use super::*;
use crate::reuse::ranges::OVERHEAD;
use crate::reuse::test_origin::Served;
use crate::storage::{begin_origin_capture, end_origin_capture, OriginCounters};

const LIMIT: usize = 8;
const COST: u64 = 2 * OVERHEAD + 4;

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    result: Result<Vec<u8>, String>,
    traffic: Vec<Served>,
    counters: OriginCounters,
}

fn observe(
    origin: &Origin,
    host: &mut Host,
    opened: &Opened,
    file: Binding,
    warm: bool,
    status: u16,
) -> Observation {
    let mark = origin.mark();
    begin_origin_capture();
    let result = if status == 403 {
        origin.script(DATA, Answer::Status(403));
        let mut refusal = None;
        unchanged(host, |h| {
            let Err(Failure::Provider(StorageError::ReadDenied(reason))) =
                read(origin, h, opened, file, true)
            else {
                panic!("expected provider denial");
            };
            refusal = Some(reason);
        });
        Err(refusal.unwrap())
    } else {
        let bytes = read(origin, host, opened, file, true).unwrap();
        assert_eq!(bytes, object(file).1[4..8]);
        Ok(bytes)
    };
    let counters = end_origin_capture();
    let success = status == 206;
    assert_eq!(counters.range_gets, u64::from(success));
    assert_eq!(
        counters.range_bytes,
        if !success {
            0
        } else if warm {
            1
        } else {
            4
        }
    );
    assert_eq!(counters.delivery.validation_probes, u64::from(warm));
    assert_eq!(
        counters.delivery.validated_objects,
        u64::from(warm && success)
    );
    request(origin, mark, file, warm, status);
    Observation {
        result,
        traffic: origin.since(mark),
        counters,
    }
}

fn run(origin: &Origin, limit: usize, unique: bool) -> Vec<Vec<Observation>> {
    let files: [_; LIMIT + 1] = std::array::from_fn(|i| {
        let path = if unique { (LIMIT + 1 - i) as u64 } else { 1 };
        Binding {
            path,
            tag: path,
            ..Binding::approved()
        }
    });
    let (mut host, readers) = Host::with_enrolled_files(limit, files);
    let mut trace = Vec::new();
    for (i, (reader, file)) in readers.iter().zip(files).enumerate() {
        let opened = host.issue(reader, &file).unwrap();
        let mut steps = Vec::new();
        let n = i as u64 + 1;
        if i == LIMIT {
            // Four extra bytes pay for comparison. Physical savings must
            // never buy the final byte of logical admission.
            host.owner.resize(n * COST + 3);
            steps.push(observe(origin, &mut host, &opened, file, false, 403));
            steps.push(observe(origin, &mut host, &opened, file, false, 206));
            assert_eq!(opened.candidate(&host.owner), Ok(false));
            assert_eq!(host.owner.logical.stats().1.total(), (n - 1) * COST);
            host.owner.resize(n * COST + 4);
        }
        steps.push(observe(origin, &mut host, &opened, file, false, 206));
        assert_eq!(opened.candidate(&host.owner), Ok(true));
        if i == LIMIT {
            host.owner.resize(32_768);
            steps.push(observe(origin, &mut host, &opened, file, true, 403));
        }
        steps.push(observe(origin, &mut host, &opened, file, true, 206));
        let savings = if unique || limit == 0 {
            0
        } else {
            4 * (n.min(8) - 1)
        };
        assert_eq!(host.owner.logical.stats().1.total(), n * COST);
        assert_eq!(host.owner.physical.stats().1.total(), n * COST - savings);
        trace.push(steps);
    }
    trace
}

#[test]
fn independent_gets_and_validations_across_the_fanout_limit() {
    let objects = (1..=9).map(|id| {
        let mut bytes = BODY.to_vec();
        bytes[7] = b'h' + id - 1;
        (format!("/fixture/table/data/a{id}.parquet"), bytes)
    });
    let origin = Origin::start(objects.collect(), METADATA);
    let equal = run(&origin, 0, false);
    let distinct = run(&origin, 0, true);
    assert_eq!(equal[LIMIT], distinct[LIMIT]);
    assert_eq!(run(&origin, LIMIT, false), equal);
    assert_eq!(run(&origin, LIMIT, true), distinct);
}
