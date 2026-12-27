//! Estimates of cumulative work for one stable component.

use anvai_io_plan::work::{estimate, Amount, Work};
use Amount::{Known, Overflow, Unknown};

fn consumer(rows: u64) -> Work {
    Work {
        rows_inspected: Known(rows),
        requests: Known(0),
        ..Work::default()
    }
}

#[test]
fn a_local_replay_repeats_inspections_without_charging_the_producer() {
    let pass = consumer(80);
    assert_eq!(estimate(Some(3), pass, pass), consumer(240));
    assert_eq!(
        estimate(Some(128), consumer(78_910), consumer(78_910)).rows_inspected,
        Known(10_100_480)
    );
}

#[test]
fn unused_inputs_cannot_poison_an_estimate() {
    let missing = Work::default();
    let pass = consumer(0);
    assert_eq!(estimate(None, pass, pass), missing);
    assert_eq!(
        estimate(Some(0), missing, missing),
        Work {
            requests: Known(0),
            fetched_bytes: Known(0),
            decoded_bytes: Known(0),
            rows_inspected: Known(0),
            rows_emitted: Known(0),
            temp_read_bytes: Known(0),
            temp_written_bytes: Known(0),
        }
    );
    assert_eq!(estimate(Some(1), pass, missing), pass);
    assert_eq!(estimate(Some(2), pass, missing), missing);
    assert_eq!(estimate(Some(2), missing, pass), missing);
}

#[test]
fn cache_hits_can_still_require_decode_and_local_work() {
    let first = Work {
        requests: Known(3),
        fetched_bytes: Known(100),
        decoded_bytes: Known(200),
        rows_inspected: Known(70),
        rows_emitted: Known(11),
        temp_read_bytes: Known(0),
        temp_written_bytes: Known(23),
    };
    let repeat = Work {
        requests: Known(0),
        fetched_bytes: Known(0),
        temp_read_bytes: Known(23),
        temp_written_bytes: Known(0),
        ..first
    };
    assert_eq!(
        estimate(Some(4), first, repeat),
        Work {
            requests: Known(3),
            fetched_bytes: Known(100),
            decoded_bytes: Known(800),
            rows_inspected: Known(280),
            rows_emitted: Known(44),
            temp_read_bytes: Known(69),
            temp_written_bytes: Known(23),
        }
    );
}

#[test]
fn handle_both_overflows_per_dimension_and_preserve_exact_limits() {
    let first = Work {
        requests: Known(u64::MAX),
        rows_inspected: Known(1),
        ..Work::default()
    };
    let repeat = Work {
        requests: Known(1),
        rows_inspected: Known(1),
        fetched_bytes: Known(2),
        ..Work::default()
    };
    let total = estimate(Some(u64::MAX), first, repeat);
    assert_eq!(total.rows_inspected, Known(u64::MAX));
    assert_eq!(total.requests, Overflow);
    assert_eq!(total.fetched_bytes, Overflow);
    assert_eq!(total.decoded_bytes, Unknown);
    assert_eq!(estimate(Some(1), first, total), first);
    assert_eq!(estimate(Some(2), total, Work::default()).requests, Overflow);
}
