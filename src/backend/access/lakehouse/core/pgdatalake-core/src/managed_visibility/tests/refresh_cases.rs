use super::refresh_work::{assess, Alternative, Assessment, Prior, Profile};
use anvai_io_plan::work::{Amount, Work};
use Alternative::{Abstain, Partial, Rebuild, Reuse};

fn work(n: u64) -> Work {
    Work {
        requests: Amount::Known(n),
        fetched_bytes: Amount::Known(n),
        decoded_rows: Amount::Known(n),
        ..Work::default()
    }
}

fn cost(n: u64) -> Profile {
    Profile {
        first: work(n),
        repeat: work(0),
        peak_bytes: Some(8),
    }
}

fn options() -> Assessment {
    Assessment {
        uses: Some(1),
        memory_limit: 8,
        baseline: Profile {
            repeat: work(9),
            ..cost(9)
        },
        reuse: cost(1),
        partial: cost(3),
        rebuild: cost(7),
    }
}

#[test]
fn eligibility_precedes_price_and_ties_have_a_fixed_order() {
    let mut input = options();
    assert_eq!(assess(Prior::Identical, &input), Reuse);
    assert_eq!(assess(Prior::Changed, &input), Partial);
    assert_eq!(assess(Prior::Unavailable, &input), Rebuild);
    input.partial = input.rebuild;
    assert_eq!(assess(Prior::Changed, &input), Partial);
    input.partial.peak_bytes = Some(9);
    assert_eq!(assess(Prior::Changed, &input), Rebuild);
    input.rebuild = input.baseline;
    assert_eq!(assess(Prior::Changed, &input), Abstain);
}

#[test]
fn repeats_can_pay_for_setup_but_unknowns_and_tradeoffs_cannot() {
    let mut input = options();
    input.partial = cost(11);
    input.rebuild = cost(12);
    assert_eq!(assess(Prior::Changed, &input), Abstain);
    input.uses = Some(2);
    assert_eq!(assess(Prior::Changed, &input), Partial);
    for unknown in [Amount::Unknown, Amount::Overflow, Amount::Known(u64::MAX)] {
        let mut bad = input;
        bad.partial.repeat.requests = unknown;
        assert_eq!(assess(Prior::Changed, &bad), Abstain);
    }
    input.rebuild.first.decoded_rows = Amount::Known(10);
    assert_eq!(assess(Prior::Changed, &input), Abstain);
    input.rebuild = cost(12);
    input.partial.peak_bytes = None;
    assert_eq!(assess(Prior::Changed, &input), Abstain);
    input.partial = cost(3);
    for uses in [None, Some(0)] {
        input.uses = uses;
        assert_eq!(assess(Prior::Changed, &input), Abstain);
    }
}
