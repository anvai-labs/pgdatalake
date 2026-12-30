use super::*;

const FILE: Span = Span {
    namespace: 1,
    object: 7,
    generation: 3,
    representation: 1,
    length: 8,
    start: 2,
    size: 4,
};
const DATA: &[u8] = b"abcd";

fn setup(mode: Mode) -> Model {
    let mut m = Model::new(mode);
    for i in 1..=4 {
        m.authorize(i, Some(1), 10);
    }
    m
}

#[test]
fn independent_transfers_even_when_retention_can_link() {
    for (mode, count) in [(Mode::Off, 0), (Mode::Partitioned, 2), (Mode::Link, 1)] {
        let mut m = setup(mode);
        for i in 1..=2 {
            let request = m.fetch(i, FILE, Ok(DATA)).unwrap();
            assert_eq!(m.commit(request), Ok(mode != Mode::Off));
        }
        assert_eq!(m.origin, vec![(1, FILE), (2, FILE)]);
        assert_eq!(m.usage().payload, count * 4);
        assert_eq!(m.usage().logical, if count == 0 { 0 } else { 8 });
    }
}

#[test]
fn compare_every_field_and_the_last_byte() {
    for span in [
        Span {
            namespace: 2,
            ..FILE
        },
        Span { object: 8, ..FILE },
        Span {
            generation: 4,
            ..FILE
        },
        Span {
            representation: 2,
            ..FILE
        },
        Span { length: 9, ..FILE },
        Span { start: 3, ..FILE },
        Span { size: 3, ..FILE },
    ] {
        let mut m = setup(Mode::Link);
        m.fill(1, FILE, DATA);
        m.fill(2, span, &DATA[..usize::try_from(span.size).unwrap()]);
        assert_eq!(m.usage().payload, 4 + span.size);
    }
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    let changed = m.fetch(2, FILE, Ok(b"abcX")).unwrap();
    assert_eq!(m.commit(changed), Err(Error::Conflict));
    assert_eq!(m.usage().logical, 4);
}

#[test]
fn denial_and_unapproved_domains() {
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    m.authorize(2, None, 10);
    m.authorize(3, Some(2), 10);
    m.fill(2, FILE, DATA);
    m.fill(3, FILE, DATA);
    assert_eq!(m.usage().payload, 12);
    let before = m.comparisons;
    assert!(matches!(
        m.fetch(4, FILE, Err(Error::Denied)),
        Err(Error::Denied)
    ));
    m.revoke(4);
    assert!(matches!(m.fetch(4, FILE, Ok(DATA)), Err(Error::Denied)));
    assert_eq!(m.origin.len(), 4);
    assert_eq!(m.comparisons, before);
    assert_eq!(m.usage().logical, 12);
}

#[test]
fn malformed_or_incomplete_demands_never_publish() {
    let mut m = setup(Mode::Link);
    for span in [
        Span { size: 0, ..FILE },
        Span {
            start: u64::MAX,
            ..FILE
        },
        Span { length: 5, ..FILE },
        Span {
            generation: 0,
            ..FILE
        },
    ] {
        assert!(matches!(m.fetch(1, span, Ok(DATA)), Err(Error::Invalid)));
    }
    assert_eq!(m.origin, []);
    assert!(matches!(m.fetch(1, FILE, Ok(b"abc")), Err(Error::Invalid)));
    assert_eq!(m.usage(), Usage::default());
}

#[test]
fn recheck_expiry_and_incarnation_at_both_barriers() {
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    let old = m.fetch(2, FILE, Ok(DATA)).unwrap();
    m.authorize(2, Some(1), 10);
    assert_eq!(m.commit(old), Err(Error::Denied));
    let late = m.fetch(2, FILE, Ok(DATA)).unwrap();
    m.advance_to(9);
    let copy = m.pin(1, FILE).unwrap();
    m.advance_to(10);
    assert_eq!(m.commit(late), Err(Error::Denied));
    assert_eq!(m.deliver(copy), Err(Error::Denied));
    m.revoke(1);
    assert_eq!(m.usage(), Usage::default());
}

#[test]
fn stale_plan_cancellation_and_restart() {
    let mut m = setup(Mode::Link);
    let a = m.fetch(1, FILE, Ok(DATA)).unwrap();
    let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
    assert_eq!(m.commit(a), Ok(true));
    assert_eq!(m.commit(b), Ok(false));
    let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
    m.evict(1);
    assert_eq!(m.commit(b), Ok(false));
    m.fill(1, FILE, DATA);
    let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
    m.cancel(b);
    assert_eq!(m.usage().logical, 4);
    let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
    m.restart();
    assert_eq!(m.commit(b), Ok(false));
    assert_eq!(m.usage(), Usage::default());
}

#[test]
fn no_discount_on_admission_or_surprise_release() {
    for mode in [Mode::Partitioned, Mode::Link] {
        for (cap, slots, accepted) in [(4103, 6, false), (4104, 5, false), (4104, 6, true)] {
            let mut m = setup(mode);
            m.limit = cap;
            m.slots = slots;
            m.fill(1, FILE, DATA);
            let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
            assert_eq!(m.commit(b), Ok(accepted));
            m.limit = 0;
            let c = m.fetch(3, FILE, Ok(DATA)).unwrap();
            assert_eq!(m.commit(c), Ok(false));
            assert_eq!(m.usage().logical, if accepted { 8 } else { 4 });
        }
    }
}

#[test]
fn reference_trace_recomputes_outstanding_charges() {
    // Each scope holds one file and one extent. The expected live set
    // comes from the trace, independently of the model's payload table.
    for order in [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ] {
        let mut m = setup(Mode::Link);
        m.fanout = 3;
        let expected = |n: u64, pinned| Usage {
            logical: 4 * n,
            metadata: 2048 * n,
            payload: if n > 0 || pinned { 4 } else { 0 },
            receipts: 2 * n + u64::from(n > 0 || pinned),
        };
        for i in 1..=3 {
            m.fill(i, FILE, DATA);
            assert_eq!(m.usage(), expected(i, false));
        }
        let fourth = m.fetch(4, FILE, Ok(DATA)).unwrap();
        assert_eq!(m.commit(fourth), Ok(true));
        assert_eq!(m.usage().payload, 8);
        m.evict(4);
        for (i, id) in order[..2].iter().enumerate() {
            m.revoke(*id);
            assert_eq!(m.usage(), expected(2 - i as u64, false));
        }
        let survivor = m.pin(order[2], FILE).unwrap();
        m.evict(order[2]);
        assert_eq!(m.usage(), expected(0, true));
        assert_eq!(m.deliver(survivor).unwrap(), DATA);
        assert_eq!(m.usage(), Usage::default());
    }
}

#[test]
fn full_fanout_cannot_disclose_a_match_by_refusing_retention() {
    for mode in [Mode::Partitioned, Mode::Link] {
        let mut m = setup(mode);
        m.fanout = 1;
        m.fill(1, FILE, DATA);
        m.fill(2, FILE, DATA);
        assert_eq!(m.usage().payload, 8);
    }
}

#[test]
fn linked_and_independent_retirement_face_identical_pressure() {
    for mode in [Mode::Partitioned, Mode::Link] {
        let mut m = setup(mode);
        m.slots = 6;
        m.fill(1, FILE, DATA);
        m.fill(2, FILE, DATA);
        let first = m.pin(1, FILE).unwrap();
        let second = m.pin(1, FILE).unwrap();
        m.evict(1);
        let third = m.fetch(3, FILE, Ok(DATA)).unwrap();
        assert_eq!(m.commit(third), Ok(false));
        assert_eq!(m.deliver(first).unwrap(), DATA);
        let third = m.fetch(3, FILE, Ok(DATA)).unwrap();
        assert_eq!(m.commit(third), Ok(false));
        assert_eq!(m.deliver(second).unwrap(), DATA);
        m.fill(3, FILE, DATA);
    }
}

#[test]
fn fence_replaced_holder_and_ignore_a_lost_owner_pin() {
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    m.fill(2, FILE, DATA);
    let old = m.pin(1, FILE).unwrap();
    m.authorize(1, Some(1), 10);
    assert_eq!(m.deliver(old), Err(Error::Denied));
    let lost = m.pin(2, FILE).unwrap();
    m.restart();
    m.fill(2, FILE, DATA);
    assert_eq!(m.deliver(lost), Err(Error::Invalid));
    let current = m.pin(2, FILE).unwrap();
    assert_eq!(m.deliver(current).unwrap(), DATA);
    assert_eq!(m.usage().receipts, 3);
}

#[test]
fn comparison_cannot_disclose_a_retired_candidate() {
    for mode in [Mode::Partitioned, Mode::Link] {
        let mut m = setup(mode);
        m.slots = 3;
        m.fill(1, FILE, DATA);
        let suspended = m.fetch(2, FILE, Ok(DATA)).unwrap();
        m.evict(1);
        let third = m.fetch(3, FILE, Ok(DATA)).unwrap();
        assert_eq!(m.commit(third), Ok(false));
        m.cancel(suspended);
        m.fill(3, FILE, DATA);
    }
}

#[test]
fn incoming_copies_charge_and_release_separately() {
    let mut m = setup(Mode::Link);
    let a = m.fetch(1, FILE, Ok(DATA)).unwrap();
    let b = m.fetch(2, FILE, Ok(DATA)).unwrap();
    assert_eq!(m.in_flight(), 8);
    m.cancel(b);
    assert_eq!(m.in_flight(), 4);
    assert_eq!(m.commit(a), Ok(true));
    assert_eq!(m.in_flight(), 0);
}

#[test]
fn every_copy_must_match_its_own_scope_and_pinned_extent() {
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    assert!(matches!(m.pin(2, FILE), Err(Error::Invalid)));
    for wrong in [
        Span {
            generation: 4,
            ..FILE
        },
        Span { start: 1, ..FILE },
        Span { size: 3, ..FILE },
    ] {
        assert!(matches!(m.pin(1, wrong), Err(Error::Invalid)));
    }
    m.evict(1);
    assert_eq!(m.usage(), Usage::default());
}

#[test]
fn expiry_retires_only_the_expired_edge_and_never_renews_on_a_hit() {
    let mut m = setup(Mode::Link);
    m.authorize(1, Some(1), 3);
    m.fill(1, FILE, DATA);
    m.fill(2, FILE, DATA);
    m.advance_to(2);
    let a = m.pin(1, FILE).unwrap();
    assert_eq!(m.deliver(a).unwrap(), DATA);
    m.advance_to(3);
    // An already-expired grant offered at the current clock must fail
    // even before the next expiry sweep has a chance to run.
    m.authorize(3, Some(1), 3);
    assert!(matches!(m.fetch(3, FILE, Ok(DATA)), Err(Error::Denied)));
    assert_eq!(m.usage().logical, 4);
    assert!(matches!(m.pin(1, FILE), Err(Error::Denied)));
    let b = m.pin(2, FILE).unwrap();
    assert_eq!(m.deliver(b).unwrap(), DATA);
    m.advance_to(10);
    assert_eq!(m.usage(), Usage::default());
}

#[test]
fn conflict_fences_queued_and_subsequent_links_only_for_this_identity() {
    let mut m = setup(Mode::Link);
    m.fill(1, FILE, DATA);
    let queued = m.fetch(3, FILE, Ok(DATA)).unwrap();
    let conflict = m.fetch(2, FILE, Ok(b"abcX")).unwrap();
    assert_eq!(m.commit(conflict), Err(Error::Conflict));
    assert_eq!(m.commit(queued), Ok(false));
    m.fill(4, FILE, DATA);
    assert_eq!(m.usage().payload, 8);
    let other = Span { object: 22, ..FILE };
    m.fill(2, other, DATA);
    m.fill(3, other, DATA);
    assert_eq!(m.usage().payload, 12);
    assert_eq!(m.usage().logical, 16);
    m.restart();
    m.fill(1, FILE, DATA);
    m.fill(2, FILE, DATA);
    assert_eq!(m.usage().payload, 8);
}

#[test]
fn publication_budgets_other_plans_before_making_them_stale() {
    for mode in [Mode::Link, Mode::Partitioned] {
        for (limit, slots, expected) in [(4104, 7, false), (4108, 6, false), (4108, 7, true)] {
            let mut m = setup(mode);
            m.limit = limit;
            m.slots = slots;
            m.fill(1, FILE, DATA);
            let second = m.fetch(2, FILE, Ok(DATA)).unwrap();
            let third = m.fetch(3, FILE, Ok(DATA)).unwrap();
            assert_eq!(m.commit(second), Ok(expected));
            assert_eq!(m.commit(third), Ok(!expected));
            assert_eq!(m.usage().logical, 8);
            assert_eq!(m.in_flight(), 0);
        }
    }
}

#[test]
fn narrower_policy_during_a_fill_keeps_an_independent_copy() {
    for disable_linking in [false, true] {
        let mut m = setup(Mode::Link);
        m.fanout = 2;
        m.fill(1, FILE, DATA);
        let request = m.fetch(2, FILE, Ok(DATA)).unwrap();
        if disable_linking {
            m.mode = Mode::Partitioned;
        } else {
            m.fanout = 1;
        }
        assert_eq!(m.commit(request), Ok(true));
        assert_eq!(m.usage().payload, 8);
        assert_eq!(m.comparisons, 0);
        m.evict(1);
        assert_eq!(m.usage().payload, 4);
        m.evict(2);
        assert_eq!(m.usage(), Usage::default());
    }
}
