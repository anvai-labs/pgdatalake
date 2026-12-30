use super::*;
use oracle::Oracle;

const OBJECT: &[u8; 16] = b"abcdefghijklmnop";

fn check(owner: &Owner, model: &Oracle) {
    let expected = model.receipts();
    assert_eq!(owner.logical.receipts(), expected);
    assert_eq!(owner.physical.receipts(), expected);
    for scope in 1..=2 {
        for start in 0..16 {
            for end in start + 1..=16 {
                let got = owner
                    .hold(scope, start, end)
                    .and_then(|pin| owner.deliver(pin));
                assert_eq!(got, model.read(scope, start, end), "{scope} {start}..{end}");
            }
        }
    }
}

#[test]
fn displaced_fill_retries_with_new_charges_and_old_copies() {
    let mut owner = Owner::new(65_536, 64);
    let mut model = Oracle::default();
    let binding = Binding::approved();
    for (start, data) in [(2, &OBJECT[2..3]), (5, &OBJECT[5..7])] {
        fill(&mut owner, 1, start, data).unwrap();
        model.fill(1, start, data);
        check(&owner, &model);
    }
    let old = owner.stage(1, &binding, 0, OBJECT).unwrap();
    assert_eq!(
        owner.physical.receipts(),
        [1, 2, 2, 2, 9, 1024, 1024, 1024, 1024, 1024, 1024]
    );
    // Retire a whole file while a spill copy and a staged plan exist.
    let spill = owner.hold(1, 2, 3).unwrap();
    let held = model.hold(1, 2, 3).unwrap();
    owner.discard(1);
    model.discard(1);
    assert_eq!(owner.commit(old.compare()), Err(Error::Stale));
    check(&owner, &model);
    fill(&mut owner, 1, 0, OBJECT).unwrap();
    model.fill(1, 0, OBJECT);
    check(&owner, &model);
    assert_eq!(owner.deliver(spill).unwrap(), b"c");
    model.release(held);
    check(&owner, &model);
    owner.discard(1);
    model.discard(1);
    check(&owner, &model);
}

#[test]
fn every_reservation_is_atomic_across_multiple_holes() {
    for slots in 1..=12 {
        let mut owner = Owner::new(65_536, slots);
        let mut model = Oracle::default();
        for (start, data, required) in [
            (2, &OBJECT[2..3], 4),
            (5, &OBJECT[5..6], 6),
            (0, &OBJECT[..9], 12),
        ] {
            if slots < required {
                assert_eq!(fill(&mut owner, 1, start, data), Err(Error::Full));
                check(&owner, &model);
                break;
            }
            fill(&mut owner, 1, start, data).unwrap();
            model.fill(1, start, data);
            check(&owner, &model);
        }
    }
}

#[test]
fn independent_trace_checks_overlap_pins_and_last_release() {
    let mut model = Oracle::default();
    let mut owner = Owner::new(65_536, 64);
    let mut pins = Vec::new();
    for (scope, start, end) in [
        (1, 2, 3),
        (1, 5, 6),
        (1, 0, 9),
        (2, 0, 9),
        (1, 9, 16),
        (2, 9, 16),
    ] {
        let data = &OBJECT[start..end];
        fill(&mut owner, scope, start as u64, data).unwrap();
        model.fill(scope, start as u64, data);
        check(&owner, &model);
        assert_eq!(
            fill(&mut owner, scope, start as u64, data),
            Err(Error::Covered)
        );
        check(&owner, &model);
    }
    for (scope, start, end) in [(1, 1, 12), (1, 4, 6), (2, 2, 5)] {
        pins.push((
            owner.hold(scope, start, end).unwrap(),
            model.hold(scope, start, end).unwrap(),
        ));
        check(&owner, &model);
    }
    for (scope, start) in [
        (1, 2),
        (1, 3),
        (2, 0),
        (1, 0),
        (1, 9),
        (1, 5),
        (1, 6),
        (2, 9),
    ] {
        owner.retire(scope, start);
        model.retire(scope, start);
        check(&owner, &model);
    }
    for (pin, id) in pins {
        drop(pin);
        model.release(id);
        check(&owner, &model);
    }
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
}

#[test]
fn one_byte_short_cancellation_and_competing_publishers() {
    let mut owner = Owner::new(2051, 8);
    let mut model = Oracle::default();
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Full));
    assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
    check(&owner, &model);
    owner.resize(2052);
    let staged = owner.stage(1, &Binding::approved(), 0, b"abcd").unwrap();
    assert_eq!(owner.physical.receipts(), [4, 1024, 1024]);
    drop(staged);
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    check(&owner, &model);
    owner.resize(8192);
    let delayed = owner.stage(1, &Binding::approved(), 0, b"abcd").unwrap();
    fill(&mut owner, 1, 1, b"b").unwrap();
    assert_eq!(owner.commit(delayed.compare()), Err(Error::Stale));
    model.fill(1, 1, b"b");
    check(&owner, &model);
    assert!(owner.hold(1, 0, 4).is_none());
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    model.fill(1, 0, b"abcd");
    check(&owner, &model);
    owner.discard(1);
    model.discard(1);
    check(&owner, &model);
}

#[test]
fn physical_refusal_after_logical_grant_rolls_back_exactly() {
    for slots in 2..=4 {
        let mut owner = Owner::new(8192, slots);
        let grant = owner.physical.reserve(1).unwrap();
        assert_eq!(fill(&mut owner, 1, 0, b"a"), Err(Error::Full));
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), [1]);
        assert!(owner.hold(1, 0, 1).is_none());
        drop(grant);
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn no_charge_for_bad_bounds_or_replacement_under_the_same_scope() {
    let mut owner = Owner::new(8192, 8);
    for (offset, data) in [(0, &b""[..]), (u64::MAX, b"a"), (15, b"ab")] {
        assert_eq!(fill(&mut owner, 1, offset, data), Err(Error::Invalid));
    }
    assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
    fill(&mut owner, 1, 0, b"abc").unwrap();
    let mut changed = Binding::approved();
    changed.generation += 1;
    assert!(matches!(
        owner.stage(1, &changed, 3, b"d"),
        Err(Error::Invalid)
    ));
    assert_eq!(owner.logical.receipts(), [3, 1024, 1024]);
}
