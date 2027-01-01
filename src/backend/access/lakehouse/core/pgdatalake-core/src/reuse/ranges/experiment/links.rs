//! Script independently verified complete responses. A cold fill in a second
//! scope always supplies its own bytes, including when the directory matches.
use super::*;

fn experiment(limit: usize) -> Owner {
    let mut owner = Owner::new(65_536, 64);
    owner.set_limit(limit);
    owner
}

#[test]
fn two_independent_demands_one_backing_and_last_pin() {
    let mut owner = experiment(2);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    assert!(owner.hold(2, 0, 4).is_none());
    fill(&mut owner, 2, 0, b"abcd").unwrap();
    assert_eq!(owner.logical.receipts(), [4, 4, 1024, 1024, 1024, 1024]);
    assert_eq!(owner.physical.receipts(), [4, 1024, 1024, 1024, 1024]);
    let pin = owner.hold(1, 1, 3).unwrap();
    owner.discard(1);
    assert_eq!(owner.logical.receipts(), [4, 4, 1024, 1024]);
    assert_eq!(owner.physical.receipts(), [4, 1024, 1024]);
    assert_eq!(
        owner.deliver(owner.hold(2, 0, 4).unwrap()).unwrap(),
        b"abcd"
    );
    owner.discard(2);
    assert_eq!(owner.physical.receipts(), [4]);
    fill(&mut owner, 3, 0, b"abcd").unwrap();
    assert_eq!(owner.physical.receipts(), [4, 4, 1024, 1024]);
    assert_eq!(owner.deliver(pin).unwrap(), b"bc");
    owner.discard(3);
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
}

#[test]
fn same_tag_and_length_but_conflicting_final_byte() {
    let mut owner = experiment(2);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    let old = owner.hold(1, 0, 4).unwrap();
    assert_eq!(fill(&mut owner, 2, 0, b"abcX"), Err(Error::Conflict));
    assert!(owner.deliver(old).is_none());
    owner.restart();
    assert_eq!(fill(&mut owner, 2, 0, b"abcd"), Err(Error::Conflict));
    assert!(owner.hold(2, 0, 4).is_none());
}

#[test]
fn partial_fills_unknown_domains_and_representations_stay_independent() {
    let mut owner = experiment(8);
    let binding = Binding::approved();
    for (scope, value) in [
        (1, binding),
        (
            2,
            Binding {
                domain: None,
                ..binding
            },
        ),
        (
            3,
            Binding {
                representation: 2,
                ..binding
            },
        ),
        (
            4,
            Binding {
                generation: 2,
                ..binding
            },
        ),
        (5, Binding { tag: 2, ..binding }),
    ] {
        let stage = owner.stage(scope, &value, 0, b"abcd").unwrap();
        owner.commit(stage.compare()).unwrap();
    }
    fill(&mut owner, 6, 0, b"ab").unwrap();
    fill(&mut owner, 6, 0, b"abcd").unwrap();
    fill(&mut owner, 7, 2, b"cd").unwrap();
    // The tail of the partial fill is never indexed as a complete response.
    assert_eq!(owner.logical.receipts(), owner.physical.receipts());
    assert_eq!(
        owner.hold(6, 0, 4).and_then(|p| owner.deliver(p)).unwrap(),
        b"abcd"
    );
}

#[test]
fn stale_compares_fanout_changes_and_restart_preserve_ownership() {
    let mut owner = experiment(3);
    let binding = Binding::approved();
    let delayed = owner.stage(1, &binding, 0, b"xyz").unwrap();
    fill(&mut owner, 2, 0, b"xyz").unwrap();
    assert_eq!(owner.commit(delayed.compare()), Err(Error::Stale));
    let comparing = owner.stage(1, &binding, 0, b"xyz").unwrap();
    owner.discard(2);
    assert_eq!(owner.physical.receipts(), [3, 3, 1024, 1024]);
    assert_eq!(owner.commit(comparing.compare()), Err(Error::Stale));
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    fill(&mut owner, 1, 0, b"xyz").unwrap();
    let staged = owner.stage(2, &binding, 0, b"xyz").unwrap().compare();
    owner.set_limit(1);
    assert_eq!(owner.commit(staged), Err(Error::Stale));
    fill(&mut owner, 2, 0, b"xyz").unwrap();
    assert_eq!(owner.logical.receipts(), owner.physical.receipts());
    let staged = owner.stage(3, &binding, 0, b"xyz").unwrap();
    let copy = owner.hold(2, 0, 2).unwrap();
    owner.restart();
    assert!(owner.deliver(copy).is_none());
    assert_eq!(owner.commit(staged.compare()), Err(Error::Stale));
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
}

#[test]
fn revocation_fences_pending_work_and_held_copies_only_for_that_scope() {
    let mut owner = experiment(2);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    fill(&mut owner, 2, 0, b"abcd").unwrap();
    let first = owner.hold(1, 0, 4).unwrap();
    let second = owner.hold(2, 0, 4).unwrap();
    let delayed = owner.stage(1, &Binding::approved(), 4, b"ef").unwrap();
    owner.revoke(1);
    assert_eq!(owner.commit(delayed.compare()), Err(Error::Denied));
    assert!(owner.deliver(first).is_none());
    assert_eq!(owner.deliver(second).unwrap(), b"abcd");
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Denied));
    assert_eq!(owner.physical.receipts(), [4, 1024, 1024]);
    owner.restart();
    assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Denied));
    assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
}

#[test]
fn linked_savings_do_not_change_pressure_or_victims() {
    // Ten retention grants plus the ledger's execution slot. Three
    // independent files fit with one comparison in progress.
    for limit in [0, 2] {
        let mut owner = Owner::new(8192, 11);
        owner.set_limit(limit);
        for scope in 1..=3 {
            fill(&mut owner, scope, 0, b"abc").unwrap();
        }
        // At the reference limit the third remains independently funded.
        assert_eq!(
            owner.physical.receipts().len(),
            if limit == 0 { 9 } else { 8 }
        );
        assert_eq!(owner.logical.receipts().len(), 9);
        assert_eq!(fill(&mut owner, 4, 0, b"abc"), Err(Error::Full));
        let copy = owner.access(1, 0, 3).unwrap();
        assert_eq!(owner.evict_oldest(), Some(2));
        fill(&mut owner, 4, 0, b"abc").unwrap();
        let pin = owner.access(3, 0, 2).unwrap();
        assert_eq!(owner.evict_oldest(), Some(1));
        assert_eq!(fill(&mut owner, 5, 0, b"abc"), Err(Error::Full));
        drop(copy);
        fill(&mut owner, 5, 0, b"abc").unwrap();
        owner.resize(1);
        assert_eq!(fill(&mut owner, 6, 0, b"abc"), Err(Error::Full));
        for expected in [4, 3, 5] {
            assert_eq!(owner.evict_oldest(), Some(expected));
        }
        assert_eq!(owner.evict_oldest(), None);
        assert_eq!(owner.logical.receipts(), [3]);
        assert_eq!(owner.physical.receipts(), [3]);
        drop(pin);
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn same_headroom_while_a_comparison_is_suspended() {
    for limit in [0, 2] {
        let mut owner = Owner::new(8192, 8);
        owner.set_limit(limit);
        fill(&mut owner, 1, 0, b"xyz").unwrap();
        let staged = owner.stage(2, &Binding::approved(), 0, b"xyz").unwrap();
        owner.discard(1);
        assert_eq!(owner.logical.receipts(), [3, 3, 1024, 1024]);
        assert_eq!(fill(&mut owner, 3, 0, b"xyz"), Err(Error::Full));
        drop(staged);
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
        fill(&mut owner, 3, 0, b"xyz").unwrap();
    }
}

#[test]
fn held_copies_stop_at_the_slot_bound_and_recover_on_cancellation() {
    let mut owner = Owner::new(8192, 4);
    fill(&mut owner, 1, 0, b"ab").unwrap();
    let pins: Vec<_> = (0..4).map(|_| owner.hold(1, 0, 2).unwrap()).collect();
    assert!(owner.hold(1, 0, 2).is_none());
    drop(pins);
    assert!(owner.hold(1, 0, 2).is_some());
}

#[test]
fn compare_across_unlink_and_retry_cannot_revive_old_bytes() {
    let mut owner = experiment(3);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    let in_flight = owner.stage(2, &Binding::approved(), 0, b"abc").unwrap();
    // Wait for the last unlink and a replacement at the same coordinates.
    let (tx, rx) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|threads| {
        let worker = threads.spawn(move || {
            rx.recv().unwrap();
            in_flight.compare()
        });
        owner.discard(1);
        fill(&mut owner, 1, 0, b"abc").unwrap();
        tx.send(()).unwrap();
        let delayed = worker.join().unwrap();
        assert_eq!(owner.commit(delayed), Err(Error::Stale));
    });
    assert_eq!(owner.physical.receipts(), [3, 1024, 1024]);
    assert!(owner.hold(2, 0, 3).is_none());
    fill(&mut owner, 2, 0, b"abc").unwrap();
    assert_eq!(owner.physical.receipts(), [3, 1024, 1024, 1024, 1024]);
}

#[test]
fn conflict_is_local_and_survives_concurrent_retirement() {
    let mut owner = experiment(3);
    let good = Binding {
        path: 2,
        ..Binding::approved()
    };
    let other = owner.stage(3, &good, 0, b"wxyz").unwrap();
    owner.commit(other.compare()).unwrap();
    let safe = owner.hold(3, 0, 3).unwrap();
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    let wrong = owner.stage(2, &Binding::approved(), 0, b"abcX").unwrap();
    owner.discard(1);
    assert_eq!(owner.commit(wrong.compare()), Err(Error::Conflict));
    assert_eq!(owner.deliver(safe).unwrap(), b"wxy");
    let next = owner.stage(4, &good, 0, b"wxyz").unwrap();
    owner.commit(next.compare()).unwrap();
    assert_eq!(owner.physical.receipts(), [4, 1024, 1024, 1024, 1024]);
    owner.restart();
    let other = owner.stage(3, &good, 0, b"wxyz").unwrap();
    owner.commit(other.compare()).unwrap();
    assert!(matches!(
        owner.stage(2, &Binding::approved(), 1, b"bc"),
        Err(Error::Conflict)
    ));
}

#[test]
fn full_host_fence_table_closes_enrollment_but_preserves_independent_reads() {
    let mut owner = experiment(3);
    owner.conflict.lock().unwrap().limit = 1;
    let independent = Binding {
        domain: None,
        ..Binding::approved()
    };
    let plain = owner.stage(9, &independent, 0, b"unlinked").unwrap();
    owner.commit(plain.compare()).unwrap();
    for path in [1, 2] {
        let input = Binding {
            path,
            ..Binding::approved()
        };
        let scope = u8::try_from(path).unwrap();
        let first = owner.stage(scope, &input, 0, b"xyz").unwrap();
        owner.commit(first.compare()).unwrap();
        let bad = owner.stage(3, &input, 0, b"xy!").unwrap();
        assert_eq!(owner.commit(bad.compare()), Err(Error::Conflict));
    }
    let next = Binding {
        path: 3,
        ..Binding::approved()
    };
    assert!(matches!(
        owner.stage(4, &next, 0, b"abc"),
        Err(Error::Conflict)
    ));
    assert_eq!(
        owner.deliver(owner.hold(9, 0, 8).unwrap()).unwrap(),
        b"unlinked"
    );
    owner.restart();
    assert!(matches!(
        owner.stage(4, &next, 0, b"abc"),
        Err(Error::Conflict)
    ));
}

#[test]
fn independent_and_linked_arms_have_identical_scoped_traces() {
    let mut control = experiment(0);
    let mut linked = experiment(3);
    let mut model = oracle::Oracle::default();
    let data = b"abcdefghijklmnop";
    let mut held = Vec::new();
    let mut seed = 17u32;
    let mut savings = false;
    for step in 0..512 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let scope = (seed >> 30) as u8;
        let start = u64::from((seed >> 16) % 16);
        let end = (start + 1 + u64::from(seed % 5)).min(16);
        match step % 12 {
            1 => {
                let expected = model.hold(scope, start, end);
                let a = control.access(scope, start, end);
                let b = linked.access(scope, start, end);
                assert_eq!(a.is_some(), expected.is_some());
                assert_eq!(b.is_some(), expected.is_some());
                if let Some(id) = expected {
                    held.push((id, a.unwrap(), b.unwrap(), start, end));
                }
            }
            3 => {
                control.retire(scope, start);
                linked.retire(scope, start);
                model.retire(scope, start);
            }
            7 => {
                let victim = control.evict_oldest();
                assert_eq!(linked.evict_oldest(), victim);
                if let Some(id) = victim {
                    model.discard(id);
                }
            }
            9 => {
                if let Some((id, a, b, from, to)) = held.pop() {
                    let expected =
                        &data[usize::try_from(from).unwrap()..usize::try_from(to).unwrap()];
                    assert_eq!(control.deliver(a).unwrap(), expected);
                    assert_eq!(linked.deliver(b).unwrap(), expected);
                    model.release(id);
                }
            }
            _ => {
                let bytes = &data[usize::try_from(start).unwrap()..end as usize];
                let result = fill(&mut control, scope, start, bytes);
                assert_eq!(fill(&mut linked, scope, start, bytes), result);
                if result.is_ok() {
                    model.fill(scope, start, bytes);
                }
            }
        }
        let expected = model.receipts();
        assert_eq!(control.logical.receipts(), expected);
        assert_eq!(control.physical.receipts(), expected);
        assert_eq!(linked.logical.receipts(), expected);
        savings |= linked.physical.receipts().len() < expected.len();
        assert_eq!(control.order, linked.order);
        for id in 0..4 {
            let observed = linked
                .hold(id, start, end)
                .and_then(|pin| linked.deliver(pin));
            assert_eq!(observed, model.read(id, start, end));
        }
    }
    assert!(savings);
    linked.restart();
    assert_eq!(linked.physical.receipts(), Vec::<u64>::new());
}

#[test]
fn conflict_in_covered_bytes_cannot_splice_a_verified_response() {
    for (offset, data) in [(0, &b"aXcY"[..]), (1, b"X"), (0, b"aX")] {
        let mut owner = experiment(2);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        fill(&mut owner, 2, 0, b"ab").unwrap();
        let before = owner.physical.receipts();
        let pin = owner.hold(2, 0, 2).unwrap();
        let queued = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        assert_eq!(fill(&mut owner, 2, offset, data), Err(Error::Conflict));
        assert_eq!(owner.commit(queued.compare()), Err(Error::Conflict));
        assert_eq!(owner.physical.receipts(), before);
        assert!(owner.hold(2, 0, 4).is_none());
        assert!(owner.deliver(pin).is_none());
        owner.restart();
        assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
    }
}

#[test]
fn disagreement_on_late_island_precedes_credit_refusal() {
    let mut owner = experiment(2);
    fill(&mut owner, 1, 0, b"ab").unwrap();
    fill(&mut owner, 1, 4, b"ef").unwrap();
    owner.resize(1);
    assert_eq!(fill(&mut owner, 1, 1, b"bcdXfg"), Err(Error::Conflict));
    assert_eq!(owner.physical.receipts(), [2, 2, 1024, 1024, 1024]);
}

#[test]
fn unapproved_scope_cannot_fence_a_peer() {
    let mut owner = experiment(2);
    let plain = Binding {
        domain: None,
        ..Binding::approved()
    };
    for scope in [1, 2] {
        let stage = owner.stage(scope, &plain, 0, b"abc").unwrap();
        owner.commit(stage.compare()).unwrap();
    }
    assert!(matches!(
        owner.stage(1, &plain, 1, b"X"),
        Err(Error::Conflict)
    ));
    assert!(owner.hold(1, 0, 1).is_none());
    assert_eq!(owner.deliver(owner.hold(2, 0, 3).unwrap()).unwrap(), b"abc");
}

#[test]
fn enrolling_cannot_resurrect_a_fenced_partitioned_file() {
    let mut owner = Owner::new(65_536, 64);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    assert_eq!(fill(&mut owner, 1, 0, b"x"), Err(Error::Conflict));
    owner.set_limit(2);
    fill(&mut owner, 2, 0, b"abc").unwrap();
    assert_eq!(owner.logical.receipts(), owner.physical.receipts());
    assert!(owner.hold(1, 0, 3).is_none());
}

#[test]
fn zero_fanout_cannot_downgrade_a_known_object_conflict() {
    for limit in [0, 1, 2] {
        let mut owner = experiment(3);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        assert_eq!(owner.physical.receipts(), [4, 1024, 1024, 1024, 1024]);
        let copy = owner.hold(2, 0, 4).unwrap();
        owner.set_limit(limit);
        let staged = owner.stage(3, &Binding::approved(), 0, b"abcd").unwrap();
        assert_eq!(fill(&mut owner, 1, 0, b"abcX"), Err(Error::Conflict));
        assert_eq!(owner.commit(staged.compare()), Err(Error::Conflict));
        owner.discard(1);
        owner.set_limit(3);
        assert!(owner.deliver(copy).is_none());
        assert!(owner.hold(2, 0, 4).is_none());
        assert_eq!(fill(&mut owner, 3, 0, b"abcd"), Err(Error::Conflict));
        owner.restart();
        assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
    }
}

#[test]
fn zero_limit_on_an_enrolled_binding_keeps_its_object_fence() {
    let mut owner = experiment(0);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    assert_eq!(fill(&mut owner, 1, 0, b"x"), Err(Error::Conflict));
    owner.set_limit(2);
    assert_eq!(fill(&mut owner, 2, 0, b"abc"), Err(Error::Conflict));
    assert_eq!(owner.physical.receipts(), [3, 1024, 1024]);
}

#[test]
fn enrollment_does_not_index_previous_partitioned_fills() {
    let mut owner = Owner::new(65_536, 64);
    fill(&mut owner, 1, 0, b"abc").unwrap();
    let copy = owner.hold(1, 0, 3).unwrap();
    owner.set_limit(2);
    assert!(owner.deliver(copy).is_none());
    assert!(owner.hold(1, 0, 3).is_none());
    fill(&mut owner, 2, 0, b"abc").unwrap();
    assert_eq!(owner.logical.receipts(), owner.physical.receipts());
}

#[test]
fn fanout_never_controls_evidence_comparison() {
    for initial in 0..=3 {
        for next in 0..=3 {
            for newcomer in [0, 4] {
                let mut owner = experiment(initial);
                fill(&mut owner, 1, 0, b"abcd").unwrap();
                fill(&mut owner, 2, 0, b"abcd").unwrap();
                let pin = owner.hold(1, 0, 4).unwrap();
                owner.set_limit(next);
                let before = owner.physical.receipts();
                assert_eq!(
                    fill(&mut owner, newcomer, 0, b"abcX"),
                    Err(Error::Conflict),
                    "limit {initial} to {next}, scope {newcomer}"
                );
                assert_eq!(owner.physical.receipts(), before);
                owner.set_limit(3);
                assert!(owner.deliver(pin).is_none());
                assert_eq!(fill(&mut owner, 3, 0, b"abcX"), Err(Error::Conflict));
                owner.restart();
                assert_eq!(fill(&mut owner, 1, 0, b"abcd"), Err(Error::Conflict));
                assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
                assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
            }
        }
    }
}

#[test]
fn fanout_uses_only_the_decisive_prefix_after_finding_a_donor() {
    // Every nonempty pattern of edges sharing a donor among eight files.
    for pattern in 1..=u8::MAX {
        let matches = pattern.count_ones() as usize;
        for limit in (0..=9).chain([usize::MAX]) {
            let mut visits = 0;
            let edges = (0..8).map(|i| {
                visits += 1;
                pattern & (1 << i) != 0
            });
            let link = below_fanout_limit(limit, edges);
            assert_eq!(link, matches < limit);
            // Before any visit the donor supplies a lower bound of one.
            // Afterwards the seen matches and unseen files bound the count.
            let decisive = (0..=8).find(|&n| {
                let seen = (u16::from(pattern) & ((1_u16 << n) - 1)).count_ones() as usize;
                seen.max(1) >= limit || seen + (8 - n) < limit
            });
            assert_eq!(
                Some(visits),
                decisive,
                "pattern {pattern:08b}, limit {limit}"
            );
        }
    }
}

#[test]
fn a_fenced_edge_counts_until_retirement_but_a_detached_pin_does_not() {
    let mut owner = experiment(2);
    fill(&mut owner, 1, 0, b"abcd").unwrap();
    fill(&mut owner, 2, 0, b"abcd").unwrap();
    let held = owner.hold(1, 0, 4).unwrap();
    // Model a scoped fence before removal. Only scope 2 may donate.
    owner.conflict.lock().unwrap().isolated[1] = true;
    let binding = Binding::approved();
    let full = owner.stage(3, &binding, 0, b"abcd").unwrap();
    assert!(!full.candidate.as_ref().unwrap().link);
    owner.commit(full.compare()).unwrap();
    let body = |scope| Arc::as_ptr(&owner.files[&scope].extents[&0].payload.body);
    assert_eq!(body(1), body(2));
    assert_ne!(body(2), body(3));

    // The independent copy has the same coordinates but a different body.
    owner.discard(1);
    fill(&mut owner, 4, 0, b"abcd").unwrap();
    assert!(Arc::ptr_eq(
        &owner.files[&2].extents[&0].payload.body,
        &owner.files[&4].extents[&0].payload.body,
    ));
    assert!(owner.deliver(held).is_none());
    // Even an unlimited fanout cannot turn a fenced file into a donor.
    owner.set_limit(usize::MAX);
    owner.conflict.lock().unwrap().isolated[2..=4].fill(true);
    let independent = owner.stage(5, &binding, 0, b"abcd").unwrap();
    assert!(independent.candidate.is_none());
    drop(independent);
    for scope in 2..=4 {
        owner.discard(scope);
    }
    for book in [&owner.logical, &owner.physical, &owner.pins] {
        assert_eq!(book.snapshot(), Vec::new());
    }
}
