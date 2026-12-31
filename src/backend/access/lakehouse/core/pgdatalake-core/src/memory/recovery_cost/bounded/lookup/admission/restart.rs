//! Stop the real writer at its marker, discard its private state and reopen
//! the table. This is an in-process restart, with no live-owner rollback.
use super::*;
use crate::memory::host::{
    commit_probe::{Edge, OBSERVER},
    record_offset, R_PSEQ,
};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

struct Stopped(Edge);

fn stop_at(edge: Edge, operation: impl FnOnce()) {
    fn stop(observed: Edge) {
        resume_unwind(Box::new(Stopped(observed)));
    }
    // Publish observes Prepared first. For a post-marker stop, arm the
    // trap on that first callback and check which edge actually fired.
    let observer: fn(Edge) = match edge {
        Edge::Prepared => stop,
        Edge::Published => |_| OBSERVER.set(Some(stop)),
    };
    let previous = OBSERVER.replace(Some(observer));
    let result = catch_unwind(AssertUnwindSafe(operation));
    OBSERVER.set(previous);
    let payload = result.expect_err("writer missed the expected marker");
    if !matches!(payload.downcast_ref::<Stopped>(), Some(Stopped(at)) if *at == edge) {
        resume_unwind(payload);
    }
}

#[test]
fn restart_keeps_the_identifier_frontier_on_both_sides_of_publication() {
    for (edge, release, booked) in [
        (Edge::Prepared, false, false),
        (Edge::Published, false, true),
        (Edge::Prepared, true, true),
        (Edge::Published, true, false),
    ] {
        let mut image = table();
        let mut writer = attach(&mut image, 1);
        let own = writer.owner_generation;
        let target = writer.limits();
        let holder = Holder::Backend(backend(77, 103));
        let base = writer
            .reserve(holder, Class::Execution, sized(3), 1)
            .unwrap();
        let id = ReservationId::from(base.get() + 1);
        let grant =
            |host: &mut Host<'_>| host.reserve(holder, Class::Retention, sized(9), 2).unwrap();
        if release {
            assert_eq!(grant(&mut writer), id);
        }
        let prior = u64_at(writer.bytes, O_COMMIT);
        stop_at(edge, move || {
            if release {
                writer.release(holder, id).unwrap();
            } else {
                grant(&mut writer);
            }
        });
        let pending = record_offset(8, 1).unwrap() + R_PSEQ;
        assert_eq!(u64_at(&image, pending), prior + 1);
        assert_eq!(
            u64_at(&image, O_COMMIT),
            prior + u64::from(edge == Edge::Published)
        );
        assert_eq!(u64_at(&image, O_NEXT_ID), id.get() + 1);

        let mut funding = AdmissionLedger::new(
            1,
            limits(layout(8).unwrap().get(), 0),
            NonZeroUsize::new(1).unwrap(),
        );
        let mut gate = Gate::open(&image, 8, 2, target, own, &mut funding).unwrap();
        let mut host = attach(&mut image, 2);
        let expected = Usage {
            retention: if booked { 9 } else { 0 },
            execution: 3,
        };
        assert_eq!(gate.usage(), expected);
        assert_eq!(host.usage(), expected);
        assert_eq!(gate.index.get(id).is_some(), booked);
        assert_eq!(host.reservation(id).is_some(), booked);
        assert_eq!(gate.next_id, id.get() + 1);

        // Even an unpublished grant consumed its ID. A late receipt for
        // that ID must never release a successor occupying the same slot.
        let next = ReservationId::from(id.get() + 1);
        assert_eq!(
            gate.reserve(2, holder, Class::Execution, sized(4), 3),
            Ok(next)
        );
        assert_eq!(
            host.reserve(holder, Class::Execution, sized(4), 3),
            Ok(next)
        );
        assert_eq!(gate.acknowledge_release(2, holder, id), Ok(booked));
        assert_eq!(host.release(holder, id), Ok(booked));
        let reopened = attach(host.into_table(), 3);
        assert_eq!(reopened.usage(), gate.usage());
        assert_eq!(reopened.usage().execution, 7);
        assert!(reopened.reservation(next).is_some());
        assert!(gate.index.get(next).is_some());
        assert!(funding
            .acknowledge_release(1, Holder::Owner, gate.retire())
            .unwrap());
    }
}
