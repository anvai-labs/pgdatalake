//! Outstanding funding survives synthetic RAM loss in both views.
use super::*;
use crate::memory::admission::AdmissionError;

#[test]
fn preflight_includes_both_table_buffers_and_checks_bounds() {
    let slots = 9;
    let control = Owner::hosted_control_bytes(slots).unwrap();
    assert!(
        control
            >= Owner::control_bytes(slots).unwrap()
                + 2 * crate::memory::host::table_bytes(slots).unwrap()
    );
    assert!(Owner::try_hosted(8192, slots, 25, control - 1).is_none());
    assert!(Owner::try_hosted(8192, slots, 25, control).is_some());
    for bad in [0, 1025, usize::MAX] {
        assert!(Owner::hosted(1, bad, 0).is_none());
    }
    assert!(Owner::hosted(1, slots, 101).is_none());
    let owner = Owner::hosted(u64::MAX, slots, 100).unwrap();
    assert!(owner.logical.reserve(1).is_none());
    assert!(owner.drain(u64::MAX).is_some());
}

#[test]
fn restart_fences_old_messages_and_results_but_keeps_unsettled_costs() {
    for limit in [0, 2] {
        let mut owner = Owner::hosted(16384, 16, 25).unwrap();
        owner.set_limit(limit);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        let prepared = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        let plan = owner
            .stage(2, &Binding::approved(), 0, b"abcd")
            .unwrap()
            .compare();
        owner.physical.delay_releases(true);
        drop(owner.drain(1).unwrap());
        let stale = owner.physical.pending_releases().pop().unwrap();
        let logical = owner.logical.snapshot();
        let physical = owner.physical.snapshot();
        owner.resize(0);
        owner.restart();
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
        assert_eq!(stale.acknowledge(), Err(AdmissionError::StaleEpoch));
        assert!(owner.finish(prepared).is_none());
        assert_eq!(owner.commit(plan), Err(Error::Stale));
        assert!(owner.files.is_empty());
        assert_eq!(owner.pins.receipts(), Vec::<u64>::new());
        assert_eq!(owner.logical.snapshot(), logical);
        assert_eq!(owner.physical.snapshot(), physical);
        owner.physical.delay_releases(false);
        assert_eq!(owner.physical.retry_releases(), physical.len());
        assert_eq!(owner.physical.snapshot(), Vec::new());
        assert_eq!(owner.logical.snapshot(), Vec::new());
        assert!(owner.drain(1).is_none());
        owner.resize(16384);
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        assert_eq!(stale.acknowledge(), Err(AdmissionError::StaleEpoch));
        assert_eq!(
            owner.deliver(owner.hold(2, 0, 4).unwrap()).unwrap(),
            b"abcd"
        );
    }
}
