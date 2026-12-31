//! Equalize physical occupancy without installing another file or edge.
use super::{drain, setup, Binding, Demand, Owner, Peer, DATA, OVERHEAD, PEER, READER};
use std::mem::size_of_val;
use std::sync::Arc;

#[test]
fn warm_copy_holds_the_same_credit_with_or_without_physical_padding() {
    for (peer, pad) in [
        (Peer::Unrelated, false),
        (Peer::Resident, false),
        (Peer::Resident, true),
    ] {
        let mut owner = setup(2, peer, Demand::Warm);
        let linked = peer == Peer::Resident;
        let padding = pad.then(|| owner.physical.reserve(4).unwrap());
        let physical_units = if linked && !pad { 1 } else { 2 };
        let check = |owner: &Owner, execution: u64| {
            for (book, count) in [(&owner.logical, 2), (&owner.physical, physical_units)] {
                let (records, usage, _) = book.stats();
                assert_eq!(records, 4 + count + usize::from(execution != 0));
                assert_eq!(usage.retention, 4 * OVERHEAD + 4 * count as u64);
                assert_eq!(usage.execution, execution);
            }
            assert_eq!(owner.pins.stats().1.execution, u64::from(execution != 0));
        };
        check(&owner, 0);
        let before = (owner.logical.snapshot(), owner.physical.snapshot());
        let pin = owner
            .access_bound(READER, &Binding::approved(), 0, 4)
            .unwrap()
            .expect("warm hit");
        assert_eq!(pin.parts.len(), 1);
        assert_eq!(pin.parts.capacity(), 1);
        assert_eq!(pin.output.capacity(), DATA.len());
        let reader = &owner.files[&READER].extents[&0].payload;
        let donor = &owner.files[&PEER].extents[&0].payload;
        assert!(Arc::ptr_eq(&pin.parts[0].0, reader));
        assert!(!Arc::ptr_eq(reader, donor));
        assert_eq!(Arc::ptr_eq(&pin.parts[0].0.body, &donor.body), linked);
        let cost = (size_of_val(&pin.parts[0]) + DATA.len()) as u64;
        check(&owner, cost);
        let prepared = owner.prepare(pin).unwrap();
        check(&owner, cost);
        assert_eq!(owner.finish(prepared).unwrap(), DATA);
        check(&owner, 0);
        assert_eq!(
            (owner.logical.snapshot(), owner.physical.snapshot()),
            before
        );

        drop(padding);
        drain(owner);
    }
}
