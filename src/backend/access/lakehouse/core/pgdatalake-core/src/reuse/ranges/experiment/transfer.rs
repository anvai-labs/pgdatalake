//! A paused receiver stays funded independently of the replacement
//! owner's file grant and the provider's generation check.
use super::*;
use crate::memory::admission::{
    AdmissionError, BackendGeneration, Class, Holder, Limits, ReservationId,
};
use crate::memory::host::{table_bytes, Host as Table, HostError, Interrupt};
use crate::reuse::ranges::experiment::{
    peers::{receive, KEY},
    recovery::{attach, SLOTS},
};
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;

#[test]
fn resume_keeps_the_file_pin_without_inheriting_a_positive_check() {
    let (mut host, [ctx, _]) = Host::new(2);
    let file = Binding::approved();
    let opened = host.issue(&ctx, &file).unwrap();
    assert!(matches!(
        Lease::resume(&opened, &Binding { path: 2, ..file }),
        Err(Error::Denied)
    ));
    let mut provider = Provider::default();
    let mut lease = Lease::resume(&opened, &file).unwrap();
    assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
    assert_eq!(provider.calls, [Data(0..4, Some(file.generation))]);
    provider.calls.clear();
    let mut lease = Lease::resume(&opened, &file).unwrap();
    assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
    assert_eq!(provider.calls, [Validate]);
    provider.calls.clear();
    provider.next = Some(Ok(Binding {
        generation: 2,
        ..file
    }));
    unchanged(&mut host, |h| {
        for _ in 0..2 {
            assert_eq!(lease.read(h, &mut provider, 4..8), Err(Error::Denied));
        }
    });
    assert_eq!(provider.calls, [Data(4..8, Some(1))]);
}

#[test]
fn lost_replies_preserve_only_the_receiver_credit_across_owner_loss() {
    for limit in [0, 2] {
        interrupted(limit);
    }
}

fn interrupted(limit: usize) {
    let (mut host, [reader, peer]) = Host::new(limit);
    let file = Binding::approved();
    let old = host.issue(&reader, &file).unwrap();
    let mut lease = Lease::new(&old);
    let mut provider = Provider::default();
    assert_eq!(lease.read(&mut host, &mut provider, 0..4).unwrap(), b"abcd");
    assert_eq!(lease.read(&mut host, &mut provider, 4..8).unwrap(), b"efgh");
    assert_eq!(provider.calls, [Data(0..4, None), Data(4..8, Some(1))]);
    provider.calls.clear();

    let receiver = Holder::Backend(BackendGeneration {
        pid: NonZeroU32::new(47).unwrap(),
        started_at: 100,
    });
    let limits = Limits::new(8, 0).unwrap();
    let mut image = vec![0; table_bytes(SLOTS).unwrap()];
    let mut table = attach(&mut image, 1, limits);
    let first = old.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    let mut ready = host.owner.prepare(first);
    let (held, live) = receive(&host.owner, &mut ready, &mut table, receiver, KEY)
        .unwrap()
        .unwrap();

    // Lose the next grant reply before handoff. Only the test oracle
    // remembers its ID. Reattach using the same funded table.
    let second = old.lookup(&mut host.owner, 4, 8).unwrap().unwrap();
    let mut pending = host.owner.prepare(second);
    let size = NonZeroU64::new(pending.as_ref().unwrap().capacity() as u64).unwrap();
    let key = KEY + 1;
    let lost = table
        .reserve(receiver, Class::Execution, size, key)
        .unwrap();
    assert_ne!(live, lost);
    host.owner.restart();
    let smaller = Limits::new(4, 0).unwrap();
    let mut table = attach(table.into_table(), 2, smaller);
    assert_eq!(table.debt().total, 4);
    assert_eq!(
        table.reserve_at_epoch(1, receiver, Class::Execution, size, key),
        Err(HostError::Ledger(AdmissionError::StaleEpoch))
    );
    assert_eq!(
        table.reserve(receiver, Class::Execution, NonZeroU64::MIN, key),
        Err(HostError::ReplayMismatch)
    );
    let recovered = table
        .reserve(receiver, Class::Execution, size, key)
        .unwrap();
    assert_eq!(recovered, lost);
    assert_eq!(
        receive(&host.owner, &mut pending, &mut table, receiver, key),
        Ok(None)
    );
    assert_eq!(table.records(), 2);
    assert_eq!(table.usage().execution, 8);

    // A live receiver and an exact pin give no authority to the old
    // handle or to a stranger. Even a warm peer cannot supply a grant.
    unchanged(&mut host, |h| {
        assert_eq!(lease.read(h, &mut provider, 4..8), Err(Error::Denied));
        assert_eq!(h.issue(&Arc::new(()), &file).err(), Some(Error::Denied));
    });
    assert_eq!(provider.calls, Vec::<Request>::new());
    let other = host.issue(&peer, &file).unwrap();
    let mut sibling = Lease::new(&other);
    assert_eq!(
        sibling.read(&mut host, &mut provider, 4..8).unwrap(),
        b"efgh"
    );
    assert_eq!(provider.calls, [Data(4..8, None)]);
    provider.calls.clear();
    unchanged(&mut host, |h| {
        assert_eq!(h.issue(&Arc::new(()), &file).err(), Some(Error::Denied));
        assert_eq!(old.candidate(&h.owner), Err(Error::Denied));
    });
    let fresh = host.issue(&reader, &file).unwrap();
    assert!(host.owner.finish(pending.take().unwrap()).is_none());
    assert_eq!(host.owner.pins.receipts(), Vec::<u64>::new());

    let mut table = cancel_transfer(table, receiver, recovered, smaller);
    assert_eq!(
        table.reserve(receiver, Class::Execution, size, key),
        Err(HostError::Ledger(AdmissionError::BudgetExceeded))
    );
    assert_eq!(held, b"abcd");
    drop(held);
    assert_eq!(table.release(receiver, live), Ok(true));

    let mut resumed = Lease::resume(&fresh, &file).unwrap();
    assert_eq!(
        resumed.read(&mut host, &mut provider, 4..8).unwrap(),
        b"efgh"
    );
    assert_eq!(provider.calls, [Data(4..8, Some(1))]);
    assert_eq!(
        host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total(),
        if limit == 0 { 0 } else { 4 }
    );

    let pin = fresh.lookup(&mut host.owner, 4, 8).unwrap().unwrap();
    let mut ready = host.owner.prepare(pin);
    let (output, id) = receive(&host.owner, &mut ready, &mut table, receiver, key)
        .unwrap()
        .unwrap();
    assert_ne!(id, lost);
    assert_ne!(id, live);
    assert_eq!(output, b"efgh");
    drop(output);
    assert_eq!(table.release(receiver, id), Ok(true));
    assert_eq!(attach(table.into_table(), 3, smaller).records(), 0);
}

fn cancel_transfer(
    mut table: Table<'_>,
    receiver: Holder,
    recovered: ReservationId,
    smaller: Limits,
) -> Table<'_> {
    // Cancel the undelivered transfer. A failed release still costs
    // four bytes. Discard the successful retry reply, then reconcile.
    table.inject(Interrupt::BeforeCommit);
    assert_eq!(
        table.release(receiver, recovered),
        Err(HostError::Interrupted)
    );
    let mut table = attach(table.into_table(), 2, smaller);
    assert_eq!(table.debt().total, 4);
    assert_eq!(table.release(receiver, recovered), Ok(true));
    let mut table = attach(table.into_table(), 2, smaller);
    assert_eq!(table.release(receiver, recovered), Ok(false));
    assert_eq!(table.debt().total, 0);
    assert_eq!(table.usage().execution, 4);
    table
}
