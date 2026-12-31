//! One private four-byte response per synthetic backend generation. The
//! host table funds the receivers. The experiment funds the owner.
use super::copies::Prepared;
use super::recovery::{attach, SLOTS};
use super::{fill, Owner};
use crate::memory::admission::{
    AdmissionError, BackendGeneration, Class, Holder, Limits, ReservationId,
};
use crate::memory::host::{table_bytes, Host, HostError, Interrupt};
use std::num::{NonZeroU32, NonZeroU64};

pub(super) const KEY: u32 = 7;

// With exclusive access to the host, only a new record can pay for
// another response. A retried ID may already fund a paused caller.
pub(super) fn receive(
    owner: &Owner,
    prepared: &mut Option<Prepared>,
    host: &mut Host<'_>,
    receiver: Holder,
    key: u32,
) -> Result<Option<(Vec<u8>, ReservationId)>, HostError> {
    let size = NonZeroU64::new(prepared.as_ref().unwrap().capacity() as u64).unwrap();
    let before = host.records();
    let id = host.reserve(receiver, Class::Execution, size, key)?;
    if host.records() == before {
        return Ok(None);
    }
    let Some(bytes) = owner.finish(prepared.take().unwrap()) else {
        assert!(host.release(receiver, id)?);
        return Ok(None);
    };
    Ok(Some((bytes, id)))
}

#[test]
fn cancelled_and_paused_receivers_reconcile_by_generation_after_ram_loss() {
    for limit in [0, 2] {
        let mut owner = Owner::new(8192, SLOTS);
        owner.set_limit(limit);
        for scope in [1, 2] {
            fill(&mut owner, scope, 0, b"abcd").unwrap();
        }
        let prepare = |scope| owner.prepare(owner.hold(scope, 0, 4).unwrap());
        let mut first = prepare(1);
        let charges = owner.separate_copies().receipts();
        assert_eq!(charges.len(), 1);

        let old = BackendGeneration {
            pid: NonZeroU32::new(42).unwrap(),
            started_at: 100,
        };
        let new = BackendGeneration {
            started_at: 200,
            ..old
        };
        let cancelled = Holder::Backend(old);
        let paused = Holder::Backend(new);
        let mut table = vec![0; table_bytes(SLOTS).unwrap()];
        let mut host = attach(&mut table, 1, Limits::new(3, 0).unwrap());
        assert_eq!(
            receive(&owner, &mut first, &mut host, cancelled, KEY),
            Err(HostError::Ledger(AdmissionError::BudgetExceeded))
        );
        assert_eq!(host.records(), 0);
        assert_eq!(owner.separate_copies().receipts(), charges);

        let limits = Limits::new(8, 0).unwrap();
        host.set_limits(limits).unwrap();
        let (output, lost) = receive(&owner, &mut first, &mut host, cancelled, KEY)
            .unwrap()
            .unwrap();
        assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
        assert_eq!(host.usage().execution, 4);
        drop(output);
        host.inject(Interrupt::BeforeCommit);
        assert_eq!(host.release(cancelled, lost), Err(HostError::Interrupted));

        // The PID and key recur before the earlier exit is confirmed.
        let mut second = prepare(2);
        let (output, live) = receive(&owner, &mut second, &mut host, paused, KEY)
            .unwrap()
            .unwrap();
        assert_ne!(live, lost);
        assert_eq!(host.usage().execution, 8);
        let mut late = prepare(2);
        let mut host = attach(host.into_table(), 1, limits);
        // Losing the sender's history cannot turn a matching replay
        // into fresh destination capacity.
        assert_eq!(receive(&owner, &mut late, &mut host, paused, KEY), Ok(None));
        assert_eq!(owner.separate_copies().receipts(), charges);
        let size = NonZeroU64::new(output.capacity() as u64).unwrap();
        owner.restart();
        assert_eq!(owner.physical.receipts(), [4]);

        let mut host = attach(host.into_table(), 2, Limits::new(4, 0).unwrap());
        assert_eq!(host.booked_backends(), [old, new]);
        assert_eq!(host.debt().total, 4);
        assert_eq!(
            host.reserve_at_epoch(1, paused, Class::Execution, size, KEY),
            Err(HostError::Ledger(AdmissionError::StaleEpoch))
        );
        assert_eq!(
            host.reserve(paused, Class::Execution, NonZeroU64::MIN, KEY),
            Err(HostError::ReplayMismatch)
        );
        assert_eq!(host.reserve(paused, Class::Execution, size, KEY), Ok(live));
        assert_eq!(
            host.reserve(paused, Class::Execution, NonZeroU64::MIN, KEY + 1),
            Err(HostError::Ledger(AdmissionError::BudgetExceeded))
        );
        assert_eq!(
            host.release(paused, lost),
            Err(HostError::Ledger(AdmissionError::WrongHolder))
        );
        host.confirm_exit(old);
        assert_eq!(host.booked_backends(), [new]);
        assert_eq!(host.debt().total, 0);
        assert_eq!(host.usage().execution, 4);
        assert!(!host.release(cancelled, lost).unwrap());
        assert_eq!(output, b"abcd");
        drop(output);
        assert!(host.release(paused, live).unwrap());

        // A new reservation fits now. A stale prepared reply still cannot
        // cross the epoch, and both sides must retire their credit.
        assert_eq!(receive(&owner, &mut late, &mut host, paused, KEY), Ok(None));
        assert!(late.is_none());
        assert_eq!(owner.physical.receipts(), Vec::<u64>::new());
        assert_eq!(owner.separate_copies().receipts(), Vec::<u64>::new());
        assert_eq!(attach(host.into_table(), 3, limits).records(), 0);
    }
}
