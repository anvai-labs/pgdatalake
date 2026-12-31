//! Interruption while the destination cannot accept an assembled copy.
//! The synthetic file grants and the receiver reservations are independent.
use super::super::{
    cancel::Signal,
    peers::{receive, KEY},
    recovery::{attach, SLOTS},
    OVERHEAD,
};
use super::{denied, unchanged, Arc, Binding, Error, Host, Opened};
use crate::memory::admission::{AdmissionError, BackendGeneration, Class, Holder, Limits};
use crate::memory::host::{table_bytes, HostError};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug)]
enum Stop {
    Cancel,
    Revoke,
    RevokeAndCancel,
    Reissue,
}

impl Stop {
    fn interrupt(self, host: &mut Host, reader: &Arc<()>, old: &Opened, signal: &Signal) {
        let file = Binding::approved();
        match self {
            Self::Cancel => {
                assert!(signal.cancel());
                assert_eq!(old.candidate(&host.owner), Ok(true));
                return;
            }
            Self::Revoke | Self::RevokeAndCancel => {
                host.owner.revoke(0);
                if matches!(self, Self::RevokeAndCancel) {
                    assert!(signal.cancel());
                }
                assert_eq!(host.issue(reader, &file).err(), Some(Error::Denied));
            }
            Self::Reissue => {
                let new = host.issue(reader, &file).unwrap();
                new.acquire(&mut host.owner);
            }
        }
        denied(host, old);
    }
}

#[test]
fn a_refused_destination_cannot_preserve_permission_to_deliver() {
    for stop in [
        Stop::Cancel,
        Stop::Revoke,
        Stop::RevokeAndCancel,
        Stop::Reissue,
    ] {
        // Each run checks the same receiver responses, bytes and live ID.
        // Compare logical receipt sizes at refusal and after settlement.
        assert_eq!(interrupted(0, stop), interrupted(2, stop), "{stop:?}");
    }
}

fn interrupted(limit: usize, stop: Stop) -> [Vec<u64>; 2] {
    let (mut host, [reader, peer]) = Host::new(limit);
    let file = Binding::approved();
    let old = host.issue(&reader, &file).unwrap();
    old.acquire(&mut host.owner);
    let sibling = host.issue(&peer, &file).unwrap();
    sibling.acquire(&mut host.owner);

    let receiver = |pid| {
        Holder::Backend(BackendGeneration {
            pid: NonZeroU32::new(pid).unwrap(),
            started_at: 100,
        })
    };
    let mut image = vec![0; table_bytes(SLOTS).unwrap()];
    let mut table = attach(&mut image, 1, Limits::new(7, 0).unwrap());
    let pin = sibling.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    let mut first = host.owner.prepare(pin);
    let (held, live) = receive(&host.owner, &mut first, &mut table, receiver(2), KEY)
        .unwrap()
        .unwrap();

    // A one-byte shortfall leaves the source funded for a retry.
    let mut pin = old.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    let signal = pin.cancellation.handle();
    let mut waiting = host.owner.prepare(pin);
    unchanged(&mut host, |h| {
        assert_eq!(
            receive(&h.owner, &mut waiting, &mut table, receiver(1), KEY),
            Err(HostError::Ledger(AdmissionError::BudgetExceeded))
        );
    });
    assert!(waiting.is_some());
    assert_eq!(table.records(), 1);
    assert_eq!(host.owner.pins.receipts(), [1]);
    let refused = host.owner.logical.receipts();
    stop.interrupt(&mut host, &reader, &old, &signal);

    // The destination now fits, but the final owner check must abort
    // delivery and return only the tentative destination reservation.
    let order = host.owner.order.clone();
    table.set_limits(Limits::new(8, 0).unwrap()).unwrap();
    assert_eq!(
        receive(&host.owner, &mut waiting, &mut table, receiver(1), KEY),
        Ok(None),
        "{stop:?}"
    );
    assert!(waiting.is_none());
    assert_eq!(table.records(), 1);
    assert_eq!(
        table.reservation(live),
        Some((receiver(2), Class::Execution, 4))
    );
    assert_eq!(host.owner.order, order);
    assert_eq!(host.owner.pins.receipts(), Vec::<u64>::new());

    let revoked = matches!(stop, Stop::Revoke | Stop::RevokeAndCancel);
    let retained = (if revoked { 1 } else { 2 }) * (2 * OVERHEAD + 4);
    let saved = if limit == 2 && !revoked { 4 } else { 0 };
    assert_eq!(host.owner.logical.stats().1.total(), retained);
    assert_eq!(host.owner.physical.stats().1.total(), retained - saved);
    let pin = sibling.lookup(&mut host.owner, 0, 4).unwrap().unwrap();
    assert_eq!(host.owner.deliver(pin).unwrap(), b"abcd");
    assert_eq!(held, b"abcd");
    drop(held);
    assert_eq!(table.release(receiver(2), live), Ok(true));
    assert_eq!(table.records(), 0);
    [refused, host.owner.logical.receipts()]
}
