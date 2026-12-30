//! Replay a checkpoint through the real host table. The mirror measures
//! additional constraints without authorizing any allocations or reads.
use super::*;
use crate::memory::admission::{AdmissionError, Class, Holder, Limits};
use crate::memory::host::{table_bytes, Host, HostError, Interrupt, Liveness};
use std::num::{NonZeroU64, NonZeroUsize};

pub(super) const SLOTS: usize = 8;

pub(super) fn attach(table: &mut [u8], epoch: u64, limits: Limits) -> Host<'_> {
    Host::attach_with(
        table,
        epoch,
        limits,
        NonZeroUsize::new(SLOTS).unwrap(),
        |word, value| *word = value.to_le_bytes(),
        |_| Liveness::Unknown,
    )
    .unwrap()
}

// Separate keys for the two books. The trace ends before either book
// resets its ID sequence, regardless of how often the host reattaches.
fn requests(owner: &Owner) -> Vec<(u32, Class, NonZeroU64)> {
    [
        (Class::Retention, &owner.physical),
        (Class::Execution, owner.separate_copies()),
    ]
    .into_iter()
    .flat_map(|(class, book)| {
        book.snapshot().into_iter().map(move |(id, bytes)| {
            let key = u32::try_from(id.get()).unwrap().checked_mul(2).unwrap()
                + u32::from(class == Class::Execution);
            (key, class, NonZeroU64::new(bytes).unwrap())
        })
    })
    .collect()
}

#[test]
fn restored_table_charges_copies_and_lost_releases_until_settlement() {
    for limit in [0, 2] {
        let mut owner = Owner::new(8192, SLOTS);
        owner.set_limit(limit);
        fill(&mut owner, 1, 0, b"abcd").unwrap();
        fill(&mut owner, 2, 0, b"abcd").unwrap();
        let prepared = owner.prepare(owner.hold(1, 0, 4).unwrap()).unwrap();
        let requests = requests(&owner);
        let execution = owner.separate_copies().receipts()[0];
        let retained = if limit == 0 { 4104 } else { 4100 };
        let limits = Limits::new(4104 + execution + 1, execution + 1).unwrap();
        let mut table = vec![0; table_bytes(SLOTS).unwrap()];
        let mut host = attach(&mut table, 1, limits);
        let holder = Holder::Owner;
        let (first, kind, size) = requests[0];
        host.inject(Interrupt::BeforeCommit);
        assert_eq!(
            host.reserve(holder, kind, size, first),
            Err(HostError::Interrupted)
        );
        let mut host = attach(host.into_table(), 1, limits);
        assert_eq!(host.records(), 0);

        let mut ids = Vec::new();
        for &(key, class, bytes) in &requests {
            let id = host.reserve(holder, class, bytes, key).unwrap();
            assert_eq!(host.reserve(holder, class, bytes, key), Ok(id));
            ids.push(id);
        }
        assert_eq!(host.usage().retention, retained);
        assert_eq!(host.usage().execution, execution);
        let drain = host.reserve_drain(holder, NonZeroU64::MIN).unwrap();
        assert_eq!(limits.total() - host.usage().total(), 4104 - retained);
        assert!(host.release(holder, drain).unwrap());

        // Lose RAM before any release reaches the host. A delayed
        // delivery cannot escape even though the output was prepared.
        owner.physical.delay_releases(true);
        owner.separate_copies().delay_releases(true);
        owner.restart();
        assert!(owner.finish(prepared).is_none());
        assert_eq!(owner.physical.pending(), owner.physical.receipts());
        assert_eq!(owner.separate_copies().pending(), [execution]);
        assert!(!owner.physical.replace_epoch());
        assert!(!owner.separate_copies().replace_epoch());
        host.inject(Interrupt::BeforeCommit);
        assert_eq!(host.release(holder, ids[0]), Err(HostError::Interrupted));

        let smaller = Limits::new(4100, 0).unwrap();
        let mut restored = attach(host.into_table(), 2, smaller);
        assert_eq!(restored.records(), requests.len());
        assert_eq!(restored.debt().total, execution + retained - 4100);
        assert_eq!(
            restored.release_at_epoch(1, holder, ids[0]),
            Err(HostError::Ledger(AdmissionError::StaleEpoch))
        );
        assert_eq!(
            restored.reserve_drain(holder, NonZeroU64::MIN),
            Err(HostError::Ledger(AdmissionError::BudgetExceeded))
        );
        for (&id, &(key, class, bytes)) in ids.iter().zip(&requests) {
            assert_eq!(restored.reserve(holder, class, bytes, key), Ok(id));
            let changed = NonZeroU64::new(bytes.get() + 1).unwrap();
            assert_eq!(
                restored.reserve(holder, class, changed, key),
                Err(HostError::ReplayMismatch)
            );
            assert_eq!(restored.reservation(id), Some((holder, class, bytes.get())));
        }
        let mut released = owner.physical.pending_releases();
        released.extend(owner.separate_copies().pending_releases());
        assert_eq!(released.len(), ids.len());
        for (release, id) in released.iter().zip(ids).rev() {
            assert!(restored.release(holder, id).unwrap());
            assert!(!restored.release(holder, id).unwrap());
            assert_eq!(release.acknowledge(), Ok(true));
            assert_eq!(release.acknowledge(), Ok(false));
            assert_eq!(
                restored.usage().total(),
                owner
                    .physical
                    .receipts()
                    .iter()
                    .chain(&owner.separate_copies().receipts())
                    .sum::<u64>()
            );
        }
        assert_eq!(attach(restored.into_table(), 3, limits).records(), 0);
        owner.physical.delay_releases(false);
        assert_eq!(owner.physical.retry_releases(), 0);
        assert_eq!(owner.logical.receipts(), Vec::<u64>::new());
        assert!(owner.physical.replace_epoch());
        assert!(owner.separate_copies().replace_epoch());
        assert_eq!(released[0].acknowledge(), Err(AdmissionError::StaleEpoch));
    }
}
