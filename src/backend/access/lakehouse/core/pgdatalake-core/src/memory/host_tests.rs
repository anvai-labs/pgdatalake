use super::super::admission::{
    AdmissionError, BackendGeneration, Class, Holder, Limits, ReservationId,
};
use super::{record_offset, table_bytes, Fenced, Host, HostError, Interrupt, Liveness};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

const SLOTS: usize = 8;
const MIB: u64 = 1024 * 1024;

fn backend(pid: u32, started_at: i64) -> BackendGeneration {
    BackendGeneration {
        pid: NonZeroU32::new(pid).unwrap(),
        started_at,
    }
}

fn sized(amount: u64) -> NonZeroU64 {
    NonZeroU64::new(amount).unwrap()
}

fn limits(total: u64, reserve: u64) -> Limits {
    Limits::new(total, reserve).unwrap()
}

/// A fresh table is zeroed, as a new DSM segment is.
fn table() -> Vec<u8> {
    vec![0; table_bytes(SLOTS).unwrap()]
}

/// Every booked generation is alive as far as these tests observe: credit
/// is reclaimed only through a release, never through a probe.
fn attach(bytes: &mut [u8], epoch: u64) -> Host<'_> {
    Host::attach_with(
        bytes,
        epoch,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |_| Liveness::Alive,
    )
    .expect("a consistent table attaches")
}

#[test]
fn a_grant_committed_before_its_reply_survives_a_restore() {
    let mut bytes = table();
    let id = {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(8 * MIB),
                1,
            )
            .unwrap()
    };
    // The owner died after the commit, before any tick or reply: the next
    // owner finds the grant booked under the same identifier.
    let owner = attach(&mut bytes, 8);
    assert_eq!(
        owner.reservation(id),
        Some((Holder::Backend(backend(42, 100)), Class::Retention, 8 * MIB))
    );
    assert_eq!(owner.usage().retention, 8 * MIB);
    assert_eq!(owner.epoch(), 8);
}

#[test]
fn a_grant_interrupted_before_its_commit_is_not_a_grant() {
    let mut bytes = table();
    let granted = {
        let mut owner = attach(&mut bytes, 7);
        owner.inject(Interrupt::BeforeCommit);
        owner.reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(8 * MIB),
            1,
        )
    };
    // The grant was interrupted: nothing was committed, so nothing is booked.
    assert!(granted.is_err());
    let mut owner = attach(&mut bytes, 8);
    assert_eq!(owner.usage().retention, 0);
    assert_eq!(owner.records(), 0);
    // The identifier the interrupted attempt drew is never reused.
    assert!(owner.reservation(ReservationId::from(0)).is_none());
    let id = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(8 * MIB),
            1,
        )
        .unwrap();
    assert_eq!(id, ReservationId::from(1));
}

#[test]
fn a_release_interrupted_before_its_commit_leaves_the_grant_booked() {
    let mut bytes = table();
    let id = {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Execution,
                sized(8 * MIB),
                1,
            )
            .unwrap()
    };
    {
        let mut owner = attach(&mut bytes, 7);
        owner.inject(Interrupt::BeforeCommit);
        assert!(owner
            .release(Holder::Backend(backend(42, 100)), id)
            .is_err());
    }
    // The release never committed: the grant is still booked, and the
    // backend's retry will find it.
    let mut owner = attach(&mut bytes, 8);
    assert_eq!(owner.usage().execution, 8 * MIB);
    assert!(owner
        .release(Holder::Backend(backend(42, 100)), id)
        .unwrap());
    assert_eq!(owner.usage().execution, 0);
}

#[test]
fn a_committed_release_replayed_after_a_lost_reply_is_a_no_op() {
    let mut bytes = table();
    let id = {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Execution,
                sized(8 * MIB),
                1,
            )
            .unwrap()
    };
    {
        let mut owner = attach(&mut bytes, 7);
        assert!(owner
            .release(Holder::Backend(backend(42, 100)), id)
            .unwrap());
    }
    // The reply was lost and the owner died; the backend resends the release.
    let mut owner = attach(&mut bytes, 8);
    assert!(!owner
        .release(Holder::Backend(backend(42, 100)), id)
        .unwrap());
    assert_eq!(owner.usage().execution, 0);
    assert_eq!(owner.records(), 0);
}

#[test]
fn a_reserve_retried_after_a_lost_reply_returns_the_same_reservation() {
    let mut bytes = table();
    let first = {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(8 * MIB),
                1,
            )
            .unwrap()
    };
    // The reply was lost; the backend retries the same keyed request, now
    // against the next owner.
    let mut owner = attach(&mut bytes, 8);
    let again = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(8 * MIB),
            1,
        )
        .unwrap();
    assert_eq!(again, first);
    assert_eq!(
        owner.usage().retention,
        8 * MIB,
        "a retry books nothing twice"
    );
    // A new key is a new grant: it waits until the backend presents itself.
    assert!(matches!(
        owner.reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(4 * MIB),
            2
        ),
        Err(HostError::Ledger(AdmissionError::Recovering))
    ));
    owner.registered(backend(42, 100));
    let next = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(4 * MIB),
            2,
        )
        .unwrap();
    assert_ne!(next, first);
    assert_eq!(owner.usage().retention, 12 * MIB);
}

#[test]
fn at_table_capacity_nothing_is_overbooked_and_the_drain_slot_stays_free() {
    let mut bytes = table();
    let mut owner = attach(&mut bytes, 7);
    // Retention may fill at most slots - 1 records.
    for key in 1..SLOTS as u32 {
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(MIB),
                key,
            )
            .unwrap();
    }
    assert!(owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(MIB),
            99
        )
        .is_err());
    // Execution may not take the last record either: it stays for the drain
    // and release paths, which must never need fresh credit to make progress.
    let mut execution = 0;
    while owner
        .reserve(
            Holder::Backend(backend(43, 100)),
            Class::Execution,
            sized(MIB),
            100 + execution,
        )
        .is_ok()
    {
        execution += 1;
    }
    assert_eq!(execution, 0, "retention already holds slots - 1 records");
    assert!(owner.drain_free(), "the last record is kept for the drain");
    // A drain reservation is admitted on the last record.
    let drain = owner
        .reserve_drain(Holder::Backend(backend(44, 100)), sized(MIB))
        .unwrap();
    assert!(!owner.drain_free());
    assert!(owner
        .release(Holder::Backend(backend(44, 100)), drain)
        .unwrap());
    assert!(owner.drain_free());
    // The table, restored at capacity, books exactly what was committed.
    drop(owner);
    let owner = attach(&mut bytes, 8);
    assert_eq!(owner.records(), SLOTS - 1);
    assert_eq!(owner.usage().retention, (SLOTS as u64 - 1) * MIB);
}

#[test]
fn an_unreadable_table_fences_new_admission() {
    let mut bytes = table();
    {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(8 * MIB),
                1,
            )
            .unwrap();
    }
    // A torn header: the version the next owner does not know.
    bytes[4] = 0xff;
    let refused = Host::attach_with(
        &mut bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |_| Liveness::Alive,
    )
    .err();
    assert!(
        matches!(refused, Some(Fenced::Version { found: 0xff })),
        "{refused:?}"
    );
    assert_eq!(
        u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
        2,
        "the table is marked fenced for the next owner"
    );
    // A record that claims more bytes than the header ever committed is
    // unreadable in the same way: nothing new is admitted on top of it.
    let mut bytes = table();
    {
        let mut owner = attach(&mut bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(8 * MIB),
                1,
            )
            .unwrap();
    }
    let record = record_offset(SLOTS, 0).unwrap();
    // A record claiming an identifier the header never issued.
    bytes[record..record + 8].copy_from_slice(&99u64.to_le_bytes());
    let refused = Host::attach_with(
        &mut bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |_| Liveness::Alive,
    )
    .err();
    assert!(matches!(refused, Some(Fenced::Records(_))), "{refused:?}");
}

#[test]
fn a_restore_continues_the_identifier_sequence_and_the_epoch() {
    let mut bytes = table();
    {
        let mut owner = attach(&mut bytes, 7);
        let first = owner
            .reserve(Holder::Owner, Class::Execution, sized(2 * MIB), 1)
            .unwrap();
        assert_eq!(first, ReservationId::from(0));
        let second = owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(2 * MIB),
                1,
            )
            .unwrap();
        assert_eq!(second, ReservationId::from(1));
    }
    let mut owner = attach(&mut bytes, 8);
    owner.registered(backend(42, 100));
    let third = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(2 * MIB),
            2,
        )
        .unwrap();
    assert_eq!(
        third,
        ReservationId::from(2),
        "identifiers never repeat across owner epochs"
    );
    assert_eq!(owner.usage().total(), 6 * MIB);
    assert_eq!(owner.epoch(), 8);
    // An older owner cannot act on the newer epoch's table.
    assert!(Host::attach(
        &mut bytes,
        7,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap()
    )
    .is_err());
}

#[test]
fn a_stale_epoch_cannot_reserve_or_release() {
    let mut bytes = table();
    let mut owner = attach(&mut bytes, 7);
    let id = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Execution,
            sized(MIB),
            1,
        )
        .unwrap();
    assert!(owner
        .reserve_at_epoch(
            6,
            Holder::Backend(backend(42, 100)),
            Class::Execution,
            sized(MIB),
            2
        )
        .is_err());
    assert!(owner
        .release_at_epoch(6, Holder::Backend(backend(42, 100)), id)
        .is_err());
    assert_eq!(owner.usage().execution, MIB);
}

/// The header's recorded owner generation, replaced by the test.
fn record_owner(table: &mut [u8], pid: u32, started_at: i64) {
    let at = 64;
    table[at..at + 4].copy_from_slice(&pid.to_le_bytes());
    table[at + 4..at + 12].copy_from_slice(&started_at.to_le_bytes());
}

#[test]
fn a_dead_owner_generation_has_its_credit_settled() {
    let mut table_bytes = table();
    {
        let mut owner = attach(&mut table_bytes, 7);
        owner
            .reserve(Holder::Owner, Class::Retention, sized(8 * MIB), 1)
            .unwrap();
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Execution,
                sized(4 * MIB),
                1,
            )
            .unwrap();
    }
    // The previous owner was another process, now confirmed gone.
    record_owner(&mut table_bytes, 777, 5);
    let mut owner = Host::attach_with(
        &mut table_bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |generation| {
            if generation.pid.get() == 777 {
                Liveness::Gone
            } else {
                Liveness::Alive
            }
        },
    )
    .unwrap();
    assert_eq!(
        owner.usage().retention,
        0,
        "the dead owner's credit is settled"
    );
    assert_eq!(
        owner.usage().execution,
        4 * MIB,
        "a live backend keeps its grant"
    );
    assert!(owner.recovering(), "until the backend presents itself");
    owner.registered(backend(42, 100));
    assert!(!owner.recovering());
}

#[test]
fn an_unknown_generation_never_reclaims_credit() {
    let mut table_bytes = table();
    {
        let mut owner = attach(&mut table_bytes, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Execution,
                sized(4 * MIB),
                1,
            )
            .unwrap();
        owner
            .reserve(
                Holder::Backend(backend(43, 100)),
                Class::Execution,
                sized(4 * MIB),
                1,
            )
            .unwrap();
    }
    record_owner(&mut table_bytes, 777, 5);
    let mut owner = Host::attach_with(
        &mut table_bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |generation| match generation.pid.get() {
            777 | 42 => Liveness::Unknown,
            43 => Liveness::Gone,
            _ => Liveness::Alive,
        },
    )
    .unwrap();
    // An unreadable observation reclaims nothing; a confirmed exit does.
    assert_eq!(owner.usage().execution, 4 * MIB);
    assert!(owner.reservation(ReservationId::from(0)).is_some());
    assert!(owner.reservation(ReservationId::from(1)).is_none());
    assert!(
        owner.recovering(),
        "the unknown backend has not presented itself"
    );
    owner.registered(backend(42, 100));
    assert!(!owner.recovering());
}

#[test]
fn a_live_previous_owner_fences_the_table() {
    let mut table_bytes = table();
    {
        let _owner = attach(&mut table_bytes, 7);
    }
    record_owner(&mut table_bytes, 777, 5);
    let refused = Host::attach_with(
        &mut table_bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        |_| Liveness::Alive,
    )
    .err();
    assert!(matches!(refused, Some(Fenced::OwnerAlive)), "{refused:?}");
}
