use super::super::admission::{
    AdmissionError, BackendGeneration, Class, Holder, Limits, ReservationId,
};
use super::{
    record_offset, table_bytes, Fenced, Host, HostError, Interrupt, Liveness, MarkerStore,
};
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
    attach_storing(bytes, epoch, plain)
}

/// No test here crashes inside a store, so tearing cannot occur.
fn plain(word: &mut [u8; 8], value: u64) {
    *word = value.to_le_bytes();
}

fn attach_storing(bytes: &mut [u8], epoch: u64, store: MarkerStore) -> Host<'_> {
    Host::attach_with(
        bytes,
        epoch,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        store,
        |_| Liveness::Alive,
    )
    .expect("a consistent table attaches")
}

#[test]
fn only_the_hosts_store_publishes_a_transition() {
    // A store that publishes nothing: whatever still reaches the next owner
    // was written past it.
    fn lost(_: &mut [u8; 8], _: u64) {}
    let holder = Holder::Backend(backend(42, 100));
    let mut bytes = table();
    let kept = attach(&mut bytes, 7)
        .reserve(holder, Class::Retention, sized(MIB), 1)
        .unwrap();
    // A clean attach folds that grant, so no published image is pending.
    drop(attach(&mut bytes, 7));
    {
        let mut owner = attach_storing(&mut bytes, 7, lost);
        owner
            .reserve(holder, Class::Retention, sized(8 * MIB), 2)
            .unwrap();
        assert!(owner.release(holder, kept).unwrap());
    }
    let owner = attach(&mut bytes, 7);
    assert_eq!(owner.records(), 1, "a grant was committed past the store");
    assert_eq!(
        owner.reservation(kept),
        Some((holder, Class::Retention, MIB)),
        "a release was committed past the store"
    );
}

#[test]
fn the_hosts_store_publishes_a_new_epoch() {
    fn lost(_: &mut [u8; 8], _: u64) {}
    let mut bytes = table();
    drop(attach(&mut bytes, 7));
    drop(attach_storing(&mut bytes, 8, lost));
    // Epoch 7 is stale once 8 is published, and only then.
    drop(attach(&mut bytes, 7));
    drop(attach(&mut bytes, 8));
    let refused = Host::attach_with(
        &mut bytes,
        7,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
        |_| Liveness::Alive,
    );
    assert!(matches!(refused, Err(Fenced::StaleEpoch)));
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
    // A different key books new credit against the restored totals.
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
    let retention_limit = SLOTS - 2;
    for key in 1..=u32::try_from(retention_limit).unwrap() {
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
    assert_eq!(execution, 1, "retention leaves room for an ordinary window");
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
    assert_eq!(owner.usage().retention, retention_limit as u64 * MIB);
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
        plain,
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
        plain,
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
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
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
    // Mirror the synthetic generation into that owner's funded records.
    for slot in 0..SLOTS {
        let at = super::record_offset(SLOTS, slot).unwrap();
        if table[at + super::R_HOLDER] == super::HOLDER_OWNER {
            super::put_u32(table, at + super::R_PID, pid);
            super::put_i64(table, at + super::R_STARTED, started_at);
        }
    }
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
    let owner = Host::attach_with(
        &mut table_bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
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
    let owner = Host::attach_with(
        &mut table_bytes,
        8,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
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
        plain,
        |_| Liveness::Alive,
    )
    .err();
    assert!(matches!(refused, Some(Fenced::OwnerAlive)), "{refused:?}");
}

/// The reviewer's controls (2026-12-16): each failed on the single-image
/// records and the per-call scans; each pins the two-phase record.

#[test]
fn an_interrupted_release_loses_nothing_and_cannot_be_committed_later() {
    let mut table = table();
    let id = {
        let mut owner = attach(&mut table, 7);
        owner
            .reserve(
                Holder::Backend(backend(42, 100)),
                Class::Retention,
                sized(15),
                1,
            )
            .unwrap()
    };
    {
        // The fault lands between the release's write and its commit.
        let mut owner = attach(&mut table, 7);
        owner.inject(Interrupt::BeforeCommit);
        assert!(owner
            .release(Holder::Backend(backend(42, 100)), id)
            .is_err());
        assert_eq!(owner.usage().retention, 15, "still booked in the owner");
        // An unrelated transition advances the commit point.
        let other = owner
            .reserve(Holder::Owner, Class::Execution, sized(5), 1)
            .unwrap();
        owner.release(Holder::Owner, other).unwrap();
    }
    // What the next owner reads: the interrupted release never committed,
    // so the grant is booked, and the unrelated commits resurrected nothing.
    let mut owner = attach(&mut table, 8);
    assert_eq!(owner.usage().retention, 15);
    assert_eq!(owner.usage().execution, 0);
    assert!(owner
        .release(Holder::Backend(backend(42, 100)), id)
        .unwrap());
    assert_eq!(owner.records(), 0);
}

#[test]
fn an_interrupted_grant_is_not_resurrected_by_a_later_commit() {
    let mut table = table();
    let mut owner = attach(&mut table, 7);
    owner.inject(Interrupt::BeforeCommit);
    assert!(owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(35),
            1
        )
        .is_err());
    // The owner lives on: other transitions advance the commit point.
    let other = owner
        .reserve(Holder::Owner, Class::Execution, sized(5), 1)
        .unwrap();
    owner.release(Holder::Owner, other).unwrap();
    assert_eq!(owner.usage().retention, 0);
    drop(owner);
    let owner = attach(&mut table, 8);
    assert_eq!(owner.usage().retention, 0, "35 bytes resurrected");
    assert_eq!(owner.records(), 0);
}

#[test]
fn wrapping_an_owner_key_does_not_replay_a_live_allocation() {
    let mut bytes = table();
    let mut owner = attach(&mut bytes, 7);
    let first = owner.reserve_for_owner(Class::Execution, sized(5)).unwrap();
    owner.next_owner_key = super::DRAIN_KEY;
    let second = owner.reserve_for_owner(Class::Execution, sized(5)).unwrap();
    assert_ne!(first, second);
    assert_eq!(owner.usage().execution, 10);
    let drain = owner.reserve_drain(Holder::Owner, sized(5)).unwrap();
    assert_ne!(drain, first);
    assert_ne!(drain, second);
    assert_eq!(owner.usage().execution, 15);
    assert_eq!(owner.release(Holder::Owner, drain), Ok(true));
    owner.release(Holder::Owner, second).unwrap();
    assert_eq!(owner.usage().execution, 5);
}

#[test]
fn idle_holders_keep_their_credit_without_stopping_a_successor() {
    let mut bytes = table();
    let idle = Holder::Backend(backend(42, 100));
    let uncertain = Holder::Backend(backend(43, 100));
    let new_reader = Holder::Backend(backend(44, 100));
    {
        let mut owner = attach(&mut bytes, 7);
        owner.reserve(idle, Class::Retention, sized(10), 1).unwrap();
        owner
            .reserve(uncertain, Class::Retention, sized(20), 1)
            .unwrap();
    }
    let mut owner = Host::attach_with(
        &mut bytes,
        8,
        limits(50, 10),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
        |generation| {
            if generation.pid.get() == 42 {
                Liveness::Alive
            } else {
                Liveness::Unknown
            }
        },
    )
    .unwrap();
    assert_eq!(owner.usage().retention, 30);
    assert!(matches!(
        owner.reserve(new_reader, Class::Execution, sized(21), 1),
        Err(HostError::Ledger(AdmissionError::BudgetExceeded))
    ));
    owner
        .reserve(new_reader, Class::Execution, sized(20), 2)
        .unwrap();
    assert_eq!(owner.usage().total(), 50);
    owner.confirm_exit(backend(43, 100));
    assert_eq!(owner.usage().retention, 10);
}

#[test]
fn attach_publishes_the_resolved_limits() {
    let mut table = table();
    {
        let _owner = attach(&mut table, 7);
    }
    record_owner(&mut table, 777, 5);
    let owner = Host::attach_with(
        &mut table,
        8,
        limits(20, 5),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
        |_| Liveness::Gone,
    )
    .unwrap();
    assert_eq!(owner.document()["total_bytes"], 20);
    assert_eq!(owner.document()["execution_reserve_bytes"], 5);
    assert_eq!(owner.limits().total(), 20);
}

#[test]
fn the_document_is_bounded_and_groups_by_full_generation() {
    let mut table = table();
    let owner = attach(&mut table, 7);
    assert_eq!(SLOTS, 8, "this control wants a larger table");
    let _ = owner;
    let bigger: &'static mut [u8] =
        Box::leak(vec![0; table_bytes(300).unwrap()].into_boxed_slice());
    let mut owner = Host::attach_with(
        bigger,
        1,
        limits(1 << 30, 1 << 28),
        NonZeroUsize::new(300).unwrap(),
        plain,
        |_| Liveness::Alive,
    )
    .unwrap();
    for number in 1..=250u32 {
        let started = i64::from(number % 3);
        owner
            .reserve(
                Holder::Backend(backend(1000 + number / 2, started)),
                Class::Retention,
                sized(8),
                number,
            )
            .unwrap();
    }
    let document = owner.document();
    let holders = document["holders"].as_array().unwrap();
    assert!(holders.len() <= 32, "bounded");
    assert_eq!(document["holders_total"], 250, "one entry per generation");
    assert!(
        serde_json::to_string(&document).unwrap().len() < 8 * 1024,
        "within the status limit"
    );
    // Same PID, another start time: another generation.
    let pids: Vec<(u64, i64)> = holders
        .iter()
        .map(|h| {
            (
                h["pid"].as_u64().unwrap(),
                h["started_at"].as_i64().unwrap(),
            )
        })
        .collect();
    assert!(pids
        .iter()
        .any(|(pid, _)| pids.iter().filter(|(p, _)| p == pid).count() >= 2));
    drop(owner);
}

#[test]
fn a_retry_of_another_shape_is_not_a_replay() {
    let mut table = table();
    let mut owner = attach(&mut table, 7);
    let first = owner
        .reserve(
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(8 * MIB),
            1,
        )
        .unwrap();
    assert_eq!(
        owner.reserve_at_epoch(
            7,
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(4 * MIB),
            1
        ),
        Err(HostError::ReplayMismatch)
    );
    assert_eq!(
        owner.reserve_at_epoch(
            7,
            Holder::Backend(backend(42, 100)),
            Class::Execution,
            sized(8 * MIB),
            1
        ),
        Err(HostError::ReplayMismatch)
    );
    assert_eq!(
        owner.reserve_at_epoch(
            7,
            Holder::Backend(backend(42, 100)),
            Class::Retention,
            sized(8 * MIB),
            1
        ),
        Ok(first)
    );
}

#[test]
fn a_stale_epoch_cannot_take_the_drain_record() {
    let mut table = table();
    let mut owner = attach(&mut table, 7);
    assert!(owner
        .reserve_drain_at_epoch(6, Holder::Backend(backend(42, 100)), sized(8))
        .is_err());
    assert!(owner.drain_free());
    assert!(owner
        .reserve_drain_at_epoch(7, Holder::Backend(backend(42, 100)), sized(8))
        .is_ok());
}

/// Grant and release, at normal and near-full occupancy, do no walk through
/// `Record::read` or `funded`. Nothing counts a walk that uses neither. The
/// rates are only printed: they depend on the machine.
#[test]
fn grants_and_releases_walk_no_counted_records_at_near_full_occupancy() {
    use std::time::Instant;
    fn rate(host: &mut Host<'_>, holder: Holder, rounds: u32) -> f64 {
        let started = Instant::now();
        for key in 0..rounds {
            let id = host
                .reserve(holder, Class::Execution, sized(1), key + 1)
                .unwrap();
            host.release(holder, id).unwrap();
        }
        f64::from(rounds) / started.elapsed().as_secs_f64()
    }
    let slots = 1024;
    let limits = limits(1 << 30, 1 << 28);
    let bigger: &'static mut [u8] =
        Box::leak(vec![0; table_bytes(slots).unwrap()].into_boxed_slice());
    let mut host = Host::attach_with(
        bigger,
        1,
        limits,
        NonZeroUsize::new(slots).unwrap(),
        plain,
        |_| Liveness::Alive,
    )
    .unwrap();
    assert!(super::LOOKED_AT.take() >= slots, "attaching reads them all");
    let holder = Holder::Backend(backend(42, 100));
    let empty = rate(&mut host, holder, 20_000);
    assert_eq!(super::LOOKED_AT.take(), 0, "records, in an empty table");
    // All but the drain's record taken.
    for key in 0..slots - 2 {
        host.reserve(
            holder,
            Class::Execution,
            sized(8),
            100_000 + u32::try_from(key).unwrap(),
        )
        .unwrap();
    }
    assert_eq!(host.records(), slots - 2);
    assert!(host.drain_free(), "the drain's record stays free");
    super::LOOKED_AT.take();
    let full = rate(&mut host, holder, 20_000);
    assert_eq!(super::LOOKED_AT.take(), 0, "records, in a near-full table");
    eprintln!("grants/releases per second: empty table {empty:.0}, near-full table {full:.0}");
    drop(host);
}

#[test]
fn a_torn_identity_in_a_free_slot_does_not_fence_recovery() {
    let mut bytes = table();
    drop(attach(&mut bytes, 7));
    let slot = super::record_offset(SLOTS, 0).unwrap();
    super::put_u64(&mut bytes, slot + super::R_ID, 3);
    bytes[slot + super::R_HOLDER] = super::HOLDER_BACKEND;
    let mut owner = attach(&mut bytes, 8);
    assert_eq!(owner.records(), 0);
    assert!(owner
        .reserve(Holder::Owner, Class::Execution, sized(16), 1)
        .is_ok());
}

#[test]
fn reattaching_an_interrupted_recovery_keeps_its_booked_grant() {
    let mut bytes = table();
    let reader = backend(42, 3);
    attach(&mut bytes, 7)
        .reserve(Holder::Backend(reader), Class::Retention, sized(16), 1)
        .unwrap();
    super::put_u32(&mut bytes, super::O_STATE, super::STATE_RECOVERING);
    super::put_u64(&mut bytes, super::O_EPOCH, 8);
    let mut owner = attach(&mut bytes, 8);
    assert!(!owner.recovering());
    assert_eq!(owner.usage().retention, 16);
    assert!(owner
        .reserve(Holder::Owner, Class::Execution, sized(16), 1)
        .is_ok());
}

#[test]
fn a_later_owner_exit_does_not_reap_an_unconfirmed_earlier_owner() {
    let mut bytes = table();
    attach(&mut bytes, 7)
        .reserve(Holder::Owner, Class::Retention, sized(16), 1)
        .unwrap();
    record_owner(&mut bytes, 777, 5);
    {
        let mut owner = Host::attach_with(
            &mut bytes,
            8,
            limits(100 * MIB, 25 * MIB),
            NonZeroUsize::new(SLOTS).unwrap(),
            plain,
            |_| Liveness::Unknown,
        )
        .unwrap();
        let new = owner
            .reserve(Holder::Owner, Class::Retention, sized(8), 1)
            .unwrap();
        assert_eq!(new.get(), 1, "a new owner has its own replay namespace");
    }
    // The immediately preceding owner died. Its grant must be reclaimed
    // independently from the still-unconfirmed grant held by generation 777.
    let current_pid = std::process::id();
    let later_slot = super::record_offset(SLOTS, 1).unwrap();
    super::put_u32(&mut bytes, later_slot + super::R_PID, 778);
    super::put_u32(&mut bytes, super::O_OWNER_PID, 778);
    let mut owner = Host::attach_with(
        &mut bytes,
        9,
        limits(100 * MIB, 25 * MIB),
        NonZeroUsize::new(SLOTS).unwrap(),
        plain,
        |generation| match generation.pid.get() {
            778 => Liveness::Gone,
            pid if pid == current_pid => Liveness::Alive,
            _ => Liveness::Unknown,
        },
    )
    .unwrap();
    assert_eq!(owner.usage().retention, 16);
    owner.reconcile_previous_owners(|_| Liveness::Gone);
    assert_eq!(owner.usage().retention, 0);
}

/// What `attach_with` refuses before it reads a record: a table of another
/// size, one without the magic (which it then fences), and a fenced one.
#[test]
fn a_misshapen_or_fenced_table_is_refused_before_its_records() {
    let refuse = |bytes: &mut [u8], epoch| {
        Host::attach_with(
            bytes,
            epoch,
            limits(100 * MIB, 25 * MIB),
            NonZeroUsize::new(SLOTS).unwrap(),
            plain,
            |_| Liveness::Alive,
        )
        .err()
    };
    let mut long = vec![0; table_bytes(SLOTS).unwrap() + 8];
    assert_eq!(refuse(&mut long, 7), Some(Fenced::Layout));
    assert!(long.iter().all(|&byte| byte == 0), "nothing was written");

    let mut bytes = table();
    drop(attach(&mut bytes, 7));
    bytes[0] ^= 0xff;
    assert_eq!(refuse(&mut bytes, 7), Some(Fenced::Layout));
    bytes[0] ^= 0xff;
    assert_eq!(refuse(&mut bytes, 7), Some(Fenced::Marked));
    assert_eq!(refuse(&mut bytes, 8), Some(Fenced::Marked));
}

#[cfg(all(feature = "host-integration", target_os = "linux"))]
#[path = "recovery_cost.rs"]
mod recovery_cost;
