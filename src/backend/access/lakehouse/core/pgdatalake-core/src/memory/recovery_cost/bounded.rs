//! Test-only accounting for a read-only scan of an initialized table.
//! The host still owns header validation, fencing, liveness and publication.
use crate::ffi::allocation_probe::measure;
use crate::memory::admission::{AdmissionLedger, Class, Holder, Usage};
use crate::memory::host::{
    table_bytes, u32_at, u64_at, Record, O_COMMIT, O_NEXT_ID, O_SLOTS, STATE_FUNDED,
};
use std::num::NonZeroU64;

#[derive(Debug, Eq, PartialEq)]
struct Census {
    records: usize,
    usage: Usage,
}
#[derive(Debug, Eq, PartialEq)]
enum Failure {
    Layout,
    Budget,
    Full,
    Allocation,
    Records,
}

fn price(slots: usize) -> Option<NonZeroU64> {
    if !(1..=1024).contains(&slots) {
        return None;
    }
    NonZeroU64::new(u64::try_from(slots.checked_mul(size_of::<Record>())?).ok()?)
}

fn inspect(bytes: &[u8], slots: usize, ledger: &mut AdmissionLedger) -> Result<Census, Failure> {
    let cost = price(slots).ok_or(Failure::Layout)?;
    check_image(bytes, slots)?;
    let id = ledger
        .reserve(1, Holder::Owner, Class::Execution, cost)
        .map_err(|_| Failure::Budget)?;
    let (answer, sample) = measure(|| scan(bytes, slots));
    assert!(ledger.acknowledge_release(1, Holder::Owner, id).unwrap());
    assert_eq!(sample.live, 0);
    if answer != Err(Failure::Allocation) {
        assert_eq!(sample.allocations, 1);
        assert_eq!(u64::try_from(sample.peak).unwrap(), cost.get());
    }
    answer
}

fn check_image(bytes: &[u8], slots: usize) -> Result<(), Failure> {
    if Some(bytes.len()) != table_bytes(slots)
        || usize::try_from(u32_at(bytes, O_SLOTS)) != Ok(slots)
    {
        return Err(Failure::Layout);
    }
    Ok(())
}

fn storage<T>(slots: usize) -> Result<Vec<T>, Failure> {
    let mut data = Vec::new();
    data.try_reserve_exact(slots)
        .map_err(|_| Failure::Allocation)?;
    if data.capacity() != slots {
        return Err(Failure::Allocation);
    }
    Ok(data)
}

fn sort_unique<T, K: Ord>(values: &mut [T], key: impl Fn(&T) -> K) -> Result<(), Failure> {
    values.sort_unstable_by_key(&key);
    if values.windows(2).any(|pair| key(&pair[0]) == key(&pair[1])) {
        return Err(Failure::Records);
    }
    Ok(())
}

// Check the combined balance before either class can overflow.
// Replayed rows may be in debt. Only reject structurally invalid rows.
fn charge(
    usage: &mut Usage,
    retained: &mut usize,
    slots: usize,
    row: Record,
) -> Result<(), Failure> {
    if row.bytes == 0 || usage.total().checked_add(row.bytes).is_none() {
        return Err(Failure::Records);
    }
    match row.class {
        Class::Retention => {
            if *retained >= slots - 1 {
                return Err(Failure::Records);
            }
            *retained += 1;
            usage.retention += row.bytes;
        }
        Class::Execution => usage.execution += row.bytes,
    }
    Ok(())
}

fn decode(bytes: &[u8], slots: usize) -> Result<(Vec<Record>, Usage, usize), Failure> {
    let mut rows = storage(slots)?;
    let commit = u64_at(bytes, O_COMMIT);
    let next_id = u64_at(bytes, O_NEXT_ID);
    let mut usage = Usage::default();
    let mut retained = 0;
    for slot in 0..slots {
        let record = Record::read(bytes, slot, commit).ok_or(Failure::Records)?;
        rows.push(record);
        if record.state != STATE_FUNDED {
            continue;
        }
        if record.id >= next_id {
            return Err(Failure::Records);
        }
        charge(&mut usage, &mut retained, slots, record)?;
    }
    Ok((rows, usage, retained))
}

fn scan(bytes: &[u8], slots: usize) -> Result<Census, Failure> {
    let (mut rows, usage, _) = decode(bytes, slots)?;
    rows.retain(|row| row.state == STATE_FUNDED);
    sort_unique(&mut rows, |r| (r.holder, r.generation, r.key))?;
    sort_unique(&mut rows, |r| r.id)?;
    Ok(Census {
        records: rows.len(),
        usage,
    })
}
mod tests {
    use super::super::super::{
        attach, backend, limits, plain, sized, table, Holder, Host, Interrupt, Liveness,
        NonZeroUsize,
    };
    use super::*;
    use crate::memory::host::{
        put_u64, record_offset, Fenced, HostError, CLASS_RETENTION, R_BYTES, R_CLASS, R_ID, R_KEY,
        R_PSEQ, R_STATE,
    };

    fn run(table: &[u8], slots: usize, budget: u64) -> Result<Census, Failure> {
        let mut ledger = AdmissionLedger::new(1, limits(budget, 0), NonZeroUsize::new(2).unwrap());
        let result = inspect(table, slots, &mut ledger);
        assert_eq!(ledger.records(), 0);
        assert_eq!(ledger.usage().total(), 0);
        result
    }

    fn compare(bytes: &[u8], slots: usize) {
        let cost = price(slots).unwrap().get();
        let mut copy = bytes.to_vec();
        assert_eq!(run(bytes, slots, cost - 1), Err(Failure::Budget));
        let actual = run(bytes, slots, cost);
        super::lookup::check_replay(bytes, slots, &actual);
        assert_eq!(bytes, copy);
        // Keep the same epoch: compare the original committed population,
        // without any liveness cleanup.
        match Host::attach_with(
            &mut copy,
            1,
            limits(1, 0),
            NonZeroUsize::new(slots).unwrap(),
            plain,
            |_| Liveness::Unknown,
        ) {
            Ok(host) => assert_eq!(
                actual,
                Ok(Census {
                    records: host.records(),
                    usage: host.usage()
                })
            ),
            Err(Fenced::Records(_)) => assert_eq!(actual, Err(Failure::Records)),
            Err(other) => panic!("unexpected host rejection {other:?}"),
        }
    }

    #[test]
    fn read_only_census_handles_empty_full_and_released_images() {
        for slots in [1, 8, 64, 1024] {
            let mut bytes = vec![0; table_bytes(slots).unwrap()];
            let mut grants = Vec::new();
            let mut host = Host::attach_with(
                &mut bytes,
                1,
                limits(4096, 0),
                NonZeroUsize::new(slots).unwrap(),
                plain,
                |_| Liveness::Alive,
            )
            .unwrap();
            compare(&host.checkpoint(), slots);
            for i in 0..slots {
                // Reuse the key across distinct backend generations.
                let holder = Holder::Backend(backend(77, i64::try_from(i).unwrap() + 1));
                let id = if i + 1 == slots {
                    host.reserve_drain(holder, sized(1))
                } else if i < host.retention_record_limit() {
                    host.reserve(holder, Class::Retention, sized(2), 1)
                } else {
                    host.reserve(holder, Class::Execution, sized(2), 1)
                }
                .unwrap();
                grants.push((holder, id));
            }
            compare(&host.checkpoint(), slots);
            for (holder, id) in grants.into_iter().step_by(2) {
                assert!(host.release(holder, id).unwrap());
            }
            compare(&host.checkpoint(), slots);
        }
    }

    // Capture a genuine publication with exactly one changed row.
    // Only the header sequence changes at publish. Restore its prior
    // value on a copy to keep the pending row armed but unpublished.
    fn check_publication(mut image: Vec<u8>, prior: u64, before: u64, after: u64) {
        let at = record_offset(8, 0).unwrap();
        let pending = u64_at(&image, at + R_PSEQ);
        assert_eq!(pending, prior + 1);
        assert_eq!(pending, u64_at(&image, O_COMMIT));
        verify_balance(&image, after);

        put_u64(&mut image, O_COMMIT, prior);
        assert!(u64_at(&image, at + R_PSEQ) > u64_at(&image, O_COMMIT));
        verify_balance(&image, before);
    }

    fn verify_balance(image: &[u8], retention: u64) {
        let expected = Census {
            records: usize::from(retention != 0),
            usage: Usage {
                retention,
                execution: 0,
            },
        };
        // The host and scan share Record::read. Also check the expected
        // result independently so a common decoding fault cannot pass.
        assert_eq!(run(image, 8, u64::MAX), Ok(expected));
        compare(image, 8);
    }

    #[test]
    fn a_pending_change_counts_only_after_publication() {
        let holder = Holder::Backend(backend(42, 100));
        let mut image = table();
        let mut host = attach(&mut image, 1);
        let prior = u64_at(&host.checkpoint(), O_COMMIT);
        let id = host.reserve(holder, Class::Retention, sized(9), 7).unwrap();
        check_publication(host.checkpoint(), prior, 0, 9);

        let prior = u64_at(&host.checkpoint(), O_COMMIT);
        assert!(host.release(holder, id).unwrap());
        check_publication(host.checkpoint(), prior, 9, 0);
    }

    #[test]
    fn a_live_owner_rolls_back_failed_transitions() {
        let holder = Holder::Backend(backend(42, 100));
        let mut image = table();
        let mut host = attach(&mut image, 1);
        host.inject(Interrupt::BeforeCommit);
        assert_eq!(
            host.reserve(holder, Class::Retention, sized(9), 7),
            Err(HostError::Interrupted)
        );
        assert_eq!(
            u64_at(&host.checkpoint(), record_offset(8, 0).unwrap() + R_PSEQ),
            0
        );
        verify_balance(&host.checkpoint(), 0);
        let mut host = attach(host.into_table(), 1);
        let id = host.reserve(holder, Class::Retention, sized(9), 7).unwrap();
        verify_balance(&host.checkpoint(), 9);
        host.inject(Interrupt::BeforeCommit);
        assert_eq!(host.release(holder, id), Err(HostError::Interrupted));
        assert_eq!(
            u64_at(&host.checkpoint(), record_offset(8, 0).unwrap() + R_PSEQ),
            0
        );
        verify_balance(&host.checkpoint(), 9);
        let mut host = attach(host.into_table(), 1);
        assert!(host.release(holder, id).unwrap());
        verify_balance(&host.checkpoint(), 0);
    }

    #[test]
    fn reject_duplicate_identity_bad_rows_and_usage_overflow() {
        let mut bytes = table();
        let mut host = attach(&mut bytes, 1);
        let holder = Holder::Backend(backend(77, 100));
        host.reserve(holder, Class::Retention, sized(3), 5).unwrap();
        host.reserve(holder, Class::Execution, sized(4), 6).unwrap();
        // Fold committed changes before mutating the committed fields.
        let mut bytes = attach(host.into_table(), 1).checkpoint();
        let a = record_offset(8, 0).unwrap();
        let b = record_offset(8, 1).unwrap();
        for (offset, bad) in [
            (b + R_ID, u64_at(&bytes, a + R_ID)),
            (b + R_ID, u64::MAX),
            (b + R_BYTES, 0),
            (b + R_BYTES, u64::MAX),
        ] {
            let mut invalid = bytes.clone();
            put_u64(&mut invalid, offset, bad);
            compare(&invalid, 8);
            assert_eq!(run(&invalid, 8, u64::MAX), Err(Failure::Records));
        }
        let mut invalid = bytes.clone();
        invalid[b + R_STATE] = 255;
        assert_eq!(run(&invalid, 8, u64::MAX), Err(Failure::Records));
        compare(&invalid, 8);
        invalid.clone_from(&bytes);
        invalid[b + R_KEY..b + R_KEY + 4].copy_from_slice(&bytes[a + R_KEY..a + R_KEY + 4]);
        compare(&invalid, 8);
        assert_eq!(run(&invalid, 8, u64::MAX), Err(Failure::Records));

        let mut host = attach(&mut bytes, 1);
        for key in 7..12 {
            host.reserve(holder, Class::Execution, sized(1), key)
                .unwrap();
        }
        host.reserve_drain(holder, sized(1)).unwrap();
        let mut full = attach(host.into_table(), 1).checkpoint();
        for slot in 0..8 {
            full[record_offset(8, slot).unwrap() + R_CLASS] = CLASS_RETENTION;
        }
        compare(&full, 8);
        assert_eq!(run(&full, 8, u64::MAX), Err(Failure::Records));
    }

    #[test]
    fn reject_impossible_workspace_and_short_input() {
        for slots in [0, 1025, usize::MAX] {
            assert!(price(slots).is_none());
        }
        assert_eq!(run(&[], 8, u64::MAX), Err(Failure::Layout));
        let mut bytes = table();
        drop(attach(&mut bytes, 1));
        assert_eq!(run(&bytes, 7, u64::MAX), Err(Failure::Layout));
        assert_eq!(
            run(&bytes[..table_bytes(7).unwrap()], 7, u64::MAX),
            Err(Failure::Layout)
        );
    }
}

#[path = "bounded/lookup.rs"]
mod lookup;
