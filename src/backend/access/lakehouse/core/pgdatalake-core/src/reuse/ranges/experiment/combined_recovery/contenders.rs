//! Compete for the C2j allowances without ever sharing a mutable table.
use super::{
    populate, recover, recover_with, table_bytes, AtomicU64, Book, Liveness, Plan, Refusal,
};
use std::sync::mpsc::sync_channel;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Second {
    Short,
    Cancel,
    Exact,
}

#[test]
fn overlapping_recoveries_keep_independent_table_and_grant_lifetimes() {
    for slots in [8, 64, 1024] {
        for second in [Second::Short, Second::Cancel, Second::Exact] {
            compete(Plan::for_slots(slots).unwrap(), second);
        }
    }
}

fn compete(plan: Plan, second: Second) {
    let len = table_bytes(plan.slots).unwrap();
    let fixed = len + align_of::<AtomicU64>() - 1;
    let base = 2 * u64::try_from(fixed).unwrap();
    let peak = plan.retained + plan.extra;
    let total = base + 2 * peak - u64::from(second == Second::Short);
    let book = Book::new(total, 0, 16);
    let storage = book.execution(base).unwrap();
    let mut bytes = vec![0; 2 * fixed].into_boxed_slice();
    let (a, b) = bytes.split_at_mut(fixed);
    let [first, peer] = [a, b].map(|buffer| {
        let start = buffer.as_ptr().align_offset(align_of::<AtomicU64>());
        let table = &mut buffer[start..start + len];
        populate(table, plan.slots);
        table
    });
    let original = peer.to_vec();
    book.delay_releases(true);
    std::thread::scope(|threads| {
        let book = &book;
        // Zero-capacity channels pause the first attempt with both grants
        // live before attach. On failure, disconnect wakes the other side.
        let (ready, arrived) = sync_channel(0);
        let (resume, wait) = sync_channel(0);
        let worker = threads.spawn(move || {
            recover_with(book, first, Liveness::Unknown, plan, || {
                ready.send(()).is_ok() && wait.recv().is_ok()
            })
        });
        arrived.recv().unwrap();
        assert_eq!(book.stats().1.total(), base + peak);
        let attempt = recover_with(book, peer, Liveness::Gone, plan, || {
            assert_eq!(book.stats().1.total(), base + 2 * peak);
            assert!(book.execution(1).is_none());
            second != Second::Cancel
        });
        let pending = book.pending_releases();
        let expected = match second {
            Second::Short => vec![plan.retained],
            Second::Cancel => vec![plan.extra, plan.retained],
            Second::Exact => vec![plan.extra],
        };
        assert_eq!(book.pending(), expected);
        resume.send(()).unwrap();
        let live = worker.join().unwrap().unwrap();
        assert_eq!(live.host.epoch(), 2);
        assert_eq!(live.host.records(), plan.slots);
        let recovered = match attempt {
            Ok(host) => {
                assert_eq!(second, Second::Exact);
                assert_eq!(book.pending(), [plan.extra, plan.extra]);
                host
            }
            Err(reason) => {
                assert!(matches!(
                    (second, reason),
                    (Second::Short, Refusal::Budget) | (Second::Cancel, Refusal::Cancelled)
                ));
                assert_eq!(peer, original);
                // Neither a failed admission nor a cancelled attempt can
                // immediately reuse credit awaiting acknowledgement.
                assert!(matches!(
                    recover(book, peer, Liveness::Gone, plan),
                    Err(Refusal::Budget)
                ));
                assert_eq!(peer, original);
                for refund in &pending {
                    assert!(refund.acknowledge().unwrap());
                }
                assert_eq!(book.pending(), [plan.extra]);
                if second == Second::Short {
                    // The first host still owes the scratch refund.
                    book.delay_releases(false);
                    assert!(matches!(
                        recover(book, peer, Liveness::Gone, plan),
                        Err(Refusal::Budget)
                    ));
                    assert_eq!(peer, original);
                    assert_eq!(book.retry_releases(), 1);
                }
                recover(book, peer, Liveness::Gone, plan).unwrap()
            }
        };
        assert_eq!(recovered.host.epoch(), 2);
        assert_eq!(recovered.host.records(), 0);
        book.delay_releases(false);
        assert_eq!(
            book.retry_releases(),
            if second == Second::Short { 0 } else { 2 }
        );
        let grants = book.snapshot();
        for refund in pending {
            assert!(!refund.acknowledge().unwrap());
        }
        assert_eq!(book.snapshot(), grants);
        assert_eq!(book.stats().1.total(), base + 2 * plan.retained);
        drop(live);
        assert_eq!(book.stats().1.total(), base + plan.retained);
        drop(recovered);
        assert_eq!(book.stats().1.total(), base);
    });
    drop(bytes);
    drop(storage);
    assert_eq!(book.snapshot(), Vec::new());
}
