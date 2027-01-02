//! Final Arrow filters on the Rust helper path with local execution credit.
use super::tests::{evolution_io, write_evolution_file};
use super::{FilePredicates, FileRead, ParquetRows, RowDeletes, ScanPredicate as P, StorageError};
use crate::memory::{front, read::ReadBudget};
use std::ops::Range;

#[test]
fn helper_holds_text_credit_until_filter_drop() {
    std::thread::spawn(|| {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "data", None, Some(("hidden", None)));
        let io = evolution_io(dir.path());
        let eq = |value: &str| P::Eq {
            field: "val".into(),
            value: value.into(),
        };
        // Even the second copy must fit before the set removes the duplicate.
        let wide = "é".repeat(64);
        let base = P::Or(vec![eq(&wide), eq("b"), eq(&wide)]);
        let join = P::Lt {
            field: "val".into(),
            value: "é".into(),
        };
        let excluded = P::And(vec![
            P::PruningOnly(Box::new(join.clone())),
            P::Lt {
                field: "hidden".into(),
                value: wide.clone().into(),
            },
        ]);
        let open = |base, join| {
            ParquetRows::open_with_guarded_row_groups(
                &io,
                "data",
                FileRead {
                    projection: &["val"],
                    deletes: RowDeletes::default(),
                    predicate: FilePredicates::new(Some(base), join),
                    binding: None,
                    columns: None,
                    guarded: None,
                    text: None,
                },
            )
        };

        // One projected column, one chunk and one row group. At final filter
        // compilation the temporary read set still holds its slots.
        let projection = (size_of::<String>() + "val".len() + size_of::<usize>()) as u64;
        let map = (size_of::<Range<u64>>() + size_of::<usize>()) as u64;
        let group = size_of::<usize>() as u64;
        let read_set = (size_of::<&str>() + size_of::<usize>()) as u64;
        let text = (2 * wide.len() + "b".len() + "é".len()) as u64;
        let total = front::MINIMUM_WINDOW + projection + map + group + read_set + text;
        let credit = ReadBudget::for_test(total);
        front::install_helper(Some(credit.clone()));

        let held = front::ExecutionPermit::take(1).unwrap();
        assert!(
            matches!(
                open(&base, Some(&join)),
                Err(StorageError::MemoryBudgetExhausted(_))
            ),
            "opened one byte short of the filter text"
        );
        assert_eq!(credit.free(), total - 1);
        drop(held);

        let mut rows = open(&base, Some(&join)).unwrap();
        assert_eq!(credit.free(), read_set);
        assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [1]);
        rows.discard_batches();
        assert_eq!(credit.free(), total - projection - text);
        drop(rows);
        assert_eq!(credit.free(), total);

        let mut rows = open(&excluded, None).unwrap();
        assert_eq!(credit.free(), read_set + text);
        assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [0, 1, 2]);
        drop(rows);
        assert_eq!(credit.free(), total);

        let rows = open(&base, Some(&join)).unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _rows = rows;
                panic!("abandon a funded cursor");
            }))
            .is_err()
        );
        assert_eq!(credit.free(), total);
    })
    .join()
    .unwrap();
}
