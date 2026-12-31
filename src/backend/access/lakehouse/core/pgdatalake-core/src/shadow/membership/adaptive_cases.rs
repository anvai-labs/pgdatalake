//! The order and the exact representatives must agree with a sequential
//! reference even on a slice or after an admission guess proves wrong.
use super::adaptive::{reduce, reduce_checked};
use super::cases::{batch, Row};
use crate::memory::read::ReadBudget;
use crate::storage::{ReadCancellation, StorageError};
use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;

const CREDIT: u64 = 1 << 20;

fn reference(rows: &[Row], live: impl Iterator<Item = u32>) -> Vec<u32> {
    let mut by_key = BTreeMap::<i64, Vec<i64>>::new();
    let mut positions = Vec::new();
    for index in live {
        if let (Some(k), Some(v)) = rows[index as usize] {
            let seen = by_key.entry(k).or_default();
            if seen.len() < 2 && !seen.contains(&v) {
                seen.push(v);
                positions.push(index);
            }
        }
    }
    positions
}

fn check(input: &RecordBatch, rows: &[Row], live: Option<&[u32]>, must_reduce: bool) {
    let n = u32::try_from(rows.len()).unwrap();
    let all = (0..n).collect::<Vec<_>>();
    let original = live.unwrap_or(&all);
    let expected = reference(rows, original.iter().copied());
    let budget = ReadBudget::for_test(CREDIT);
    let selected = reduce(input, 1, 0, live, &budget, &ReadCancellation::default()).unwrap();
    if let Some(selection) = selected {
        assert_eq!(selection.indices(), expected);
        assert!(expected.len() < original.len());
        assert!(
            CREDIT - budget.free()
                >= u64::try_from(std::mem::size_of_val(selection.indices())).unwrap()
        );
    } else {
        assert!(!must_reduce, "unexpected refusal for {n} rows");
    }
    assert_eq!(budget.free(), CREDIT);
}

#[test]
fn narrow_domains_and_long_runs_preserve_full_width_ordered_positions() {
    for wide_key in [false, true] {
        for wide_value in [false, true] {
            let low = if wide_key {
                i64::MIN
            } else {
                i64::from(i32::MIN)
            };
            let high = if wide_key {
                i64::MAX
            } else {
                i64::from(i32::MAX)
            };
            let other = if wide_value { 7 + (1 << 32) } else { -7 };
            for low_key in [low, -16, high - 31] {
                let dense = (0..4096)
                    .map(|i| {
                        let k = low_key + (i * 13 % 32);
                        let v = if i % 3 == 0 || k % 4 == 0 { 7 } else { other };
                        (Some(k), Some(v))
                    })
                    .collect::<Vec<Row>>();
                let input = batch(&dense, wide_key, wide_value);
                check(&input, &dense, None, true);
            }
            for reverse in [false, true] {
                // Long singleton runs and a second value at the very end of
                // other runs. Run lengths cross vector and polling boundaries.
                let rows = (0..4117)
                    .map(|i| {
                        let delta = (i / 17) * 1_000_003;
                        let k = if reverse { high - delta } else { low + delta };
                        let v = if i % 34 == 16 { other } else { 7 };
                        (Some(k), Some(v))
                    })
                    .collect::<Vec<Row>>();
                let sliced = batch(&rows, wide_key, wide_value).slice(5, 4101);
                let live = (7..4094).collect::<Vec<_>>();
                check(&sliced, &rows[5..4106], Some(&live), true);
            }
        }
    }
}

#[test]
fn prefixes_cannot_prove_order_or_bounds() {
    for mut rows in [
        (0..2048)
            .map(|i| (Some(i / 16 * 1_000_003), Some(7)))
            .collect::<Vec<Row>>(),
        (0..2048).map(|i| (Some(i % 17 - 8), Some(7))).collect(),
        (0..2048).map(|i| (Some(i), Some(7))).collect(),
        (0..2048)
            .map(|i| (Some((i * 193) % 2048 * 1_000_003), Some(7)))
            .collect(),
    ] {
        let first = rows[0].0;
        for row in [
            (first, Some(8)),
            (Some(i64::MIN), Some(0)),
            (Some(i64::MAX), Some(1)),
            (None, Some(2)),
            (first, None),
        ] {
            rows.push(row);
            let sparse = [0, 1, 9, 27, u32::try_from(rows.len() - 1).unwrap()];
            let input = batch(&rows, true, true);
            check(&input, &rows, None, false);
            check(&input, &rows, Some(&sparse), false);
        }
    }
}

#[test]
fn refusal_must_preserve_validation_and_release_partial_credit() {
    let input = batch(&vec![(Some(0), Some(1)); 2048], false, true);
    let cancel = ReadCancellation::default();
    for bytes in [0, 1] {
        let budget = ReadBudget::for_test(bytes);
        assert!(reduce(&input, 1, 0, None, &budget, &cancel)
            .unwrap()
            .is_none());
        for invalid in [&[0, 0][..], &[1, 0], &[0, 2048]] {
            assert!(reduce(&input, 1, 0, Some(invalid), &budget, &cancel).is_err());
        }
        for (key, value) in [(0, 0), (2, 0), (0, 2)] {
            assert!(reduce(&input, key, value, None, &budget, &cancel).is_err());
        }
        assert_eq!(budget.free(), bytes);
    }
}

#[test]
fn cancellation_after_admission_never_returns_partial_positions() {
    for rows in [
        (0..8192)
            .map(|i| (Some(i / 16 * 1_000_003), Some(i % 3)))
            .collect::<Vec<Row>>(),
        (0..8192).map(|i| (Some(i % 23 - 7), Some(i % 3))).collect(),
    ] {
        let input = batch(&rows, true, false);
        let budget = ReadBudget::for_test(CREDIT);
        let token = ReadCancellation::default();
        let cancelled = reduce_checked::<false>(&input, 1, 0, None, &budget, || {
            if budget.free() < CREDIT {
                token.cancel();
            }
            token.check()
        });
        assert!(matches!(cancelled, Err(StorageError::ReadInterrupted)));
        assert_eq!(budget.free(), CREDIT);
    }
}

#[test]
fn direct_table_and_output_must_both_fit() {
    let rows = (0..2048)
        .map(|i| (Some(i % 32 - 16), Some(i % 3)))
        .collect::<Vec<Row>>();
    let input = batch(&rows, true, false);
    let positions = 4 * 2048;
    let required = positions + 8 * 32;
    for bytes in [required - 1, required] {
        let budget = ReadBudget::for_test(bytes);
        let selection = reduce(&input, 1, 0, None, &budget, &ReadCancellation::default()).unwrap();
        if bytes == required {
            let selected = selection.unwrap();
            assert_eq!(selected.indices(), reference(&rows, 0..2048));
            assert_eq!(budget.free(), bytes - positions);
        } else {
            assert!(selection.is_none());
        }
        assert_eq!(budget.free(), bytes);
    }
}
