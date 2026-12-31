//! Position checks independent of the implementation's block width.
use super::adaptive::{reduce_checked, reduce_simd};
use super::cases::{batch, Row};
use crate::memory::read::ReadBudget;
use crate::storage::{ReadCancellation, StorageError};

#[test]
fn sliced_runs_preserve_full_width_keys_and_first_unequal_values() {
    // Runs of seventeen shift successive boundaries by one lane in blocks
    // of eight. Both wide columns change only in the high 32 bits.
    for wide_key in [false, true] {
        for wide_value in [false, true] {
            for descending in [false, true] {
                let step = if wide_key { 1_i64 << 32 } else { 1 };
                let other = if wide_value {
                    7 + (1_i64 << 32)
                } else {
                    i64::from(i32::MIN)
                };
                let mut rows: Vec<Row> = vec![(Some(99), Some(-1)); 7];
                for i in 0..576 {
                    let key = (i / 17 - 16) * step + 3;
                    let value = if matches!(i % 17, 8 | 16) { other } else { 7 };
                    rows.push((Some(if descending { -key } else { key }), Some(value)));
                }
                // Two excluded rows precede the live selection in this slice.
                rows.push((Some(-99), Some(-1)));
                let input = batch(&rows, wide_key, wide_value).slice(5, rows.len() - 5);
                let cancel = ReadCancellation::default();
                for n in 513..=576 {
                    let live = (2..n + 2).collect::<Vec<u32>>();
                    let expected = live
                        .iter()
                        .copied()
                        .filter(|i| matches!((i - 2) % 17, 0 | 8))
                        .collect::<Vec<_>>();
                    let credit = u64::from(n) * 4;
                    let budget = ReadBudget::for_test(credit);
                    let selection = reduce_simd(&input, 1, 0, Some(&live), &budget, &cancel)
                        .unwrap()
                        .unwrap();
                    assert_eq!(selection.indices(), expected, "live length {n}");
                    assert_eq!(budget.free(), 0);
                    drop(selection);
                    assert_eq!(budget.free(), credit);
                }
            }
        }
    }
}

#[test]
fn late_reversal_discards_all_witnesses_and_refunds_credit() {
    let cancel = ReadCancellation::default();
    let budget = ReadBudget::for_test(8192);
    // Keep the first and last keys in ascending order even when the
    // penultimate key reverses direction. Only its upper half changes.
    for n in 1025..=1088 {
        let mut rows = (0..n)
            .map(|i| (Some((i / 16) << 32), Some(i % 3)))
            .collect::<Vec<Row>>();
        let penultimate = rows.len() - 2;
        rows[penultimate].0 = Some(1_i64 << 32);
        let input = batch(&rows, true, false);
        assert!(reduce_simd(&input, 1, 0, None, &budget, &cancel)
            .unwrap()
            .is_none());
        assert_eq!(budget.free(), 8192);
    }
}

#[test]
fn ordered_budget_refusal_and_cancellation_return_no_selection() {
    let input = batch(&vec![(Some(1), Some(3)); 2048], false, true);
    let budget = ReadBudget::for_test(8191);
    let cancel = ReadCancellation::default();
    assert!(reduce_simd(&input, 1, 0, None, &budget, &cancel)
        .unwrap()
        .is_none());
    assert_eq!(budget.free(), 8191);
    cancel.cancel();
    assert!(matches!(
        reduce_simd(&input, 1, 0, None, &budget, &cancel),
        Err(StorageError::ReadInterrupted)
    ));
    assert_eq!(budget.free(), 8191);
}

#[test]
fn cancellation_mid_scan_refunds_the_incomplete_selection() {
    let rows = (0..4096)
        .map(|i| (Some(i / 17), Some(i % 5)))
        .collect::<Vec<Row>>();
    let input = batch(&rows, false, true);
    let credit = 4096 * 4;
    let budget = ReadBudget::for_test(credit);
    let token = ReadCancellation::default();
    let mut funded_polls = 0;
    let result = reduce_checked::<true>(&input, 1, 0, None, &budget, || {
        if budget.free() < credit {
            funded_polls += 1;
            if funded_polls == 2 {
                token.cancel();
            }
        }
        token.check()
    });
    assert!(matches!(result, Err(StorageError::ReadInterrupted)));
    assert_eq!(budget.free(), credit);
}
