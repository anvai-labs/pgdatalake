//! Compare the combined witnesses to the original strict integer self-join.
use super::reduce;
use crate::memory::read::ReadBudget;
use crate::storage::{ReadCancellation, StorageError};
use arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(super) type Row = (Option<i64>, Option<i64>);
const CREDIT: u64 = 1 << 20;

pub(super) fn batch(rows: &[Row], wide_key: bool, wide_value: bool) -> RecordBatch {
    fn integers(values: impl Iterator<Item = Option<i64>>, wide: bool) -> ArrayRef {
        if wide {
            Arc::new(Int64Array::from_iter(values))
        } else {
            Arc::new(Int32Array::from_iter(
                values.map(|v| v.map(|n| i32::try_from(n).unwrap())),
            ))
        }
    }
    RecordBatch::try_from_iter([
        ("source", integers(rows.iter().map(|r| r.1), wide_value)),
        ("device", integers(rows.iter().map(|r| r.0), wide_key)),
    ])
    .unwrap()
}

fn pair_oracle(rows: &[Row]) -> BTreeSet<i64> {
    let mut members = BTreeSet::new();
    for &row in rows {
        let (Some(key), Some(value)) = row else {
            continue;
        };
        if rows
            .iter()
            .any(|&(k, v)| k == Some(key) && v.is_some_and(|x| x != value))
        {
            members.insert(key);
        }
    }
    members
}

#[test]
fn all_cuts_preserve_membership_with_a_refused_partition() {
    for (wide_key, wide_value) in [(false, false), (false, true), (true, false), (true, true)] {
        let key = if wide_key { 4_294_967_295 } else { 3 };
        let other = if wide_value { 4_294_967_303 } else { 8 };
        // A narrow cast aliases the wide key with -1 and the wide value with 7.
        let rows = [
            (Some(-1), Some(9)),
            (Some(key), Some(7)),
            (None, Some(1)),
            (Some(key), Some(7)),
            (Some(-1), None),
            (Some(2), Some(4)),
            (Some(2), Some(4)),
            (Some(2), Some(-4)),
            (Some(2), Some(6)),
            (None, Some(2)),
            (Some(key), Some(other)),
            (Some(key), None),
        ];
        let expected = pair_oracle(&rows);
        assert_eq!(expected, BTreeSet::from([key, 2]));
        let input = batch(&rows, wide_key, wide_value);
        let cancel = ReadCancellation::default();
        for a in 0..=rows.len() {
            for b in a..=rows.len() {
                let mut output = Vec::new();
                for (range, credit) in [(0..a, CREDIT), (a..b, 0), (b..rows.len(), CREDIT)] {
                    let part = input.slice(range.start, range.len());
                    let budget = ReadBudget::for_test(credit);
                    let selected = reduce(&part, 1, 0, None, &budget, &cancel).unwrap();
                    if credit == 0 || range.is_empty() {
                        assert!(selected.is_none());
                    }
                    if let Some(selection) = selected {
                        let positions = selection.indices();
                        assert!(positions.len() < range.len());
                        assert!(positions.windows(2).all(|p| p[0] < p[1]));
                        output.extend(positions.iter().map(|&p| rows[range.clone()][p as usize]));
                    } else {
                        output.extend_from_slice(&rows[range]);
                    }
                    assert_eq!(budget.free(), credit);
                }
                assert_eq!(pair_oracle(&output), expected, "cuts at {a}, {b}");
            }
        }
    }
}

#[test]
fn retain_the_first_two_distinct_live_values_in_input_order() {
    let rows = [
        (Some(0), Some(100)),
        (Some(i64::MIN), Some(7)),
        (Some(0), None),
        (Some(0), Some(3)),
        (Some(i64::MIN), Some(7)),
        (Some(0), Some(4)),
        (None, Some(5)),
        (Some(i64::MIN), Some(i64::MAX)),
        (Some(0), Some(5)),
        (Some(1), Some(1)),
        (Some(1), Some(2)),
        (Some(2), None),
    ];
    let input = batch(&rows, true, true);
    // Rows 0 and 10 have been deleted. Key 1 must stay a singleton.
    let live = [1, 2, 3, 4, 5, 6, 7, 8, 9, 11];
    let budget = ReadBudget::for_test(CREDIT);
    let cancel = ReadCancellation::default();
    let selected = reduce(&input, 1, 0, Some(&live), &budget, &cancel)
        .unwrap()
        .unwrap();
    assert_eq!(selected.indices(), &[1, 3, 5, 7, 9]);
    assert_eq!(
        budget.free(),
        CREDIT - 4 * u64::try_from(live.len()).unwrap()
    );
    drop(selected);
    assert_eq!(budget.free(), CREDIT);
    for unchanged in [&[][..], &[1, 3, 5, 7, 9]] {
        assert!(reduce(&input, 1, 0, Some(unchanged), &budget, &cancel)
            .unwrap()
            .is_none());
        assert_eq!(budget.free(), CREDIT);
    }
}

#[test]
fn skew_and_early_stop_keep_each_selection_funded_until_drop() {
    const _: () = assert!(size_of::<Option<super::Witness>>() <= 8);
    let mut rows = vec![(Some(8), Some(1)); 8192];
    rows[8191].1 = Some(2);
    let input = batch(&rows, false, false);
    // Two live u32 output vectors and one table of two slots per row.
    let limit = 24 * u64::try_from(rows.len()).unwrap();
    let budget = ReadBudget::for_test(limit);
    let run = || {
        reduce(&input, 1, 0, None, &budget, &ReadCancellation::default())
            .unwrap()
            .unwrap()
    };
    let first = run();
    let second = run();
    let bytes = 8192 * 4;
    assert_eq!(budget.free(), limit - bytes * 2);
    drop(first);
    assert_eq!(budget.free(), limit - bytes);
    assert_eq!(second.indices(), &[0, 8191]);
    drop(second);
    assert_eq!(budget.free(), limit);
}

#[test]
fn refusal_does_not_hide_invalid_shapes_or_interruption() {
    let input = batch(&[(Some(1), Some(7)); 4], false, true);
    let text = RecordBatch::try_from_iter([
        ("key", input.column(1).clone()),
        (
            "other",
            Arc::new(StringArray::from(vec!["v"; 4])) as ArrayRef,
        ),
    ])
    .unwrap();
    for credit in [0, CREDIT] {
        let budget = ReadBudget::for_test(credit);
        let cancel = ReadCancellation::default();
        for (data, key, value) in [
            (&input, 2, 0),
            (&input, 0, 2),
            (&input, 0, 0),
            (&text, 0, 1),
            (&text, 1, 0),
        ] {
            assert!(reduce(data, key, value, None, &budget, &cancel).is_err());
        }
        for bad in [&[0, 0][..], &[2, 1], &[0, 1, 4], &[u32::MAX]] {
            assert!(reduce(&input, 0, 1, Some(bad), &budget, &cancel).is_err());
        }
        cancel.cancel();
        for live in [None, Some(&[][..])] {
            assert!(matches!(
                reduce(&input, 0, 1, live, &budget, &cancel),
                Err(StorageError::ReadInterrupted)
            ));
        }
        assert_eq!(budget.free(), credit);
    }
}

#[test]
fn partial_funding_releases_output_and_null_only_keys_emit_nothing() {
    let input = batch(&[(Some(42), None); 3], true, false);
    let cancel = ReadCancellation::default();
    let output = 3 * size_of::<u32>();
    let total = output + 8 * size_of::<Option<super::Witness>>();
    for bytes in [output - 1, output, total - 1, total] {
        let bytes = u64::try_from(bytes).unwrap();
        let budget = ReadBudget::for_test(bytes);
        let selection = reduce(&input, 1, 0, None, &budget, &cancel).unwrap();
        if bytes == u64::try_from(total).unwrap() {
            // Some(empty) excludes every row. None would preserve all three.
            assert_eq!(selection.unwrap().indices(), &[] as &[u32]);
        } else {
            assert!(selection.is_none());
        }
        assert_eq!(budget.free(), bytes);
    }
}

#[test]
fn collisions_never_conflate_keys_or_exceed_the_probe_cap() {
    use std::hash::{BuildHasher, RandomState};

    let key = 9_i64;
    let input = batch(
        &[
            (Some(42), Some(1)),
            (Some(key), Some(1)),
            (Some(key), Some(1)),
            (Some(key), Some(2)),
            (Some(key), Some(3)),
        ],
        true,
        false,
    );
    let keys = super::Column::new(input.column(1).as_ref()).unwrap();
    let values = super::Column::new(input.column(0).as_ref()).unwrap();
    let columns = super::Columns { keys, values };
    let state = RandomState::new();
    let occupied = Some(super::Witness {
        row: 0,
        multiple: false,
    });
    let mut slots = [occupied; 128];
    let start = usize::try_from(state.hash_one(key) & 127).unwrap();
    // Leave the 65th probe empty. The kernel must bail out before using it.
    slots[(start + 64 * 65 / 2) & 127] = None;
    assert_eq!(super::retain(&mut slots, &state, &columns, 1), None);
    slots[(start + 1) & 127] = None;
    for (row, take) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(super::retain(&mut slots, &state, &columns, row), Some(take));
    }
}

#[test]
fn interrupt_at_every_checkpoint_releases_the_incomplete_selection() {
    let input = batch(&vec![(Some(1), Some(3)); 4096], true, true);
    let live = (0..4096).collect::<Vec<u32>>();
    let budget = ReadBudget::for_test(CREDIT);
    let mut checks = 0;
    let mut funded = 0;
    let selection = super::reduce_checked(&input, 1, 0, Some(&live), &budget, || {
        checks += 1;
        funded += usize::from(budget.free() < CREDIT);
        Ok(())
    })
    .unwrap()
    .unwrap();
    assert_eq!(selection.indices(), &[0]);
    drop(selection);
    assert!(funded > 1);
    for stop in 1..=checks {
        let mut remaining = stop;
        let cancel = ReadCancellation::default();
        let result = super::reduce_checked(&input, 1, 0, Some(&live), &budget, || {
            remaining -= 1;
            if remaining == 0 {
                cancel.cancel();
            }
            cancel.check()
        });
        assert!(matches!(result, Err(StorageError::ReadInterrupted)));
        assert_eq!(budget.free(), CREDIT);
    }
}

#[test]
fn repeated_runs_need_only_position_credit() {
    let rows = (0..1024)
        .map(|i| (Some(i / 16), Some(i % 3)))
        .collect::<Vec<_>>();
    let data = batch(&rows, true, false);
    let budget = ReadBudget::for_test(4096);
    let selection =
        super::adaptive::reduce(&data, 1, 0, None, &budget, &ReadCancellation::default()).unwrap();
    assert_eq!(selection.as_ref().map(|s| s.indices().len()), Some(128));
}
