//! A stream leaves out single rows by the hints of its plan. The host rechecks
//! each row it gets, so a row that cannot be judged still comes.
use super::late_stream::{opened, table_of, Rows, FILES, KEY, ROW};
use super::*;
use crate::published_reader::{
    IntegerComparison as Op, IntegerCondition, IntegerPredicate, IntegerSet, KeyOrder,
    PublishedReadPlan,
};
use arrow::array::Array;

/// The label column. Its value "erase" is deleted by equality.
const LABEL: i64 = 11;

type Pairs = Vec<(Option<i64>, i64)>;
type Keeps = fn(i64) -> bool;

fn term(field_id: i64, test: IntegerCondition) -> IntegerPredicate {
    IntegerPredicate { field_id, test }
}

fn is_in(keys: &[i64]) -> IntegerCondition {
    IntegerCondition::In(IntegerSet::from_json(&json!(keys)).unwrap())
}

fn plan(fixture: &SignedFixture, hints: &[IntegerPredicate]) -> PublishedReadPlan {
    fixture
        .published_table()
        .prepare_pruned(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[KEY, ROW], 1, BYTE_BUDGET),
            hints,
        )
        .unwrap()
}

fn rows_of(mut stream: VisibleBatchStream) -> Pairs {
    let mut rows = Pairs::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let keys = long_column(batch.record_batch(), 0);
        let numbers = long_column(batch.record_batch(), 1);
        rows.extend(keys.iter().zip(numbers.iter().map(Option::unwrap)));
    }
    rows
}

fn read(fixture: &SignedFixture, hints: &[IntegerPredicate]) -> Pairs {
    rows_of(
        plan(fixture, hints)
            .open_all(ReadCancellation::default())
            .unwrap(),
    )
}

/// Every file has keys on both sides of each condition, and a NULL.
fn mixed() -> [Rows; 4] {
    std::array::from_fn(|n| {
        let low = i64::try_from(n).unwrap();
        vec![Some(low), None, Some(low + 10), Some(5), Some(low + 20)]
    })
}

fn numbered(files: &[Rows; 4]) -> Pairs {
    files.iter().flatten().copied().zip(0..).collect()
}

#[test]
fn only_rows_that_a_hint_rules_out_are_left_out() {
    let files = mixed();
    let fixture = table_of(&files, true);
    let all = numbered(&files);
    assert_eq!(read(&fixture, &[]), all);
    let compare = IntegerCondition::Compare;
    let cases: [(Vec<IntegerCondition>, Keeps); 8] = [
        (vec![compare(Op::Gt, 10)], |k| k > 10),
        (vec![compare(Op::Le, 5)], |k| k <= 5),
        (vec![compare(Op::Eq, 5)], |k| k == 5),
        (vec![compare(Op::Ge, i64::MIN)], |_| true),
        (vec![IntegerCondition::Between(3, 11)], |k| {
            (3..=11).contains(&k)
        }),
        (vec![is_in(&[5, 11, 22])], |k| [5, 11, 22].contains(&k)),
        (
            vec![is_in(&[0, 2, 4, 5, 7, 9, 11, 13, 15, 17, 19, 21])],
            |k| [0, 2, 5, 11, 13, 21].contains(&k),
        ),
        (vec![compare(Op::Ge, 5), compare(Op::Lt, 20)], |k| {
            (5..20).contains(&k)
        }),
    ];
    for (tests, keeps) in cases {
        let hints: Vec<_> = tests.into_iter().map(|test| term(KEY, test)).collect();
        // NULL stays, and so does the order and the number of each row.
        let want: Pairs = (all.iter().copied())
            .filter(|(key, _)| key.is_none_or(keeps))
            .collect();
        assert_eq!(read(&fixture, &hints), want, "{hints:?}");
    }
}

#[test]
fn a_hint_that_does_not_bind_leaves_out_no_row() {
    let files = mixed();
    let fixture = table_of(&files, true);
    let good = term(KEY, IntegerCondition::Compare(Op::Gt, 10));
    // A text column and one that the table does not have.
    for field in [LABEL, 999] {
        let bad = term(field, IntegerCondition::Compare(Op::Gt, 10));
        assert_eq!(read(&fixture, &[good.clone(), bad]), numbered(&files));
    }
}

#[test]
fn a_key_outside_the_projection_leaves_out_no_row() {
    let files = mixed();
    let fixture = table_of(&files, false);
    let stream = fixture
        .published_table()
        .prepare_pruned(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[ROW], 1, BYTE_BUDGET),
            &[term(KEY, IntegerCondition::Compare(Op::Eq, 5))],
        )
        .unwrap()
        .open_all(ReadCancellation::default());
    let mut stream = stream.unwrap();
    let mut rows = 0;
    while let Some(batch) = stream.next_batch().unwrap() {
        rows += batch.record_batch().num_rows();
    }
    assert_eq!(rows, 20);
}

/// Deletes are found by the true place of a row in its file, and by the
/// values of columns that are not handed over.
#[test]
fn deletes_and_hints_leave_out_their_own_rows() {
    let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::Available);
    let keys = |hints: &[IntegerPredicate]| -> Vec<_> {
        let mut stream = plan(&fixture, hints)
            .open_all(ReadCancellation::default())
            .unwrap();
        let mut keys = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            keys.extend(long_column(batch.record_batch(), 0).iter().flatten());
        }
        keys
    };
    assert_eq!(keys(&[]), [11, 12, 20, 21, 22]);
    for (wanted, rest) in [
        (&[10, 12, 21][..], &[12, 21][..]),
        (&[10], &[]),
        (&[11, 20, 22], &[11, 20, 22]),
    ] {
        assert_eq!(keys(&[term(KEY, is_in(wanted))]), rest);
    }
}

#[test]
fn a_cutoff_and_a_hint_each_leave_out_their_rows() {
    let files = mixed();
    let fixture = table_of(&files, true);
    let hint = term(KEY, IntegerCondition::Compare(Op::Ge, 5));
    let mut stream = plan(&fixture, &[hint])
        .open_all(ReadCancellation::default())
        .unwrap();
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    assert!(stream.start_top(KEY, 2, order));
    let (mut keys, mut nulls) = (Vec::new(), 0);
    while let Some(batch) = stream.next_batch().unwrap() {
        let column = long_column(batch.record_batch(), 0);
        let some: Vec<_> = column.iter().flatten().collect();
        nulls += column.null_count();
        assert!(stream.offer_top(&some, column.null_count()));
        keys.extend(some);
    }
    assert!(keys.iter().all(|&key| key >= 5), "{keys:?}");
    // The two smallest keys that pass the hint have to be there. The cutoff
    // dropped rows that the hint alone would have let through.
    keys.sort_unstable();
    assert_eq!(keys[..2], [5, 5]);
    assert!(keys.len() + nulls < 15, "{keys:?} {nulls}");
    assert!(stream.rows_skipped_late() > 0);
}

#[test]
fn tiles_hand_over_the_rows_of_one_stream() {
    let files = mixed();
    let fixture = table_of(&files, false);
    let hints = [term(KEY, is_in(&[5, 11, 22]))];
    let plan = plan(&fixture, &hints);
    let limits = ReadTileLimits {
        max_files: std::num::NonZeroUsize::MIN,
        ..ReadTileLimits::default()
    };
    let tiles: Vec<_> = plan.tiles(limits).collect();
    assert_eq!(tiles.len(), 4);
    let rows: Pairs = tiles
        .into_iter()
        .flat_map(|tile| rows_of(tile.open(ReadCancellation::default()).unwrap()))
        .collect();
    assert_eq!(rows, read(&fixture, &hints));
}

/// One call passes over every file without a row to give. Such a file still
/// counts as read, so the next one starts with larger reads. Otherwise a
/// condition would cost requests where it finds nothing.
#[test]
fn files_without_a_matching_row_come_as_no_batch() {
    // Large enough to have a later file's footer read in one request.
    let odd = || (0..9000).map(|k| Some(2 * k + 1)).collect::<Rows>();
    let table = |last: i64| {
        let mut files = [odd(), odd(), odd(), odd()];
        files[3][4000] = Some(last);
        files
    };
    let read = |files: &[Rows; 4], hints: &[IntegerPredicate]| {
        let fixture = table_of(files, false);
        let mut stream = plan(&fixture, hints)
            .open_all(ReadCancellation::default())
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            batches.push(batch.record_batch().num_rows());
        }
        assert_eq!(opened(&fixture).len(), 4);
        // The requests of each file, and those for the length of its footer.
        let asked = FILES.map(|name| {
            let asked = object_requests(&fixture, 0, name);
            let short = |r: &&SignedRequest| r.range.is_some_and(|(from, to)| to - from == 7);
            (asked.len(), asked.iter().filter(short).count())
        });
        (batches, asked, stream.stats().delivered_buffer_bytes)
    };
    let files = table(2);
    let (some, asked, bytes) = read(&files, &[term(KEY, is_in(&[2]))]);
    let (all, asked_for_all, more_bytes) = read(&files, &[]);
    assert_eq!(some, [1]);
    assert_eq!(all.iter().sum::<usize>(), 4 * 9000);
    assert!(bytes < more_bytes);
    assert_eq!(asked.map(|(_, short)| short), [1, 0, 0, 0]);
    for (some, all) in asked.into_iter().zip(asked_for_all).skip(1) {
        assert!(some.0 <= all.0, "{asked:?} {asked_for_all:?}");
    }

    // Files of which no row group was read do not count.
    let (some, asked, _) = read(&table(50_000), &[term(KEY, is_in(&[50_000]))]);
    assert_eq!(some, [1]);
    assert_eq!(asked.map(|(_, short)| short), [1; 4]);
}

/// A list up to its limit, and a join build that takes several lists.
#[test]
fn long_key_lists_keep_each_of_their_rows() {
    let files = [0, 1, 2, 3].map(|n| (0..900).map(|k| Some(k * 4 + n)).collect::<Rows>());
    let fixture = table_of(&files, false);
    let all = numbered(&files);
    for count in [64, 65, 130, 256] {
        // Spread over all files. Every third key is not in the table.
        let keys: Vec<_> = (0..count)
            .map(|k| k * 13 + if k % 3 == 0 { 9000 } else { 0 })
            .collect();
        let want: Pairs = (all.iter().copied())
            .filter(|(key, _)| keys.contains(&key.unwrap()))
            .collect();
        assert!(want.len() > 40);
        if count == 64 {
            assert_eq!(read(&fixture, &[term(KEY, is_in(&keys))]), want);
        }
        let build = keys
            .chunks(50)
            .map(|part| Ok(Int64Array::from(part.to_vec())));
        let plan = fixture
            .published_table()
            .prepare_integer_join(
                &["ns"],
                "events",
                fixture_credentials(),
                VisibleScanRequest::new(PIN, &[KEY, ROW], 1, BYTE_BUDGET),
                KEY,
                build,
            )
            .unwrap();
        let rows = rows_of(plan.open_all(ReadCancellation::default()).unwrap());
        assert_eq!(rows, want, "{count}");
    }
}
