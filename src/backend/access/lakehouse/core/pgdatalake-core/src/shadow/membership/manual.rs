//! Manual, single-threaded comparison. Use only in a reserved window.
//! Input is already visible. The same Rust caller materializes integer pairs,
//! sorts them and finishes the membership test in both arms.
use super::reduce;
use crate::memory::read::ReadBudget;
use crate::storage::ReadCancellation;
use arrow::array::{ArrayRef, AsArray, Int64Array};
use arrow::datatypes::Int64Type;
use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

const BATCH: usize = 8192;
const ROWS: usize = 96 * BATCH;
const CREDIT: u64 = 160 * 1024;

#[derive(Clone, Copy, Debug)]
enum Shape {
    Dense,
    Unique,
    Clustered,
    Shuffled,
    Skewed,
}

fn input(shape: Shape) -> (Vec<RecordBatch>, Vec<i64>) {
    let mut order = (0..ROWS).collect::<Vec<_>>();
    if !matches!(shape, Shape::Clustered) {
        // Fixed permutation. The clustered and shuffled cases differ only in order.
        let mut state = 17_u64;
        for i in (1..ROWS).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            order.swap(i, usize::try_from(state % (i as u64 + 1)).unwrap());
        }
    }
    let mut oracle = BTreeMap::new();
    let mut batches = Vec::new();
    for block in order.as_chunks::<BATCH>().0 {
        let mut keys = Vec::with_capacity(BATCH);
        let mut values = Vec::with_capacity(BATCH);
        for &row in block {
            let key = match shape {
                Shape::Dense => row % 32,
                Shape::Clustered | Shape::Shuffled => row / 12,
                Shape::Skewed if row % 10 < 9 => row % 8,
                Shape::Unique | Shape::Skewed => row,
            };
            let k = i64::try_from(key).unwrap();
            let v = if key % 4 == 0 {
                0
            } else {
                i64::try_from(row % 7).unwrap()
            };
            let (lo, hi) = oracle.entry(k).or_insert((v, v));
            *lo = (*lo).min(v);
            *hi = (*hi).max(v);
            keys.push(k);
            values.push(v);
        }
        batches.push(
            RecordBatch::try_from_iter([
                ("key", Arc::new(Int64Array::from(keys)) as ArrayRef),
                ("value", Arc::new(Int64Array::from(values)) as ArrayRef),
            ])
            .unwrap(),
        );
    }
    let answer = oracle
        .into_iter()
        .filter_map(|(k, (lo, hi))| (lo != hi).then_some(k))
        .collect();
    (batches, answer)
}

fn evaluate(batches: &[RecordBatch], enabled: bool) -> (Vec<i64>, usize, usize) {
    let budget = ReadBudget::for_test(CREDIT);
    let cancel = ReadCancellation::default();
    let mut pairs = Vec::new();
    let mut changed = 0;
    for batch in batches {
        let keys = batch.column(0).as_primitive::<Int64Type>();
        let values = batch.column(1).as_primitive::<Int64Type>();
        let selection = if enabled {
            reduce(batch, 0, 1, None, &budget, &cancel).unwrap()
        } else {
            None
        };
        let pair = |i| (keys.value(i), values.value(i));
        if let Some(rows) = selection {
            changed += 1;
            pairs.extend(rows.indices().iter().map(|&i| pair(i as usize)));
        } else {
            pairs.extend((0..batch.num_rows()).map(pair));
        }
    }
    assert_eq!(budget.free(), CREDIT);
    let submitted = pairs.len();
    pairs.sort_unstable();
    let mut members = Vec::new();
    for group in pairs.chunk_by(|a, b| a.0 == b.0) {
        if group[0].1 != group.last().unwrap().1 {
            members.push(group[0].0);
        }
    }
    (members, submitted, changed)
}

#[test]
#[ignore = "manual Arrow timing, requires a reservation under RULES section 10.2"]
fn compare_membership() {
    for (case, shape) in [
        Shape::Dense,
        Shape::Unique,
        Shape::Clustered,
        Shape::Shuffled,
        Shape::Skewed,
    ]
    .into_iter()
    .enumerate()
    {
        let (batches, answer) = input(shape);
        for enabled in [false, true] {
            assert_eq!(evaluate(&batches, enabled).0, answer);
        }
        for round in 0..3 {
            let first = (case + round) % 2 == 1;
            for enabled in [first, !first] {
                let start = Instant::now();
                let (members, submitted, changed) = evaluate(&batches, enabled);
                let ns = start.elapsed().as_nanos();
                assert_eq!(members, answer);
                println!(
                    "MEMBERSHIP {shape:?} {round} {enabled} {ROWS} {submitted} {changed} {} {ns}",
                    members.len()
                );
            }
        }
    }
}
