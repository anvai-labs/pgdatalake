//! Manual, single-threaded comparison. Use only in a reserved window.
//! Input is already visible. The same Rust caller materializes integer pairs,
//! sorts them and finishes the membership test in every arm.
use super::{adaptive, reduce};
use crate::memory::read::ReadBudget;
use crate::storage::ReadCancellation;
use arrow::array::{ArrayRef, AsArray, Int64Array};
use arrow::datatypes::Int64Type;
use arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

const BATCH: usize = 8192;
const BATCHES: usize = 96;
const ROWS: usize = BATCHES * BATCH;
const CREDIT: u64 = 160 * 1024;

#[derive(Clone, Copy, Debug)]
enum Shape {
    Dense,
    Unique,
    Clustered,
    Shuffled,
    Skewed,
    Narrow,
    Descending,
    LateWide,
}

const CASES: [Shape; 8] = [
    Shape::Dense,
    Shape::Unique,
    Shape::Clustered,
    Shape::Shuffled,
    Shape::Skewed,
    Shape::Narrow,
    Shape::Descending,
    Shape::LateWide,
];

#[derive(Clone, Copy, Debug)]
enum Arm {
    Full,
    Hash,
    Adaptive,
    Simd,
}
const ARMS: [Arm; 3] = [Arm::Full, Arm::Hash, Arm::Adaptive];
const SIMD_ARMS: [Arm; 3] = [Arm::Full, Arm::Adaptive, Arm::Simd];
const SIZES: [usize; 2] = [1024, BATCH];

fn key(shape: Shape, row: usize) -> i64 {
    let i = i64::try_from(row).unwrap();
    match shape {
        Shape::Dense => i % 32,
        Shape::Clustered | Shape::Shuffled => i / 12,
        Shape::Skewed if row % 10 < 9 => i % 8,
        Shape::Unique | Shape::Skewed => i,
        // Held-out shapes include signed endpoints and a misleading prefix.
        Shape::Narrow => i64::MIN + i % 23,
        Shape::Descending => {
            // Repeat runs of 5, 13 and 19, including runs across batches.
            let run = match row % 37 {
                0..=4 => 0,
                5..=17 => 1,
                _ => 2,
            };
            i64::MAX - (3 * (i / 37) + run)
        }
        Shape::LateWide if row % BATCH < 256 => i % 4,
        Shape::LateWide if row.is_multiple_of(2) => i64::MIN + i,
        Shape::LateWide => i64::MAX - i,
    }
}

fn input(shape: Shape, batch_count: usize) -> (Vec<RecordBatch>, Vec<i64>) {
    let mut order = (0..batch_count * BATCH).collect::<Vec<_>>();
    if !matches!(
        shape,
        Shape::Clustered | Shape::Descending | Shape::LateWide
    ) {
        // Fixed permutation. The clustered and shuffled cases differ only in order.
        let mut state = 17_u64;
        for i in (1..order.len()).rev() {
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
            let k = key(shape, row);
            let v = if k % 4 == 0 {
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

fn evaluate(batches: &[RecordBatch], arm: Arm) -> (Vec<i64>, usize, usize) {
    let budget = ReadBudget::for_test(CREDIT);
    let cancel = ReadCancellation::default();
    let mut pairs = Vec::new();
    let mut changed = 0;
    for batch in batches {
        let keys = batch.column(0).as_primitive::<Int64Type>();
        let values = batch.column(1).as_primitive::<Int64Type>();
        let selection = match arm {
            Arm::Full => None,
            Arm::Hash => reduce(batch, 0, 1, None, &budget, &cancel).unwrap(),
            Arm::Adaptive => adaptive::reduce(batch, 0, 1, None, &budget, &cancel).unwrap(),
            Arm::Simd => adaptive::reduce_simd(batch, 0, 1, None, &budget, &cancel).unwrap(),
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
fn check_comparison_inputs_without_timing() {
    for shape in CASES {
        let (batches, answer) = input(shape, 1);
        for arm in ARMS {
            let (members, submitted, changed) = evaluate(&batches, arm);
            assert_eq!(members, answer, "{shape:?} {arm:?}");
            assert_eq!(changed, usize::from(submitted < BATCH));
        }
    }
}

#[test]
#[ignore = "manual Arrow timing, requires a reservation under RULES section 10.2"]
fn compare_membership() {
    for (case, shape) in CASES.into_iter().enumerate() {
        let (batches, answer) = input(shape, BATCHES);
        for arm in ARMS {
            assert_eq!(evaluate(&batches, arm).0, answer);
        }
        measure(
            &format!("MEMBERSHIP {shape:?}"),
            &batches,
            &answer,
            case,
            ARMS,
            None,
        );
    }
}

fn measure(
    label: &str,
    batches: &[RecordBatch],
    answer: &[i64],
    case: usize,
    order: [Arm; 3],
    reduced_counts: Option<(usize, usize)>,
) {
    for round in 0..order.len() {
        // Each arm runs first, second and third once per case.
        let mut arms = order;
        arms.rotate_left((case + round) % order.len());
        for arm in arms {
            let start = Instant::now();
            let (members, submitted, changed) = evaluate(batches, arm);
            let ns = start.elapsed().as_nanos();
            assert_eq!(members, answer);
            if matches!(arm, Arm::Full) {
                assert_eq!((submitted, changed), (ROWS, 0));
            } else if let Some(expected) = reduced_counts {
                assert_eq!((submitted, changed), expected);
            }
            println!(
                "{label} {round} {arm:?} {ROWS} {submitted} {changed} {} {ns}",
                members.len()
            );
        }
    }
}

// Preserve the original permutation, row sequence and batch-local outliers.
// Only Arrow slice boundaries differ. Build all views outside the clock.
fn split_batches(source: &[RecordBatch], size: usize) -> Vec<RecordBatch> {
    assert!(BATCH.is_multiple_of(size));
    source
        .iter()
        .flat_map(|batch| (0..BATCH).step_by(size).map(move |i| batch.slice(i, size)))
        .collect()
}

// One evaluation per arm. Both reducers must submit identical counts to
// the caller as well as agree with the independent membership oracle.
fn check_simd(batches: &[RecordBatch], answer: &[i64], rows: usize) -> (usize, usize) {
    let counts = SIMD_ARMS.map(|arm| {
        let (members, submitted, changed) = evaluate(batches, arm);
        assert_eq!(members, answer, "{arm:?}");
        assert!(submitted <= rows && changed <= batches.len());
        assert_eq!(changed > 0, submitted < rows);
        (submitted, changed)
    });
    let [full, adaptive, simd] = counts;
    assert_eq!(full, (rows, 0));
    assert_eq!(simd, adaptive);
    adaptive
}

#[test]
fn check_simd_inputs_without_timing() {
    for shape in CASES {
        let (source, answer) = input(shape, 1);
        for size in SIZES {
            let batches = split_batches(&source, size);
            assert_eq!(batches.len(), BATCH / size);
            check_simd(&batches, &answer, BATCH);
        }
    }
}

#[test]
#[ignore = "manual Arrow timing, requires a reservation under RULES section 10.2"]
fn compare_simd() {
    println!("LEVEL {:?}", fearless_simd::Level::new());
    for (case, shape) in CASES.into_iter().enumerate() {
        let (source, answer) = input(shape, BATCHES);
        for (index, size) in SIZES.into_iter().enumerate() {
            let batches = split_batches(&source, size);
            assert_eq!(batches.len(), ROWS / size);
            let counts = check_simd(&batches, &answer, ROWS);
            measure(
                &format!("SIMD {shape:?} {size}"),
                &batches,
                &answer,
                case * SIZES.len() + index,
                SIMD_ARMS,
                Some(counts),
            );
        }
    }
}
