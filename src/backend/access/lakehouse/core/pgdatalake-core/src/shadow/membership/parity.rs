//! Offline contract shared with the PostgreSQL grouped membership fixture.
use super::reduce;
use crate::memory::read::ReadBudget;
use crate::storage::ReadCancellation;
use arrow::array::{ArrayRef, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Row = (i32, Option<i32>, Option<i64>);

#[derive(Deserialize)]
struct Vector {
    columns: [String; 3],
    batches: Vec<Vec<Row>>,
    qualifying_keys: Vec<i32>,
    outer_ids: Vec<i32>,
}

#[test]
fn postgres_membership_vector_preserves_outer_rows() {
    let input: Vector = serde_json::from_str(include_str!(
        "../../../tests/fixtures/membership-batches.json"
    ))
    .unwrap();
    let budget = ReadBudget::for_test(8192);
    let mut groups = BTreeMap::<i32, BTreeSet<i64>>::new();
    for rows in &input.batches {
        let keys = Int32Array::from_iter(rows.iter().map(|r| r.1));
        let values = Int64Array::from_iter(rows.iter().map(|r| r.2));
        let batch = RecordBatch::try_from_iter([
            (&input.columns[1], Arc::new(keys) as ArrayRef),
            (&input.columns[2], Arc::new(values) as ArrayRef),
        ])
        .unwrap();
        let reduced = reduce(&batch, 0, 1, None, &budget, &ReadCancellation::default())
            .unwrap()
            .expect("each batch contains a null or duplicate");
        for &i in reduced.indices() {
            let (_, Some(k), Some(v)) = rows[i as usize] else {
                panic!("null witness");
            };
            groups.entry(k).or_default().insert(v);
        }
    }
    groups.retain(|_, v| v.len() > 1);
    assert_eq!(
        groups.keys().copied().collect::<Vec<_>>(),
        input.qualifying_keys
    );
    // The outer input includes duplicates and rows with a null discriminator.
    let ids: Vec<_> = input
        .batches
        .iter()
        .flatten()
        .filter(|r| r.1.is_some_and(|k| groups.contains_key(&k)))
        .map(|r| r.0)
        .collect();
    assert_eq!(ids, input.outer_ids);
}
