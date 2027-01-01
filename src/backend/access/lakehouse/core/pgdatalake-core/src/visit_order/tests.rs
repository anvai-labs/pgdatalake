use super::*;
use crate::catalog::metadata::IcebergType;
use crate::published_reader::KeyOrder;
use serde_json::json;

fn schema() -> Schema {
    serde_json::from_value(json!({"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "k", "required": false, "type": "long"},
        {"id": 2, "name": "d", "required": false, "type": "date"},
        {"id": 3, "name": "s", "required": false, "type": "string"},
    ]}))
    .unwrap()
}

/// A file of ten rows with these bounds and this count of NULLs in "k".
fn task(lower: Option<i64>, upper: Option<i64>, nulls: Option<i64>) -> ScanTask {
    let of = |value: Option<serde_json::Value>| match value {
        Some(value) => json!({"1": value}),
        None => json!({}),
    };
    let bound = |key: Option<i64>| of(key.map(|key| json!(key.to_le_bytes())));
    serde_json::from_value(json!({
        "entry": {"status": "Added", "snapshot_id": 1, "data_file": {
            "content": "Data", "file_path": "f", "file_format": "PARQUET",
            "record_count": 10, "file_size_in_bytes": 100, "column_sizes": {},
            "value_counts": of(Some(json!(10))),
            "null_value_counts": of(nulls.map(|n| json!(n))), "nan_value_counts": {},
            "lower_bounds": bound(lower), "upper_bounds": bound(upper),
        }},
        "sequence_number": 1, "partition_spec_id": 0, "partitioned": false,
    }))
    .unwrap()
}

fn visited(tasks: &[ScanTask], range: Range<usize>, order: (bool, bool)) -> Option<Vec<usize>> {
    let order = KeyOrder {
        descending: order.0,
        nulls_first: order.1,
    };
    let order = VisitOrder::by_key(tasks, range.clone(), &schema(), "k", order)?;
    for task in range.clone() {
        assert_eq!(order.task(order.position(task)), task);
        assert!(range.contains(&order.position(task)));
    }
    assert_eq!(order.task(range.end), range.end);
    assert_eq!(order.position(range.end), range.end);
    Some(range.map(|position| order.task(position)).collect())
}

#[test]
fn files_with_the_best_keys_come_first() {
    let files = [
        task(Some(50), Some(60), Some(0)),
        task(None, None, Some(0)),
        task(Some(10), Some(90), Some(3)),
        task(Some(10), Some(20), Some(0)),
        task(Some(70), Some(80), None),
        task(None, None, Some(10)),
    ];
    let all = |order| visited(&files, 0..6, order).unwrap();
    assert_eq!(all((false, false)), [3, 2, 0, 4, 1, 5]);
    assert_eq!(all((true, false)), [2, 4, 0, 3, 1, 5]);
    // A file with NULLs, or with an unknown number of them, holds the best rows.
    assert_eq!(all((false, true)), [2, 4, 5, 3, 0, 1]);
    assert_eq!(all((true, true)), [2, 4, 5, 0, 3, 1]);
    // A tile is ordered on its own.
    assert_eq!(visited(&files, 1..4, (false, false)).unwrap(), [3, 2, 1]);
}

#[test]
fn both_ends_of_the_keys_rank_and_equal_files_keep_their_places() {
    let files = [
        task(Some(i64::MAX), Some(i64::MAX), Some(0)),
        task(Some(i64::MIN), Some(i64::MAX), Some(0)),
        task(Some(i64::MIN), Some(i64::MIN), Some(0)),
        task(Some(i64::MIN), Some(i64::MIN), Some(0)),
    ];
    assert_eq!(visited(&files, 0..4, (false, false)).unwrap(), [2, 3, 1, 0]);
    assert!(visited(&files, 0..4, (true, false)).is_none());
}

#[test]
fn the_order_of_the_plan_needs_no_order() {
    let rising = [
        task(Some(1), Some(2), Some(0)),
        task(Some(3), Some(4), Some(0)),
    ];
    let order = |field: &str, descending| {
        let order = KeyOrder {
            descending,
            nulls_first: false,
        };
        VisitOrder::by_key(&rising, 0..2, &schema(), field, order)
    };
    assert!(order("k", false).is_none());
    assert!(order("s", true).is_none());
    assert!(order("missing", true).is_none());
    // No file says anything of this column.
    assert!(order("d", true).is_none());
    let falling = order("k", true).unwrap();
    assert_eq!(
        falling.fingerprint(),
        order("k", true).unwrap().fingerprint()
    );
    assert_eq!((task_at(Some(&falling), 0), task_at(None, 0)), (1, 0));
    // A type without a cutoff keeps the order of the plan, bounds or not.
    let mut moments = schema();
    moments.fields[0].r#type = IcebergType::Timestamp;
    let down = KeyOrder {
        descending: true,
        nulls_first: false,
    };
    assert!(VisitOrder::by_key(&rising, 0..2, &moments, "k", down).is_none());
    // Inverted bounds say nothing.
    let files = [
        task(Some(9), Some(1), Some(0)),
        task(Some(3), Some(4), Some(0)),
    ];
    assert_eq!(visited(&files, 0..2, (false, false)).unwrap(), [1, 0]);
}

#[test]
fn orders_that_differ_have_different_fingerprints() {
    let files: Vec<_> = (0..4)
        .map(|n| task(Some(n % 3), Some(9 - n), Some(n % 2)))
        .collect();
    let mut seen = Vec::new();
    for range in [0..4, 1..4] {
        for (descending, nulls_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let order = KeyOrder {
                descending,
                nulls_first,
            };
            let made = VisitOrder::by_key(&files, range.clone(), &schema(), "k", order);
            seen.extend(made.map(|order| (order.fingerprint(), order.first, order.tasks)));
        }
    }
    seen.sort();
    seen.dedup();
    assert!(seen.len() > 3, "{seen:?}");
    assert!(
        seen.windows(2).all(|pair| pair[0].0 != pair[1].0),
        "{seen:?}"
    );
}

#[cfg(feature = "host-integration")]
#[test]
fn a_tile_takes_the_sizes_of_the_files_it_visits() {
    use crate::read_tile::{tile_in_order, ReadTileLimits};
    let mut files = [
        task(Some(9), Some(9), Some(0)),
        task(Some(1), Some(1), Some(0)),
        task(Some(2), Some(2), Some(0)),
    ];
    files[0].entry.data_file.file_size_in_bytes = 900;
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    let order = VisitOrder::by_key(&files, 0..3, &schema(), "k", order);
    let limits = ReadTileLimits {
        target_file_bytes: 500,
        ..ReadTileLimits::default()
    };
    let tile = |order, start| tile_in_order(&files, order, start, limits).map(|tile| tile.tasks);
    // The large file is the plan's first, and the last one visited.
    assert_eq!(tile(None, 0), Some(0..1));
    assert_eq!(tile(order.as_ref(), 0), Some(0..2));
    assert_eq!(tile(order.as_ref(), 2), Some(2..3));
    assert_eq!(tile(order.as_ref(), 3), None);
}
