use super::rewrite::*;

#[test]
fn thresholds_are_inclusive_and_large_files_stay_put() {
    let options = Limits {
        min_files: 3,
        min_bytes: 60,
        max_file: 30,
    };
    assert!(options.select(30));
    assert!(!options.select(31));
    assert!(options.eligible(3, 60));
    assert!(!options.eligible(2, 60));
    assert!(!options.eligible(3, 59));
}

#[test]
fn replay_requires_the_exact_parent_and_operation() {
    assert!(matches_rewrite(
        Some(21),
        "replace",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(20),
        "replace",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(21),
        "append",
        Some("work"),
        21,
        "work"
    ));
    assert!(!matches_rewrite(
        Some(21),
        "replace",
        Some("other"),
        21,
        "work"
    ));
}

fn ordered(key: &serde_json::Value) -> crate::catalog::metadata::TableMetadata {
    let field = |id: i64, ty: &str| serde_json::json!({"id": id, "name": format!("c{id}"), "required": false, "type": ty});
    serde_json::from_value(serde_json::json!({
        "format-version": 2, "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
        "location": "s3://w/t", "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            field(1, "long"), field(2, "int"), field(3, "string")]}],
        "sort-orders": [{"order-id": 0, "fields": []}, {"order-id": 4, "fields": key}],
        "default-sort-order-id": 4
    }))
    .unwrap()
}

fn key(id: i64, transform: &str, direction: &str, nulls: &str) -> serde_json::Value {
    serde_json::json!({"source-id": id, "transform": transform, "direction": direction,
                       "null-order": nulls})
}

#[test]
fn the_default_order_is_taken_at_its_word() {
    let md = ordered(&serde_json::json!([
        key(2, "identity", "desc", "nulls-last"),
        key(1, "identity", "asc", "nulls-first"),
    ]));
    let order = sort_order(&md).unwrap();
    assert_eq!(order.id, 4);
    let fields = order
        .fields
        .iter()
        .map(|f| (f.field_id, f.descending, f.nulls_first))
        .collect::<Vec<_>>();
    assert_eq!(fields, [(2, true, false), (1, false, true)]);
}

#[test]
fn an_order_this_writer_cannot_follow_is_refused() {
    let asc = |id| key(id, "identity", "asc", "nulls-first");
    let refused = |md: &crate::catalog::metadata::TableMetadata| {
        let text = sort_order(md).unwrap_err().to_string();
        assert!(text.contains("unsupported sort order: "), "{text}");
    };
    for keys in [
        serde_json::json!([key(1, "bucket[16]", "asc", "nulls-first")]),
        serde_json::json!([asc(3)]),
        serde_json::json!([asc(9)]),
        serde_json::json!([asc(1), asc(1)]),
        serde_json::json!([key(1, "identity", "up", "nulls-first")]),
        serde_json::json!([key(1, "identity", "asc", "nulls")]),
        serde_json::json!([{"source-ids": [1, 2], "transform": "identity"}]),
    ] {
        refused(&ordered(&keys));
    }
    let good = ordered(&serde_json::json!([asc(1)]));
    let mut unset = good.clone();
    unset.default_sort_order_id = None;
    refused(&unset);
    let mut twice = good.clone();
    twice.sort_orders.push(twice.sort_orders[0].clone());
    refused(&twice);
    let mut missing = good;
    missing.default_sort_order_id = Some(5);
    refused(&missing);
}
