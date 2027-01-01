use super::tests::{evolution_io, write_evolution_file};
use super::{
    Absence, CellValue, EqDeleteMatch, FilePredicates, FileRead, IcebergFields, IcebergType,
    ParquetRows, RowDeletes, SchemaColumn, ScopedFieldMode, ScopedFields,
};
use arrow::array::{AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Eight tuples share one indexed layout. Row 1 differs only on the
/// private dropped key, row 3 on rank. Only row 2 matches every key.
fn eight_tuples_of_one_layout() -> RowDeletes {
    use CellValue::{Int64, Null, Str};
    let mut deletes = RowDeletes::default();
    for id in [8, 1, 7, 2, 6, 3, 5, 4] {
        let dropped = if id == 1 { Int64(0) } else { Null };
        let rank = if id == 3 { Int64(8) } else { Int64(9) };
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["id".into(), "dropped".into(), "rank".into(), "label".into()],
            values: vec![Int64(id), dropped, rank, Str("été".into())],
            sequence_number: 0,
        });
    }
    deletes
}

#[test]
fn more_absent_names_than_roots_preserve_projection_and_deletes() {
    use CellValue::{Int64, Str};
    let dir = tempfile::tempdir().unwrap();
    write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
    let io = evolution_io(dir.path());
    let fields = IcebergFields::from([
        ("id".into(), (1, IcebergType::Long)),
        ("val".into(), (2, IcebergType::String)),
        ("label".into(), (3, IcebergType::String)),
        ("rank".into(), (4, IcebergType::Long)),
        ("dropped".into(), (5, IcebergType::Long)),
    ]);
    let absent = BTreeSet::from([3, 4, 5]);
    let missing = |id, value| SchemaColumn {
        id,
        absent: Some(value),
    };
    let label = Absence::Default(DataType::Utf8, Str("été".into()));
    let rank = Absence::Default(DataType::Int64, Int64(9));
    let columns = BTreeMap::from([
        ("label".into(), missing(3, label)),
        ("rank".into(), missing(4, rank)),
        ("dropped".into(), missing(5, Absence::Null(DataType::Int64))),
    ]);

    let deletes = eight_tuples_of_one_layout();
    let open = |projection: &[&str]| {
        ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            projection,
            deletes.clone(),
            None,
            Some(ScopedFields {
                fields: &fields,
                mode: ScopedFieldMode::Evolved,
                absent: &absent,
            }),
            Some(&columns),
        )
        .unwrap()
    };

    // Even with zero output columns all three missing names are delete keys.
    let projected = Schema::new(vec![
        Field::new("label", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
        Field::new("rank", DataType::Int64, true),
        Field::new("label", DataType::Utf8, true),
    ]);
    for schema in [Arc::new(projected), Arc::new(Schema::empty())] {
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let private = |rows: &ParquetRows| {
            let schema = rows.null_schema.as_ref().unwrap();
            Arc::downgrade(&schema.fields()[schema.index_of("dropped").unwrap()])
        };
        let mut owned = open(&names);
        let owned_hidden = private(&owned);
        let augmented = Arc::downgrade(owned.null_schema.as_ref().unwrap());
        let batch = owned.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), names.len());
        let mut adapter = open(&names);
        let adapter_hidden = private(&adapter);
        let view = adapter.next_batch().unwrap().unwrap();
        assert_eq!(view.live_idx, [0, 2]);
        assert_eq!(view.cols.len(), names.len());
        if !names.is_empty() {
            for col in [0, 3] {
                assert_eq!(
                    batch.column(col).as_string::<i32>(),
                    &StringArray::from(vec!["été", "été"])
                );
                for row in [0, 2] {
                    assert_eq!(view.cols[col].spans()[row].len, "été".len() as u64);
                }
            }
            for (col, values) in [(1, [1, 3]), (2, [9, 9])] {
                assert_eq!(
                    batch.column(col).as_primitive::<Int64Type>(),
                    &Int64Array::from(values.to_vec())
                );
                assert_eq!([view.cols[col].i64s()[0], view.cols[col].i64s()[2]], values);
            }
        }
        assert!(owned.next_visible_batch(&schema).unwrap().is_none());
        drop(owned);
        assert!(augmented.upgrade().is_none());
        assert!(owned_hidden.upgrade().is_none());
        assert!(Arc::ptr_eq(&batch.schema(), &schema));
        assert!(adapter.next_batch().unwrap().is_none());
        drop(adapter);
        assert!(adapter_hidden.upgrade().is_none());
    }

    #[cfg(feature = "host-integration")]
    check_projected_fields(open(&["label", "label"]));
}

#[cfg(feature = "host-integration")]
fn check_projected_fields(mut rows: ParquetRows) {
    use crate::retained_batch::{retain_indexed, RetainedBatchError};

    let schema = rows.null_schema.as_ref().unwrap();
    let augmented = Arc::downgrade(schema);
    let output = Arc::downgrade(&schema.fields()[schema.index_of("label").unwrap()]);
    let private = Arc::downgrade(&schema.fields()[schema.index_of("dropped").unwrap()]);
    let parts = rows.next_batch_parts(|_| Ok(())).unwrap().unwrap();
    assert_eq!(parts.live_idx, [0, 2]);
    let projected = Arc::downgrade(&parts.data.schema());
    drop(parts.cols);
    drop(rows);
    assert!(augmented.upgrade().is_none());
    assert!(private.upgrade().is_none());

    // The helper detaches the arrays and keeps the projected schema.
    let grant = Arc::new(());
    let buffers = Arc::downgrade(&grant);
    let held = retain_indexed(parts.data, parts.live_idx, |_| {
        Ok::<_, RetainedBatchError>(grant)
    })
    .unwrap();
    assert!(Arc::ptr_eq(
        &projected.upgrade().unwrap(),
        &held.batch.schema()
    ));
    let field = held.batch.schema().fields()[0].clone();
    assert!(Arc::ptr_eq(&field, &held.batch.schema().fields()[1]));
    assert!(Arc::ptr_eq(&field, &output.upgrade().unwrap()));
    assert!(buffers.upgrade().is_some());
    drop(held);
    assert!(buffers.upgrade().is_none());
    assert!(projected.upgrade().is_none());
    assert_eq!(output.upgrade().unwrap().name(), "label");
    drop(field);
    assert!(output.upgrade().is_none());
}

/// A file that is ruled out names neither a projected column nor a delete key.
/// One field without an ID leaves the decision to its names.
#[test]
fn a_ruled_out_file_resolves_no_name() {
    let dir = tempfile::tempdir().unwrap();
    write_evolution_file(dir.path(), "all", Some([1, 2]), Some(("late", Some(3))));
    write_evolution_file(dir.path(), "partly", Some([1, 2]), Some(("late", None)));
    write_evolution_file(dir.path(), "none", None, None);
    let io = evolution_io(dir.path());
    let fields = IcebergFields::from([
        ("id".into(), (1, IcebergType::String)),
        ("gone".into(), (9, IcebergType::Long)),
    ]);
    let absent = BTreeSet::new();
    let stable = ScopedFields {
        fields: &fields,
        mode: ScopedFieldMode::StableFullSchema,
        absent: &absent,
    };
    let open = |key, projection: &[&str], binding, deletes| {
        let read = FileRead {
            projection,
            deletes,
            predicate: FilePredicates::default().with_ruled_out(Some(&[])),
            binding,
            columns: None,
            guarded: None,
            text: None,
        };
        ParquetRows::open_with_guarded_row_groups(&io, key, read)
    };
    for binding in [None, Some(stable)] {
        for projection in [&["gone", "id"][..], &[]] {
            let mut rows = open("all", projection, binding, eight_tuples_of_one_layout()).unwrap();
            assert_eq!(rows.row_groups_pruned, 1);
            assert!(rows.next_batch().unwrap().is_none());
            for key in ["partly", "none"] {
                let deletes = eight_tuples_of_one_layout();
                assert!(open(key, projection, binding, deletes).is_err(), "{key}");
            }
        }
    }
}

/// Deletes that cannot be applied matter only to a file that has rows left.
#[test]
fn a_ruled_out_file_needs_no_deletes() {
    let dir = tempfile::tempdir().unwrap();
    write_evolution_file(dir.path(), "all", Some([1, 2]), None);
    write_evolution_file(dir.path(), "none", None, None);
    let io = evolution_io(dir.path());
    let open = |key| {
        let read = FileRead {
            projection: &["id"],
            deletes: RowDeletes::refused("cannot apply".into()),
            predicate: FilePredicates::default().with_ruled_out(Some(&[])),
            binding: None,
            columns: None,
            guarded: None,
            text: None,
        };
        ParquetRows::open_with_guarded_row_groups(&io, key, read)
    };
    assert!(open("all").unwrap().next_batch().unwrap().is_none());
    let error = open("none").err().unwrap().to_string();
    assert!(error.contains("cannot apply"), "{error}");
}

/// Metrics share one ID space, so a file must show which column owns each.
#[test]
fn only_a_file_with_an_id_of_its_own_for_every_field_is_ruled_out() {
    let roots: Vec<crate::catalog::metadata::Field> = serde_json::from_value(serde_json::json!([
        {"id": 1, "name": "a", "required": false, "type": "long"},
        {"id": 9, "name": "late", "required": false, "type": "long"}
    ]))
    .unwrap();
    let ruled_out = |fields: &str| {
        let message = format!("message m {{ optional int64 a = 1; {fields} }}");
        let root = parquet::schema::parser::parse_message_type(&message).unwrap();
        let file = parquet::schema::types::SchemaDescriptor::new(Arc::new(root));
        FilePredicates::default()
            .with_ruled_out(Some(&roots))
            .rules_out(&file)
            .unwrap()
    };
    for fields in [
        "",
        "optional int64 b = 2; optional int64 c = 3;",
        "optional int64 late = 9;",
        "optional group g = 2 { optional int64 b = 3; }",
        "optional group l (LIST) = 2 { repeated group list { optional int64 element = 3; } }",
        "optional group m (MAP) = 2 { repeated group key_value { required int64 key = 3; optional int64 value = 4; } }",
    ] {
        assert!(ruled_out(fields), "{fields}");
    }
    for fields in [
        "optional int64 b = 2; optional int64 c = 1;",
        "optional int64 b;",
        "optional int64 b = 0;",
        "optional group g { optional int64 b = 3; }",
        "optional group g = 2 { optional int64 b; }",
        "optional group g = 2 { optional group h { optional int64 b = 3; } }",
        "repeated group g { optional int64 b = 3; }",
        "optional group g = 2 { optional int64 b = 1; }",
        "optional group g = 2 { optional int64 b = 2; }",
        "optional group g = 2 { optional int64 b = 9; }",
        "optional group l (LIST) = 2 { repeated group list { optional int64 element = 9; } }",
        "optional group l (LIST) = 2 { repeated int64 element; }",
    ] {
        assert!(!ruled_out(fields), "{fields}");
    }
}
