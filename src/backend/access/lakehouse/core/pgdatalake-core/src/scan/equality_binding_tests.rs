//! An equality delete names its columns by field ID, in every read. Another
//! engine may have changed the names of the table's columns since, or may
//! write a delete file with the names it knew before.

use super::*;
use crate::read_binding::{PreparedReadPlan, ReadTaskOptions};
use arrow::array::{ArrayRef, BinaryArray, Float64Array, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

/// A column of a file: its name, its field ID or none, and its values.
type Column = (&'static str, Option<i32>, ArrayRef);

fn longs<const N: usize>(values: [i64; N]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn write(path: &std::path::Path, columns: Vec<Column>) {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns
        .into_iter()
        .map(|(name, id, array)| {
            let id = id.map(|id| ("PARQUET:field_id".to_owned(), id.to_string()));
            let field = arrow::datatypes::Field::new(name, array.data_type().clone(), false);
            let id: std::collections::HashMap<_, _> = id.into_iter().collect();
            (field.with_metadata(id), array)
        })
        .unzip();
    let schema = Arc::new(arrow::datatypes::Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn task(
    path: &std::path::Path,
    content: DataContent,
    sequence: i64,
    keys: Option<Vec<i32>>,
) -> ScanTask {
    let data_file = crate::manifest::DataFile {
        content,
        file_path: format!("file://{}", path.display()),
        file_format: "PARQUET".into(),
        partition: None,
        record_count: 1,
        file_size_in_bytes: i64::try_from(path.metadata().unwrap().len()).unwrap(),
        column_sizes: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
        nan_value_counts: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        key_metadata: None,
        split_offsets: None,
        equality_ids: keys,
        sort_order_id: None,
        referenced_data_file: None,
        content_offset: None,
        content_size_in_bytes: None,
    };
    ScanTask {
        sequence_number: sequence,
        partition_spec_id: 0,
        partitioned: false,
        partition_bound: true,
        entry: crate::manifest::ManifestEntry {
            status: crate::manifest::ManifestEntryStatus::Added,
            snapshot_id: 42,
            sequence_number: Some(sequence),
            file_sequence_number: Some(sequence),
            data_file,
        },
    }
}

/// The `id` (field 1) of each row that an unscoped read returns, for a table
/// that has these other columns now, one data file and a newer delete file.
fn kept_by(
    columns: &[(i64, &str, &str)],
    data: Vec<Column>,
    deletes: Vec<Column>,
    keys: Option<Vec<i32>>,
) -> Result<Vec<i64>, String> {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let (rows, gone) = (dir.path().join("a.parquet"), dir.path().join("d.parquet"));
    let id = data[0].1.map(|_| 1);
    let ids = std::iter::once(("id", id, longs([1, 2, 3])));
    write(&rows, ids.chain(data).collect());
    write(&gone, deletes);
    let fields: Vec<_> = std::iter::once(&(1, "id", "long"))
        .chain(columns)
        .map(|(id, name, ty)| {
            serde_json::json!({"id": id, "name": name, "required": false, "type": ty})
        })
        .collect();
    let schema = serde_json::json!({"type": "struct", "schema-id": 0, "fields": fields});
    let plan = ScanPlan {
        table_uuid: uuid::Uuid::nil(),
        schema_id: 0,
        default_spec_id: 0,
        snapshot_id: 42,
        tasks: vec![task(&rows, DataContent::Data, 1, None)],
        delete_tasks: vec![task(&gone, DataContent::EqualityDeletes, 2, keys)],
        total_rows: 3,
        data_files: 1,
        files_before_pruning: 1,
        files_after_pruning: 1,
        relies_on_legacy_mask: false,
        field_conflicts: None,
        partition_specs: BTreeMap::new(),
        scoped_v3_data: None,
        pruned_position_targets: BTreeMap::new(),
    };
    let read = PreparedReadPlan::legacy_under(
        plan,
        serde_json::from_value(schema).unwrap(),
        S3Options::default(),
        None,
        crate::reuse::authority::ReadAuthority::PerOpen,
    )
    .map_err(|error| error.1)?;
    let mut rows = read
        .open_task(0, &["id"], ReadTaskOptions::default())
        .map_err(|error| error.to_string())?;
    let mut left = vec![];
    while rows.advance().map_err(|error| error.to_string())? {
        let crate::parquet::CellValue::Int64(id) = rows.value(0) else {
            panic!("an id is a whole number");
        };
        left.push(id);
    }
    Ok(left)
}

/// Each delete means row 1. By its names it would take row 2 or none.
#[test]
fn an_equality_delete_finds_its_columns_by_id() {
    // The names of the fields 2 and 3 were swapped.
    let swapped = |keys: &[i32]| {
        kept_by(
            &[(3, "a", "long"), (2, "b", "long")],
            vec![
                ("a", Some(3), longs([20, 10, 5])),
                ("b", Some(2), longs([10, 20, 5])),
            ],
            vec![("a", Some(2), longs([10])), ("b", Some(3), longs([20]))],
            Some(keys.to_vec()),
        )
    };
    let data = |name, id| vec![(name, id, longs([20, 10, 5]))];
    // Without field IDs in the delete file the name decides.
    let named = |id| {
        let deletes = vec![("a", None, longs([20])), ("b", None, longs([10]))];
        kept_by(&[(2, "a", "long")], data("a", id), deletes, Some(vec![2]))
    };
    let one = |deletes| {
        let data = data("b", Some(2));
        kept_by(&[(2, "b", "long")], data, deletes, Some(vec![2]))
    };
    let narrow: ArrayRef = Arc::new(Int32Array::from(vec![20]));
    let doubles = |values: Vec<f64>| -> ArrayRef { Arc::new(Float64Array::from(values)) };
    let mut wrong = vec![];
    for (what, got) in [
        ("swapped, one key", swapped(&[2])),
        ("swapped, the other key", swapped(&[3])),
        ("swapped, both keys", swapped(&[2, 3])),
        // Field 2 was dropped, and field 4 then got its name.
        (
            "a name used again",
            kept_by(
                &[(4, "a", "long")],
                data("a", Some(4)),
                vec![("a", Some(2), longs([10])), ("b", Some(4), longs([20]))],
                Some(vec![4]),
            ),
        ),
        ("renamed", one(vec![("a", Some(2), longs([20]))])),
        // Field 3 was dropped, and field 2 then got its name. The delete file
        // holds whole rows, as they were before.
        (
            "renamed to a dropped name",
            one(vec![
                ("id", Some(1), longs([1])),
                ("a", Some(2), longs([20])),
                ("b", Some(3), longs([10])),
            ]),
        ),
        (
            "the name is now on a field that the table lacks",
            one(vec![
                ("b", Some(9), longs([10])),
                ("z", Some(2), longs([20])),
            ]),
        ),
        ("a narrower key", one(vec![("b", Some(2), narrow)])),
        // Reads that are bound to field IDs refuse such a key.
        (
            "a floating-point key",
            kept_by(
                &[(2, "a", "double")],
                vec![("a", Some(2), doubles(vec![0.5, 1.5, 2.5]))],
                vec![("a", Some(2), doubles(vec![0.5]))],
                Some(vec![2]),
            ),
        ),
        ("no IDs in either file", named(None)),
        ("no IDs in the delete file", named(Some(2))),
    ] {
        if got != Ok(vec![2, 3]) {
            wrong.push((what, got));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// An unscoped read does not take a data file from before a rename. The delete
/// is no way around that.
#[test]
fn an_equality_delete_does_not_hide_a_data_file_of_old_names() {
    let old = |values: [i64; 3], other: [i64; 3]| {
        vec![("a", Some(2), longs(values)), ("b", Some(3), longs(other))]
    };
    let error = kept_by(
        &[(2, "b", "long")],
        old([20, 10, 5], [10, 20, 5]),
        vec![("a", Some(2), longs([20])), ("b", Some(3), longs([10]))],
        Some(vec![2]),
    );
    let error = error.unwrap_err();
    assert!(error.contains("is written as"), "{error}");
}

/// The values of a binary column are compared as bytes, and not as the text
/// that they print as.
#[test]
fn an_equality_delete_compares_binary_values() {
    let bytes = |values: &[&[u8]]| -> ArrayRef { Arc::new(BinaryArray::from(values.to_vec())) };
    let left = kept_by(
        &[(2, "a", "binary")],
        vec![("a", Some(2), bytes(&[b"b\xff", b"\\x62ff", b""]))],
        vec![("a", Some(2), bytes(&[b"b\xff"]))],
        Some(vec![2]),
    );
    assert_eq!(left, Ok(vec![2, 3]));
}

/// Each file may store the field in its own way. The value decides, on either
/// side, and also beside another key.
#[test]
fn an_equality_delete_finds_bytes_in_every_storage() {
    use arrow::array::{FixedSizeBinaryArray, StringArray};
    for (width, ty) in [
        (16_u8, "binary"),
        (5, "binary"),
        (16, "fixed[16]"),
        (5, "fixed[5]"),
        (16, "uuid"),
    ] {
        let value = |row: u8| -> Vec<u8> { (0..width).map(|at| 0xa0 + row * 16 + at).collect() };
        let stored = |way: usize, rows: &[u8]| -> ArrayRef {
            let values = rows.iter().map(|&row| value(row));
            let text = || {
                values
                    .clone()
                    .map(|value| crate::parquet::format_uuid16(&value))
            };
            match way {
                0 => Arc::new(FixedSizeBinaryArray::try_from_iter(values).unwrap()),
                1 => Arc::new(BinaryArray::from_iter_values(values)),
                2 => Arc::new(StringArray::from_iter_values(text())),
                _ => Arc::new(StringArray::from_iter_values(
                    text().map(|text| text.to_uppercase()),
                )),
            }
        };
        let ways = if ty == "uuid" { 4 } else { 2 };
        for (data, delete) in (0..ways).flat_map(|data| (0..ways).map(move |key| (data, key))) {
            let left = kept_by(
                &[(2, "a", ty)],
                vec![("a", Some(2), stored(data, &[0, 1, 2]))],
                vec![("a", Some(2), stored(delete, &[1]))],
                Some(vec![2]),
            );
            assert_eq!(left, Ok(vec![1, 3]), "{ty} {data} {delete}");
            let left = kept_by(
                &[(2, "a", ty), (3, "b", "long")],
                vec![
                    ("a", Some(2), stored(data, &[0, 1, 1])),
                    ("b", Some(3), longs([7, 7, 8])),
                ],
                vec![
                    ("b", Some(3), longs([8, 8])),
                    ("a", Some(2), stored(delete, &[0, 1])),
                ],
                Some(vec![2, 3]),
            );
            assert_eq!(left, Ok(vec![1, 2]), "{ty} {data} {delete}");
        }
    }
}

/// One uuid, in every way that a file may store it: as its 16 bytes, or as
/// text in any spelling, with the annotation of text or without.
#[test]
fn an_equality_delete_finds_a_uuid_in_every_storage() {
    use arrow::array::{FixedSizeBinaryArray, StringArray};
    let value = |row: u8| -> Vec<u8> { (0..16).map(|at| 0xa0 + row * 16 + at).collect() };
    let spell: [fn(String) -> String; 4] = [
        |text| text,
        |text| text.to_uppercase(),
        |text| text.replace('-', ""),
        |text| format!("{{{text}}}"),
    ];
    let mut ways: Vec<Vec<ArrayRef>> = Vec::new();
    for rows in [&[0, 1, 2][..], &[1]] {
        let values = || rows.iter().map(|&row| value(row));
        let mut stored: Vec<ArrayRef> = vec![
            Arc::new(FixedSizeBinaryArray::try_from_iter(values()).unwrap()),
            Arc::new(BinaryArray::from_iter_values(values())),
        ];
        for spell in spell {
            let text = || values().map(|value| spell(crate::parquet::format_uuid16(&value)));
            let fixed = text().map(String::into_bytes);
            stored.push(Arc::new(StringArray::from_iter_values(text())));
            stored.push(Arc::new(BinaryArray::from_iter_values(text())));
            stored.push(Arc::new(
                FixedSizeBinaryArray::try_from_iter(fixed).unwrap(),
            ));
        }
        ways.push(stored);
    }
    let mut wrong = Vec::new();
    for (at, data) in ways[0].iter().enumerate() {
        for (by, delete) in ways[1].iter().enumerate() {
            let left = kept_by(
                &[(2, "a", "uuid")],
                vec![("a", Some(2), Arc::clone(data))],
                vec![("a", Some(2), Arc::clone(delete))],
                Some(vec![2]),
            );
            if left != Ok(vec![1, 3]) {
                wrong.push((at, by, left));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// Text that is no uuid equals itself, and never a uuid, not even the one
/// that has the same bytes.
#[test]
fn an_equality_delete_keeps_text_that_is_no_uuid_apart() {
    use arrow::array::{FixedSizeBinaryArray, StringArray};
    const SHORT: &str = "ABCDEFGHIJKLMNOP";
    const LONG: &str = "a0a1a2a3-a4a5-a6a7-a8a9-aaabacadaeaX";
    let text = |values: &[&str]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
    let bytes = |values: &[&str]| -> ArrayRef {
        Arc::new(BinaryArray::from_iter_values(
            values.iter().map(|v| v.as_bytes()),
        ))
    };
    let fixed = |values: &[&str]| -> ArrayRef {
        let values = values.iter().map(|v| v.as_bytes());
        Arc::new(FixedSizeBinaryArray::try_from_iter(values).unwrap())
    };
    let left = |data: ArrayRef, delete: ArrayRef| {
        let (data, delete) = (vec![("a", Some(2), data)], vec![("a", Some(2), delete)]);
        kept_by(&[(2, "a", "uuid")], data, delete, Some(vec![2])).unwrap()
    };
    let (none, gone) = (vec![1, 2, 3], vec![1, 3]);
    // Of 16 characters: these bytes are a uuid, unless the file says text.
    let data = ["QRSTUVWXYZABCDEF", SHORT, "GHIJKLMNOPQRSTUV"];
    assert_eq!(left(fixed(&data), text(&[SHORT])), none);
    assert_eq!(left(bytes(&data), text(&[SHORT])), none);
    assert_eq!(left(text(&data), fixed(&[SHORT])), none);
    assert_eq!(left(text(&data), bytes(&[SHORT])), none);
    assert_eq!(left(text(&data), text(&[SHORT])), gone);
    assert_eq!(left(fixed(&data), bytes(&[SHORT])), gone);
    // Of 36, the same text with the annotation or without.
    let other = LONG.replace('X', "Y");
    let data = [other.as_str(), LONG, "a0a1a2a3-a4a5-a6a7-a8a9-aaabacadaeaf"];
    for data in [text(&data), bytes(&data), fixed(&data)] {
        for delete in [text(&[LONG]), bytes(&[LONG]), fixed(&[LONG])] {
            assert_eq!(left(Arc::clone(&data), delete), gone);
        }
        let uuid: Vec<u8> = (0xa0..0xb0).collect();
        let uuid = FixedSizeBinaryArray::try_from_iter([uuid].into_iter()).unwrap();
        assert_eq!(left(data, Arc::new(uuid)), vec![1, 2]);
    }
}

/// A delete file that does not say which columns it means fails the read.
#[test]
fn an_equality_delete_without_its_key_is_refused() {
    let read = |deletes, keys| {
        let data = vec![("a", Some(2), longs([20, 10, 5]))];
        kept_by(&[(2, "a", "long")], data, deletes, keys).unwrap_err()
    };
    for keys in [None, Some(vec![])] {
        let error = read(vec![("a", Some(2), longs([20]))], keys);
        assert!(error.contains("has no equality_ids"), "{error}");
    }
    for deletes in [
        vec![("a", Some(3), longs([20]))],
        vec![("a", None, longs([20])), ("b", Some(3), longs([10]))],
    ] {
        let error = read(deletes, Some(vec![2]));
        assert!(error.contains("projected column 2 (a) missing"), "{error}");
    }
}
