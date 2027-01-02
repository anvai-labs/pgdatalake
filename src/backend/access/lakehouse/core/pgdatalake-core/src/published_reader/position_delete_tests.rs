//! Position deletes of a planned read, as a host without PostgreSQL gets
//! them: a table on local storage, its files read through the batch stream.
use super::{ReadCancellation, ReadPreferences, VisibleBatchStream};
use crate::catalog::digest::{hex_digest, sha256};
use crate::manifest::encode::{build_manifest_bytes_entries, build_manifest_list_bytes};
use crate::manifest::{
    DataContent, DataFile, ManifestEntry, ManifestEntryStatus, ManifestListEntry,
};
use crate::read_binding::BoundReadObservation;
use crate::read_root::ScopedReadRoot;
use arrow::array::{ArrayRef, AsArray, BinaryArray, Int64Array, StringArray};
use arrow::datatypes::{Field, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const ROOT: &str = "file:///warehouse/events";
const PIN: i64 = 5;
const ROWS: i64 = 3000;

/// The sequence of each data file. File `n` holds `n * ROWS` and the
/// `ROWS - 1` numbers after it.
const DATA: [i64; 3] = [1, 1, 3];

/// A delete file: its sequence, and the data file and position of each row.
type Deletes = (i64, Vec<(i64, i64)>);

fn parquet(columns: Vec<(&str, i32, ArrayRef)>) -> Vec<u8> {
    let fields: Vec<_> = (columns.iter())
        .map(|(name, id, array)| {
            Field::new(*name, array.data_type().clone(), false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                id.to_string(),
            )]))
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays = columns.into_iter().map(|(_, _, array)| array).collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn count(n: usize) -> i64 {
    i64::try_from(n).unwrap()
}

fn entry(content: DataContent, name: &str, sequence: i64, rows: i64, size: i64) -> ManifestEntry {
    ManifestEntry {
        status: ManifestEntryStatus::Added,
        snapshot_id: PIN,
        sequence_number: Some(sequence),
        file_sequence_number: Some(sequence),
        data_file: DataFile {
            content,
            file_path: format!("{ROOT}/{name}"),
            file_format: "PARQUET".into(),
            partition: None,
            record_count: rows,
            file_size_in_bytes: size,
            column_sizes: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
            nan_value_counts: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

/// A stream over the three data files with these delete files, or the error
/// of the plan.
fn open(deletes: &[Deletes]) -> Result<(tempfile::TempDir, VisibleBatchStream), String> {
    open_with(deletes, |paths| Arc::new(StringArray::from(paths)))
}

/// As [`open`], with the paths of the delete files stored by `store`.
fn open_with(
    deletes: &[Deletes],
    store: impl Fn(Vec<String>) -> ArrayRef,
) -> Result<(tempfile::TempDir, VisibleBatchStream), String> {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        std::fs::write(dir.path().join(name), bytes).unwrap();
        count(bytes.len())
    };
    let data = (0..).zip(DATA).map(|(n, sequence)| {
        let rows = Int64Array::from_iter_values(n * ROWS..(n + 1) * ROWS);
        let name = format!("{n}.parquet");
        let size = write(&name, &parquet(vec![("row", 1, Arc::new(rows))]));
        entry(DataContent::Data, &name, sequence, ROWS, size)
    });
    let data: Vec<_> = data.collect();
    let deletes = deletes.iter().enumerate().map(|(n, (sequence, rows))| {
        let paths = rows
            .iter()
            .map(|(file, _)| format!("{ROOT}/{file}.parquet"));
        let positions = rows.iter().map(|&(_, position)| position);
        let bytes = parquet(vec![
            ("file_path", 2_147_483_546, store(paths.collect())),
            (
                "pos",
                2_147_483_545,
                Arc::new(Int64Array::from_iter_values(positions)),
            ),
        ]);
        let name = format!("deletes-{n}.parquet");
        let size = write(&name, &bytes);
        entry(
            DataContent::PositionDeletes,
            &name,
            *sequence,
            count(rows.len()),
            size,
        )
    });
    let deletes: Vec<_> = deletes.collect();
    let manifests =
        [(0, "data.avro", data), (1, "deletes.avro", deletes)].map(|(content, name, entries)| {
            ManifestListEntry {
                manifest_path: format!("{ROOT}/{name}"),
                manifest_length: write(name, &build_manifest_bytes_entries(&entries).unwrap()),
                partition_spec_id: 0,
                content: Some(content),
                added_snapshot_id: PIN,
                added_files_count: Some(count(entries.len())),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                added_rows_count: Some(entries.iter().map(|e| e.data_file.record_count).sum()),
                existing_rows_count: Some(0),
                deleted_rows_count: Some(0),
                sequence_number: Some(4),
                min_sequence_number: Some(1),
            }
        });
    write("list.avro", &build_manifest_list_bytes(&manifests).unwrap());
    let uuid = uuid::Uuid::from_u128(7);
    let fields = [json!({"id": 1, "name": "row", "required": true, "type": "long"})];
    let metadata = serde_json::to_vec(&json!({
        "format-version": 2, "table-uuid": uuid, "location": ROOT,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": fields}],
        "current-schema-id": 0, "current-snapshot-id": PIN,
        "snapshots": [{"snapshot-id": PIN, "schema-id": 0, "timestamp-ms": 1,
            "manifest-list": format!("{ROOT}/list.avro")}]
    }))
    .unwrap();
    write("metadata.json", &metadata);
    let handle = std::fs::File::open(dir.path()).unwrap();
    let token = ReadCancellation::default();
    let stream = BoundReadObservation::observe_local(
        ScopedReadRoot::local(ROOT.into(), handle).unwrap(),
        &format!("{ROOT}/metadata.json"),
        uuid,
        &hex_digest(sha256(&metadata)),
        &token,
    )
    .unwrap()
    .plan_for_host(PIN, &token)
    .map_err(|error| format!("{error:?}"))?
    .prepare_visible(
        (&[1], None),
        1,
        1 << 20,
        &token,
        ReadPreferences::default(),
        None,
    )
    .map_err(|error| format!("{error:?}"))?
    .open_all(token)
    .unwrap();
    Ok((dir, stream))
}

#[test]
fn a_host_gets_the_rows_that_no_position_delete_names() {
    // Sorted, in runs of 2,900 and 1,500 rows, longer than a batch.
    let mut sorted: Vec<_> = (50..2950).map(|position| (0, position)).collect();
    sorted.extend((0..ROWS).step_by(2).map(|position| (1, position)));
    // File 2 is newer than these deletes, and there is no file 9.
    let mut mixed: Vec<_> = (0..ROWS).step_by(3).map(|n| (2 - n % 2, n)).collect();
    mixed.extend([(9, 1), (0, 2999), (0, 0), (9, 5000), (0, 2999)]);
    let newer: Vec<_> = [(2, 2999), (2, 0), (2, 1024)].into();
    let files = [(2, sorted), (2, mixed), (4, newer)];
    let named: BTreeSet<_> = (files.iter())
        .flat_map(|(sequence, rows)| rows.iter().map(move |&(file, at)| (*sequence, file, at)))
        .filter(|&(sequence, file, _)| {
            let data = usize::try_from(file).ok().and_then(|file| DATA.get(file));
            data.is_some_and(|&data| data <= sequence)
        })
        .map(|(_, file, at)| file * ROWS + at)
        .collect();
    assert!(named.contains(&(2 * ROWS + 1024)) && !named.contains(&(2 * ROWS + 6)));

    let left: Vec<_> = (0..count(DATA.len()) * ROWS)
        .filter(|row| !named.contains(row))
        .collect();
    assert_eq!(rows(open(&files)), left);
    // Some writers do not mark the path as a string.
    assert_eq!(rows(open_with(&files, unmarked)), left);
}

fn rows(stream: Result<(tempfile::TempDir, VisibleBatchStream), String>) -> Vec<i64> {
    let (_dir, mut stream) = stream.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.record_batch();
        let column = batch.column(0).as_primitive::<Int64Type>();
        rows.extend_from_slice(column.values());
    }
    rows
}

/// Paths as byte arrays without the annotation of a string.
fn unmarked(paths: Vec<String>) -> ArrayRef {
    Arc::new(BinaryArray::from_iter_values(paths))
}

#[test]
fn a_host_gets_the_error_of_a_path_that_is_no_text() {
    let error = open_with(&[(2, vec![(0, 7), (0, 8)])], |_| {
        Arc::new(BinaryArray::from_iter_values([&b"a"[..], b"\xff"]))
    });
    let error = error.err().unwrap();
    assert!(
        error.contains("deletes-0.parquet: field") && error.contains("not valid UTF-8"),
        "{error}"
    );
}

#[test]
fn a_host_gets_the_error_of_a_delete_beyond_its_data_file() {
    let error = open(&[(2, vec![(0, 7), (1, ROWS)])]).err().unwrap();
    assert!(error.contains("exceeds the referenced data file row count"));
    // The same position in a file that the delete does not apply to.
    assert!(open(&[(2, vec![(0, 7), (2, ROWS)])]).is_ok());
}
