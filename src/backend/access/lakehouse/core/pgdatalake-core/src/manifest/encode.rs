//! Encode manifests and manifest lists as Iceberg v2 Avro.
//!
//! Write schemas are the spec-shaped manifest structures with explicit
//! `field-id` annotations (matching pyiceberg/Trino id assignments): other
//! engines' readers map manifest fields by field-id, so missing annotations
//! would hide our tables from them even though our reader parses by name
//! from the embedded schema. This is the inverse of [`super::parse_manifest`]
//! and knows no writer, storage or catalog.

use std::collections::BTreeMap;

use anvai_io_contracts::{metadata::Schema, StorageError};
use apache_avro::{Codec, Schema as AvroSchema, Writer};

use super::DataContent;

/// The manifest WRITE schema: same shape as the read-side reference
/// (manifest.rs) but with `field-id` annotations per the Iceberg spec /
/// pyiceberg id assignments. Field ORDER matters for avro and matches the
/// read-side constant.
pub const MANIFEST_ENTRY_WRITE_SCHEMA_V2: &str = r#"{
    "type": "record",
    "name": "manifest_entry",
    "fields": [
        {"name": "status", "type": "int", "field-id": 0},
        {"name": "snapshot_id", "type": "long", "field-id": 1},
        {"name": "sequence_number", "type": ["null", "long"], "field-id": 3},
        {"name": "file_sequence_number", "type": ["null", "long"], "field-id": 4},
        {"name": "data_file", "field-id": 2, "type": {
            "type": "record", "name": "data_file",
            "fields": [
                {"name": "content", "type": "int", "field-id": 134},
                {"name": "file_path", "type": "string", "field-id": 100},
                {"name": "file_format", "type": "string", "field-id": 101},
                {"name": "partition", "type": ["null", {"type": "record", "name": "r102", "fields": []}], "field-id": 102},
                {"name": "record_count", "type": "long", "field-id": 103},
                {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                {"name": "column_sizes", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_long", "fields": [{"name": "key", "type": "int", "field-id": 117}, {"name": "value", "type": "long", "field-id": 118}]}}], "field-id": 108},
                {"name": "value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_long_v2", "fields": [{"name": "key", "type": "int", "field-id": 119}, {"name": "value", "type": "long", "field-id": 120}]}}], "field-id": 109},
                {"name": "null_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_long_v3", "fields": [{"name": "key", "type": "int", "field-id": 121}, {"name": "value", "type": "long", "field-id": 122}]}}], "field-id": 110},
                {"name": "nan_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_long_v4", "fields": [{"name": "key", "type": "int", "field-id": 138}, {"name": "value", "type": "long", "field-id": 139}]}}], "field-id": 137},
                {"name": "lower_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_bytes_v1", "fields": [{"name": "key", "type": "int", "field-id": 126}, {"name": "value", "type": "bytes", "field-id": 127}]}}], "field-id": 125},
                {"name": "upper_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "kv_bytes_v2", "fields": [{"name": "key", "type": "int", "field-id": 129}, {"name": "value", "type": "bytes", "field-id": 130}]}}], "field-id": 128},
                {"name": "key_metadata", "type": ["null", "bytes"], "field-id": 131},
                {"name": "split_offsets", "type": ["null", {"type": "array", "element-id": 133, "items": "long"}], "field-id": 132},
                {"name": "equality_ids", "type": ["null", {"type": "array", "element-id": 136, "items": "int"}], "field-id": 135},
                {"name": "sort_order_id", "type": ["null", "int"], "field-id": 140}
            ]
        }}
    ]
}"#;

/// The manifest-list WRITE schema (v2: adds content/sequence fields over
/// v1). Field-ids per pyiceberg's `MANIFEST_LIST_FILE_SCHEMAS`[2].
pub const MANIFEST_LIST_WRITE_SCHEMA_V2: &str = r#"{
    "type": "record",
    "name": "manifest_file",
    "fields": [
        {"name": "manifest_path", "type": "string", "field-id": 500},
        {"name": "manifest_length", "type": "long", "field-id": 501},
        {"name": "partition_spec_id", "type": "int", "field-id": 502},
        {"name": "content", "type": "int", "field-id": 517},
        {"name": "sequence_number", "type": "long", "field-id": 515},
        {"name": "min_sequence_number", "type": "long", "field-id": 516},
        {"name": "added_snapshot_id", "type": "long", "field-id": 503},
        {"name": "added_files_count", "type": "int", "field-id": 504},
        {"name": "existing_files_count", "type": "int", "field-id": 505},
        {"name": "deleted_files_count", "type": "int", "field-id": 506},
        {"name": "added_rows_count", "type": "long", "field-id": 512},
        {"name": "existing_rows_count", "type": "long", "field-id": 513},
        {"name": "deleted_rows_count", "type": "long", "field-id": 514},
        {"name": "partitions", "type": ["null", {"type": "array", "element-id": 508, "items": {"type": "record", "name": "r508", "fields": [
            {"name": "contains_null", "type": "boolean", "field-id": 509},
            {"name": "contains_nan", "type": ["null", "boolean"], "field-id": 518},
            {"name": "lower_bound", "type": ["null", "bytes"], "field-id": 510},
            {"name": "upper_bound", "type": ["null", "bytes"], "field-id": 511}
        ]}}], "field-id": 507},
        {"name": "key_metadata", "type": ["null", "bytes"], "field-id": 519}
    ]
}"#;

/// One new data file to include in the snapshot (metrics computed at
/// flush time by the write path). Metric maps may be empty — spec-legal,
/// just no pruning/statistics from them yet.
#[derive(Debug, Clone, Default)]
pub struct NewDataFile {
    /// Full URI used in manifests (what reads resolve via `open_for`).
    pub file_path: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: BTreeMap<i64, i64>,
    pub value_counts: BTreeMap<i64, i64>,
    pub null_value_counts: BTreeMap<i64, i64>,
    pub lower_bounds: BTreeMap<i64, Vec<u8>>,
    pub upper_bounds: BTreeMap<i64, Vec<u8>>,
    /// The sort order of the table that every row of the file was seen to
    /// follow. A claim nobody checked is left out.
    pub sort_order_id: Option<i32>,
}

use apache_avro::types::Value as V;

/// One existing data file the new snapshot REMOVES (COW overwrite, M2
/// slice 28). Emitted as a DELETED manifest entry in the new snapshot's
/// manifest — the file's bytes are never touched (time travel and
/// concurrent readers of older snapshots stay valid; expiry is a later
/// slice's job).
#[derive(Debug, Clone)]
pub struct DeletedDataFile {
    pub file_path: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
}

fn avro_long_map(schema: &AvroSchema, map: &BTreeMap<i64, i64>) -> V {
    // items record schema: {"key": int, "value": long}
    let items = match schema {
        AvroSchema::Array(a) => (*a.items).clone(),
        other => other.clone(),
    };
    V::Array(
        map.iter()
            .map(|(k, v)| {
                V::Record(vec![
                    ("key".into(), V::Int(crate::num::low_32(*k))),
                    ("value".into(), V::Long(*v)),
                ])
                .resolve(&items)
                .unwrap_or_else(|_| {
                    V::Record(vec![
                        ("key".into(), V::Int(crate::num::low_32(*k))),
                        ("value".into(), V::Long(*v)),
                    ])
                })
            })
            .collect(),
    )
}

fn avro_bytes_map(schema: &AvroSchema, map: &BTreeMap<i64, Vec<u8>>) -> V {
    let items = match schema {
        AvroSchema::Array(a) => (*a.items).clone(),
        other => other.clone(),
    };
    V::Array(
        map.iter()
            .map(|(k, v)| {
                V::Record(vec![
                    ("key".into(), V::Int(crate::num::low_32(*k))),
                    ("value".into(), V::Bytes(v.clone())),
                ])
                .resolve(&items)
                .unwrap_or_else(|_| {
                    V::Record(vec![
                        ("key".into(), V::Int(crate::num::low_32(*k))),
                        ("value".into(), V::Bytes(v.clone())),
                    ])
                })
            })
            .collect(),
    )
}

/// Field schema of `name` inside the `data_file` record, unwrapping unions.
fn field_schema(schema: &AvroSchema, name: &str) -> Option<AvroSchema> {
    let AvroSchema::Record(r) = schema else {
        return None;
    };
    let df = r.fields.iter().find(|f| f.name == "data_file")?;
    let AvroSchema::Record(df_rec) = &df.schema else {
        return None;
    };
    df_rec
        .fields
        .iter()
        .find(|f| f.name == name)
        .map(|f| match &f.schema {
            AvroSchema::Union(u) => u.variants()[1].clone(),
            other => other.clone(),
        })
}

/// All table writers currently admit only unpartitioned v2 data.
/// Standalone fixture encoders have no table definition to advertise.
#[derive(Clone, Copy)]
pub(crate) struct ManifestHeader<'a> {
    pub(crate) schema: &'a Schema,
    pub(crate) spec_id: i32,
}

fn manifest_writer<'a>(
    avro: &'a AvroSchema,
    header: Option<ManifestHeader<'_>>,
    codec: Codec,
) -> Result<Writer<'a, Vec<u8>>, StorageError> {
    let mut writer = Writer::with_codec(avro, Vec::new(), codec);
    if let Some(header) = header {
        let schema = serde_json::to_string(header.schema)
            .map_err(|e| StorageError::Config(e.to_string()))?;
        for (key, value) in [
            ("schema", schema),
            ("schema-id", header.schema.schema_id.to_string()),
            ("partition-spec", "[]".into()),
            ("partition-spec-id", header.spec_id.to_string()),
            ("format-version", "2".into()),
            ("content", "data".into()),
        ] {
            writer
                .add_user_metadata(key.into(), value)
                .map_err(|e| StorageError::Config(e.to_string()))?;
        }
    }
    Ok(writer)
}

/// Serialize one manifest: ADDED entries for `files` plus DELETED entries
/// for `deleted` (v2 shape, unpartitioned).
///
/// # Errors
///
/// Returns `StorageError::Config` when the write schema does not parse or the
/// Avro writer refuses a record or the header; none of these depends on the
/// storage.
pub fn build_manifest_bytes(
    files: &[NewDataFile],
    deleted: &[DeletedDataFile],
    snapshot_id: i64,
    sequence: i64,
) -> Result<Vec<u8>, StorageError> {
    build_manifest_bytes_with_header(files, deleted, snapshot_id, sequence, None)
}

/// The `data_file` record of a file this commit adds.
fn added_data_file(f: &NewDataFile, col_sizes: &AvroSchema, lower: &AvroSchema) -> V {
    V::Record(vec![
        ("content".into(), V::Int(DataContent::Data as i32)),
        ("file_path".into(), V::String(f.file_path.clone())),
        ("file_format".into(), V::String("parquet".into())),
        // unpartitioned (skeleton 27a); per-table partition structs
        // arrive with partitioned managed tables
        ("partition".into(), V::Union(1, Box::new(V::Record(vec![])))),
        ("record_count".into(), V::Long(f.record_count)),
        ("file_size_in_bytes".into(), V::Long(f.file_size_in_bytes)),
        (
            "column_sizes".into(),
            V::Union(1, Box::new(avro_long_map(col_sizes, &f.column_sizes))),
        ),
        (
            "value_counts".into(),
            V::Union(1, Box::new(avro_long_map(col_sizes, &f.value_counts))),
        ),
        (
            "null_value_counts".into(),
            V::Union(1, Box::new(avro_long_map(col_sizes, &f.null_value_counts))),
        ),
        (
            "nan_value_counts".into(),
            V::Union(1, Box::new(avro_long_map(col_sizes, &BTreeMap::new()))),
        ),
        (
            "lower_bounds".into(),
            V::Union(1, Box::new(avro_bytes_map(lower, &f.lower_bounds))),
        ),
        (
            "upper_bounds".into(),
            V::Union(1, Box::new(avro_bytes_map(lower, &f.upper_bounds))),
        ),
        ("key_metadata".into(), V::Union(0, Box::new(V::Null))),
        ("split_offsets".into(), V::Union(0, Box::new(V::Null))),
        ("equality_ids".into(), V::Union(0, Box::new(V::Null))),
        (
            "sort_order_id".into(),
            f.sort_order_id.map_or_else(
                || V::Union(0, Box::new(V::Null)),
                |id| V::Union(1, Box::new(V::Int(id))),
            ),
        ),
    ])
}

/// The `data_file` record of a file this commit removes: its identity only.
fn deleted_data_file(f: &DeletedDataFile) -> V {
    V::Record(vec![
        ("content".into(), V::Int(DataContent::Data as i32)),
        ("file_path".into(), V::String(f.file_path.clone())),
        ("file_format".into(), V::String("parquet".into())),
        ("partition".into(), V::Union(1, Box::new(V::Record(vec![])))),
        ("record_count".into(), V::Long(f.record_count)),
        ("file_size_in_bytes".into(), V::Long(f.file_size_in_bytes)),
        ("column_sizes".into(), V::Union(0, Box::new(V::Null))),
        ("value_counts".into(), V::Union(0, Box::new(V::Null))),
        ("null_value_counts".into(), V::Union(0, Box::new(V::Null))),
        ("nan_value_counts".into(), V::Union(0, Box::new(V::Null))),
        ("lower_bounds".into(), V::Union(0, Box::new(V::Null))),
        ("upper_bounds".into(), V::Union(0, Box::new(V::Null))),
        ("key_metadata".into(), V::Union(0, Box::new(V::Null))),
        ("split_offsets".into(), V::Union(0, Box::new(V::Null))),
        ("equality_ids".into(), V::Union(0, Box::new(V::Null))),
        ("sort_order_id".into(), V::Union(0, Box::new(V::Null))),
    ])
}

pub(crate) fn build_manifest_bytes_with_header(
    files: &[NewDataFile],
    deleted: &[DeletedDataFile],
    snapshot_id: i64,
    sequence: i64,
    header: Option<ManifestHeader<'_>>,
) -> Result<Vec<u8>, StorageError> {
    let schema = AvroSchema::parse_str(MANIFEST_ENTRY_WRITE_SCHEMA_V2)
        .map_err(|e| StorageError::Config(format!("manifest write schema: {e}")))?;
    let col_sizes = field_schema(&schema, "column_sizes")
        .ok_or_else(|| StorageError::Config("manifest write schema: no column_sizes".into()))?;
    let lower = field_schema(&schema, "lower_bounds")
        .ok_or_else(|| StorageError::Config("manifest write schema: no lower_bounds".into()))?;

    let mut writer = manifest_writer(&schema, header, Codec::Null)?;
    for f in files {
        let data_file = added_data_file(f, &col_sizes, &lower);
        let entry = V::Record(vec![
            (
                "status".into(),
                V::Int(crate::manifest::ManifestEntryStatus::Added as i32),
            ),
            ("snapshot_id".into(), V::Long(snapshot_id)),
            (
                "sequence_number".into(),
                V::Union(1, Box::new(V::Long(sequence))),
            ),
            (
                "file_sequence_number".into(),
                V::Union(1, Box::new(V::Long(sequence))),
            ),
            ("data_file".into(), data_file),
        ]);
        writer
            .append(entry)
            .map_err(|e| StorageError::Config(format!("manifest append: {e}")))?;
    }
    // DELETED entries (slice 28): the removed file's identity travels in
    // the data_file record so other engines' readers process the deletion;
    // our own reader excludes by path across all manifests.
    for f in deleted {
        let data_file = deleted_data_file(f);
        let entry = V::Record(vec![
            (
                "status".into(),
                V::Int(crate::manifest::ManifestEntryStatus::Deleted as i32),
            ),
            ("snapshot_id".into(), V::Long(snapshot_id)),
            (
                "sequence_number".into(),
                V::Union(1, Box::new(V::Long(sequence))),
            ),
            (
                "file_sequence_number".into(),
                V::Union(0, Box::new(V::Null)),
            ),
            ("data_file".into(), data_file),
        ]);
        writer
            .append(entry)
            .map_err(|e| StorageError::Config(format!("manifest append: {e}")))?;
    }
    writer
        .into_inner()
        .map_err(|e| StorageError::Config(format!("manifest close: {e}")))
}

/// Serialize fully-parsed manifest entries (status + per-entry identity +
/// full `data_file` record) — the manifest-REWRITE path of overwrite
/// commits. Unpartitioned only: a partitioned entry cannot be re-emitted
/// without the partition spec's field-id mapping, and the managed write
/// gate rejects partitioned tables.
///
/// # Errors
///
/// Returns `StorageError::Config` when the write schema does not parse or the
/// Avro writer refuses a record or the header.
pub fn build_manifest_bytes_entries(
    entries: &[crate::manifest::ManifestEntry],
) -> Result<Vec<u8>, StorageError> {
    build_manifest_bytes_entries_with_header(entries, None)
}

/// The `data_file` record of an entry carried into a rewritten manifest.
fn rewritten_data_file(
    df: &crate::manifest::DataFile,
    col_sizes: &AvroSchema,
    lower: &AvroSchema,
) -> V {
    let opt_long_map = |m: &BTreeMap<i64, i64>| {
        if m.is_empty() {
            V::Union(0, Box::new(V::Null))
        } else {
            V::Union(1, Box::new(avro_long_map(col_sizes, m)))
        }
    };
    let opt_bytes_map = |m: &BTreeMap<i64, Vec<u8>>| {
        if m.is_empty() {
            V::Union(0, Box::new(V::Null))
        } else {
            V::Union(1, Box::new(avro_bytes_map(lower, m)))
        }
    };
    V::Record(vec![
        ("content".into(), V::Int(df.content as i32)),
        ("file_path".into(), V::String(df.file_path.clone())),
        ("file_format".into(), V::String(df.file_format.clone())),
        ("partition".into(), V::Union(1, Box::new(V::Record(vec![])))),
        ("record_count".into(), V::Long(df.record_count)),
        ("file_size_in_bytes".into(), V::Long(df.file_size_in_bytes)),
        ("column_sizes".into(), opt_long_map(&df.column_sizes)),
        ("value_counts".into(), opt_long_map(&df.value_counts)),
        (
            "null_value_counts".into(),
            opt_long_map(&df.null_value_counts),
        ),
        (
            "nan_value_counts".into(),
            opt_long_map(&df.nan_value_counts),
        ),
        ("lower_bounds".into(), opt_bytes_map(&df.lower_bounds)),
        ("upper_bounds".into(), opt_bytes_map(&df.upper_bounds)),
        (
            "key_metadata".into(),
            match &df.key_metadata {
                Some(b) => V::Union(1, Box::new(V::Bytes(b.clone()))),
                None => V::Union(0, Box::new(V::Null)),
            },
        ),
        (
            "split_offsets".into(),
            match &df.split_offsets {
                Some(v) => V::Union(
                    1,
                    Box::new(V::Array(v.iter().map(|x| V::Long(i64::from(*x))).collect())),
                ),
                None => V::Union(0, Box::new(V::Null)),
            },
        ),
        (
            "equality_ids".into(),
            match &df.equality_ids {
                Some(v) => V::Union(
                    1,
                    Box::new(V::Array(v.iter().map(|x| V::Int(*x)).collect())),
                ),
                None => V::Union(0, Box::new(V::Null)),
            },
        ),
        (
            "sort_order_id".into(),
            match df.sort_order_id {
                Some(v) => V::Union(1, Box::new(V::Int(v))),
                None => V::Union(0, Box::new(V::Null)),
            },
        ),
    ])
}

/// Compressed, unlike the manifest of a commit's few new files: this one can
/// hold a table's many, and its size is measured against those of other
/// writers, which compress.
pub(crate) fn build_manifest_bytes_entries_with_header(
    entries: &[crate::manifest::ManifestEntry],
    header: Option<ManifestHeader<'_>>,
) -> Result<Vec<u8>, StorageError> {
    let schema = AvroSchema::parse_str(MANIFEST_ENTRY_WRITE_SCHEMA_V2)
        .map_err(|e| StorageError::Config(format!("manifest write schema: {e}")))?;
    let col_sizes = field_schema(&schema, "column_sizes")
        .ok_or_else(|| StorageError::Config("manifest write schema: no column_sizes".into()))?;
    let lower = field_schema(&schema, "lower_bounds")
        .ok_or_else(|| StorageError::Config("manifest write schema: no lower_bounds".into()))?;

    let mut writer = manifest_writer(&schema, header, Codec::Deflate)?;
    for e in entries {
        let df = &e.data_file;
        if df.partition.as_ref().is_some_and(|p| match p {
            serde_json::Value::Object(o) => !o.is_empty(),
            serde_json::Value::Null => false,
            _ => true,
        }) {
            return Err(StorageError::Config(format!(
                "manifest rewrite: partitioned entry {} cannot be re-emitted                  (managed writes cover unpartitioned tables)",
                df.file_path
            )));
        }
        let data_file = rewritten_data_file(df, &col_sizes, &lower);
        let entry = V::Record(vec![
            ("status".into(), V::Int(e.status as i32)),
            ("snapshot_id".into(), V::Long(e.snapshot_id)),
            (
                "sequence_number".into(),
                match e.sequence_number {
                    Some(v) => V::Union(1, Box::new(V::Long(v))),
                    None => V::Union(0, Box::new(V::Null)),
                },
            ),
            (
                "file_sequence_number".into(),
                match e.file_sequence_number {
                    Some(v) => V::Union(1, Box::new(V::Long(v))),
                    None => V::Union(0, Box::new(V::Null)),
                },
            ),
            ("data_file".into(), data_file),
        ]);
        writer
            .append(entry)
            .map_err(|e| StorageError::Config(format!("manifest append: {e}")))?;
    }
    writer
        .into_inner()
        .map_err(|e| StorageError::Config(format!("manifest close: {e}")))
}

/// Serialize a manifest-list (v2 shape). Content/count fields take the
/// ADDS of this snapshot (existing/deleted are 0; a compaction commit
/// builder will populate them for EXISTING entries in M4).
///
/// # Errors
///
/// Returns `StorageError::Config` when the write schema does not parse or the
/// Avro writer refuses a record or cannot close the container.
pub fn build_manifest_list_bytes(
    entries: &[crate::manifest::ManifestListEntry],
) -> Result<Vec<u8>, StorageError> {
    let schema = AvroSchema::parse_str(MANIFEST_LIST_WRITE_SCHEMA_V2)
        .map_err(|e| StorageError::Config(format!("manifest-list write schema: {e}")))?;
    let mut writer = Writer::new(&schema, Vec::new());
    for e in entries {
        let row = V::Record(vec![
            ("manifest_path".into(), V::String(e.manifest_path.clone())),
            ("manifest_length".into(), V::Long(e.manifest_length)),
            ("partition_spec_id".into(), V::Int(e.partition_spec_id)),
            // carry each manifest's own content (0 data / 1 pos-deletes /
            // 2 eq-deletes); new appends are DATA
            ("content".into(), V::Int(e.content.unwrap_or(0))),
            (
                "sequence_number".into(),
                V::Long(e.sequence_number.unwrap_or(0)),
            ),
            (
                "min_sequence_number".into(),
                V::Long(e.min_sequence_number.unwrap_or(0)),
            ),
            ("added_snapshot_id".into(), V::Long(e.added_snapshot_id)),
            (
                "added_files_count".into(),
                V::Int(crate::num::low_32(e.added_files_count.unwrap_or(0))),
            ),
            (
                "existing_files_count".into(),
                V::Int(crate::num::low_32(e.existing_files_count.unwrap_or(0))),
            ),
            (
                "deleted_files_count".into(),
                V::Int(crate::num::low_32(e.deleted_files_count.unwrap_or(0))),
            ),
            (
                "added_rows_count".into(),
                V::Long(e.added_rows_count.unwrap_or(0)),
            ),
            (
                "existing_rows_count".into(),
                V::Long(e.existing_rows_count.unwrap_or(0)),
            ),
            (
                "deleted_rows_count".into(),
                V::Long(e.deleted_rows_count.unwrap_or(0)),
            ),
            // unpartitioned: null partition summary
            ("partitions".into(), V::Union(0, Box::new(V::Null))),
            ("key_metadata".into(), V::Union(0, Box::new(V::Null))),
        ]);
        writer
            .append(row)
            .map_err(|e| StorageError::Config(format!("manifest-list append: {e}")))?;
    }
    writer
        .into_inner()
        .map_err(|e| StorageError::Config(format!("manifest-list close: {e}")))
}
