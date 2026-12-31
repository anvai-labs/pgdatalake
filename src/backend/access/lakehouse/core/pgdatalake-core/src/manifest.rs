//! Decode Iceberg Avro manifest lists and manifests into scan-planning records.

#[cfg(any(test, feature = "host-integration"))]
pub mod encode;
mod read_profile;
use read_profile::AvroManifestVersion;
pub(crate) use read_profile::ManifestReadProfile;

use apache_avro::{Reader as AvroReader, Schema as AvroSchema};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use anvai_io_contracts::{
    metadata::{FormatVersion, PartitionSpec},
    StorageError,
};

/// Iceberg manifest-list Avro schema, v2 shape (spec § manifest-list).
/// Same reader handles v1 files: v1-only field names (`added_rows_count` vs
/// `added_rows` etc.) differ — see parse note below.
pub const MANIFEST_LIST_SCHEMA_V2: &str = r#"{
    "type": "record",
    "name": "manifest_file",
    "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "manifest_length", "type": "long"},
        {"name": "partition_spec_id", "type": "int"},
        {"name": "added_snapshot_id", "type": "long"},
        {"name": "added_files_count", "type": ["null", "long"], "default": null},
        {"name": "existing_files_count", "type": ["null", "long"], "default": null},
        {"name": "deleted_files_count", "type": ["null", "long"], "default": null},
        {"name": "added_rows_count", "type": ["null", "long"], "default": null},
        {"name": "existing_rows_count", "type": ["null", "long"], "default": null},
        {"name": "deleted_rows_count", "type": ["null", "long"], "default": null},
        {"name": "partitions", "type": ["null", {"type": "array", "items": {
            "name": "r2", "type": "record", "fields": [
                {"name": "contains_null", "type": "boolean"},
                {"name": "contains_nan", "type": "boolean", "default": false},
                {"name": "lower_bound", "type": ["null", "string"]},
                {"name": "upper_bound", "type": ["null", "string"]}
            ]}}], "default": null},
        {"name": "key_metadata", "type": ["null", "bytes"], "default": null},
        {"name": "sequence_number", "type": ["null", "long"], "default": null},
        {"name": "min_sequence_number", "type": ["null", "long"], "default": null}
    ]
}"#;

/// One entry of a manifest list — a pointer to a manifest file plus the
/// file/row counts the scan planner prunes with (doc 06 §2).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    /// Manifest content: 0 = data, 1 = deletes (absent in v1).
    /// Individual delete entries identify their delete representation.
    pub content: Option<i32>,
    pub added_snapshot_id: i64,
    pub added_files_count: Option<i64>,
    pub existing_files_count: Option<i64>,
    pub deleted_files_count: Option<i64>,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: Option<i64>,
    /// v2: sequence number the manifest was written with (None for v1 files).
    pub sequence_number: Option<i64>,
    /// v2: minimum sequence number of any file in the manifest.
    pub min_sequence_number: Option<i64>,
}

/// Parse a manifest-list Avro blob. Avro files embed their own writer
/// schema; we validate it against the spec shape rather than trusting the
/// embedded schema blindly (metadata fuzz target, doc 10 §4).
///
/// # Errors
///
/// Returns `StorageError::Decode` when `bytes` are not an Avro container, when
/// its `format-version` header is not 1, 2 or 3, when the embedded schema does
/// not have the shape of a manifest list, or when an entry is not a record,
/// lacks a required field or holds a field of another type. No value is
/// checked for range here.
pub fn parse_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, StorageError> {
    parse_manifest_list_impl(bytes, None, false, false)
}

#[cfg(all(test, feature = "host-integration"))]
thread_local! {
    pub(crate) static LIST_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn parse_manifest_list_impl(
    bytes: &[u8],
    table_version: Option<FormatVersion>,
    reject_key_metadata: bool,
    replacement: bool,
) -> Result<Vec<ManifestListEntry>, StorageError> {
    #[cfg(all(test, feature = "host-integration"))]
    LIST_DECODES.set(LIST_DECODES.get() + 1);
    let reader = AvroReader::new(bytes)
        .map_err(|e| StorageError::Decode(format!("manifest-list avro: {e}")))?;
    let version = AvroManifestVersion::read(
        reader
            .user_metadata()
            .get("format-version")
            .map(Vec::as_slice),
        table_version,
    )?;
    validate_schema(reader.writer_schema())?;
    if replacement {
        let AvroSchema::Record(list) = reader.writer_schema() else {
            return Err(StorageError::Conflict(
                "invalid replacement list schema".into(),
            ));
        };
        check_data_content(list, version)?;
    }
    let mut out = Vec::new();
    for value in reader {
        let v = value.map_err(|e| StorageError::Decode(format!("manifest-list entry: {e}")))?;
        let entry = entry_from_value(&v, reject_key_metadata)?;
        if replacement
            && version == AvroManifestVersion::V2
            && (entry.sequence_number.is_none() || entry.min_sequence_number.is_none())
        {
            return Err(StorageError::Conflict(
                "missing v2 manifest sequence".into(),
            ));
        }
        out.push(entry);
    }
    Ok(out)
}

fn entry_from_value(
    v: &apache_avro::types::Value,
    reject_key_metadata: bool,
) -> Result<ManifestListEntry, StorageError> {
    if let apache_avro::types::Value::Record(fields) = v {
        if reject_key_metadata {
            use apache_avro::types::Value;
            let key_metadata = fields.iter().find(|(name, _)| name == "key_metadata");
            let key_metadata = match key_metadata {
                Some((_, Value::Union(_, inner))) => inner.as_ref(),
                Some((_, value)) => value,
                None => &Value::Null,
            };
            if !matches!(key_metadata, Value::Null) {
                return Err(StorageError::Decode(
                    "scoped v3 does not support encrypted manifests".into(),
                ));
            }
        }
        // counts/ids are `long` per spec; real writers (pyiceberg 0.12)
        // sometimes emit `int` — accept the Avro promotion (slice 12 interop)
        let get_i64 = |k: &str| -> Result<Option<i64>, StorageError> {
            let as_i64 = |v: &apache_avro::types::Value| -> Result<Option<i64>, StorageError> {
                match v {
                    apache_avro::types::Value::Long(n) => Ok(Some(*n)),
                    apache_avro::types::Value::Int(n) => Ok(Some(i64::from(*n))),
                    apache_avro::types::Value::Null => Ok(None),
                    other => Err(StorageError::Decode(format!("{k}: {other:?}"))),
                }
            };
            match fields.iter().find(|(fk, _)| fk == k) {
                Some((_, apache_avro::types::Value::Union(_, inner))) => as_i64(inner),
                plain => {
                    let default_null = apache_avro::types::Value::Null;
                    let v = plain.map_or(&default_null, |(_, v)| v);
                    as_i64(v)
                }
            }
        };
        // Iceberg Java before 1.5.0 wrote the three file counts (field ids
        // 504 to 506) under `*_data_files_count`. The current name wins.
        let file_count = |name: &str, older: &str| -> Result<Option<i64>, StorageError> {
            Ok(match get_i64(name)? {
                Some(n) => Some(n),
                None => get_i64(older)?,
            })
        };
        let get_str = |k: &str| -> Result<String, StorageError> {
            match fields.iter().find(|(fk, _)| fk == k) {
                Some((_, apache_avro::types::Value::String(s))) => Ok(s.clone()),
                other => Err(StorageError::Decode(format!("{k}: {other:?}"))),
            }
        };
        let spec = match fields.iter().find(|(fk, _)| fk == "partition_spec_id") {
            Some((_, apache_avro::types::Value::Int(i))) => *i,
            other => {
                return Err(StorageError::Decode(format!(
                    "partition_spec_id: {other:?}"
                )))
            }
        };
        let content = match fields.iter().find(|(fk, _)| fk == "content") {
            Some((_, apache_avro::types::Value::Union(_, inner))) => match **inner {
                apache_avro::types::Value::Int(i) => Some(i),
                apache_avro::types::Value::Null => None,
                ref o => return Err(StorageError::Decode(format!("content: {o:?}"))),
            },
            Some((_, apache_avro::types::Value::Int(i))) => Some(*i),
            _ => None,
        };
        return Ok(ManifestListEntry {
            manifest_path: get_str("manifest_path")?,
            manifest_length: get_i64("manifest_length")?
                .ok_or_else(|| StorageError::Decode("manifest_length: null".into()))?,
            partition_spec_id: spec,
            content,
            added_snapshot_id: get_i64("added_snapshot_id")?
                .ok_or_else(|| StorageError::Decode("added_snapshot_id: null".into()))?,
            added_files_count: file_count("added_files_count", "added_data_files_count")?,
            existing_files_count: file_count("existing_files_count", "existing_data_files_count")?,
            deleted_files_count: file_count("deleted_files_count", "deleted_data_files_count")?,
            added_rows_count: get_i64("added_rows_count")?,
            existing_rows_count: get_i64("existing_rows_count")?,
            deleted_rows_count: get_i64("deleted_rows_count")?,
            sequence_number: get_i64("sequence_number")?,
            min_sequence_number: get_i64("min_sequence_number")?,
        });
    }
    Err(StorageError::Decode(format!(
        "manifest-list entry is not a record: {v:?}"
    )))
}

/// Validate that the embedded writer schema has the required top-level
/// manifest-list fields; tolerant of profile/spec extra fields.
fn validate_schema(schema: &AvroSchema) -> Result<(), StorageError> {
    let names: Vec<&str> = match schema {
        AvroSchema::Record(r) => r.fields.iter().map(|f| f.name.as_str()).collect(),
        _ => return Err(StorageError::Decode("manifest-list is not a record".into())),
    };
    for required in [
        "manifest_path",
        "manifest_length",
        "partition_spec_id",
        "added_snapshot_id",
    ] {
        if !names.contains(&required) {
            return Err(StorageError::Decode(format!(
                "manifest-list schema missing required field {required}"
            )));
        }
    }
    Ok(())
}

/// Iceberg manifest Avro schema, v2 shape (spec § manifest). NOTE: unlike
/// manifest-list, real manifests inject per-table partition fields into
/// `data_file.partition`; production parsing always uses the EMBEDDED
/// writer schema (apache-avro does this), so this constant is the
/// spec-shaped reference used for validation and tests.
pub const MANIFEST_ENTRY_SCHEMA_V2: &str = r#"{
    "type": "record",
    "name": "manifest_entry",
    "fields": [
        {"name": "status", "type": "int", "default": 1},
        {"name": "snapshot_id", "type": "long", "default": -1},
        {"name": "sequence_number", "type": ["null", "long"]},
        {"name": "file_sequence_number", "type": ["null", "long"]},
        {"name": "data_file", "type": {
            "type": "record", "name": "data_file",
            "fields": [
                {"name": "content", "type": "int", "default": 0},
                {"name": "file_path", "type": "string"},
                {"name": "file_format", "type": "string"},
                {"name": "partition", "type": ["null", {"type": "record", "name": "r_part", "fields": []}], "default": null},
                {"name": "record_count", "type": "long"},
                {"name": "file_size_in_bytes", "type": "long"},
                {"name": "column_sizes", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_long", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "long"}]}}], "default": null},
                {"name": "value_counts", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_long_v2", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "long"}]}}], "default": null},
                {"name": "null_value_counts", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_long_v3", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "long"}]}}], "default": null},
                {"name": "nan_value_counts", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_long_v4", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "long"}]}}], "default": null},
                {"name": "lower_bounds", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_bytes_v1", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}}], "default": null},
                {"name": "upper_bounds", "type": ["null", {"type": "array", "items": {"type": "record", "name": "kv_bytes_v2", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}}], "default": null},
                {"name": "key_metadata", "type": ["null", "bytes"], "default": null},
                {"name": "split_offsets", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                {"name": "equality_ids", "type": ["null", {"type": "array", "items": "int"}], "default": null},
                {"name": "sort_order_id", "type": ["null", "int"], "default": null}
            ]
        }}
    ]
}"#;

/// Entry status (spec § manifests).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ManifestEntryStatus {
    Existing = 0,
    Added = 1,
    Deleted = 2,
}

/// File content type: data, position deletes (including v3 deletion vectors),
/// or equality deletes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DataContent {
    Data = 0,
    PositionDeletes = 1,
    EqualityDeletes = 2,
}

/// One row of a manifest: a data/delete file with the column-level stats
/// the scan planner prunes with (doc 06 §2).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ManifestEntry {
    pub status: ManifestEntryStatus,
    pub snapshot_id: i64,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    pub data_file: DataFile,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DataFile {
    pub content: DataContent,
    pub file_path: String,
    pub file_format: String,
    /// Partition tuple. Scoped readers bind tagged tuples to spec field IDs.
    pub partition: Option<serde_json::Value>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    /// Exact data file URI for a file-scoped position delete or deletion vector.
    pub referenced_data_file: Option<String>,
    /// The deletion vector's byte range in the containing Puffin object.
    pub content_offset: Option<i64>,
    pub content_size_in_bytes: Option<i64>,
    pub column_sizes: std::collections::BTreeMap<i64, i64>,
    pub value_counts: std::collections::BTreeMap<i64, i64>,
    pub null_value_counts: std::collections::BTreeMap<i64, i64>,
    pub nan_value_counts: std::collections::BTreeMap<i64, i64>,
    pub lower_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
    pub upper_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
    pub key_metadata: Option<Vec<u8>>,
    pub split_offsets: Option<Vec<i32>>,
    pub equality_ids: Option<Vec<i32>>,
    pub sort_order_id: Option<i32>,
}

/// Decode an Iceberg Avro container metadata value that carries a long
/// (`added-snapshot-id`). Writers emit UTF-8 decimal digits (Java/pyiceberg
/// both stringify); a raw 8-byte little-endian long is accepted as a
/// defensive fallback.
fn container_meta_i64(raw: &[u8]) -> Option<i64> {
    if let Ok(s) = std::str::from_utf8(raw) {
        if let Ok(n) = s.trim().parse::<i64>() {
            return Some(n);
        }
    }
    if raw.len() == 8 {
        let arr: [u8; 8] = raw.try_into().ok()?;
        return Some(i64::from_le_bytes(arr));
    }
    None
}

/// Parse a manifest Avro blob using its EMBEDDED writer schema (required:
/// the partition struct is per-table). Known fields are mapped by name;
/// unknown extra fields are ignored. Legacy callers without a manifest list
/// may inherit `snapshot_id` from `added-snapshot-id` container metadata.
///
/// # Errors
///
/// Returns `StorageError::Decode` when `bytes` are not an Avro container, when
/// the embedded schema or a record lacks a required manifest field or gives it
/// another type, or when an entry's values are out of range.
pub fn parse_manifest(bytes: &[u8]) -> Result<Vec<ManifestEntry>, StorageError> {
    parse_manifest_impl(bytes, None, None).map(|(entries, _)| entries)
}

struct ManifestContext<'a> {
    list_entry: &'a ManifestListEntry,
    partition_spec: &'a PartitionSpec,
    scoped: bool,
    replacement: bool,
}

// Check the writer schema before decoding. The ordinary scan maps
// missing or unrecognised list fields to their historical defaults.
fn check_data_content(
    record: &apache_avro::schema::RecordSchema,
    version: AvroManifestVersion,
) -> Result<(), StorageError> {
    match record.fields.iter().find(|f| f.name == "content") {
        Some(field) if matches!(field.schema, AvroSchema::Int) => Ok(()),
        None if matches!(
            version,
            AvroManifestVersion::V1 | AvroManifestVersion::Unspecified
        ) =>
        {
            Ok(())
        }
        _ => Err(StorageError::Conflict(
            "invalid replacement content field".into(),
        )),
    }
}

/// Verify evidence already present in the manifest. Physical Avro names and
/// historical field names may differ. A field ID cannot change its source
/// or transform within one spec.
fn check_partition_header(
    ctx: &ManifestContext<'_>,
    declared_id: Option<&[u8]>,
    declared_fields: Option<&[u8]>,
    v1_layout: bool,
) -> Result<(), StorageError> {
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "kebab-case")]
    struct HeaderBinding {
        source_id: i64,
        field_id: Option<i64>,
        transform: String,
    }
    let invalid =
        || StorageError::Decode("manifest partition header conflicts with table or list".into());
    let spec = ctx.partition_spec;
    if spec.spec_id != ctx.list_entry.partition_spec_id
        || declared_id.is_some_and(|id| id != spec.spec_id.to_string().as_bytes())
    {
        return Err(invalid());
    }
    let Some(bytes) = declared_fields else {
        return Ok(());
    };
    let fields: Vec<HeaderBinding> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if fields.len() != spec.fields.len() {
        return Err(invalid());
    }
    // Older v1 partition headers may lack IDs altogether. Compare those
    // definitions in spec order, without creating a new binding by name.
    let untagged = v1_layout && fields.iter().all(|field| field.field_id.is_none());
    let mut remaining = spec
        .fields
        .iter()
        .map(|f| (f.field_id, f))
        .collect::<BTreeMap<_, _>>();
    for (field, ordered) in fields.iter().zip(&spec.fields) {
        let id = if untagged {
            ordered.field_id
        } else {
            field.field_id.ok_or_else(invalid)?
        };
        let expected = remaining.remove(&id).ok_or_else(invalid)?;
        if field.source_id != expected.source_id || field.transform != expected.transform {
            return Err(invalid());
        }
    }
    Ok(())
}

/// A manifest written for a replacement holds data files of the list
/// entry's unpartitioned spec, and says so in its header when it declares v2.
fn check_replacement_header(
    ctx: &ManifestContext<'_>,
    metadata: &std::collections::HashMap<String, Vec<u8>>,
    file_schema: &apache_avro::schema::RecordSchema,
    version: AvroManifestVersion,
) -> Result<(), StorageError> {
    let manifest = ctx.list_entry;
    let spec_id = manifest.partition_spec_id;
    check_data_content(file_schema, version)?;
    let declared_v2 = version == AvroManifestVersion::V2;
    let data = metadata
        .get("content")
        .map_or(!declared_v2, |v| v == b"data");
    let same_id = metadata.get("partition-spec-id").map_or(!declared_v2, |v| {
        v.as_slice() == spec_id.to_string().as_bytes()
    });
    let empty = metadata.get("partition-spec").map_or(!declared_v2, |v| {
        serde_json::from_slice::<Vec<serde_json::Value>>(v).is_ok_and(|fields| fields.is_empty())
    });
    if !data || !same_id || !empty {
        return Err(StorageError::Conflict(
            "inconsistent replacement manifest header".into(),
        ));
    }
    Ok(())
}

fn parse_manifest_impl(
    bytes: &[u8],
    table_version: Option<FormatVersion>,
    context: Option<ManifestContext<'_>>,
) -> Result<(Vec<ManifestEntry>, bool), StorageError> {
    let reader =
        AvroReader::new(bytes).map_err(|e| StorageError::Decode(format!("manifest avro: {e}")))?;
    let metadata = reader.user_metadata();
    let version = AvroManifestVersion::read(
        metadata.get("format-version").map(Vec::as_slice),
        table_version,
    )?;
    let marker = misread_marker(reader.writer_schema())?;
    let file_schema = validate_manifest_schema(reader.writer_schema())?;
    // A zero manifest sequence is not evidence of a v1 writer. Check the
    // header and writer schema before decoding erases absent vs null.
    let v1_layout = matches!(
        version,
        AvroManifestVersion::V1 | AvroManifestVersion::Unspecified
    ) && matches!(reader.writer_schema(), AvroSchema::Record(top)
        if !top.fields.iter().any(|field| field.name == "sequence_number"));
    let v3 = table_version == Some(FormatVersion::V3);
    let inherited_v1 = version == AvroManifestVersion::V1 || (v3 && v1_layout);
    if let Some(ctx) = &context {
        if inherited_v1 && ctx.list_entry.sequence_number.unwrap_or(0) != 0 {
            let message = "nonzero sequence for v1 manifest".into();
            if ctx.replacement {
                return Err(StorageError::Conflict(message));
            }
            if v3 {
                return Err(StorageError::Decode(message));
            }
        }
    }
    if let Some(ctx) = context.as_ref().filter(|ctx| ctx.replacement) {
        check_replacement_header(ctx, metadata, file_schema, version)?;
    }
    // An inherited v1 manifest may carry partition IDs. Bind those just as
    // for newer writers. A bare physical name never proves the transform.
    let partition_fields = if let Some(ctx) = &context {
        if !ctx.replacement {
            check_partition_header(
                ctx,
                metadata.get("partition-spec-id").map(Vec::as_slice),
                metadata.get("partition-spec").map(Vec::as_slice),
                v1_layout,
            )?;
        }
        let require_ids = ctx.scoped && (v3 || version == AvroManifestVersion::V2);
        partition_field_names(file_schema, ctx.partition_spec, require_ids)?
    } else {
        None
    };
    // Scoped v3 needs exact tuples to validate deletion-vector references.
    let allow_opaque = !v3 || context.as_ref().is_some_and(|ctx| !ctx.scoped);
    let list_sequence = context
        .as_ref()
        .and_then(|ctx| ctx.list_entry.sequence_number);
    let added_snapshot = match context {
        Some(ctx) if version != AvroManifestVersion::V1 => Some(ctx.list_entry.added_snapshot_id),
        // Scoped V1 manifests require explicit snapshot IDs. Preserve the
        // container fallback for standalone and ordinary legacy reads.
        Some(ctx) if ctx.scoped => None,
        _ => metadata
            .get("added-snapshot-id")
            .and_then(|b| container_meta_i64(b)),
    };
    let partition_mapping = partition_fields
        .as_deref()
        .map(|fields| (fields, allow_opaque));
    let mut out = Vec::new();
    for value in reader {
        let v = checked_entry(marker.as_deref(), value)?;
        let entry = manifest_entry_from_value(&v, added_snapshot, partition_mapping)?;
        // A redundant zero is harmless. A contradictory explicit sequence
        // would make a v1 target appear newer than a live delete.
        if v3 && inherited_v1 && entry.sequence_number.unwrap_or(0) != 0 {
            return Err(StorageError::Decode(
                "nonzero sequence for v1 manifest entry".into(),
            ));
        }
        if v3 && !v1_layout && entry.sequence_number.is_none() {
            match entry.status {
                ManifestEntryStatus::Existing => {
                    return Err(StorageError::Decode(
                        "existing manifest entry has no data sequence number".into(),
                    ))
                }
                ManifestEntryStatus::Added if list_sequence.is_none() => {
                    return Err(StorageError::Decode(
                        "added manifest entry has no data sequence number to inherit".into(),
                    ))
                }
                _ => {}
            }
        }
        out.push(entry);
    }
    Ok((out, partition_fields.is_some()))
}

/// The name of a logical type in `schema` that the Avro library decodes
/// with a layout Iceberg does not write, if it has one. The library reads
/// a length before a `uuid` value, which the fixed[16] of an Iceberg UUID
/// does not have, and twelve bytes for a `duration` whatever the fixed's
/// size. An entry that holds such a value then fails to decode or, for
/// some values, decodes without an error and with wrong values in the
/// fields that follow, the record count among them. An entry in which the
/// field is null is read correctly. `checked_entry` applies the answer.
pub(crate) fn misread_marker(schema: &AvroSchema) -> Result<Option<String>, StorageError> {
    fn misread(v: &serde_json::Value) -> Option<&str> {
        match v {
            serde_json::Value::Object(map) => map
                .get("logicalType")
                .and_then(serde_json::Value::as_str)
                .filter(|name| matches!(*name, "uuid" | "duration"))
                .or_else(|| map.values().find_map(misread)),
            serde_json::Value::Array(items) => items.iter().find_map(misread),
            _ => None,
        }
    }
    let json = serde_json::to_value(schema)
        .map_err(|e| StorageError::Decode(format!("manifest schema: {e}")))?;
    Ok(misread(&json).map(str::to_string))
}

/// One decoded manifest entry, or the refusal of it. Under a schema that
/// `misread_marker` names, an entry that holds a value of that type is
/// refused, because the bytes after it may have been read out of step,
/// and so is one that fails to decode. Without a marker nothing is walked.
pub(crate) fn checked_entry(
    marker: Option<&str>,
    value: Result<apache_avro::types::Value, apache_avro::Error>,
) -> Result<apache_avro::types::Value, StorageError> {
    use apache_avro::types::Value as V;
    fn holds(v: &V) -> bool {
        match v {
            V::Uuid(_) | V::Duration(_) => true,
            V::Union(_, inner) => holds(inner),
            V::Record(fields) => fields.iter().any(|(_, v)| holds(v)),
            V::Array(items) => items.iter().any(holds),
            V::Map(map) => map.values().any(holds),
            _ => false,
        }
    }
    match (value, marker) {
        (Ok(v), Some(name)) if holds(&v) => Err(StorageError::Decode(format!(
            "manifest entry has a {name} value, which this build cannot decode"
        ))),
        (Ok(v), _) => Ok(v),
        (Err(e), Some(name)) => Err(StorageError::Decode(format!(
            "manifest entry under a {name} logical type, which this build cannot decode: {e}"
        ))),
        (Err(e), None) => Err(StorageError::Decode(format!("manifest entry: {e}"))),
    }
}

fn validate_manifest_schema(
    schema: &AvroSchema,
) -> Result<&apache_avro::schema::RecordSchema, StorageError> {
    let df_required = |names: &[&str], req: &[&str]| req.iter().all(|r| names.contains(r));
    let AvroSchema::Record(top) = schema else {
        return Err(StorageError::Decode("manifest is not a record".into()));
    };
    let names: Vec<&str> = top.fields.iter().map(|f| f.name.as_str()).collect();
    if !df_required(&names, &["status", "snapshot_id", "data_file"]) {
        return Err(StorageError::Decode(
            "manifest schema missing required entry fields".into(),
        ));
    }
    let df = top
        .fields
        .iter()
        .find(|f| f.name == "data_file")
        .map(|f| &f.schema);
    let Some(AvroSchema::Record(df_rec)) = df else {
        return Err(StorageError::Decode("data_file is not a record".into()));
    };
    let df_names: Vec<&str> = df_rec.fields.iter().map(|f| f.name.as_str()).collect();
    if !df_required(
        &df_names,
        &[
            "file_path",
            "file_format",
            "record_count",
            "file_size_in_bytes",
        ],
    ) {
        return Err(StorageError::Decode(
            "manifest schema missing required data_file fields".into(),
        ));
    }
    Ok(df_rec)
}

/// Bind Avro partition names to spec names through each stable partition ID.
/// Validate the whole schema before using a tuple for pruning or deletes.
fn partition_field_names<'a>(
    file: &apache_avro::schema::RecordSchema,
    spec: &'a PartitionSpec,
    require_ids: bool,
) -> Result<Option<Vec<(String, &'a str)>>, StorageError> {
    let invalid = |reason| StorageError::Decode(format!("manifest partition {reason}"));
    let mut partition_fields = file.fields.iter().filter(|field| field.name == "partition");
    let partition = partition_fields.next().map(|field| &field.schema);
    if partition_fields.next().is_some() {
        return Err(invalid("field is declared more than once"));
    }
    let partition = match partition {
        Some(AvroSchema::Union(union)) => {
            let mut variants = union
                .variants()
                .iter()
                .filter(|schema| !matches!(schema, AvroSchema::Null));
            let record = variants.next();
            if variants.next().is_some() {
                return Err(invalid("union has multiple non-null types"));
            }
            record
        }
        other => other,
    };
    let fields = match partition {
        Some(AvroSchema::Record(record)) => record.fields.as_slice(),
        None | Some(AvroSchema::Null) => &[],
        _ => return Err(invalid("is not a record")),
    };
    if !require_ids
        && fields
            .iter()
            .all(|field| !field.custom_attributes.contains_key("field-id"))
    {
        return Ok(None);
    }
    if fields.len() != spec.fields.len() {
        return Err(invalid("field count differs from the partition spec"));
    }

    let mut remaining_ids = BTreeMap::new();
    let mut spec_names = BTreeSet::new();
    for field in &spec.fields {
        if remaining_ids
            .insert(field.field_id, field.name.as_str())
            .is_some()
            || !spec_names.insert(field.name.as_str())
        {
            return Err(invalid("spec has duplicate field IDs or names"));
        }
    }
    let mut physical_names = BTreeSet::new();
    let mapping = fields
        .iter()
        .map(|field| {
            let id = field
                .custom_attributes
                .get("field-id")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| invalid("field has no integral field-id"))?;
            let name = remaining_ids
                .remove(&id)
                .ok_or_else(|| invalid("field ID is repeated or absent from the partition spec"))?;
            if !physical_names.insert(field.name.as_str()) {
                return Err(invalid("schema repeats a field name"));
            }
            Ok((field.name.clone(), name))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(mapping))
}

pub(crate) fn normalize_partition(
    partition: Option<&apache_avro::types::Value>,
    field_names: &[(String, &str)],
    allow_opaque: bool,
) -> Result<Option<serde_json::Value>, StorageError> {
    use apache_avro::types::Value as V;
    let invalid =
        || StorageError::Decode("manifest partition value does not match its schema".into());
    let partition = match partition {
        Some(V::Union(_, value)) => Some(value.as_ref()),
        other => other,
    };
    let values = match partition {
        None | Some(V::Null) if field_names.is_empty() => return Ok(None),
        Some(V::Record(values)) if values.len() == field_names.len() => values,
        _ => return Err(invalid()),
    };
    let mut canonical = serde_json::Map::new();
    // Avro decodes record members in writer schema order. Check each name
    // against the binding before looking at the value.
    for ((actual, value), (physical, logical)) in values.iter().zip(field_names) {
        if actual != physical {
            return Err(invalid());
        }
        let value = if allow_opaque {
            partition_pruning_value(value)
        } else {
            Some(avro_to_json(value).ok_or_else(invalid)?)
        };
        if let Some(value) = value {
            canonical.insert((*logical).into(), value);
        }
    }
    Ok(Some(serde_json::Value::Object(canonical)))
}

/// The members that ordinary and scoped v2 reads compare, with a predicate to
/// prune files and with a delete file's tuple to see whether it applies.
/// They can keep a file when a member cannot be compared
/// to the JSON predicate. Omit those members from pruning, including values
/// such as decimals or NaN that would lose information if coerced to JSON.
fn partition_pruning_value(value: &apache_avro::types::Value) -> Option<serde_json::Value> {
    use apache_avro::types::Value as V;
    match value {
        V::Union(_, inner) => partition_pruning_value(inner),
        V::Null | V::Boolean(_) | V::Int(_) | V::Long(_) | V::String(_) | V::Date(_) => {
            avro_to_json(value)
        }
        // A moment names its unit, in the form of a timestamp constant: a day
        // filed while the field was a date is a plain number and never meets it.
        // Some older manifests hold a moment in milliseconds; it is left out.
        V::TimestampMicros(micros) => Some(serde_json::json!({ "timestamp": micros })),
        _ => None,
    }
}

/// The status of a manifest entry.
fn entry_status(
    found: Option<&(String, apache_avro::types::Value)>,
) -> Result<ManifestEntryStatus, StorageError> {
    use apache_avro::types::Value as V;
    Ok(match found {
        Some((_, V::Int(i))) => match *i {
            0 => ManifestEntryStatus::Existing,
            1 => ManifestEntryStatus::Added,
            2 => ManifestEntryStatus::Deleted,
            other => return Err(StorageError::Decode(format!("status {other} out of range"))),
        },
        other => return Err(StorageError::Decode(format!("status: {other:?}"))),
    })
}

/// The snapshot of a manifest entry; a null one is the manifest's own.
fn entry_snapshot_id(
    found: Option<&(String, apache_avro::types::Value)>,
    added_snapshot_fallback: Option<i64>,
) -> Result<i64, StorageError> {
    use apache_avro::types::Value as V;
    let snapshot_id = found.map(|(_, value)| match value {
        V::Union(_, inner) => inner.as_ref(),
        other => other,
    });
    // Snapshot IDs inherit across entry statuses. Int values promote to long.
    Ok(match snapshot_id {
        Some(V::Long(n)) => *n,
        Some(V::Int(n)) => i64::from(*n),
        Some(V::Null) => added_snapshot_fallback.ok_or_else(|| {
            StorageError::Decode("snapshot_id is null and has no inherited snapshot ID".into())
        })?,
        other => return Err(StorageError::Decode(format!("snapshot_id: {other:?}"))),
    })
}

/// An optional long of a manifest entry, in a union or bare.
fn optional_long(
    found: Option<&(String, apache_avro::types::Value)>,
    k: &str,
) -> Result<Option<i64>, StorageError> {
    use apache_avro::types::Value as V;
    match found {
        None | Some((_, V::Null)) => Ok(None),
        Some((_, V::Union(_, inner))) => match inner.as_ref() {
            V::Long(n) => Ok(Some(*n)),
            V::Null => Ok(None),
            o => Err(StorageError::Decode(format!("{k}: {o:?}"))),
        },
        Some((_, V::Long(n))) => Ok(Some(*n)),
        Some((k2, o)) => Err(StorageError::Decode(format!("{k2}: {o:?}"))),
    }
}

/// A map of counts by field ID of a data file.
fn metric_counts(
    found: Option<&(String, apache_avro::types::Value)>,
    k: &str,
) -> Result<std::collections::BTreeMap<i64, i64>, StorageError> {
    use apache_avro::types::Value as V;
    let mut m = std::collections::BTreeMap::new();
    // metrics live in the array branch of the nullable union (the
    // spec Avro schema encodes them as arrays of kv records);
    // plain Avro maps are accepted leniently
    let unwrapped = match found {
        Some((_, V::Union(_, inner))) => inner.as_ref(),
        Some((_, other)) => other,
        None => &V::Null,
    };
    match unwrapped {
        V::Array(items) => {
            for it in items {
                let V::Record(kv) = it else {
                    return Err(StorageError::Decode(format!("{k} item: {it:?}")));
                };
                let key = kv.iter().find(|(fk, _)| fk == "key");
                let value = kv.iter().find(|(fk, _)| fk == "value");
                let (Some((_, V::Int(field_id))), Some((_, V::Long(n)))) = (key, value) else {
                    return Err(StorageError::Decode(format!("{k} kv: {kv:?}")));
                };
                m.insert(i64::from(*field_id), *n);
            }
        }
        V::Map(pairs) => {
            for (key, val) in pairs {
                let V::Long(n) = val else {
                    return Err(StorageError::Decode(format!("{k}[{key}]: {val:?}")));
                };
                m.insert(
                    key.parse::<i64>().map_err(|e| {
                        StorageError::Decode(format!("{k}[{key}]: field id not an int: {e}"))
                    })?,
                    *n,
                );
            }
        }
        _ => {}
    }
    Ok(m)
}

/// A map of bounds by field ID of a data file.
fn metric_bounds(
    found: Option<&(String, apache_avro::types::Value)>,
    k: &str,
) -> Result<std::collections::BTreeMap<i64, Vec<u8>>, StorageError> {
    use apache_avro::types::Value as V;
    let mut m = std::collections::BTreeMap::new();
    let unwrapped = match found {
        Some((_, V::Union(_, inner))) => inner.as_ref(),
        Some((_, other)) => other,
        None => &V::Null,
    };
    match unwrapped {
        V::Array(items) => {
            for it in items {
                let V::Record(kv) = it else {
                    return Err(StorageError::Decode(format!("{k} item: {it:?}")));
                };
                let key = kv.iter().find(|(fk, _)| fk == "key");
                let value = kv.iter().find(|(fk, _)| fk == "value");
                let (Some((_, V::Int(field_id))), Some((_, V::Bytes(b)))) = (key, value) else {
                    return Err(StorageError::Decode(format!("{k} kv: {kv:?}")));
                };
                m.insert(i64::from(*field_id), b.clone());
            }
        }
        V::Map(pairs) => {
            for (key, val) in pairs {
                let V::Bytes(b) = val else {
                    return Err(StorageError::Decode(format!("{k}[{key}]: {val:?}")));
                };
                m.insert(
                    key.parse::<i64>().map_err(|e| {
                        StorageError::Decode(format!("{k}[{key}]: field id not an int: {e}"))
                    })?,
                    b.clone(),
                );
            }
        }
        _ => {}
    }
    Ok(m)
}

/// An optional list of ints of a data file, or a single optional int.
fn optional_int_list(
    found: Option<&(String, apache_avro::types::Value)>,
    k: &str,
) -> Result<Option<Vec<i32>>, StorageError> {
    use apache_avro::types::Value as V;
    match found {
        None | Some((_, V::Null)) => Ok(None),
        Some((_, V::Union(_, inner))) => match inner.as_ref() {
            V::Null => Ok(None),
            // single-int optional fields (sort_order_id): Trino writes
            // Int inside the union; pyiceberg writes Array or Null
            V::Int(i) => Ok(Some(vec![*i])),
            V::Long(l) => Ok(Some(vec![crate::num::low_32(*l)])),
            V::Array(items) => {
                // spec says int; pyiceberg writes long — accept promotion
                let mut out = Vec::with_capacity(items.len());
                for it in items {
                    match it {
                        V::Int(i) => out.push(*i),
                        V::Long(l) => {
                            let v = i32::try_from(*l)
                                .map_err(|e| StorageError::Decode(format!("{k} item {l}: {e}")))?;
                            out.push(v);
                        }
                        other => return Err(StorageError::Decode(format!("{k} item: {other:?}"))),
                    }
                }
                Ok(Some(out))
            }
            o => Err(StorageError::Decode(format!("{k}: {o:?}"))),
        },
        // Trino writes optional-typed fields (sort_order_id etc.) with a
        // PLAIN int schema and plain Int values — no union (M1 interop
        // gate, Trino-written manifests)
        Some((_, V::Int(i))) => Ok(Some(vec![*i])),
        Some((_, V::Long(l))) => Ok(Some(vec![crate::num::low_32(*l)])),
        o => Err(StorageError::Decode(format!("{k}: {o:?}"))),
    }
}

/// The key metadata of a data file, when it has any.
fn key_metadata(
    found: Option<&(String, apache_avro::types::Value)>,
) -> Result<Option<Vec<u8>>, StorageError> {
    use apache_avro::types::Value as V;
    Ok(match found {
        None | Some((_, V::Null)) => None,
        Some((_, V::Union(_, inner))) => match inner.as_ref() {
            V::Null => None,
            V::Bytes(b) => Some(b.clone()),
            o => return Err(StorageError::Decode(format!("key_metadata: {o:?}"))),
        },
        Some((_, V::Bytes(b))) => Some(b.clone()),
        o => return Err(StorageError::Decode(format!("key_metadata: {o:?}"))),
    })
}

fn manifest_entry_from_value(
    v: &apache_avro::types::Value,
    added_snapshot_fallback: Option<i64>,
    partition_mapping: Option<(&[(String, &str)], bool)>,
) -> Result<ManifestEntry, StorageError> {
    use apache_avro::types::Value as V;
    let V::Record(fields) = v else {
        return Err(StorageError::Decode(
            "manifest entry is not a record".into(),
        ));
    };
    let find = |k: &str| fields.iter().find(|(fk, _)| fk == k);
    let status = entry_status(find("status"))?;
    let snapshot_id = entry_snapshot_id(find("snapshot_id"), added_snapshot_fallback)?;
    let opt_long = |k: &str| optional_long(find(k), k);
    let Some((_, data_file_val)) = find("data_file") else {
        return Err(StorageError::Decode(
            "manifest entry missing data_file".into(),
        ));
    };
    let V::Record(df_fields) = data_file_val else {
        return Err(StorageError::Decode("data_file is not a record".into()));
    };
    let df_find = |k: &str| df_fields.iter().find(|(fk, _)| fk == k);
    let df_optional = |k: &str| match df_find(k) {
        Some((_, V::Union(_, inner))) => inner.as_ref(),
        Some((_, value)) => value,
        None => &V::Null,
    };
    let df_str = |k: &str| -> Result<String, StorageError> {
        match df_find(k) {
            Some((_, V::String(x))) => Ok(x.clone()),
            o => Err(StorageError::Decode(format!("{k}: {o:?}"))),
        }
    };
    let df_long = |k: &str| -> Result<i64, StorageError> {
        match df_find(k) {
            Some((_, V::Long(x))) => Ok(*x),
            o => Err(StorageError::Decode(format!("{k}: {o:?}"))),
        }
    };
    let df_optional_long = |k: &str| match df_optional(k) {
        V::Null => Ok(None),
        V::Long(n) => Ok(Some(*n)),
        other => Err(StorageError::Decode(format!("{k}: {other:?}"))),
    };
    let content = match df_find("content") {
        Some((_, V::Int(0))) | None => DataContent::Data,
        Some((_, V::Int(1))) => DataContent::PositionDeletes,
        Some((_, V::Int(2))) => DataContent::EqualityDeletes,
        Some((_, o)) => return Err(StorageError::Decode(format!("content: {o:?}"))),
    };
    let i64_map = |k: &str| metric_counts(df_find(k), k);
    let bytes_map = |k: &str| metric_bounds(df_find(k), k);
    let opt_i32_list = |k: &str| optional_int_list(df_find(k), k);
    let raw_partition = df_find("partition").map(|(_, value)| value);
    let partition = match partition_mapping {
        Some((fields, allow_opaque)) => normalize_partition(raw_partition, fields, allow_opaque)?,
        None => raw_partition.and_then(avro_to_json),
    };
    Ok(ManifestEntry {
        status,
        snapshot_id,
        sequence_number: opt_long("sequence_number")?,
        file_sequence_number: opt_long("file_sequence_number")?,
        data_file: DataFile {
            content,
            file_path: df_str("file_path")?,
            file_format: df_str("file_format")?,
            partition,
            record_count: df_long("record_count")?,
            file_size_in_bytes: df_long("file_size_in_bytes")?,
            referenced_data_file: match df_optional("referenced_data_file") {
                V::Null => None,
                V::String(path) => Some(path.clone()),
                other => {
                    return Err(StorageError::Decode(format!(
                        "referenced_data_file: {other:?}"
                    )))
                }
            },
            content_offset: df_optional_long("content_offset")?,
            content_size_in_bytes: df_optional_long("content_size_in_bytes")?,
            column_sizes: i64_map("column_sizes")?,
            value_counts: i64_map("value_counts")?,
            null_value_counts: i64_map("null_value_counts")?,
            nan_value_counts: i64_map("nan_value_counts")?,
            lower_bounds: bytes_map("lower_bounds")?,
            upper_bounds: bytes_map("upper_bounds")?,
            key_metadata: key_metadata(df_find("key_metadata"))?,
            split_offsets: opt_i32_list("split_offsets")?,
            equality_ids: opt_i32_list("equality_ids")?,
            sort_order_id: opt_i32_list("sort_order_id")?.and_then(|v| v.first().copied()),
        },
    })
}

/// Best-effort Avro Value -> JSON conversion (partition values are opaque
/// until the partition-spec slice; longs stay ints, bytes stay base64-free
/// hex arrays so nothing is lost).
fn avro_to_json(v: &apache_avro::types::Value) -> Option<serde_json::Value> {
    use apache_avro::types::Value as V;
    Some(match v {
        V::Null => serde_json::Value::Null,
        V::Boolean(b) => serde_json::Value::Bool(*b),
        V::Int(i) => serde_json::json!(i),
        V::Long(n) => serde_json::json!(n),
        V::Float(f) => serde_json::json!(f),
        V::Double(d) => serde_json::json!(d),
        V::Bytes(b) | V::Fixed(_, b) => {
            serde_json::Value::Array(b.iter().map(|x| serde_json::json!(x)).collect())
        }
        V::String(s) => serde_json::json!(s),
        V::Array(items) => {
            serde_json::Value::Array(items.iter().filter_map(avro_to_json).collect())
        }
        V::Map(pairs) => {
            let mut m = serde_json::Map::new();
            for (k, val) in pairs {
                if let Some(jv) = avro_to_json(val) {
                    m.insert(k.clone(), jv);
                }
            }
            serde_json::Value::Object(m)
        }
        V::Record(fields) => {
            let mut m = serde_json::Map::new();
            for (k, val) in fields {
                if let Some(jv) = avro_to_json(val) {
                    m.insert(k.clone(), jv);
                }
            }
            serde_json::Value::Object(m)
        }
        V::Union(_, inner) => return avro_to_json(inner),
        // Date/TimeMillis are avro i32, the rest i64 — same JSON number
        // either way
        V::Date(d) | V::TimeMillis(d) => serde_json::json!(i64::from(*d)),
        V::TimestampMicros(d) | V::TimestampMillis(d) | V::TimeMicros(d) => {
            serde_json::json!(d)
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One added entry whose `sort_order_id` has the Avro type `ty`.
    fn manifest_with_sort_order(ty: &str, id: apache_avro::types::Value) -> Vec<u8> {
        use apache_avro::types::{Record, Value};
        const INT: &str = r#"{"name": "sort_order_id", "type": ["null", "int"], "default": null}"#;
        let text = MANIFEST_ENTRY_SCHEMA_V2.replace(
            INT,
            &format!(r#"{{"name": "sort_order_id", "type": {ty}}}"#),
        );
        assert_ne!(text, MANIFEST_ENTRY_SCHEMA_V2);
        let schema = apache_avro::Schema::parse_str(&text).unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        let null = || Value::Union(0, Box::new(Value::Null));
        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1));
        entry.put("snapshot_id", Value::Long(5));
        entry.put("sequence_number", null());
        entry.put("file_sequence_number", null());
        entry.put(
            "data_file",
            Value::Record(vec![
                ("content".into(), Value::Int(0)),
                (
                    "file_path".into(),
                    Value::String("file:///t/a.parquet".into()),
                ),
                ("file_format".into(), Value::String("parquet".into())),
                (
                    "partition".into(),
                    Value::Union(1, Box::new(Value::Record(vec![]))),
                ),
                ("record_count".into(), Value::Long(1)),
                ("file_size_in_bytes".into(), Value::Long(64)),
                ("column_sizes".into(), null()),
                ("value_counts".into(), null()),
                ("null_value_counts".into(), null()),
                ("nan_value_counts".into(), null()),
                ("lower_bounds".into(), null()),
                ("upper_bounds".into(), null()),
                ("key_metadata".into(), null()),
                ("split_offsets".into(), null()),
                ("equality_ids".into(), null()),
                ("sort_order_id".into(), id),
            ]),
        );
        writer.append(entry).unwrap();
        writer.into_inner().unwrap()
    }

    /// A `sort_order_id` that a writer declared as a long is not refused
    /// when it is past an `int`: its low 32 bits are kept, alone or in a
    /// union. (An item of a list of longs is refused instead.)
    #[test]
    fn a_long_sort_order_id_keeps_its_low_32_bits() {
        use apache_avro::types::Value;
        for (written, read) in [
            (7_i64, 7_i32),
            ((1 << 32) + 7, 7),
            (i64::from(i32::MAX) + 1, i32::MIN),
            (-1, -1),
            (i64::MIN, 0),
        ] {
            let plain = manifest_with_sort_order(r#""long""#, Value::Long(written));
            let union = manifest_with_sort_order(
                r#"["null", "long"]"#,
                Value::Union(1, Box::new(Value::Long(written))),
            );
            for bytes in [plain, union] {
                let entries = parse_manifest(&bytes).unwrap();
                assert_eq!(entries[0].data_file.sort_order_id, Some(read), "{written}");
            }
        }
    }

    /// The encoders write the low 32 bits of a number that is past the
    /// `int` of the schema: a file count of a list, a key of a column map.
    #[cfg(feature = "host-integration")]
    #[test]
    fn an_encoded_int_past_32_bits_keeps_its_low_bits() {
        use apache_avro::types::Value;
        let entry = ManifestListEntry {
            manifest_path: "file:///t/manifest.avro".into(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 11,
            added_files_count: Some((1 << 32) + 5),
            existing_files_count: Some(i64::from(i32::MAX) + 1),
            deleted_files_count: Some(-1),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(3),
            min_sequence_number: Some(3),
        };
        let bytes = encode::build_manifest_list_bytes(&[entry]).unwrap();
        let list = parse_manifest_list(&bytes).unwrap();
        assert_eq!(list[0].added_files_count, Some(5));
        assert_eq!(list[0].existing_files_count, Some(i64::from(i32::MIN)));
        assert_eq!(list[0].deleted_files_count, Some(-1));

        let plain = manifest_with_sort_order(r#""long""#, Value::Long(1));
        let mut entry = parse_manifest(&plain).unwrap().remove(0);
        entry.data_file.value_counts.insert((1 << 32) + 3, 9);
        entry.data_file.value_counts.insert(-2, 8);
        entry.data_file.lower_bounds.insert((1 << 32) + 4, vec![1]);
        entry
            .data_file
            .lower_bounds
            .insert(i64::from(i32::MAX) + 1, vec![2]);
        let bytes = encode::build_manifest_bytes_entries(&[entry]).unwrap();
        let read = parse_manifest(&bytes).unwrap().remove(0).data_file;
        assert_eq!(
            read.value_counts.into_iter().collect::<Vec<_>>(),
            [(-2, 8), (3, 9)]
        );
        assert_eq!(
            read.lower_bounds.into_iter().collect::<Vec<_>>(),
            [(i64::from(i32::MIN), vec![2]), (4, vec![1])]
        );
    }

    /// A list that has a file count under both names: the current one is
    /// used. Under the older name alone, that one; a null current name
    /// falls back to the older.
    #[test]
    fn a_manifest_list_file_count_prefers_its_current_name() {
        use apache_avro::types::Value as V;
        let schema = AvroSchema::parse_str(
            r#"{"type":"record","name":"manifest_file","fields":[
            {"name":"manifest_path","type":"string"},
            {"name":"manifest_length","type":"long"},
            {"name":"partition_spec_id","type":"int"},
            {"name":"added_snapshot_id","type":"long"},
            {"name":"added_files_count","type":"int"},
            {"name":"added_data_files_count","type":"int"},
            {"name":"existing_files_count","type":["null","int"]},
            {"name":"existing_data_files_count","type":"int"},
            {"name":"deleted_data_files_count","type":"int"}]}"#,
        )
        .unwrap();
        let mut w = apache_avro::Writer::new(&schema, Vec::new());
        w.append(V::Record(vec![
            (
                "manifest_path".into(),
                V::String("s3://b/t/metadata/m.avro".into()),
            ),
            ("manifest_length".into(), V::Long(10)),
            ("partition_spec_id".into(), V::Int(0)),
            ("added_snapshot_id".into(), V::Long(1)),
            ("added_files_count".into(), V::Int(5)),
            ("added_data_files_count".into(), V::Int(9)),
            (
                "existing_files_count".into(),
                V::Union(0, Box::new(V::Null)),
            ),
            ("existing_data_files_count".into(), V::Int(7)),
            ("deleted_data_files_count".into(), V::Int(3)),
        ]))
        .unwrap();
        let list = parse_manifest_list(&w.into_inner().unwrap()).unwrap();
        assert_eq!(
            [
                list[0].added_files_count,
                list[0].existing_files_count,
                list[0].deleted_files_count
            ],
            [Some(5), Some(7), Some(3)]
        );
    }

    /// The two logical types the library misreads are named wherever the
    /// parsed schema keeps them; the ones Iceberg writes for other
    /// partition values are not.
    #[test]
    fn a_schema_with_a_misread_logical_type_is_named() {
        use apache_avro::types::Value as V;
        let wrap = |field: &str| {
            AvroSchema::parse_str(&format!(
                r#"{{"type":"record","name":"e","fields":[{{"name":"p","type":{field}}}]}}"#
            ))
            .unwrap()
        };
        for (field, name) in [
            (
                r#"{"type":"fixed","name":"u","size":16,"logicalType":"uuid"}"#,
                "uuid",
            ),
            (
                r#"["null",{"type":"fixed","name":"u","size":16,"logicalType":"uuid"}]"#,
                "uuid",
            ),
            (
                r#"{"type":"array","items":{"type":"fixed","name":"u","size":16,"logicalType":"uuid"}}"#,
                "uuid",
            ),
            (r#"{"type":"string","logicalType":"uuid"}"#, "uuid"),
            (
                r#"{"type":"fixed","name":"d","size":12,"logicalType":"duration"}"#,
                "duration",
            ),
        ] {
            assert_eq!(
                misread_marker(&wrap(field)).unwrap().as_deref(),
                Some(name),
                "{field}"
            );
        }
        for field in [
            r#"{"type":"int","logicalType":"date"}"#,
            r#"{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":true}"#,
            r#"{"type":"fixed","name":"decimal_9_2","size":4,"logicalType":"decimal","precision":9,"scale":2}"#,
            r#"{"type":"fixed","name":"f","size":16}"#,
            r#""string""#,
        ] {
            assert_eq!(misread_marker(&wrap(field)).unwrap(), None, "{field}");
        }
        // A value of either type is refused under a marker, at any depth;
        // without a marker nothing is looked at.
        let uuid = V::Record(vec![(
            "p".into(),
            V::Union(1, Box::new(V::Array(vec![V::Uuid(uuid::Uuid::nil())]))),
        )]);
        let duration = V::Map(
            [(
                "d".to_string(),
                V::Duration(apache_avro::Duration::new(
                    apache_avro::Months::new(1),
                    apache_avro::Days::new(1),
                    apache_avro::Millis::new(1),
                )),
            )]
            .into(),
        );
        for value in [uuid, duration] {
            let error = checked_entry(Some("uuid"), Ok(value.clone()))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("has a uuid value, which this build cannot decode"),
                "{error}"
            );
            assert_eq!(checked_entry(None, Ok(value.clone())).unwrap(), value);
        }
        let plain = V::Record(vec![("p".into(), V::Union(0, Box::new(V::Null)))]);
        assert_eq!(
            checked_entry(Some("uuid"), Ok(plain.clone())).unwrap(),
            plain
        );
    }

    /// A partition field of type uuid whose value is null: what a void
    /// transform on a uuid column leaves in every entry. The library reads
    /// the null branch of the union correctly, so the entry is read.
    #[test]
    fn a_null_uuid_partition_field_is_read() {
        use apache_avro::types::Value as V;
        const ENTRY: &str = r#"{"type":"record","name":"manifest_entry","fields":[
            {"name":"status","type":"int","field-id":0},
            {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
            {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
            {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
                {"name":"content","type":"int","field-id":134},
                {"name":"file_path","type":"string","field-id":100},
                {"name":"file_format","type":"string","field-id":101},
                {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[
                    {"name":"id_bucket","type":["null",FIXED],"default":null,"field-id":1000}]}},
                {"name":"record_count","type":"long","field-id":103},
                {"name":"file_size_in_bytes","type":"long","field-id":104}]}}]}"#;
        const PLAIN: &str = r#"{"type":"fixed","name":"uuid_fixed","size":16}"#;
        const UUID: &str = r#"{"type":"fixed","name":"uuid_fixed","size":16,"logicalType":"uuid"}"#;
        fn long(n: usize) -> Vec<u8> {
            let mut z = (n as u64) << 1;
            let mut out = Vec::new();
            while z >= 0x80 {
                out.push((z & 0x7f) as u8 | 0x80);
                z >>= 7;
            }
            out.push(u8::try_from(z).unwrap());
            out
        }
        // Encode with the fixed undecorated, then put Iceberg's schema text in
        // the header: a null value has the same bytes under both.
        let plain = AvroSchema::parse_str(&ENTRY.replace("FIXED", PLAIN)).unwrap();
        let mut w = apache_avro::Writer::new(&plain, Vec::new());
        for (key, value) in [
            ("format-version", "2"),
            ("content", "data"),
            ("partition-spec-id", "1"),
            (
                "partition-spec",
                r#"[{"name":"id_bucket","transform":"void","source-id":1,"field-id":1000}]"#,
            ),
        ] {
            w.add_user_metadata(key.to_string(), value).unwrap();
        }
        w.append(V::Record(vec![
            ("status".into(), V::Int(1)),
            ("snapshot_id".into(), V::Union(1, Box::new(V::Long(50)))),
            ("sequence_number".into(), V::Union(1, Box::new(V::Long(1)))),
            (
                "data_file".into(),
                V::Record(vec![
                    ("content".into(), V::Int(0)),
                    (
                        "file_path".into(),
                        V::String("file:///t/data/p.parquet".into()),
                    ),
                    ("file_format".into(), V::String("PARQUET".into())),
                    (
                        "partition".into(),
                        V::Record(vec![("id_bucket".into(), V::Union(0, Box::new(V::Null)))]),
                    ),
                    ("record_count".into(), V::Long(1935)),
                    ("file_size_in_bytes".into(), V::Long(48_211)),
                ]),
            ),
        ]))
        .unwrap();
        let bytes = w.into_inner().unwrap();
        let old = serde_json::to_string(&plain).unwrap();
        let new = ENTRY.replace("FIXED", UUID);
        let mut needle = long(old.len());
        needle.extend_from_slice(old.as_bytes());
        let at = bytes
            .windows(needle.len())
            .position(|window| window == needle.as_slice())
            .expect("the schema in the header");
        let mut manifest = bytes[..at].to_vec();
        manifest.extend(long(new.len()));
        manifest.extend_from_slice(new.as_bytes());
        manifest.extend_from_slice(&bytes[at + needle.len()..]);

        let entries = parse_manifest(&manifest).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].data_file.record_count, 1935);
    }

    /// What a comparison can use of a partition tuple. The rest is left out,
    /// so it never decides.
    #[test]
    fn partition_values_that_pruning_can_compare() {
        use apache_avro::types::Value as V;
        let optional = |value| V::Union(1, Box::new(value));
        for (value, want) in [
            (V::Date(-1), Some(serde_json::json!(-1))),
            (optional(V::Date(10_957)), Some(serde_json::json!(10_957))),
            (V::Int(7), Some(serde_json::json!(7))),
            (V::Null, Some(serde_json::Value::Null)),
            (V::TimeMillis(5), None),
            (V::Double(1.5), None),
            // A moment in microseconds, as Iceberg stores it.
            (
                V::TimestampMicros(1_709_164_496_789_012),
                Some(serde_json::json!({ "timestamp": 1_709_164_496_789_012_i64 })),
            ),
            // One in milliseconds, as older manifests hold it: left out, since
            // no layer here changes it to microseconds.
            (V::TimestampMillis(1_709_164_496_789), None),
        ] {
            assert_eq!(partition_pruning_value(&value), want, "{value:?}");
        }
    }

    #[test]
    fn preserves_exact_manifest_deletion_vector_descriptors() {
        use apache_avro::types::Value as V;

        // These values cannot be represented exactly by an f64.
        let offset = (1_i64 << 53) + 1;
        let length = (1_i64 << 53) + 3;
        let entry = |offset_value| {
            V::Record(vec![
                ("status".into(), V::Int(1)),
                ("snapshot_id".into(), V::Long(7)),
                (
                    "data_file".into(),
                    V::Record(vec![
                        ("content".into(), V::Int(1)),
                        (
                            "file_path".into(),
                            V::String("s3://bucket/t/dv.puffin".into()),
                        ),
                        ("file_format".into(), V::String("PUFFIN".into())),
                        ("record_count".into(), V::Long(2)),
                        ("file_size_in_bytes".into(), V::Long(i64::MAX)),
                        (
                            "referenced_data_file".into(),
                            V::Union(1, Box::new(V::String("s3://bucket/t/d.parquet".into()))),
                        ),
                        ("content_offset".into(), offset_value),
                        ("content_size_in_bytes".into(), V::Long(length)),
                    ]),
                ),
            ])
        };
        let parsed =
            manifest_entry_from_value(&entry(V::Union(1, Box::new(V::Long(offset)))), None, None)
                .unwrap()
                .data_file;
        assert_eq!(
            parsed.referenced_data_file.as_deref(),
            Some("s3://bucket/t/d.parquet")
        );
        assert_eq!(parsed.content_offset, Some(offset));
        assert_eq!(parsed.content_size_in_bytes, Some(length));
        assert!(manifest_entry_from_value(&entry(V::Double(4.0)), None, None).is_err());
    }

    /// An entry with a status, a snapshot and a data file of the four
    /// required fields followed by `extra`.
    fn entry_with(
        status: apache_avro::types::Value,
        snapshot: apache_avro::types::Value,
        extra: Vec<(&str, apache_avro::types::Value)>,
    ) -> apache_avro::types::Value {
        use apache_avro::types::Value as V;
        let mut file = vec![
            (
                "file_path".to_owned(),
                V::String("s3://bucket/t/d.parquet".into()),
            ),
            ("file_format".to_owned(), V::String("PARQUET".into())),
            ("record_count".to_owned(), V::Long(2)),
            ("file_size_in_bytes".to_owned(), V::Long(9)),
        ];
        file.extend(extra.into_iter().map(|(k, v)| (k.to_owned(), v)));
        V::Record(vec![
            ("status".into(), status),
            ("snapshot_id".into(), snapshot),
            ("data_file".into(), V::Record(file)),
        ])
    }

    fn kv_pair(
        key: apache_avro::types::Value,
        value: apache_avro::types::Value,
    ) -> apache_avro::types::Value {
        apache_avro::types::Value::Record(vec![("key".into(), key), ("value".into(), value)])
    }

    fn present(value: apache_avro::types::Value) -> apache_avro::types::Value {
        apache_avro::types::Value::Union(1, Box::new(value))
    }

    fn decode_refusal(value: &apache_avro::types::Value) -> String {
        match manifest_entry_from_value(value, None, None) {
            Err(StorageError::Decode(said)) => said,
            Err(other) => panic!("expected a decode refusal, got {other:?}"),
            Ok(_) => panic!("expected a refusal"),
        }
    }

    /// The status, snapshot or sequence of an entry the decoder refuses,
    /// each with the text of its refusal.
    #[test]
    fn an_entry_names_the_field_it_cannot_decode() {
        use apache_avro::types::Value as V;

        assert_eq!(
            decode_refusal(&entry_with(V::Int(3), V::Long(7), vec![])),
            "status 3 out of range"
        );
        assert!(decode_refusal(&entry_with(V::Long(1), V::Long(7), vec![]))
            .starts_with("status: Some("));
        assert_eq!(
            decode_refusal(&entry_with(V::Int(1), V::Null, vec![])),
            "snapshot_id is null and has no inherited snapshot ID"
        );
        assert!(
            decode_refusal(&entry_with(V::Int(1), V::Double(1.0), vec![]))
                .starts_with("snapshot_id: Some(")
        );
        let mut sequenced = entry_with(V::Int(1), V::Long(7), vec![]);
        if let V::Record(fields) = &mut sequenced {
            fields.push(("sequence_number".into(), present(V::Int(1))));
        }
        assert_eq!(decode_refusal(&sequenced), "sequence_number: Int(1)");
    }

    /// The fields of a data file the decoder refuses, each with the text of
    /// its refusal.
    #[test]
    fn a_data_file_names_the_field_it_cannot_decode() {
        use apache_avro::types::Value as V;

        for (field, value, said) in [
            (
                "value_counts",
                V::Array(vec![V::Int(1)]),
                "value_counts item: Int(1)",
            ),
            (
                "value_counts",
                V::Array(vec![kv_pair(V::Long(1), V::Long(2))]),
                "value_counts kv: [",
            ),
            (
                "value_counts",
                V::Map([("x".to_owned(), V::Long(1))].into()),
                "value_counts[x]: field id not an int: ",
            ),
            (
                "value_counts",
                V::Map([("1".to_owned(), V::Int(1))].into()),
                "value_counts[1]: Int(1)",
            ),
            (
                "lower_bounds",
                V::Array(vec![V::Int(1)]),
                "lower_bounds item: Int(1)",
            ),
            (
                "lower_bounds",
                V::Array(vec![kv_pair(V::Int(1), V::Long(2))]),
                "lower_bounds kv: [",
            ),
            (
                "lower_bounds",
                V::Map([("x".to_owned(), V::Bytes(vec![1]))].into()),
                "lower_bounds[x]: field id not an int: ",
            ),
            (
                "lower_bounds",
                V::Map([("1".to_owned(), V::Long(1))].into()),
                "lower_bounds[1]: Long(1)",
            ),
            (
                "split_offsets",
                present(V::Array(vec![V::Double(1.0)])),
                "split_offsets item: Double(1.0)",
            ),
            (
                "split_offsets",
                present(V::Array(vec![V::Long(i64::MAX)])),
                "split_offsets item 9223372036854775807: ",
            ),
            (
                "split_offsets",
                present(V::Double(1.0)),
                "split_offsets: Double(1.0)",
            ),
            ("equality_ids", V::Double(1.0), "equality_ids: Some("),
            ("key_metadata", V::Long(1), "key_metadata: Some("),
            ("key_metadata", present(V::Long(1)), "key_metadata: Long(1)"),
        ] {
            let got = decode_refusal(&entry_with(V::Int(1), V::Long(7), vec![(field, value)]));
            assert!(got.starts_with(said), "{field}: {got}");
        }
    }

    /// The other forms of those fields that the decoder accepts.
    #[test]
    fn an_entry_accepts_each_form_its_writers_use() {
        use apache_avro::types::Value as V;

        let parsed = manifest_entry_from_value(
            &entry_with(
                V::Int(2),
                present(V::Int(5)),
                vec![
                    (
                        "value_counts",
                        present(V::Array(vec![kv_pair(V::Int(1), V::Long(2))])),
                    ),
                    (
                        "null_value_counts",
                        V::Map([("4".to_owned(), V::Long(0))].into()),
                    ),
                    (
                        "lower_bounds",
                        V::Map([("3".to_owned(), V::Bytes(vec![9]))].into()),
                    ),
                    (
                        "upper_bounds",
                        V::Array(vec![kv_pair(V::Int(3), V::Bytes(vec![8]))]),
                    ),
                    (
                        "split_offsets",
                        present(V::Array(vec![V::Int(4), V::Long(8)])),
                    ),
                    ("equality_ids", V::Long(2)),
                    ("sort_order_id", V::Int(6)),
                    ("key_metadata", present(V::Bytes(vec![1]))),
                ],
            ),
            None,
            None,
        )
        .unwrap();
        assert!(matches!(parsed.status, ManifestEntryStatus::Deleted));
        assert_eq!(parsed.snapshot_id, 5);
        assert_eq!(
            (parsed.sequence_number, parsed.file_sequence_number),
            (None, None)
        );
        let file = parsed.data_file;
        assert_eq!(file.value_counts.into_iter().collect::<Vec<_>>(), [(1, 2)]);
        assert_eq!(
            file.null_value_counts.into_iter().collect::<Vec<_>>(),
            [(4, 0)]
        );
        assert_eq!(
            file.lower_bounds.into_iter().collect::<Vec<_>>(),
            [(3, vec![9])]
        );
        assert_eq!(
            file.upper_bounds.into_iter().collect::<Vec<_>>(),
            [(3, vec![8])]
        );
        assert_eq!(file.split_offsets, Some(vec![4, 8]));
        assert_eq!(file.equality_ids, Some(vec![2]));
        assert_eq!(file.sort_order_id, Some(6));
        assert_eq!(file.key_metadata, Some(vec![1]));
        let inherited =
            manifest_entry_from_value(&entry_with(V::Int(0), V::Null, vec![]), Some(11), None)
                .unwrap();
        assert!(matches!(inherited.status, ManifestEntryStatus::Existing));
        assert_eq!(inherited.snapshot_id, 11);
    }

    /// A manifest read for a replacement holds data files and names the
    /// spec of its list entry in its header; one written for another spec is
    /// a conflict.
    #[cfg(feature = "host-integration")]
    #[test]
    fn a_replacement_manifest_header_must_agree_with_its_list_entry() {
        let schema: anvai_io_contracts::metadata::Schema =
            serde_json::from_value(serde_json::json!({
                "type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                ]
            }))
            .unwrap();
        let file = encode::NewDataFile {
            file_path: "s3://bucket/t/d.parquet".into(),
            record_count: 2,
            file_size_in_bytes: 9,
            ..Default::default()
        };
        let written = |spec_id| {
            encode::build_manifest_bytes_with_header(
                std::slice::from_ref(&file),
                &[],
                7,
                3,
                Some(encode::ManifestHeader {
                    schema: &schema,
                    spec_id,
                }),
            )
            .unwrap()
        };
        let list_entry = ManifestListEntry {
            manifest_path: "s3://bucket/t/m.avro".into(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 7,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(2),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(3),
            min_sequence_number: Some(3),
        };
        let partition_spec = PartitionSpec {
            spec_id: 0,
            fields: vec![],
        };
        let read = |bytes: &[u8]| {
            parse_manifest_impl(
                bytes,
                Some(FormatVersion::V2),
                Some(ManifestContext {
                    list_entry: &list_entry,
                    partition_spec: &partition_spec,
                    scoped: false,
                    replacement: true,
                }),
            )
        };
        let (entries, _) = read(&written(0)).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].data_file.file_path, "s3://bucket/t/d.parquet");
        assert!(matches!(
            read(&written(1)),
            Err(StorageError::Conflict(said)) if said == "inconsistent replacement manifest header"
        ));
    }

    /// TDD anchor (M1 slice 5): an Avro file written with the Iceberg
    /// manifest-list schema parses into `ManifestListEntry` records. The
    /// fixture is written with the same schema the spec mandates (v2 shape:
    /// sequence numbers present).
    #[test]
    fn parses_manifest_list_avro() {
        use apache_avro::{Schema as AvroSchema, Writer};

        let schema = AvroSchema::parse_str(MANIFEST_LIST_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut record = apache_avro::types::Record::new(&schema).unwrap();
        record.put("manifest_path", "s3://warehouse/analytics/events/mn1.avro");
        record.put("manifest_length", 8221i64);
        record.put("partition_spec_id", 0i32);
        record.put("added_snapshot_id", 3_051_729_675_574_597_005i64);
        record.put("added_files_count", Some(3i64));
        record.put("existing_files_count", Some(1i64));
        record.put("deleted_files_count", Some(0i64));
        record.put("added_rows_count", Some(100i64));
        record.put("existing_rows_count", Some(5i64));
        record.put("deleted_rows_count", Some(0i64));
        record.put("partitions", None::<apache_avro::types::Value>);
        record.put("key_metadata", None::<apache_avro::types::Value>);
        writer.append(record).unwrap();
        let avro_bytes = writer.into_inner().unwrap();

        let entries = parse_manifest_list(&avro_bytes).expect("parse manifest list");
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.manifest_path, "s3://warehouse/analytics/events/mn1.avro");
        assert_eq!(e.manifest_length, 8221);
        assert_eq!(e.partition_spec_id, 0);
        assert_eq!(e.added_snapshot_id, 3_051_729_675_574_597_005);
        assert_eq!(e.added_files_count, Some(3));
        assert_eq!(e.added_rows_count, Some(100));
    }

    #[test]
    fn manifest_list_admits_historical_headers_and_rejects_unknown_or_newer_versions() {
        use apache_avro::{types::Record, Writer};

        let schema = AvroSchema::parse_str(MANIFEST_LIST_SCHEMA_V2).unwrap();
        for (header, v2_ok, v3_ok) in [
            (None, true, true),
            (Some(&b"2"[..]), true, true),
            (Some(&b"3"[..]), false, true),
            (Some(&b"4"[..]), false, false),
            (Some(&b""[..]), false, false),
        ] {
            let mut writer = Writer::new(&schema, Vec::new());
            if let Some(header) = header {
                writer
                    .add_user_metadata("format-version".into(), header)
                    .unwrap();
            }
            let mut record = Record::new(&schema).unwrap();
            record.put("manifest_path", "s3://bucket/table/m.avro");
            record.put("manifest_length", 11_i64);
            record.put("partition_spec_id", 0_i32);
            record.put("added_snapshot_id", 7_i64);
            writer.append(record).unwrap();
            let bytes = writer.into_inner().unwrap();
            for scoped in [false, true] {
                for (table, ok) in [(FormatVersion::V2, v2_ok), (FormatVersion::V3, v3_ok)] {
                    let result = ManifestReadProfile::new(table, scoped).list(&bytes);
                    if ok {
                        assert_eq!(result.unwrap()[0].added_snapshot_id, 7);
                    } else {
                        assert!(
                            matches!(result, Err(StorageError::Decode(message)) if message.contains("manifest format-version"))
                        );
                    }
                }
            }
        }
    }

    /// One data file with counts and bounds for the fields 1 and 2.
    fn events_data_file() -> apache_avro::types::Value {
        use apache_avro::types::Value;
        let map = |pairs: &[(&str, i64)]| {
            Value::Array(
                pairs
                    .iter()
                    .map(|(k, v)| {
                        Value::Record(vec![
                            ("key".into(), Value::Int(k.parse::<i32>().unwrap())),
                            ("value".into(), Value::Long(*v)),
                        ])
                    })
                    .collect(),
            )
        };
        let bmap = |pairs: &[(&str, u8)]| {
            Value::Array(
                pairs
                    .iter()
                    .map(|(k, v)| {
                        Value::Record(vec![
                            ("key".into(), Value::Int(k.parse::<i32>().unwrap())),
                            ("value".into(), Value::Bytes(vec![*v])),
                        ])
                    })
                    .collect(),
            )
        };
        Value::Record(vec![
            ("content".into(), Value::Int(0)), // DATA
            (
                "file_path".into(),
                Value::String("s3://warehouse/analytics/events/data/00001.parquet".into()),
            ),
            ("file_format".into(), Value::String("parquet".into())),
            (
                "partition".into(),
                Value::Union(1, Box::new(Value::Record(vec![]))),
            ),
            ("record_count".into(), Value::Long(100)),
            ("file_size_in_bytes".into(), Value::Long(5_242_880)),
            (
                "column_sizes".into(),
                Value::Union(1, Box::new(map(&[("1", 1024), ("2", 2048)]))),
            ),
            (
                "value_counts".into(),
                Value::Union(1, Box::new(map(&[("1", 100), ("2", 97)]))),
            ),
            (
                "null_value_counts".into(),
                Value::Union(1, Box::new(map(&[("2", 3)]))),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(map(&[]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(1, Box::new(bmap(&[("1", 1)]))),
            ),
            (
                "upper_bounds".into(),
                Value::Union(1, Box::new(bmap(&[("1", 64)]))),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ])
    }

    /// TDD anchor (M1 slice 6): a manifest Avro (embedded writer schema,
    /// per-table partition struct) parses into `ManifestEntry` records with
    /// data-file stats — the inputs to scan planning (doc 06 §2).
    #[test]
    fn parses_manifest_avro_entries() {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());

        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1)); // ADDED
        entry.put("snapshot_id", Value::Long(3_051_729_675_574_597_005));
        entry.put(
            "sequence_number",
            Value::Union(1, Box::new(Value::Long(34))),
        );
        entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(2))),
        );

        entry.put("data_file", events_data_file());

        writer.append(entry).unwrap();
        let avro_bytes = writer.into_inner().unwrap();

        let entries = parse_manifest(&avro_bytes).expect("parse manifest");
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.status, ManifestEntryStatus::Added);
        assert_eq!(e.snapshot_id, 3_051_729_675_574_597_005);
        assert_eq!(e.sequence_number, Some(34));
        assert_eq!(e.data_file.content, DataContent::Data);
        assert_eq!(
            e.data_file.file_path,
            "s3://warehouse/analytics/events/data/00001.parquet"
        );
        assert_eq!(e.data_file.record_count, 100);
        assert_eq!(e.data_file.file_size_in_bytes, 5_242_880);
        assert_eq!(e.data_file.column_sizes.get(&1), Some(&1024));
        assert_eq!(e.data_file.null_value_counts.get(&2), Some(&3));
        assert_eq!(e.data_file.split_offsets, Some(vec![4]));
    }

    /// A data file with no partition value, metrics, key or offsets.
    fn bare_data_file() -> apache_avro::types::Value {
        use apache_avro::types::Value;
        Value::Record(vec![
            ("content".into(), Value::Int(0)),
            (
                "file_path".into(),
                Value::String("file:///t/a.parquet".into()),
            ),
            ("file_format".into(), Value::String("parquet".into())),
            (
                "partition".into(),
                Value::Union(1, Box::new(Value::Record(vec![]))),
            ),
            ("record_count".into(), Value::Long(1)),
            ("file_size_in_bytes".into(), Value::Long(64)),
            (
                "column_sizes".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "value_counts".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "null_value_counts".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "lower_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "upper_bounds".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ])
    }

    /// A v1 manifest has no container fallback for a null `snapshot_id`.
    fn assert_v1_requires_explicit_snapshot_ids(
        schema_str: &str,
        list_entry: ManifestListEntry,
        partition_spec: &PartitionSpec,
    ) {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};

        // V1 requires explicit IDs. The legacy reader also rejects the null
        // here because this container has no added-snapshot-id metadata.
        let schema2 = AvroSchema::parse_str(schema_str).unwrap();
        let mut writer2 = Writer::new(&schema2, Vec::new());
        writer2
            .add_user_metadata("format-version".into(), b"1")
            .unwrap();
        let mut entry2 = Record::new(&schema2).unwrap();
        entry2.put("status", Value::Int(1));
        entry2.put("snapshot_id", Value::Union(0, Box::new(Value::Null)));
        entry2.put("sequence_number", Value::Union(0, Box::new(Value::Null)));
        entry2.put(
            "file_sequence_number",
            Value::Union(0, Box::new(Value::Null)),
        );
        entry2.put("data_file", bare_data_file());
        writer2.append(entry2).unwrap();
        let avro_bytes = writer2.into_inner().unwrap();
        let err = parse_manifest(&avro_bytes).unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(_)),
            "null snapshot_id with no added-snapshot-id metadata must be a loud decode error: {err}"
        );
        // Isolate the missing snapshot ID from the v1 sequence check.
        let v1_list_entry = ManifestListEntry {
            sequence_number: Some(0),
            min_sequence_number: Some(0),
            ..list_entry
        };
        let err = ManifestReadProfile::new(FormatVersion::V3, true)
            .entries(&avro_bytes, &v1_list_entry, partition_spec)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Decode(message) if message.contains("snapshot_id is null"))
        );
    }

    /// 13-review #5: manifest entries written with a NULL `snapshot_id` are
    /// valid when the enclosing manifest supplies `added-snapshot-id` in
    /// its Avro container metadata (older writers omit the entry-level
    /// ID). The reader must inherit it; a null with NO metadata to
    /// inherit from is a loud decode error, never a silent 0.
    #[test]
    fn null_entry_snapshot_id_inherits_manifest_added_snapshot() {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};

        // writer schema mirroring older writers: nullable snapshot_id
        let schema_str = MANIFEST_ENTRY_SCHEMA_V2.replace(
            r#"{"name": "snapshot_id", "type": "long", "default": -1}"#,
            r#"{"name": "snapshot_id", "type": ["null", "long"], "default": null}"#,
        );
        assert_ne!(
            schema_str, MANIFEST_ENTRY_SCHEMA_V2,
            "schema replacement applied"
        );
        let schema = AvroSchema::parse_str(&schema_str).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .add_user_metadata("added-snapshot-id".to_string(), b"77")
            .unwrap();

        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1));
        entry.put("snapshot_id", Value::Union(0, Box::new(Value::Null)));
        entry.put("sequence_number", Value::Union(0, Box::new(Value::Null)));
        entry.put(
            "file_sequence_number",
            Value::Union(0, Box::new(Value::Null)),
        );
        entry.put("data_file", bare_data_file());
        writer.append(entry).unwrap();
        let avro_bytes = writer.into_inner().unwrap();

        let entries = parse_manifest(&avro_bytes).expect("parse manifest with null snapshot_id");
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].snapshot_id, 77,
            "null entry snapshot_id inherits added-snapshot-id container metadata"
        );
        let list_entry = ManifestListEntry {
            manifest_path: "file:///t/manifest.avro".into(),
            manifest_length: i64::try_from(avro_bytes.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 11,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(3),
            min_sequence_number: Some(3),
        };
        let partition_spec = PartitionSpec {
            spec_id: 0,
            fields: vec![],
        };
        assert_eq!(
            ManifestReadProfile::new(FormatVersion::V3, true)
                .entries(&avro_bytes, &list_entry, &partition_spec)
                .unwrap()
                .0[0]
                .snapshot_id,
            11
        );

        assert_eq!(
            ManifestReadProfile::new(FormatVersion::V2, false)
                .entries(&avro_bytes, &list_entry, &partition_spec)
                .unwrap()
                .0[0]
                .snapshot_id,
            11
        );

        assert_v1_requires_explicit_snapshot_ids(&schema_str, list_entry, &partition_spec);
    }

    /// Interop regression (slice 12): `PyIceberg` 0.12 writes manifest-list
    /// counts as Avro INT in some versions; the reader must accept both
    /// INT and LONG per Avro promotion rules (spec says long, real writers
    /// vary — be liberal in what you accept for counts).
    #[test]
    fn parses_int_typed_counts_from_pyiceberg() {
        use apache_avro::types::Record;
        use apache_avro::Writer;
        // counts declared as int in the writer schema (pyiceberg shape)
        let schema_str = MANIFEST_LIST_SCHEMA_V2
            .replace(
                "\"added_files_count\", \"type\": [\"null\", \"long\"]",
                "\"added_files_count\", \"type\": [\"null\", \"int\"]",
            )
            .replace(
                "\"added_rows_count\", \"type\": [\"null\", \"long\"]",
                "\"added_rows_count\", \"type\": [\"null\", \"int\"]",
            );
        let schema = AvroSchema::parse_str(&schema_str).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut rec = Record::new(&schema).unwrap();
        rec.put("manifest_path", "s3://warehouse/t/mn.avro");
        rec.put("manifest_length", 8221i64);
        rec.put("partition_spec_id", 0i32);
        rec.put("added_snapshot_id", 42i64);
        rec.put("added_files_count", Some(1i32));
        rec.put("added_rows_count", Some(100i32));
        rec.put("sequence_number", Some(1i64));
        writer.append(rec).unwrap();

        let entries = parse_manifest_list(&writer.into_inner().unwrap()).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].added_files_count, Some(1));
        assert_eq!(entries[0].added_rows_count, Some(100));
    }
    /// A data file whose every metric holds one pair for field 1.
    fn data_file_with_one_metric_each() -> apache_avro::types::Value {
        use apache_avro::types::Value;
        Value::Record(vec![
            ("content".into(), Value::Int(0)),
            ("file_path".into(), Value::String("p".into())),
            ("file_format".into(), Value::String("parquet".into())),
            (
                "partition".into(),
                Value::Union(1, Box::new(Value::Record(vec![]))),
            ),
            ("record_count".into(), Value::Long(100)),
            ("file_size_in_bytes".into(), Value::Long(1)),
            (
                "column_sizes".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Long(1024)),
                    ])])),
                ),
            ),
            (
                "value_counts".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Long(100)),
                    ])])),
                ),
            ),
            (
                "null_value_counts".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Long(0)),
                    ])])),
                ),
            ),
            (
                "nan_value_counts".into(),
                Value::Union(1, Box::new(Value::Array(vec![]))),
            ),
            (
                "lower_bounds".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Bytes(vec![1])),
                    ])])),
                ),
            ),
            (
                "upper_bounds".into(),
                Value::Union(
                    1,
                    Box::new(Value::Array(vec![Value::Record(vec![
                        ("key".into(), Value::Int(1)),
                        ("value".into(), Value::Bytes(vec![2])),
                    ])])),
                ),
            ),
            (
                "key_metadata".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".into(),
                Value::Union(1, Box::new(Value::Array(vec![Value::Int(4)]))),
            ),
            (
                "equality_ids".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "sort_order_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ])
    }
    #[test]
    fn debug_union_decode() {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema as AvroSchema, Writer};
        let schema = AvroSchema::parse_str(MANIFEST_ENTRY_SCHEMA_V2).unwrap();
        let mut writer = Writer::new(&schema, Vec::new());
        let mut entry = Record::new(&schema).unwrap();
        entry.put("status", Value::Int(1));
        entry.put("snapshot_id", Value::Long(42));
        entry.put(
            "sequence_number",
            Value::Union(1, Box::new(Value::Long(34))),
        );
        entry.put(
            "file_sequence_number",
            Value::Union(1, Box::new(Value::Long(2))),
        );
        entry.put("data_file", data_file_with_one_metric_each());
        writer.append(entry).unwrap();
        let bytes = writer.into_inner().unwrap();
        let entries = parse_manifest(&bytes).unwrap();
        println!("DEBUG entry: {:?}", entries[0].data_file.column_sizes);
        assert_eq!(entries[0].data_file.column_sizes.get(&1), Some(&1024));
    }
}
