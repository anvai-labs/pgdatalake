//! Table-wide column statistics composed from Iceberg manifest metrics.
//!
//! Every data file's manifest entry carries, per column, the value count,
//! null count, and lower and upper bounds (Iceberg spec, Manifest Files).
//! The reader loads those entries to plan a scan, so composing them into
//! table-wide statistics costs no data I/O. This is the source the planner
//! statistics provider reads (spec 19, planner statistics sources).
//!
//! Guarantees:
//! - bounds are composed only over files reporting BOTH bounds, and the
//!   coverage counters let the caller tell a complete bound from a partial
//!   one (a partial bound is an estimate, never a pruning fact);
//! - strings, uuids, fixed and binary bounds are never decoded: writers may
//!   truncate them, so an upper bound is not an upper bound; boolean bounds
//!   are not decoded either (they say no more than the type's two values);
//! - the 4-byte promotion is accepted on `timestamptz` fields as it is on
//!   `timestamp` ones, although the spec's bounds inference disallows it
//!   there: tolerance of input a conforming writer cannot produce.
//! - a bound written for a narrower type is promoted by its byte length
//!   (Iceberg spec, Schema Evolution: a 4-byte bound on a `long` field was
//!   an `int`, on `timestamp` a `date`, on `double` a `float`).

use std::cmp::Ordering;

use crate::catalog::metadata::IcebergType;
use crate::catalog::metadata::Schema;
use crate::manifest::DataFile;

const MICROS_PER_DAY: i128 = 86_400 * 1_000_000;
const NANOS_PER_DAY: i128 = 86_400 * 1_000_000_000;

/// A decoded bound, comparable across the files of one field.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StatVal {
    /// Exact values: ints, dates (days), times (micros), timestamps (micros
    /// or nanos, by field type) and decimal unscaled values.
    Int(i128),
    F32(f32),
    F64(f64),
}

impl StatVal {
    /// Order two decoded bounds of one field. Floats compare as `f64`
    /// (non-finite bounds are never decoded, so this is total for real
    /// values). A field decodes every bound to one variant, so the mixed
    /// arms are written out only to keep the ordering symmetric.
    fn cmp_same_field(&self, other: &StatVal) -> Ordering {
        match (self, other) {
            (StatVal::Int(a), StatVal::Int(b)) => a.cmp(b),
            (StatVal::F32(a), StatVal::F32(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (StatVal::F64(a), StatVal::F64(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (StatVal::F32(a), StatVal::F64(b)) => {
                f64::from(*a).partial_cmp(b).unwrap_or(Ordering::Equal)
            }
            (StatVal::F64(a), StatVal::F32(b)) => {
                a.partial_cmp(&f64::from(*b)).unwrap_or(Ordering::Equal)
            }
            _ => Ordering::Equal,
        }
    }
}

/// Decode an Iceberg integer metric using the current field type. A long
/// can still have four-byte signed bounds from before an int-to-long promotion.
pub(crate) fn decode_integer_bound(bytes: &[u8], ty: &IcebergType) -> Option<i64> {
    match (ty, bytes.len()) {
        (IcebergType::Int | IcebergType::Long, 4) => {
            Some(i64::from(i32::from_le_bytes(bytes.try_into().ok()?)))
        }
        (IcebergType::Long, 8) => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        _ => None,
    }
}

/// Read `width` little-endian bytes as a signed value (two's complement).
fn le_signed(bytes: &[u8], width: usize) -> Option<i128> {
    if bytes.len() != width {
        return None;
    }
    let mut value: i128 = 0;
    for (i, byte) in bytes.iter().enumerate() {
        value |= i128::from(*byte) << (8 * i);
    }
    let sign = 1i128 << (8 * width - 1);
    if value & sign != 0 {
        value -= sign << 1;
    }
    Some(value)
}

/// Read a big-endian minimal-length two's-complement value (Iceberg
/// decimal bounds, spec Appendix D). Padded values, as in the fixed bytes of a
/// Parquet file, read the same.
pub(crate) fn be_signed(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let mut value: i128 = -i128::from(bytes[0] >> 7);
    for byte in bytes {
        value = (value << 8) | i128::from(*byte);
    }
    Some(value)
}

/// Decode one bound for a field of type `ty`. `None` for a bound this
/// code does not interpret, a wrong length, or a non-finite float bound.
pub fn decode_stat_bound(bytes: &[u8], ty: &IcebergType) -> Option<StatVal> {
    match ty {
        IcebergType::Int | IcebergType::Long => {
            decode_integer_bound(bytes, ty).map(|value| StatVal::Int(i128::from(value)))
        }
        IcebergType::Date => le_signed(bytes, 4).map(StatVal::Int),
        IcebergType::Time => le_signed(bytes, 8).map(StatVal::Int),
        IcebergType::Timestamp | IcebergType::Timestamptz => match bytes.len() {
            8 => le_signed(bytes, 8).map(StatVal::Int),
            4 => le_signed(bytes, 4).map(|days| StatVal::Int(days * MICROS_PER_DAY)),
            _ => None,
        },
        IcebergType::TimestampNanos | IcebergType::TimestamptzNanos => match bytes.len() {
            8 => le_signed(bytes, 8).map(StatVal::Int),
            4 => le_signed(bytes, 4).map(|days| StatVal::Int(days * NANOS_PER_DAY)),
            _ => None,
        },
        IcebergType::Float => match bytes.len() {
            4 => <[u8; 4]>::try_from(bytes)
                .ok()
                .map(f32::from_le_bytes)
                .filter(|value| value.is_finite())
                .map(StatVal::F32),
            _ => None,
        },
        IcebergType::Double => match bytes.len() {
            8 => <[u8; 8]>::try_from(bytes)
                .ok()
                .map(f64::from_le_bytes)
                .filter(|value| value.is_finite())
                .map(StatVal::F64),
            4 => <[u8; 4]>::try_from(bytes)
                .ok()
                .map(f32::from_le_bytes)
                .filter(|value| value.is_finite())
                .map(|value| StatVal::F64(f64::from(value))),
            _ => None,
        },
        IcebergType::Decimal { .. } => be_signed(bytes).map(StatVal::Int),
        _ => None,
    }
}

/// Table-wide statistics of one field, composed over the planned data files.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ComposedColumnStat {
    /// Summed null counts (files that did not report them contribute 0).
    pub nulls: i64,
    /// Summed value counts (files that did not report them contribute 0).
    pub values: i64,
    /// Any file reported either bound.
    pub has_bounds: bool,
    /// Every file reported `value_counts` for the field; with no file at
    /// all that holds vacuously, as it did for the first accessor.
    pub covered: bool,
    pub files: u64,
    pub files_with_counts: u64,
    pub files_with_null_counts: u64,
    /// Files reporting both bounds, each decodable for the field's type.
    pub files_with_bounds: u64,
    /// Minimum over the files with bounds (`None` when there are none).
    pub lower: Option<StatVal>,
    /// Maximum over the files with bounds (`None` when there are none).
    pub upper: Option<StatVal>,
}

/// Compose the manifest metrics of one field over `files`.
pub fn compose_column_stat<'a>(
    files: impl IntoIterator<Item = &'a DataFile>,
    field_id: i64,
    ty: &IcebergType,
) -> ComposedColumnStat {
    let mut stat = ComposedColumnStat::default();
    let mut all_with_counts = true;
    for data_file in files {
        stat.files += 1;
        if let Some(values) = data_file.value_counts.get(&field_id) {
            stat.files_with_counts += 1;
            stat.values = stat.values.saturating_add(*values);
        } else {
            all_with_counts = false;
        }
        if let Some(nulls) = data_file.null_value_counts.get(&field_id) {
            stat.files_with_null_counts += 1;
            stat.nulls = stat.nulls.saturating_add(*nulls);
        }
        let lower = data_file.lower_bounds.get(&field_id);
        let upper = data_file.upper_bounds.get(&field_id);
        if lower.is_some() || upper.is_some() {
            stat.has_bounds = true;
        }
        if let (Some(lower), Some(upper)) = (lower, upper) {
            if let (Some(lower), Some(upper)) =
                (decode_stat_bound(lower, ty), decode_stat_bound(upper, ty))
            {
                stat.files_with_bounds += 1;
                // A file whose bounds are inverted still has to be contained
                // by the table-wide range, so each file contributes the range
                // between its two bounds whichever way round they are.
                let (file_lower, file_upper) = if lower.cmp_same_field(&upper) == Ordering::Greater
                {
                    (upper, lower)
                } else {
                    (lower, upper)
                };
                if stat
                    .lower
                    .is_none_or(|current| file_lower.cmp_same_field(&current) == Ordering::Less)
                {
                    stat.lower = Some(file_lower);
                }
                if stat
                    .upper
                    .is_none_or(|current| file_upper.cmp_same_field(&current) == Ordering::Greater)
                {
                    stat.upper = Some(file_upper);
                }
            }
        }
    }
    stat.covered = all_with_counts;
    stat
}

/// What the manifests prove about the integer values of one field, over
/// files without deletes. Unlike [`ComposedColumnStat`], nothing here is an
/// estimate.
#[cfg(any(test, feature = "host-integration"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExactRange {
    /// Some file leaves its smallest or largest value open.
    Unknown,
    /// No file holds a value: every row is NULL, or there is no row.
    Empty,
    Between(i64, i64),
}

#[cfg(any(test, feature = "host-integration"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExactColumn {
    pub rows: i64,
    pub nonnull: i64,
    pub range: ExactRange,
}

/// Iceberg metrics use one ID namespace at every depth. A nested name
/// belongs to its parent, so it never aliases a top-level name by itself.
pub(crate) fn visit_nested_ids(ty: &IcebergType, visit: &mut impl FnMut(i64)) {
    match ty {
        IcebergType::Struct(fields) => {
            for field in fields {
                visit(field.id);
                visit_nested_ids(&field.r#type, visit);
            }
        }
        IcebergType::List(list) => {
            visit(list.element_id);
            visit_nested_ids(&list.element, visit);
        }
        IcebergType::Map(map) => {
            visit(map.key_id);
            visit_nested_ids(&map.key, visit);
            visit(map.value_id);
            visit_nested_ids(&map.value, visit);
        }
        _ => {}
    }
}

/// Current field IDs, in order, that a schema history leaves in doubt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FieldConflicts {
    /// The name changed, or it is in `reused`.
    pub all: Box<[i64]>,
    /// Another field had the name, or a schema uses the name or ID twice. A
    /// file without IDs can give another field's values under this name.
    pub reused: Box<[i64]>,
}

/// Compare the names and IDs of the current fields with the whole history.
/// No proof is available without the current schema in the history, or where
/// schemas are missing. Iceberg numbers them from 0 and can remove unused ones
/// while files of theirs live on. One missing after the last cannot be seen.
///
/// Manifest metrics use IDs. An unscoped scan reads by name and can see
/// another field's values in a file without IDs. Index just the current
/// fields while walking history once, keeping only conflicts for workers.
pub(crate) fn field_conflicts(current: &Schema, retained: &[Schema]) -> Option<FieldConflicts> {
    use std::collections::{BTreeSet, HashMap};

    let mut ids: Vec<_> = retained.iter().map(|schema| schema.schema_id).collect();
    ids.sort_unstable();
    if !ids.into_iter().eq((0..).take(retained.len())) || !retained.contains(current) {
        return None;
    }
    let fields = &current.fields;
    let mut by_name = HashMap::with_capacity(fields.len());
    let mut by_id = HashMap::with_capacity(fields.len());
    let mut renamed = BTreeSet::new();
    let mut reused = BTreeSet::new();
    for field in fields {
        if let Some(previous) = by_name.insert(&field.name, field.id) {
            reused.extend([previous, field.id]);
        }
        if by_id.insert(field.id, &field.name).is_some() {
            reused.insert(field.id);
        }
    }
    let mut seen = std::collections::HashSet::new();
    for schema in retained {
        seen.clear();
        for other in &schema.fields {
            if let Some(&name) = by_id.get(&other.id) {
                if name != &other.name {
                    renamed.insert(other.id);
                }
                if !seen.insert(other.id) {
                    reused.insert(other.id);
                }
            }
            visit_nested_ids(&other.r#type, &mut |id| {
                if by_id.contains_key(&id) {
                    reused.insert(id);
                }
            });
            if let Some(&id) = by_name.get(&other.name).filter(|&&id| id != other.id) {
                reused.insert(id);
            }
        }
    }
    Some(FieldConflicts {
        all: renamed.union(&reused).copied().collect(),
        reused: reused.into_iter().collect(),
    })
}

/// Prove the row count, the non-NULL count and the integer range of a field.
/// `None` when any file leaves its counts out or contradicts itself.
///
/// The Iceberg specification only asks a bound to enclose the values. Its own
/// engines answer MIN and MAX of integers from it, since a writer has no
/// reason to widen a fixed-width value; the host decides whether to rely on
/// that. A file without its counts, a missing or undecodable bound and an
/// inverted pair are never repaired here.
#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn exact_column<'a>(
    files: impl IntoIterator<Item = &'a DataFile>,
    field_id: i64,
    ty: &IcebergType,
) -> Option<ExactColumn> {
    let mut exact = ExactColumn {
        rows: 0,
        nonnull: 0,
        range: ExactRange::Empty,
    };
    for file in files {
        let values = *file.value_counts.get(&field_id)?;
        let nulls = *file.null_value_counts.get(&field_id)?;
        if values != file.record_count || nulls < 0 || nulls > values {
            return None;
        }
        exact.rows = exact.rows.checked_add(values)?;
        exact.nonnull = exact.nonnull.checked_add(values - nulls)?;
        if values == nulls {
            continue;
        }
        let bound = |bounds: &std::collections::BTreeMap<i64, Vec<u8>>| {
            decode_integer_bound(bounds.get(&field_id)?, ty)
        };
        exact.range = match (
            exact.range,
            bound(&file.lower_bounds),
            bound(&file.upper_bounds),
        ) {
            (ExactRange::Empty, Some(lower), Some(upper)) if lower <= upper => {
                ExactRange::Between(lower, upper)
            }
            (ExactRange::Between(low, high), Some(lower), Some(upper)) if lower <= upper => {
                ExactRange::Between(low.min(lower), high.max(upper))
            }
            _ => ExactRange::Unknown,
        };
    }
    Some(exact)
}

/// Numeric type code reported to the C side.
///
/// The variant names are `SCREAMING_SNAKE_CASE` because cbindgen exports
/// them as C enumerators, which share one namespace with PostgreSQL core:
/// `Float`, `Boolean` and `String` are already taken by `nodes/value.h`.
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum PgDatalakeStatType {
    PG_DATALAKE_STAT_TYPE_UNSUPPORTED = 0,
    PG_DATALAKE_STAT_TYPE_INT = 1,
    PG_DATALAKE_STAT_TYPE_LONG = 2,
    PG_DATALAKE_STAT_TYPE_FLOAT = 3,
    PG_DATALAKE_STAT_TYPE_DOUBLE = 4,
    PG_DATALAKE_STAT_TYPE_DATE = 5,
    PG_DATALAKE_STAT_TYPE_TIME = 6,
    PG_DATALAKE_STAT_TYPE_TIMESTAMP = 7,
    PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ = 8,
    PG_DATALAKE_STAT_TYPE_TIMESTAMP_NANOS = 9,
    PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ_NANOS = 10,
    PG_DATALAKE_STAT_TYPE_DECIMAL = 11,
    PG_DATALAKE_STAT_TYPE_BOOLEAN = 12,
    PG_DATALAKE_STAT_TYPE_STRING = 13,
}

/// The type code and decimal precision/scale of an Iceberg field type.
#[must_use]
pub fn stat_type(ty: &IcebergType) -> (PgDatalakeStatType, u32, u32) {
    match ty {
        IcebergType::Int => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_INT, 0, 0),
        IcebergType::Long => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_LONG, 0, 0),
        IcebergType::Float => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_FLOAT, 0, 0),
        IcebergType::Double => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_DOUBLE, 0, 0),
        IcebergType::Date => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_DATE, 0, 0),
        IcebergType::Time => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_TIME, 0, 0),
        IcebergType::Timestamp => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_TIMESTAMP, 0, 0),
        IcebergType::Timestamptz => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ, 0, 0),
        IcebergType::TimestampNanos => (
            PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_TIMESTAMP_NANOS,
            0,
            0,
        ),
        IcebergType::TimestamptzNanos => (
            PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_TIMESTAMPTZ_NANOS,
            0,
            0,
        ),
        IcebergType::Decimal { precision, scale } => (
            PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_DECIMAL,
            *precision,
            *scale,
        ),
        IcebergType::Boolean => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_BOOLEAN, 0, 0),
        IcebergType::String => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_STRING, 0, 0),
        _ => (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_UNSUPPORTED, 0, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_float_bound_keeps_its_sign_and_bits() {
        for value in [-1.5_f32, -0.0, f32::MIN, -f32::MIN_POSITIVE, f32::MAX, 0.1] {
            let bytes = value.to_le_bytes();
            let Some(StatVal::F32(found)) = decode_stat_bound(&bytes, &IcebergType::Float) else {
                panic!("{value}");
            };
            assert_eq!(found.to_bits(), value.to_bits());
            let Some(StatVal::F64(found)) = decode_stat_bound(&bytes, &IcebergType::Double) else {
                panic!("{value}");
            };
            assert_eq!(found.to_bits(), f64::from(value).to_bits());
        }
        for value in [-2.25_f64, -0.0, f64::MIN, f64::MAX, 0.1] {
            let bytes = value.to_le_bytes();
            let Some(StatVal::F64(found)) = decode_stat_bound(&bytes, &IcebergType::Double) else {
                panic!("{value}");
            };
            assert_eq!(found.to_bits(), value.to_bits());
        }
    }
    use std::collections::BTreeMap;

    fn file(record_count: i64, lower: Option<Vec<u8>>, upper: Option<Vec<u8>>) -> DataFile {
        DataFile {
            content: crate::manifest::DataContent::Data,
            file_path: String::new(),
            file_format: "PARQUET".into(),
            partition: None,
            record_count,
            file_size_in_bytes: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            column_sizes: BTreeMap::default(),
            value_counts: [(7, record_count)].into_iter().collect(),
            null_value_counts: [(7, 1)].into_iter().collect(),
            nan_value_counts: BTreeMap::default(),
            lower_bounds: lower.map(|b| (7, b)).into_iter().collect(),
            upper_bounds: upper.map(|b| (7, b)).into_iter().collect(),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
        }
    }

    fn int_bound(v: i32) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    fn le_i64(v: i64) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }

    #[test]
    fn a_renamed_field_or_a_reused_name_is_not_proved() {
        let schema = |id: i64, fields: &[(i64, &str)]| -> Schema {
            let fields: Vec<_> = fields
                .iter()
                .map(|(id, name)| {
                    serde_json::json!({"id": id, "name": name, "type": "long", "required": false})
                })
                .collect();
            serde_json::from_value(serde_json::json!({
                "type": "struct", "schema-id": id, "fields": fields
            }))
            .unwrap()
        };
        let current = schema(1, &[(1, "a"), (2, "b"), (4, "d")]);
        assert_eq!(field_conflicts(&current, &[]), None);
        assert_eq!(field_conflicts(&current, &[schema(0, &[(1, "a")])]), None);
        let conflicts = |old: Schema| {
            let found = field_conflicts(&current, &[old, current.clone()]).unwrap();
            (found.all.to_vec(), found.reused.to_vec())
        };
        // Added and dropped fields leave the others alone.
        assert_eq!(
            conflicts(schema(0, &[(1, "a"), (3, "c")])),
            (vec![], vec![])
        );
        // A rename alone keeps the name with one field. A reused name does not.
        assert_eq!(
            conflicts(schema(0, &[(1, "a"), (2, "z")])),
            (vec![2], vec![])
        );
        assert_eq!(
            conflicts(schema(0, &[(1, "a"), (3, "b")])),
            (vec![2], vec![2])
        );
        // An older schema that gives one ID to two names.
        assert_eq!(
            conflicts(schema(0, &[(1, "a"), (2, "z"), (2, "b")])),
            (vec![2], vec![2])
        );
        // Neither the first schema nor one between may be missing.
        assert_eq!(
            field_conflicts(&current, std::slice::from_ref(&current)),
            None
        );
        let gap = [schema(0, &[(1, "a")]), schema(2, &[(1, "a")])];
        assert_eq!(field_conflicts(&gap[1], &gap), None);
        assert!(field_conflicts(&gap[0], &gap[..1]).is_some());
        // Fields that share a name or an ID, without any other schema.
        for (fields, conflicts) in [
            (&[(3, "i"), (1, "i"), (2, "l")][..], &[1, 3][..]),
            (&[(1, "i"), (3, "i"), (2, "l"), (4, "i")], &[1, 3, 4]),
            (&[(3, "w"), (3, "i"), (2, "l")], &[3]),
            (&[(3, "w"), (1, "i"), (2, "l")], &[]),
        ] {
            let one = schema(0, fields);
            let got = field_conflicts(&one, std::slice::from_ref(&one)).unwrap();
            assert_eq!(
                (&got.all[..], &got.reused[..]),
                (conflicts, conflicts),
                "{fields:?}"
            );
        }
        // Two fields that changed names.
        assert_eq!(
            conflicts(schema(0, &[(1, "b"), (2, "a")])),
            (vec![1, 2], vec![1, 2])
        );
    }

    #[test]
    fn nested_ids_share_the_manifest_namespace_but_names_are_scoped() {
        let nested: Schema = serde_json::from_value(serde_json::json!({
            "type":"struct", "schema-id":0, "fields":[
                {"id":1, "name":"nest", "required":false, "type":{
                    "type":"map", "key-id":2, "key":"string", "value-id":3,
                    "value":{"type":"list", "element-id":4, "element":{
                        "type":"struct", "fields":[
                            {"id":5, "name":"i", "type":"int", "required":false}
                        ]
                    }}
                }}
            ]
        }))
        .unwrap();
        for id in 2..=6 {
            let current: Schema = serde_json::from_value(serde_json::json!({
                "type":"struct", "schema-id":1, "fields":[
                    {"id":id, "name":"i", "type":"int", "required":false},
                    {"id":7, "name":"safe", "type":"int", "required":false}
                ]
            }))
            .unwrap();
            let mut single = current.clone();
            single.schema_id = 0;
            single.fields.extend(nested.fields.clone());
            let proof = field_conflicts(&single, std::slice::from_ref(&single));
            assert_eq!(proof.unwrap().all.contains(&id), id != 6, "current ID {id}");
            let retained = [nested.clone(), current.clone()];
            let conflicts = field_conflicts(&current, &retained).unwrap();
            let expected = if id == 6 { vec![] } else { vec![id] };
            assert_eq!(&*conflicts.reused, expected, "historical ID {id}");
        }
    }

    #[test]
    fn exact_columns_need_every_file_to_prove_them() {
        let full = |rows, low: i64, high: i64| file(rows, Some(le_i64(low)), Some(le_i64(high)));
        let exact = |files: &[DataFile]| exact_column(files, 7, &IcebergType::Long);
        let known = |rows, nonnull, range| {
            Some(ExactColumn {
                rows,
                nonnull,
                range,
            })
        };
        // Each file holds one NULL.
        let first = full(4, -9, 5);
        let second = full(3, 2, i64::MAX);
        assert_eq!(exact(&[]), known(0, 0, ExactRange::Empty));
        assert_eq!(
            exact(&[first.clone(), second]),
            known(7, 5, ExactRange::Between(-9, i64::MAX))
        );
        // A file of NULLs alone has no bounds and changes no range.
        let nulls = file(1, None, None);
        assert_eq!(
            exact(std::slice::from_ref(&nulls)),
            known(1, 0, ExactRange::Empty)
        );
        for files in [
            [first.clone(), nulls.clone()],
            [nulls.clone(), first.clone()],
        ] {
            assert_eq!(exact(&files), known(5, 3, ExactRange::Between(-9, 5)));
        }
        // A bound from before an int-to-long promotion keeps its value.
        let promoted = file(2, Some(int_bound(-20)), Some(int_bound(1)));
        assert_eq!(
            exact(&[first.clone(), promoted]),
            known(6, 4, ExactRange::Between(-20, 5))
        );

        // A missing, short or inverted bound leaves the counts proved, and no
        // later file brings the range back.
        for open in [
            file(2, None, Some(le_i64(1))),
            file(2, Some(le_i64(1)), None),
            file(2, Some(vec![1]), Some(le_i64(1))),
            full(2, 5, 4),
        ] {
            for files in [
                [open.clone(), first.clone()],
                [first.clone(), open.clone()],
                [open.clone(), nulls.clone()],
            ] {
                let got = exact(&files).unwrap();
                assert_eq!(got.range, ExactRange::Unknown, "{files:?}");
            }
        }

        // Absent or contradictory counts prove nothing at all.
        let broken: [fn(&mut DataFile); 5] = [
            |f| f.value_counts.clear(),
            |f| f.null_value_counts.clear(),
            |f| f.record_count += 1,
            |f| *f.null_value_counts.get_mut(&7).unwrap() = -1,
            |f| *f.null_value_counts.get_mut(&7).unwrap() = 5,
        ];
        for (case, damage) in broken.into_iter().enumerate() {
            let mut bad = first.clone();
            damage(&mut bad);
            assert_eq!(exact(&[first.clone(), bad]), None, "case {case}");
        }
        assert_eq!(exact(&[full(i64::MAX, 1, 2), full(2, 1, 2)]), None);
    }

    #[test]
    fn decodes_int_and_long_with_promotion() {
        assert_eq!(
            decode_stat_bound(&int_bound(-5), &IcebergType::Int),
            Some(StatVal::Int(-5))
        );
        assert_eq!(
            decode_stat_bound(&int_bound(i32::MAX), &IcebergType::Int),
            Some(StatVal::Int(2_147_483_647))
        );
        assert_eq!(
            decode_stat_bound(&le_i64(-1), &IcebergType::Long),
            Some(StatVal::Int(-1))
        );
        // a 4-byte bound on a long field was written as an int
        assert_eq!(
            decode_stat_bound(&int_bound(300), &IcebergType::Long),
            Some(StatVal::Int(300))
        );
        // wrong lengths are refused, never guessed
        assert_eq!(
            decode_stat_bound(&int_bound(1)[..2], &IcebergType::Int),
            None
        );
        assert_eq!(decode_stat_bound(&le_i64(1), &IcebergType::Int), None);
        assert_eq!(
            decode_stat_bound(&int_bound(1), &IcebergType::Date),
            Some(StatVal::Int(1))
        );
        assert_eq!(
            decode_stat_bound(&le_i64(86_400_000_000), &IcebergType::Time),
            Some(StatVal::Int(86_400_000_000))
        );
    }

    #[test]
    fn decodes_timestamps_in_their_own_units() {
        let micros = 1_700_000_000_000_000i64;
        assert_eq!(
            decode_stat_bound(&le_i64(micros), &IcebergType::Timestamp),
            Some(StatVal::Int(i128::from(micros)))
        );
        assert_eq!(
            decode_stat_bound(&le_i64(micros), &IcebergType::Timestamptz),
            Some(StatVal::Int(i128::from(micros)))
        );
        assert_eq!(
            decode_stat_bound(&le_i64(micros), &IcebergType::TimestampNanos),
            Some(StatVal::Int(i128::from(micros)))
        );
        // A 4-byte bound on a timestamp field was written as a date: days,
        // promoted to the field's unit. The expected values are written out
        // (86,400 seconds in a day) so that a wrong factor fails here.
        assert_eq!(
            decode_stat_bound(&int_bound(19_000), &IcebergType::Timestamp),
            Some(StatVal::Int(1_641_600_000_000_000i128))
        );
        assert_eq!(
            decode_stat_bound(&int_bound(-2), &IcebergType::Timestamp),
            Some(StatVal::Int(-172_800_000_000i128))
        );
        assert_eq!(
            decode_stat_bound(&int_bound(19_000), &IcebergType::TimestamptzNanos),
            Some(StatVal::Int(1_641_600_000_000_000_000i128))
        );
    }

    #[test]
    fn decodes_floats_with_promotion_and_refuses_the_non_finite() {
        let f = 1.5f32;
        assert_eq!(
            decode_stat_bound(&f.to_le_bytes(), &IcebergType::Float),
            Some(StatVal::F32(1.5))
        );
        let d = -2.25f64;
        assert_eq!(
            decode_stat_bound(&d.to_le_bytes(), &IcebergType::Double),
            Some(StatVal::F64(-2.25))
        );
        // a 4-byte bound on a double field was written as a float
        assert_eq!(
            decode_stat_bound(&f.to_le_bytes(), &IcebergType::Double),
            Some(StatVal::F64(1.5))
        );
        // NaN and both infinities are refused, in either width
        let nan = f32::NAN.to_le_bytes();
        assert_eq!(decode_stat_bound(&nan, &IcebergType::Float), None);
        assert_eq!(decode_stat_bound(&nan, &IcebergType::Double), None);
        for infinite in [f32::INFINITY, f32::NEG_INFINITY] {
            let bytes = infinite.to_le_bytes();
            assert_eq!(decode_stat_bound(&bytes, &IcebergType::Float), None);
            assert_eq!(decode_stat_bound(&bytes, &IcebergType::Double), None);
        }
        for infinite in [f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(
                decode_stat_bound(&infinite.to_le_bytes(), &IcebergType::Double),
                None
            );
        }
        assert_eq!(
            decode_stat_bound(&d.to_le_bytes(), &IcebergType::Float),
            None
        );
    }

    #[test]
    fn decodes_decimal_bounds_as_big_endian_two_s_complement() {
        let decimal = IcebergType::Decimal {
            precision: 7,
            scale: 2,
        };
        assert_eq!(decode_stat_bound(&[0xFF], &decimal), Some(StatVal::Int(-1)));
        assert_eq!(
            decode_stat_bound(&[0x80], &decimal),
            Some(StatVal::Int(-128))
        );
        assert_eq!(
            decode_stat_bound(&[0x01, 0x00], &decimal),
            Some(StatVal::Int(256))
        );
        // 16 bytes is the widest this decodes; 17 is refused
        let max = std::iter::once(0x7F)
            .chain(std::iter::repeat_n(0xFF, 15))
            .collect::<Vec<u8>>();
        assert_eq!(
            decode_stat_bound(&max, &decimal),
            Some(StatVal::Int(i128::MAX))
        );
        let min = std::iter::once(0x80)
            .chain(std::iter::repeat_n(0, 15))
            .collect::<Vec<u8>>();
        assert_eq!(
            decode_stat_bound(&min, &decimal),
            Some(StatVal::Int(i128::MIN))
        );
        let too_wide = vec![0x7Fu8; 17];
        assert_eq!(decode_stat_bound(&too_wide, &decimal), None);
        assert_eq!(decode_stat_bound(&[], &decimal), None);
    }

    #[test]
    fn never_decodes_truncatable_or_unsupported_bounds() {
        let bytes = b"abc".to_vec();
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::String), None);
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::Uuid), None);
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::Binary), None);
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::Fixed(3)), None);
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::Boolean), None);
        assert_eq!(decode_stat_bound(&bytes, &IcebergType::Unknown), None);
    }

    #[test]
    fn composes_min_max_and_reports_coverage() {
        let files = vec![
            file(100, Some(int_bound(30)), Some(int_bound(40))),
            file(100, Some(int_bound(-5)), Some(int_bound(12))),
            file(100, Some(int_bound(20)), None), // one bound only: not usable
            file(100, None, None),                // no bounds
            file(100, Some(int_bound(45)), Some(int_bound(1))), // inverted on purpose: min/max still hold
        ];
        let stat = compose_column_stat(&files, 7, &IcebergType::Int);
        assert_eq!(stat.lower, Some(StatVal::Int(-5)));
        assert_eq!(stat.upper, Some(StatVal::Int(45)));
        assert_eq!(stat.files, 5);
        assert_eq!(stat.files_with_counts, 5);
        assert_eq!(stat.files_with_null_counts, 5);
        assert_eq!(stat.files_with_bounds, 3);
        assert_eq!(stat.values, 500);
        assert_eq!(stat.nulls, 5);
        assert!(stat.covered && stat.has_bounds);
    }

    #[test]
    fn bounds_order_symmetrically_across_float_widths() {
        for (a, b) in [
            (StatVal::F64(2.0), StatVal::F32(1.0)),
            (StatVal::F32(1.0), StatVal::F64(2.0)),
            (StatVal::F64(1.0), StatVal::F32(2.0)),
            (StatVal::F32(2.0), StatVal::F64(1.0)),
        ] {
            assert_eq!(
                a.cmp_same_field(&b),
                b.cmp_same_field(&a).reverse(),
                "{a:?} vs {b:?}"
            );
        }
        assert_eq!(
            StatVal::F64(2.0).cmp_same_field(&StatVal::F32(1.0)),
            Ordering::Greater
        );
        assert_eq!(
            StatVal::F64(0.5).cmp_same_field(&StatVal::F32(0.5)),
            Ordering::Equal
        );
    }

    #[test]
    fn has_bounds_latches_on_either_bound_though_nothing_composes() {
        let files = vec![
            file(100, Some(int_bound(30)), None),
            file(100, None, Some(int_bound(12))),
        ];
        let stat = compose_column_stat(&files, 7, &IcebergType::Int);
        assert!(
            stat.has_bounds,
            "a file reporting either bound says the column is bounded"
        );
        assert_eq!(stat.files_with_bounds, 0);
        assert_eq!((stat.lower, stat.upper), (None, None));
    }

    #[test]
    fn composes_nothing_from_no_files_and_flags_partial_counts() {
        let empty: Vec<DataFile> = Vec::new();
        let stat = compose_column_stat(&empty, 7, &IcebergType::Int);
        assert_eq!(stat.files, 0);
        assert_eq!((stat.values, stat.nulls), (0, 0));
        assert!(!stat.has_bounds && stat.files_with_bounds == 0);
        assert!(stat.covered, "no file fails to report counts");

        let mut partial = file(10, None, None);
        partial.value_counts.clear();
        partial.null_value_counts.clear();
        let stat = compose_column_stat(&[file(10, None, None), partial], 7, &IcebergType::Long);
        assert_eq!(
            (
                stat.files,
                stat.files_with_counts,
                stat.files_with_null_counts
            ),
            (2, 1, 1)
        );
        assert_eq!((stat.values, stat.nulls), (10, 1));
        assert!(!stat.covered && !stat.has_bounds);
        assert_eq!((stat.lower, stat.upper), (None, None));
    }

    #[test]
    fn reports_type_code_and_decimal_shape() {
        assert_eq!(
            stat_type(&IcebergType::Int),
            (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_INT, 0, 0)
        );
        assert_eq!(
            stat_type(&IcebergType::Date),
            (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_DATE, 0, 0)
        );
        assert_eq!(
            stat_type(&IcebergType::Decimal {
                precision: 38,
                scale: 9
            }),
            (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_DECIMAL, 38, 9)
        );
        assert_eq!(
            stat_type(&IcebergType::String),
            (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_STRING, 0, 0)
        );
        assert_eq!(
            stat_type(&IcebergType::Struct(Vec::new())),
            (PgDatalakeStatType::PG_DATALAKE_STAT_TYPE_UNSUPPORTED, 0, 0)
        );
    }
}
