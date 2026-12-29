//! Decode already authorized, positional ledger segments into Arrow.
//! The caller selects visible segments and owns any overflow storage.
//! No catalog, filesystem, host runtime or PostgreSQL conversion is required.

use crate::catalog::metadata::IcebergType as IT;
use crate::storage::StorageError;
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use std::sync::Arc;

/// One column of the segment schema. `field_id` stamps the parquet footer
/// with `PARQUET:field_id` — other engines' readers (Trino, pyiceberg)
/// map parquet columns to the Iceberg schema BY FIELD ID, so without it
/// they read empty columns (27b live-cycle finding).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Column {
    pub name: String,
    #[serde(alias = "type")]
    pub ty: IT,
    pub field_id: Option<i64>,
}

pub(crate) enum Value<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Str(&'a str),
    Bytes(Vec<u8>),
}

// Stored rows may predate an appended column. Extra cells would shift
// field positions after a drop and must fail before any delivery.
pub(crate) fn stored_cells(
    row: &serde_json::Value,
    width: usize,
) -> Result<impl ExactSizeIterator<Item = &serde_json::Value>, StorageError> {
    let arr = row
        .as_array()
        .ok_or_else(|| StorageError::Config("write path: row is not a JSON array".into()))?;
    if arr.len() > width {
        return Err(StorageError::Config(format!(
            "write path: row has {} cells, schema has {} columns",
            arr.len(),
            width
        )));
    }
    Ok((0..width).map(move |i| arr.get(i).unwrap_or(&serde_json::Value::Null)))
}

/// Decode hex text; `None` on odd length or a non-hex digit.
pub(crate) fn decode_hex(text: &str) -> Option<Vec<u8>> {
    let value = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    if !text.len().is_multiple_of(2) {
        return None;
    }
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Some((value(pair[0])? << 4) | value(pair[1])?))
        .collect()
}

pub(crate) fn parse_cell<'a>(
    col: &Column,
    cell: &'a serde_json::Value,
) -> Result<Value<'a>, StorageError> {
    Ok(match (&col.ty, cell) {
        (_, serde_json::Value::Null) => Value::Null,
        (IT::Boolean, serde_json::Value::Bool(b)) => Value::Bool(*b),
        (IT::Int | IT::Long, serde_json::Value::Number(n)) => Value::Int64(
            n.as_i64()
                .ok_or_else(|| StorageError::Config(format!("write path: bad int {n}")))?,
        ),
        (IT::Float | IT::Double, serde_json::Value::Number(n)) => Value::Float64(
            n.as_f64()
                .ok_or_else(|| StorageError::Config(format!("write path: bad float {n}")))?,
        ),
        (IT::String, serde_json::Value::String(v)) => Value::Str(v),
        (IT::Date, serde_json::Value::Object(o)) if o.contains_key("d") => {
            let days = o
                .get("d")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| StorageError::Config("write path: bad date cell".into()))?;
            Value::Int64(days)
        }
        (IT::Time, serde_json::Value::Object(o)) if o.contains_key("t") => {
            let us = o
                .get("t")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| StorageError::Config("write path: bad time cell".into()))?;
            Value::Int64(us)
        }
        (IT::Timestamp | IT::Timestamptz, serde_json::Value::Object(o)) if o.contains_key("ts") => {
            let micros = o
                .get("ts")
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| StorageError::Config("write path: bad timestamp cell".into()))?;
            Value::Int64(micros)
        }
        (IT::Decimal { .. }, serde_json::Value::Object(o)) if o.contains_key("dec") => {
            let text = o
                .get("dec")
                .and_then(|v| v.as_str())
                .ok_or_else(|| StorageError::Config("write path: bad decimal cell".into()))?;
            Value::Str(text)
        }
        (IT::Uuid, serde_json::Value::Object(o)) if o.contains_key("u") => {
            let text = o
                .get("u")
                .and_then(|v| v.as_str())
                .ok_or_else(|| StorageError::Config("write path: bad uuid cell".into()))?;
            Value::Str(text)
        }
        (IT::Binary, serde_json::Value::Object(o)) if o.contains_key("b") => {
            let text = o
                .get("b")
                .and_then(|v| v.as_str())
                .ok_or_else(|| StorageError::Config("write path: bad binary cell".into()))?;
            let hex = text.strip_prefix("\\x").ok_or_else(|| {
                StorageError::Config(format!(
                    "write path: binary cell must be \\x-prefixed: {text:?}"
                ))
            })?;
            if !hex.len().is_multiple_of(2) {
                return Err(StorageError::Config(format!(
                    "write path: bad binary hex length: {text:?}"
                )));
            }
            let bytes = decode_hex(hex).ok_or_else(|| {
                StorageError::Config(format!("write path: bad binary hex: {text:?}"))
            })?;
            Value::Bytes(bytes)
        }
        (ty, v) => {
            return Err(StorageError::Config(format!(
                "write path: column {} (type {ty:?}) got unexpected cell {v}",
                col.name
            )))
        }
    })
}

/// Decode one row at a time for both reads and publication. Always check
/// the end of the document, even when the SQL caller needs only one row.
pub(crate) fn visit_segment(
    bytes: &[u8],
    accept: impl FnMut(usize, &serde_json::Value) -> Result<(), String>,
) -> Result<(), String> {
    use serde::Deserializer;
    struct SegmentRows<F>(F);

    impl<'de, F> serde::de::Visitor<'de> for SegmentRows<F>
    where
        F: FnMut(usize, &serde_json::Value) -> Result<(), String>,
    {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an array of staged rows")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
            use serde::de::Error;
            let mut index = 0;
            while let Some(row) = seq.next_element::<serde_json::Value>()? {
                (self.0)(index, &row).map_err(A::Error::custom)?;
                index += 1;
            }
            Ok(())
        }
    }

    let mut parser = serde_json::Deserializer::from_slice(bytes);
    parser
        .deserialize_seq(SegmentRows(accept))
        .and_then(|()| parser.end())
        .map_err(|e| e.to_string())
}

// Keep integer and floating inputs at their wire precision. The logical
// type travels with the field so narrowing and validation of decimal and
// UUID spellings can take place when a host actually consumes the value.
fn field(col: &Column) -> Result<Field, String> {
    let ty = match col.ty {
        IT::Boolean => DataType::Boolean,
        IT::Int | IT::Long | IT::Date | IT::Time => DataType::Int64,
        IT::Float | IT::Double => DataType::Float64,
        IT::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        IT::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        IT::Binary => DataType::Binary,
        IT::String | IT::Decimal { .. } | IT::Uuid => DataType::Utf8,
        _ => return Err(format!("unsupported staged type {:?}", col.ty)),
    };
    let mut metadata = std::collections::HashMap::new();
    metadata.insert(
        "iceberg:type".into(),
        serde_json::to_string(&col.ty).map_err(|e| e.to_string())?,
    );
    if let Some(id) = col.field_id {
        metadata.insert("PARQUET:field_id".into(), id.to_string());
    }
    Ok(Field::new(&col.name, ty, true).with_metadata(metadata))
}

enum Builder {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
    Binary(BinaryBuilder),
    Timestamp(TimestampMicrosecondBuilder),
}

impl Builder {
    fn new(field: &Field) -> Self {
        match field.data_type() {
            DataType::Boolean => Self::Bool(BooleanBuilder::new()),
            DataType::Int64 => Self::Int(Int64Builder::new()),
            DataType::Float64 => Self::Float(Float64Builder::new()),
            DataType::Utf8 => Self::Text(StringBuilder::new()),
            DataType::Binary => Self::Binary(BinaryBuilder::new()),
            DataType::Timestamp(_, zone) => {
                Self::Timestamp(TimestampMicrosecondBuilder::new().with_timezone_opt(zone.clone()))
            }
            _ => unreachable!("staged field"),
        }
    }

    fn push(&mut self, value: Value<'_>) -> usize {
        match (self, value) {
            (Self::Bool(b), Value::Bool(v)) => b.append_value(v),
            (Self::Int(b), Value::Int64(v)) => b.append_value(v),
            (Self::Timestamp(b), Value::Int64(v)) => b.append_value(v),
            (Self::Float(b), Value::Float64(v)) => b.append_value(v),
            (Self::Text(b), Value::Str(v)) => {
                b.append_value(v);
                return v.len() + 5;
            }
            (Self::Binary(b), Value::Bytes(v)) => {
                b.append_value(&v);
                return v.len() + 5;
            }
            (Self::Bool(b), Value::Null) => b.append_null(),
            (Self::Int(b), Value::Null) => b.append_null(),
            (Self::Timestamp(b), Value::Null) => b.append_null(),
            (Self::Float(b), Value::Null) => b.append_null(),
            (Self::Text(b), Value::Null) => b.append_null(),
            (Self::Binary(b), Value::Null) => b.append_null(),
            _ => unreachable!("cell and builder use the same schema"),
        }
        9
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Int(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
            Self::Float(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
        }
    }
}

/// Ordered, rewindable in-memory prefix of one scan. Replay the retained
/// batches first, then the entire overflow in callback order. The budget
/// covers Arrow arrays and batch slots. Schema and one in-flight batch
/// (up to 1024 rows or 64 KiB of estimated values plus one row) are scratch.
/// Date and time use signed epoch days and microseconds since midnight.
/// Every field carries its logical Iceberg type as JSON in `iceberg:type`.
pub struct StagedScan {
    columns: Vec<Column>,
    selected: Vec<bool>,
    schema: SchemaRef,
    limit: usize,
    used: usize,
    overflow: bool,
    retained: Vec<RecordBatch>,
    rows: i64,
}

impl StagedScan {
    pub fn new(columns: Vec<Column>, selected: &[bool], limit: usize) -> Result<Self, String> {
        if selected.len() != columns.len() {
            return Err("unexpected staged row width".into());
        }
        let fields = columns
            .iter()
            .zip(selected)
            .filter(|(_, keep)| **keep)
            .map(|(col, _)| field(col))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            columns,
            selected: selected.to_vec(),
            schema: Arc::new(Schema::new(fields)),
            limit,
            used: 0,
            overflow: false,
            retained: Vec::new(),
            rows: 0,
        })
    }

    #[must_use]
    pub fn retained(&self) -> &[RecordBatch] {
        &self.retained
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[must_use]
    pub fn rows(&self) -> i64 {
        self.rows
    }

    /// Discard a claim. The caller also resets its overflow store.
    pub fn clear(&mut self) {
        self.retained = Vec::new();
        self.rows = 0;
        self.used = 0;
        self.overflow = false;
    }

    /// Validate the complete segment including skipped fields. Never expose
    /// any results until all appends succeed. On error discard the scan and
    /// any overflow, including batches emitted before a trailing JSON error.
    pub fn append(
        &mut self,
        payload: &[u8],
        mut spill: impl FnMut(&RecordBatch) -> Result<(), String>,
        mut check: impl FnMut() -> Result<(), String>,
    ) -> Result<(), String> {
        let mut builders = self
            .schema
            .fields()
            .iter()
            .map(|f| Builder::new(f))
            .collect::<Vec<_>>();
        let mut bytes = 0;
        let mut rows = 0;
        let mut error = None;
        let mut push = |index: usize, row: &serde_json::Value| {
            if rows == 0 {
                check()?;
            }
            let cells =
                stored_cells(row, self.columns.len()).map_err(|e| format!("row {index}: {e}"))?;
            let mut output = builders.iter_mut();
            for (i, (col, cell)) in self.columns.iter().zip(cells).enumerate() {
                let value = parse_cell(col, cell).map_err(|e| format!("row {index}: {e}"))?;
                if matches!(&value, Value::Str(s) if s.as_bytes().contains(&0)) {
                    return Err(format!("row {index}: interior NUL in cell"));
                }
                if self.selected[i] {
                    bytes += output.next().expect("projection width").push(value);
                }
            }
            rows += 1;
            if rows == 1024 || bytes >= 64 * 1024 {
                self.flush(&mut builders, rows, &mut spill)?;
                rows = 0;
                bytes = 0;
            }
            Ok(())
        };
        visit_segment(payload, |i, row| {
            push(i, row).inspect_err(|e| error = Some(e.clone()))
        })
        .map_err(|e| error.unwrap_or_else(|| format!("payload json: {e}")))?;
        if rows > 0 {
            self.flush(&mut builders, rows, &mut spill)?;
        }
        Ok(())
    }

    fn flush(
        &mut self,
        builders: &mut [Builder],
        rows: usize,
        spill: &mut impl FnMut(&RecordBatch) -> Result<(), String>,
    ) -> Result<(), String> {
        let arrays = builders
            .iter_mut()
            .map(Builder::finish)
            .map(|mut a| {
                if !self.overflow {
                    if let Some(array) = Arc::get_mut(&mut a) {
                        array.shrink_to_fit();
                    }
                }
                a
            })
            .collect();
        let batch = RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| e.to_string())?;
        self.rows = self
            .rows
            .checked_add(rows as i64)
            .ok_or("too many staged rows")?;
        if !self.overflow {
            // Include array references and spare vector slots on growth.
            let charge = batch
                .get_array_memory_size()
                .saturating_add(batch.num_columns() * size_of::<ArrayRef>())
                .saturating_add(4 * size_of::<RecordBatch>());
            if charge <= self.limit - self.used {
                self.used += charge;
                self.retained.push(batch);
                return Ok(());
            }
            self.overflow = true;
        }
        spill(&batch)
    }
}

#[cfg(test)]
mod tests {
    use super::stored_cells;
    use serde_json::json;

    #[test]
    fn stored_segments_supply_the_full_width_to_both_consumers() {
        let short = json!([1, null]);
        let cells = stored_cells(&short, 4).unwrap();
        assert_eq!(cells.len(), 4);
        assert_eq!(
            cells.cloned().collect::<Vec<_>>(),
            [json!(1), json!(null), json!(null), json!(null)]
        );
        assert!(stored_cells(&short, 1).is_err());
    }
}
