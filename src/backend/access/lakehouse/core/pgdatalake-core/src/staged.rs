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
use serde::de::{value::MapAccessDeserializer, DeserializeSeed, Visitor};
use serde::{Deserialize, Deserializer};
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
#[cfg(any(feature = "host-integration", test))]
pub(crate) fn stored_cells(
    row: &serde_json::Value,
    width: usize,
) -> Result<impl ExactSizeIterator<Item = &serde_json::Value>, StorageError> {
    let arr = row
        .as_array()
        .ok_or_else(|| StorageError::Config("write path: row is not a JSON array".into()))?;
    padded(arr, width, &serde_json::Value::Null)
}

fn padded<'a, T>(
    arr: &'a [T],
    width: usize,
    null: &'a T,
) -> Result<impl ExactSizeIterator<Item = &'a T>, StorageError> {
    if arr.len() > width {
        return Err(StorageError::Config(format!(
            "write path: row has {} cells, schema has {} columns",
            arr.len(),
            width
        )));
    }
    Ok((0..width).map(move |i| arr.get(i).unwrap_or(null)))
}

/// Decode hex text; `None` on odd length or a non-hex digit.
#[cfg(feature = "host-integration")]
pub(crate) fn decode_hex(text: &str) -> Option<Vec<u8>> {
    binary_bytes(text, true)
}

fn binary_bytes(text: &str, keep: bool) -> Option<Vec<u8>> {
    let value = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(if keep { text.len() / 2 } else { 0 });
    for [high, low] in text.as_bytes().as_chunks::<2>().0 {
        let byte = (value(*high)? << 4) | value(*low)?;
        if keep {
            bytes.push(byte);
        }
    }
    Some(bytes)
}

pub(crate) fn parse_cell<'a>(
    col: &Column,
    cell: &'a serde_json::Value,
    keep: bool,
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
            let bytes = binary_bytes(hex, keep).ok_or_else(|| {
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

// Plain JSON strings can point into the segment until the builder consumes
// them. Escaped strings and tagged cells still need serde_json's storage.
enum Cell<'a> {
    Borrowed(&'a str),
    Json(serde_json::Value),
}

impl<'de> Deserialize<'de> for Cell<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ReadCell;
        impl<'de> Visitor<'de> for ReadCell {
            type Value = Cell<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a staged cell")
            }

            fn visit_borrowed_str<E>(self, s: &'de str) -> Result<Self::Value, E> {
                Ok(Cell::Borrowed(s))
            }
            fn visit_str<E>(self, s: &str) -> Result<Self::Value, E> {
                Ok(Cell::Json(s.into()))
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(Cell::Json(serde_json::Value::Null))
            }
            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(Cell::Json(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(Cell::Json(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(Cell::Json(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
                Ok(Cell::Json(v.into()))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                serde_json::Value::deserialize(MapAccessDeserializer::new(map)).map(Cell::Json)
            }
        }
        deserializer.deserialize_any(ReadCell)
    }
}

impl Cell<'_> {
    fn parse(&self, col: &Column, keep: bool) -> Result<Value<'_>, StorageError> {
        match self {
            Self::Borrowed(text) if matches!(col.ty, IT::String) => Ok(Value::Str(text)),
            Self::Borrowed(text) => Err(StorageError::Config(format!(
                "write path: column {} (type {:?}) got unexpected cell {text:?}",
                col.name, col.ty
            ))),
            Self::Json(cell) => parse_cell(col, cell, keep),
        }
    }
}

#[cfg(feature = "host-integration")]
pub(crate) fn visit_segment(
    bytes: &[u8],
    accept: impl FnMut(usize, &serde_json::Value) -> Result<(), String>,
) -> Result<(), String> {
    visit_rows(bytes, serde_json::Value::Null, accept)
}

/// Keep one scratch row across the segment. The Arrow reader uses Vec's
/// in-place deserializer. Publication keeps its existing JSON row API.
fn visit_rows<'de, T: Deserialize<'de>>(
    bytes: &'de [u8],
    scratch: T,
    accept: impl FnMut(usize, &T) -> Result<(), String>,
) -> Result<(), String> {
    struct InPlace<'a, T>(&'a mut T);
    impl<'de, T: Deserialize<'de>> DeserializeSeed<'de> for InPlace<'_, T> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            T::deserialize_in_place(d, self.0)
        }
    }

    struct SegmentRows<T, F>(T, F);
    impl<'de, T: Deserialize<'de>, F> Visitor<'de> for SegmentRows<T, F>
    where
        F: FnMut(usize, &T) -> Result<(), String>,
    {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an array of staged rows")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
            use serde::de::Error;
            let mut index = 0;
            while seq.next_element_seed(InPlace(&mut self.0))?.is_some() {
                (self.1)(index, &self.0).map_err(A::Error::custom)?;
                index += 1;
            }
            Ok(())
        }
    }

    let mut parser = serde_json::Deserializer::from_slice(bytes);
    parser
        .deserialize_seq(SegmentRows(scratch, accept))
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
    funded: usize,
    used: usize,
    overflow: bool,
    retained: Vec<RecordBatch>,
    rows: i64,
}

impl StagedScan {
    /// A scan of staged rows of `columns` that keeps the `selected` ones and
    /// retains at most `limit` bytes.
    ///
    /// # Errors
    ///
    /// Returns a message when `selected` and `columns` differ in length or a
    /// selected column has a type that staged rows do not carry.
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
            funded: limit,
            used: 0,
            overflow: false,
            retained: Vec::new(),
            rows: 0,
        })
    }

    /// Start with no retention credit. Supply a funding callback to
    /// `append_with_credit` for this scan's lifetime. A plain `append`
    /// uses only existing credit.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::new`] does.
    pub fn metered(columns: Vec<Column>, selected: &[bool], limit: usize) -> Result<Self, String> {
        let mut scan = Self::new(columns, selected, limit)?;
        scan.funded = 0;
        Ok(scan)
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
    ///
    /// # Errors
    ///
    /// Fails as [`Self::append_with_credit`] does.
    pub fn append(
        &mut self,
        payload: &[u8],
        spill: impl FnMut(&RecordBatch) -> Result<(), String>,
        check: impl FnMut() -> Result<(), String>,
    ) -> Result<(), String> {
        self.append_with_credit(payload, |_, _| 0, spill, check)
    }

    /// As `append`, asking for more credit only at completed batch
    /// boundaries. The callback receives minimum and desired additional
    /// bytes and returns the amount secured until the scan and all its
    /// borrowed buffers are released. Return zero to decline growth.
    ///
    /// # Errors
    ///
    /// Returns a message when `payload` is not the JSON of staged rows, when a
    /// row has more cells than there are columns, when a cell does not parse as
    /// its column's type or a string holds a NUL, when the row count overflows,
    /// or when the batch cannot be built. Returns the error of `check` or
    /// `spill` unchanged.
    ///
    /// # Panics
    ///
    /// Does not panic: the `expect` holds because there is one builder for each
    /// selected column.
    pub fn append_with_credit(
        &mut self,
        payload: &[u8],
        mut fund: impl FnMut(usize, usize) -> usize,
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
        let mut push = |index: usize, row: &[Cell<'_>]| {
            if rows == 0 {
                check()?;
            }
            let cells = padded(
                row,
                self.columns.len(),
                &Cell::Json(serde_json::Value::Null),
            )
            .map_err(|e| format!("row {index}: {e}"))?;
            let mut output = builders.iter_mut();
            for (i, (col, cell)) in self.columns.iter().zip(cells).enumerate() {
                let value = cell
                    .parse(col, self.selected[i])
                    .map_err(|e| format!("row {index}: {e}"))?;
                if matches!(&value, Value::Str(s) if s.as_bytes().contains(&0)) {
                    return Err(format!("row {index}: interior NUL in cell"));
                }
                if self.selected[i] {
                    bytes += output.next().expect("projection width").push(value);
                }
            }
            rows += 1;
            if rows == 1024 || bytes >= 64 * 1024 {
                self.flush(&mut builders, rows, &mut fund, &mut spill)?;
                rows = 0;
                bytes = 0;
            }
            Ok(())
        };
        visit_rows(payload, Vec::<Cell<'_>>::new(), |i, row| {
            push(i, row).inspect_err(|e| error = Some(e.clone()))
        })
        .map_err(|e| error.unwrap_or_else(|| format!("payload json: {e}")))?;
        if rows > 0 {
            self.flush(&mut builders, rows, &mut fund, &mut spill)?;
        }
        Ok(())
    }

    fn flush(
        &mut self,
        builders: &mut [Builder],
        rows: usize,
        fund: &mut impl FnMut(usize, usize) -> usize,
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
        self.rows = i64::try_from(rows)
            .ok()
            .and_then(|rows| self.rows.checked_add(rows))
            .ok_or("too many staged rows")?;
        if !self.overflow {
            // Include array references and spare vector slots on growth.
            let charge = batch
                .get_array_memory_size()
                .saturating_add(batch.num_columns() * size_of::<ArrayRef>())
                .saturating_add(4 * size_of::<RecordBatch>());
            if charge > self.funded - self.used && charge <= self.limit - self.used {
                // Amortize owner traffic over growing groups of batches.
                // A single wide batch can exceed the initial 1 MiB step.
                let needed = self.used + charge;
                let target = self
                    .funded
                    .saturating_mul(2)
                    .max(1 << 20)
                    .max(needed)
                    .min(self.limit);
                let requested = target - self.funded;
                let granted = fund(needed - self.funded, requested).min(requested);
                self.funded += granted;
                // An owner at capacity should not be asked on each batch.
                if granted < requested {
                    self.limit = self.funded;
                }
            }
            if charge <= self.funded - self.used {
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

    #[test]
    fn omitted_binary_has_no_decoded_buffer() {
        let hex = "ff00aB".repeat(100);
        assert_eq!(super::binary_bytes(&hex, false).unwrap().capacity(), 0);
        assert_eq!(
            super::binary_bytes(&hex, true).unwrap(),
            [255, 0, 171].repeat(100)
        );
    }

    #[test]
    fn scan_reuses_row_slots_and_borrows_unescaped_text() {
        let bytes = br#"[["alpha",1],["beta",2],["a\nb",3]]"#;
        let mut slots = None;
        let mut seen = Vec::new();
        super::visit_rows(bytes, Vec::<super::Cell<'_>>::new(), |i, row| {
            assert_eq!(*slots.get_or_insert(row.as_ptr()), row.as_ptr());
            match &row[0] {
                super::Cell::Borrowed(text) => {
                    assert!(bytes.as_ptr_range().contains(&text.as_ptr()));
                    seen.push(text.to_string());
                }
                super::Cell::Json(serde_json::Value::String(s)) if i == 2 => seen.push(s.clone()),
                super::Cell::Json(_) => panic!("unexpected text representation"),
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, ["alpha", "beta", "a\nb"]);
    }
}
