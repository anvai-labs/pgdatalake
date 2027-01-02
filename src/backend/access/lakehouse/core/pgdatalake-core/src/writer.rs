//! Parquet writer: columnar batch accumulator -> parquet bytes -> object
//! storage (specs/lakehouse/06-execution.md, M2 slice 24). This is the file
//! half of the managed-write path: the M2 commit protocol (slice 25) turns
//! the returned file list into an Iceberg snapshot commit.
//!
//! Types mirror the read side (`CellValue`) so the `TableAM` insert path
//! (slice 27) can feed rows without a second representation. Canonical TEXT
//! forms (dates, times, decimals, uuids) are the same ones the reader
//! produces — round-trip stability by construction.

pub(crate) mod emission;

use crate::catalog::metadata::IcebergType;
use crate::parquet::CellValue;
use crate::staged::{parse_cell, Value};
use crate::storage::{StorageError, StorageIo};

use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
use std::sync::Arc;

pub use anvai_io_writer::ColumnStats;

/// Identity + metrics of one written data file (from `write_file`).
#[derive(Debug, Clone)]
pub struct WrittenFile {
    pub key: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    /// Per-column stats keyed by FIELD ID (Iceberg manifest metrics, M3-R2):
    /// prunable min/max bounds serialized per the spec's single-value
    /// table (LE ints/floats, UTF-8 strings), footer-derived column
    /// sizes, exact value/null counts. Columns with no representable
    /// bound (binary/decimal/uuid/bool) omit their bound keys —
    /// conservative, never wrong.
    pub column_sizes: std::collections::BTreeMap<i64, i64>,
    pub value_counts: std::collections::BTreeMap<i64, i64>,
    pub null_value_counts: std::collections::BTreeMap<i64, i64>,
    pub lower_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
    pub upper_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
}

pub use crate::staged::Column as WriteColumn;

/// Columnar accumulator accepting rows of `CellValue` (M2 insert path).
pub struct BatchWriter {
    columns: Vec<WriteColumn>,
    builders: Vec<Builder>,
    rows: usize,
}

#[derive(Debug)]
enum Builder {
    Bool(arrow::array::BooleanBuilder),
    Int32(arrow::array::Int32Builder),
    Int64(arrow::array::Int64Builder),
    Float32(arrow::array::Float32Builder),
    Float64(arrow::array::Float64Builder),
    Str(arrow::array::StringBuilder),
    Binary(arrow::array::BinaryBuilder),
    Date32(arrow::array::Date32Builder),
    Time64Us(arrow::array::Time64MicrosecondBuilder),
    /// Iceberg `timestamp` — Arrow Timestamp(µs) WITHOUT a timezone.
    TsUs(arrow::array::TimestampMicrosecondBuilder),
    /// Iceberg `timestamptz` — Arrow Timestamp(µs) WITH the "UTC" timezone.
    ///
    /// `arrow_type(Timestamptz)` projects `Timestamp(µs, Some("UTC"))`, and
    /// `RecordBatch::try_new` compares the schema field's type against the
    /// finished array's type exactly. A tz-less builder therefore fails every
    /// flush of a timestamptz column with "column types must match schema
    /// types, expected Timestamp(µs, \"UTC\") but found Timestamp(µs)" — the
    /// pilot hit this on every `publish_staged` of a timestamptz table.
    TsTzUs(arrow::array::TimestampMicrosecondBuilder),
    Decimal(arrow::array::Decimal128Builder),
    Uuid(arrow::array::FixedSizeBinaryBuilder),
}

fn arrow_type(ty: &IcebergType) -> Result<DataType, StorageError> {
    let fixed = matches!(ty, IcebergType::Fixed(_));
    let known = crate::physical_type::arrow_type(ty).filter(|_| !fixed);
    known.ok_or_else(|| {
        StorageError::Config(format!(
            "write path: unsupported type {ty:?} (nested types land with managed-table slices)"
        ))
    })
}

/// Days since 1970-01-01 from civil date text — `YYYY-MM-DD`, or
/// `YYYY-MM-DD BC` the way PostgreSQL spells years before 1 CE (#183). The
/// result uses astronomical numbering (year 0 = 1 BC), which
/// `days_from_civil` expects.
fn parse_date_days(s: &str) -> Option<i32> {
    let (date, bc) = match s.strip_suffix(" BC") {
        Some(rest) => (rest, true),
        None => (s, false),
    };
    let mut it = date.split('-');
    let mut y: i64 = it.next()?.parse().ok()?;
    let m: u32 = it.next()?.parse().ok()?;
    let d: u32 = it.next()?.parse().ok()?;
    if it.next().is_some() || (bc && y < 1) {
        return None;
    }
    if bc {
        y = 1 - y;
    }
    // The low 32 bits, whatever the year.
    let [b0, b1, b2, b3, ..] = days_from_civil(y, m, d).to_le_bytes();
    Some(i32::from_le_bytes([b0, b1, b2, b3]))
}

/// Canonical date text from days since epoch — the write-side inverse of
/// `parse_date_days` (the row-JSON parser turns typed `{"d": days}` cells
/// into text and the batch writer parses it back). Delegates to the parquet
/// renderer so BC dates are spelled the way PostgreSQL expects (#183).
#[must_use]
pub fn format_date_days(days: i64) -> String {
    crate::parquet::format_pg_date_days(days)
}

/// Canonical `HH:MM:SS.ffffff` from microseconds since midnight (the
/// write-side inverse of `parse_time_us`).
#[must_use]
pub fn format_time_us(us: i64) -> String {
    let secs = us.div_euclid(1_000_000);
    let frac = us.rem_euclid(1_000_000);
    format!(
        "{:02}:{:02}:{:02}.{:06}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60,
        frac
    )
}

/// Howard Hinnant's `days_from_civil` (inverse of `civil_from_days`).
#[must_use]
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400).cast_unsigned(); // [0, 399]
    let mp = u64::from(if m > 2 { m - 3 } else { m + 9 }); // [3, 14]
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe.cast_signed() - 719_468
}

/// Microseconds from `HH:MM:SS(.ffffff)` (fraction optional).
fn parse_time_us(s: &str) -> Option<i64> {
    let (hms, frac) = match s.split_once('.') {
        Some((a, b)) => (a, b),
        None => (s, ""),
    };
    let mut it = hms.split(':');
    let h: i64 = it.next()?.parse().ok()?;
    let mi: i64 = it.next()?.parse().ok()?;
    let sec: i64 = it.next()?.parse().ok()?;
    let frac_micros: i64 = if frac.is_empty() {
        0
    } else {
        let mut digits = frac.to_string();
        while digits.len() < 6 {
            digits.push('0');
        }
        digits[..6].parse().ok()?
    };
    Some((h * 3600 + mi * 60 + sec) * 1_000_000 + frac_micros)
}

/// Unscaled i128 from canonical decimal text (`-5.00`, `123.45`).
/// (unscaled value, textual scale) — the caller reconciles the scale to
/// the column's declared target (13-review #8b).
fn parse_decimal_parts(s: &str) -> Option<(i128, u32)> {
    let (sign, body) = match s.strip_prefix('-') {
        Some(b) => (-1i128, b),
        None => (1i128, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = match body.split_once('.') {
        Some((a, b)) => (a, b),
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    let mut unscaled: i128 = int_part.parse().ok()?;
    for c in frac_part.chars() {
        unscaled = unscaled.checked_mul(10)?;
        unscaled = unscaled.checked_add(i128::from(c.to_digit(10)?))?;
    }
    Some((sign * unscaled, u32::try_from(frac_part.len()).ok()?))
}

fn hex_uuid_bytes(s: &str) -> Option<Vec<u8>> {
    let hex: String = s.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    (0..16)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok())
        .collect()
}

impl BatchWriter {
    /// One builder per column of `columns`, with no rows.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when a column has a type this writer does
    /// not emit (a nested type) or a decimal precision and scale that Arrow
    /// refuses.
    pub fn new(columns: Vec<WriteColumn>) -> Result<Self, StorageError> {
        let builders = columns
            .iter()
            .map(|c| {
                Ok(match arrow_type(&c.ty)? {
                    DataType::Boolean => Builder::Bool(arrow::array::BooleanBuilder::new()),
                    DataType::Int32 => Builder::Int32(arrow::array::Int32Builder::new()),
                    DataType::Int64 => Builder::Int64(arrow::array::Int64Builder::new()),
                    DataType::Float32 => Builder::Float32(arrow::array::Float32Builder::new()),
                    DataType::Float64 => Builder::Float64(arrow::array::Float64Builder::new()),
                    DataType::Utf8 => {
                        Builder::Str(arrow::array::StringBuilder::with_capacity(1024, 8))
                    }
                    DataType::Binary => {
                        Builder::Binary(arrow::array::BinaryBuilder::with_capacity(1024, 8))
                    }
                    DataType::Date32 => Builder::Date32(arrow::array::Date32Builder::new()),
                    DataType::Time64(TimeUnit::Microsecond) => {
                        Builder::Time64Us(arrow::array::Time64MicrosecondBuilder::new())
                    }
                    DataType::Timestamp(TimeUnit::Microsecond, None) => {
                        Builder::TsUs(arrow::array::TimestampMicrosecondBuilder::new())
                    }
                    DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => {
                        // The schema already carries the tz from `arrow_type`
                        // (today only "UTC"); the array must carry the SAME
                        // one or the batch build rejects the column — so
                        // forward whatever was projected rather than assume.
                        Builder::TsTzUs(
                            arrow::array::TimestampMicrosecondBuilder::new()
                                .with_timezone(tz.clone()),
                        )
                    }
                    DataType::Decimal128(p, s) => {
                        let mut b = arrow::array::Decimal128Builder::new();
                        b = b.with_precision_and_scale(p, s).map_err(|e| {
                            StorageError::Config(format!("write path: decimal: {e}"))
                        })?;
                        Builder::Decimal(b)
                    }
                    DataType::FixedSizeBinary(16) => {
                        Builder::Uuid(arrow::array::FixedSizeBinaryBuilder::with_capacity(64, 16))
                    }
                    other => {
                        return Err(StorageError::Config(format!(
                            "write path: unexpected arrow type {other:?}"
                        )))
                    }
                })
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        Ok(Self {
            columns,
            builders,
            rows: 0,
        })
    }

    #[must_use]
    pub fn num_rows(&self) -> usize {
        self.rows
    }

    /// Push one row; column count must match the schema, `CellValue::Null`
    /// for NULLs.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when `row` does not have one value per
    /// column, when a value is not of its column's type, when an integer
    /// overflows `int32`, when a date, time, decimal or UUID text does not
    /// parse, or when a decimal has more fractional digits than the column's
    /// scale or exceeds its precision. No builder has changed when this fails.
    pub fn push(&mut self, row: &[CellValue]) -> Result<(), StorageError> {
        if row.len() != self.builders.len() {
            return Err(StorageError::Config(format!(
                "write path: row has {} values, schema has {} columns",
                row.len(),
                self.builders.len()
            )));
        }
        self.validate_row(row)?;
        self.append_row(row)?;
        self.rows += 1;
        Ok(())
    }

    /// Checks every value of a row against its column without touching a
    /// builder.
    #[inline]
    fn validate_row(&self, row: &[CellValue]) -> Result<(), StorageError> {
        // PASS 1 — validate the ENTIRE row before mutating any builder
        // (13-review #8b): a bad cell mid-row used to leave earlier
        // builders advanced, misaligning every subsequent row in the
        // batch. Text-parsing cells (date/time/decimal/uuid) and
        // type-pairing checks run here; PASS 2 can then append without
        // mid-row failure.
        for (i, v) in row.iter().enumerate() {
            use IcebergType as IT;
            match (&self.builders[i], v) {
                (Builder::Int32(_), CellValue::Int64(x)) => {
                    if i32::try_from(*x).is_err() {
                        return Err(StorageError::Config(format!(
                            "write path: column {} value {:?} overflows int32",
                            self.columns[i].name, v
                        )));
                    }
                }
                (
                    Builder::Bool(_)
                    | Builder::Int32(_)
                    | Builder::Int64(_)
                    | Builder::Float32(_)
                    | Builder::Float64(_)
                    | Builder::Str(_)
                    | Builder::Binary(_)
                    | Builder::TsUs(_)
                    | Builder::TsTzUs(_)
                    | Builder::Date32(_)
                    | Builder::Time64Us(_)
                    | Builder::Decimal(_)
                    | Builder::Uuid(_),
                    CellValue::Null,
                )
                | (Builder::Bool(_), CellValue::Bool(_))
                | (Builder::Int64(_), CellValue::Int64(_))
                | (Builder::Float32(_) | Builder::Float64(_), CellValue::Float64(_))
                | (Builder::Str(_), CellValue::Str(_))
                | (Builder::Binary(_), CellValue::Bytes(_))
                | (Builder::TsUs(_) | Builder::TsTzUs(_), CellValue::TimestampMicros(_)) => {}
                (Builder::Date32(_), CellValue::Str(x)) => {
                    parse_date_days(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad date text {x:?}"))
                    })?;
                }
                (Builder::Time64Us(_), CellValue::Str(x)) => {
                    parse_time_us(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad time text {x:?}"))
                    })?;
                }
                (Builder::Decimal(_), CellValue::Str(x)) => {
                    let (unscaled, text_scale) = parse_decimal_parts(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad decimal text {x:?}"))
                    })?;
                    let (precision, scale) = match &self.columns[i].ty {
                        IT::Decimal { precision, scale } => (*precision, *scale),
                        other => unreachable!("decimal builder non-decimal column {other:?}"),
                    };
                    if text_scale > scale {
                        return Err(StorageError::Config(format!(
                            "write path: decimal {x:?} has {text_scale} fractional digits, \
                             column scale is {scale} (losing digits is not allowed)"
                        )));
                    }
                    let rescaled = unscaled
                        .checked_mul(10i128.pow(scale - text_scale))
                        .ok_or_else(|| {
                            StorageError::Config(format!(
                                "write path: decimal {x:?} overflows the column's scale"
                            ))
                        })?;
                    let max = 10i128.pow(precision);
                    if rescaled.abs() >= max {
                        return Err(StorageError::Config(format!(
                            "write path: decimal {x:?} exceeds precision {precision}"
                        )));
                    }
                }
                (Builder::Uuid(_), CellValue::Str(x)) => {
                    hex_uuid_bytes(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad uuid text {x:?}"))
                    })?;
                }
                (b, v) => {
                    return Err(StorageError::Config(format!(
                        "write path: column {} got mismatched value {v:?} (builder {b:?})",
                        self.columns[i].name
                    )))
                }
            }
        }
        Ok(())
    }

    /// Appends a row that `validate_row` has accepted, one value per builder.
    #[inline]
    fn append_row(&mut self, row: &[CellValue]) -> Result<(), StorageError> {
        // PASS 2 — append; every possible failure was rejected above.
        for (i, v) in row.iter().enumerate() {
            match (&mut self.builders[i], v) {
                (Builder::Bool(b), CellValue::Bool(x)) => b.append_value(*x),
                (Builder::Bool(b), CellValue::Null) => b.append_null(),
                (Builder::Int32(b), CellValue::Int64(x)) if let Ok(x) = i32::try_from(*x) => {
                    b.append_value(x);
                }
                (Builder::Int32(b), CellValue::Null) => b.append_null(),
                (Builder::Int64(b), CellValue::Int64(x)) => b.append_value(*x),
                (Builder::Int64(b), CellValue::Null) => b.append_null(),
                (Builder::Float32(b), CellValue::Float64(x)) => {
                    b.append_value(crate::num::f32_from_f64(*x));
                }
                (Builder::Float32(b), CellValue::Null) => b.append_null(),
                (Builder::Float64(b), CellValue::Float64(x)) => b.append_value(*x),
                (Builder::Float64(b), CellValue::Null) => b.append_null(),
                (Builder::Str(b), CellValue::Str(x)) => b.append_value(x),
                (Builder::Str(b), CellValue::Null) => b.append_null(),
                (Builder::Binary(b), CellValue::Bytes(x)) => b.append_value(x),
                (Builder::Binary(b), CellValue::Null) => b.append_null(),
                (Builder::Date32(b), CellValue::Str(x)) => {
                    let days = parse_date_days(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad date text {x:?}"))
                    })?;
                    b.append_value(days);
                }
                (Builder::Date32(b), CellValue::Null) => b.append_null(),
                (Builder::Time64Us(b), CellValue::Str(x)) => {
                    let us = parse_time_us(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad time text {x:?}"))
                    })?;
                    b.append_value(us);
                }
                (Builder::Time64Us(b), CellValue::Null) => b.append_null(),
                (Builder::TsUs(b) | Builder::TsTzUs(b), CellValue::TimestampMicros(x)) => {
                    b.append_value(*x);
                }
                (Builder::TsUs(b) | Builder::TsTzUs(b), CellValue::Null) => b.append_null(),
                (Builder::Decimal(b), CellValue::Str(x)) => {
                    // PASS 1 validated parse + scale reconciliation; redo
                    // the (cheap) conversion for the append
                    let (unscaled, text_scale) = parse_decimal_parts(x)
                        .ok_or_else(|| StorageError::Config("write path: bad decimal".into()))?;
                    let scale = match &self.columns[i].ty {
                        IcebergType::Decimal { scale, .. } => *scale,
                        other => unreachable!("non-decimal column {other:?}"),
                    };
                    b.append_value(unscaled * 10i128.pow(scale - text_scale));
                }
                (Builder::Decimal(b), CellValue::Null) => b.append_null(),
                (Builder::Uuid(b), CellValue::Str(x)) => {
                    let bytes = hex_uuid_bytes(x).ok_or_else(|| {
                        StorageError::Config(format!("write path: bad uuid text {x:?}"))
                    })?;
                    b.append_value(&bytes)
                        .map_err(|e| StorageError::Config(format!("write path: uuid: {e}")))?;
                }
                (Builder::Uuid(b), CellValue::Null) => {
                    b.append_null();
                }
                (b, v) => {
                    return Err(StorageError::Config(format!(
                        "write path: column {} got mismatched value {v:?} (builder {b:?})",
                        self.columns[i].name
                    )))
                }
            }
        }
        Ok(())
    }

    fn take_batch(
        &mut self,
        required_ids: &std::collections::BTreeSet<i64>,
    ) -> Result<arrow::record_batch::RecordBatch, StorageError> {
        let mut fields = Vec::with_capacity(self.columns.len());
        for c in &self.columns {
            let required = c.field_id.is_some_and(|id| required_ids.contains(&id));
            let mut f = Field::new(&c.name, arrow_type(&c.ty)?, !required);
            if let Some(id) = c.field_id {
                f = f.with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".to_string(),
                    id.to_string(),
                )]));
            }
            if c.ty == IcebergType::Uuid {
                f = f.with_extension_type(arrow_schema::extension::Uuid);
            }
            fields.push(f);
        }
        let schema = Arc::new(ArrowSchema::new(fields));
        let arrays: Vec<Arc<dyn arrow::array::Array>> = self
            .builders
            .iter_mut()
            .map(|b| match b {
                Builder::Bool(b) => Arc::new(b.finish()) as Arc<dyn arrow::array::Array>,
                Builder::Int32(b) => Arc::new(b.finish()),
                Builder::Int64(b) => Arc::new(b.finish()),
                Builder::Float32(b) => Arc::new(b.finish()),
                Builder::Float64(b) => Arc::new(b.finish()),
                Builder::Str(b) => Arc::new(b.finish()),
                Builder::Binary(b) => Arc::new(b.finish()),
                Builder::Date32(b) => Arc::new(b.finish()),
                Builder::Time64Us(b) => Arc::new(b.finish()),
                Builder::TsUs(b) | Builder::TsTzUs(b) => Arc::new(b.finish()),
                Builder::Decimal(b) => Arc::new(b.finish()),
                Builder::Uuid(b) => Arc::new(b.finish()),
            })
            .collect();
        let batch = arrow::record_batch::RecordBatch::try_new(schema, arrays)
            .map_err(|e| StorageError::Config(format!("write path: batch build: {e}")))?;
        self.rows = 0;

        Ok(batch)
    }

    /// Drain accumulated rows into one parquet byte buffer.
    /// `flush_bytes` + per-column manifest stats (M3-R2): value/null
    /// counts and spec-serialized bounds from the finished arrays;
    /// `column_sizes` from the parquet footer (compressed bytes per
    /// column chunk, summed over row groups).
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when the batch cannot be built, when a
    /// column's field ID is not positive or is shared with another column, or
    /// when the Parquet writer fails.
    pub fn flush_bytes_with_stats(&mut self) -> Result<(Vec<u8>, ColumnStats), StorageError> {
        let batch = self.take_batch(&std::collections::BTreeSet::new())?;
        let mut stats = ColumnStats::from_batch(&batch).map_err(StorageError::Config)?;
        let schema = batch.schema();
        let mut out = Vec::with_capacity(64 * 1024);
        {
            use parquet::arrow::ArrowWriter;
            let mut w = ArrowWriter::try_new(&mut out, schema, None)
                .map_err(|e| StorageError::Config(format!("write path: parquet: {e}")))?;
            w.write(&batch)
                .map_err(|e| StorageError::Config(format!("write path: parquet write: {e}")))?;
            let footer = w
                .close()
                .map_err(|e| StorageError::Config(format!("write path: parquet close: {e}")))?;
            // ArrowWriter::close() hands back the thrift FileMetaData:
            // row_groups -> columns -> compressed_size (parquet 60 accessor;
            // <=54 exposed this as col.meta_data.total_compressed_size)
            for rg in footer.row_groups() {
                for (ci, col) in rg.columns().iter().enumerate() {
                    // schema field order == self.columns order (fields built above)
                    if let Some(id) = self.columns.get(ci).and_then(|c| c.field_id) {
                        *stats.column_sizes.entry(id).or_insert(0) += col.compressed_size();
                    }
                }
            }
        }
        Ok((out, stats))
    }

    /// Write accumulated rows as one file under `key_prefix` (a /data/
    /// directory key), returning the identity of the written object. The
    /// name carries a random per-flush UUID: equal-size batches from
    /// different transactions MUST NOT collide on one key, or the second
    /// PUT silently overwrites bytes the first snapshot still references
    /// (13-implementation-review blocker #1). The uuid is also the orphan
    /// GC identity (M4).
    ///
    /// # Errors
    ///
    /// Fails as [`Self::flush_bytes_with_stats`] does, and returns the storage
    /// error unchanged when the object cannot be created, an object already at
    /// that key included.
    pub fn write_file(
        &mut self,
        io: &StorageIo,
        key_prefix: &str,
        seq: usize,
    ) -> Result<WrittenFile, StorageError> {
        let rows = self.rows;
        let (bytes, stats) = self.flush_bytes_with_stats()?;
        let size = crate::num::recorded(bytes.len(), "data file size")?;
        let flush_id = uuid::Uuid::new_v4();
        let key = format!(
            "{}/{}-{}-{}.parquet",
            key_prefix.trim_end_matches('/'),
            rows,
            flush_id,
            seq
        );
        io.put_bytes_new(&key, bytes)?;
        Ok(WrittenFile {
            key,
            record_count: crate::num::recorded(rows, "data file row count")?,
            file_size_in_bytes: size,
            column_sizes: stats.column_sizes,
            value_counts: stats.value_counts,
            null_value_counts: stats.null_value_counts,
            lower_bounds: stats.lower_bounds,
            upper_bounds: stats.upper_bounds,
        })
    }
}

/// One cell of the FFI write row format (M2 slice 27b): the C side sends
/// typed JSON so no text formatting happens on the PG side. Bare values
/// map by column type (numbers, bools, strings); objects carry the
/// integer-typed forms the datum arithmetic gives us for free:
/// {"d": days-since-epoch} date, {"t": micros} time, {"ts": micros}
/// timestamp(tz), {"dec": "text"} decimal, {"u": "uuid"} uuid,
/// {"b": "\\x hex"} binary.
/// Parse one STORED segment row against `columns`, padding rows that predate
/// appended columns.
///
/// A ledger segment's rows are positional and were written with every
/// non-dropped column the relation had at the time. `ALTER TABLE ... ADD
/// COLUMN` appends its attribute, so an older row is a prefix of the current
/// column list: the cells it lacks belong to columns that did not exist when
/// it was written and read as NULL (the table format has no column defaults,
/// and the same row reads NULL from the table's files once published). A row
/// with MORE cells than columns — written under a column that has since been
/// dropped — is still an error: positions past a dropped middle column would
/// shift silently. Rows arriving from the executor keep the strict
/// [`parse_row_json`].
///
/// # Errors
///
/// Returns `StorageError::Config` when `row` is not a JSON array, when it has
/// more cells than `columns`, or when a cell does not parse as its column's
/// type.
pub fn parse_row_json_padded(
    columns: &[WriteColumn],
    row: &serde_json::Value,
) -> Result<Vec<CellValue>, StorageError> {
    parse_cells(columns, crate::staged::stored_cells(row, columns.len())?)
}

/// Parse one row arriving from the executor against `columns`.
///
/// # Errors
///
/// Returns `StorageError::Config` when `row` is not a JSON array, when its
/// length is not that of `columns`, or when a cell does not parse as its
/// column's type.
pub fn parse_row_json(
    columns: &[WriteColumn],
    row: &serde_json::Value,
) -> Result<Vec<CellValue>, StorageError> {
    let arr = row
        .as_array()
        .ok_or_else(|| StorageError::Config("write path: row is not a JSON array".into()))?;
    if arr.len() != columns.len() {
        return Err(StorageError::Config(format!(
            "write path: row has {} cells, schema has {} columns",
            arr.len(),
            columns.len()
        )));
    }
    parse_cells(columns, arr.iter())
}

fn parse_cells<'a>(
    columns: &[WriteColumn],
    cells: impl ExactSizeIterator<Item = &'a serde_json::Value>,
) -> Result<Vec<CellValue>, StorageError> {
    use IcebergType as IT;
    debug_assert_eq!(columns.len(), cells.len());
    columns
        .iter()
        .zip(cells)
        .map(|(col, cell)| {
            Ok(match (parse_cell(col, cell, true)?, &col.ty) {
                (Value::Int64(n), IT::Date) => CellValue::Str(format_date_days(n)),
                (Value::Int64(n), IT::Time) => CellValue::Str(format_time_us(n)),
                (Value::Int64(n), IT::Timestamp | IT::Timestamptz) => CellValue::TimestampMicros(n),
                (Value::Int64(n), _) => CellValue::Int64(n),
                (Value::Bool(v), _) => CellValue::Bool(v),
                (Value::Float64(v), _) => CellValue::Float64(v),
                (Value::Str(v), _) => CellValue::Str(v.to_owned()),
                (Value::Bytes(v), _) => CellValue::Bytes(v),
                (Value::Null, _) => CellValue::Null,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::parse_location;

    fn cols() -> Vec<WriteColumn> {
        vec![
            WriteColumn {
                name: "id".into(),
                ty: IcebergType::Long,
                field_id: None,
            },
            WriteColumn {
                name: "name".into(),
                ty: IcebergType::String,
                field_id: None,
            },
            WriteColumn {
                name: "at".into(),
                ty: IcebergType::Timestamp,
                field_id: None,
            },
        ]
    }

    /// A read has a type for it. The builder of a UUID would take its values.
    #[test]
    fn a_value_of_fixed_length_is_not_written() {
        for length in [4, 16] {
            let error = arrow_type(&IcebergType::Fixed(length)).unwrap_err();
            assert!(
                error.to_string().contains("unsupported type Fixed("),
                "{error}"
            );
        }
    }

    /// 13-review #8b: decimal text reconciles to the COLUMN's scale —
    /// the textual fractional digits used to become the unscaled value
    /// verbatim, silently rescaling the number (123.45 into a scale-3
    /// column read back as 12.345).
    #[test]
    fn decimal_scale_reconciles_to_column() {
        let cols = vec![WriteColumn {
            name: "amt".into(),
            ty: IcebergType::Decimal {
                precision: 10,
                scale: 3,
            },
            field_id: None,
        }];
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let mut w = BatchWriter::new(cols.clone()).unwrap();
        w.push(&[CellValue::Str("123.45".into())]).unwrap();
        let wf = w.write_file(&io, "table/data", 0).unwrap();
        let mut rows = crate::parquet::ParquetRows::open(&io, &wf.key, &["amt"]).unwrap();
        assert!(rows.advance().unwrap());
        match rows.value(0) {
            CellValue::Str(txt) => {
                assert_eq!(txt, "123.450", "value must land at scale 3");
            }
            other => panic!("expected decimal text, got {other:?}"),
        }
        // more fractional digits than the target scale: loud error, no
        // silent truncation
        let mut w2 = BatchWriter::new(cols).unwrap();
        assert!(w2.push(&[CellValue::Str("1.2345".into())]).is_err());
    }

    /// 13-review #8b: the WHOLE row validates before any builder mutates —
    /// a bad cell in the middle used to leave earlier builders advanced,
    /// misaligning every subsequent row in the batch.
    #[test]
    fn failed_row_does_not_corrupt_the_batch() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let mut w = BatchWriter::new(cols()).unwrap();
        // row 1 OK
        w.push(&[
            CellValue::Int64(1),
            CellValue::Str("ok".into()),
            CellValue::TimestampMicros(1),
        ])
        .unwrap();
        // row 2 has a BAD middle cell (int in a string column)
        assert!(w
            .push(&[
                CellValue::Int64(2),
                CellValue::Int64(99),
                CellValue::TimestampMicros(2),
            ])
            .is_err());
        // row 3 must land correctly aligned
        w.push(&[
            CellValue::Int64(3),
            CellValue::Str("after".into()),
            CellValue::TimestampMicros(3),
        ])
        .unwrap();
        let wf = w.write_file(&io, "table/data", 0).unwrap();
        assert_eq!(wf.record_count, 2, "failed row contributes nothing");
        let mut rows =
            crate::parquet::ParquetRows::open(&io, &wf.key, &["id", "name", "at"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Int64(1));
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Int64(3));
        assert_eq!(rows.value(1), CellValue::Str("after".into()));
        assert!(!rows.advance().unwrap());
    }

    /// Every refusal of `push` names its value, and none of them leaves a
    /// row behind.
    #[test]
    fn push_refuses_each_bad_value_with_its_message() {
        let decimal = IcebergType::Decimal {
            precision: 4,
            scale: 2,
        };
        for (ty, value, message) in [
            (
                IcebergType::Int,
                CellValue::Int64(i64::MAX),
                "write path: column c value Int64(9223372036854775807) overflows int32",
            ),
            (
                IcebergType::Date,
                CellValue::Str("nope".into()),
                "write path: bad date text \"nope\"",
            ),
            (
                IcebergType::Time,
                CellValue::Str("nope".into()),
                "write path: bad time text \"nope\"",
            ),
            (
                decimal.clone(),
                CellValue::Str("x".into()),
                "write path: bad decimal text \"x\"",
            ),
            (
                decimal.clone(),
                CellValue::Str("1.234".into()),
                "write path: decimal \"1.234\" has 3 fractional digits, \
                 column scale is 2 (losing digits is not allowed)",
            ),
            (
                decimal,
                CellValue::Str("123.45".into()),
                "write path: decimal \"123.45\" exceeds precision 4",
            ),
            (
                IcebergType::Uuid,
                CellValue::Str("nope".into()),
                "write path: bad uuid text \"nope\"",
            ),
            (
                IcebergType::Boolean,
                CellValue::Int64(1),
                "write path: column c got mismatched value Int64(1) (builder ",
            ),
        ] {
            let mut w = BatchWriter::new(vec![WriteColumn {
                name: "c".into(),
                ty,
                field_id: None,
            }])
            .unwrap();
            match w.push(&[value]) {
                Err(StorageError::Config(said)) => {
                    assert!(said.starts_with(message), "{said}");
                    assert!(said == message || message.ends_with("(builder "), "{said}");
                }
                other => panic!("expected {message}, got {other:?}"),
            }
            assert_eq!(w.num_rows(), 0, "{message}");
            match w.push(&[]) {
                Err(StorageError::Config(said)) => {
                    assert_eq!(said, "write path: row has 0 values, schema has 1 columns");
                }
                other => panic!("expected a refusal of the short row, got {other:?}"),
            }
            assert_eq!(w.num_rows(), 0);
        }
    }

    /// Perf ground truth (13-review robustness question: is row-JSON the
    /// write bottleneck, or is MessagePack/a binary format warranted?).
    /// #[ignore]d — timing is machine-relative; run explicitly:
    ///   cargo test -p pgdatalake-core --lib -- --ignored bench --nocapture
    #[test]
    #[ignore = "manual throughput benchmark; run explicitly"]
    fn bench_write_push_json_throughput() {
        let cols = vec![
            WriteColumn {
                name: "id".into(),
                ty: IcebergType::Long,
                field_id: None,
            },
            WriteColumn {
                name: "name".into(),
                ty: IcebergType::String,
                field_id: None,
            },
            WriteColumn {
                name: "at".into(),
                ty: IcebergType::Timestamptz,
                field_id: None,
            },
            WriteColumn {
                name: "amt".into(),
                ty: IcebergType::Decimal {
                    precision: 10,
                    scale: 3,
                },
                field_id: None,
            },
            WriteColumn {
                name: "flag".into(),
                ty: IcebergType::Boolean,
                field_id: None,
            },
        ];
        let rows_json: Vec<String> = (0..100_000)
            .map(|i| {
                let amount = format!("{}.{}", i % 10_000, i % 1_000);
                format!(
                    "[{},\"row-{i}\",{{\"ts\":{}}},{{\"dec\":\"{amount}\"}},{}]",
                    i,
                    1_700_000_000_000_000u64 + i,
                    i % 2 == 0
                )
            })
            .collect();
        let mut w = BatchWriter::new(cols.clone()).unwrap();
        // full pipeline per row, exactly what the C side pays today:
        // JSON text -> serde DOM -> typed cells -> arrow builders
        let t0 = std::time::Instant::now();
        for r in &rows_json {
            let v: serde_json::Value = serde_json::from_str(r).unwrap();
            let cells = parse_row_json(&cols, &v).unwrap();
            w.push(&cells).unwrap();
        }
        let dt = t0.elapsed();
        let nrows = rows_json.len();
        // arrow-builder append alone (any format must pay this)
        drop(w);
        let mut w2 = BatchWriter::new(cols.clone()).unwrap();
        let t1 = std::time::Instant::now();
        for i in 0..i64::try_from(nrows).unwrap() {
            w2.push(&[
                CellValue::Int64(i),
                CellValue::Str(format!("row-{i}")),
                CellValue::TimestampMicros(1_700_000_000_000_000 + i),
                CellValue::Str(format!("{}.{}", i % 10_000, i % 1_000)),
                CellValue::Bool(i % 2 == 0),
            ])
            .unwrap();
        }
        let builder_dt = t1.elapsed();
        let rows = crate::float_conv::usize_to_f64(nrows);
        println!(
            "write staging JSON pipeline: {} rows in {:?} = {:.0} rows/s \
             ({:.2}M cells/s); arrow-append-only floor: {:?} = {:.0} rows/s",
            nrows,
            dt,
            rows / dt.as_secs_f64(),
            rows * 5.0 / dt.as_secs_f64() / 1e6,
            builder_dt,
            rows / builder_dt.as_secs_f64(),
        );
    }

    /// TDD anchor (M2 slice 24): write -> read round-trip through OUR reader,
    /// including NULLs.
    #[test]
    fn write_read_roundtrip_with_nulls() {
        let dir = tempfile::tempdir().unwrap();
        // file:// stores are refused unless the test allowlist is set; this
        // is process-global, so every test that opens one must set it itself
        // rather than inherit it from whichever sibling happened to run first.
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut w = BatchWriter::new(cols()).unwrap();
        w.push(&[
            CellValue::Int64(1),
            CellValue::Str("alpha".into()),
            CellValue::TimestampMicros(1_700_000_000_000_000),
        ])
        .unwrap();
        w.push(&[CellValue::Int64(2), CellValue::Null, CellValue::Null])
            .unwrap();
        assert_eq!(w.num_rows(), 2);

        let wf = w.write_file(&io, "table/data", 0).unwrap();
        assert!(wf.key.starts_with("table/data/2-"), "{}", wf.key);
        assert_eq!(wf.record_count, 2);
        assert!(wf.file_size_in_bytes > 0);

        let mut rows =
            crate::parquet::ParquetRows::open(&io, &wf.key, &["id", "name", "at"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Int64(1));
        assert_eq!(rows.value(1), CellValue::Str("alpha".into()));
        assert_eq!(
            rows.value(2),
            CellValue::TimestampMicros(1_700_000_000_000_000)
        );
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(1), CellValue::Null);
        assert!(!rows.advance().unwrap());
    }

    /// One column of each type the matrix round-trips.
    fn type_matrix_columns() -> Vec<WriteColumn> {
        vec![
            WriteColumn {
                name: "b".into(),
                ty: IcebergType::Boolean,
                field_id: None,
            },
            WriteColumn {
                name: "i".into(),
                ty: IcebergType::Int,
                field_id: None,
            },
            WriteColumn {
                name: "f".into(),
                ty: IcebergType::Float,
                field_id: None,
            },
            WriteColumn {
                name: "d".into(),
                ty: IcebergType::Double,
                field_id: None,
            },
            WriteColumn {
                name: "day".into(),
                ty: IcebergType::Date,
                field_id: None,
            },
            WriteColumn {
                name: "t".into(),
                ty: IcebergType::Time,
                field_id: None,
            },
            WriteColumn {
                name: "dec".into(),
                ty: IcebergType::Decimal {
                    precision: 12,
                    scale: 2,
                },
                field_id: None,
            },
            WriteColumn {
                name: "u".into(),
                ty: IcebergType::Uuid,
                field_id: None,
            },
            WriteColumn {
                name: "bin".into(),
                ty: IcebergType::Binary,
                field_id: None,
            },
            // The two timestamp types were the hole in this matrix. Other
            // tests flush tz-less `timestamp` columns, but none flushed a
            // `timestamptz` column, so the tz-less-array-under-a-UTC-field
            // bug survived them all.
            WriteColumn {
                name: "ts".into(),
                ty: IcebergType::Timestamp,
                field_id: None,
            },
            WriteColumn {
                name: "tstz".into(),
                ty: IcebergType::Timestamptz,
                field_id: None,
            },
        ]
    }

    /// Type-matrix round trip: bool/int32/float/date/time/decimal/uuid/
    /// binary all survive write->read as canonical reader forms.
    #[test]
    fn write_read_type_matrix_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        // file:// stores are refused unless the test allowlist is set; this
        // is process-global, so every test that opens one must set it itself
        // rather than inherit it from whichever sibling happened to run first.
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut w = BatchWriter::new(type_matrix_columns()).unwrap();
        w.push(&[
            CellValue::Bool(true),
            CellValue::Int64(-42),
            CellValue::Float64(1.5),
            CellValue::Float64(-2.25),
            CellValue::Str("2026-11-19".into()),
            CellValue::Str("10:10:10.123456".into()),
            CellValue::Str("1234567890.12".into()),
            CellValue::Str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()),
            CellValue::Bytes(vec![0xde, 0xad]),
            CellValue::TimestampMicros(1_700_000_000_000_000),
            CellValue::TimestampMicros(1_700_000_000_000_000),
        ])
        .unwrap();
        let wf = w.write_file(&io, "t/data", 0).unwrap();

        let bytes = bytes::Bytes::from(io.get_bytes(&wf.key).unwrap());
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        assert_eq!(
            reader.parquet_schema().column(7).logical_type_ref(),
            Some(&parquet::basic::LogicalType::Uuid)
        );
        let mut rows = crate::parquet::ParquetRows::open(
            &io,
            &wf.key,
            &[
                "b", "i", "f", "d", "day", "t", "dec", "u", "bin", "ts", "tstz",
            ],
        )
        .unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Bool(true));
        assert_eq!(rows.value(1), CellValue::Int64(-42));
        assert_eq!(rows.value(3), CellValue::Float64(-2.25));
        assert_eq!(rows.value(4), CellValue::Str("2026-11-19".into()));
        assert_eq!(rows.value(5), CellValue::Str("10:10:10.123456".into()));
        assert_eq!(rows.value(6), CellValue::Str("1234567890.12".into()));
        assert_eq!(
            rows.value(7),
            CellValue::Str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into())
        );
        assert_eq!(rows.value(8), CellValue::Str("\\xdead".into()));
        assert_eq!(
            rows.value(9),
            CellValue::TimestampMicros(1_700_000_000_000_000)
        );
        assert_eq!(
            rows.value(10),
            CellValue::TimestampMicros(1_700_000_000_000_000)
        );
        assert!(!rows.advance().unwrap());

        // #183: a second row at the BC/AD boundary, read back through the
        // PER-ROW renderer (cell_from_arrow) — the path the UPDATE
        // row-version fetch and the COW rewrite use. The date text must be
        // PostgreSQL's spelling; the timestamp cells stay numeric here and
        // are spelled by format_timestamp_micros (pinned in bc_year_tests).
        let bc_instant = -755_687 * 86_400 * 1_000_000; // 0100-01-01 BC 00:00:00 UTC
        w.push(&[
            CellValue::Bool(false),
            CellValue::Int64(-43),
            CellValue::Float64(0.5),
            CellValue::Float64(2.25),
            CellValue::Str("0100-01-01 BC".into()),
            CellValue::Str("10:10:10.123456".into()),
            CellValue::Str("1234567890.12".into()),
            CellValue::Str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()),
            CellValue::Bytes(vec![0xde, 0xad]),
            CellValue::TimestampMicros(bc_instant),
            CellValue::TimestampMicros(bc_instant),
        ])
        .unwrap();
        let wf2 = w.write_file(&io, "t/data", 1).unwrap();
        let mut rows = crate::parquet::ParquetRows::open(
            &io,
            &wf2.key,
            &[
                "b", "i", "f", "d", "day", "t", "dec", "u", "bin", "ts", "tstz",
            ],
        )
        .unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(4), CellValue::Str("0100-01-01 BC".into()));
        assert_eq!(rows.value(9), CellValue::TimestampMicros(bc_instant));
        assert_eq!(rows.value(10), CellValue::TimestampMicros(bc_instant));
        assert!(!rows.advance().unwrap());
    }

    /// Regression (pilot, 2026-12): a `timestamptz` column could never
    /// flush. `arrow_type(Timestamptz)` projects `Timestamp(µs, "UTC")` into
    /// the schema, but the builder was the tz-less `TimestampMicrosecondBuilder`,
    /// so `RecordBatch::try_new` rejected the column on every publish:
    /// "column types must match schema types, expected Timestamp(µs, \"UTC\")
    /// but found Timestamp(µs)". The array must carry the SAME tz as the
    /// field, and the plain `timestamp` column must stay tz-less.
    #[test]
    fn timestamptz_column_flushes_tz_aware_array_matching_schema() {
        use crate::catalog::metadata::IcebergType as IT;

        // --- timestamptz: the exact production failure path ---
        let mut w = BatchWriter::new(vec![WriteColumn {
            name: "occurred_at".into(),
            ty: IT::Timestamptz,
            field_id: Some(1),
        }])
        .unwrap();
        w.push(&[CellValue::TimestampMicros(1_700_000_000_000_000)])
            .unwrap();
        w.push(&[CellValue::Null]).unwrap();
        // Before the fix this returned Err("... column types must match
        // schema types ...") and no file was ever produced.
        let (bytes, stats) = w.flush_bytes_with_stats().unwrap();

        let schema =
            parquet::arrow::arrow_reader::ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .schema()
                .clone();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "timestamptz must be written as a UTC-zoned microsecond array"
        );
        assert_eq!(schema.field(0).name(), "occurred_at");
        assert_eq!(stats.value_counts[&1], 2);
        assert_eq!(stats.null_value_counts[&1], 1);

        // --- timestamp: must stay tz-less (the other arm of the split) ---
        let mut w = BatchWriter::new(vec![WriteColumn {
            name: "written_at".into(),
            ty: IT::Timestamp,
            field_id: Some(2),
        }])
        .unwrap();
        w.push(&[CellValue::TimestampMicros(1_700_000_000_000_000)])
            .unwrap();
        let (bytes, _) = w.flush_bytes_with_stats().unwrap();
        let schema =
            parquet::arrow::arrow_reader::ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .schema()
                .clone();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamp must NOT acquire a timezone"
        );

        // --- both in one batch, interleaved with other columns ---
        let mut w = BatchWriter::new(vec![
            WriteColumn {
                name: "id".into(),
                ty: IT::Long,
                field_id: Some(1),
            },
            WriteColumn {
                name: "tstz".into(),
                ty: IT::Timestamptz,
                field_id: Some(2),
            },
            WriteColumn {
                name: "ts".into(),
                ty: IT::Timestamp,
                field_id: Some(3),
            },
        ])
        .unwrap();
        w.push(&[
            CellValue::Int64(7),
            CellValue::TimestampMicros(-1),
            CellValue::Null,
        ])
        .unwrap();
        let (bytes, _) = w.flush_bytes_with_stats().unwrap();
        let schema =
            parquet::arrow::arrow_reader::ArrowReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .schema()
                .clone();
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    /// Row-JSON cells map to canonical `CellValues` per column type (27b).
    #[test]
    fn parse_row_json_typed_cells() {
        use serde_json::json;
        let cols = vec![
            WriteColumn {
                name: "i".into(),
                ty: IcebergType::Long,
                field_id: None,
            },
            WriteColumn {
                name: "s".into(),
                ty: IcebergType::String,
                field_id: None,
            },
            WriteColumn {
                name: "d".into(),
                ty: IcebergType::Date,
                field_id: None,
            },
            WriteColumn {
                name: "ts".into(),
                ty: IcebergType::Timestamptz,
                field_id: None,
            },
            WriteColumn {
                name: "dec".into(),
                ty: IcebergType::Decimal {
                    precision: 12,
                    scale: 2,
                },
                field_id: None,
            },
            WriteColumn {
                name: "u".into(),
                ty: IcebergType::Uuid,
                field_id: None,
            },
            WriteColumn {
                name: "b".into(),
                ty: IcebergType::Binary,
                field_id: None,
            },
        ];
        let row = parse_row_json(
            &cols,
            &json!([5, "hi", {"d": 20000}, {"ts": 1_700_000_000_000_000i64},
                    {"dec": "12.34"}, {"u": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
                    {"b": "\\xdead"}]),
        )
        .unwrap();
        assert_eq!(row[0], CellValue::Int64(5));
        assert_eq!(row[1], CellValue::Str("hi".into()));
        assert_eq!(row[2], CellValue::Str("2024-10-04".into()));
        assert_eq!(row[3], CellValue::TimestampMicros(1_700_000_000_000_000));
        assert_eq!(row[4], CellValue::Str("12.34".into()));
        assert_eq!(
            row[5],
            CellValue::Str("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into())
        );
        assert_eq!(row[6], CellValue::Bytes(vec![0xde, 0xad]));

        // NULL + arity + type mismatches
        let row = parse_row_json(
            &cols,
            &json!([null, "", {"d": 0}, {"ts": 0}, {"dec": "0"}, {"u": "x"}, {"b": "\\x00"}]),
        )
        .unwrap();
        assert_eq!(row[0], CellValue::Null);
        assert!(parse_row_json(&cols, &json!([1, 2])).is_err());
        // a stored segment row that predates appended columns is a prefix of
        // the column list: it reads with NULLs for the columns it lacks; a
        // row with more cells than columns (a column dropped since) stays an
        // error
        let padded = parse_row_json_padded(&cols, &json!([1, "hi", {"d": 20000}])).unwrap();
        assert_eq!(padded.len(), cols.len());
        assert_eq!(padded[0], CellValue::Int64(1));
        assert_eq!(padded[1], CellValue::Str("hi".into()));
        assert_eq!(padded[2], CellValue::Str("2024-10-04".into()));
        assert!(padded[3..].iter().all(|c| matches!(c, CellValue::Null)));
        assert!(parse_row_json_padded(
            &cols,
            &json!([1, "hi", {"d": 20000}, {"ts": 0}, {"dec": "0"}, {"u": "x"}, {"b": "\\x00"}, 9])
        )
        .is_err());
        assert!(parse_row_json(
            &cols,
            &json!(["x", "", {"d": 0}, {"ts": 0}, {"dec": "0"}, {"u": "x"}, {"b": "\\x00"}])
        )
        .is_err());
    }

    /// Date formatter round-trips through `parse_date_days` (Hinnant
    /// `civil_from_days` / `days_from_civil` are inverses).
    #[test]
    fn format_date_roundtrips() {
        for (y, m, d) in [(1970, 1, 1), (2024, 10, 4), (2000, 2, 29), (1969, 12, 31)] {
            let days = days_from_civil(y, m, d);
            let text = format_date_days(days);
            assert_eq!(text, format!("{y:04}-{m:02}-{d:02}"), "{y}-{m}-{d}");
            assert_eq!(parse_date_days(&text), Some(i32::try_from(days).unwrap()));
        }
    }

    /// A day count past 32 bits is not refused: it keeps its low 32 bits.
    /// PostgreSQL's own dates end before either limit.
    #[test]
    fn a_date_past_the_32_bit_day_count_wraps() {
        assert_eq!(parse_date_days("5881580-07-11"), Some(i32::MAX));
        assert_eq!(parse_date_days("5881580-07-12"), Some(i32::MIN));
        assert_eq!(parse_date_days("5877642-06-23 BC"), Some(i32::MIN));
        assert_eq!(parse_date_days("5877642-06-22 BC"), Some(i32::MAX));
        assert_eq!(parse_date_days("11761191-01-21"), Some(0));
    }

    /// Years before 1 CE round-trip through PostgreSQL's spelling: the
    /// civil year is astronomical (0 = 1 BC), the text is `1 - y` with a
    /// ` BC` suffix, and the parser maps it back (#183).
    #[test]
    fn format_date_roundtrips_bc() {
        for (astronomical, spelled) in [
            (-4712, "4713-01-01 BC"),
            (-99, "0100-01-01 BC"),
            (0, "0001-01-01 BC"),
        ] {
            let days = days_from_civil(astronomical, 1, 1);
            assert_eq!(format_date_days(days), spelled);
            assert_eq!(
                parse_date_days(spelled),
                Some(i32::try_from(days).unwrap()),
                "{spelled}"
            );
        }
        assert_eq!(parse_date_days("0001-01-01"), Some(-719_162));
        // no year 0 in PostgreSQL's spelling, and nothing else trailing
        assert_eq!(parse_date_days("0000-01-01 BC"), None);
        assert_eq!(parse_date_days("0001-01-01 BC extra"), None);
        // the same digits without ` BC` are a different, AD day
        assert_eq!(
            parse_date_days("4713-01-01"),
            Some(i32::try_from(days_from_civil(4713, 1, 1)).unwrap())
        );
        assert_ne!(parse_date_days("4713-01-01"), Some(-2_440_550));
    }

    /// The accumulator accepts many rows before one flush (insert batching).
    #[test]
    fn flush_drains_accumulated_rows() {
        let dir = tempfile::tempdir().unwrap();
        // file:// stores are refused unless the test allowlist is set; this
        // is process-global, so every test that opens one must set it itself
        // rather than inherit it from whichever sibling happened to run first.
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let mut w = BatchWriter::new(cols()).unwrap();
        for i in 0..1000i64 {
            w.push(&[CellValue::Int64(i), CellValue::Null, CellValue::Null])
                .unwrap();
        }
        let wf = w.write_file(&io, "t/data", 7).unwrap();
        assert_eq!(wf.record_count, 1000);
        let mut rows = crate::parquet::ParquetRows::open(&io, &wf.key, &["id"]).unwrap();
        let mut seen = 0;
        while rows.advance().unwrap() {
            seen += 1;
        }
        assert_eq!(seen, 1000);
    }

    /// M3-R2 (13-review: pruning inert on our tables): `write_file` must
    /// collect per-column stats — value/null counts, min/max bounds
    /// serialized per the Iceberg single-value table (LE ints/floats,
    /// UTF-8 strings) keyed by FIELD ID — so the manifest entries carry
    /// prunable bounds. Byte-exact expectations.
    #[test]
    fn write_file_collects_column_stats() {
        use crate::catalog::metadata::IcebergType as IT;
        use crate::storage::{parse_location, StorageIo};
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let loc = format!("file://{}", dir.path().display());
        let io = StorageIo::open(&parse_location(&loc).unwrap(), None).unwrap();
        std::fs::create_dir_all(dir.path().join("data")).unwrap();

        let mut w = BatchWriter::new(vec![
            WriteColumn {
                name: "id".into(),
                ty: IT::Long,
                field_id: Some(1),
            },
            WriteColumn {
                name: "score".into(),
                ty: IT::Double,
                field_id: Some(2),
            },
            WriteColumn {
                name: "name".into(),
                ty: IT::String,
                field_id: Some(3),
            },
            // #153: both timestamp types used to leave this map without bounds
            WriteColumn {
                name: "ts".into(),
                ty: IT::Timestamp,
                field_id: Some(4),
            },
            WriteColumn {
                name: "tstz".into(),
                ty: IT::Timestamptz,
                field_id: Some(5),
            },
        ])
        .unwrap();
        let t0 = 1_700_000_000_000_000i64;
        let t1 = 1_600_000_000_000_000i64;
        let t2 = 1_800_000_000_000_000i64;
        w.push(&[
            CellValue::Int64(10),
            CellValue::Null,
            CellValue::Str("zebra".into()),
            CellValue::TimestampMicros(t0),
            CellValue::TimestampMicros(t0),
        ])
        .unwrap();
        w.push(&[
            CellValue::Int64(2),
            CellValue::Float64(1.5),
            CellValue::Str("apple".into()),
            CellValue::TimestampMicros(t1),
            CellValue::Null,
        ])
        .unwrap();
        w.push(&[
            CellValue::Int64(7),
            CellValue::Float64(9.25),
            CellValue::Str("mango".into()),
            CellValue::TimestampMicros(t2),
            CellValue::TimestampMicros(t2),
        ])
        .unwrap();

        let wf = w
            .write_file(&io, &format!("{}/data", dir.path().display()), 0)
            .unwrap();

        // counts: 3 values each, one null in `score`... (null is in col 2? col "score" row0)
        assert_eq!(wf.value_counts[&1], 3);
        assert_eq!(wf.value_counts[&3], 3);
        // score has one NULL (row 0) — excluded from bounds, counted here
        assert_eq!(wf.null_value_counts[&2], 1);
        assert_eq!(wf.null_value_counts[&1], 0);
        assert_eq!(wf.null_value_counts[&3], 0);

        // bounds: id in [2, 10], score in [1.5, 9.25], name in ["apple", "zebra"]
        assert_eq!(wf.lower_bounds[&1], 2i64.to_le_bytes().to_vec());
        assert_eq!(wf.upper_bounds[&1], 10i64.to_le_bytes().to_vec());
        assert_eq!(wf.lower_bounds[&2], 1.5f64.to_le_bytes().to_vec());
        assert_eq!(wf.upper_bounds[&2], 9.25f64.to_le_bytes().to_vec());
        assert_eq!(wf.lower_bounds[&3], b"apple".to_vec());
        assert_eq!(wf.upper_bounds[&3], b"zebra".to_vec());

        // #153: LE i64 unix micros for both timestamp types; the timestamptz
        // NULL (row 1) is excluded from the bounds and counted
        assert_eq!(wf.lower_bounds[&4], t1.to_le_bytes().to_vec());
        assert_eq!(wf.upper_bounds[&4], t2.to_le_bytes().to_vec());
        assert_eq!(wf.null_value_counts[&4], 0);
        assert_eq!(wf.lower_bounds[&5], t0.to_le_bytes().to_vec());
        assert_eq!(wf.upper_bounds[&5], t2.to_le_bytes().to_vec());
        assert_eq!(wf.null_value_counts[&5], 1);

        // column_sizes present for every field and positive (footer-derived)
        for id in [1i64, 2, 3, 4, 5] {
            assert!(*wf.column_sizes.get(&id).unwrap_or(&0) > 0, "col {id} size");
        }
    }

    /// Nulls excluded from bounds, all-null columns omit bounds entirely,
    /// and NaN floats never poison min/max (spec: bounds skip NaN).
    #[test]
    fn write_file_stats_handle_nulls_and_nan() {
        use crate::catalog::metadata::IcebergType as IT;
        use crate::storage::{parse_location, StorageIo};
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let loc = format!("file://{}", dir.path().display());
        let io = StorageIo::open(&parse_location(&loc).unwrap(), None).unwrap();
        std::fs::create_dir_all(dir.path().join("data")).unwrap();

        let mut w = BatchWriter::new(vec![
            WriteColumn {
                name: "x".into(),
                ty: IT::Double,
                field_id: Some(1),
            },
            WriteColumn {
                name: "gone".into(),
                ty: IT::Int,
                field_id: Some(2),
            },
        ])
        .unwrap();
        w.push(&[CellValue::Float64(f64::NAN), CellValue::Null])
            .unwrap();
        w.push(&[CellValue::Float64(4.0), CellValue::Null]).unwrap();
        let wf = w
            .write_file(&io, &format!("{}/data", dir.path().display()), 0)
            .unwrap();

        assert_eq!(wf.null_value_counts[&2], 2, "all-null int column");
        assert!(
            !wf.lower_bounds.contains_key(&2),
            "all-null column omits bounds"
        );
        assert_eq!(
            wf.lower_bounds[&1],
            4.0f64.to_le_bytes().to_vec(),
            "NaN excluded from min; 4.0 is the lower bound"
        );
        assert_eq!(wf.upper_bounds[&1], 4.0f64.to_le_bytes().to_vec());
    }
}
