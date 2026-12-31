//! Iceberg column metrics for flat Arrow arrays.
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

/// Per-file manifest metric maps (keyed by field ID).
#[derive(Default, Debug, Clone)]
pub struct ColumnStats {
    pub column_sizes: std::collections::BTreeMap<i64, i64>,
    pub value_counts: std::collections::BTreeMap<i64, i64>,
    pub null_value_counts: std::collections::BTreeMap<i64, i64>,
    pub lower_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
    pub upper_bounds: std::collections::BTreeMap<i64, Vec<u8>>,
}

/// Bounds of a string column: the smallest and largest value in byte
/// order, NULLs skipped; None for an all-null column.
fn utf8_bounds(col: &Arc<dyn arrow::array::Array>) -> Option<(Vec<u8>, Vec<u8>)> {
    use arrow::array::{Array as _, StringArray};
    let a = col.as_any().downcast_ref::<StringArray>()?;
    let mut lo: Option<&str> = None;
    let mut hi: Option<&str> = None;
    for i in 0..a.len() {
        if a.is_null(i) {
            continue;
        }
        let v = a.value(i);
        match lo {
            None => {
                lo = Some(v);
                hi = Some(v);
            }
            Some(l) => {
                if v.as_bytes() < l.as_bytes() {
                    lo = Some(v);
                }
                if v.as_bytes() > hi.unwrap().as_bytes() {
                    hi = Some(v);
                }
            }
        }
    }
    lo.map(|l| (l.as_bytes().to_vec(), hi.unwrap().as_bytes().to_vec()))
}

/// Min/max bounds of one typed arrow column, serialized per the Iceberg
/// spec's single-value table: int/date 4-byte LE, long/time/timestamp
/// 8-byte LE, float/double LE IEEE, string UTF-8 bytes (byte order).
/// NULLs are skipped; NaN floats are skipped (spec: bounds must not be
/// NaN); an all-null/all-NaN column yields None (bounds omitted —
/// conservative keep on read, never a misread). Bool/binary/decimal/
/// uuid yield None (this reader's prune decoder doesn't compare them
/// yet — omitting is always safe).
fn column_bounds(ty: &DataType, col: &Arc<dyn arrow::array::Array>) -> Option<(Vec<u8>, Vec<u8>)> {
    use arrow::array::{
        Array as _, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
        Time64MicrosecondArray, TimestampMicrosecondArray,
    };
    macro_rules! prim_minmax {
        ($a:ty, $t:ty, $enc:expr) => {{
            let a = col.as_any().downcast_ref::<$a>()?;
            let mut lo: Option<$t> = None;
            let mut hi: Option<$t> = None;
            for i in 0..a.len() {
                if a.is_null(i) {
                    continue;
                }
                let v = a.value(i);
                match lo {
                    None => {
                        lo = Some(v);
                        hi = Some(v);
                    }
                    Some(l) => {
                        if v < l {
                            lo = Some(v);
                        }
                        if v > hi.unwrap() {
                            hi = Some(v);
                        }
                    }
                }
            }
            lo.and_then(|l| hi.map(|h| ($enc(l), $enc(h))))
        }};
    }
    macro_rules! float_minmax {
        ($a:ty, $t:ty) => {{
            let a = col.as_any().downcast_ref::<$a>()?;
            let mut lo: Option<$t> = None;
            let mut hi: Option<$t> = None;
            for i in 0..a.len() {
                if a.is_null(i) {
                    continue;
                }
                let v = a.value(i);
                if v.is_nan() {
                    continue; // spec: bounds exclude NaN
                }
                match lo {
                    None => {
                        lo = Some(v);
                        hi = Some(v);
                    }
                    Some(l) => {
                        if v.total_cmp(&l).is_lt() {
                            lo = Some(v);
                        }
                        if v.total_cmp(&hi.unwrap()).is_gt() {
                            hi = Some(v);
                        }
                    }
                }
            }
            lo.map(|l| {
                let h = hi.unwrap_or(l);
                (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec())
            })
        }};
    }
    match ty {
        DataType::Int32 => prim_minmax!(Int32Array, i32, |v: i32| v.to_le_bytes().to_vec()),
        DataType::Int64 => prim_minmax!(Int64Array, i64, |v: i64| v.to_le_bytes().to_vec()),
        // Timestamps are their own arrow primitive (TimestampMicrosecondArray,
        // tz-aware or not), NOT an Int64Array: the arm this replaced lumped
        // all three types into one Int64Array downcast, which returned None
        // for every timestamp column, so neither type ever got bounds and
        // was never file-pruned (#153). The Iceberg bound is the same LE i64
        // micros the reader's decode_bound already expects for both.
        DataType::Timestamp(_, _) => {
            prim_minmax!(TimestampMicrosecondArray, i64, |v: i64| v
                .to_le_bytes()
                .to_vec())
        }
        DataType::Date32 => prim_minmax!(Date32Array, i32, |v: i32| v.to_le_bytes().to_vec()),
        DataType::Time64(_) => prim_minmax!(Time64MicrosecondArray, i64, |v: i64| v
            .to_le_bytes()
            .to_vec()),
        // timestamp arrays are their own primitive types on the write side
        // (mirror of the read-side downcast quirk)
        DataType::Utf8 => utf8_bounds(col),
        DataType::Float32 => float_minmax!(Float32Array, f32),
        DataType::Float64 => float_minmax!(Float64Array, f64),
        _ => None,
    }
}

fn compare(ty: &DataType, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    // Both slices come from column_bounds on this same, frozen schema.
    macro_rules! value {
        ($t:ty,$v:expr) => {
            <$t>::from_le_bytes($v.try_into().expect("typed column bound"))
        };
    }
    match ty {
        DataType::Int32 | DataType::Date32 => value!(i32, a).cmp(&value!(i32, b)),
        DataType::Int64 | DataType::Time64(_) | DataType::Timestamp(_, _) => {
            value!(i64, a).cmp(&value!(i64, b))
        }
        DataType::Float32 => value!(f32, a).total_cmp(&value!(f32, b)),
        DataType::Float64 => value!(f64, a).total_cmp(&value!(f64, b)),
        DataType::Utf8 => a.cmp(b),
        _ => unreachable!("unsupported type produced a bound"),
    }
}

impl ColumnStats {
    /// Compute metrics for annotated columns. Untagged columns in legacy
    /// non-Iceberg files have no manifest key.
    ///
    /// # Errors
    ///
    /// Returns a message when a column carries a `PARQUET:field_id` that is not
    /// a positive integer or that another column also carries.
    pub fn from_batch(batch: &RecordBatch) -> Result<Self, String> {
        let mut ids = std::collections::BTreeSet::new();
        for field in batch.schema().fields() {
            if field.metadata().contains_key("PARQUET:field_id")
                && !super::field_id(field).is_some_and(|id| ids.insert(id))
            {
                return Err("missing or duplicate metric field ID".into());
            }
        }
        let mut stats = Self::default();
        stats.observe(batch)?;
        Ok(stats)
    }

    pub(crate) fn observe(&mut self, batch: &RecordBatch) -> Result<(), String> {
        for (field, arr) in batch.schema().fields().iter().zip(batch.columns()) {
            let Some(id) = super::field_id(field) else {
                continue;
            };
            let count = |n: usize| i64::try_from(n).map_err(|_| "column length exceeds i64");
            *self.value_counts.entry(id).or_default() += count(arr.len())?;
            *self.null_value_counts.entry(id).or_default() += count(arr.null_count())?;
            let ty = field.data_type();
            if let Some((lo, hi)) = column_bounds(ty, arr) {
                if self
                    .lower_bounds
                    .get(&id)
                    .is_none_or(|old| compare(ty, &lo, old).is_lt())
                {
                    self.lower_bounds.insert(id, lo);
                }
                if self
                    .upper_bounds
                    .get(&id)
                    .is_none_or(|old| compare(ty, &hi, old).is_gt())
                {
                    self.upper_bounds.insert(id, hi);
                }
            }
        }
        Ok(())
    }
}
#[cfg(test)]
#[path = "bounds_tests.rs"]
mod tests;
