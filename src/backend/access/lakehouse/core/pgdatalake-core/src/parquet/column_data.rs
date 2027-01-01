//! What one column of a batch holds for PostgreSQL, and the one table that
//! says which Arrow type becomes which of them.
#[cfg(any(test, feature = "host-integration"))]
use super::BatchKind;
use super::{
    cell_from_arrow, column_micros, format_decimal128, per_row, rendered_spans, text_spans,
    BatchColumnView, BatchSpan, CellValue, MILLISECONDS, SECONDS,
};
use crate::storage::StorageError;
use arrow::array::{Array as _, ArrayRef};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, TimeUnit};

/// The values of one column, one slot a physical row. A variant is a kind of
/// the C interface together with the one buffer that kind reads, so a column
/// cannot name one kind and fill the buffer of another. A fixed-width variant
/// that matches its Arrow array shares the array's allocation, slice offset
/// included. Widening and conversions own a new buffer. Spans point into the
/// Arrow array, or into the text a rendered column owns.
#[derive(Debug)]
pub enum ColumnData {
    /// One byte a row, 0 or 1.
    Bool(Vec<u8>),
    /// 64-bit integers: Int64 and Date64 as stored, Int32 widened.
    Int64(ScalarBuffer<i64>),
    /// 64-bit floats: Float64 as stored, Float32 widened.
    Float64(ScalarBuffer<f64>),
    /// Microseconds since the epoch, from any timestamp unit.
    TimestampUs(ScalarBuffer<i64>),
    /// UTF-8 of the array itself.
    Text(Vec<BatchSpan>),
    /// Bytes of the array itself. An interior NUL is allowed.
    Bytes(Vec<BatchSpan>),
    /// Days since 1970-01-01, widened to 64 bits.
    Date32(ScalarBuffer<i64>),
    /// Text for the type's input function. `spans` lead into `text`.
    Rendered {
        spans: Vec<BatchSpan>,
        text: Vec<String>,
    },
    /// A decimal whose every live value fits 64 bits: the value of a row is
    /// `unscaled * 10^(-scale)`, and the scale is zero or more.
    Decimal64 {
        unscaled: ScalarBuffer<i64>,
        scale: i32,
    },
}

/// One column as the C structure states it. Each is read from the same
/// variant, so none can disagree with another. The reader without the C
/// interface has no use for it and is built without it.
#[cfg(any(test, feature = "host-integration"))]
#[derive(Clone, Copy, Debug)]
pub(crate) struct ColumnForC {
    pub kind: BatchKind,
    /// Zero for every kind but a decimal.
    pub decimal_scale: i32,
    /// The fixed-width values, or NULL for a kind that C reads by span.
    pub values: *const std::ffi::c_void,
    /// The spans, or NULL for a kind that C reads by value.
    pub spans: *const BatchSpan,
}

impl ColumnData {
    /// Rendered text and the spans that lead into it.
    fn rendered(text: Vec<String>) -> Self {
        Self::Rendered {
            spans: rendered_spans(&text),
            text,
        }
    }
}

#[cfg(any(test, feature = "host-integration"))]
impl ColumnData {
    /// The kind, the values, the scale and the spans of this column for C:
    /// the only place that derives any of them.
    #[must_use]
    pub(crate) fn for_c(&self) -> ColumnForC {
        let by_value = |kind, values: *const std::ffi::c_void, decimal_scale| ColumnForC {
            kind,
            decimal_scale,
            values,
            spans: std::ptr::null(),
        };
        let by_span = |kind, spans: &Vec<BatchSpan>| ColumnForC {
            kind,
            decimal_scale: 0,
            values: std::ptr::null(),
            spans: spans.as_ptr(),
        };
        match self {
            Self::Bool(values) => by_value(BatchKind::Bool, values.as_ptr().cast(), 0),
            Self::Int64(values) => by_value(BatchKind::Int64, values.as_ptr().cast(), 0),
            Self::Float64(values) => by_value(BatchKind::Float64, values.as_ptr().cast(), 0),
            Self::TimestampUs(values) => {
                by_value(BatchKind::TimestampUs, values.as_ptr().cast(), 0)
            }
            Self::Text(spans) => by_span(BatchKind::Text, spans),
            Self::Bytes(spans) => by_span(BatchKind::Bytes, spans),
            Self::Date32(values) => by_value(BatchKind::Date32, values.as_ptr().cast(), 0),
            Self::Rendered { spans, .. } => by_span(BatchKind::Rendered, spans),
            Self::Decimal64 { unscaled, scale } => {
                by_value(BatchKind::Decimal64, unscaled.as_ptr().cast(), *scale)
            }
        }
    }
}

#[cfg(any(test, feature = "host-integration"))]
impl BatchColumnView {
    /// The kind C is told, derived from the values the column holds.
    #[must_use]
    pub fn kind(&self) -> BatchKind {
        self.data.for_c().kind
    }

    /// The scale of a decimal column, and zero for any other.
    #[must_use]
    pub fn decimal_scale(&self) -> i32 {
        self.data.for_c().decimal_scale
    }
}

/// Each accessor names every variant. A new one does not compile until each
/// of them says whether it holds that buffer.
impl BatchColumnView {
    /// The byte a row of a boolean column. Empty for any other.
    #[must_use]
    pub fn bools(&self) -> &[u8] {
        match &self.data {
            ColumnData::Bool(values) => values,
            ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. } => &[],
        }
    }

    /// The 64-bit integer a row of an integer, timestamp, date or 64-bit
    /// decimal column. Empty for any other.
    #[must_use]
    pub fn i64s(&self) -> &[i64] {
        match &self.data {
            ColumnData::Int64(values)
            | ColumnData::TimestampUs(values)
            | ColumnData::Date32(values)
            | ColumnData::Decimal64 {
                unscaled: values, ..
            } => values,
            ColumnData::Bool(_)
            | ColumnData::Float64(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Rendered { .. } => &[],
        }
    }

    /// The 64-bit float a row of a float column. Empty for any other.
    #[must_use]
    pub fn f64s(&self) -> &[f64] {
        match &self.data {
            ColumnData::Float64(values) => values,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. } => &[],
        }
    }

    /// The span a row of a text, binary or rendered column. Empty for any
    /// other.
    #[must_use]
    pub fn spans(&self) -> &[BatchSpan] {
        match &self.data {
            ColumnData::Text(spans)
            | ColumnData::Bytes(spans)
            | ColumnData::Rendered { spans, .. } => spans,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Date32(_)
            | ColumnData::Decimal64 { .. } => &[],
        }
    }

    /// The text a row that a rendered column owns. Empty for any other.
    #[must_use]
    pub fn rendered(&self) -> &[String] {
        match &self.data {
            ColumnData::Rendered { text, .. } => text,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Decimal64 { .. } => &[],
        }
    }
}

/// The mapping table: what the column of `array` holds for PostgreSQL.
/// `nulls` is the byte a row that the caller made from the same array, and
/// only the rows of `live` are checked or rendered. Fixed-width types other
/// than the two borrowed ones go through `per_row`.
pub(super) fn column_data(
    array: &ArrayRef,
    nulls: &[u8],
    live: &[u32],
    name: Option<&String>,
) -> Result<ColumnData, StorageError> {
    use arrow::datatypes as dt;
    let rows = array.len();
    Ok(match array.data_type() {
        DataType::Boolean => {
            let a = array
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .expect("boolean array");
            ColumnData::Bool(per_row(rows, live, |r| u8::from(a.value(r))))
        }
        DataType::Int32 => ColumnData::Int64(widened::<dt::Int32Type, _>(array, live)),
        DataType::Int64 => ColumnData::Int64(shared::<dt::Int64Type>(array)),
        DataType::Date64 => ColumnData::Int64(shared::<dt::Date64Type>(array)),
        DataType::Float32 => ColumnData::Float64(widened::<dt::Float32Type, _>(array, live)),
        DataType::Float64 => ColumnData::Float64(shared::<dt::Float64Type>(array)),
        DataType::Decimal128(_, scale) if *scale >= 0 => decimal(array, *scale, nulls, live),
        DataType::Timestamp(unit, _) => ColumnData::TimestampUs(
            timestamp_micros(array, *unit, nulls, live).map_err(|beyond| beyond.refusal(name))?,
        ),
        DataType::Date32 => ColumnData::Date32(widened::<dt::Date32Type, _>(array, live)),
        DataType::Utf8 => ColumnData::Text(text::<i32>(array, live, name)?),
        DataType::LargeUtf8 => ColumnData::Text(text::<i64>(array, live, name)?),
        DataType::Binary => ColumnData::Bytes(bytes::<i32>(array, nulls, live)),
        DataType::LargeBinary => ColumnData::Bytes(bytes::<i64>(array, nulls, live)),
        // date/time/decimal/uuid/fixed-binary: the same
        // cell_from_arrow rendering as the per-row path, once
        // per batch instead of once per row
        _ => rendered(array, live, name)?,
    })
}

/// The values of a fixed-width array as stored.
fn primitive<T: arrow::datatypes::ArrowPrimitiveType>(
    array: &ArrayRef,
) -> &ScalarBuffer<T::Native> {
    array
        .as_any()
        .downcast_ref::<arrow::array::PrimitiveArray<T>>()
        .expect("an array of its own type")
        .values()
}

/// 64-bit values, shared with the array: no copy, and its slice offset kept.
fn shared<T: arrow::datatypes::ArrowPrimitiveType>(array: &ArrayRef) -> ScalarBuffer<T::Native> {
    primitive::<T>(array).clone()
}

/// 32-bit values widened to 64 bits in a buffer of the view's own.
fn widened<T, W>(array: &ArrayRef, live: &[u32]) -> ScalarBuffer<W>
where
    T: arrow::datatypes::ArrowPrimitiveType,
    W: arrow::datatypes::ArrowNativeType + Default + From<T::Native>,
{
    let values = primitive::<T>(array);
    per_row(array.len(), live, |r| W::from(values[r])).into()
}

/// Decimals of a non-negative scale: 64-bit when every live value fits,
/// rendered otherwise.
fn decimal(array: &ArrayRef, scale: i8, nulls: &[u8], live: &[u32]) -> ColumnData {
    let vals = primitive::<arrow::datatypes::Decimal128Type>(array);
    let rows = array.len();
    let mut unscaled = vec![0i64; rows];
    let mut all_fit = true;
    for r in live.iter().map(|&r| r as usize) {
        if nulls[r] == 0 {
            let Ok(v) = i64::try_from(vals[r]) else {
                all_fit = false;
                break;
            };
            unscaled[r] = v;
        }
    }
    if all_fit {
        return ColumnData::Decimal64 {
            unscaled: unscaled.into(),
            scale: i32::from(scale),
        };
    }
    drop(unscaled);
    let mut text = vec![String::new(); rows];
    for r in live.iter().map(|&r| r as usize) {
        if nulls[r] == 0 {
            text[r] = format_decimal128(vals[r], scale);
        }
    }
    ColumnData::rendered(text)
}

/// Timestamps in microseconds: exactly `cell_from_arrow`'s rules for each
/// unit (doc 05 §4). Temporal arrays are their own primitive types.
fn timestamp_micros(
    array: &ArrayRef,
    unit: TimeUnit,
    nulls: &[u8],
    live: &[u32],
) -> Result<ScalarBuffer<i64>, super::TimestampOverflow> {
    use arrow::datatypes as dt;
    let scaled: Vec<i64> = match unit {
        TimeUnit::Second => column_micros(
            primitive::<dt::TimestampSecondType>(array),
            SECONDS,
            nulls,
            live,
        )?,
        TimeUnit::Millisecond => column_micros(
            primitive::<dt::TimestampMillisecondType>(array),
            MILLISECONDS,
            nulls,
            live,
        )?,
        TimeUnit::Microsecond => primitive::<dt::TimestampMicrosecondType>(array).to_vec(),
        TimeUnit::Nanosecond => {
            let v = primitive::<dt::TimestampNanosecondType>(array);
            per_row(array.len(), live, |r| v[r] / 1_000)
        }
    };
    Ok(scaled.into())
}

/// Text, borrowed from the array.
fn text<O: arrow::array::OffsetSizeTrait>(
    array: &ArrayRef,
    live: &[u32],
    name: Option<&String>,
) -> Result<Vec<BatchSpan>, StorageError> {
    let a = array
        .as_any()
        .downcast_ref::<arrow::array::GenericStringArray<O>>()
        .expect("utf8");
    text_spans(a, live, name)
}

/// Binary, borrowed from the array.
fn bytes<O: arrow::array::OffsetSizeTrait>(
    array: &ArrayRef,
    nulls: &[u8],
    live: &[u32],
) -> Vec<BatchSpan> {
    let a = array
        .as_any()
        .downcast_ref::<arrow::array::GenericBinaryArray<O>>()
        .expect("binary");
    let mut spans = vec![BatchSpan::of(&[]); array.len()];
    for r in live.iter().map(|&r| r as usize) {
        if nulls[r] == 0 {
            spans[r] = BatchSpan::of(a.value(r));
        }
    }
    spans
}

/// Every other type, rendered as text.
fn rendered(
    array: &ArrayRef,
    live: &[u32],
    name: Option<&String>,
) -> Result<ColumnData, StorageError> {
    let mut text = vec![String::new(); array.len()];
    for r in live.iter().map(|&r| r as usize) {
        let s = match cell_from_arrow(array, r).map_err(|beyond| beyond.refusal(name))? {
            CellValue::Str(s) => s,
            CellValue::Null => String::new(),
            other => {
                let error = StorageError::Decode(format!(
                    "batch render: unexpected cell {:?} for column {:?}",
                    other,
                    name.map_or("", String::as_str)
                ));
                return Err(error);
            }
        };
        text[r] = s;
    }
    Ok(ColumnData::rendered(text))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each variant names its kind, hands C one pointer of the two, and is
    /// empty to every accessor of a buffer it does not hold.
    #[test]
    fn each_variant_hands_out_its_own_buffer_and_no_other() {
        let ints = || ScalarBuffer::from(vec![7_i64]);
        let spans = || vec![BatchSpan::of(b"7")];
        // (data, kind, scale, lengths by bools, i64s, f64s, spans, rendered)
        let cases = [
            (
                ColumnData::Bool(vec![1]),
                BatchKind::Bool,
                0,
                [1, 0, 0, 0, 0],
            ),
            (
                ColumnData::Int64(ints()),
                BatchKind::Int64,
                0,
                [0, 1, 0, 0, 0],
            ),
            (
                ColumnData::Float64(vec![7.0].into()),
                BatchKind::Float64,
                0,
                [0, 0, 1, 0, 0],
            ),
            (
                ColumnData::TimestampUs(ints()),
                BatchKind::TimestampUs,
                0,
                [0, 1, 0, 0, 0],
            ),
            (
                ColumnData::Text(spans()),
                BatchKind::Text,
                0,
                [0, 0, 0, 1, 0],
            ),
            (
                ColumnData::Bytes(spans()),
                BatchKind::Bytes,
                0,
                [0, 0, 0, 1, 0],
            ),
            (
                ColumnData::Date32(ints()),
                BatchKind::Date32,
                0,
                [0, 1, 0, 0, 0],
            ),
            (
                ColumnData::rendered(vec!["7".into()]),
                BatchKind::Rendered,
                0,
                [0, 0, 0, 1, 1],
            ),
            (
                ColumnData::Decimal64 {
                    unscaled: ints(),
                    scale: 2,
                },
                BatchKind::Decimal64,
                2,
                [0, 1, 0, 0, 0],
            ),
        ];
        for (data, kind, scale, lengths) in cases {
            let view = BatchColumnView {
                data,
                nulls: vec![0],
            };
            let c = view.data.for_c();
            assert_eq!((c.kind, c.decimal_scale), (kind, scale));
            let by_span = lengths[3] == 1;
            assert_eq!(c.spans.is_null(), !by_span, "{kind:?}");
            assert_eq!(c.values.is_null(), by_span, "{kind:?}");
            let held = [
                view.bools().len(),
                view.i64s().len(),
                view.f64s().len(),
                view.spans().len(),
                view.rendered().len(),
            ];
            assert_eq!(held, lengths, "{kind:?}");
        }
    }
}
