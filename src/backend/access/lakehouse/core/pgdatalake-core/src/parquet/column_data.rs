//! What one column of a batch holds for PostgreSQL, and the one table that
//! says which Arrow type becomes which of them.
#[cfg(any(test, feature = "host-integration"))]
use super::BatchKind;
use super::{
    cell_from_arrow, column_micros, per_row, rendered_spans, text_spans, BatchColumnView,
    BatchSpan, CellValue, MILLISECONDS, SECONDS,
};
use crate::storage::StorageError;
use arrow::array::{Array as _, ArrayRef};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::{DataType, TimeUnit};

/// The values of one column, one slot a physical row. A variant is a kind of
/// the C interface together with the one buffer that kind reads, so a column
/// cannot name one kind and fill the buffer of another. A fixed-width variant
/// that matches its Arrow array shares the array's allocation, slice offset
/// included, and holds whatever the array holds in a NULL or a dead row.
/// Conversions own a new buffer. Spans point into the Arrow array, or into the
/// text a rendered column owns.
#[derive(Debug)]
pub enum ColumnData {
    /// One byte a row, 0 or 1.
    Bool(Vec<u8>),
    /// 64-bit integers: Int64 and Date64 as stored.
    Int64(ScalarBuffer<i64>),
    /// 64-bit floats: Float64 as stored.
    Float64(ScalarBuffer<f64>),
    /// Microseconds since the epoch, from any timestamp unit.
    TimestampUs(ScalarBuffer<i64>),
    /// UTF-8 of the array itself.
    Text(Vec<BatchSpan>),
    /// Bytes of the array itself. An interior NUL is allowed.
    Bytes(Vec<BatchSpan>),
    /// Days since 1970-01-01 in 64 bits. No Arrow type converts to it since
    /// `Date32Days`.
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
    /// 32-bit integers: Int32 as stored.
    Int32(ScalarBuffer<i32>),
    /// 32-bit floats: Float32 as stored, every bit of a NaN included.
    Float32(ScalarBuffer<f32>),
    /// Days since 1970-01-01: Arrow's Date32 as stored.
    Date32Days(ScalarBuffer<i32>),
    /// Sixteen bytes a row, the first byte of a uuid first: Arrow's
    /// `FixedSizeBinary(16)` as stored.
    Bytes16(Buffer),
    /// A time of day in microseconds, from any unit a file stores.
    Time64Us(ScalarBuffer<i64>),
    /// A decimal with a live value beyond 64 bits: Arrow's Decimal128 as
    /// stored. The value of a row is `unscaled * 10^(-scale)`, and the scale
    /// is zero or more.
    Decimal128 {
        unscaled: ScalarBuffer<i128>,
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
            Self::Int32(values) => by_value(BatchKind::Int32, values.as_ptr().cast(), 0),
            Self::Float32(values) => by_value(BatchKind::Float32, values.as_ptr().cast(), 0),
            Self::Date32Days(values) => by_value(BatchKind::Date32Days, values.as_ptr().cast(), 0),
            Self::Bytes16(values) => by_value(BatchKind::Bytes16, values.as_ptr().cast(), 0),
            Self::Time64Us(values) => by_value(BatchKind::Time64Us, values.as_ptr().cast(), 0),
            Self::Decimal128 { unscaled, scale } => {
                by_value(BatchKind::Decimal128, unscaled.as_ptr().cast(), *scale)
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
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }

    /// The 64-bit integer a row of a 64-bit integer, timestamp, time, 64-bit
    /// date or 64-bit decimal column. Empty for any other.
    #[must_use]
    pub fn i64s(&self) -> &[i64] {
        match &self.data {
            ColumnData::Int64(values)
            | ColumnData::TimestampUs(values)
            | ColumnData::Date32(values)
            | ColumnData::Decimal64 {
                unscaled: values, ..
            }
            | ColumnData::Time64Us(values) => values,
            ColumnData::Bool(_)
            | ColumnData::Float64(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }

    /// The 128-bit integer a row of a 128-bit decimal column. Empty for any
    /// other.
    #[must_use]
    pub fn i128s(&self) -> &[i128] {
        match &self.data {
            ColumnData::Decimal128 { unscaled, .. } => unscaled,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_) => &[],
        }
    }

    /// The 32-bit integer a row of a 32-bit integer or date column. Empty for
    /// any other.
    #[must_use]
    pub fn i32s(&self) -> &[i32] {
        match &self.data {
            ColumnData::Int32(values) | ColumnData::Date32Days(values) => values,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. }
            | ColumnData::Float32(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }

    /// The 32-bit float a row of a 32-bit float column. Empty for any other.
    #[must_use]
    pub fn f32s(&self) -> &[f32] {
        match &self.data {
            ColumnData::Float32(values) => values,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }

    /// The 64-bit float a row of a 64-bit float column. Empty for any other.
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
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }

    /// The sixteen bytes a row of a column of such values. Empty for any other.
    #[must_use]
    pub fn bytes16(&self) -> &[[u8; 16]] {
        match &self.data {
            ColumnData::Bytes16(values) => values.as_slice().as_chunks().0,
            ColumnData::Bool(_)
            | ColumnData::Int64(_)
            | ColumnData::Float64(_)
            | ColumnData::TimestampUs(_)
            | ColumnData::Text(_)
            | ColumnData::Bytes(_)
            | ColumnData::Date32(_)
            | ColumnData::Rendered { .. }
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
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
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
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
            | ColumnData::Decimal64 { .. }
            | ColumnData::Int32(_)
            | ColumnData::Float32(_)
            | ColumnData::Date32Days(_)
            | ColumnData::Bytes16(_)
            | ColumnData::Time64Us(_)
            | ColumnData::Decimal128 { .. } => &[],
        }
    }
}

/// The mapping table: what the column of `array` holds for PostgreSQL.
/// `nulls` is the byte a row that the caller made from the same array, and
/// only the rows of `live` are checked or rendered. Numbers and dates that C
/// reads as stored are shared with the array, so their dead and NULL rows hold
/// what the file's decoder left there.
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
        DataType::Int32 => ColumnData::Int32(shared::<dt::Int32Type>(array)),
        DataType::Int64 => ColumnData::Int64(shared::<dt::Int64Type>(array)),
        DataType::Date64 => ColumnData::Int64(shared::<dt::Date64Type>(array)),
        DataType::Float32 => ColumnData::Float32(shared::<dt::Float32Type>(array)),
        DataType::Float64 => ColumnData::Float64(shared::<dt::Float64Type>(array)),
        DataType::Decimal128(_, scale) if *scale >= 0 => decimal(array, *scale, nulls, live),
        DataType::Timestamp(unit, _) => ColumnData::TimestampUs(
            timestamp_micros(array, *unit, nulls, live).map_err(|beyond| beyond.refusal(name))?,
        ),
        DataType::Date32 => ColumnData::Date32Days(shared::<dt::Date32Type>(array)),
        DataType::Utf8 => ColumnData::Text(text::<i32>(array, live, name)?),
        DataType::LargeUtf8 => ColumnData::Text(text::<i64>(array, live, name)?),
        DataType::Binary => ColumnData::Bytes(bytes::<i32>(array, nulls, live)),
        DataType::LargeBinary => ColumnData::Bytes(bytes::<i64>(array, nulls, live)),
        DataType::FixedSizeBinary(16) => ColumnData::Bytes16(bytes16(array)),
        DataType::Time32(unit) | DataType::Time64(unit) => {
            ColumnData::Time64Us(time_micros(array, *unit, live))
        }
        // fixed-binary of another width: the same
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

/// Values shared with the array: no copy, and its slice offset kept.
fn shared<T: arrow::datatypes::ArrowPrimitiveType>(array: &ArrayRef) -> ScalarBuffer<T::Native> {
    primitive::<T>(array).clone()
}

/// Decimals of a non-negative scale: 64 bits of their own when every live
/// value fits, and the values of the array as stored otherwise.
fn decimal(array: &ArrayRef, scale: i8, nulls: &[u8], live: &[u32]) -> ColumnData {
    let vals = primitive::<arrow::datatypes::Decimal128Type>(array);
    let scale = i32::from(scale);
    let mut unscaled = vec![0i64; array.len()];
    for r in live.iter().map(|&r| r as usize).filter(|&r| nulls[r] == 0) {
        let Ok(value) = i64::try_from(vals[r]) else {
            return ColumnData::Decimal128 {
                unscaled: vals.clone(),
                scale,
            };
        };
        unscaled[r] = value;
    }
    ColumnData::Decimal64 {
        unscaled: unscaled.into(),
        scale,
    }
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

/// Times of day in microseconds: exactly `cell_from_arrow`'s rules for each
/// unit. A file holds microseconds, which are shared with the array. Seconds
/// and milliseconds have 32 bits and cannot overflow.
fn time_micros(array: &ArrayRef, unit: TimeUnit, live: &[u32]) -> ScalarBuffer<i64> {
    use arrow::datatypes as dt;
    let rows = array.len();
    match unit {
        TimeUnit::Second => {
            let v = primitive::<dt::Time32SecondType>(array);
            per_row(rows, live, |r| i64::from(v[r]) * 1_000_000).into()
        }
        TimeUnit::Millisecond => {
            let v = primitive::<dt::Time32MillisecondType>(array);
            per_row(rows, live, |r| i64::from(v[r]) * 1_000).into()
        }
        TimeUnit::Microsecond => shared::<dt::Time64MicrosecondType>(array),
        TimeUnit::Nanosecond => {
            let v = primitive::<dt::Time64NanosecondType>(array);
            per_row(rows, live, |r| v[r] / 1_000).into()
        }
    }
}

/// Sixteen bytes a row, shared with the array as [`shared`] does.
fn bytes16(array: &ArrayRef) -> Buffer {
    array
        .as_any()
        .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
        .expect("sixteen bytes a value")
        .values()
        .clone()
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
            CellValue::Bytes(_) => {
                let error = StorageError::Decode(format!(
                    "column {:?} is stored as {}, which is read into a column of type bytea only",
                    name.map_or("", String::as_str),
                    array.data_type()
                ));
                return Err(error);
            }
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

    /// The lengths of a view by bools, i64s, f64s, spans, rendered, i32s,
    /// f32s, bytes16 and i128s.
    fn held(view: &BatchColumnView) -> [usize; 9] {
        [
            view.bools().len(),
            view.i64s().len(),
            view.f64s().len(),
            view.spans().len(),
            view.rendered().len(),
            view.i32s().len(),
            view.f32s().len(),
            view.bytes16().len(),
            view.i128s().len(),
        ]
    }

    /// Each variant names its kind, hands C one pointer of the two, and is
    /// empty to every accessor of a buffer it does not hold.
    #[test]
    fn each_variant_hands_out_its_own_buffer_and_no_other() {
        use BatchKind as Kind;
        let ints = || ScalarBuffer::from(vec![7_i64]);
        let spans = || vec![BatchSpan::of(b"7")];
        let days = || ScalarBuffer::from(vec![7_i32]);
        let text = ColumnData::rendered(vec!["7".into()]);
        let cents = ColumnData::Decimal64 {
            unscaled: ints(),
            scale: 2,
        };
        let wide = ColumnData::Decimal128 {
            unscaled: vec![7_i128].into(),
            scale: 3,
        };
        let sixteen = Buffer::from(vec![7_u8; 16]);
        // (data, kind, the places in `held` of the buffers it fills)
        let cases: [(ColumnData, Kind, &[usize]); 15] = [
            (ColumnData::Bool(vec![1]), Kind::Bool, &[0]),
            (ColumnData::Int64(ints()), Kind::Int64, &[1]),
            (ColumnData::Float64(vec![7.0].into()), Kind::Float64, &[2]),
            (ColumnData::TimestampUs(ints()), Kind::TimestampUs, &[1]),
            (ColumnData::Text(spans()), Kind::Text, &[3]),
            (ColumnData::Bytes(spans()), Kind::Bytes, &[3]),
            (ColumnData::Date32(ints()), Kind::Date32, &[1]),
            (text, Kind::Rendered, &[3, 4]),
            (cents, Kind::Decimal64, &[1]),
            (ColumnData::Int32(days()), Kind::Int32, &[5]),
            (ColumnData::Float32(vec![7.0].into()), Kind::Float32, &[6]),
            (ColumnData::Date32Days(days()), Kind::Date32Days, &[5]),
            (wide, Kind::Decimal128, &[8]),
            (ColumnData::Time64Us(ints()), Kind::Time64Us, &[1]),
            (ColumnData::Bytes16(sixteen), Kind::Bytes16, &[7]),
        ];
        for (data, kind, filled) in cases {
            let view = BatchColumnView {
                data,
                nulls: vec![0],
            };
            let c = view.data.for_c();
            assert_eq!(c.kind, kind);
            let scale = match kind {
                Kind::Decimal64 => 2,
                Kind::Decimal128 => 3,
                _ => 0,
            };
            assert_eq!(c.decimal_scale, scale, "{kind:?}");
            let by_span = filled.contains(&3);
            assert_eq!(c.spans.is_null(), !by_span, "{kind:?}");
            assert_eq!(c.values.is_null(), by_span, "{kind:?}");
            for (place, length) in held(&view).into_iter().enumerate() {
                let expected = usize::from(filled.contains(&place));
                assert_eq!(length, expected, "{kind:?} buffer {place}");
            }
        }
    }
}
