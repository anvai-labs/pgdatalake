//! What PostgreSQL reads from the view of every Arrow type, without a host.
//!
//! Every value is observed twice. With the host interface built in, `as_c`
//! reads the structure the C adapter receives and the text of its fallback:
//! that is what `batch_fill.c` sees. `decode_view` is the second layer: it
//! reads the fields of the view itself, the only layer the reader-only build
//! has. The matrix compares both, for every live row, with a value taken
//! from the Arrow array by its own accessor. The positions of dead rows are
//! unspecified (`BatchView`) and are never asserted: no check here reads a
//! row that is not in the live list.

// The crate denies unsafe code outside its C interface. `as_c` makes the
// reads C makes through that interface, by pointer, and allows each one
// where it stands.
#[cfg(feature = "host-integration")]
mod as_c;

use super::{
    cell_from_arrow, format_decimal128, format_pg_date_days, format_timestamp_micros,
    hex_escape_bytes, BatchColumnView, BatchKind, CellValue, ParquetRows, StorageError,
};
use arrow::array::{
    make_array, Array, ArrayRef, ArrowPrimitiveType, AsArray as _, BinaryArray, BooleanArray,
    FixedSizeBinaryArray, Int16Array, LargeBinaryArray, LargeStringArray, PrimitiveArray,
    StringArray,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Decimal128Type, Float32Type, Float64Type, Int32Type,
    Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use std::fmt::Write as _;
use std::sync::Arc;

/// One value as PostgreSQL would take it. A 32-bit number is the 64-bit
/// number of the same value, whichever of the two the view holds.
#[derive(Debug, Clone, PartialEq)]
enum Cell {
    Null,
    Bool(bool),
    I64(i64),
    /// The bits of the `f64`, so that NaN and negative zero compare exactly.
    F64(u64),
    TimestampUs(i64),
    Text(String),
    Bytes(Vec<u8>),
    DateDays(i64),
    Rendered(String),
    Decimal {
        unscaled: i128,
        scale: i32,
    },
    Bytes16([u8; 16]),
    TimeUs(i64),
}

/// The bytes of the span of `row` of a view: a pointer and a length.
///
/// # Safety
/// The view has spans, `row` is a live row of it that is not NULL, and the
/// arrays the view was made from are alive.
#[allow(unsafe_code)]
unsafe fn span_bytes(view: &BatchColumnView, row: usize) -> &[u8] {
    let span = view.spans()[row];
    let len = usize::try_from(span.len).expect("a span length");
    if len == 0 {
        return &[];
    }
    // SAFETY: the caller's. The crate denies unsafe code outside its C
    // interface: this is the read C makes through that interface.
    unsafe { std::slice::from_raw_parts(span.ptr, len) }
}

/// The second observation layer: one row through the fields of the view,
/// `nulls`, then by `kind` the one buffer of that kind, and `decimal_scale`
/// for a decimal. `as_c::decode` is the reader of what C receives. Every
/// caller holds the arrays the view was made from and passes a live row.
fn decode_view(view: &BatchColumnView, row: usize) -> Cell {
    if view.nulls[row] != 0 {
        return Cell::Null;
    }
    // SAFETY: a live row that is not NULL, of a kind with spans where this
    // is called, and the caller holds the arrays.
    #[allow(unsafe_code)]
    let span_bytes = |view, row| unsafe { span_bytes(view, row) };
    let text = || String::from_utf8(span_bytes(view, row).to_vec()).expect("UTF-8 in a span");
    match view.kind() {
        BatchKind::Bool => Cell::Bool(view.bools()[row] != 0),
        BatchKind::Int64 => Cell::I64(view.i64s()[row]),
        BatchKind::Float64 => Cell::F64(view.f64s()[row].to_bits()),
        BatchKind::TimestampUs => Cell::TimestampUs(view.i64s()[row]),
        BatchKind::Text => Cell::Text(text()),
        BatchKind::Bytes => Cell::Bytes(span_bytes(view, row).to_vec()),
        BatchKind::Date32 => Cell::DateDays(view.i64s()[row]),
        BatchKind::Rendered => Cell::Rendered(text()),
        BatchKind::Decimal64 => Cell::Decimal {
            unscaled: view.i64s()[row].into(),
            scale: view.decimal_scale(),
        },
        BatchKind::Decimal128 => Cell::Decimal {
            unscaled: view.i128s()[row],
            scale: view.decimal_scale(),
        },
        BatchKind::Int32 => Cell::I64(i64::from(view.i32s()[row])),
        BatchKind::Float32 => Cell::F64(f64::from(view.f32s()[row]).to_bits()),
        BatchKind::Date32Days => Cell::DateDays(i64::from(view.i32s()[row])),
        BatchKind::Bytes16 => Cell::Bytes16(view.bytes16()[row]),
        BatchKind::Time64Us => Cell::TimeUs(view.i64s()[row]),
    }
}

/// The kind a type converts to today.
#[derive(Clone, Copy)]
enum Pinned {
    Always(BatchKind),
    /// A decimal of a scale of zero or more takes `fits` when every live
    /// value that is not NULL fits 64 bits, and `wide` otherwise.
    Decimal {
        fits: BatchKind,
        wide: BatchKind,
    },
}

use Pinned::Always;

const DECIMAL: Pinned = Pinned::Decimal {
    fits: BatchKind::Decimal64,
    wide: BatchKind::Decimal128,
};

/// The kind of every Arrow type `array_columns` converts, as it is today.
/// A change that moves a type to another kind edits its line here.
const KINDS: [(&str, Pinned); 39] = [
    ("boolean", Always(BatchKind::Bool)),
    ("int32", Always(BatchKind::Int32)),
    ("int64", Always(BatchKind::Int64)),
    ("date64", Always(BatchKind::Int64)),
    ("float32", Always(BatchKind::Float32)),
    ("float64", Always(BatchKind::Float64)),
    ("decimal128(18,0)", DECIMAL),
    ("decimal128(38,2)", DECIMAL),
    ("decimal128(38,38)", DECIMAL),
    ("decimal128(38,0) past 64 bits", DECIMAL),
    ("decimal128(38,2) past 64 bits", DECIMAL),
    ("decimal128(38,38) past 64 bits", DECIMAL),
    ("decimal128(38,5) all past 64 bits", DECIMAL),
    ("decimal128(38,9) all past 64 bits", DECIMAL),
    ("decimal128(10,-2)", Always(BatchKind::Rendered)),
    ("timestamp(s)", Always(BatchKind::TimestampUs)),
    ("timestamp(ms)", Always(BatchKind::TimestampUs)),
    ("timestamp(us)", Always(BatchKind::TimestampUs)),
    ("timestamp(ns)", Always(BatchKind::TimestampUs)),
    ("timestamp(s, UTC)", Always(BatchKind::TimestampUs)),
    ("timestamp(ms, UTC)", Always(BatchKind::TimestampUs)),
    ("timestamp(us, UTC)", Always(BatchKind::TimestampUs)),
    ("timestamp(ns, UTC)", Always(BatchKind::TimestampUs)),
    ("timestamp(s, +05:30)", Always(BatchKind::TimestampUs)),
    ("timestamp(ms, +05:30)", Always(BatchKind::TimestampUs)),
    ("timestamp(us, +05:30)", Always(BatchKind::TimestampUs)),
    ("timestamp(ns, +05:30)", Always(BatchKind::TimestampUs)),
    ("date32", Always(BatchKind::Date32Days)),
    ("utf8", Always(BatchKind::Text)),
    ("large_utf8", Always(BatchKind::Text)),
    ("binary", Always(BatchKind::Bytes)),
    ("large_binary", Always(BatchKind::Bytes)),
    ("time32(s)", Always(BatchKind::Time64Us)),
    ("time32(ms)", Always(BatchKind::Time64Us)),
    ("time64(us)", Always(BatchKind::Time64Us)),
    ("time64(ns)", Always(BatchKind::Time64Us)),
    ("fixed_size_binary(16)", Always(BatchKind::Bytes16)),
    // No file reaches the converter with this type: opening refuses it.
    // What it reads as is a defect, pinned only so that its fix is seen.
    ("int16", Always(BatchKind::Rendered)),
    // The first scale that is not zero or more: see `first_negative_scale`.
    ("decimal128(10,-1)", Always(BatchKind::Rendered)),
];

/// The pinned kind of a source.
fn pinned(source: &str) -> Pinned {
    let found = KINDS.iter().find(|(name, _)| *name == source);
    found.expect("a pinned kind").1
}

/// A xorshift generator: no member of the workspace depends on a random
/// number crate.
struct Rng(u64);

impl Rng {
    fn word(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn bytes(&mut self) -> [u8; 8] {
        self.word().to_le_bytes()
    }

    fn i64(&mut self) -> i64 {
        i64::from_le_bytes(self.bytes())
    }

    fn i32(&mut self) -> i32 {
        let [b0, b1, b2, b3, ..] = self.bytes();
        i32::from_le_bytes([b0, b1, b2, b3])
    }

    fn below(&mut self, limit: u32) -> usize {
        usize::try_from(self.word() % u64::from(limit)).expect("under 32 bits")
    }

    /// A number of `0..limit`, for a time of day.
    fn time(&mut self, limit: i64) -> i64 {
        self.i64().rem_euclid(limit)
    }
}

type Build = Box<dyn Fn(&mut Rng, usize) -> ArrayRef>;
type CellOf = fn(&dyn Array, usize) -> Cell;

/// One Arrow type: arrays of it without a NULL, and the value of a row.
struct Source {
    name: &'static str,
    build: Build,
    cell: CellOf,
}

/// The edge values first, then values from the generator.
fn fill<T: Clone>(
    edges: &[T],
    rows: usize,
    rng: &mut Rng,
    random: impl Fn(&mut Rng) -> T,
) -> Vec<T> {
    (0..rows)
        .map(|row| edges.get(row).cloned().unwrap_or_else(|| random(rng)))
        .collect()
}

fn primitive<T: ArrowPrimitiveType>(
    name: &'static str,
    data_type: DataType,
    edges: &[T::Native],
    random: fn(&mut Rng) -> T::Native,
    cell: CellOf,
) -> Source {
    let edges = edges.to_vec();
    let build: Build = Box::new(move |rng, rows| {
        let values = fill(&edges, rows, rng, random);
        Arc::new(PrimitiveArray::<T>::from_iter_values(values).with_data_type(data_type.clone()))
    });
    Source { name, build, cell }
}

fn native<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> T::Native {
    array.as_primitive::<T>().value(row)
}

/// A 32-bit float as the 64-bit float of the same value, from its bits.
fn widened(value: f32) -> u64 {
    let bits = value.to_bits();
    let sign = u64::from(bits >> 31) << 63;
    let fraction = u64::from(bits & 0x7f_ffff);
    match u64::from((bits >> 23) & 0xff) {
        0xff => sign | (0x7ff << 52) | (fraction << 29),
        0 if fraction == 0 => sign,
        0 => {
            // A subnormal is `fraction * 2^-149`: move its first set bit to
            // the place of the implicit one.
            let shift = u64::from(fraction.leading_zeros()) - 40;
            let exponent = 1023 - 126 - shift;
            sign | (exponent << 52) | (((fraction << shift) & 0x7f_ffff) << 29)
        }
        exponent => sign | ((exponent + 1023 - 127) << 52) | (fraction << 29),
    }
}

const E18: i128 = 1_000_000_000_000_000_000;

fn nines() -> i128 {
    10_i128.pow(38) - 1
}

/// The text of a decimal: every digit of the scale, and a zero before the
/// point. A negative scale reads as zero, which is the defect the
/// `decimal128(10,-2)` source pins.
fn decimal_text(value: i128, scale: i32) -> String {
    let scale = usize::try_from(scale.max(0)).expect("a scale of zero or more");
    let digits = format!("{:0>width$}", value.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let sign = if value < 0 { "-" } else { "" };
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    }
}

/// A decimal as its number, whichever width the column has. One of a
/// negative scale is text.
fn decimal_cell(array: &dyn Array, row: usize) -> Cell {
    let DataType::Decimal128(_, scale) = array.data_type() else {
        panic!("a decimal array");
    };
    let scale = i32::from(*scale);
    let value = native::<Decimal128Type>(array, row);
    if scale < 0 {
        return Cell::Rendered(decimal_text(value, scale));
    }
    Cell::Decimal {
        unscaled: value,
        scale,
    }
}

fn time_text(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    format!(
        "{:02}:{:02}:{:02}.{:06}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        micros % 1_000_000
    )
}

fn uuid_text(bytes: &[u8]) -> String {
    let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
        write!(hex, "{byte:02x}").expect("writing to a String");
        hex
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn number_sources() -> Vec<Source> {
    let i64_edges = [i64::MIN, i64::MAX, 0, -1, 1, i64::from(i32::MAX) + 1];
    vec![
        Source {
            name: "boolean",
            build: Box::new(|rng, rows| {
                let values = fill(&[true, false], rows, rng, |rng| rng.word() & 1 == 1);
                Arc::new(BooleanArray::from(values))
            }),
            cell: |array, row| Cell::Bool(array.as_boolean().value(row)),
        },
        primitive::<Int32Type>(
            "int32",
            DataType::Int32,
            &[i32::MIN, i32::MAX, 0, -1, 1],
            Rng::i32,
            |array, row| Cell::I64(i64::from(native::<Int32Type>(array, row))),
        ),
        primitive::<Int64Type>(
            "int64",
            DataType::Int64,
            &i64_edges,
            Rng::i64,
            |array, row| Cell::I64(native::<Int64Type>(array, row)),
        ),
        // Milliseconds since the epoch, passed on as they are.
        primitive::<Date64Type>(
            "date64",
            DataType::Date64,
            &i64_edges,
            Rng::i64,
            |array, row| Cell::I64(native::<Date64Type>(array, row)),
        ),
        primitive::<Float32Type>(
            "float32",
            DataType::Float32,
            &FLOAT32_EDGES,
            // A signalling NaN is quieted as it widens: keep to numbers.
            |rng| quiet(f32::from_bits(rng.i32().cast_unsigned())),
            |array, row| Cell::F64(widened(native::<Float32Type>(array, row))),
        ),
        primitive::<Float64Type>(
            "float64",
            DataType::Float64,
            &FLOAT64_EDGES,
            |rng| f64::from_bits(rng.word()),
            |array, row| Cell::F64(native::<Float64Type>(array, row).to_bits()),
        ),
        primitive::<Date32Type>(
            "date32",
            DataType::Date32,
            // 0001-01-01, the day before it, and 9999-12-31
            &[
                &[i32::MIN, i32::MAX, 0, -1, -719_162, -719_163, 2_932_896],
                &CALENDAR[..],
            ]
            .concat(),
            Rng::i32,
            |array, row| Cell::DateDays(i64::from(native::<Date32Type>(array, row))),
        ),
        primitive::<arrow::datatypes::Int16Type>(
            "int16",
            DataType::Int16,
            &[i16::MIN, 7],
            |rng| i16::try_from(rng.below(1_000)).expect("under 1000"),
            // `cell_from_arrow` has no arm for it: an empty text, not NULL.
            |_, _| Cell::Rendered(String::new()),
        ),
    ]
}

fn quiet(value: f32) -> f32 {
    if value.is_nan() {
        1.5
    } else {
        value
    }
}

/// `0.1` and `16_777_217` have no exact 32-bit form; the widened value of
/// the first is not the 64-bit float nearest to a tenth.
const FLOAT32_EDGES: [f32; 12] = [
    -0.0,
    0.0,
    f32::NAN,
    f32::INFINITY,
    f32::NEG_INFINITY,
    f32::from_bits(1),
    f32::from_bits(0x007f_ffff),
    f32::MIN_POSITIVE,
    0.1,
    f32::MAX,
    f32::MIN,
    16_777_217.0,
];

const FLOAT64_EDGES: [f64; 9] = [
    -0.0,
    0.0,
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::from_bits(1),
    0.1,
    f64::MAX,
    f64::MIN,
];

fn decimal_sources() -> Vec<Source> {
    let decimal = |name, precision, scale, edges: &[i128], random| {
        let data_type = DataType::Decimal128(precision, scale);
        primitive::<Decimal128Type>(name, data_type, edges, random, decimal_cell)
    };
    let low = i128::from(i64::MIN);
    let high = i128::from(i64::MAX);
    let fits = [low, high, E18 - 1, E18, -E18, 0, -1, 5, -5];
    // Rows 1 to 4 do not fit 64 bits; the generated ones do, so a sparse
    // list of live rows may hold only values that fit. Rows 1 and 2 are
    // the first value past each end, and each is live alone in one list.
    let past = [7, high + 1, low - 1, nines(), -nines(), E18, -7, 0];
    let any: fn(&mut Rng) -> i128 = |rng| i128::from(rng.i64());
    let beyond: fn(&mut Rng) -> i128 = |rng| (i128::from(rng.i64()) << 60) | (1 << 59) | 5;
    vec![
        decimal(
            "decimal128(18,0)",
            18,
            0,
            &[0, E18 - 1, 1 - E18, -1],
            |rng| i128::from(rng.i64()) % E18,
        ),
        decimal("decimal128(38,2)", 38, 2, &fits, any),
        decimal("decimal128(38,38)", 38, 38, &fits, any),
        decimal("decimal128(38,0) past 64 bits", 38, 0, &past, any),
        decimal("decimal128(38,2) past 64 bits", 38, 2, &past, any),
        decimal("decimal128(38,38) past 64 bits", 38, 38, &past, any),
        // Every value needs 128 bits, so these convert to them in each list.
        decimal("decimal128(38,5) all past 64 bits", 38, 5, &[], beyond),
        decimal("decimal128(38,9) all past 64 bits", 38, 9, &[], beyond),
        // A DEFECT, pinned only so that its fix is seen: the text of a
        // negative scale is the unscaled number, so 123 at a scale of -2
        // reads "123", not "12300". Iceberg has no negative scale.
        decimal(
            "decimal128(10,-2)",
            10,
            -2,
            &[0, 123, -123, 9_999_999_999, nines()],
            any,
        ),
    ]
}

/// Days at which a calendar goes wrong first: 29 February and 1 March 2000,
/// the last of February and 1 March of 1900 and of 2100, which have no leap
/// day, 29 February 1600, and the leap day of 1 BC with the day after it.
const CALENDAR: [i32; 9] = [
    11_016, 11_017, -25_509, -25_508, 47_540, 47_541, -135_081, -719_469, -719_468,
];

/// A day in microseconds.
const DAY: i64 = 86_400_000_000;

/// `edges`, then the first and the last count of every calendar day that a
/// unit of `per_day` counts a day can hold in 64 bits.
fn with_calendar(edges: &[i64], per_day: i64) -> Vec<i64> {
    let days = CALENDAR
        .iter()
        .filter_map(|day| i64::from(*day).checked_mul(per_day));
    let ends = days.flat_map(|first| [first, first + (per_day - 1)]);
    edges.iter().copied().chain(ends).collect()
}

/// The four units of a timestamp, with or without a zone. The zone changes
/// nothing: the value counts from the epoch in UTC either way.
fn timestamp_sources(zone: Option<&str>, names: [&'static str; 4]) -> Vec<Source> {
    let of = |unit| DataType::Timestamp(unit, zone.map(Arc::from));
    let [seconds, millis, micros, nanos] = names;
    // The largest and smallest counts whose microseconds fit 64 bits. Every
    // value of seconds and milliseconds of the matrix stays within them: a
    // count past them in a row that is live and not NULL stops the batch,
    // which
    // `a_timestamp_past_microseconds_is_refused_in_any_row_that_is_live_and_not_null`
    // holds.
    let (s, ms) = (i64::MAX / 1_000_000, i64::MAX / 1_000);
    vec![
        primitive::<TimestampSecondType>(
            seconds,
            of(TimeUnit::Second),
            &with_calendar(&[0, -1, 1, s, -s, 86_400, -86_400], 86_400),
            |rng| rng.i64() / 1_000_000,
            |array, row| {
                let value = native::<TimestampSecondType>(array, row);
                Cell::TimestampUs(value.checked_mul(1_000_000).expect("in range"))
            },
        ),
        primitive::<TimestampMillisecondType>(
            millis,
            of(TimeUnit::Millisecond),
            &with_calendar(&[0, -1, 1, ms, -ms, 999, -999], 86_400_000),
            |rng| rng.i64() / 1_000,
            |array, row| {
                let value = native::<TimestampMillisecondType>(array, row);
                Cell::TimestampUs(value.checked_mul(1_000).expect("in range"))
            },
        ),
        primitive::<TimestampMicrosecondType>(
            micros,
            of(TimeUnit::Microsecond),
            &with_calendar(&[0, -1, 1, i64::MIN, i64::MAX], DAY),
            Rng::i64,
            |array, row| Cell::TimestampUs(native::<TimestampMicrosecondType>(array, row)),
        ),
        // Nanoseconds lose their last three digits toward zero: the
        // remainder has the sign of the value.
        primitive::<TimestampNanosecondType>(
            nanos,
            of(TimeUnit::Nanosecond),
            &with_calendar(
                &[0, -1, -999, -1_000, -1_001, 999, 1_000, i64::MIN, i64::MAX],
                DAY * 1_000,
            ),
            Rng::i64,
            |array, row| {
                let value = i128::from(native::<TimestampNanosecondType>(array, row));
                let micros = (value - value % 1_000) / 1_000;
                Cell::TimestampUs(i64::try_from(micros).expect("in range"))
            },
        ),
    ]
}

fn time_sources() -> Vec<Source> {
    vec![
        primitive::<Time32SecondType>(
            "time32(s)",
            DataType::Time32(TimeUnit::Second),
            &[0, 86_399, 3_723],
            |rng| i32::try_from(rng.time(86_400)).expect("a time of day"),
            |array, row| {
                let value = i64::from(native::<Time32SecondType>(array, row));
                Cell::TimeUs(value * 1_000_000)
            },
        ),
        primitive::<Time32MillisecondType>(
            "time32(ms)",
            DataType::Time32(TimeUnit::Millisecond),
            &[0, 86_399_999, 5, 3_723_045],
            |rng| i32::try_from(rng.time(86_400_000)).expect("a time of day"),
            |array, row| {
                let value = i64::from(native::<Time32MillisecondType>(array, row));
                Cell::TimeUs(value * 1_000)
            },
        ),
        primitive::<Time64MicrosecondType>(
            "time64(us)",
            DataType::Time64(TimeUnit::Microsecond),
            &[0, 86_399_999_999, 5, 3_723_000_005],
            |rng| rng.time(86_400_000_000),
            |array, row| Cell::TimeUs(native::<Time64MicrosecondType>(array, row)),
        ),
        primitive::<Time64NanosecondType>(
            "time64(ns)",
            DataType::Time64(TimeUnit::Nanosecond),
            &[0, 86_399_999_999_999, 999, 1_000, 3_723_000_006_999],
            |rng| rng.time(86_400_000_000_000),
            |array, row| {
                let value = native::<Time64NanosecondType>(array, row);
                Cell::TimeUs(value / 1_000)
            },
        ),
    ]
}

/// Text of a few characters, some of more than one byte, and never a NUL.
/// Up to eleven letters of one to four bytes. One text in three also
/// starts and ends with a byte drawn from every byte a text can hold alone
/// but NUL, 0x01 to 0x7f: control bytes, quotes and a backslash among them.
fn some_text(rng: &mut Rng) -> String {
    const LETTERS: [&str; 6] = ["a", "é", "日", "🎉", " ", "Z"];
    let mut text: String = (0..rng.below(12)).map(|_| LETTERS[rng.below(6)]).collect();
    if rng.below(3) == 0 {
        text.insert(0, one_byte(rng));
        text.push(one_byte(rng));
    }
    text
}

/// A character of one byte that is not NUL.
fn one_byte(rng: &mut Rng) -> char {
    char::from(u8::try_from(1 + rng.below(0x7f)).expect("under 0x80"))
}

/// Up to eight bytes. The first is 0 or 1, so a zero byte is common.
fn some_bytes(rng: &mut Rng) -> Vec<u8> {
    let len = rng.below(9);
    let mut bytes = rng.bytes()[..len].to_vec();
    if let Some(first) = bytes.first_mut() {
        *first &= 1;
    }
    bytes
}

fn span_sources() -> Vec<Source> {
    let texts = ["", "été", "日本語 🎉", "a", "plain ASCII, a little longer"].map(String::from);
    let large_texts = texts.clone();
    let blobs = [vec![], vec![0], vec![1, 0, 2], vec![0xff; 3], vec![0; 4]];
    let large_blobs = blobs.clone();
    let uuids = [
        [0; 16],
        [0xff; 16],
        *b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f",
    ];
    let source = |name, build: Build, cell: CellOf| Source { name, build, cell };
    vec![
        source(
            "utf8",
            Box::new(move |rng, rows| {
                Arc::new(StringArray::from_iter_values(fill(
                    &texts, rows, rng, some_text,
                )))
            }),
            |array, row| Cell::Text(array.as_string::<i32>().value(row).to_string()),
        ),
        source(
            "large_utf8",
            Box::new(move |rng, rows| {
                let values = fill(&large_texts, rows, rng, some_text);
                Arc::new(LargeStringArray::from_iter_values(values))
            }),
            |array, row| Cell::Text(array.as_string::<i64>().value(row).to_string()),
        ),
        source(
            "binary",
            Box::new(move |rng, rows| {
                Arc::new(BinaryArray::from_iter_values(fill(
                    &blobs, rows, rng, some_bytes,
                )))
            }),
            |array, row| Cell::Bytes(array.as_binary::<i32>().value(row).to_vec()),
        ),
        source(
            "large_binary",
            Box::new(move |rng, rows| {
                let values = fill(&large_blobs, rows, rng, some_bytes);
                Arc::new(LargeBinaryArray::from_iter_values(values))
            }),
            |array, row| Cell::Bytes(array.as_binary::<i64>().value(row).to_vec()),
        ),
        source(
            "fixed_size_binary(16)",
            Box::new(move |rng, rows| {
                let values = fill(&uuids, rows, rng, |rng| {
                    let mut value = [0; 16];
                    value[..8].copy_from_slice(&rng.bytes());
                    value[8..].copy_from_slice(&rng.bytes());
                    value
                });
                let values = values.into_iter().map(Some);
                Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 16)
                        .expect("16 bytes a value"),
                )
            }),
            |array, row| {
                let value = array.as_fixed_size_binary().value(row);
                Cell::Bytes16(value.try_into().expect("16 bytes a value"))
            },
        ),
    ]
}

/// The first scale below zero, where the decimals that cross as 64 bits end.
/// Every edge fits 64 bits, so its scale alone makes it text. It reads as
/// the unscaled number, the defect that `decimal128(10,-2)` pins.
fn first_negative_scale() -> Source {
    primitive::<Decimal128Type>(
        "decimal128(10,-1)",
        DataType::Decimal128(10, -1),
        &[0, 123, -123, 9_999_999_999],
        |rng| i128::from(rng.i64()),
        decimal_cell,
    )
}

fn sources() -> Vec<Source> {
    let mut sources = number_sources();
    sources.extend(decimal_sources());
    for (zone, names) in [
        (
            None,
            [
                "timestamp(s)",
                "timestamp(ms)",
                "timestamp(us)",
                "timestamp(ns)",
            ],
        ),
        (
            Some("UTC"),
            [
                "timestamp(s, UTC)",
                "timestamp(ms, UTC)",
                "timestamp(us, UTC)",
                "timestamp(ns, UTC)",
            ],
        ),
        (
            Some("+05:30"),
            [
                "timestamp(s, +05:30)",
                "timestamp(ms, +05:30)",
                "timestamp(us, +05:30)",
                "timestamp(ns, +05:30)",
            ],
        ),
    ] {
        sources.extend(timestamp_sources(zone, names));
    }
    sources.extend(time_sources());
    sources.extend(span_sources());
    // Last, so that the generator gives every source above the values it had.
    sources.push(first_negative_scale());
    sources
}

#[derive(Debug, Clone, Copy)]
enum Nulls {
    /// No validity buffer.
    None,
    /// A mask drawn from the generator: see `with_nulls`.
    Some,
    All,
    /// A validity buffer that marks no row. The array has a row more than
    /// the others when it is built, and loses it.
    Valid,
}

/// Rows of a mixed column that are never NULL, so that a window inside
/// them has no NULL under a parent that has some.
const NEVER_NULL: std::ops::Range<usize> = 40..60;

/// The array under a validity mask. Its values stay as they were, so a NULL
/// row holds an edge value or a generated one, not a zero.
fn masked(array: &ArrayRef, valid: Vec<bool>) -> ArrayRef {
    let data = array
        .to_data()
        .into_builder()
        .nulls(Some(NullBuffer::from(valid)))
        .build()
        .expect("a validity mask of the array's length");
    make_array(data)
}

/// A mixed column has a NULL in about one row of three, by the generator
/// and so in no period, and always in its first and last row and in rows 5
/// and 64, where two of the windows start.
fn with_nulls(array: &ArrayRef, nulls: Nulls, rng: &mut Rng) -> ArrayRef {
    let rows = array.len();
    let valid = match nulls {
        Nulls::None => return Arc::clone(array),
        Nulls::Some => (0..rows)
            .map(|row| {
                let drawn = rng.below(3) != 0;
                let forced = row == 0 || row + 1 == rows || row == 5 || row == 64;
                NEVER_NULL.contains(&row) || (drawn && !forced)
            })
            .collect(),
        Nulls::All => vec![false; rows],
        // Arrow drops a mask that marks no row: mark the last row and
        // leave it out.
        Nulls::Valid if rows < 2 => return Arc::clone(array),
        Nulls::Valid => {
            let mut valid = vec![true; rows];
            valid[rows - 1] = false;
            return masked(array, valid).slice(0, rows - 1);
        }
    };
    masked(array, valid)
}

/// 137 rows: more than two 64-bit words of validity, and a multiple of
/// neither 8 nor 64, so the last byte and the last word are partial.
const ROWS: usize = 137;

/// The array, and windows of it that start past row 0, each with the row
/// of the array it starts at.
fn windows(whole: &ArrayRef) -> Vec<(usize, ArrayRef)> {
    let window = |start, rows| (start, whole.slice(start, rows));
    vec![
        // From a row that is a multiple of neither 3 nor 8, across the end
        // of the first 64 rows.
        window(5, 77),
        // From a byte and word boundary of the validity bits.
        window(64, 70),
        // Inside `NEVER_NULL`.
        window(41, 17),
        // No rows.
        window(7, 0),
        (0, Arc::clone(whole)),
    ]
}

fn every_row(rows: usize) -> Vec<u32> {
    (0..u32::try_from(rows).expect("a row count")).collect()
}

/// `count` rows, two or more, evenly from the first row to the last.
fn spread(rows: usize, count: usize) -> Vec<u32> {
    (0..count)
        .map(|place| u32::try_from(place * (rows - 1) / (count - 1)).expect("a row"))
        .collect()
}

/// The lists of live rows one array is read with. `per_row` passes over
/// every row once a quarter of them are live and fills row by row below
/// that, so one list has exactly a quarter of the rows and one has a row
/// fewer; both run from the first row through the middle to the last.
fn live_lists(array: &ArrayRef) -> Vec<Vec<u32>> {
    let rows = array.len();
    let all = every_row(rows);
    if rows == 0 {
        return vec![all];
    }
    assert!(
        rows >= 16,
        "a sparse list needs under a quarter of the rows"
    );
    let quarter = rows / 4;
    let nulls: Vec<u32> = (all.iter().copied())
        .filter(|&row| array.is_null(row as usize))
        .collect();
    let mut lists = vec![
        all.iter().copied().step_by(2).collect(),
        spread(rows, quarter),
        spread(rows, quarter - 1),
        // One row alone: of the decimals past 64 bits, row 1 holds 2^63
        // and row 2 holds -2^63 - 1.
        vec![1],
        vec![2],
        all[rows - 2..].to_vec(),
        Vec::new(),
    ];
    if !nulls.is_empty() {
        // Exactly the NULL rows, and few enough of them to go row by row.
        lists.push(nulls.iter().copied().take(quarter - 1).collect());
        lists.push(nulls);
    }
    lists.push(all);
    lists
}

fn view_of(array: &ArrayRef, name: &str, live: &[u32]) -> Result<BatchColumnView, StorageError> {
    let names = [name.to_string()];
    let mut views = ParquetRows::array_columns(std::slice::from_ref(array), 0..1, &names, live)?;
    assert_eq!(views.len(), 1);
    Ok(views.remove(0))
}

/// The view of `array` when it is the second of two arrays and the only
/// column asked for: the place of the column in the output is 0 and the
/// place of its array is 1. The first array is a decoy of the same type.
fn view_beside(decoy: &ArrayRef, array: &ArrayRef, name: &str, live: &[u32]) -> BatchColumnView {
    assert_eq!(decoy.data_type(), array.data_type(), "{name}");
    assert_eq!(decoy.len(), array.len(), "{name}");
    let (arrays, names) = ([Arc::clone(decoy), Arc::clone(array)], [name.to_string()]);
    let views = ParquetRows::array_columns(&arrays, [1].into_iter(), &names, live);
    let mut views = views.expect(name);
    assert_eq!(views.len(), 1);
    views.remove(0)
}

/// The arrays of several columns stored in another order than the columns,
/// and for every column the place of its array: the projection to convert
/// them with. No array stands at the place of its column, so a converter
/// that takes anything of a column from the array at the column's place in
/// the output takes it from another column.
fn stored_elsewhere(arrays: &[ArrayRef]) -> (Vec<ArrayRef>, Vec<usize>) {
    let count = arrays.len();
    let places: Vec<usize> = (0..count).map(|column| (column * 7 + 3) % count).collect();
    assert!(
        places
            .iter()
            .enumerate()
            .all(|(column, place)| column != *place),
        "an array at the place of its column: {places:?}"
    );
    let mut taken = places.clone();
    taken.sort_unstable();
    assert!(taken.iter().copied().eq(0..count), "{places:?}");
    let mut stored = arrays.to_vec();
    for (column, place) in places.iter().enumerate() {
        stored[*place] = Arc::clone(&arrays[column]);
    }
    (stored, places)
}

/// Exactly the buffers of the kind are filled, one slot a row of the array.
fn assert_shape(view: &BatchColumnView, rows: usize, context: &str) {
    let filled = [
        view.bools().len(),
        view.i64s().len(),
        view.f64s().len(),
        view.spans().len(),
        view.rendered().len(),
        view.i32s().len(),
        view.f32s().len(),
        view.bytes16().len(),
        view.i128s().len(),
    ];
    let expected = match view.kind() {
        BatchKind::Bool => [rows, 0, 0, 0, 0, 0, 0, 0, 0],
        BatchKind::Int64
        | BatchKind::TimestampUs
        | BatchKind::Date32
        | BatchKind::Decimal64
        | BatchKind::Time64Us => [0, rows, 0, 0, 0, 0, 0, 0, 0],
        BatchKind::Float64 => [0, 0, rows, 0, 0, 0, 0, 0, 0],
        BatchKind::Text | BatchKind::Bytes => [0, 0, 0, rows, 0, 0, 0, 0, 0],
        BatchKind::Rendered => [0, 0, 0, rows, rows, 0, 0, 0, 0],
        BatchKind::Int32 | BatchKind::Date32Days => [0, 0, 0, 0, 0, rows, 0, 0, 0],
        BatchKind::Float32 => [0, 0, 0, 0, 0, 0, rows, 0, 0],
        BatchKind::Decimal128 => [0, 0, 0, 0, 0, 0, 0, 0, rows],
        BatchKind::Bytes16 => [0, 0, 0, 0, 0, 0, 0, rows, 0],
    };
    assert_eq!(filled, expected, "{context}");
    assert_eq!(view.nulls.len(), rows, "{context}");
    // A pin of today's structure: the scale of a view that is no decimal is
    // zero. `batch_parts_for_c` copies it into C's structure for every
    // kind; C reads it for a decimal only.
    if !matches!(view.kind(), BatchKind::Decimal64 | BatchKind::Decimal128) {
        assert_eq!(view.decimal_scale(), 0, "{context}");
    }
}

/// The scale C must get for a column of `kind` made from `array`: the one
/// of the array's type for a decimal, also when no live row has a value,
/// and zero for every other kind.
fn scale_for(kind: BatchKind, array: &ArrayRef) -> i32 {
    match array.data_type() {
        DataType::Decimal128(_, scale) if kind != BatchKind::Rendered => i32::from(*scale),
        _ => 0,
    }
}

/// Whether the row-at-a-time reader gives the same value for the row. It
/// spells a date, a decimal and binary as text, and the crate's own
/// renderers turn the value of the view into that text here. A fault in one
/// of those renderers passes this check; `as_c` writes its texts out
/// itself.
fn row_path_agrees(seen: &Cell, cell: &CellValue) -> bool {
    match (seen, cell) {
        (Cell::Bool(a), CellValue::Bool(b)) => a == b,
        (Cell::I64(a), CellValue::Int64(b))
        | (Cell::TimestampUs(a), CellValue::TimestampMicros(b)) => a == b,
        (Cell::F64(a), CellValue::Float64(b)) => *a == b.to_bits(),
        (Cell::Text(a) | Cell::Rendered(a), CellValue::Str(b)) => a == b,
        // The one type without an arm in `cell_from_arrow`.
        (Cell::Rendered(a), CellValue::Null) => a.is_empty(),
        (Cell::Bytes(a), CellValue::Str(b)) => hex_escape_bytes(a) == *b,
        (Cell::DateDays(a), CellValue::Str(b)) => format_pg_date_days(*a) == *b,
        (Cell::Decimal { unscaled, scale }, CellValue::Str(b)) => {
            let scale = i8::try_from(*scale).expect("a decimal scale");
            format_decimal128(*unscaled, scale) == *b
        }
        (Cell::Bytes16(a), CellValue::Str(b)) => uuid_text(a) == *b,
        (Cell::TimeUs(a), CellValue::Str(b)) => time_text(*a) == *b,
        _ => false,
    }
}

/// The kind of the view of `array` for these live rows.
fn kind_of(pinned: Pinned, array: &ArrayRef, live: &[u32]) -> BatchKind {
    match pinned {
        Always(kind) => kind,
        Pinned::Decimal { fits, wide } => {
            let past = live.iter().map(|&row| row as usize).any(|row| {
                let value = native::<Decimal128Type>(array, row);
                array.is_valid(row) && i64::try_from(value).is_err()
            });
            if past {
                wide
            } else {
                fits
            }
        }
    }
}

/// What every live row must read as, from the Arrow array alone. Only live
/// rows: what the slot of a dead row holds is unspecified.
fn expectations(source: &Source, array: &ArrayRef, live: &[u32]) -> Vec<(usize, Cell)> {
    let cell = |row| match (source.cell)(array, row) {
        _ if array.is_null(row) => Cell::Null,
        other => other,
    };
    live.iter()
        .map(|&row| (row as usize, cell(row as usize)))
        .collect()
}

/// The second observation layer: the fields of the view itself, and the
/// row-at-a-time reader beside them.
fn compare_view(
    view: &BatchColumnView,
    array: &ArrayRef,
    kind: BatchKind,
    expected: &[(usize, Cell)],
    context: &str,
) {
    assert_eq!(view.kind(), kind, "{context}");
    assert_shape(view, array.len(), context);
    assert_eq!(view.decimal_scale(), scale_for(kind, array), "{context}");
    for (row, cell) in expected {
        let (row, context) = (*row, format!("{context} row {row}"));
        let seen = decode_view(view, row);
        assert!(view.nulls[row] <= 1, "{context}");
        assert_eq!(seen, *cell, "{context}");
        if seen == Cell::Null {
            continue;
        }
        match view.kind() {
            BatchKind::Bool => assert!(view.bools()[row] <= 1, "{context}"),
            // C reads the span; the text it leads to is the view's own.
            BatchKind::Rendered => {
                assert_eq!(
                    view.spans()[row].ptr,
                    view.rendered()[row].as_ptr(),
                    "{context}"
                );
            }
            _ => {}
        }
        let by_row = cell_from_arrow(array, row).expect(&context);
        assert!(
            row_path_agrees(&seen, &by_row),
            "{context}: {seen:?} {by_row:?}"
        );
    }
}

/// Both layers of one view against `expected`.
fn compare(
    view: &BatchColumnView,
    array: &ArrayRef,
    live: &[u32],
    kind: BatchKind,
    expected: &[(usize, Cell)],
    context: &str,
) {
    assert_eq!(expected.len(), live.len(), "{context}");
    // The view first: it checks which buffers are filled before anything
    // is read through a pointer, so a view with the wrong buffer fails by
    // an assertion that names it.
    compare_view(view, array, kind, expected, context);
    #[cfg(feature = "host-integration")]
    as_c::compare(
        std::slice::from_ref(view),
        array.len(),
        live,
        (kind, scale_for(kind, array)),
        expected,
        context,
    );
}

/// Check one array for one list of live rows. With a decoy the array is
/// converted as the second of two arrays (`view_beside`), without one as
/// the only array. Returns how many rows were compared, and how many of
/// them were not NULL.
fn check(
    source: &Source,
    pinned: Pinned,
    (decoy, array): (Option<&ArrayRef>, &ArrayRef),
    live: &[u32],
    context: &str,
) -> [usize; 2] {
    let view = match decoy {
        Some(decoy) => view_beside(decoy, array, source.name, live),
        None => view_of(array, source.name, live).expect(context),
    };
    let kind = kind_of(pinned, array, live);
    let expected = expectations(source, array, live);
    compare(&view, array, live, kind, &expected, context);
    let values = expected.iter().filter(|(_, cell)| *cell != Cell::Null);
    [expected.len(), values.count()]
}

/// An array of the type and the length of `array` with other values and
/// other NULLs: a generated mask beside an array without a NULL, no NULL
/// beside an array that has some. Its values are generated, none is taken
/// from the list of edge values, so where the generator has more than a few
/// values to draw from it differs from `array` in the rows of the edge
/// values too. Two types are different: a `boolean` has two values, so
/// about half its rows differ, and every value of `int16` reads as the same
/// empty text, so only its NULLs differ.
fn decoy_of(source: &Source, array: &ArrayRef, rng: &mut Rng) -> ArrayRef {
    let edges = 64;
    let longer = (source.build)(rng, edges + array.len()).slice(edges, array.len());
    let decoy = if array.null_count() == 0 {
        let valid = (0..array.len()).map(|row| row % 2 == 1 && rng.below(3) != 0);
        masked(&longer, valid.collect())
    } else {
        longer
    };
    if array.len() >= 64 {
        let unlike = |row| {
            array.is_null(row) != decoy.is_null(row)
                || (source.cell)(array, row) != (source.cell)(&decoy, row)
        };
        let rows = (0..array.len()).filter(|&row| unlike(row)).count();
        // A mask alone tells the two apart for a type whose values all
        // read the same (`int16`): one row in three of it.
        assert!(
            rows > array.len() / 6,
            "{}: a decoy like its array",
            source.name
        );
        // The matrix tells a column from its decoy by the NULLs, and by the
        // values where the array has one: each on its own.
        let by_null = (0..array.len()).filter(|&row| array.is_null(row) != decoy.is_null(row));
        assert!(
            by_null.count() * 8 > array.len(),
            "{}: the NULLs of its array",
            source.name
        );
        let valued = array.len() - array.null_count();
        let by_value = (0..array.len()).filter(|&row| {
            array.is_valid(row) && (source.cell)(array, row) != (source.cell)(&decoy, row)
        });
        // Every value of `int16` reads the same.
        if source.name != "int16" {
            assert!(
                by_value.count() * 3 > valued || valued == 0,
                "{}: the values of its array",
                source.name
            );
        }
    }
    decoy
}

/// The arrays of one type under one pattern of NULLs: the whole array, its
/// windows and an array built without rows, each with the row of the whole
/// array it starts at.
fn arrangements(source: &Source, nulls: Nulls, rng: &mut Rng) -> Vec<(usize, ArrayRef)> {
    let built = ROWS + usize::from(matches!(nulls, Nulls::Valid));
    let whole = with_nulls(&(source.build)(rng, built), nulls, rng);
    assert_eq!(whole.len(), ROWS);
    let mut arrays = windows(&whole);
    arrays.push((0, with_nulls(&(source.build)(rng, 0), nulls, rng)));
    match nulls {
        Nulls::None => assert!(whole.nulls().is_none()),
        Nulls::Valid => {
            assert!(whole.nulls().is_some(), "a validity buffer");
            assert_eq!(whole.null_count(), 0);
        }
        Nulls::All => assert_eq!(whole.null_count(), ROWS),
        Nulls::Some => {
            for (_, window) in &arrays[..2] {
                assert!(window.is_null(0) && window.null_count() < window.len());
            }
            assert!(whole.is_null(0) && whole.is_null(ROWS - 1));
            assert_eq!(arrays[2].1.null_count(), 0, "a window without a NULL");
        }
    }
    arrays
}

#[test]
fn every_arrow_type_reads_back_from_its_view_in_every_arrangement() {
    let sources = sources();
    let names: Vec<&str> = sources.iter().map(|source| source.name).collect();
    for (name, _) in KINDS {
        assert_eq!(names.iter().filter(|&&n| n == name).count(), 1, "{name}");
    }
    assert_eq!(names.len(), KINDS.len());
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for source in &sources {
        let pinned = pinned(source.name);
        for nulls in [Nulls::None, Nulls::Some, Nulls::All, Nulls::Valid] {
            let [mut rows, mut values, mut beside] = [0; 3];
            for (start, array) in &arrangements(source, nulls, &mut rng) {
                // The whole array and its first window are converted from
                // the second place among the arrays, beside a decoy; the
                // others alone, from the first.
                let decoy = (array.len() >= 77).then(|| decoy_of(source, array, &mut rng));
                beside += usize::from(decoy.is_some());
                for live in live_lists(array) {
                    let context = format!(
                        "{} with {nulls:?} NULLs, {} rows from {start}, {}, live {live:?}",
                        source.name,
                        array.len(),
                        if decoy.is_some() {
                            "beside a decoy"
                        } else {
                            "alone"
                        },
                    );
                    let arrays = (decoy.as_ref(), array);
                    let [compared, not_null] = check(source, pinned, arrays, &live, &context);
                    rows += compared;
                    values += not_null;
                }
            }
            // The four arrays with rows hold 137, 77, 70 and 17 of them.
            // Without a NULL each gives eight lists: all, every other, a
            // quarter, a quarter less one, three of one or two rows, none.
            let context = format!("{} with {nulls:?} NULLs", source.name);
            assert_eq!(beside, 2, "{context}");
            let lists = |rows: usize| rows + rows.div_ceil(2) + rows / 4 * 2 - 1 + 4;
            let plain = lists(137) + lists(77) + lists(70) + lists(17);
            match nulls {
                Nulls::None | Nulls::Valid => assert_eq!([rows, values], [plain; 2], "{context}"),
                // Two more lists, of NULL rows only.
                Nulls::All => {
                    let more = (137 + 33) + (77 + 18) + (70 + 16) + (17 + 3);
                    assert_eq!([rows, values], [plain + more, 0], "{context}");
                }
                // Rows that are NULL and rows that are not were compared,
                // in numbers the mask decides.
                Nulls::Some => {
                    assert!(rows > plain && values > plain / 3, "{context}");
                    assert!(rows - values > plain / 6, "{context}");
                }
            }
        }
    }
}

/// The columns of the batch of several columns, each with its NULLs. No two
/// columns have the same NULLs, whatever their kinds: one has none, one has
/// only NULLs, and every other has a generated mask of its own.
const SEVERAL: [(&str, Nulls); 32] = [
    ("boolean", Nulls::Some),
    ("int32", Nulls::Some),
    ("utf8", Nulls::Some),
    ("decimal128(38,2)", Nulls::Some),
    ("time64(us)", Nulls::Some),
    ("float64", Nulls::Some),
    ("decimal128(38,0) past 64 bits", Nulls::Some),
    ("binary", Nulls::Some),
    ("boolean", Nulls::Some),
    ("int64", Nulls::None),
    ("large_utf8", Nulls::Some),
    ("decimal128(38,38)", Nulls::Some),
    ("float32", Nulls::Some),
    ("large_binary", Nulls::Some),
    ("date32", Nulls::All),
    ("timestamp(us)", Nulls::Some),
    ("timestamp(ms, UTC)", Nulls::Some),
    ("date32", Nulls::Some),
    ("date32", Nulls::Some),
    ("time32(ms)", Nulls::Some),
    ("timestamp(ns)", Nulls::Some),
    ("date64", Nulls::Some),
    // Last, so that the generator gives every column above what it had: a
    // second column of each kind that only one above has.
    ("int32", Nulls::Some),
    ("float32", Nulls::Some),
    ("float64", Nulls::Some),
    ("int64", Nulls::Some),
    ("fixed_size_binary(16)", Nulls::Some),
    ("fixed_size_binary(16)", Nulls::Some),
    // What is still text, now that a time is not.
    ("decimal128(10,-2)", Nulls::Some),
    ("decimal128(10,-1)", Nulls::Some),
    ("decimal128(38,5) all past 64 bits", Nulls::Some),
    ("decimal128(38,9) all past 64 bits", Nulls::Some),
];

const SEVERAL_ROWS: usize = 97;

/// One array for each line of `SEVERAL`, with its source.
fn several_columns(sources: &[Source]) -> Vec<(&Source, ArrayRef)> {
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    (SEVERAL.iter())
        .map(|(name, nulls)| {
            let source = sources.iter().find(|source| source.name == *name);
            let source = source.expect("a source");
            let built = SEVERAL_ROWS + usize::from(matches!(nulls, Nulls::Valid));
            let array = with_nulls(&(source.build)(&mut rng, built), *nulls, &mut rng);
            assert_eq!(array.len(), SEVERAL_ROWS, "{name}");
            (source, array)
        })
        .collect()
}

/// Every row; every other row, which leaves rows dead and still passes
/// over every row; twenty rows from the first to the last, filled row by
/// row; and rows past the edge values that two sources of one type share.
/// Each list holds enough rows where a generated mask may or may not have a
/// NULL for every two of the masks to differ on it, which
/// `assert_tells_columns_apart` checks.
fn several_lists() -> [Vec<u32>; 4] {
    let all = every_row(SEVERAL_ROWS);
    let alternate: Vec<u32> = all.iter().copied().step_by(2).collect();
    assert!(alternate.len() < SEVERAL_ROWS && alternate.len() >= SEVERAL_ROWS / 4);
    let sparse = spread(SEVERAL_ROWS, 20);
    let late = vec![
        27, 29, 31, 33, 36, 38, 44, 47, 53, 61, 62, 66, 68, 71, 74, 78, 81, 85, 88, 90, 92, 94,
    ];
    assert!(sparse.len() < SEVERAL_ROWS / 4 && late.len() < SEVERAL_ROWS / 4);
    [all, alternate, sparse, late]
}

/// The kinds an Arrow type converts to: every one but `Date32`.
const PRODUCED_KINDS: [BatchKind; 14] = [
    BatchKind::Bool,
    BatchKind::Int64,
    BatchKind::Float64,
    BatchKind::TimestampUs,
    BatchKind::Text,
    BatchKind::Bytes,
    BatchKind::Rendered,
    BatchKind::Decimal64,
    BatchKind::Int32,
    BatchKind::Float32,
    BatchKind::Date32Days,
    BatchKind::Bytes16,
    BatchKind::Time64Us,
    BatchKind::Decimal128,
];

/// A value as C reads it, without its kind: one byte, an integer, a float,
/// sixteen bytes or a span. Two kinds whose buffers are of one type have the same form here.
#[derive(PartialEq)]
enum Raw {
    Byte(bool),
    Wide(i64),
    Float(u64),
    Sixteen([u8; 16]),
    Huge(i128),
    Span(Vec<u8>),
}

fn raw(cell: &Cell) -> Option<Raw> {
    Some(match cell {
        Cell::Null => return None,
        Cell::Bool(value) => Raw::Byte(*value),
        Cell::I64(value)
        | Cell::TimestampUs(value)
        | Cell::DateDays(value)
        | Cell::TimeUs(value) => Raw::Wide(*value),
        Cell::Decimal { unscaled, .. } => match i64::try_from(*unscaled) {
            Ok(fits) => Raw::Wide(fits),
            Err(_) => Raw::Huge(*unscaled),
        },
        Cell::F64(bits) => Raw::Float(*bits),
        Cell::Text(text) | Cell::Rendered(text) => Raw::Span(text.clone().into_bytes()),
        Cell::Bytes(bytes) => Raw::Span(bytes.clone()),
        Cell::Bytes16(bytes) => Raw::Sixteen(*bytes),
    })
}

/// Whether the values of two kinds lie in buffers of one type.
fn one_buffer_type(one: BatchKind, other: BatchKind) -> bool {
    let buffer = |kind| match kind {
        BatchKind::Bool => 0,
        BatchKind::Int64
        | BatchKind::TimestampUs
        | BatchKind::Date32
        | BatchKind::Decimal64
        | BatchKind::Time64Us => 1,
        BatchKind::Float64 => 2,
        BatchKind::Text | BatchKind::Bytes | BatchKind::Rendered => 3,
        BatchKind::Int32 | BatchKind::Date32Days => 4,
        BatchKind::Float32 => 5,
        BatchKind::Bytes16 => 6,
        BatchKind::Decimal128 => 7,
    };
    buffer(one) == buffer(other)
}

/// The scale of a column, if it is a decimal with a value.
fn scale_of(column: &[(usize, Cell)]) -> Option<i32> {
    column.iter().find_map(|(_, cell)| match cell {
        Cell::Decimal { scale, .. } => Some(*scale),
        _ => None,
    })
}

/// The precondition of the tests of several columns, for one list of live
/// rows. The rule: for every field C reads of a column, no two columns of
/// the batch hold the same content on the live rows, so a reader handed
/// that field of another column reads something wrong. It asserts exactly
/// this:
///
/// 1. each kind of `PRODUCED_KINDS` has two or more columns with a value, a
///    live row that is not NULL;
/// 2. NULL bytes: every pair of columns, whatever their kinds, differs in
///    its NULLs on a live row;
/// 3. values and spans: every pair of columns whose kinds have buffers of
///    one type (`one_buffer_type`: the five kinds of 64-bit integers
///    together, the two of 32-bit integers, the three kinds of spans) and
///    that both have a value differs in a value, read without its kind, on a
///    live row that is NULL in neither. A decimal counts by its unscaled
///    number;
/// 4. scale: every pair of decimal columns that both have a value differs
///    in scale, and two of the scales are not zero.
///
/// What is not compared, and why. 3 and 4 leave out a pair with a column of
/// NULLs only: it has no row to compare a value in and no cell that carries
/// its scale, and C takes no value from a NULL row (its NULLs are compared
/// under 2, and `compare_view` and `as_c` compare its scale with the type
/// of its array). 3 leaves out a pair whose buffers are of different types:
/// the two have no common reading. Two columns always agree in the fields C
/// does not read of them: the scale of a column that is no decimal is zero,
/// and of `values` and `spans` the one its kind does not use is null.
fn assert_tells_columns_apart(kinds: &[BatchKind], expected: &[Vec<(usize, Cell)>], context: &str) {
    let valued = |column: usize| expected[column].iter().any(|(_, cell)| *cell != Cell::Null);
    for kind in PRODUCED_KINDS {
        let with_values =
            (0..kinds.len()).filter(|&column| kinds[column] == kind && valued(column));
        assert!(
            with_values.count() >= 2,
            "{context}: two columns of {kind:?} with a value"
        );
    }
    for one in 0..kinds.len() {
        for other in one + 1..kinds.len() {
            let pair = format!(
                "{context}: columns {one} of {:?} and {other} of {:?}",
                kinds[one], kinds[other]
            );
            let rows = || expected[one].iter().zip(&expected[other]);
            let nulls = rows().any(|((_, a), (_, b))| (*a == Cell::Null) != (*b == Cell::Null));
            assert!(nulls, "{pair} have the same NULLs");
            if !(one_buffer_type(kinds[one], kinds[other]) && valued(one) && valued(other)) {
                continue;
            }
            let apart = rows().any(|((_, a), (_, b))| match (raw(a), raw(b)) {
                (Some(a), Some(b)) => a != b,
                _ => false,
            });
            assert!(apart, "{pair} have the same values");
            let scales = (scale_of(&expected[one]), scale_of(&expected[other]));
            assert!(
                scales.0 != scales.1 || scales.0.is_none(),
                "{pair} have one scale"
            );
        }
    }
    let mut scales: Vec<i32> = (expected.iter())
        .filter_map(|column| scale_of(column).filter(|scale| *scale != 0))
        .collect();
    scales.sort_unstable();
    scales.dedup();
    assert!(scales.len() >= 2, "{context}: decimal scales {scales:?}");
}

/// The kind and the expected rows of every column of the batch of several
/// columns, after `assert_tells_columns_apart` held for them.
fn several_columns_expected(
    chosen: &[(&Source, ArrayRef)],
    live: &[u32],
    context: &str,
) -> (Vec<BatchKind>, Vec<Vec<(usize, Cell)>>) {
    let kinds: Vec<BatchKind> = (chosen.iter())
        .map(|(source, array)| kind_of(pinned(source.name), array, live))
        .collect();
    let expected: Vec<_> = (chosen.iter())
        .map(|(source, array)| expectations(source, array, live))
        .collect();
    assert_tells_columns_apart(&kinds, &expected, context);
    (kinds, expected)
}

/// Several columns converted in one call: every view holds the kind, the
/// NULLs and the values of its own array. The projection is not the
/// identity: `stored_elsewhere` puts the array of every column at another
/// place than the column has in the output. This is the second observation
/// layer of what `as_c::every_column_of_one_batch_reaches_c_as_itself`
/// reads from C's structure, and the only one of the reader-only build.
#[test]
fn every_column_of_one_conversion_reads_back_as_itself() {
    let sources = sources();
    let chosen = several_columns(&sources);
    let arrays: Vec<ArrayRef> = chosen.iter().map(|(_, array)| Arc::clone(array)).collect();
    let names: Vec<String> = (chosen.iter())
        .map(|(source, _)| source.name.to_string())
        .collect();
    let (stored, places) = stored_elsewhere(&arrays);
    for live in several_lists() {
        let context = format!("{} columns, live {live:?}", names.len());
        let views = ParquetRows::array_columns(&stored, places.iter().copied(), &names, &live);
        let views = views.expect(&context);
        assert_eq!(views.len(), chosen.len(), "{context}");
        let (kinds, expected) = several_columns_expected(&chosen, &live, &context);
        for (place, (source, array)) in chosen.iter().enumerate() {
            let context = format!("{context}, column {place} {}", source.name);
            compare_view(
                &views[place],
                array,
                kinds[place],
                &expected[place],
                &context,
            );
        }
    }
}

/// The kind and every row of a column whose rows are all live, after both
/// layers were seen to give the same rows.
fn read(array: &ArrayRef) -> (BatchKind, Vec<Cell>) {
    let live = every_row(array.len());
    let view = view_of(array, "edge", &live).expect("a view");
    let cells = live.iter().map(|&row| decode_view(&view, row as usize));
    let cells: Vec<(usize, Cell)> = cells.enumerate().collect();
    compare(&view, array, &live, view.kind(), &cells, "edge");
    (
        view.kind(),
        cells.into_iter().map(|(_, cell)| cell).collect(),
    )
}

/// The same through the view alone, for values whose text is not checked.
fn read_without_text(array: &ArrayRef) -> (BatchKind, Vec<Cell>) {
    let live = every_row(array.len());
    let view = view_of(array, "edge", &live).expect("a view");
    let cells = live.iter().map(|&row| decode_view(&view, row as usize));
    (view.kind(), cells.collect())
}

fn shared(array: impl Array + 'static) -> ArrayRef {
    Arc::new(array)
}

fn of<T: ArrowPrimitiveType>(values: &[T::Native]) -> ArrayRef {
    Arc::new(PrimitiveArray::<T>::from_iter_values(
        values.iter().copied(),
    ))
}

#[test]
fn the_limits_of_integers_floats_and_dates_cross_unchanged() {
    let (kind, cells) = read(&of::<Int32Type>(&[i32::MIN, i32::MAX]));
    assert_eq!(kind, BatchKind::Int32);
    assert_eq!(cells, [Cell::I64(-2_147_483_648), Cell::I64(2_147_483_647)]);
    let (kind, cells) = read(&of::<Int64Type>(&[i64::MIN, i64::MAX]));
    assert_eq!(kind, BatchKind::Int64);
    assert_eq!(cells, [Cell::I64(i64::MIN), Cell::I64(i64::MAX)]);

    let floats = [
        -0.0,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::from_bits(1),
        0.1,
    ];
    let (kind, cells) = read(&of::<Float32Type>(&floats));
    assert_eq!(kind, BatchKind::Float32);
    let tenth = 0.100_000_001_490_116_12_f64;
    assert_ne!(tenth.to_bits(), 0.1_f64.to_bits());
    assert_eq!(
        cells,
        [
            Cell::F64(1 << 63),
            Cell::F64(f64::INFINITY.to_bits()),
            Cell::F64(f64::NEG_INFINITY.to_bits()),
            // 2^-149, the smallest 32-bit subnormal, is a normal 64-bit float
            Cell::F64((1023 - 149) << 52),
            // the widened 32-bit tenth is not the shortest spelling of 0.1
            Cell::F64(tenth.to_bits()),
        ]
    );
    let (_, cells) = read(&of::<Float32Type>(&[f32::NAN]));
    assert_eq!(cells, [Cell::F64(f64::NAN.to_bits())]);
    let subnormal = f64::from_bits(1);
    let (kind, cells) = read(&of::<Float64Type>(&[-0.0, f64::NAN, subnormal, 0.1]));
    assert_eq!(kind, BatchKind::Float64);
    assert_eq!(
        cells,
        [
            Cell::F64(1 << 63),
            Cell::F64(f64::NAN.to_bits()),
            Cell::F64(1),
            Cell::F64(0.1_f64.to_bits()),
        ]
    );

    // The day before the epoch, the two ends of 32 bits, and 9999-12-31.
    let days = [-1, i32::MIN, i32::MAX, 2_932_896];
    let (kind, cells) = read(&of::<Date32Type>(&days));
    assert_eq!(kind, BatchKind::Date32Days);
    assert_eq!(cells, days.map(|day| Cell::DateDays(i64::from(day))));
    // A date in milliseconds is a plain number to the host.
    let (kind, cells) = read(&of::<Date64Type>(&[-86_400_000, i64::MAX]));
    assert_eq!(kind, BatchKind::Int64);
    assert_eq!(cells, [Cell::I64(-86_400_000), Cell::I64(i64::MAX)]);
}

#[test]
fn timestamps_rescale_to_microseconds_at_their_limits() {
    let stamps = |values: &[i64]| {
        values
            .iter()
            .map(|&v| Cell::TimestampUs(v))
            .collect::<Vec<_>>()
    };
    let seconds = [-1, i64::MAX / 1_000_000, i64::MIN / 1_000_000];
    let (kind, cells) = read(&of::<TimestampSecondType>(&seconds));
    assert_eq!(kind, BatchKind::TimestampUs);
    assert_eq!(
        cells,
        stamps(&[
            -1_000_000,
            9_223_372_036_854_000_000,
            -9_223_372_036_854_000_000
        ])
    );
    let millis = [-1, i64::MAX / 1_000, i64::MIN / 1_000];
    let (_, cells) = read(&of::<TimestampMillisecondType>(&millis));
    assert_eq!(
        cells,
        stamps(&[
            -1_000,
            9_223_372_036_854_775_000,
            -9_223_372_036_854_775_000
        ])
    );
    let (_, cells) = read(&of::<TimestampMicrosecondType>(&[-1, i64::MIN, i64::MAX]));
    assert_eq!(cells, stamps(&[-1, i64::MIN, i64::MAX]));
    // Toward zero: the last nanoseconds before the epoch read as the epoch.
    let nanos = [-1, -999, -1_000, -1_001, 999, 1_000, i64::MIN, i64::MAX];
    let (_, cells) = read(&of::<TimestampNanosecondType>(&nanos));
    assert_eq!(
        cells,
        stamps(&[
            0,
            0,
            -1,
            -1,
            0,
            1,
            -9_223_372_036_854_775,
            9_223_372_036_854_775
        ])
    );
    // A zone leaves the count as it is.
    let zoned: ArrayRef = Arc::new(
        PrimitiveArray::<TimestampMillisecondType>::from_iter_values([-1, 7])
            .with_timezone("+05:30"),
    );
    let (kind, cells) = read(&zoned);
    assert_eq!(kind, BatchKind::TimestampUs);
    assert_eq!(cells, stamps(&[-1_000, 7_000]));
}

/// The text of the host's fallback for every row of `array`, where the host
/// interface is built in.
fn assert_fallback(array: &ArrayRef, expected: &[&str]) {
    #[cfg(feature = "host-integration")]
    {
        let view = view_of(array, "text", &every_row(array.len())).expect("a view");
        let texts: Vec<String> = (0..array.len())
            .map(|row| as_c::fallback(&view, row))
            .collect();
        assert_eq!(texts, expected);
    }
    #[cfg(not(feature = "host-integration"))]
    assert_eq!(array.len(), expected.len());
}

/// The text of a date and of a timestamp, written out: no calendar of the
/// test stands between the value and what PostgreSQL parses.
#[test]
fn calendar_edge_days_spell_as_postgresql_reads_them() {
    let dates = [
        (11_016, "2000-02-29"),
        (11_017, "2000-03-01"),
        (-25_509, "1900-02-28"),
        (-25_508, "1900-03-01"),
        (47_540, "2100-02-28"),
        (47_541, "2100-03-01"),
        (-135_081, "1600-02-29"),
        (-719_469, "0001-02-29 BC"),
        (-719_468, "0001-03-01 BC"),
        (-719_163, "0001-12-31 BC"),
        (-719_162, "0001-01-01"),
        (0, "1970-01-01"),
    ];
    let texts = dates.map(|(_, text)| text);
    let array = of::<Date32Type>(&dates.map(|(day, _)| day));
    let (kind, cells) = read(&array);
    assert_eq!(kind, BatchKind::Date32Days);
    assert_eq!(cells, dates.map(|(day, _)| Cell::DateDays(i64::from(day))));
    for (row, text) in texts.iter().enumerate() {
        assert_eq!(
            cell_from_arrow(&array, row).expect("a date"),
            CellValue::Str((*text).to_string())
        );
    }
    assert_fallback(&array, &texts);

    let stamps = [
        (11_016 * DAY + (DAY - 1), "2000-02-29 23:59:59.999999+00"),
        (11_017 * DAY, "2000-03-01 00:00:00.000000+00"),
        (-25_508 * DAY - 1, "1900-02-28 23:59:59.999999+00"),
        (-135_081 * DAY, "1600-02-29 00:00:00.000000+00"),
        (-719_469 * DAY, "0001-02-29 00:00:00.000000+00 BC"),
        (-62_135_596_800_000_001, "0001-12-31 23:59:59.999999+00 BC"),
        (-62_135_596_800_000_000, "0001-01-01 00:00:00.000000+00"),
        (-1, "1969-12-31 23:59:59.999999+00"),
    ];
    let texts = stamps.map(|(_, text)| text);
    let array = of::<TimestampMicrosecondType>(&stamps.map(|(micros, _)| micros));
    let (kind, cells) = read(&array);
    assert_eq!(kind, BatchKind::TimestampUs);
    assert_eq!(cells, stamps.map(|(micros, _)| Cell::TimestampUs(micros)));
    for (micros, text) in stamps {
        assert_eq!(format_timestamp_micros(micros), text);
    }
    assert_fallback(&array, &texts);
}

fn decimals(precision: u8, scale: i8, values: &[i128]) -> ArrayRef {
    Arc::new(
        PrimitiveArray::<Decimal128Type>::from_iter_values(values.iter().copied())
            .with_data_type(DataType::Decimal128(precision, scale)),
    )
}

#[test]
fn decimals_cross_as_64_bits_until_a_live_value_needs_more() {
    let number = |unscaled, scale| Cell::Decimal { unscaled, scale };
    let (kind, cells) = read(&decimals(38, 2, &[E18 - 1, E18, -E18, 5]));
    assert_eq!(kind, BatchKind::Decimal64);
    assert_eq!(cells, [E18 - 1, E18, -E18, 5].map(|cents| number(cents, 2)));
    let (least, most) = (i128::from(i64::MIN), i128::from(i64::MAX));
    let (kind, cells) = read(&decimals(38, 0, &[least, most]));
    assert_eq!(kind, BatchKind::Decimal64);
    assert_eq!(cells, [number(least, 0), number(most, 0)]);
    let (kind, cells) = read(&decimals(38, 38, &[1, -E18]));
    assert_eq!(kind, BatchKind::Decimal64);
    assert_eq!(cells, [number(1, 38), number(-E18, 38)]);

    // The first value past each end of 64 bits decides alone. Then the
    // whole column has 128 bits, also the rows that would fit. The texts are
    // for a column of another type than numeric.
    let thirty_eight = "9".repeat(38);
    let negative = format!("-{thirty_eight}");
    let cents = format!("-{}.99", "9".repeat(36));
    let fraction = format!("0.{thirty_eight}");
    let smallest = format!("-0.{}1", "0".repeat(37));
    for (scale, values, texts) in [
        (0, &[most + 1][..], &["9223372036854775808"][..]),
        (0, &[least - 1], &["-9223372036854775809"]),
        (0, &[nines(), -nines(), 0], &[&thirty_eight, &negative, "0"]),
        (
            2,
            &[-nines(), 5, most + 1],
            &[&cents, "0.05", "92233720368547758.08"],
        ),
        (38, &[nines(), -1], &[&fraction, &smallest]),
    ] {
        let array = decimals(38, scale, values);
        let (kind, cells) = read(&array);
        assert_eq!(kind, BatchKind::Decimal128);
        let stored = values.iter().map(|value| number(*value, scale.into()));
        assert_eq!(cells, stored.collect::<Vec<_>>());
        assert_fallback(&array, texts);
    }
    let alone = decimals(38, 0, &[1, 2, 3, most + 1, 5, 6, 7, 8]);
    let view = view_of(&alone, "alone", &[3]).expect("a view");
    assert_eq!(view.kind(), BatchKind::Decimal128);
    assert_eq!(decode_view(&view, 3), number(most + 1, 0));

    // The value past 64 bits decides only while it is live and not NULL.
    let wide = decimals(38, 2, &[nines(), 5, 6, 7, 8, 9, 10, 11]);
    let dead = view_of(&wide, "wide", &[1]).expect("a view");
    assert_eq!(dead.kind(), BatchKind::Decimal64);
    assert_eq!(decode_view(&dead, 1), number(5, 2));
    let null = masked(&decimals(38, 2, &[5, nines()]), vec![true, false]);
    let (kind, cells) = read(&null);
    assert_eq!(kind, BatchKind::Decimal64);
    assert_eq!(cells, [number(5, 2), Cell::Null]);

    // A DEFECT, pinned only so that its fix is seen: a negative scale reads
    // as the unscaled number, 123 where the value is 12300.
    let (kind, cells) = read(&decimals(10, -2, &[123, -123]));
    assert_eq!(kind, BatchKind::Rendered);
    let text = |value: &str| Cell::Rendered(value.to_string());
    assert_eq!(cells, [text("123"), text("-123")]);
}

#[test]
fn times_uuids_text_and_bytes_cross_at_their_limits() {
    // Microseconds, and the text that a column of another type than time
    // gets. The last second may be the 24th hour, as PostgreSQL has it.
    let time = |array: ArrayRef, micros: &[i64], texts: &[&str]| {
        let (kind, cells) = read(&array);
        assert_eq!(kind, BatchKind::Time64Us);
        let expected: Vec<Cell> = micros.iter().copied().map(Cell::TimeUs).collect();
        assert_eq!(cells, expected);
        assert_fallback(&array, texts);
    };
    let micros = [0, DAY - 1, 5, DAY];
    let texts = [
        "00:00:00.000000",
        "23:59:59.999999",
        "00:00:00.000005",
        "24:00:00.000000",
    ];
    time(of::<Time64MicrosecondType>(&micros), &micros, &texts);
    time(
        of::<Time64NanosecondType>(&[86_399_999_999_999, 999, 1_000, -999]),
        &[DAY - 1, 0, 1, 0],
        &[
            "23:59:59.999999",
            "00:00:00.000000",
            "00:00:00.000001",
            "00:00:00.000000",
        ],
    );
    time(
        of::<Time32MillisecondType>(&[86_399_999, 5]),
        &[86_399_999_000, 5_000],
        &["23:59:59.999000", "00:00:00.005000"],
    );
    time(
        of::<Time32SecondType>(&[0, 86_399]),
        &[0, 86_399_000_000],
        &["00:00:00.000000", "23:59:59.000000"],
    );
    // No time of day. C sees each as it is and leaves it to the text, whose
    // odd spelling is the one that PostgreSQL always got.
    let (_, cells) = read_without_text(&of::<Time64MicrosecondType>(&[-1, DAY + 1, i64::MIN]));
    assert_eq!(cells, [-1, DAY + 1, i64::MIN].map(Cell::TimeUs));
    let none = of::<Time64MicrosecondType>(&[-1, DAY + 1]);
    assert_fallback(&none, &["00:00:00.-00001", "24:00:00.000001"]);
    let (_, cells) = read_without_text(&of::<Time32SecondType>(&[i32::MIN, i32::MAX]));
    let ends = [i64::from(i32::MIN), i64::from(i32::MAX)];
    assert_eq!(cells, ends.map(|seconds| Cell::TimeUs(seconds * 1_000_000)));

    let mixed = *b"\x01\x23\x45\x67\x89\xab\xcd\xef\x00\xff\x10\x20\x30\x40\x50\x60";
    let uuids = [[0; 16], [0xff; 16], mixed].into_iter();
    let uuids: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(uuids).expect("uuids"));
    let (kind, cells) = read(&uuids);
    assert_eq!(kind, BatchKind::Bytes16);
    assert_eq!(cells, [[0; 16], [0xff; 16], mixed].map(Cell::Bytes16));
    // The text that a column of another type than uuid gets.
    assert_fallback(
        &uuids,
        &[
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
            "01234567-89ab-cdef-00ff-102030405060",
        ],
    );

    let words = ["", "été", "日本語 🎉"];
    let expected = words.map(|word| Cell::Text(word.to_string()));
    let (kind, cells) = read(&shared(StringArray::from_iter_values(words)));
    assert_eq!(kind, BatchKind::Text);
    assert_eq!(cells, expected);
    let (kind, cells) = read(&shared(LargeStringArray::from_iter_values(words)));
    assert_eq!(kind, BatchKind::Text);
    assert_eq!(cells, expected);

    let blobs: [&[u8]; 3] = [b"", b"\x01\x00\x02", b"\x00"];
    let expected = blobs.map(|blob| Cell::Bytes(blob.to_vec()));
    let (kind, cells) = read(&shared(BinaryArray::from_iter_values(blobs)));
    assert_eq!(kind, BatchKind::Bytes);
    assert_eq!(cells, expected);
    let (kind, cells) = read(&shared(LargeBinaryArray::from_iter_values(blobs)));
    assert_eq!(kind, BatchKind::Bytes);
    assert_eq!(cells, expected);
}

#[test]
fn a_nul_in_live_text_stops_the_batch_and_one_in_a_dead_row_does_not() {
    let words = ["plain", "nul\0inside", "a", "b", "c", "d", "e", "f"];
    let arrays: [ArrayRef; 2] = [
        Arc::new(StringArray::from_iter_values(words)),
        Arc::new(LargeStringArray::from_iter_values(words)),
    ];
    for array in &arrays {
        for live in [vec![1], every_row(words.len())] {
            let error = view_of(array, "note", &live).expect_err("a NUL in live text");
            assert!(
                matches!(&error, StorageError::Decode(text) if text
                    == "column \"note\" value contains an interior NUL byte and cannot be \
                        returned as text"),
                "{error:?}"
            );
        }
        // Row 1 is dead here: its text is never looked at.
        let view = view_of(array, "note", &[0, 2]).expect("no live NUL");
        assert_eq!(decode_view(&view, 0), Cell::Text("plain".into()));
        assert_eq!(decode_view(&view, 2), Cell::Text("a".into()));
    }
    // A NUL is refused wherever it stands in a live text: first, last, alone.
    for word in ["\0lead", "trail\0", "\0"] {
        let words = ["plain", word];
        let both: [ArrayRef; 2] = [
            Arc::new(StringArray::from_iter_values(words)),
            Arc::new(LargeStringArray::from_iter_values(words)),
        ];
        for array in &both {
            let error = view_of(array, "note", &[1]).expect_err("a NUL in live text");
            assert!(
                matches!(&error, StorageError::Decode(text) if text.contains("interior NUL")),
                "{error:?}"
            );
            view_of(array, "note", &[0]).expect("no live NUL");
        }
    }
    // A name belongs to the place of the column in the output, not to the
    // place of its array among the arrays.
    let other: ArrayRef = of::<Int64Type>(&[0; 8]);
    let both = [other, Arc::clone(&arrays[0])];
    let names = ["first".to_string(), "second".to_string()];
    let error = ParquetRows::array_columns(&both, [1].into_iter(), &names, &[1])
        .expect_err("a NUL in live text");
    assert!(
        matches!(&error, StorageError::Decode(text) if text.starts_with("column \"first\" ")),
        "{error:?}"
    );
    // The same with both columns asked for in the other order than their
    // arrays stand in, for either width of offsets.
    for array in &arrays {
        let both = [Arc::clone(array), of::<Int64Type>(&[0; 8])];
        let error = ParquetRows::array_columns(&both, [1, 0].into_iter(), &names, &[1])
            .expect_err("a NUL in live text");
        assert!(
            matches!(&error, StorageError::Decode(text) if text.starts_with("column \"second\" ")),
            "{error:?}"
        );
    }
}

/// The first, a middle and the last row of eight, and every row but it.
fn places() -> [(usize, Vec<u32>); 3] {
    [0, 3, 7].map(|place| {
        let others = every_row(8)
            .into_iter()
            .filter(|&row| row as usize != place);
        (place, others.collect())
    })
}

fn row_of(place: usize) -> u32 {
    u32::try_from(place).expect("a row")
}

/// The refusal of a NUL at each of its boundaries: the NUL as the first
/// byte, the last, the only one, inside and twice; the row that holds it as
/// the first, a middle and the last row; that row live (refused, alone and
/// among every row), dead (not refused: its text is never looked at) and
/// NULL with the bytes still under it (not refused: it reads as NULL). The
/// NUL is refused also beside a NULL in another row, and from inside a
/// window of the array; a window that leaves its row out is not refused.
#[test]
fn a_nul_is_refused_at_either_end_of_a_text_in_any_row_that_is_live_and_not_null() {
    const REFUSAL: &str =
        "column \"note\" value contains an interior NUL byte and cannot be returned as text";
    let plain = ["p", "", "r", "s", "t", "u", "v", "w"];
    let cells = |but: usize| {
        let cell = |row: usize| {
            if row == but {
                Cell::Null
            } else {
                Cell::Text(plain[row].into())
            }
        };
        (0..8).map(cell).collect::<Vec<Cell>>()
    };
    for word in ["\0lead", "trail\0", "\0", "in\0side", "\0\0"] {
        for (place, others) in places() {
            let mut words = plain;
            words[place] = word;
            let arrays: [ArrayRef; 2] = [
                Arc::new(StringArray::from_iter_values(words)),
                Arc::new(LargeStringArray::from_iter_values(words)),
            ];
            for array in &arrays {
                let context = format!("{word:?} in row {place} of {}", array.data_type());
                for live in [vec![row_of(place)], every_row(8)] {
                    let error = view_of(array, "note", &live).expect_err(&context);
                    assert!(
                        matches!(&error, StorageError::Decode(text) if text == REFUSAL),
                        "{context}: {error:?}"
                    );
                }
                let view = view_of(array, "note", &others).expect(&context);
                for &row in &others {
                    let row = row as usize;
                    assert_eq!(decode_view(&view, row), cells(8)[row], "{context}");
                }
                // A NULL in another row changes nothing: the NUL is refused.
                let mut valid = vec![true; 8];
                valid[(place + 1) % 8] = false;
                let beside = masked(array, valid);
                for live in [vec![row_of(place)], every_row(8)] {
                    let error = view_of(&beside, "note", &live).expect_err(&context);
                    assert!(
                        matches!(&error, StorageError::Decode(text) if text == REFUSAL),
                        "{context}: {error:?}"
                    );
                }
                // A window of the array that leaves the row out holds no NUL.
                for (start, rows) in [(0, place), (place + 1, 7 - place)] {
                    let (kind, seen) = read(&array.slice(start, rows));
                    assert_eq!(kind, BatchKind::Text, "{context}");
                    assert_eq!(seen, cells(8)[start..start + rows], "{context}");
                }
                // A window of two rows that holds the row is refused.
                let inside = array.slice(place.saturating_sub(1), 2);
                let error = view_of(&inside, "note", &[0, 1]).expect_err(&context);
                assert!(
                    matches!(&error, StorageError::Decode(text) if text == REFUSAL),
                    "{context}: {error:?}"
                );
                let mut valid = vec![true; 8];
                valid[place] = false;
                let (kind, read) = read(&masked(array, valid));
                assert_eq!(kind, BatchKind::Text, "{context}");
                assert_eq!(read, cells(place), "{context}");
            }
        }
    }
}

/// An array of seconds or of milliseconds.
fn coarse_stamps(unit: &str, values: &[i64]) -> ArrayRef {
    match unit {
        "s" => of::<TimestampSecondType>(values),
        _ => of::<TimestampMillisecondType>(values),
    }
}

/// The refusal of a timestamp that microseconds cannot hold, at each of its
/// boundaries, for both units that are multiplied (seconds and
/// milliseconds; microseconds are copied and nanoseconds divided): the
/// last counts that fit cross in every row; the first count past either
/// end, and either end of 64 bits, in the first, a middle and the last row
/// stops the batch with the count and its unit while the row is live
/// (alone and among every row, with no NULL in the column and beside a
/// NULL in another row), and does not while its row is dead (under both
/// passes of the converter) or NULL. Of two such counts the first live one
/// is named. The error names the column by its place in the output.
#[test]
fn a_timestamp_past_microseconds_is_refused_in_any_row_that_is_live_and_not_null() {
    for (unit, factor) in [("s", 1_000_000), ("ms", 1_000)] {
        let (most, least) = (i64::MAX / factor, i64::MIN / factor);
        let fits = [most, least, 0, most, least, -1, least, most];
        let stamp = |value: i64| Cell::TimestampUs(value.checked_mul(factor).expect("fits"));
        let (kind, cells) = read(&coarse_stamps(unit, &fits));
        assert_eq!(kind, BatchKind::TimestampUs);
        assert_eq!(cells, fits.map(stamp));
        for past in [most + 1, least - 1, i64::MAX, i64::MIN] {
            for (place, others) in places() {
                let context = format!("{past} {unit} in row {place}");
                let refusal = format!("value {past} {unit}: timestamp out of range");
                let refused = |array: &ArrayRef, column: &str, names: &[&str], at: &[usize]| {
                    let names: Vec<String> = names.iter().map(ToString::to_string).collect();
                    let arrays = [Arc::clone(array), of::<Int64Type>(&[0; 8])];
                    for live in [vec![row_of(place)], every_row(8)] {
                        let indices = at.iter().copied();
                        let error = ParquetRows::array_columns(&arrays, indices, &names, &live)
                            .expect_err(&context);
                        assert!(
                            matches!(&error, StorageError::Decode(text)
                                if *text == format!("column {column:?} {refusal}")),
                            "{context}: {error:?}"
                        );
                    }
                };
                let mut values = fits;
                values[place] = past;
                let array = coarse_stamps(unit, &values);
                refused(&array, "stamp", &["stamp"], &[0]);
                refused(&array, "second", &["first", "second"], &[1, 0]);
                refused(&array, "first", &["first", "second"], &[0, 1]);
                let mut valid = vec![true; 8];
                valid[(place + 1) % 8] = false;
                refused(&masked(&array, valid), "stamp", &["stamp"], &[0]);
                // Two counts past the range: the error carries the count of
                // the first live row.
                let later = (place + 4) % 8;
                let mut two = values;
                two[later] = if past > 0 { least - 1 } else { most + 1 };
                let first = two[place.min(later)];
                let error = view_of(&coarse_stamps(unit, &two), "stamp", &every_row(8))
                    .expect_err(&context);
                assert!(
                    matches!(&error, StorageError::Decode(text) if *text
                        == format!("column \"stamp\" value {first} {unit}: timestamp out of range")),
                    "{context}: {error:?}"
                );

                // Dead: with seven rows of eight live every row is passed
                // over, with one row live only that row is filled.
                for live in [others.clone(), vec![others[0]]] {
                    let view = view_of(&array, "stamp", &live).expect(&context);
                    assert_eq!(view.kind(), BatchKind::TimestampUs, "{context}");
                    for &row in &live {
                        let row = row as usize;
                        assert_eq!(decode_view(&view, row), stamp(fits[row]), "{context}");
                    }
                }
                let mut valid = vec![true; 8];
                valid[place] = false;
                let under = masked(&array, valid);
                // Alone among the live rows too, where only its slot is filled.
                let view = view_of(&under, "stamp", &[row_of(place)]).expect(&context);
                assert_eq!(decode_view(&view, place), Cell::Null, "{context}");
                let (kind, cells) = read(&under);
                assert_eq!(kind, BatchKind::TimestampUs, "{context}");
                let mut expected = fits.map(stamp);
                expected[place] = Cell::Null;
                assert_eq!(cells, expected, "{context}");
            }
        }
    }
}

/// The 64-bit fit of a decimal at each of its boundaries: the two ends
/// themselves fit in every row; the first value past either end, in the
/// first, a middle and the last row, makes the column text while its row is
/// live (alone and among every row, and beside a NULL in another row), and
/// does not while its row is dead or NULL.
#[test]
fn a_decimal_past_either_end_of_64_bits_decides_in_any_row_that_is_live_and_not_null() {
    let (most, least) = (i128::from(i64::MAX), i128::from(i64::MIN));
    let fits = [most, least, 0, most, least, -1, least, most];
    let number = |value: i128| Cell::Decimal {
        unscaled: value,
        scale: 0,
    };
    let (kind, cells) = read(&decimals(38, 0, &fits));
    assert_eq!(kind, BatchKind::Decimal64);
    assert_eq!(cells, fits.map(number));
    for (past, spelled) in [
        (most + 1, "9223372036854775808"),
        (least - 1, "-9223372036854775809"),
    ] {
        assert_eq!(past.to_string(), spelled);
        for (place, others) in places() {
            let context = format!("{spelled} in row {place}");
            let mut values = fits;
            values[place] = past;
            let array = decimals(38, 0, &values);
            let (kind, cells) = read(&array);
            assert_eq!(kind, BatchKind::Decimal128, "{context}");
            assert_eq!(cells, values.map(number), "{context}");
            let view = view_of(&array, "wide", &[row_of(place)]).expect(&context);
            assert_eq!(view.kind(), BatchKind::Decimal128, "{context}");
            assert_eq!(decode_view(&view, place), number(past), "{context}");

            let view = view_of(&array, "wide", &others).expect(&context);
            assert_eq!(view.kind(), BatchKind::Decimal64, "{context}");
            for &row in &others {
                let row = row as usize;
                assert_eq!(decode_view(&view, row), number(fits[row]), "{context}");
            }
            // A NULL in another row changes nothing: the column is wide.
            let mut valid = vec![true; 8];
            let beside = (place + 1) % 8;
            valid[beside] = false;
            let (kind, cells) = read(&masked(&array, valid));
            assert_eq!(kind, BatchKind::Decimal128, "{context}");
            let mut expected = values.map(number);
            expected[beside] = Cell::Null;
            assert_eq!(cells, expected, "{context}");

            let mut valid = vec![true; 8];
            valid[place] = false;
            let (kind, cells) = read(&masked(&array, valid));
            assert_eq!(kind, BatchKind::Decimal64, "{context}");
            let mut expected = fits.map(number);
            expected[place] = Cell::Null;
            assert_eq!(cells, expected, "{context}");
        }
    }
}

/// The refusal of a fixed-width value at each of its boundaries: a width
/// of one byte, and of one byte less and one more than the 16 that cross;
/// the first, the middle and the last row live. Every row of such a column
/// is refused, so the only list that passes is the empty one, and a dead
/// row is never what stops the batch: the error carries the bytes of the
/// first live row. A NULL in another row changes nothing.
#[test]
fn a_fixed_width_value_of_any_width_but_16_stops_the_batch_at_its_first_live_row() {
    let refusal = |bytes: &[u8]| {
        format!("batch render: unexpected cell Bytes({bytes:?}) for column \"fixed\"")
    };
    let refused = |array: &ArrayRef, live: &[u32], bytes: &[u8], context: &str| {
        let error = view_of(array, "fixed", live).expect_err(context);
        assert!(
            matches!(&error, StorageError::Decode(text) if *text == refusal(bytes)),
            "{context}: {error:?}"
        );
    };
    for width in [1, 15, 16, 17] {
        let values: Vec<Vec<u8>> = (1..=3).map(|byte| vec![byte; width]).collect();
        let array = FixedSizeBinaryArray::try_from_iter(values.iter()).expect("one width");
        let array: ArrayRef = Arc::new(array);
        let context = format!("{width} bytes a value");
        if width == 16 {
            let (kind, cells) = read(&array);
            assert_eq!(kind, BatchKind::Bytes16);
            let stored = values.iter().map(|value| value[..].try_into().unwrap());
            let stored: Vec<Cell> = stored.map(Cell::Bytes16).collect();
            assert_eq!(cells, stored, "{context}");
            continue;
        }
        let view = view_of(&array, "fixed", &[]).expect(&context);
        assert_eq!(view.kind(), BatchKind::Rendered, "{context}");
        refused(&array, &[0, 1, 2], &values[0], &context);
        refused(&array, &[1, 2], &values[1], &context);
        for place in 0..3 {
            let live = [row_of(place)];
            refused(&array, &live, &values[place], &context);
            // A DEFECT, pinned only so that its fix is seen: the NULL of
            // the row is not consulted, in any row. The bytes under it are
            // what the error shows.
            let mut valid = vec![true; 3];
            valid[place] = false;
            refused(&masked(&array, valid), &live, &values[place], &context);
            // A NULL in another row changes nothing either.
            let mut valid = vec![true; 3];
            valid[(place + 1) % 3] = false;
            refused(&masked(&array, valid), &live, &values[place], &context);
        }
    }
}

/// Every one-byte character but NUL (0x01 to 0x7f), alone and at both ends
/// of a longer text, and every byte of binary at both ends, cross as they
/// are, for either width of offsets.
#[test]
fn every_byte_but_nul_crosses_at_either_end_of_a_text_and_every_byte_of_binary() {
    let one = |byte: u8| char::from(byte);
    let texts = (1..=0x7f).flat_map(|byte| [one(byte).to_string(), format!("{0}é{0}", one(byte))]);
    let texts: Vec<String> = texts.collect();
    let expected: Vec<Cell> = texts.iter().cloned().map(Cell::Text).collect();
    let (kind, cells) = read(&shared(StringArray::from_iter_values(&texts)));
    assert_eq!(kind, BatchKind::Text);
    assert_eq!(cells, expected);
    let (kind, cells) = read(&shared(LargeStringArray::from_iter_values(&texts)));
    assert_eq!(kind, BatchKind::Text);
    assert_eq!(cells, expected);

    let blobs = (0..=0xff_u8).flat_map(|byte| [vec![byte], vec![byte, 7, byte]]);
    let blobs: Vec<Vec<u8>> = blobs.collect();
    let expected: Vec<Cell> = blobs.iter().cloned().map(Cell::Bytes).collect();
    let (kind, cells) = read(&shared(BinaryArray::from_iter_values(&blobs)));
    assert_eq!(kind, BatchKind::Bytes);
    assert_eq!(cells, expected);
    let (kind, cells) = read(&shared(LargeBinaryArray::from_iter_values(&blobs)));
    assert_eq!(kind, BatchKind::Bytes);
    assert_eq!(cells, expected);
}

#[test]
fn a_fixed_width_value_that_is_not_text_stops_the_batch_even_when_null() {
    // A DEFECT, pinned only so that its fix is seen: three bytes a value do
    // not render, and the renderer does not consult the NULL of the row
    // first, so a NULL of this type is an error and not a NULL.
    let fixed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        [None, Some([1_u8, 2, 3]), None].into_iter(),
        3,
    );
    let fixed: ArrayRef = Arc::new(fixed.expect("three bytes a value"));
    let error = view_of(&fixed, "fixed", &[0]).expect_err("a NULL fixed value");
    assert!(
        matches!(&error, StorageError::Decode(text)
            if text == "batch render: unexpected cell Bytes([0, 0, 0]) for column \"fixed\""),
        "{error:?}"
    );
    // Without a live row there is nothing to render.
    let view = view_of(&fixed, "fixed", &[]).expect("no live row");
    assert_eq!(view.kind(), BatchKind::Rendered);
    // The error names the column by its place in the output, not by the
    // place of its array among the arrays.
    let both = [Arc::clone(&fixed), of::<Int64Type>(&[0; 3])];
    let names = ["first".to_string(), "second".to_string()];
    let error = ParquetRows::array_columns(&both, [1, 0].into_iter(), &names, &[1])
        .expect_err("a fixed value of three bytes");
    assert!(
        matches!(&error, StorageError::Decode(text)
            if text == "batch render: unexpected cell Bytes([1, 2, 3]) for column \"second\""),
        "{error:?}"
    );

    // A DEFECT, pinned only so that its fix is seen: a type the reader
    // refuses at open has no cell, and reads as an empty text that is not
    // NULL.
    let short: ArrayRef = Arc::new(Int16Array::from(vec![Some(7), None]));
    let (kind, cells) = read(&short);
    assert_eq!(kind, BatchKind::Rendered);
    assert_eq!(cells, [Cell::Rendered(String::new()), Cell::Null]);
}

/// Where the 64-bit values of a view start.
fn i64_start(view: &BatchColumnView) -> *const u8 {
    view.i64s().as_ptr().cast()
}

/// Where the values of a view of any kind that shares them start, which is
/// the pointer C gets, and their number.
fn shared_start(view: &BatchColumnView) -> (*const u8, usize) {
    let (start, count) = match view.kind() {
        BatchKind::Int64 | BatchKind::Time64Us => (view.i64s().as_ptr().cast(), view.i64s().len()),
        BatchKind::Float64 => (view.f64s().as_ptr().cast(), view.f64s().len()),
        BatchKind::Int32 | BatchKind::Date32Days => {
            (view.i32s().as_ptr().cast(), view.i32s().len())
        }
        BatchKind::Float32 => (view.f32s().as_ptr().cast(), view.f32s().len()),
        BatchKind::Bytes16 => (view.bytes16().as_ptr().cast(), view.bytes16().len()),
        other => panic!("{other:?} shares no value buffer"),
    };
    assert_eq!(view.data.for_c().values.cast::<u8>(), start);
    (start, count)
}

fn values_start<T: ArrowPrimitiveType>(array: &ArrayRef) -> *const u8 {
    array.as_primitive::<T>().values().as_ptr().cast()
}

/// The start of the values of an array of a shared type, and the bytes a
/// value takes.
fn array_start(name: &str, array: &ArrayRef) -> (*const u8, usize) {
    match name {
        "int64" => (values_start::<Int64Type>(array), 8),
        "date64" => (values_start::<Date64Type>(array), 8),
        "float64" => (values_start::<Float64Type>(array), 8),
        "int32" => (values_start::<Int32Type>(array), 4),
        "float32" => (values_start::<Float32Type>(array), 4),
        "date32" => (values_start::<Date32Type>(array), 4),
        "time64(us)" => (values_start::<Time64MicrosecondType>(array), 8),
        "fixed_size_binary(16)" => (array.as_fixed_size_binary().value_data().as_ptr(), 16),
        other => panic!("{other} is not shared"),
    }
}

const SHARED: [&str; 8] = [
    "int64",
    "date64",
    "float64",
    "int32",
    "float32",
    "date32",
    "fixed_size_binary(16)",
    "time64(us)",
];

/// The view of a decimal shares the buffer of its array once a live value
/// needs 128 bits, whole or sliced, and keeps it alive.
#[test]
fn a_wide_decimal_shares_its_buffer() {
    let values: Vec<i128> = (0..16).map(|n| nines() - n).collect();
    let whole = decimals(38, 7, &values);
    let first = values_start::<Decimal128Type>(&whole);
    for (start, rows) in [(0, 16), (3, 13), (3, 1), (15, 1)] {
        let window = whole.slice(start, rows);
        let view = view_of(&window, "wide", &[row_of(rows - 1)]).expect("a view");
        drop(window);
        assert_eq!(view.kind(), BatchKind::Decimal128);
        assert_eq!(view.i128s(), &values[start..start + rows]);
        let held = view.i128s().as_ptr().cast::<u8>();
        assert_eq!(held, first.wrapping_add(16 * start));
        assert_eq!(view.data.for_c().values.cast::<u8>(), held);
    }
    // No live row, or none with a value: 64 bits of its own, as for any
    // decimal that fits.
    let nulls = masked(&whole, vec![false; 16]);
    for (array, live) in [(&whole, vec![]), (&nulls, every_row(16))] {
        let view = view_of(array, "wide", &live).expect("a view");
        assert_eq!(view.kind(), BatchKind::Decimal64);
        assert_eq!(view.i64s(), [0; 16]);
    }
}

/// The view of a fixed-width type that C reads as stored holds the buffer of
/// its array: of the whole array and of a window of it, whatever its NULLs
/// and whichever rows are live, and after the array itself is gone.
#[test]
fn a_type_read_as_stored_shares_its_buffer_in_every_arrangement() {
    let mut rng = Rng(11);
    for name in SHARED {
        let source = sources().into_iter().find(|source| source.name == name);
        let source = source.expect("a source");
        for nulls in [Nulls::None, Nulls::Some, Nulls::All, Nulls::Valid] {
            for (start, array) in &arrangements(&source, nulls, &mut rng) {
                let mut lists = live_lists(array);
                // No row live at all: the buffer is shared all the same.
                lists.push(Vec::new());
                for live in lists {
                    let context = format!("{name}, {nulls:?}, from {start}, live {live:?}");
                    let view = view_of(array, name, &live).expect("a view");
                    let (held, _) = array_start(name, array);
                    assert_eq!(shared_start(&view), (held, array.len()), "{context}");
                }
            }
        }
        // The view keeps the buffer alive by itself.
        let array = (source.build)(&mut rng, 16).slice(5, 9);
        let expected: Vec<Cell> = (0..9).map(|row| (source.cell)(&array, row)).collect();
        let view = view_of(&array, name, &every_row(9)).expect("a view");
        drop(array);
        let kept: Vec<Cell> = (0..9).map(|row| decode_view(&view, row)).collect();
        assert_eq!(kept, expected, "{name}");
    }
}

/// The bits of a 32-bit NaN cross as they are, a signalling one and one with
/// a sign among them. What PostgreSQL makes of them is for C to say.
#[test]
fn every_bit_of_a_32_bit_float_crosses_as_stored() {
    let bits = [
        0x7fc0_0000,
        0xffc0_0000,
        0x7f80_0001,
        0xff80_0001,
        0x7fff_ffff,
        0xffff_ffff,
        0x8000_0000,
        0x0000_0001,
        0x807f_ffff,
        0x7f80_0000,
    ];
    let array = of::<Float32Type>(&bits.map(f32::from_bits));
    let view = view_of(&array, "float32", &every_row(bits.len())).expect("a view");
    let seen: Vec<u32> = view.f32s().iter().map(|value| value.to_bits()).collect();
    assert_eq!(seen, bits);
    // Every NaN has one text, and no sign.
    assert_fallback(&array.slice(0, 6), &["NaN"; 6]);
    assert_fallback(&array.slice(9, 1), &["inf"]);
}

/// The text of a 32-bit float is that of the same number in 64 bits, and it
/// reads back in 32 bits as the same number: `float4in` rounds once, as
/// `batch_fill.c` relies on when it takes the number itself.
#[test]
fn the_text_of_a_32_bit_float_reads_back_as_itself() {
    let mut rng = Rng(0x2026);
    let random = (0..20_000).map(|_| f32::from_bits(rng.i32().cast_unsigned()));
    // Both sides of every power of two, where the spacing changes.
    let powers = (0..=0xff_u32).flat_map(|exponent| {
        let first = exponent << 23;
        [first.saturating_sub(1), first, first + 1].map(f32::from_bits)
    });
    for value in FLOAT32_EDGES.into_iter().chain(powers).chain(random) {
        let text = super::format_f64(f64::from(value));
        let back: f32 = text.parse().expect("a number");
        if value.is_nan() {
            assert_eq!(text, "NaN");
        } else {
            assert_eq!(back.to_bits(), value.to_bits(), "{text}");
        }
    }
}

/// Which views hold the buffer of their Arrow array and which a copy.
/// `nulls` is one byte a row even when the column has no NULL.
#[test]
fn the_buffers_a_view_shares_with_its_array_today() {
    let rows = 16;
    let live = every_row(rows - 3);
    let mut rng = Rng(7);
    let mut build = |name: &str| {
        let source = sources().into_iter().find(|source| source.name == name);
        (source.expect("a source").build)(&mut rng, rows)
    };

    // Numbers and dates that C reads as stored share the buffer, also from a
    // window that starts past row 0: the view starts where the window does.
    for name in SHARED {
        let whole = build(name);
        let window = whole.slice(3, rows - 3);
        let view = view_of(&window, name, &live).expect("a view");
        let (start, _) = array_start(name, &window);
        let (first, width) = array_start(name, &whole);
        assert_eq!(shared_start(&view), (start, rows - 3), "{name}");
        assert_eq!(start, first.wrapping_add(3 * width), "{name}");
    }

    // A timestamp in microseconds needs no rescaling and is copied all the
    // same today.
    let window = build("timestamp(us)").slice(3, rows - 3);
    let view = view_of(&window, "timestamp(us)", &live).expect("a view");
    assert_ne!(
        i64_start(&view),
        values_start::<TimestampMicrosecondType>(&window)
    );

    // Text and binary are read where the array holds them.
    for name in ["utf8", "large_utf8", "binary", "large_binary"] {
        let window = build(name).slice(3, rows - 3);
        let view = view_of(&window, name, &live).expect("a view");
        let held = match name {
            "utf8" => window.as_string::<i32>().value(0).as_ptr(),
            "large_utf8" => window.as_string::<i64>().value(0).as_ptr(),
            "binary" => window.as_binary::<i32>().value(0).as_ptr(),
            _ => window.as_binary::<i64>().value(0).as_ptr(),
        };
        assert_ne!(view.spans()[0].len, 0, "{name}");
        assert_eq!(view.spans()[0].ptr, held, "{name}");
    }

    // A column without a NULL still gets one byte a row, all zero.
    for name in KINDS.map(|(name, _)| name) {
        let window = build(name).slice(3, rows - 3);
        assert_eq!(window.null_count(), 0, "{name}");
        let view = view_of(&window, name, &live).expect("a view");
        assert_eq!(view.nulls, vec![0; rows - 3], "{name}");
    }
}
