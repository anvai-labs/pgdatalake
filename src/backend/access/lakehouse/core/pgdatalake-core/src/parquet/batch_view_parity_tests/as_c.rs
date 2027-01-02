//! The first observation layer: one batch as the C adapter receives it.
//!
//! `batch_parts_for_c` fills the `PgDatalakeRowBatch` and one
//! `PgDatalakeBatchColumn` a column. C reads the NULL byte of a row first
//! (`row_builder.c`), then, for a column with a direct mapping, `values`
//! cast by kind or `spans`, and `decimal_scale` (`batch_fill.c`). For any
//! other column of a scan, and always for a rendered one (kind 8), it reads
//! no span: it asks for the text of the cell, which `render_batch_cell`
//! makes. `decode` reads the structure by the same rules and also follows
//! the span of a rendered column, which C could. It names no field of the
//! view, so a change to how the view holds its values edits nothing here.
//!
//! Some readers of a view are OUTSIDE this harness. The first three below
//! need a handle that only an opened file, a helper scan or a staged
//! decoder gives; the last needs none and is outside for the reason its
//! line gives. A change to how the view holds its values must cover them
//! itself:
//!
//! - `pg_datalake_rows_batch_cell_text` and
//!   `pg_datalake_scan_helpers_batch_cell_text` look the column up by its
//!   number before they render the cell; the second also reads the NULL
//!   byte of the view first. This module calls `render_batch_cell` on the
//!   view directly. The lookup of these two is covered by
//!   `helper_text_follows_the_current_live_batch_without_advancing` in
//!   `ffi/scan_helpers_tests.rs`;
//! - `pg_datalake_delta_cell_text` in `ffi/staged.rs` looks its column up
//!   too, and reads the integers of the view itself for a staged date and a
//!   staged time without going through `render_batch_cell`. Its test
//!   is `staged_cell_text_reads_dates_and_times_from_the_view` there;
//! - `ColumnViews::charge` reads the buffers of a view for their sizes. It
//!   gives PostgreSQL no value and has tests of its own.

use super::{decimal_text, time_text, uuid_text, Cell};
use crate::ffi::{batch_parts_for_c, render_batch_cell, PgDatalakeBatchColumn};
use crate::parquet::{BatchColumnView, BatchKind, ParquetRows};
use std::fmt::Write as _;

/// Slot `row` of `values`, as the type C casts it to for the kind.
///
/// # Safety
/// The buffers the column points into are alive, `row` is a live row of the
/// batch, and the kind of the column says `values` holds `T`.
#[allow(unsafe_code)]
unsafe fn value<T: Copy>(column: &PgDatalakeBatchColumn, row: usize) -> T {
    // SAFETY: the caller's.
    unsafe { *column.values.cast::<T>().add(row) }
}

/// The bytes of the span of `row`: a pointer and a length.
///
/// # Safety
/// The buffers the column points into and the arrays its spans lead to are
/// alive, `row` is a live row of the batch that is not NULL, and the kind of
/// the column says it has spans.
#[allow(unsafe_code)]
unsafe fn span(column: &PgDatalakeBatchColumn, row: usize) -> Vec<u8> {
    // SAFETY: the caller's.
    let span = unsafe { *column.spans.add(row) };
    let len = usize::try_from(span.len).expect("a span length");
    if len == 0 {
        return Vec::new();
    }
    // SAFETY: the caller's.
    unsafe { std::slice::from_raw_parts(span.ptr, len) }.to_vec()
}

/// One row as C reads it: the NULL byte first, then the value by the
/// number of the kind.
///
/// # Safety
/// The column is one `batch_parts_for_c` filled from views that are alive,
/// with the arrays they were made from, and `row` is a live row of the
/// batch.
#[allow(unsafe_code)]
unsafe fn decode(column: &PgDatalakeBatchColumn, row: usize) -> Cell {
    // SAFETY: `nulls` has a byte for every row of the batch.
    if unsafe { *column.nulls.add(row) } != 0 {
        return Cell::Null;
    }
    // SAFETY: the caller's; each arm reads what its kind holds.
    unsafe {
        let text = || String::from_utf8(span(column, row)).expect("UTF-8 in a span");
        match column.kind {
            1 => Cell::Bool(value::<u8>(column, row) != 0),
            2 => Cell::I64(value(column, row)),
            3 => Cell::F64(value::<f64>(column, row).to_bits()),
            4 => Cell::TimestampUs(value(column, row)),
            5 => Cell::Text(text()),
            6 => Cell::Bytes(span(column, row)),
            7 => Cell::DateDays(value(column, row)),
            8 => Cell::Rendered(text()),
            9 => Cell::Decimal {
                unscaled: value::<i64>(column, row).into(),
                scale: column.decimal_scale,
            },
            13 => Cell::Decimal {
                unscaled: value(column, row),
                scale: column.decimal_scale,
            },
            10 => Cell::I64(i64::from(value::<i32>(column, row))),
            11 => Cell::F64(f64::from(value::<f32>(column, row)).to_bits()),
            12 => Cell::DateDays(i64::from(value::<i32>(column, row))),
            14 => Cell::TimeUs(value(column, row)),
            15 => Cell::Bytes16(value(column, row)),
            other => panic!("kind {other} is not one C knows"),
        }
    }
}

/// The year, with 0 for 1 BC, the month and the day of a count of days
/// since 1970-01-01. It counts years and months off one by one.
fn civil(days: i64) -> (i64, u32, i64) {
    // 0000-01-01 is 719 528 days before the epoch; 400 years are 146 097.
    let since = days + 719_528;
    let mut year = since.div_euclid(146_097) * 400;
    let mut rest = since.rem_euclid(146_097);
    let leap = |year: i64| year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    loop {
        let length = if leap(year) { 366 } else { 365 };
        if rest < length {
            break;
        }
        rest -= length;
        year += 1;
    }
    let february = if leap(year) { 29 } else { 28 };
    let mut month = 1;
    for length in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        if rest < length {
            break;
        }
        rest -= length;
        month += 1;
    }
    (year, month, rest + 1)
}

/// `YYYY-MM-DD` as PostgreSQL spells it, and whether ` BC` follows: it has
/// no year 0.
fn date_text(days: i64) -> (String, bool) {
    let (year, month, day) = civil(days);
    let before = year < 1;
    let year = if before { 1 - year } else { year };
    (format!("{year:04}-{month:02}-{day:02}"), before)
}

fn timestamp_text(micros: i64) -> String {
    let (date, before) = date_text(micros.div_euclid(86_400_000_000));
    let rest = micros.rem_euclid(86_400_000_000);
    let seconds = rest / 1_000_000;
    let text = format!(
        "{date} {:02}:{:02}:{:02}.{:06}+00",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        rest % 1_000_000
    );
    if before {
        format!("{text} BC")
    } else {
        text
    }
}

/// The text the host's type input function must get for a value that has
/// no direct mapping. It is written out here and calls no renderer of the
/// crate. A float goes through the formatter of the standard library, as it
/// does in the crate: `the_fallback_spells_floats_as_float8in_reads_them`
/// pins five of its texts.
fn fallback_text(cell: &Cell) -> String {
    match cell {
        Cell::Null => panic!("a NULL has no text"),
        Cell::Bool(value) => if *value { "t" } else { "f" }.to_string(),
        Cell::I64(value) => value.to_string(),
        Cell::F64(bits) => f64::from_bits(*bits).to_string(),
        Cell::TimestampUs(micros) => timestamp_text(*micros),
        Cell::Text(text) | Cell::Rendered(text) => text.clone(),
        Cell::Bytes(bytes) => bytes.iter().fold("\\x".to_string(), |mut hex, byte| {
            write!(hex, "{byte:02x}").expect("writing to a String");
            hex
        }),
        Cell::DateDays(days) => match date_text(*days) {
            (date, true) => format!("{date} BC"),
            (date, false) => date,
        },
        Cell::Decimal { unscaled, scale } => decimal_text(*unscaled, *scale),
        Cell::Bytes16(bytes) => uuid_text(bytes),
        Cell::TimeUs(micros) => time_text(*micros),
    }
}

/// The text C gets for a row without a direct mapping.
pub(super) fn fallback(view: &BatchColumnView, row: usize) -> String {
    // SAFETY: the caller holds the arrays the spans of the view lead to.
    #[allow(unsafe_code)]
    let text = unsafe { render_batch_cell(view, row) };
    text.into_string().expect("UTF-8 in the fallback text")
}

/// Every expected row of one column: the value as C decodes it, and for a
/// row that is not NULL the text of the fallback.
fn compare_column(
    column: &PgDatalakeBatchColumn,
    view: &BatchColumnView,
    (kind, scale): (BatchKind, i32),
    expected: &[(usize, Cell)],
    context: &str,
) {
    assert_eq!(column.kind, kind as i32, "{context}");
    // C reads the scale of a decimal only, and of `values` and `spans` the
    // one its kind names. The structure carries zero and a null pointer in
    // the fields C does not read, today. `scale` is zero for a column that
    // is no decimal and the scale of the array's type for one that is,
    // also when no live row of it has a value.
    assert_eq!(column.decimal_scale, scale, "{context}");
    let by_span = matches!(column.kind, 5 | 6 | 8);
    assert_eq!(column.values.is_null(), by_span, "{context}");
    assert_eq!(column.spans.is_null(), !by_span, "{context}");
    for (row, cell) in expected {
        // SAFETY: the caller filled the column from `view`, holds the
        // arrays behind it, and expects live rows only.
        #[allow(unsafe_code)]
        let seen = unsafe { decode(column, *row) };
        assert_eq!(seen, *cell, "{context} row {row}, as C");
        if *cell != Cell::Null {
            let text = fallback(view, *row);
            assert_eq!(text, fallback_text(cell), "{context} row {row}, as text");
        }
    }
}

/// The counts, the row position and the live list of a batch, read back
/// from C's structure, and its columns.
fn batch_columns<'a>(
    views: &[BatchColumnView],
    rows: usize,
    start: u64,
    live: &[u32],
    columns: &'a mut Vec<PgDatalakeBatchColumn>,
    context: &str,
) -> &'a [PgDatalakeBatchColumn] {
    let batch = batch_parts_for_c(rows, start, live, views, columns);
    let count = |n: usize| u64::try_from(n).expect("a count");
    assert_eq!(batch.rows, count(rows), "{context}");
    assert_eq!(batch.live_count, count(live.len()), "{context}");
    assert_eq!(batch.n_cols, count(views.len()), "{context}");
    assert_eq!(batch.start_abs, start, "{context}");
    // C reads the caller's list where it is: the batch borrows it and makes
    // no copy.
    assert_eq!(batch.live_idx, live.as_ptr(), "{context}");
    assert_eq!(batch.cols, columns.as_ptr(), "{context}");
    columns
}

/// Hand the one view to C's structure and compare every live row of it
/// with `expected`.
pub(super) fn compare(
    views: &[BatchColumnView],
    rows: usize,
    live: &[u32],
    kind_and_scale: (BatchKind, i32),
    expected: &[(usize, Cell)],
    context: &str,
) {
    let mut columns = Vec::new();
    let columns = batch_columns(views, rows, 0, live, &mut columns, context);
    assert_eq!(columns.len(), 1, "{context}");
    assert_eq!(expected.len(), live.len(), "{context}");
    compare_column(&columns[0], &views[0], kind_and_scale, expected, context);
}

/// A batch of several columns: every column of C's structure is read back
/// against its own array, and the batch carries the position of its first
/// row in the file. `several_columns_expected` first asserts, for every
/// list, what `assert_tells_columns_apart` lists: no two columns have the
/// same NULLs; no two whose buffers are of one type have the same values;
/// no two decimals have one scale; a column of NULLs only is compared by
/// its NULLs alone. So a column handed the NULL bytes, the values, the
/// spans or the scale of another reads wrong here. The views are converted
/// through a projection that is not the identity (`stored_elsewhere`): the
/// array of every column stands at another place than the column.
#[test]
fn every_column_of_one_batch_reaches_c_as_itself() {
    const START: u64 = 0x1_0000_0029;
    let sources = super::sources();
    let chosen = super::several_columns(&sources);
    let arrays: Vec<_> = chosen.iter().map(|(_, array)| array.clone()).collect();
    let names: Vec<String> = (chosen.iter())
        .map(|(source, _)| source.name.to_string())
        .collect();
    let (stored, places) = super::stored_elsewhere(&arrays);
    for live in super::several_lists() {
        let context = format!("{} columns, live {live:?}", names.len());
        let views = ParquetRows::array_columns(&stored, places.iter().copied(), &names, &live);
        let views = views.expect(&context);
        let mut columns = Vec::new();
        let rows = super::SEVERAL_ROWS;
        let columns = batch_columns(&views, rows, START, &live, &mut columns, &context);
        assert_eq!(columns.len(), chosen.len(), "{context}");
        let (kinds, expected) = super::several_columns_expected(&chosen, &live, &context);
        for (place, (source, _)) in chosen.iter().enumerate() {
            let context = format!("{context}, column {place} {}", source.name);
            let scale = super::scale_for(kinds[place], &chosen[place].1);
            let (column, view) = (&columns[place], &views[place]);
            // Which buffers of the view are filled, before any of them is
            // read through a pointer.
            super::assert_shape(view, rows, &context);
            compare_column(
                column,
                view,
                (kinds[place], scale),
                &expected[place],
                &context,
            );
        }
    }
}

/// Five floats whose text the standard formatter decides, written out.
#[test]
fn the_fallback_spells_floats_as_float8in_reads_them() {
    use arrow::datatypes::{Float32Type, Float64Type};
    let texts = ["NaN", "inf", "-inf", "-0", "0.10000000149011612"];
    let narrow = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -0.0, 0.1];
    super::assert_fallback(&super::of::<Float32Type>(&narrow), &texts);
    let wide = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 0.1];
    let texts = ["NaN", "inf", "-inf", "-0", "0.1"];
    super::assert_fallback(&super::of::<Float64Type>(&wide), &texts);
}
