use super::super::pos_delete_applicability_tests::RangeFixture;
use super::*;
use crate::cache::BlockCache;
use crate::parquet::{EqDeleteMatch, ParquetRows, ReadWindowGrowth, RowDeletes};
use crate::storage::{RowDemand, StorageIo};
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::array::{Int64Array, StringArray};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde_json::json;

const GROUP: usize = 60_000;
const ROWS: usize = 3 * GROUP + 5_000;

fn mixed(row: usize) -> i64 {
    i64::try_from((row as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 24).unwrap()
}

/// Each value follows from the row. `far` has runs of 700 rows in no order,
/// `any` no runs, `gaps` runs of NULL; `number` and `text` carry the row.
fn value(column: &str, row: usize) -> Option<i64> {
    match column {
        "far" => Some(mixed(row / 700 + 1) % 100),
        "any" => Some(mixed(row) % 1_000),
        "gaps" => (row / 9_000 % 3 != 1).then_some(i64::try_from(row / 3_000).unwrap()),
        "number" => Some(i64::try_from(row).unwrap()),
        _ => unreachable!(),
    }
}

fn file(page: usize) -> Vec<u8> {
    let long = |name: &str| -> ArrayRef {
        Arc::new(Int64Array::from_iter((0..ROWS).map(|row| value(name, row))))
    };
    let text = (0..ROWS).map(|row| Some(format!("{row:020}{:020}", mixed(row))));
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("number", long("number"), true),
        ("far", long("far"), true),
        ("text", Arc::new(StringArray::from_iter(text)) as _, true),
        ("any", long("any"), true),
        ("gaps", long("gaps"), true),
    ])
    .unwrap();
    // No statistics: every group has to be looked through.
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(GROUP))
        .set_data_page_row_count_limit(page)
        .set_write_batch_size(500)
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn compare(
    op: fn(String, serde_json::Value) -> ScanPredicate,
    column: &str,
    value: i64,
) -> ScanPredicate {
    op(column.into(), json!(value))
}

fn eq(field: String, value: serde_json::Value) -> ScanPredicate {
    ScanPredicate::Eq { field, value }
}

fn below(field: String, value: serde_json::Value) -> ScanPredicate {
    ScanPredicate::Lt { field, value }
}

fn holds(predicate: &ScanPredicate, row: usize) -> bool {
    use ScanPredicate as P;
    match predicate {
        P::And(parts) => parts.iter().all(|part| holds(part, row)),
        P::Or(parts) => parts.iter().any(|part| holds(part, row)),
        P::Eq { field, value: v } => value(field, row).is_some_and(|x| Some(x) == v.as_i64()),
        P::Lt { field, value: v } => value(field, row).is_some_and(|x| x < v.as_i64().unwrap()),
        P::IsNull { field } => value(field, row).is_none(),
        _ => unreachable!(),
    }
}

fn demand(given: bool) -> RowDemand {
    if given {
        RowDemand::More
    } else {
        RowDemand::First
    }
}

fn memory(file: Vec<u8>) -> StorageIo {
    use object_store::ObjectStoreExt;
    let store = object_store::memory::InMemory::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(async { store.put(&"data".into(), file.into()).await })
        .unwrap();
    StorageIo::test_handle(Box::new(store), "filter-first")
}

struct Run {
    rows: Vec<usize>,
    skipped: u64,
}

const ALL: [&str; 5] = ["text", "any", "number", "far", "gaps"];

fn open(
    io: &StorageIo,
    columns: &[&str],
    predicate: &ScanPredicate,
    deletes: RowDeletes,
) -> ParquetRows {
    ParquetRows::open_internal(
        io,
        "data",
        columns,
        deletes,
        Some(predicate),
        Box::leak(Box::new(BlockCache::new(0))),
        None,
    )
    .unwrap()
}

/// The rows returned, every value checked against its position.
fn run(io: &StorageIo, predicate: &ScanPredicate, deletes: RowDeletes, off: bool) -> Run {
    OFF.set(off);
    let mut rows = open(io, &ALL, predicate, deletes);
    let mut found = Vec::new();
    while let Some(view) = rows.next_batch().unwrap() {
        for &index in &view.live_idx {
            let index = index as usize;
            let row = usize::try_from(view.start_abs).unwrap() + index;
            for (place, name) in ALL.iter().enumerate().skip(1) {
                let column = &view.cols[place];
                let read = (column.nulls[index] == 0).then(|| column.i64s()[index]);
                assert_eq!(read, value(name, row), "{name} of {row}");
            }
            let span = &view.cols[0].spans()[index];
            // SAFETY: the span borrows the batch the cursor still holds.
            #[allow(unsafe_code)]
            let text =
                unsafe { std::slice::from_raw_parts(span.ptr, usize::try_from(span.len).unwrap()) };
            assert_eq!(text, format!("{row:020}{:020}", mixed(row)).as_bytes());
            found.push(row);
        }
    }
    OFF.set(false);
    let skipped = rows.decode_rows_skipped();
    Run {
        rows: found,
        skipped,
    }
}

fn modes(io: &StorageIo) -> Vec<StorageIo> {
    let with = |growth, coalescing, continued| {
        let mut io = io.clone().with_read_window_growth(growth);
        io.read_coalescing = coalescing;
        io.continued_file = continued;
        io.row_demand = demand(continued);
        io
    };
    vec![
        with(ReadWindowGrowth::Off, false, false),
        with(ReadWindowGrowth::Auto, true, false),
        with(ReadWindowGrowth::Bulk, true, false),
        with(ReadWindowGrowth::Bulk, true, true),
    ]
}

fn conditions() -> Vec<(ScanPredicate, bool)> {
    let far = |value| compare(eq, "far", value);
    let low = |value| compare(below, "far", value);
    let any = |value| compare(below, "any", value);
    vec![
        (far(7), true),
        (far(1_000), true),
        (low(30), true),
        (low(95), false),
        (any(500), false),
        (any(1), true),
        // One row in a hundred, each alone.
        (any(10), false),
        (compare(below, "number", 61_000), true),
        (compare(below, "gaps", 5), true),
        (
            ScanPredicate::IsNull {
                field: "gaps".into(),
            },
            true,
        ),
        (ScanPredicate::And(vec![low(40), any(700)]), false),
        (
            ScanPredicate::Or(vec![far(3), compare(eq, "gaps", 11)]),
            true,
        ),
    ]
}

#[test]
fn rows_values_and_deletes_are_those_of_the_ordinary_read() {
    let io = memory(file(1_000));
    let modes = modes(&io);
    std::thread::scope(|scope| {
        for io in &modes {
            scope.spawn(|| compare_reads(io));
        }
    });
}

fn compare_reads(io: &StorageIo) {
    {
        for (predicate, pays) in conditions() {
            let wanted: Vec<usize> = (0..ROWS).filter(|&row| holds(&predicate, row)).collect();
            // A comparison with NULL keeps its row for the host.
            let check = |found: &[usize], deleted: &dyn Fn(usize) -> bool| {
                assert!(found.is_sorted_by(|a, b| a < b), "{predicate:?}");
                let kept = wanted.iter().filter(|&&row| !deleted(row));
                let lost = kept.clone().find(|row| found.binary_search(row).is_err());
                assert_eq!(lost, None, "{predicate:?}");
                assert!(!found.iter().any(|&row| deleted(row)), "{predicate:?}");
            };
            let now = run(io, &predicate, RowDeletes::default(), false);
            let before = run(io, &predicate, RowDeletes::default(), true);
            assert_eq!(now.rows, before.rows, "{predicate:?}");
            assert_eq!(
                (now.skipped > 0, before.skipped),
                (pays, 0),
                "{predicate:?}"
            );
            check(&now.rows, &|_| false);

            let deletes = || {
                let mut deletes = RowDeletes::default();
                deletes.positions.extend((0..ROWS as u64).step_by(3));
                deletes
            };
            let now = run(io, &predicate, deletes(), false);
            assert_eq!(now.rows, run(io, &predicate, deletes(), true).rows);
            check(&now.rows, &|row| row % 3 == 0);
        }
    }
}

#[test]
fn equality_deletes_take_their_columns_with_the_others() {
    let io = memory(file(1_000));
    // Row 700 is the first of a run whose `number` nobody asks for.
    let first = (0..ROWS).find(|&row| value("far", row) == Some(7)).unwrap();
    for off in [false, true] {
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["number".into()],
            values: vec![crate::parquet::CellValue::Int64(
                i64::try_from(first).unwrap(),
            )],
            sequence_number: 1,
        });
        OFF.set(off);
        let mut rows = open(&io, &["far", "text"], &compare(eq, "far", 7), deletes);
        let mut found = Vec::new();
        while let Some(view) = rows.next_batch().unwrap() {
            found.extend(
                view.live_idx
                    .iter()
                    .map(|&row| usize::try_from(view.start_abs).unwrap() + row as usize),
            );
        }
        OFF.set(false);
        let wanted = (0..ROWS).filter(|&row| row != first && value("far", row) == Some(7));
        assert_eq!(found, wanted.collect::<Vec<_>>());
    }
}

/// Requests and bytes of a whole read, and of one that stops at its first row.
fn compare_requests(mode: usize) {
    let fixture = RangeFixture::new(file(10_000));
    let io = &modes(&fixture.io)[mode];
    let cost = |io: &StorageIo, predicate: &ScanPredicate, off: bool, stop: bool| {
        let before = fixture.ranges().len();
        OFF.set(off);
        let mut rows = open(io, &ALL, predicate, RowDeletes::default());
        while let Some(view) = rows.next_batch().unwrap() {
            if stop && !view.live_idx.is_empty() {
                break;
            }
        }
        OFF.set(false);
        let ranges = &fixture.ranges()[before..];
        (
            ranges.len(),
            ranges.iter().map(ExactSizeIterator::len).sum::<usize>(),
        )
    };
    let rare = compare(below, "any", 1);
    let cases = [
        (compare(eq, "far", 7), true),
        (compare(below, "any", 500), false),
        (compare(eq, "far", 1_000), true),
        (rare, true),
    ];
    // Without windows a read takes a request for each page.
    let cases = &cases[..if mode == 0 { 2 } else { cases.len() }];
    {
        // A host that stops at its first row pays no more than before, however
        // many rows match. No file before this one gave it a row.
        let mut io = io.clone();
        io.row_demand = RowDemand::First;
        let cost = |predicate: &ScanPredicate, off: bool| cost(&io, predicate, off, true);
        for predicate in [
            compare(below, "far", 30),
            compare(below, "any", 1),
            compare(eq, "far", 7),
            compare(below, "number", 2),
            // The first match in the second batch, and later.
            compare(eq, "number", 9_000),
            compare(eq, "number", 20_000),
            compare(eq, "number", 30_000),
            compare(eq, "number", 100_000),
        ] {
            let (now, before) = (cost(&predicate, false), cost(&predicate, true));
            let state = format!("{mode} {predicate:?} {now:?} {before:?}");
            // Behind skipped rows a column takes a request for the header of
            // its next page and one for its dictionary.
            let allowance = if mode == 3 { 6 } else { 1 };
            assert!(now.0 <= before.0 + allowance, "{state}");
            assert!(now.1 <= before.1 + 100_000, "{state}");
        }
    }
    for (place, (predicate, pays)) in cases.iter().enumerate() {
        let (old_reads, old_bytes) = cost(io, predicate, true, false);
        let (reads, bytes) = cost(io, predicate, false, false);
        let early = cost(io, predicate, false, true);
        let old_early = cost(io, predicate, true, true);
        let state = format!("{mode} {predicate:?}: {reads} of {old_reads}, {bytes} of {old_bytes}, {early:?} of {old_early:?}");
        if !pays {
            assert_eq!((reads, bytes), (old_reads, old_bytes), "{state}");
            assert_eq!(early, old_early, "{state}");
            continue;
        }
        // Windows may start elsewhere, once or twice in a group.
        assert!(reads <= old_reads + 4, "{state}");
        assert!(bytes <= old_bytes + old_bytes / 100, "{state}");
        if place != 3 {
            assert!(
                reads * 4 <= old_reads * 3 && bytes * 2 <= old_bytes,
                "{state}"
            );
        }
        // One that stops at its first row pays for its group at most.
        let group = old_bytes * GROUP / ROWS;
        assert!(early.1 <= old_early.1.max(group + 300_000), "{state}");
    }
}

#[test]
fn small_reads_ask_storage_no_more_than_before() {
    compare_requests(0);
}

#[test]
fn bulk_reads_ask_storage_no_more_than_before() {
    compare_requests(2);
}

#[test]
fn continued_files_ask_storage_no_more_than_before() {
    compare_requests(3);
}

/// The host polls between batches, so a group without a match gives one.
#[test]
fn a_group_without_a_match_returns_to_the_host() {
    let mut io = memory(file(1_000));
    let none = compare(eq, "far", 1_000);
    for continued in [false, true] {
        io.continued_file = continued;
        io.row_demand = demand(continued);
        let mut rows = open(&io, &ALL, &none, RowDeletes::default());
        let mut polls = 0;
        while let Some(view) = rows.next_batch().unwrap() {
            assert_eq!(view.live_idx, [] as [u32; 0]);
            polls += 1;
        }
        // Three whole groups and the short one, which is looked through too.
        assert_eq!(polls, 4);
        assert!(rows.read_rows, "the file did hold rows");
        assert_eq!(rows.decode_rows_skipped(), ROWS as u64);
    }
}

/// A text against an integer column has no rule: the host decides on each row.
#[test]
fn a_condition_that_cannot_be_decided_keeps_every_row() {
    let mut io = memory(file(1_000));
    let unknown = ScanPredicate::Eq {
        field: "far".into(),
        value: json!("7"),
    };
    for continued in [false, true] {
        io.continued_file = continued;
        io.row_demand = demand(continued);
        let found = run(&io, &unknown, RowDeletes::default(), false);
        assert_eq!((found.rows.len(), found.skipped), (ROWS, 0));
    }
}

/// A condition that is evidence for groups alone filters no row, so its column
/// is not one to read first.
#[test]
fn only_the_columns_of_the_row_filter_come_first() {
    let far = compare(eq, "far", 7);
    let hint = ScanPredicate::PruningOnly(Box::new(compare(below, "number", 1_000_000)));
    let io = memory(file(1_000));
    let skipped = |predicate: &ScanPredicate, columns: &[&str]| {
        let mut rows = open(&io, columns, predicate, RowDeletes::default());
        while rows.next_batch().unwrap().is_some() {}
        rows.decode_rows_skipped()
    };
    let both = ScanPredicate::And(vec![far.clone(), hint.clone()]);
    // Were `number` read first, no other column would be left to skip.
    assert!(skipped(&both, &["far", "number"]) > 0);
    assert_eq!(skipped(&hint, &ALL), 0);
    assert_eq!(skipped(&far, &["far"]), 0);
    assert_eq!(skipped(&far, &["number", "text"]), 0);
}

/// Past its limit the held columns go on with the others, all rows kept.
#[test]
fn a_group_too_large_to_hold_is_read_whole() {
    let mut io = memory(file(1_000));
    // The first file of a scan hands its first match over with its whole batch.
    io.row_demand = RowDemand::More;
    let far = compare(eq, "far", 7);
    let free = run(&io, &far, RowDeletes::default(), false);
    HELD.set(100_000);
    let bound = run(&io, &far, RowDeletes::default(), false);
    HELD.set(MAX_HELD);
    assert_eq!(free.skipped, (ROWS - free.rows.len()) as u64);
    // The short last group fits.
    assert!(bound.skipped < 6_000, "{}", bound.skipped);
    assert_eq!(bound.rows, free.rows);
}

const WIDE: [&str; 9] = ["rare", "a", "b", "c", "d", "e", "f", "g", "h"];
const WIDE_ROWS: usize = 400_000;

/// Two groups of 1 MiB pages, as most writers give. One row in 1,000 has 5.
fn wide_file() -> Vec<u8> {
    let columns = WIDE.iter().enumerate().map(|(place, name)| {
        let values = (0..WIDE_ROWS).map(|row| match place {
            0 => mixed(row) % 1_000,
            _ => mixed(row * 16 + place),
        });
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
        (*name, array, false)
    });
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(WIDE_ROWS / 2))
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// Default windows over dictionary pages of 1 MiB: a dictionary is read after
/// the header behind it, and no byte of it twice.
#[test]
fn a_late_dictionary_costs_no_window() {
    let fixture = RangeFixture::new(wide_file());
    for given in [false, true] {
        let mut io = fixture.io.clone();
        io = io.with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.range_prefetch_concurrency = 4;
        io.read_coalescing = true;
        io.continued_file = given;
        io.row_demand = demand(given);
        let cost = |off: bool| {
            let before = fixture.ranges().len();
            OFF.set(off);
            let rare = compare(eq, "rare", 5);
            let mut rows = open(&io, &WIDE, &rare, RowDeletes::default());
            while rows.next_batch().unwrap().is_some() {}
            OFF.set(false);
            assert_eq!(rows.decode_rows_skipped() > 0, !off);
            let ranges = &fixture.ranges()[before..];
            let bytes: usize = ranges.iter().map(ExactSizeIterator::len).sum();
            (ranges.len(), bytes)
        };
        let (old, new) = (cost(true), cost(false));
        let state = format!("{given}: {new:?} of {old:?}");
        assert!(new.0 <= old.0 + 4, "{state}");
        assert!(new.1 <= old.1 + old.1 / 100, "{state}");
    }
}

/// The footer gives the first group the short chunk of the last one.
fn file_with_a_short_column() -> Vec<u8> {
    use parquet::file::metadata::{
        ParquetMetaDataBuilder, ParquetMetaDataWriter, RowGroupMetaData,
    };
    let bytes = file(1_000);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone())).unwrap();
    let metadata = builder.metadata().as_ref().clone();
    let (first, last) = (metadata.row_group(0), metadata.row_group(3));
    let mut columns = first.columns().to_vec();
    columns[1] = last.column(1).clone();
    let mut group = RowGroupMetaData::builder(first.schema_descr_ptr());
    group = group.set_num_rows(first.num_rows());
    group = group.set_total_byte_size(first.total_byte_size());
    let mut groups = metadata.row_groups().to_vec();
    groups[0] = group.set_column_metadata(columns).build().unwrap();
    let metadata = ParquetMetaDataBuilder::new_from_metadata(metadata)
        .set_row_groups(groups)
        .build();
    let end = bytes.len() - 8;
    let footer = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let mut file = bytes[..end - footer].to_vec();
    ParquetMetaDataWriter::new(&mut file, &metadata)
        .finish()
        .unwrap();
    file
}

/// Its rows would be missing from the answer.
#[test]
fn a_filter_column_that_ends_early_is_an_error() {
    let mut io = memory(file_with_a_short_column());
    for given in [false, true] {
        io.row_demand = demand(given);
        for off in [false, true] {
            for predicate in [
                compare(eq, "far", 1_000),
                compare(eq, "far", 7),
                compare(below, "far", 95),
            ] {
                OFF.set(off);
                let mut rows = open(&io, &ALL, &predicate, RowDeletes::default());
                let error = loop {
                    match rows.next_batch() {
                        Ok(Some(_)) => {}
                        Ok(None) => break None,
                        Err(error) => break Some(error),
                    }
                };
                OFF.set(false);
                let decode = matches!(error, Some(StorageError::Decode(_)));
                assert!(decode, "{given} {off} {predicate:?}: {error:?}");
            }
        }
    }
}

/// Whichever request fails, the read ends with the error of the storage.
fn fail_requests(given: bool) {
    let fixture = RangeFixture::new(file(10_000));
    let mut io = fixture.io.clone();
    io = io.with_read_window_growth(ReadWindowGrowth::Bulk);
    io.row_demand = demand(given);
    for predicate in [
        compare(eq, "far", 7),
        compare(eq, "far", 1_000),
        compare(below, "any", 500),
    ] {
        let mut pulls = 0;
        loop {
            let mut rows = open(&io, &ALL, &predicate, RowDeletes::default());
            let ended = (0..pulls).any(|_| rows.next_batch().unwrap().is_none());
            if ended {
                break;
            }
            fixture.fail_next();
            let error = loop {
                match rows.next_batch() {
                    Ok(Some(_)) => {}
                    Ok(None) => break None,
                    Err(error) => break Some(error),
                }
            };
            let state = format!("{given} {predicate:?} {pulls}: {error:?}");
            if fixture.failed() {
                let storage = error.is_some_and(|e| !matches!(e, StorageError::Decode(_)));
                assert!(storage, "{state}");
                assert!(rows.next_batch().is_err(), "{state}");
            } else {
                assert!(error.is_none(), "{state}");
                break;
            }
            // Every place where a group changes its way of reading, then fewer.
            pulls += 1 + pulls / 8;
        }
        assert!(pulls > 1, "{predicate:?}");
    }
}

#[test]
fn a_failed_request_ends_the_first_file() {
    fail_requests(false);
}

#[test]
fn a_failed_request_ends_a_later_file() {
    fail_requests(true);
}

/// Its columns are paid for one by one.
#[cfg(feature = "host-integration")]
#[test]
fn a_budgeted_read_stays_as_it_was() {
    use crate::memory::{front, read::ReadBudget};
    let io = memory(file(1_000));
    let far = compare(eq, "far", 7);
    let free = run(&io, &far, RowDeletes::default(), false);
    assert!(free.skipped > 0);
    std::thread::spawn(move || {
        front::install_helper(Some(ReadBudget::for_test(256 * 1024 * 1024)));
        let mut rows = open(&io, &ALL, &far, RowDeletes::default());
        while rows.next_batch().unwrap().is_some() {}
        assert_eq!(rows.decode_rows_skipped(), 0);
    })
    .join()
    .unwrap();
}

/// A short first group must not end the first batch early.
#[test]
fn a_short_group_before_others_is_read_as_before() {
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(0..40_005));
    let batch = RecordBatch::try_from_iter([("a", values.clone()), ("b", values)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch.slice(0, 5)).unwrap();
    writer.flush().unwrap();
    writer.write(&batch.slice(5, 40_000)).unwrap();
    let io = memory(writer.into_inner().unwrap());
    let mut rows = open(
        &io,
        &["a", "b"],
        &compare(below, "a", 40_000),
        RowDeletes::default(),
    );
    assert_eq!(rows.next_batch().unwrap().unwrap().rows, 1_024);
}

const DECIMAL_GROUP: usize = 8_192;
const DECIMAL_OUTPUT: [&str; 5] = ["amount", "id", "payload", "amount", "fee"];

fn decimal_file(ids: bool, last_fee: i128) -> Vec<u8> {
    use arrow::array::Decimal128Array;
    use arrow::datatypes::{Field, Schema};

    let count = 2 * DECIMAL_GROUP;
    let decimal = |values: Vec<i128>| -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(4, 2)
                .unwrap(),
        )
    };
    let mut amounts = vec![9999; count];
    amounts[7] = -1;
    let mut fees = vec![-9999; count];
    fees[count - 1] = last_fee;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values((0..count).map(mixed))),
        decimal(fees),
        Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(count).unwrap(),
        )),
        decimal(amounts),
    ];
    let fields = ["payload", "fee", "id", "amount"]
        .into_iter()
        .zip(&columns)
        .enumerate()
        .map(|(index, (name, column))| {
            let field = Field::new(name, column.data_type().clone(), false);
            if ids {
                field.with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    (index + 1).to_string(),
                )]))
            } else {
                field
            }
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(DECIMAL_GROUP))
        .set_data_page_row_count_limit(1_024)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

fn decimal_read(io: &StorageIo, projection: &[&str], predicate: &ScanPredicate) -> ParquetRows {
    use crate::parquet::{
        FilePredicates, FileRead, IcebergFields, IcebergType, ScopedFieldMode, ScopedFields,
        NO_ABSENT_FIELDS,
    };

    let decimal = IcebergType::Decimal {
        precision: 4,
        scale: 2,
    };
    let fields = IcebergFields::from([
        ("payload".into(), (1, IcebergType::Long)),
        ("fee".into(), (2, decimal.clone())),
        ("id".into(), (3, IcebergType::Long)),
        ("amount".into(), (4, decimal)),
    ]);
    let read = FileRead {
        projection,
        deletes: RowDeletes::default(),
        predicate: FilePredicates::default().with_decimal_batch_mask(Some(predicate)),
        binding: Some(ScopedFields {
            fields: &fields,
            mode: ScopedFieldMode::StableFullSchema,
            absent: &NO_ABSENT_FIELDS,
        }),
        columns: None,
        guarded: None,
        text: None,
    };
    ParquetRows::open_internal_columns(io, "data", read, Box::leak(Box::new(BlockCache::new(0))))
        .unwrap()
}

#[test]
fn validated_decimals_save_payload_reads_in_both_demand_modes() {
    let fixture = RangeFixture::new(decimal_file(true, 9999));
    let mut io = fixture
        .io
        .clone()
        .with_read_window_growth(ReadWindowGrowth::Off);
    io.read_coalescing = false;
    for given in [false, true] {
        io.row_demand = demand(given);
        for predicate in [
            compare(eq, "id", 7),
            eq(
                "amount".into(),
                json!({"decimal": "-0.01", "column_scale": 2}),
            ),
        ] {
            let cost = |off| {
                let before = fixture.ranges().len();
                OFF.set(off);
                let mut rows = decimal_read(&io, &DECIMAL_OUTPUT, &predicate);
                OFF.set(false);
                let mut found = Vec::new();
                while let Some(view) = rows.next_batch().unwrap() {
                    for &index in &view.live_idx {
                        let position = view.start_abs + u64::from(index);
                        let values: Vec<_> =
                            view.cols.iter().map(|c| c.i64s()[index as usize]).collect();
                        found.push((position, values));
                    }
                }
                assert_eq!(found, [(7, vec![-1, 7, mixed(7), -1, -9999])]);
                assert_eq!((rows.row_groups_pruned, rows.page_rows_skipped), (0, 0));
                let skipped = rows.decode_rows_skipped();
                assert_eq!(skipped > 0, !off, "{given} {predicate:?}");
                let ranges = &fixture.ranges()[before..];
                let bytes = ranges.iter().map(ExactSizeIterator::len).sum::<usize>();
                (ranges.len(), bytes, skipped)
            };
            let (whole_reads, whole, _) = cost(true);
            let (reads, selected, skipped) = cost(false);
            println!(
                "{:?} {predicate:?} skipped {skipped} rows, {reads} reads {selected} bytes, whole {whole_reads} reads {whole} bytes",
                io.row_demand
            );
            assert!(
                selected < whole,
                "{given} {predicate:?}: {selected} of {whole}"
            );
        }
    }
}

#[test]
fn an_overflow_in_an_unfiltered_decimal_reaches_the_host() {
    let mut io = memory(decimal_file(true, -10000));
    for given in [false, true] {
        io.row_demand = demand(given);
        // No match, even by file statistics. Only the last fee overflows.
        let read = |off| {
            OFF.set(off);
            let mut rows = decimal_read(&io, &DECIMAL_OUTPUT, &compare(eq, "id", -1));
            OFF.set(false);
            let mut found = Vec::new();
            while let Some(view) = rows.next_batch().unwrap() {
                for &index in &view.live_idx {
                    found.push((
                        view.start_abs + u64::from(index),
                        view.cols[4].i64s()[index as usize],
                    ));
                }
            }
            found
        };
        let whole = read(true);
        assert_eq!(
            whole.last(),
            Some(&((2 * DECIMAL_GROUP - 1) as u64, -10000))
        );
        assert_eq!(read(false), whole);
    }
}

#[test]
fn repeated_decimal_output_cannot_replace_an_omitted_field_or_missing_ids() {
    for (ids, projection) in [(true, &DECIMAL_OUTPUT[..4]), (false, &DECIMAL_OUTPUT[..])] {
        let io = memory(decimal_file(ids, 9999));
        let mut rows = decimal_read(&io, projection, &compare(eq, "id", -1));
        let mut count = 0;
        while let Some(view) = rows.next_batch().unwrap() {
            count += view.live_idx.len();
        }
        assert_eq!(count, 2 * DECIMAL_GROUP);
        assert_eq!((rows.decode_rows_skipped(), rows.mask_examined), (0, 0));
    }
}

/// A batch that the host will own takes the same way: the same rows, every
/// value, and the other columns of the rows left out are not decoded.
#[test]
fn an_owned_batch_holds_the_rows_of_the_borrowed_one() {
    use arrow::array::AsArray;
    use arrow::datatypes::{DataType, Field, Int64Type, Schema};
    let io = memory(file(1_000));
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("number", DataType::Int64, true),
        Field::new("far", DataType::Int64, true),
    ]));
    let far = |value| compare(eq, "far", value);
    let conditions = [
        (far(7), true),
        (far(1_000), true),
        (ScanPredicate::Or(vec![far(3), far(41)]), true),
        (compare(below, "far", 95), false),
    ];
    for (predicate, pays) in conditions {
        // Row 21 of every thousand is deleted, whether or not it passes.
        let gone = |row: usize| row % 1_000 == 21;
        let deletes = || RowDeletes {
            positions: (0..ROWS as u64).filter(|row| row % 1_000 == 21).collect(),
            ..RowDeletes::default()
        };
        let mut rows = open(&io, &["text", "number", "far"], &predicate, deletes());
        let mut found = Vec::new();
        while let Some(batch) = rows.next_visible_batch(&schema).unwrap() {
            let number = batch.column(1).as_primitive::<Int64Type>();
            let far = batch.column(2).as_primitive::<Int64Type>();
            let text = batch.column(0).as_string::<i32>();
            for at in 0..batch.num_rows() {
                let row = usize::try_from(number.value(at)).unwrap();
                assert_eq!(Some(far.value(at)), value("far", row));
                assert_eq!(text.value(at), format!("{row:020}{:020}", mixed(row)));
                found.push(row);
            }
        }
        let wanted: Vec<usize> = (0..ROWS)
            .filter(|&row| holds(&predicate, row) && !gone(row))
            .collect();
        assert_eq!(found, wanted, "{predicate:?}");
        assert_eq!(rows.decode_rows_skipped() > 0, pays, "{predicate:?}");
    }
}
