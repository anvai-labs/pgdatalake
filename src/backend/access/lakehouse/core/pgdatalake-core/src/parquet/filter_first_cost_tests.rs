//! What a read asks of the storage, against the read as it was.
use super::*;
use crate::cache::BlockCache;
use crate::parquet::{ParquetRows, ReadWindowGrowth, RowDeletes};
use crate::storage::StorageIo;
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::array::{Int64Array, StringArray};
use bytes::Bytes;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

type Asked = Arc<Mutex<Vec<Range<u64>>>>;

/// Objects in memory, the ranges asked of them, and how many more are given.
#[derive(Debug)]
struct Counted(InMemory, Asked, Arc<AtomicUsize>);

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counted({})", self.0)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn put_opts(&self, at: &Path, data: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.0.put_opts(at, data, o).await
    }
    async fn put_multipart_opts(
        &self,
        at: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(at, o).await
    }
    async fn get_opts(&self, at: &Path, o: GetOptions) -> Result<GetResult> {
        let head = o.head;
        let left = self
            .2
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
        if left.is_err() {
            return Err(object_store::Error::Generic {
                store: "Counted",
                source: "refused".into(),
            });
        }
        let found = self.0.get_opts(at, o).await?;
        if !head {
            self.1.lock().unwrap().push(found.range.clone());
        }
        Ok(found)
    }
    fn delete_stream(
        &self,
        at: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(at)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, o).await
    }
}

/// `k`, then the others.
fn names(shape: Shape) -> Vec<String> {
    let others = (1..=shape.others).map(|place| format!("c{place}"));
    std::iter::once("k".to_owned()).chain(others).collect()
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    groups: &'static [usize],
    others: usize,
    page_rows: usize,
    dictionary: bool,
    /// Bytes of a value of the first others, which are texts. The rest are
    /// numbers.
    texts: &'static [usize],
}

/// Of a column other than `k`. It does not compress.
fn value(place: usize, row: usize) -> i64 {
    ((row * 16 + place) as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .cast_signed()
        >> 8
}

/// `k` is 1 where `matches` says so, else 0. The others do not compress.
fn write(shape: Shape, matches: &dyn Fn(usize) -> bool) -> Bytes {
    let rows: usize = shape.groups.iter().sum();
    let columns = names(shape).into_iter().enumerate();
    let columns = columns.map(|(place, name)| {
        if let Some(&width) = place.checked_sub(1).and_then(|n| shape.texts.get(n)) {
            let text = |row: usize| format!("{:0>width$x}", value(place, row));
            let array: ArrayRef = Arc::new(StringArray::from_iter_values((0..rows).map(text)));
            return (name, array, false);
        }
        let value = |row: usize| match place {
            0 => i64::from(matches(row)),
            _ => value(place, row),
        };
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values((0..rows).map(value)));
        (name, array, false)
    });
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows))
        .set_dictionary_enabled(shape.dictionary)
        .set_data_page_row_count_limit(shape.page_rows)
        .set_write_batch_size(shape.page_rows.min(1_000))
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
    let mut at = 0;
    for &group in shape.groups {
        writer.write(&batch.slice(at, group)).unwrap();
        writer.flush().unwrap();
        at += group;
    }
    writer.into_inner().unwrap().into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cost {
    gets: usize,
    bytes: u64,
    skipped: u64,
}

/// The settings of a PostgreSQL scan, for its first file or a later one.
fn origin(data: &Bytes, later: bool) -> (StorageIo, Asked, Arc<AtomicUsize>) {
    let store = InMemory::new();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(async { store.put(&"data".into(), data.clone().into()).await })
        .unwrap();
    let (asked, left) = (Asked::default(), Arc::new(AtomicUsize::new(usize::MAX)));
    let store = Counted(store, asked.clone(), left.clone());
    let mut io = StorageIo::test_handle(Box::new(store), "filter-first-cost")
        .with_read_window_growth(ReadWindowGrowth::Budgeted);
    io.range_prefetch_concurrency = 4;
    io.read_coalescing = true;
    io.continued_file = later;
    (io, asked, left)
}

fn open(io: &StorageIo, shape: Shape) -> std::result::Result<ParquetRows, StorageError> {
    let one = ScanPredicate::Eq {
        field: "k".into(),
        value: serde_json::json!(1),
    };
    let names = names(shape);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let cache = Box::leak(Box::new(BlockCache::new(0)));
    let deletes = RowDeletes::default();
    ParquetRows::open_internal(io, "data", &names, deletes, Some(&one), cache, None)
}

type Matching = Box<dyn Fn(usize) -> bool>;

/// Requests and bytes of the read as it was, and of the read as it is.
fn costs(shape: Shape, data: &Bytes, later: bool, stop: bool) -> (Cost, Cost) {
    let (mut io, asked, _) = origin(data, later);
    io.row_demand = if GIVEN.get() {
        RowDemand::More
    } else {
        RowDemand::First
    };
    io.range_prefetch_concurrency = WAVE.get();
    let cost = |off: bool| {
        asked.lock().unwrap().clear();
        OFF.set(off);
        let mut rows = open(&io, shape).unwrap();
        let mut found = 0;
        while let Some(view) = rows.next_batch().unwrap() {
            for &index in &view.live_idx {
                let row = usize::try_from(view.start_abs).unwrap() + index as usize;
                let numbers = 1 + shape.texts.len();
                for (place, column) in view.cols.iter().enumerate().skip(numbers) {
                    assert_eq!(
                        column.i64s()[index as usize],
                        value(place, row),
                        "row {row}"
                    );
                }
            }
            found += view.live_idx.len();
            if stop && found != 0 {
                break;
            }
        }
        OFF.set(false);
        let ranges = asked.lock().unwrap();
        let cost = Cost {
            gets: ranges.len(),
            bytes: ranges.iter().map(|range| range.end - range.start).sum(),
            skipped: rows.decode_rows_skipped(),
        };
        (cost, found)
    };
    let ((before, old), (now, new)) = (cost(true), cost(false));
    // A read that stops gives what lies in its first batch with a row.
    if stop {
        assert_eq!(new != 0, old != 0, "{shape:?}");
    } else {
        assert_eq!(new, old, "{shape:?}");
    }
    (before, now)
}

const GROUP: usize = 262_144;

/// The filter columns are read in small windows until `SMALL_WINDOWS` rows
/// have passed: with small pages, one request for each of theirs.
fn small_reads(shape: Shape) -> usize {
    1 + usize::try_from(SMALL_WINDOWS).unwrap() / shape.page_rows
}

/// Conditions that skip little must not cost much, wherever the first match
/// lies and however the matches are spread. The reader checks its own budget
/// of window bytes in every one of these reads.
fn costs_little(page_rows: usize, dictionary: bool) {
    let shape = |groups, others| Shape {
        groups,
        others,
        page_rows,
        dictionary,
        texts: &[],
    };
    for others in [4, 8] {
        let shape = shape(&[GROUP], others);
        for first in [0, 5_000, 14_000, 40_000] {
            let one = |row: usize| row >= first && (row - first).is_multiple_of(1_000);
            let data = write(shape, &one);
            for stop in [true, false] {
                let (before, now) = costs(shape, &data, false, stop);
                let said = format!("{shape:?} first {first} stop {stop}: {before:?} {now:?}");
                assert!(now.gets <= before.gets + small_reads(shape), "{said}");
                // Rows that were decoded and dropped do not count.
                let skipped = if first < usize::try_from(SMALL_WINDOWS).unwrap() {
                    0
                } else {
                    first / 1_024 * 1_024
                };
                assert_eq!(now.skipped, skipped as u64, "{said}");
                // One that stops can have refilled the window of each column.
                let more = if stop {
                    others as u64 * (4 << 20) / (others as u64 + 1).max(8)
                } else {
                    before.bytes / 200
                };
                assert!(now.bytes <= before.bytes + more, "{said}");
            }
        }
    }
    let shape = shape(&[GROUP, GROUP], 8);
    for runs in [1, 3, 20, 50] {
        let gap = GROUP / runs;
        let one = |row: usize| (row % GROUP) % gap < 100;
        let (before, now) = costs(shape, &write(shape, &one), false, false);
        let said = format!("{shape:?} runs {runs}: {before:?} {now:?}");
        assert!(now.gets <= before.gets + small_reads(shape), "{said}");
        assert!(now.bytes <= before.bytes + before.bytes / 200, "{said}");
        if runs == 1 {
            let most = if dictionary { 85 } else { 30 };
            assert!(now.bytes * 100 <= before.bytes * most, "{said}");
        }
    }
}

#[test]
fn pages_of_1_000_rows_cost_little() {
    costs_little(1_000, false);
}

#[test]
fn pages_of_5_000_rows_cost_little() {
    costs_little(5_000, false);
}

#[test]
fn pages_of_20_000_rows_cost_little() {
    costs_little(20_000, false);
}

#[test]
fn small_pages_with_dictionaries_cost_little() {
    costs_little(1_000, true);
}

#[test]
fn large_pages_with_dictionaries_cost_little() {
    costs_little(20_000, true);
}

/// A group read whole for its size gives no match either.
#[test]
fn a_planned_group_without_a_match_keeps_the_careful_start() {
    for groups in [&[120_000, 5_000, 240_000], &[120_000, 20_000, 240_000]] {
        let shape = Shape {
            groups,
            others: 5,
            page_rows: 20_000,
            dictionary: false,
            texts: &[],
        };
        let first = groups[0] + groups[1];
        let one = |row: usize| row >= first && row.is_multiple_of(1_000);
        let (before, now) = costs(shape, &write(shape, &one), true, true);
        assert!(now.bytes < before.bytes * 3 / 4, "{before:?} {now:?}");
        assert!(now.gets < before.gets, "{before:?} {now:?}");
    }
}

/// Matches far apart leave the look ahead of the first group worth its price,
/// however many it has found.
#[test]
fn spaced_matches_do_not_end_the_look_ahead() {
    let shape = Shape {
        groups: &[GROUP],
        others: 4,
        page_rows: 5_000,
        dictionary: false,
        texts: &[],
    };
    let spaced = |row: usize| row <= 40_000 && row.is_multiple_of(10_000);
    let (before, now) = costs(shape, &write(shape, &spaced), false, false);
    assert!(now.bytes < before.bytes * 2 / 3, "{before:?} {now:?}");
    // Nothing behind the batch of the last match.
    assert_eq!(now.skipped, (GROUP - 40 * 1_024) as u64);
}

/// Rows before a late first match that fill many windows are not decoded, and
/// pages larger than a window are not fetched. Among smaller ones the read can
/// stop one window later in each column.
#[test]
fn a_late_first_match_skips_what_lies_before_it() {
    for (page_rows, most) in [(5_000, 115), (100_000, 90)] {
        let shape = Shape {
            groups: &[GROUP],
            others: 8,
            page_rows,
            dictionary: false,
            texts: &[],
        };
        let late = |row: usize| row >= 220_000;
        let (before, now) = costs(shape, &write(shape, &late), false, true);
        let said = format!("{shape:?}: {before:?} {now:?}");
        assert_eq!(now.skipped, 220_000 / 1_024 * 1_024, "{said}");
        assert!(now.bytes * 100 <= before.bytes * most, "{said}");
        assert!(now.gets <= before.gets, "{said}");
    }
}

/// Two groups, each with one run behind large pages that are left out.
#[test]
fn pages_left_out_are_not_fetched_for_a_neighbour() {
    let shape = Shape {
        groups: &[GROUP, GROUP],
        others: 8,
        page_rows: 100_000,
        dictionary: false,
        texts: &[],
    };
    let one = |row: usize| (200_000..200_100).contains(&(row % GROUP));
    let (before, now) = costs(shape, &write(shape, &one), true, false);
    assert!(now.bytes * 100 < before.bytes * 90, "{before:?} {now:?}");
}

/// The columns of a first batch are read on to the last match, and no more.
#[test]
fn what_lies_behind_the_last_match_is_not_read() {
    let shape = Shape {
        groups: &[GROUP],
        others: 8,
        page_rows: 20_000,
        dictionary: true,
        texts: &[],
    };
    for (last, batches) in [(100, 1), (5_000, 5)] {
        let ends = |row: usize| row < 100 || (last..last + 100).contains(&row);
        let (before, now) = costs(shape, &write(shape, &ends), false, false);
        let skipped = GROUP - batches * 1_024;
        assert_eq!(now.skipped, skipped as u64, "{before:?} {now:?}");
        assert!(now.bytes < before.bytes / 2, "{before:?} {now:?}");
    }
}

/// Matches 4,000 rows apart are not looked at to their end, for a host that may
/// want a few rows only.
#[test]
fn near_matches_end_the_look_ahead() {
    let shape = Shape {
        groups: &[GROUP],
        others: 4,
        page_rows: 20_000,
        dictionary: false,
        texts: &[],
    };
    let near = |row: usize| row < 60_000 && row.is_multiple_of(4_000);
    let (before, now) = costs(shape, &write(shape, &near), false, false);
    assert_eq!(now.skipped, 0, "{before:?} {now:?}");
}

/// Pages larger than a window, many columns and columns of very different width.
/// The reader checks its budget of window bytes here too.
#[test]
fn wide_and_many_columns_cost_little() {
    let shape = |groups, others, texts| Shape {
        groups,
        others,
        page_rows: 20_000,
        dictionary: false,
        texts,
    };
    let every = |rows: usize| move |row: usize| row % rows < 100;
    let third = |rows: usize| {
        move |row: usize| row % rows < 100 || (rows / 3..rows / 3 + 100).contains(&(row % rows))
    };
    let cases: [(Shape, Matching); 6] = [
        (
            shape(&[120_000, 120_000], 7, &[100]),
            Box::new(third(120_000)),
        ),
        (
            shape(&[60_000, 60_000], 11, &[200]),
            Box::new(third(60_000)),
        ),
        (shape(&[40_000], 8, &[50; 8]), Box::new(every(20_000))),
        (shape(&[40_000], 16, &[50; 16]), Box::new(every(20_000))),
        (
            shape(&[40_000], 16, &[100; 16]),
            Box::new(|row| row >= 15_800 && (row - 15_800) % 5_500 < 20),
        ),
        (shape(&[60_000, 60_000], 40, &[]), Box::new(every(20_000))),
    ];
    for (shape, matches) in cases {
        let data = write(shape, &matches);
        for later in [false, true] {
            let (before, now) = costs(shape, &data, later, false);
            let said = format!("{shape:?} later {later}: {before:?} {now:?}");
            assert!(now.bytes <= before.bytes + before.bytes / 200, "{said}");
        }
    }
}

/// Whichever request is refused, the storage says so.
#[test]
fn a_refused_request_is_not_a_decode_error() {
    let shape = Shape {
        groups: &[60_000],
        others: 4,
        page_rows: 5_000,
        dictionary: true,
        texts: &[],
    };
    // Rows of the others are dropped before the match, or left out.
    for first in [10_000, 30_000] {
        let data = write(shape, &|row| (first..first + 100).contains(&row));
        let (io, asked, left) = origin(&data, false);
        let read = || -> std::result::Result<(), StorageError> {
            let mut rows = open(&io, shape)?;
            while rows.next_batch()?.is_some() {}
            Ok(())
        };
        read().unwrap();
        let all = asked.lock().unwrap().len();
        for given in 0..all {
            left.store(given, Ordering::Relaxed);
            let error = read().unwrap_err();
            assert!(
                !matches!(error, StorageError::Decode(_)),
                "{given} of {all}: {error:?}"
            );
        }
    }
}

/// A match in a planned group ends the careful start: the next group is looked
/// through as a whole.
#[test]
fn a_planned_group_with_a_match_ends_the_careful_start() {
    let shape = Shape {
        groups: &[120_000, 20_000, 240_000],
        others: 5,
        page_rows: 20_000,
        dictionary: false,
        texts: &[],
    };
    let runs = |row: usize| (120_000..120_100).contains(&row) || (150_000..150_100).contains(&row);
    let (before, now) = costs(shape, &write(shape, &runs), true, false);
    // All of the first group, and all but the run of the last.
    assert_eq!(now.skipped, 120_000 + 240_000 - 100, "{before:?} {now:?}");
}

/// Where a dictionary is read after the header behind it, no window goes out
/// for what lies further on.
#[test]
fn a_late_dictionary_leaves_no_room_to_read_further_ahead() {
    let shape = Shape {
        groups: &[GROUP],
        others: 2,
        page_rows: 20_000,
        dictionary: true,
        texts: &[],
    };
    let late = |row: usize| (150_000..155_000).contains(&row);
    let (before, now) = costs(shape, &write(shape, &late), false, true);
    assert!(now.bytes < 2_300_000, "{before:?} {now:?}");
}

/// So does a match in the group read first.
#[test]
fn a_first_match_ends_the_careful_start() {
    let shape = Shape {
        groups: &[GROUP, GROUP],
        others: 4,
        page_rows: 20_000,
        dictionary: false,
        texts: &[],
    };
    let runs = |row: usize| row < 100 || (GROUP + 40_000..GROUP + 40_100).contains(&row);
    let (before, now) = costs(shape, &write(shape, &runs), false, false);
    // All but the first batch, and all but the run of the other group.
    let skipped = GROUP - 1_024 + GROUP - 100;
    assert_eq!(now.skipped, skipped as u64, "{before:?} {now:?}");
}

thread_local! {
    /// Whether a row was given before, and how many requests go at once.
    static GIVEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static WAVE: std::cell::Cell<usize> = const { std::cell::Cell::new(4) };
}

/// `cases` random files of fixed seeds, each read as it was and as it is, and
/// printed (`cargo test -p pgdatalake-core --lib -- cost_tests::sweep --ignored
/// --nocapture`) as `S ratio extra-bytes extra-requests`, the ratio of the bytes in
/// ten-thousandths and the rest against the read as it was.
fn sweep(lane: u64, cases: usize) {
    let mut seed = 0x1234_5678_9ABC_DEF1_u64.wrapping_mul(2 * lane + 1);
    let mut next = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 11) as usize % n
    };
    for _ in 0..cases {
        let others = [1, 2, 3, 5, 8, 12, 16, 24, 40][next(9)];
        let count = 1 + next(3);
        let size = [6_000, 20_000, 40_000, 70_000, 130_000][next(5)].min(1_600_000 / others);
        let groups: &'static [usize] = Box::leak(
            (0..count)
                .map(|_| size + next(3_000))
                .collect::<Vec<_>>()
                .into(),
        );
        let texts: &'static [usize] = Box::leak(
            (0..next(others.min(9) + 1))
                .map(|_| [16, 50, 100, 250][next(4)])
                .collect::<Vec<_>>()
                .into(),
        );
        let shape = Shape {
            groups,
            others,
            page_rows: [500, 1_000, 5_000, 20_000, 100_000][next(5)],
            dictionary: next(2) == 0,
            texts,
        };
        let (gap, run, from) = (
            [700, 2_000, 5_500, 20_000, 60_000][next(5)],
            [1, 20, 100, 3_000][next(4)],
            [0, 0, 900, 9_000, 15_800, 17_000, 33_000][next(7)],
        );
        let data = write(shape, &|row| row >= from && (row - from) % gap < run);
        WAVE.set([4, 4, 1, 16][next(4)]);
        GIVEN.set(next(3) == 0);
        let (later, stop) = (next(2) == 0, next(4) == 0);
        let said = format!(
            "{shape:?} gap {gap} run {run} from {from} given {} wave {} later {later} stop {stop}",
            GIVEN.get(),
            WAVE.get()
        );
        let (before, now) = costs(shape, &data, later, stop);
        println!(
            "S {} {} {} {} {said}",
            now.bytes * 10_000 / before.bytes.max(1),
            i64::try_from(now.bytes).unwrap() - i64::try_from(before.bytes).unwrap(),
            i64::try_from(now.gets).unwrap() - i64::try_from(before.gets).unwrap(),
            before.gets
        );
    }
}

#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep0() {
    sweep(0, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep1() {
    sweep(1, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep2() {
    sweep(2, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep3() {
    sweep(3, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep4() {
    sweep(4, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep5() {
    sweep(5, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep6() {
    sweep(6, 150);
}
#[test]
#[ignore = "a search of 1,200 random files, about 100 seconds; run explicitly"]
fn sweep7() {
    sweep(7, 150);
}
