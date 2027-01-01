//! Late conditions and footers read ahead. The other tests of late conditions
//! are in `published_reader/late_tests.rs`, which every build runs.
use super::*;
use crate::published_reader::KeyOrder;

pub(super) const KEY: i64 = 17;
pub(super) const ROW: i64 = 7;
pub(super) const FILES: [&str; 4] = [FIRST, LATER, LOOKAHEAD, LAST];

pub(super) type Rows = Vec<Option<i64>>;

pub(super) fn table_of(files: &[Rows; 4], bounds: bool) -> SignedFixture {
    let objects = objects_of(files, bounds, |_| "keep");
    SignedFixture::new(objects, ProviderResponse::Available)
}

/// Four files of the given keys. Rows are numbered through the table. In the
/// first file, a row that gets the label `erase` is deleted.
pub(super) fn objects_of(
    files: &[Rows; 4],
    bounds: bool,
    label: impl Fn(i64) -> &'static str,
) -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = lookahead_objects();
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    let mut row = 0;
    for ((name, keys), entry) in FILES.into_iter().zip(files).zip(&mut entries) {
        let count = i64::try_from(keys.len()).unwrap();
        let numbers: Vec<_> = (row..row + count).collect();
        row += count;
        let bytes = parquet(vec![
            (
                "old_prefix",
                Some(17),
                Arc::new(Int64Array::from(keys.clone())),
            ),
            (
                "old_label",
                Some(11),
                Arc::new(StringArray::from_iter_values(
                    numbers.iter().copied().map(&label),
                )),
            ),
            ("old_score", Some(7), Arc::new(Int64Array::from(numbers))),
        ]);
        let file = &mut entry.data_file;
        file.file_path = format!("{ROOT}/{name}");
        file.record_count = count;
        file.file_size_in_bytes = i64::try_from(bytes.len()).unwrap();
        file.lower_bounds.clear();
        file.upper_bounds.clear();
        let known = || keys.iter().flatten();
        file.value_counts.insert(KEY, count);
        let nulls = keys.len() - known().count();
        file.null_value_counts
            .insert(KEY, i64::try_from(nulls).unwrap());
        if let (true, Some(lo), Some(hi)) = (bounds, known().min(), known().max()) {
            file.lower_bounds.insert(KEY, lo.to_le_bytes().to_vec());
            file.upper_bounds.insert(KEY, hi.to_le_bytes().to_vec());
        }
        objects.insert(name, bytes);
    }
    let bytes = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    list[0].added_rows_count = Some(row);
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects
}

fn stream(fixture: &SignedFixture, width: usize) -> VisibleBatchStream {
    fixture
        .published_table()
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[KEY, ROW], 1, BYTE_BUDGET),
        )
        .unwrap()
        .with_file_open_concurrency(width)
        .open_all(ReadCancellation::default())
        .unwrap()
}

fn next(stream: &mut VisibleBatchStream) -> Option<Vec<(Option<i64>, i64)>> {
    let batch = stream.next_batch().unwrap()?;
    let keys = long_column(batch.record_batch(), 0);
    let rows = long_column(batch.record_batch(), 1);
    Some(keys.iter().zip(rows.iter().map(Option::unwrap)).collect())
}

pub(super) fn opened(fixture: &SignedFixture) -> Vec<usize> {
    (0..FILES.len())
        .filter(|&n| !object_requests(fixture, 0, FILES[n]).is_empty())
        .collect()
}

pub(super) fn stairs() -> [Rows; 4] {
    std::array::from_fn(|n| {
        let low = i64::try_from(n).unwrap() * 10;
        (low..low + 3).map(Some).collect()
    })
}

#[test]
fn a_file_that_is_known_to_be_left_out_is_not_read_ahead() {
    let _turn = wave_test_turn();
    for (keys, needed) in [(&[1, 11][..], &[0, 1][..]), (&[1, 11, 31], &[0, 1, 3])] {
        let fixture = table_of(&stairs(), true);
        let mut stream = stream(&fixture, 4);
        assert!(stream.narrow_to_keys(KEY, keys));
        let rows = std::iter::from_fn(|| next(&mut stream)).flatten().count();
        assert_eq!(rows, 3 * needed.len());
        assert_eq!(opened(&fixture), needed);
        assert_eq!(stream.file_open_stats().lookahead_discarded, 0);
    }
}

#[test]
fn footers_are_read_ahead_in_the_order_of_the_visit() {
    let _turn = wave_test_turn();
    // The plan has the best keys in its third file, and the worst in its first.
    let [a, b, c, d] = stairs();
    let fixture = table_of(&[d, b, a, c], true);
    let mut stream = stream(&fixture, 2);
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    assert!(stream.start_top(KEY, 7, order));
    let mut rows = Vec::new();
    while let Some(batch) = next(&mut stream) {
        let keys: Vec<_> = batch.iter().filter_map(|&(key, _)| key).collect();
        assert!(stream.offer_top(&keys, 0));
        rows.extend(keys);
    }
    assert_eq!(rows, [0, 1, 2, 10, 11, 12, 20, 21, 22]);
    assert_eq!(stream.files_skipped_late(), 1);
    // The second visit brought the footer of the third.
    let queue = stream.file_open_stats();
    assert_eq!((queue.lookahead_started, queue.lookahead_reused), (1, 1));
    assert_eq!(opened(&fixture), [1, 2, 3]);
}

#[test]
fn a_file_left_out_ends_the_footers_read_ahead_in_any_order() {
    let _turn = wave_test_turn();
    let [a, b, c, d] = stairs();
    let fixture = table_of(&[d, b, a, c], true);
    let mut stream = stream(&fixture, 4);
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    // The keys leave out the third visit, which is the last file of the plan.
    assert!(stream.narrow_to_keys(KEY, &[1, 11, 31]));
    assert!(stream.start_top(KEY, 12, order));
    let rows: Vec<_> = std::iter::from_fn(|| next(&mut stream)).flatten().collect();
    let keys: Vec<_> = rows.iter().filter_map(|&(key, _)| key).collect();
    assert_eq!(keys, [0, 1, 2, 10, 11, 12, 30, 31, 32]);
    assert_eq!(opened(&fixture), [0, 1, 2]);
    assert_eq!(stream.file_open_stats().lookahead_started, 0);
}

#[test]
fn files_opened_ahead_are_dropped_when_a_cutoff_rules_them_out() {
    let _turn = wave_test_turn();
    let fixture = table_of(&stairs(), true);
    let mut stream = stream(&fixture, 4);
    let order = KeyOrder {
        descending: false,
        nulls_first: false,
    };
    assert!(stream.start_top(KEY, 5, order));
    let mut rows = Vec::new();
    while let Some(batch) = next(&mut stream) {
        let keys: Vec<_> = batch.iter().filter_map(|&(key, _)| key).collect();
        assert!(stream.offer_top(&keys, 0));
        rows.extend(keys);
    }
    assert_eq!(rows, [0, 1, 2, 10, 11, 12]);
    // The second file brought the footers of the last two.
    assert_eq!(stream.files_skipped_late(), 2);
    let queue = stream.file_open_stats();
    assert_eq!((queue.lookahead_started, queue.lookahead_discarded), (2, 2));
    // The footers of those two were read ahead.
    assert_eq!(opened(&fixture), [0, 1, 2, 3]);
}
