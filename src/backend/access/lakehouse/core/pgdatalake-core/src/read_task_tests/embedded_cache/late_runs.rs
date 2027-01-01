//! Late conditions of a recorded S3 run: what they leave out is not requested,
//! and what a host may reuse of the run is the same with and without them.
use super::*;
use crate::published_reader::run::{CompletedRunObservation, LateConditionStats, RunStream};
use crate::published_reader::KeyOrder;
use crate::read_task_tests::late_stream::{objects_of, stairs, Rows, FILES, KEY, ROW};
use crate::InventoryCache;

type Pairs = Vec<(Option<i64>, i64)>;

struct Host {
    origin: Origin,
    witness: String,
    ranges: ReaderCache,
    inventory: InventoryCache,
}

/// What one run brought, and for each data file how many requests it took and
/// whether the first of them was conditional.
struct Read {
    rows: Pairs,
    requests: [(usize, bool); 4],
    observed: CompletedRunObservation,
}

impl Host {
    fn new(files: &[Rows; 4]) -> Self {
        // The second row of the first file is deleted.
        let objects = objects_of(files, true, |row| if row == 1 { "erase" } else { "keep" });
        let witness = hex_digest(sha256(&objects["list.avro"]));
        let objects = (objects.into_iter())
            .map(|(name, data)| (format!("/warehouse/ns/events/{name}"), data))
            .collect();
        Self {
            origin: Origin::start(objects, &format!("{ROOT}/metadata.json")),
            witness,
            ranges: ReaderCache::new(1 << 20, 0),
            inventory: InventoryCache::new(1 << 20),
        }
    }

    /// One attempt. `kept` sees the rows of each batch before the next pull.
    fn read(
        &self,
        start: impl FnOnce(&mut RunStream<'_>),
        mut kept: impl FnMut(&mut RunStream<'_>, &Pairs),
    ) -> Read {
        let (request, record) = assignment(1, &self.witness, &[KEY, ROW]);
        let options = RunReadOptions::from(RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: ReadCancellation::default(),
        })
        .with_reader_cache(&self.ranges)
        .with_inventory_cache(&self.inventory);
        let mark = self.origin.mark();
        let mut stream =
            S3PublishedTable::new(ROOT.into(), &self.origin.endpoint, "us-east-1".into())
                .unwrap()
                .with_catalog_identity(&ROUTE)
                .open(
                    &enrollment(1),
                    RecordedRun {
                        request: &request,
                        record: &record,
                        run_id: "read",
                        alias: "events",
                    },
                    fixture_credentials(),
                    options,
                    || Ok(RunAccess::Direct { generation: 1 }),
                    || Ok(format!("{ROOT}/metadata.json")),
                )
                .unwrap();
        start(&mut stream);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            let keys = long_column(batch.record_batch(), 0);
            let numbers = long_column(batch.record_batch(), 1).iter();
            let batch: Pairs = keys.iter().zip(numbers.map(Option::unwrap)).collect();
            kept(&mut stream, &batch);
            rows.extend(batch);
        }
        let requests = self.origin.since(mark);
        Read {
            rows,
            requests: FILES.map(|name| {
                let mut of_file = (requests.iter())
                    .filter(|r| r.path.ends_with(name))
                    .peekable();
                let conditional = of_file.peek().is_some_and(|r| r.if_match.is_some());
                (of_file.count(), conditional)
            }),
            observed: stream.completed_observation().unwrap(),
        }
    }

    fn plain(&self) -> Read {
        self.read(|_| (), |_, _| ())
    }

    /// The best two rows with one of these keys, as the host sorts them.
    fn best(&self, order: KeyOrder) -> (Pairs, Read) {
        let keys = [1, 2, 11, 12, 31];
        let wanted = |rows: &Pairs| -> Pairs {
            (rows.iter().copied())
                .filter(|(key, _)| key.is_some_and(|key| keys.contains(&key)))
                .collect()
        };
        let read = self.read(
            |stream| {
                assert!(stream.narrow_to_keys(KEY, &keys));
                assert!(stream.narrow_to_range(KEY, 2, 40));
                assert!(stream.start_top(KEY, 2, order));
            },
            |stream, rows| {
                let keys: Vec<_> = (wanted(rows).iter().filter_map(|&(key, _)| key))
                    .filter(|key| *key >= 2)
                    .collect();
                assert!(stream.offer_top(&keys, 0));
            },
        );
        let mut best = wanted(&read.rows);
        best.retain(|&(key, _)| key >= Some(2));
        best.sort_unstable();
        if order.descending {
            best.reverse();
        }
        best.truncate(2);
        (best, read)
    }
}

const RISING: KeyOrder = KeyOrder {
    descending: false,
    nulls_first: false,
};
const FALLING: KeyOrder = KeyOrder {
    descending: true,
    nulls_first: false,
};

#[test]
fn a_recorded_s3_run_requests_only_the_files_that_its_late_conditions_keep() {
    let mut files = stairs();
    files[1][0] = None;
    for (order, best, read, files_skipped, groups) in [
        // The first file has the key 2, and its row with the key 1 is deleted.
        (
            RISING,
            vec![(Some(2), 2), (Some(11), 4)],
            [true, true, false, false],
            2,
            2,
        ),
        (
            FALLING,
            vec![(Some(31), 10), (Some(12), 5)],
            [false, true, false, true],
            2,
            2,
        ),
    ] {
        let host = Host::new(&files);
        let (rows, narrowed) = host.best(order);
        assert_eq!(rows, best);
        assert_eq!(narrowed.requests.map(|(count, _)| count > 0), read);
        let late = LateConditionStats {
            files_skipped,
            rows_skipped: 0,
        };
        assert_eq!(narrowed.observed.late, Some(late));
        assert_eq!(narrowed.observed.scan.groups.considered, groups);
        // The same record again, without conditions, has every row.
        let plain = host.plain();
        assert_eq!(plain.rows.len(), 11);
        assert_eq!(plain.observed.late, None);
        assert!(plain.rows.contains(&(None, 3)));
    }
}

/// The caches name the run and the object, never the conditions: each run
/// reuses what the other one read, and nothing that it left out.
#[test]
fn late_conditions_change_neither_the_inventory_nor_the_cached_ranges() {
    let host = Host::new(&stairs());
    let (_, narrowed) = host.best(RISING);
    assert_eq!(host.inventory.stats().hits, 0);
    assert!(narrowed
        .requests
        .iter()
        .all(|&(_, conditional)| !conditional));

    let plain = host.plain();
    assert_eq!(plain.rows.len(), 11);
    assert_eq!(host.inventory.stats().hits, 1);
    // A probe of each file that the narrowed run read, and the others anew.
    assert_eq!(plain.requests[..2], [(1, true), (1, true)]);
    assert!(plain.requests[2..]
        .iter()
        .all(|&(count, conditional)| count > 1 && !conditional));

    let (_, again) = host.best(RISING);
    assert_eq!(host.inventory.stats().hits, 2);
    assert_eq!(host.inventory.stats().entries, 1);
    assert_eq!(
        again.requests,
        [(1, true), (1, true), (0, false), (0, false)]
    );
    assert_eq!(again.observed.late, narrowed.observed.late);
}
