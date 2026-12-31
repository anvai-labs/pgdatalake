//! Finite stages over the tiles of one pinned table (06h F6).
//!
//! The origin records every request and can hold an answer open, so each test
//! decides itself when a tile is reading, waiting or done.
use super::*;
use crate::published_reader::finite::{run_finite, StageError};
use crate::published_reader::workers::{tests::Host, WorkerError};
use crate::published_reader::{
    PublishedReadPlan, PublishedReadTile, RangeAdmission, RetainedBatch, RetainedBatchError,
    S3RequestMeter,
};
use futures_util::FutureExt;
use std::future::Future;
use std::io::{BufRead, BufReader, Error, ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, MutexGuard};
use std::time::Instant;

/// Generous, because the machine may be heavily loaded. Reaching it fails.
/// A request held for longer than the client's own 30 seconds is sent again,
/// so stalls that add up to that much fail a test that counts requests.
pub(super) const LIMIT: Duration = Duration::from_secs(60);

const FILES: usize = 7;
/// These are older than the equality delete, the others are as new as it is.
const OLD_FILES: usize = 4;
/// File 3 also loses row 1 to the equality delete, so nothing of it is left.
/// Row 1 of file 5 carries the deleted label but only this list removes it.
const POSITIONS: [(usize, usize); 9] = [
    (0, 0),
    (3, 0),
    (3, 2),
    (3, 3),
    (3, 4),
    (3, 5),
    (3, 6),
    (5, 1),
    (6, 9),
];

/// The file, the position in it and a value made from both.
type Row = (i64, i64, String);
type Requests = BTreeMap<String, Vec<(String, Option<(u64, Option<u64>)>, u16)>>;

fn rows_in(file: usize) -> usize {
    4 + file
}

fn row(file: usize, position: usize) -> Row {
    let label = if position == 1 {
        "erase".into()
    } else {
        format!("{file}:{position}")
    };
    (
        i64::try_from(file).unwrap(),
        i64::try_from(position).unwrap(),
        label,
    )
}

/// What Iceberg's rules leave, worked out without the reader.
fn visible() -> Vec<Row> {
    let all = (0..FILES).flat_map(|file| (0..rows_in(file)).map(move |at| (file, at)));
    all.filter(|&(file, at)| !(POSITIONS.contains(&(file, at)) || file < OLD_FILES && at == 1))
        .map(|(file, at)| row(file, at))
        .collect()
}

fn path(file: usize) -> String {
    format!("/warehouse/ns/events/part-{file}.parquet")
}

fn table() -> Origin {
    let mut fixed = fixture_objects(Some(7));
    let data = crate::manifest::parse_manifest(&fixed["data.avro"]).unwrap();
    let mut deletes = crate::manifest::parse_manifest(&fixed["deletes.avro"]).unwrap();
    let mut objects = BTreeMap::new();

    let entries: Vec<_> = (0..FILES)
        .map(|file| {
            let rows: Vec<_> = (0..rows_in(file)).map(|at| row(file, at)).collect();
            let files = rows.iter().map(|r| r.0).collect::<Vec<_>>();
            let positions = rows.iter().map(|r| r.1).collect::<Vec<_>>();
            let labels = rows.iter().map(|r| r.2.as_str()).collect::<Vec<_>>();
            let bytes = parquet(vec![
                ("score", Some(7), Arc::new(Int64Array::from(files))),
                ("label", Some(11), Arc::new(StringArray::from(labels))),
                ("prefix", Some(17), Arc::new(Int64Array::from(positions))),
            ]);
            // Template 0 has sequence 1 and template 1 has sequence 2.
            let mut entry = data[usize::from(file >= OLD_FILES)].clone();
            entry.data_file.file_path = format!("{ROOT}/part-{file}.parquet");
            entry.data_file.record_count = i64::try_from(rows.len()).unwrap();
            entry.data_file.file_size_in_bytes = i64::try_from(bytes.len()).unwrap();
            objects.insert(path(file), bytes);
            entry
        })
        .collect();

    let (targets, positions): (Vec<_>, Vec<_>) = POSITIONS
        .iter()
        .map(|&(file, at)| {
            (
                format!("{ROOT}/part-{file}.parquet"),
                i64::try_from(at).unwrap(),
            )
        })
        .unzip();
    let position = parquet(vec![
        (
            "file_path",
            Some(2_147_483_546),
            Arc::new(StringArray::from(targets)),
        ),
        (
            "pos",
            Some(2_147_483_545),
            Arc::new(Int64Array::from(positions)),
        ),
    ]);
    let mut delete = deletes[0].clone();
    delete.data_file.file_path = format!("{ROOT}/{POSITION}");
    delete.data_file.content = DataContent::PositionDeletes;
    delete.data_file.record_count = i64::try_from(POSITIONS.len()).unwrap();
    delete.data_file.file_size_in_bytes = i64::try_from(position.len()).unwrap();
    delete.data_file.equality_ids = None;
    deletes.push(delete);

    let data = build_manifest_bytes_entries(&entries).unwrap();
    let deletes = build_manifest_bytes_entries(&deletes).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&fixed["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(data.len()).unwrap();
    list[0].added_files_count = Some(i64::try_from(FILES).unwrap());
    list[0].added_rows_count = Some(i64::try_from((0..FILES).map(rows_in).sum::<usize>()).unwrap());
    list[1].manifest_length = i64::try_from(deletes.len()).unwrap();
    list[1].added_files_count = Some(2);
    list[1].added_rows_count = Some(1 + i64::try_from(POSITIONS.len()).unwrap());
    fixed.insert("data.avro", data);
    fixed.insert("deletes.avro", deletes);
    fixed.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    fixed.insert(POSITION, position);
    for name in [FIRST, LATER] {
        fixed.remove(name);
    }
    objects.extend(
        fixed
            .into_iter()
            .map(|(name, bytes)| (format!("/warehouse/ns/events/{name}"), bytes)),
    );
    let metadata = format!("{ROOT}/metadata.json");
    let mut origin = Origin::start(objects, &metadata);
    origin.point(CATALOG, &metadata);
    one_request_per_connection(&mut origin);
    origin
}

/// Put a relay before the origin that closes each connection after one
/// request. The origin's HTTP server ties a thread to every open connection.
/// With more than four, it can leave one unread until another closes. The
/// client then gives up after 30 seconds and sends its request again, which
/// a test that counts requests would see.
pub(super) fn one_request_per_connection(origin: &mut Origin) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let front = format!("http://{}", listener.local_addr().unwrap());
    let behind = std::mem::replace(&mut origin.endpoint, front);
    let behind = behind.strip_prefix("http://").unwrap().to_owned();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let (client, behind) = (client.unwrap(), behind.clone());
            // A client that was cancelled is gone, which is no error here.
            std::thread::spawn(move || relay(client, &behind));
        }
    });
}

fn relay(client: TcpStream, origin: &str) -> std::io::Result<()> {
    let mut request = BufReader::new(client);
    let head = head(&mut request)?;
    let mut answer = BufReader::new(TcpStream::connect(origin)?);
    answer.get_mut().write_all(head.as_bytes())?;
    let head = self::head(&mut answer)?;
    request.get_mut().write_all(head.as_bytes())?;
    std::io::copy(&mut answer, request.get_mut())?;
    Ok(())
}

/// The head of a request without a body or of an answer, marked as the last.
fn head(from: &mut impl BufRead) -> std::io::Result<String> {
    let mut head = String::new();
    loop {
        let start = head.len();
        if from.read_line(&mut head)? == 0 {
            return Err(Error::from(ErrorKind::UnexpectedEof));
        }
        if &head[start..] == "\r\n" {
            head.insert_str(start, "Connection: close\r\n");
            return Ok(head);
        }
    }
}

fn prepare(
    origin: &Origin,
    meter: &S3RequestMeter,
    max_batches: usize,
    max_bytes: usize,
) -> PublishedReadPlan {
    PublishedTable::new(
        PublishedTableConfig {
            table_uuid: UUID.into(),
            storage_root: ROOT.into(),
            catalog_prefix: "site".into(),
            signing_region: "us-east-1".into(),
            catalog_endpoint: origin.endpoint.clone(),
            storage_endpoint: origin.endpoint.clone(),
        },
        "fixture".into(),
    )
    .unwrap()
    .with_request_meter(meter.clone())
    .prepare(
        &["ns"],
        "events",
        fixture_credentials(),
        VisibleScanRequest::new(PIN, &[7, 17, 11], max_batches, max_bytes),
    )
    .unwrap()
}

/// Room for every batch of the table at once.
fn roomy(origin: &Origin) -> PublishedReadPlan {
    prepare(origin, &S3RequestMeter::default(), FILES, BYTE_BUDGET)
}

fn mint(plan: &PublishedReadPlan, max_files: usize) -> Vec<PublishedReadTile> {
    plan.tiles(ReadTileLimits {
        max_files: NonZeroUsize::new(max_files).unwrap(),
        ..ReadTileLimits::default()
    })
    .collect()
}

fn read(
    tile: PublishedReadTile,
    token: &ReadCancellation,
) -> Result<Vec<RetainedBatch>, VisibleReadError> {
    let mut stream = tile.open(token.clone())?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next_batch()? {
        batches.push(batch);
    }
    Ok(batches)
}

fn rows_of(batches: &[RetainedBatch]) -> Vec<Row> {
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch.record_batch();
        let labels: &StringArray = batch.column(2).as_any().downcast_ref().unwrap();
        for at in 0..batch.num_rows() {
            rows.push((
                long_column(batch, 0).value(at),
                long_column(batch, 1).value(at),
                labels.value(at).into(),
            ));
        }
    }
    rows
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort_unstable();
    rows
}

/// The requests since `mark`, by object.
fn requests(origin: &Origin, mark: usize) -> Requests {
    let mut requests = Requests::new();
    for call in origin.since(mark) {
        let calls = requests.entry(call.path).or_default();
        calls.push((call.method.to_string(), call.byte_range, call.status));
    }
    for calls in requests.values_mut() {
        calls.sort();
    }
    requests
}

fn files_read(origin: &Origin, mark: usize) -> Vec<String> {
    requests(origin, mark).into_keys().collect()
}

fn paths(files: Range<usize>) -> Vec<String> {
    files.map(path).collect()
}

/// Jobs that must all be at one point before any of them goes on.
#[derive(Default)]
pub(super) struct Meeting(Mutex<usize>, Condvar);

impl Meeting {
    fn lock(&self) -> MutexGuard<'_, usize> {
        self.0.lock().unwrap()
    }

    pub(super) fn wait(&self, members: usize) {
        let mut here = self.lock();
        *here += 1;
        self.1.notify_all();
        let (here, waited) = self
            .1
            .wait_timeout_while(here, LIMIT, |here| *here < members)
            .unwrap();
        // Release the lock first, so that one failure does not poison it.
        drop(here);
        assert!(!waited.timed_out(), "a job never arrived");
    }
}

pub(super) fn until(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < end, "waited too long until {what}");
        std::thread::yield_now();
    }
}

pub(super) fn until_cancelled(token: &ReadCancellation) {
    until("the stage is cancelled", || token.is_cancelled());
}

pub(super) fn block_on<T>(stage: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async { tokio::time::timeout(LIMIT, stage).await.unwrap() })
}

/// Dispatch the jobs and come back, so that the test can steer them.
fn dispatch<T>(stage: Pin<&mut impl Future<Output = T>>) {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(stage.poll(&mut context).is_pending());
}

type Work<T> = Result<T, VisibleReadError>;
type Outcome<T> = Result<Vec<T>, StageError<VisibleReadError>>;
type Begun = Arc<Mutex<Vec<usize>>>;

/// Run `work` on one tile per range and note the order in which tiles begin.
/// A tile that is handed out twice panics.
fn stage<T: Send + 'static>(
    host: &Host,
    width: usize,
    tiles: Vec<PublishedReadTile>,
    token: &ReadCancellation,
    work: impl Fn(usize, PublishedReadTile, &ReadCancellation) -> Work<T> + Send + Sync + 'static,
) -> (impl Future<Output = Outcome<T>>, Begun) {
    let begun = Arc::new(Mutex::new(Vec::new()));
    let log = begun.clone();
    let slots: Vec<_> = tiles.into_iter().map(|t| Mutex::new(Some(t))).collect();
    let group = host.workers.try_reserve(width).unwrap();
    let stage = run_finite(
        group,
        slots.len(),
        NonZeroUsize::MIN,
        token.clone(),
        move |range, token| {
            let tile = slots[range.start].lock().unwrap().take();
            log.lock().unwrap().push(range.start);
            work(range.start, tile.expect("a tile began twice"), token)
        },
    );
    (stage, begun)
}

fn begun(log: &Mutex<Vec<usize>>) -> Vec<usize> {
    let mut tiles = log.lock().unwrap().clone();
    tiles.sort_unstable();
    tiles
}

/// Every slot and byte can be taken again, and no more than that. The
/// counters alone would not show a permit that never came back.
pub(super) fn assert_ranges_returned(ranges: &RangeAdmission, slots: usize) {
    let active = ranges.stats();
    assert_eq!((active.active_requests, active.active_bytes), (0, 0));
    let bytes = ranges.acquire(ranges.max_bytes()).now_or_never();
    let _bytes = bytes.expect("range bytes or a slot were lost").unwrap();
    let _slots: Vec<_> = (1..slots)
        .map(|_| {
            ranges
                .acquire(0)
                .now_or_never()
                .expect("a range slot was lost")
        })
        .collect();
    assert!(
        ranges.acquire(0).now_or_never().is_none(),
        "more than {slots}"
    );
}

fn retained(plan: &PublishedReadPlan) -> (usize, usize) {
    let idle = mint(plan, 1)
        .remove(0)
        .open(ReadCancellation::default())
        .unwrap();
    let output = idle.stats();
    (output.retained_batches, output.retained_bytes)
}

/// Nothing of a stage is left: workers, retained output or range permits.
/// This changes the statistics of `ranges`, so read those first.
fn assert_all_returned(
    host: &Host,
    width: usize,
    plan: &PublishedReadPlan,
    ranges: &RangeAdmission,
    slots: usize,
) {
    // The adapter promises the credits with the result. Only the worker may
    // still be on its way back.
    assert_eq!(retained(plan), (0, 0));
    assert_ranges_returned(ranges, slots);
    until("the workers are idle", || host.workers.available() == width);
}

/// A new attempt over the same plan, with a fresh token, reads everything
/// and returns everything.
fn assert_reads_again(
    host: &Host,
    width: usize,
    plan: &PublishedReadPlan,
    ranges: &RangeAdmission,
    slots: usize,
) {
    let token = ReadCancellation::default();
    let (stage, _) = stage(host, width, mint(plan, 1), &token, |_, tile, token| {
        read(tile, token).map(|batches| rows_of(&batches))
    });
    assert_eq!(sorted(block_on(stage).unwrap().concat()), visible());
    assert_all_returned(host, width, plan, ranges, slots);
}

/// Every tile delivers the rows of its own files with the same requests as a
/// serial read of the same tiles, whatever the number of workers. A plan reads
/// through one handle by default, which would serve a second read of a file
/// from memory. So each read has its own plan, and one round has no such reuse.
#[test]
fn a_stage_reads_the_rows_and_sends_the_requests_of_the_serial_tiles() {
    use crate::reuse::scope::{set_mode, ReuseScope};
    let origin = table();
    for (reuse, width, max_files) in [
        (ReuseScope::Off, 1, 1),
        (ReuseScope::Off, 3, 1),
        (ReuseScope::Off, 9, 1),
        (ReuseScope::Statement, 3, 1),
        (ReuseScope::Statement, 3, 2),
        (ReuseScope::Statement, 9, 3),
    ] {
        set_mode(reuse);
        let plan = roomy(&origin);
        let mark = origin.mark();
        let serial: Vec<_> = mint(&plan, max_files)
            .into_iter()
            .map(|tile| rows_of(&read(tile, &ReadCancellation::default()).unwrap()))
            .collect();
        drop(plan);
        let expected = requests(&origin, mark);
        assert_eq!(
            expected.keys().cloned().collect::<Vec<_>>(),
            paths(0..FILES)
        );
        // Sorted, so a request that was sent twice stands next to itself.
        for (file, calls) in &expected {
            assert!(calls.windows(2).all(|two| two[0] != two[1]), "{file}");
        }
        assert_eq!(sorted(serial.concat()), visible());

        let meter = S3RequestMeter::default();
        let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
        let plan = prepare(&origin, &meter, FILES, BYTE_BUDGET).with_range_admission(&ranges);
        let tiles = mint(&plan, max_files);
        let count = tiles.len();
        assert_eq!(count, FILES.div_ceil(max_files));
        let host = Host::new(width);
        let mark = origin.mark();
        let before = meter.snapshot();
        let together = width.min(count);
        let apart = Meeting::default();
        let token = ReadCancellation::default();
        let (stage, begun_tiles) = stage(&host, width, tiles, &token, move |at, tile, token| {
            // So many tiles are open at the same time, each on its own worker.
            if at < together {
                apart.wait(together);
            }
            let files = tile.coverage().tasks.clone();
            read(tile, token).map(|batches| (files, batches))
        });
        let parts = block_on(stage).unwrap();
        let case = format!("{width} workers, {max_files} files a tile");
        assert_eq!(
            begun(&begun_tiles),
            (0..count).collect::<Vec<_>>(),
            "{case}"
        );
        let mut next = 0;
        for ((files, batches), serial) in parts.iter().zip(&serial) {
            assert_eq!(files.start, next, "{case}");
            next = files.end;
            let rows = rows_of(batches);
            assert!(rows
                .iter()
                .all(|r| files.contains(&usize::try_from(r.0).unwrap())));
            assert_eq!(&rows, serial, "{case}, files {files:?}");
        }
        assert_eq!(next, FILES);
        let all = parts.iter().flat_map(|(_, batches)| rows_of(batches));
        assert_eq!(sorted(all.collect()), visible(), "{case}");

        assert_eq!(requests(&origin, mark), expected, "{case}");
        // The meter counts what the client sent, a retry included, and the
        // origin what it received. Both saw each range of the serial read
        // once, answered, and nothing else.
        let calls = expected.values().map(Vec::len).sum::<usize>();
        assert_eq!(origin.since(mark).len(), calls, "{case}");
        let mut answered = before;
        answered.range_get.http_2xx += calls as u64;
        assert_eq!(meter.snapshot(), answered, "{case}");
        drop(parts);
        assert_all_returned(&host, width, &plan, &ranges, 8);
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    Missing,
    Damaged,
    /// The work panics with its stream open and its batches in hand.
    Panic,
}

/// The bad file is the last one of the first `width` tiles. The siblings
/// hold what they read until the failure is known. The worker that would be
/// free next must not begin another tile.
#[test]
fn a_tile_that_fails_ends_the_stage_and_returns_everything() {
    let origin = table();
    for (width, max_files, bad) in [(1, 1, 0), (1, 2, 1), (3, 1, 2), (2, 2, 3)] {
        for fault in [Fault::Missing, Fault::Damaged, Fault::Panic] {
            let good = origin.object(&path(bad)).unwrap();
            let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
            let plan = roomy(&origin).with_range_admission(&ranges);
            match fault {
                Fault::Missing => origin.remove(&path(bad)),
                Fault::Damaged => origin.replace(&path(bad), vec![0; good.len()]),
                Fault::Panic => {}
            }
            let host = Host::new(width);
            let mark = origin.mark();
            let token = ReadCancellation::default();
            let ready = Meeting::default();
            let failing = width - 1;
            let injected = Arc::new(AtomicBool::new(false));
            let panicking = injected.clone();
            let (stage, log) = stage(
                &host,
                width,
                mint(&plan, max_files),
                &token,
                move |at, tile, token| {
                    if at == failing {
                        ready.wait(width);
                        if fault != Fault::Panic {
                            return read(tile, token);
                        }
                        let mut stream = tile.open(token.clone())?;
                        let mut held = Vec::new();
                        while let Some(batch) = stream.next_batch()? {
                            held.push(batch);
                        }
                        panicking.store(true, Ordering::SeqCst);
                        panic!("injected with {} batches", held.len());
                    }
                    let batches = read(tile, token)?;
                    assert!(!batches.is_empty());
                    ready.wait(width);
                    until_cancelled(token);
                    Ok(batches)
                },
            );
            let error = block_on(stage).expect_err("a failed stage delivered");
            let case = format!("{width} workers, file {bad}, {fault:?}: {error}");
            match error {
                StageError::Work(VisibleReadError::Storage(StorageError::Decode(_))) => {
                    assert_eq!(fault, Fault::Damaged, "{case}");
                }
                StageError::Work(VisibleReadError::Storage(StorageError::NotFound(_))) => {
                    assert_eq!(fault, Fault::Missing, "{case}");
                }
                StageError::Worker(WorkerError::Panicked) => {
                    assert_eq!(fault, Fault::Panic, "{case}");
                }
                _ => panic!("{case}"),
            }
            // An assertion that fails in a job is a panic as well.
            let injected = injected.load(Ordering::SeqCst);
            assert_eq!(injected, fault == Fault::Panic, "{case}");
            assert!(token.is_cancelled());
            assert_all_returned(&host, width, &plan, &ranges, 8);
            assert_eq!(begun(&log), (0..width).collect::<Vec<_>>(), "{case}");
            assert_eq!(files_read(&origin, mark), paths(0..bad + 1), "{case}");

            // Objects are immutable, so the old plan may keep the bad bytes.
            origin.replace(&path(bad), good);
            drop(plan);
            let plan = roomy(&origin).with_range_admission(&ranges);
            assert_reads_again(&host, width, &plan, &ranges, 8);
        }
    }
}

#[test]
fn a_stage_cancelled_before_it_starts_sends_nothing() {
    let origin = table();
    let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
    let plan = roomy(&origin).with_range_admission(&ranges);
    let host = Host::new(2);
    let mark = origin.mark();
    // A shortfall of workers is refused here, before any tile is taken.
    assert!(matches!(
        host.workers.try_reserve(3),
        Err(WorkerError::Busy)
    ));
    let token = ReadCancellation::default();
    token.cancel();
    let (stage, log) = stage(&host, 2, mint(&plan, 1), &token, |_, tile, token| {
        read(tile, token)
    });
    let error = block_on(stage).err();
    assert!(matches!(
        error,
        Some(StageError::Worker(WorkerError::Cancelled))
    ));
    assert_eq!(begun(&log), [] as [usize; 0]);
    assert_eq!(origin.mark(), mark);
    assert_all_returned(&host, 2, &plan, &ranges, 8);
    assert_reads_again(&host, 2, &plan, &ranges, 8);
}

/// Tile 0 has been read and tile 1 waits for an answer that does not come.
/// The host cancels the stage or drops it, with and without a retained
/// text slice from the first worker.
#[test]
fn a_stage_stopped_during_a_request_ends_without_the_answer() {
    let origin = table();
    for (dropped, retain) in [(false, false), (true, false), (false, true), (true, true)] {
        let meter = S3RequestMeter::default();
        let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
        let plan = prepare(&origin, &meter, FILES, BYTE_BUDGET).with_range_admission(&ranges);
        let host = Host::new(2);
        let mark = origin.mark();
        let (hold_reports, held) = mpsc::channel();
        origin.script(&path(1), Answer::HoldFor(LIMIT, hold_reports));
        let (send, parked) = mpsc::channel();
        let send = Mutex::new(send);
        let read_first = Meeting::default();
        let token = ReadCancellation::default();
        let (stage, log) = stage(&host, 2, mint(&plan, 1), &token, move |at, tile, token| {
            if at == 1 {
                // The client gives up after 30 seconds and asks again, so
                // send this when nothing else is left to wait for.
                read_first.wait(2);
                read(tile, token)?;
                panic!("the held tile ended");
            }
            let batches = read(tile, token)?;
            read_first.wait(2);
            let slice = retain.then(|| batches[0].record_batch().column(2).slice(1, 1));
            send.lock().unwrap().send((batches.len(), slice)).unwrap();
            until_cancelled(token);
            Ok(batches)
        });
        let mut stage = Box::pin(stage);
        dispatch(stage.as_mut());
        let (count, slice) = parked.recv_timeout(LIMIT).unwrap();
        assert_eq!(count, 1);
        let release = held.recv_timeout(LIMIT).unwrap();
        let requests_before_stop = origin.mark();
        let unanswered = meter.snapshot().range_get.unknown;
        let active = ranges.stats().active_requests;
        let charged = retained(&plan);
        assert_eq!(charged.0, 1);
        assert!(charged.1 > 0);
        if dropped {
            drop(stage);
            assert!(token.is_cancelled());
            until("the workers are idle", || host.workers.available() == 2);
        } else {
            token.cancel();
            let error = block_on(stage).err();
            assert!(matches!(
                error,
                Some(StageError::Worker(WorkerError::Cancelled))
            ));
        }
        assert_eq!(active, 1);
        if let Some(slice) = slice {
            // Both workers and all range permits are available before the
            // reply, but even a single string keeps the whole batch charged.
            until("the workers are idle", || host.workers.available() == 2);
            assert_ranges_returned(&ranges, 8);
            assert_eq!(retained(&plan), charged);
            let labels = slice.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(labels.iter().collect::<Vec<_>>(), [Some("0:3")]);
            drop(slice);
        }
        assert_all_returned(&host, 2, &plan, &ranges, 8);
        let attempts = meter.snapshot().range_get;
        assert_eq!(attempts.unknown, unanswered + 1);
        assert_eq!(attempts.in_flight, 0);
        // Nobody is left who could use the answer.
        let _ = release.send(());
        assert_eq!(
            origin.mark(),
            requests_before_stop,
            "a request followed the stop"
        );
        assert_eq!(begun(&log), [0, 1]);
        assert_eq!(files_read(&origin, mark), paths(0..2));
        assert_reads_again(&host, 2, &plan, &ranges, 8);
    }
}

/// Every worker has read one tile to its end, and has not taken the next.
#[test]
fn a_stage_cancelled_between_tiles_begins_no_other() {
    let origin = table();
    for width in [1, 3] {
        let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
        let plan = roomy(&origin).with_range_admission(&ranges);
        let host = Host::new(width);
        let mark = origin.mark();
        let (send, parked) = mpsc::channel();
        let send = Mutex::new(send);
        let token = ReadCancellation::default();
        let (stage, log) = stage(
            &host,
            width,
            mint(&plan, 1),
            &token,
            move |_, tile, token| {
                let batches = read(tile, token)?;
                send.lock().unwrap().send(()).unwrap();
                until_cancelled(token);
                Ok(batches)
            },
        );
        let mut stage = pin!(stage);
        dispatch(stage.as_mut());
        for _ in 0..width {
            parked.recv_timeout(LIMIT).unwrap();
        }
        let requests_before_stop = origin.mark();
        token.cancel();
        let error = block_on(stage).err();
        assert!(matches!(
            error,
            Some(StageError::Worker(WorkerError::Cancelled))
        ));
        assert_all_returned(&host, width, &plan, &ranges, 8);
        assert_eq!(
            origin.mark(),
            requests_before_stop,
            "a request followed the stop"
        );
        assert_eq!(begun(&log), (0..width).collect::<Vec<_>>());
        assert_eq!(files_read(&origin, mark), paths(0..width));
        assert_reads_again(&host, width, &plan, &ranges, 8);
    }
}

/// The test holds one of two range slots while three tiles want one. The
/// tiles share the other slot, then both, and all of them end.
#[test]
fn a_stage_waits_for_range_slots_and_goes_on() {
    let origin = table();
    let ranges = RangeAdmission::new(2, 1 << 20).unwrap();
    let plan = roomy(&origin).with_range_admission(&ranges);
    let host = Host::new(3);
    let mark = origin.mark();
    let (hold_reports, held) = mpsc::channel();
    for file in 0..3 {
        origin.script(&path(file), Answer::HoldFor(LIMIT, hold_reports.clone()));
    }
    let range_slot = block_on(ranges.acquire(1)).unwrap();
    let apart = Meeting::default();
    let token = ReadCancellation::default();
    let (stage, _) = stage(&host, 3, mint(&plan, 1), &token, move |at, tile, token| {
        if at < 3 {
            apart.wait(3);
        }
        read(tile, token)
    });
    let mut stage = pin!(stage);
    dispatch(stage.as_mut());
    let first = held.recv_timeout(LIMIT).unwrap();
    drop(range_slot);
    // The second request goes out while the first is still open, and the
    // third when one of them has ended.
    let second = held.recv_timeout(LIMIT).unwrap();
    assert_eq!(ranges.stats().active_requests, 2);
    let _ = first.send(());
    let third = held.recv_timeout(LIMIT).unwrap();
    let _ = second.send(());
    let _ = third.send(());
    let parts = block_on(stage).unwrap();
    assert_eq!(sorted(rows_of(&parts.concat())), visible());
    drop(parts);
    let stats = ranges.stats();
    assert_eq!(stats.peak_requests, 2);
    assert_eq!(
        usize::try_from(stats.admitted).unwrap(),
        1 + origin.since(mark).len()
    );
    assert_all_returned(&host, 3, &plan, &ranges, 2);
}

/// The byte limit admits the largest range alone. Its owner may not starve,
/// and no two ranges may exceed the limit together.
#[test]
fn a_stage_waits_for_range_bytes_and_goes_on() {
    let origin = table();
    let plan = roomy(&origin);
    let mark = origin.mark();
    for tile in mint(&plan, 1) {
        read(tile, &ReadCancellation::default()).unwrap();
    }
    let length = |call: &crate::reuse::test_origin::Served| {
        let (start, end) = call.byte_range.unwrap();
        usize::try_from(end.unwrap() - start + 1).unwrap()
    };
    let serial = origin.since(mark);
    let largest = serial.iter().map(length).max().unwrap();
    let ranges = RangeAdmission::new(8, largest).unwrap();
    drop(plan);
    let plan = roomy(&origin).with_range_admission(&ranges);
    let host = Host::new(3);
    let mark = origin.mark();
    let (hold_reports, held) = mpsc::channel();
    for file in 0..3 {
        origin.script(&path(file), Answer::HoldFor(LIMIT, hold_reports.clone()));
    }
    let token = ReadCancellation::default();
    let (stage, _) = stage(&host, 3, mint(&plan, 1), &token, |_, tile, token| {
        read(tile, token)
    });
    let mut stage = pin!(stage);
    dispatch(stage.as_mut());
    for _ in 0..3 {
        let release = held.recv_timeout(LIMIT).unwrap();
        assert!(ranges.stats().active_bytes <= largest);
        let _ = release.send(());
    }
    let parts = block_on(stage).unwrap();
    assert_eq!(sorted(rows_of(&parts.concat())), visible());
    drop(parts);
    let stats = ranges.stats();
    assert_eq!(stats.peak_bytes, largest);
    assert_eq!(
        usize::try_from(stats.admitted).unwrap(),
        origin.since(mark).len()
    );
    assert_eq!(origin.since(mark).len(), serial.len());
    assert_all_returned(&host, 3, &plan, &ranges, 8);
}

/// A limit that no wait can satisfy refuses instead of hanging.
#[test]
fn a_stage_refuses_what_can_never_fit() {
    let origin = table();
    let host = Host::new(2);

    let ranges = RangeAdmission::new(1, 1).unwrap();
    let plan = roomy(&origin).with_range_admission(&ranges);
    let mark = origin.mark();
    let token = ReadCancellation::default();
    let (refused, _) = stage(&host, 2, mint(&plan, 1), &token, |_, tile, token| {
        read(tile, token)
    });
    let error = block_on(refused).err();
    assert!(matches!(
        error,
        Some(StageError::Work(VisibleReadError::Storage(StorageError::Config(detail))))
            if detail.contains("parent byte limit")
    ));
    assert_eq!(origin.mark(), mark);
    assert_eq!(ranges.stats().admitted, 0);
    assert_all_returned(&host, 2, &plan, &ranges, 1);

    // One batch slot, held by tile 0. Tile 1 is refused before it reads.
    let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
    let plan =
        prepare(&origin, &S3RequestMeter::default(), 1, BYTE_BUDGET).with_range_admission(&ranges);
    let mark = origin.mark();
    let token = ReadCancellation::default();
    let rendezvous = Meeting::default();
    let (refused, log) = stage(&host, 2, mint(&plan, 1), &token, move |at, tile, token| {
        if at == 1 {
            rendezvous.wait(2);
            return read(tile, token);
        }
        let mut stream = tile.open(token.clone())?;
        let batch = stream.next_batch()?.unwrap();
        rendezvous.wait(2);
        until_cancelled(token);
        Ok(vec![batch])
    });
    let error = block_on(refused).err();
    assert!(matches!(
        error,
        Some(StageError::Work(VisibleReadError::Resource(
            RetainedBatchError::LimitExceeded {
                max_batches: 1,
                retained_batches: 1,
                ..
            }
        )))
    ));
    assert_eq!(begun(&log), [0, 1]);
    assert_eq!(files_read(&origin, mark), paths(0..1));
    assert_all_returned(&host, 2, &plan, &ranges, 8);
}

/// Work that copies its rows and drops each batch needs one batch a worker,
/// not one a tile. The bytes admit three of the largest batch.
#[test]
fn a_stage_that_lets_go_of_its_batches_stays_within_the_output_limit() {
    let origin = table();
    let largest = {
        let plan = roomy(&origin);
        let sizes = mint(&plan, 1).into_iter().map(|tile| {
            let mut stream = tile.open(ReadCancellation::default()).unwrap();
            let batch = stream.next_batch().unwrap();
            let bytes = stream.stats().retained_bytes;
            drop(batch);
            bytes
        });
        sizes.max().unwrap()
    };
    let ranges = RangeAdmission::new(8, 1 << 20).unwrap();
    let plan =
        prepare(&origin, &S3RequestMeter::default(), 3, 3 * largest).with_range_admission(&ranges);
    let host = Host::new(3);
    let full = Meeting::default();
    let token = ReadCancellation::default();
    let (stage, _) = stage(&host, 3, mint(&plan, 1), &token, move |at, tile, token| {
        let mut stream = tile.open(token.clone())?;
        let mut rows = Vec::new();
        while let Some(batch) = stream.next_batch()? {
            if at < 3 {
                // All three slots are taken here, and more tiles wait.
                full.wait(3);
            }
            rows.extend(rows_of(&[batch]));
        }
        Ok((rows, stream.stats().peak_retained_bytes))
    });
    let parts = block_on(stage).unwrap();
    let peak = parts.iter().map(|part| part.1).max().unwrap();
    assert!(peak > largest && peak <= 3 * largest, "{peak} {largest}");
    let rows = parts.into_iter().flat_map(|part| part.0);
    assert_eq!(sorted(rows.collect()), visible());
    assert_all_returned(&host, 3, &plan, &ranges, 8);
}
