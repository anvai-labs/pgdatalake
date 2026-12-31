//! Bounded Parquet file-open waves over a cursor's already-admitted inventory,
//! and the footer read every Parquet open shares.

use std::collections::VecDeque;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{FuturesUnordered, StreamExt};
use parquet::file::{metadata::FooterTail, FOOTER_SIZE};

use crate::read_profile::{self, ParquetRangePath};
use crate::storage::{ObjectMetadata, StorageError, StorageIo};
use crate::visit_order::VisitOrder;

pub const PG_DATALAKE_FILE_OPEN_MAX: usize = 32;
const MAX_FOOTER_BYTES: usize = 256 * 1024;
const LOOKAHEAD_TIMEOUT: Duration = Duration::from_millis(150);
const LOOKAHEAD_GRACE: Duration = Duration::from_millis(25);

/// A read-ahead is dropped, by design, when it outlives the timeout, and
/// again when it is still running `grace` after the demanded file's footer
/// arrived. Tests that account for a wave's reads stretch both: they share a
/// machine, and a read-ahead dropped for being slow would read as a failed
/// accounting. The values are the process's, like the footer slots, so those
/// tests take turns.
fn lookahead_windows() -> (Duration, Duration) {
    #[cfg(test)]
    if let Some(windows) = test_lookahead_windows() {
        return windows;
    }
    (LOOKAHEAD_TIMEOUT, LOOKAHEAD_GRACE)
}

#[cfg(test)]
static TEST_LOOKAHEAD_WINDOWS_MS: AtomicU64 = AtomicU64::new(0);

/// Stretch both intervals for as long as it lives.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) struct LookaheadWindows(u64);

#[cfg(test)]
pub(crate) fn test_lookahead_windows() -> Option<(Duration, Duration)> {
    let packed = TEST_LOOKAHEAD_WINDOWS_MS.load(Relaxed);
    (packed != 0).then(|| {
        (
            Duration::from_millis(packed >> 32),
            Duration::from_millis(packed & 0xffff_ffff),
        )
    })
}

/// Stretches the read-ahead intervals for as long as it lives.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn test_lookahead_timeout(timeout_ms: u64, grace_ms: u64) -> LookaheadWindows {
    LookaheadWindows(TEST_LOOKAHEAD_WINDOWS_MS.swap((timeout_ms << 32) | grace_ms, Relaxed))
}

#[cfg(all(test, feature = "host-integration"))]
impl Drop for LookaheadWindows {
    fn drop(&mut self) {
        TEST_LOOKAHEAD_WINDOWS_MS.store(self.0, Relaxed);
    }
}

/// Whether a scan trusts the manifest's `file_size_in_bytes` (spec 23 §5):
/// its Parquet opens then send no HEAD. Set by `lakehouse.skip_file_head`
/// and read once, when a scan's plan is prepared. The initial value is the
/// GUC's default, `on` (spec 23 §9). A host that defines the setting runs
/// its assign hook with the boot value as it does, so under PostgreSQL this
/// value is replaced before the first scan, whatever a session sets or never
/// sets. It is what the crate starts from when no host does: its own tests,
/// and a reader that embeds it without PostgreSQL.
static SKIP_FILE_HEAD: AtomicBool = AtomicBool::new(true);

#[cfg(feature = "host-integration")]
pub(crate) fn set_skip_file_head(enabled: bool) {
    SKIP_FILE_HEAD.store(enabled, Relaxed);
}

pub(crate) fn skip_file_head() -> bool {
    forced_skip_file_head().unwrap_or_else(|| SKIP_FILE_HEAD.load(Relaxed))
}

#[cfg(test)]
thread_local! {
    static TEST_SKIP_FILE_HEAD: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

/// Tests share one process and run in parallel, so a test forces the setting
/// on its own thread and never writes the process-wide value.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) fn test_skip_file_head(enabled: bool) -> SkipFileHeadOverride {
    let previous = TEST_SKIP_FILE_HEAD.with(|forced| forced.replace(Some(enabled)));
    SkipFileHeadOverride(previous)
}

/// Restores the forcing that `test_skip_file_head` replaced.
#[cfg(all(test, feature = "host-integration"))]
pub(crate) struct SkipFileHeadOverride(Option<bool>);

#[cfg(all(test, feature = "host-integration"))]
impl Drop for SkipFileHeadOverride {
    fn drop(&mut self) {
        TEST_SKIP_FILE_HEAD.with(|forced| forced.set(self.0));
    }
}

#[cfg(test)]
fn forced_skip_file_head() -> Option<bool> {
    TEST_SKIP_FILE_HEAD.with(std::cell::Cell::get)
}

#[cfg(not(test))]
fn forced_skip_file_head() -> Option<bool> {
    None
}

// Retained encoded metadata and in-flight reservations share one process
// limit. A cursor never waits for a lease held by another cursor.
static FOOTER_SLOTS: AtomicUsize = AtomicUsize::new(0);
const BASE_PROCESS_FOOTER_SLOTS: usize = 8;

pub(crate) struct FooterSlot;

impl FooterSlot {
    fn claim(wave_width: usize) -> Option<Self> {
        FOOTER_SLOTS
            .try_update(Relaxed, Relaxed, |in_use| {
                (in_use < BASE_PROCESS_FOOTER_SLOTS.max(wave_width)).then_some(in_use + 1)
            })
            .ok()
            .map(|_| Self)
    }
}

impl Drop for FooterSlot {
    fn drop(&mut self) {
        FOOTER_SLOTS.fetch_sub(1, Relaxed);
    }
}

/// One Parquet footer: the length its object was read at and the bytes the
/// metadata parser consumes, the metadata followed by the tail.
#[derive(Clone)]
pub(crate) struct ParquetFooter {
    pub(crate) file_len: u64,
    /// Data immediately before metadata, only when the suffix already covered it.
    pub(crate) prefix: Bytes,
    pub(crate) bytes: Bytes,
}

/// The footer of one file a wave read ahead, with the handle that read it.
pub(crate) struct PreparedFooter {
    pub(crate) io: StorageIo,
    pub(crate) key: String,
    pub(crate) footer: ParquetFooter,
    pub(crate) slot: FooterSlot,
}

/// File-open observations for one cursor, including work done on rescans.
/// Counts describe admitted work and consumed results. Provider request and
/// byte accounting remains in the storage counters.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct FileOpenStats {
    pub waves: u64,
    pub peak_wave_files: u64,
    pub lookahead_started: u64,
    pub lookahead_reused: u64,
    pub lookahead_deferred: u64,
    pub lookahead_discarded: u64,
    pub lookahead_buffered: u64,
}

/// Where a read may take footers ahead of need. The queue knows positions of
/// the visit order, not tasks.
pub(crate) struct Lookahead<'a> {
    pub(crate) queue: &'a mut FileOpenQueue,
    pub(crate) position: usize,
    pub(crate) end: usize,
    pub(crate) order: Option<&'a VisitOrder>,
}

pub(crate) struct FileOpenQueue {
    width: usize,
    ahead: VecDeque<(usize, PreparedFooter)>,
    next_wave_start: usize,
    stats: FileOpenStats,
}

impl FileOpenQueue {
    pub(crate) fn new(width: usize) -> Self {
        Self {
            width: width.clamp(1, PG_DATALAKE_FILE_OPEN_MAX),
            ahead: VecDeque::new(),
            next_wave_start: 0,
            stats: FileOpenStats::default(),
        }
    }

    pub(crate) fn requested(
        &self,
        first: usize,
        end: usize,
        compatible: impl Fn(usize) -> bool,
    ) -> usize {
        if first < self.next_wave_start || !self.ahead.is_empty() {
            return 1;
        }
        let width = end.saturating_sub(first).clamp(1, self.width);
        1 + (1..width)
            .take_while(|&offset| compatible(first + offset))
            .count()
    }

    pub(crate) fn stats(&self) -> FileOpenStats {
        FileOpenStats {
            lookahead_buffered: self.ahead.len() as u64,
            ..self.stats
        }
    }

    pub(crate) fn reset(&mut self) {
        let ended = std::mem::take(&mut self.ahead);
        self.stats.lookahead_discarded += ended.len() as u64;
        self.next_wave_start = 0;
        // A footer can hold the last clone of its handle, whose end does
        // real work: let it go only once the queue is empty.
        drop(ended);
    }

    pub(crate) fn take(
        &mut self,
        first: usize,
        end: usize,
        compatible_footer: impl Fn(usize) -> bool,
        resolve: impl Fn(usize) -> Result<(StorageIo, String), StorageError>,
    ) -> Result<Option<PreparedFooter>, StorageError> {
        if let Some((index, _)) = self.ahead.front() {
            if *index == first {
                self.stats.lookahead_reused += 1;
                return Ok(self.ahead.pop_front().map(|(_, footer)| footer));
            }
            // A deferred file can leave a hole before a successful lookahead.
            if *index > first {
                return Ok(None);
            }
            self.reset();
        }

        let width = self.requested(first, end, compatible_footer);
        if width < 2 {
            return Ok(None);
        }
        let Some(demand_slot) = FooterSlot::claim(width) else {
            return Ok(None);
        };
        let mut lookahead = Vec::new();
        for index in first + 1..first + width {
            let Some(slot) = FooterSlot::claim(width) else {
                break;
            };
            let Ok((io, key)) = resolve(index) else { break };
            lookahead.push((index, slot, io, key));
        }
        if lookahead.is_empty() {
            return Ok(None);
        }

        let (io, key) = resolve(first)?;
        let windows = lookahead_windows();
        let count = lookahead.len() as u64;
        self.stats.waves += 1;
        self.stats.lookahead_started += count;
        self.stats.peak_wave_files = self.stats.peak_wave_files.max(count + 1);
        self.next_wave_start = first + 1 + lookahead.len();
        let result = io.read(async {
            let mut current = std::pin::pin!(load_footer(demand_slot, io.clone(), key));
            let mut pending: FuturesUnordered<_> = lookahead
                .into_iter()
                .map(|(index, slot, io, key)| async move {
                    let footer = tokio::time::timeout(windows.0, load_footer(slot, io, key))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .flatten();
                    (index, footer)
                })
                .collect();
            let mut completed = Vec::new();
            let current = loop {
                tokio::select! {
                    result = &mut current => break result?,
                    Some(result) = pending.next() => completed.push(result),
                }
            };
            // A straggler may finish shortly after the demanded file. Keep it
            // only within this grace interval, then drop all outstanding I/O.
            let _ = tokio::time::timeout(windows.1, async {
                while let Some(result) = pending.next().await {
                    completed.push(result);
                }
            })
            .await;
            completed.sort_unstable_by_key(|(index, _)| *index);
            Ok((current, completed))
        });
        let (current, other) = match result {
            Ok(result) => result,
            Err(error) => {
                self.stats.lookahead_discarded += count;
                return Err(error);
            }
        };
        self.ahead.extend(
            other
                .into_iter()
                .filter_map(|(index, footer)| footer.map(|footer| (index, footer))),
        );
        self.stats.lookahead_deferred += count - self.ahead.len() as u64;
        Ok(current)
    }
}

async fn load_footer(
    slot: FooterSlot,
    io: StorageIo,
    key: String,
) -> Result<Option<PreparedFooter>, StorageError> {
    // These ranges use the handle this open was given: its own, or a clone
    // of the scan's one handle inside a statement that shares. They are kept
    // by the cursor for its own opener and never inserted into the block
    // cache.
    let footer = read_footer(
        &io,
        &key,
        io.declared_len(),
        Some(MAX_FOOTER_BYTES as u64),
        FooterFetch::Direct,
        io.read_window_growth.prefetch_footer(io.continued_file),
    )
    .await?;
    Ok(footer.map(|footer| PreparedFooter {
        io,
        key,
        footer,
        slot,
    }))
}

/// How a footer's ranges reach the store.
#[derive(Clone, Copy)]
pub(crate) enum FooterFetch<'a> {
    /// Through the handle and never the block cache: a wave keeps what it
    /// reads for its own opener.
    Direct,
    /// Through the block cache, as the builder's own footer reads are, so a
    /// statement that opens the file again is served what it already read.
    Cached(&'a crate::cache::BlockCache),
}

/// Speculative suffix tail size for single-GET Parquet footer reads on
/// continued multi-file scans of large objects.
pub(crate) const FOOTER_PREFETCH_BYTES: u64 = 16 * 1024;
/// Minimum declared file length before issuing a speculative suffix tail read
/// so small objects do not over-fetch data pages alongside their footer.
pub(crate) const FOOTER_PREFETCH_MIN_FILE_LEN: u64 = 128 * 1024;

/// Read the Parquet footer of `key`.
///
/// The object's length is the manifest's `declared_len` (spec 23 §5) or,
/// without one, a HEAD's. With a declared length the tail is read at once
/// and every response the store gives must name that length: a different
/// object size is an error that names the manifest, and no HEAD follows. A
/// range the cache served made no request, so there is nothing to check.
///
/// When `prefetch_tail` is true and `declared_len` is at least
/// `FOOTER_PREFETCH_MIN_FILE_LEN`, the initial range fetches
/// up to `FOOTER_PREFETCH_BYTES` within the range grant so ordinary footers land in
/// one GET; oversized metadata fetches only the missing prefix with zero
/// duplicate bytes.
///
/// `Ok(None)` leaves the footer to the demanding open: the object carries
/// no footer this reader opens, or the metadata exceeds `max_metadata_len`.
pub(crate) async fn read_footer(
    io: &StorageIo,
    key: &str,
    declared_len: Option<u64>,
    max_metadata_len: Option<u64>,
    fetch: FooterFetch<'_>,
    prefetch_tail: bool,
) -> Result<Option<ParquetFooter>, StorageError> {
    let range = move |start: u64, len: u64| async move {
        match fetch {
            FooterFetch::Direct => io
                .get_range_with_meta_async(key, start, len)
                .await
                .map(|(bytes, meta)| (bytes, Some(meta))),
            FooterFetch::Cached(cache) => {
                cache
                    .get_range_with_meta_async(io, "", key, start, len)
                    .await
            }
        }
    };
    let use_prefetch =
        prefetch_tail && declared_len.is_some_and(|len| len >= FOOTER_PREFETCH_MIN_FILE_LEN);
    let tail_len = if use_prefetch {
        FOOTER_PREFETCH_BYTES
            .min(io.range_ceiling())
            .max(FOOTER_SIZE as u64)
    } else {
        FOOTER_SIZE as u64
    };
    let (file_len, tail) = if let Some(len) = declared_len {
        let tail_offset = len.checked_sub(tail_len).ok_or_else(|| {
            StorageError::Decode(format!(
                "parquet: manifest length {len} for {key} is shorter than a footer"
            ))
        })?;
        let (tail, object) = range(tail_offset, tail_len).await?;
        let tail = confirm_len(tail, object, Some(len), key)?;
        (len, footer_range(tail, tail_len)?)
    } else {
        let file_len = io.stat_len_async(key).await?;
        let Some(tail_offset) = file_len.checked_sub(tail_len) else {
            return Ok(None);
        };
        let (tail, _) = range(tail_offset, tail_len).await?;
        (file_len, footer_range(tail, tail_len)?)
    };
    let tail_offset = file_len - tail_len;
    let header_bytes = &tail[tail.len() - FOOTER_SIZE..];
    let Ok(header) = FooterTail::try_from(header_bytes) else {
        return Ok(None);
    };
    let metadata_len = header.metadata_length();
    if metadata_len == 0
        || header.is_encrypted_footer()
        || max_metadata_len.is_some_and(|max| metadata_len as u64 > max)
    {
        return Ok(None);
    }
    let Some(footer_offset) = (file_len - FOOTER_SIZE as u64).checked_sub(metadata_len as u64)
    else {
        return Ok(None);
    };
    let footer_total = metadata_len + FOOTER_SIZE;
    if footer_total <= tail.len() {
        let start = tail.len() - footer_total;
        let mut bytes = Bytes::from(tail.into_boxed_slice());
        return Ok(Some(ParquetFooter {
            file_len,
            prefix: bytes.split_to(start),
            bytes,
        }));
    }
    let missing_len = tail_offset - footer_offset;
    let (prefix, object) = range(footer_offset, missing_len).await?;
    let prefix = footer_range(confirm_len(prefix, object, declared_len, key)?, missing_len)?;
    let mut footer = Vec::with_capacity(footer_total);
    footer.extend_from_slice(&prefix);
    footer.extend_from_slice(&tail);
    Ok(Some(ParquetFooter {
        file_len,
        prefix: Bytes::new(),
        bytes: Bytes::from(footer),
    }))
}

/// A range the store answered must name the declared length when there is
/// one (spec 23 §5): a different object size names the manifest. A range no
/// store answered passes as it is.
fn confirm_len(
    bytes: Vec<u8>,
    object: Option<ObjectMetadata>,
    declared_len: Option<u64>,
    key: &str,
) -> Result<Vec<u8>, StorageError> {
    if let (Some(len), Some(object)) = (declared_len, object) {
        if object.size != len {
            return Err(StorageError::Decode(format!(
                "parquet: object size {} differs from the manifest's {len} ({key})",
                object.size
            )));
        }
    }
    Ok(bytes)
}

/// A footer range as the store delivered it must be the range that was
/// asked for.
fn footer_range(bytes: Vec<u8>, len: u64) -> Result<Vec<u8>, StorageError> {
    if bytes.len() as u64 != len {
        return Err(StorageError::Decode("short Parquet object range".into()));
    }
    read_profile::add_parquet_range(ParquetRangePath::Footer, len);
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::BlockCache;
    use arrow::array::{ArrayRef, Int64Array};
    use arrow::record_batch::RecordBatch;
    use object_store::local::LocalFileSystem;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    #[test]
    fn footer_lookahead_stops_at_an_incompatible_file() {
        let mut queue = FileOpenQueue::new(3);
        assert_eq!(queue.requested(0, 3, |next| next != 1), 1);
        assert_eq!(queue.requested(0, 3, |next| next != 2), 2);
        let footer = queue
            .take(
                0,
                3,
                |next| next != 1,
                |_| panic!("opened across a codec boundary"),
            )
            .unwrap();
        assert!(footer.is_none());
        assert_eq!(queue.stats().lookahead_started, 0);
    }

    /// The footers read ahead can hold the last clone of their handles. A
    /// panic as one ends must not leave the old position for the next scan.
    #[cfg(feature = "host-integration")]
    #[test]
    fn a_panic_while_rewinding_leaves_an_empty_lookahead() {
        let dir = tempfile::tempdir().unwrap();
        let mut queue = FileOpenQueue::new(3);
        FOOTER_SLOTS.fetch_add(1, Relaxed);
        queue.next_wave_start = 2;
        queue.ahead.push_back((
            1,
            PreparedFooter {
                io: StorageIo::test_remote_handle(
                    Box::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap()),
                    "remote:test-rewind-panic",
                ),
                key: "data.parquet".into(),
                footer: ParquetFooter {
                    file_len: 0,
                    prefix: Bytes::new(),
                    bytes: Bytes::new(),
                },
                slot: FooterSlot,
            },
        ));
        crate::test_fault::arm("read handle end");
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| queue.reset()));
        assert!(ended.is_err() && crate::test_fault::fired());
        assert!(queue.ahead.is_empty());
        assert_eq!(queue.next_wave_start, 0);
        assert_eq!(queue.stats().lookahead_discarded, 1);
    }

    /// A `file://` store that counts its HEADs. In `object_store` 0.14 a
    /// HEAD is `get_opts` asking for the headers only.
    #[derive(Debug)]
    struct HeadCounting(LocalFileSystem, Arc<AtomicU64>);

    impl std::fmt::Display for HeadCounting {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HeadCounting({})", self.0)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for HeadCounting {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.0.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
            self.0.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.0.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.0.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    struct LocalParquet {
        _dir: tempfile::TempDir,
        io: StorageIo,
        heads: Arc<AtomicU64>,
        len: u64,
    }

    fn parquet_bytes(rows: usize) -> Vec<u8> {
        let id = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows).unwrap(),
        )) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id)]).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    /// One Parquet object under a `file://` root whose HEADs are counted.
    fn local_parquet(rows: usize) -> LocalParquet {
        let bytes = parquet_bytes(rows);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("data.parquet"), &bytes).unwrap();
        let heads = Arc::new(AtomicU64::new(0));
        let store = HeadCounting(
            LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            heads.clone(),
        );
        let io = StorageIo::test_handle(Box::new(store), "test-declared");
        LocalParquet {
            _dir: dir,
            io,
            heads,
            len: bytes.len() as u64,
        }
    }

    fn rows_of(footer: &ParquetFooter) -> i64 {
        let mut reader = parquet::file::metadata::ParquetMetaDataReader::new();
        reader
            .try_parse_sized(&footer.bytes, footer.file_len)
            .unwrap();
        reader.finish().unwrap().file_metadata().num_rows()
    }

    /// Spec 23 §5 on a `file://` store: a declared length opens the footer
    /// with its two ranges and no HEAD, through the cache or around it, and a
    /// range the cache serves brings no second request. Without a declared
    /// length the HEAD is sent. A declared length that is not the object's is
    /// refused after the one range that revealed it.
    #[test]
    fn declared_footer_read_sends_no_head_on_a_file_store() {
        let file = local_parquet(64);
        let cache = Box::leak(Box::new(BlockCache::new(1 << 20)));
        let io = file.io.clone().with_declared_len(file.len);
        for fetch in [
            FooterFetch::Cached(cache),
            FooterFetch::Direct,
            FooterFetch::Cached(cache),
        ] {
            let footer = file
                .io
                .read(read_footer(
                    &io,
                    "data.parquet",
                    Some(file.len),
                    None,
                    fetch,
                    false,
                ))
                .unwrap()
                .expect("a Parquet footer");
            assert_eq!(footer.file_len, file.len);
            assert_eq!(rows_of(&footer), 64);
        }
        // two misses for the cached open, then two hits for its repeat
        assert_eq!(cache.counters(), (2, 2));
        assert_eq!(file.heads.load(Ordering::Relaxed), 0);

        let plain = file.io.clone();
        let footer = file
            .io
            .read(read_footer(
                &plain,
                "data.parquet",
                None,
                None,
                FooterFetch::Direct,
                false,
            ))
            .unwrap()
            .unwrap();
        assert_eq!(footer.file_len, file.len);
        assert_eq!(file.heads.load(Ordering::Relaxed), 1);

        for (declared, message) in [
            (file.len - 1, "differs from the manifest"),
            (file.len + 1, "differs from the manifest"),
            (4, "shorter than a footer"),
        ] {
            let io = file.io.clone().with_declared_len(declared);
            let error = file
                .io
                .read(read_footer(
                    &io,
                    "data.parquet",
                    Some(declared),
                    None,
                    FooterFetch::Direct,
                    false,
                ))
                .err()
                .expect("a wrong declared length is refused");
            assert!(
                matches!(&error, StorageError::Decode(reason) if reason.contains(message)),
                "{declared}: {error}"
            );
        }
        assert_eq!(
            file.heads.load(Ordering::Relaxed),
            1,
            "no HEAD follows a refusal"
        );
    }

    /// Spec 23 §5: every response the store gives must name the declared
    /// length, the metadata range's too. A tail that names it and a
    /// metadata range that names another length is the manifest error,
    /// on the second response.
    #[test]
    fn a_metadata_response_naming_another_length_is_the_manifest_error() {
        use crate::storage::{Location, S3Options};
        use std::time::Duration;
        use tiny_http::{Header, Method, Response, Server};

        let object = parquet_bytes(64);
        let len = object.len() as u64;
        let server = Server::http("127.0.0.1:0").unwrap();
        let io = StorageIo::open_bound_s3(
            &Location::S3 {
                bucket: "fixture".into(),
                key: "data.parquet".into(),
            },
            &S3Options {
                endpoint: Some(format!("http://{}", server.server_addr())),
                region: Some("us-east-1".into()),
                access_key_id: Some("test-key".into()),
                secret_access_key: Some("test-secret".into()),
                path_style: true,
            },
        )
        .unwrap();
        let responder = std::thread::spawn(move || {
            // the tail names the object's true length, the metadata another
            for named in [len, len + 5] {
                let request = server
                    .recv_timeout(Duration::from_secs(4))
                    .unwrap()
                    .unwrap();
                assert_eq!(request.method(), &Method::Get);
                let range = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Range"))
                    .unwrap()
                    .value
                    .as_str()
                    .strip_prefix("bytes=")
                    .unwrap();
                let (start, end) = range.split_once('-').unwrap();
                let (start, end) = (
                    start.parse::<usize>().unwrap(),
                    end.parse::<usize>().unwrap(),
                );
                assert!(end < object.len());
                let mut reply =
                    Response::from_data(object[start..=end].to_vec()).with_status_code(206);
                reply.add_header(
                    Header::from_bytes("Content-Range", format!("bytes {start}-{end}/{named}"))
                        .unwrap(),
                );
                reply.add_header(Header::from_bytes("ETag", "\"fixture\"").unwrap());
                reply.add_header(
                    Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT").unwrap(),
                );
                request.respond(reply).unwrap();
            }
            assert!(server
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .is_none());
        });
        let io = io.with_declared_len(len);
        let result = io.read(read_footer(
            &io,
            "data.parquet",
            Some(len),
            None,
            FooterFetch::Direct,
            false,
        ));
        let error = result.err().expect("a second length is refused");
        assert!(
            matches!(&error, StorageError::Decode(message) if message == &format!(
                "parquet: object size {} differs from the manifest's {len} (data.parquet)",
                len + 5
            )),
            "{error}"
        );
        responder.join().unwrap();
    }

    /// A wave's own read caps the metadata it retains; a demanded open has
    /// no cap, as the builder's footer read had none.
    #[test]
    fn footer_read_caps_metadata_only_when_asked() {
        let file = local_parquet(64);
        let io = file.io.clone().with_declared_len(file.len);
        let footer = file
            .io
            .read(read_footer(
                &io,
                "data.parquet",
                Some(file.len),
                Some(16),
                FooterFetch::Direct,
                false,
            ))
            .unwrap();
        assert!(footer.is_none());
        assert_eq!(file.heads.load(Ordering::Relaxed), 0);
    }

    fn assert_oversized_metadata_takes_prefix_and_tail(dir: &std::path::Path, io: &StorageIo) {
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        // 3. Large object whose Thrift metadata exceeds FOOTER_PREFETCH_BYTES
        //    (many columns): fetches exact non-overlapping prefix + tail (2 GETs).
        let ncols = 250usize;
        let col_vals = Arc::new(Int64Array::from_iter_values(0..128_i64)) as ArrayRef;
        let wide_cols: Vec<(String, ArrayRef)> = (0..ncols)
            .map(|i| (format!("wide_column_name_{i:04}"), col_vals.clone()))
            .collect();
        let wide_batch = RecordBatch::try_from_iter(wide_cols).unwrap();
        let wide_props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let mut wide_writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), wide_batch.schema(), Some(wide_props))
                .unwrap();
        wide_writer.write(&wide_batch).unwrap();
        let wide_bytes = wide_writer.into_inner().unwrap();
        let wide_len = wide_bytes.len() as u64;
        let wide_tail =
            FooterTail::try_from(&wide_bytes[wide_bytes.len() - FOOTER_SIZE..]).unwrap();
        assert!(wide_len >= FOOTER_PREFETCH_MIN_FILE_LEN);
        assert!(wide_tail.metadata_length() as u64 + FOOTER_SIZE as u64 > FOOTER_PREFETCH_BYTES);

        std::fs::write(dir.join("wide.parquet"), &wide_bytes).unwrap();
        let wide_io = io.clone().with_declared_len(wide_len);
        let wide_cache = Box::leak(Box::new(BlockCache::new(1 << 20)));
        let wide_footer = wide_io
            .read(read_footer(
                &wide_io,
                "wide.parquet",
                Some(wide_len),
                None,
                FooterFetch::Cached(wide_cache),
                true,
            ))
            .unwrap()
            .expect("oversized metadata footer");
        assert_eq!(rows_of(&wide_footer), 128);
        assert_eq!(wide_cache.counters(), (0, 2));
        assert_eq!(
            wide_footer.bytes.len(),
            wide_tail.metadata_length() + FOOTER_SIZE
        );
    }

    /// Gap 2a: speculative suffix tail reads land ordinary footers of large
    /// objects (>= 128 KiB) in ONE range GET, fall back to a non-overlapping
    /// prefix GET when metadata exceeds the 16 KiB tail, and keep small
    /// objects (< 128 KiB) on the exact 2-GET footer path.
    #[test]
    fn suffix_prefetch_reads_large_footer_in_one_get_and_splits_oversized_metadata() {
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        // 1. Large object (>= 128 KiB) with ordinary (< 16 KiB) footer: 1 GET.
        let rows = 32_768usize;
        let id = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows).unwrap(),
        )) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id)]).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let large_bytes = writer.into_inner().unwrap();
        assert!(large_bytes.len() as u64 >= FOOTER_PREFETCH_MIN_FILE_LEN);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("large.parquet"), &large_bytes).unwrap();
        let heads = Arc::new(AtomicU64::new(0));
        let store = HeadCounting(
            LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            heads.clone(),
        );
        let io = StorageIo::test_handle(Box::new(store), "test-suffix")
            .with_declared_len(large_bytes.len() as u64);
        let cache = Box::leak(Box::new(BlockCache::new(1 << 20)));
        let footer = io
            .read(read_footer(
                &io,
                "large.parquet",
                Some(large_bytes.len() as u64),
                None,
                FooterFetch::Cached(cache),
                true,
            ))
            .unwrap()
            .expect("single-GET suffix footer");
        assert_eq!(rows_of(&footer), i64::try_from(rows).unwrap());
        // Exactly ONE cache miss (1 GET) and ZERO HEADs.
        assert_eq!(cache.counters(), (0, 1));
        assert_eq!(heads.load(Ordering::Relaxed), 0);

        // A smaller parent still permits a usable suffix.
        let owner = crate::published_reader::RangeAdmission::new(1, 4096).unwrap();
        let bounded = io.clone().with_cancellation(
            crate::published_reader::ReadCancellation::default().with_range_admission(&owner),
        );
        let tail = bounded
            .read(read_footer(
                &bounded,
                "large.parquet",
                Some(large_bytes.len() as u64),
                None,
                FooterFetch::Direct,
                true,
            ))
            .unwrap()
            .unwrap();
        assert_eq!(rows_of(&tail), i64::try_from(rows).unwrap());
        assert_eq!(owner.stats().peak_bytes, 4096);
        assert_eq!(owner.stats().admitted, 1);

        // 2. Small object (< 128 KiB): stays on exact 2-GET footer path even
        //    when prefetch_tail is true (no data-page over-read).
        let small = local_parquet(64);
        assert!(small.len < FOOTER_PREFETCH_MIN_FILE_LEN);
        let small_cache = Box::leak(Box::new(BlockCache::new(1 << 20)));
        let small_io = small.io.clone().with_declared_len(small.len);
        let small_footer = small_io
            .read(read_footer(
                &small_io,
                "data.parquet",
                Some(small.len),
                None,
                FooterFetch::Cached(small_cache),
                true,
            ))
            .unwrap()
            .expect("small object footer");
        assert_eq!(rows_of(&small_footer), 64);
        assert_eq!(small_cache.counters(), (0, 2));

        assert_oversized_metadata_takes_prefix_and_tail(dir.path(), &io);
    }

    /// A local store that counts its HEADs and its GETs apart.
    #[derive(Debug)]
    struct GetCounting(LocalFileSystem, Arc<AtomicU64>, Arc<AtomicU64>);
    impl std::fmt::Display for GetCounting {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "GetCounting({})", self.0)
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for GetCounting {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.0.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.1.fetch_add(1, Ordering::Relaxed);
            } else {
                self.2.fetch_add(1, Ordering::Relaxed);
            }
            self.0.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            self.0.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.0.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// Finding 1 regression: `FileOpenQueue::take` -> `load_footer` uses the
    /// 1-GET suffix tail on continued large files when `io` is configured
    /// before queuing, and stays on the 2-GET path on file 1.
    #[test]
    fn file_open_queue_uses_single_get_suffix_footer_on_continued_file() {
        use crate::parquet::ReadWindowGrowth;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        let rows = 32_768usize;
        let id = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows).unwrap(),
        )) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id)]).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let len = bytes.len() as u64;
        assert!(len >= FOOTER_PREFETCH_MIN_FILE_LEN);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("f.parquet"), &bytes).unwrap();

        for (continued, expected_gets) in [(false, 4_u64), (true, 2_u64)] {
            let heads = Arc::new(AtomicU64::new(0));
            let gets = Arc::new(AtomicU64::new(0));
            let store = GetCounting(
                LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
                heads.clone(),
                gets.clone(),
            );
            let mut io = StorageIo::test_handle(Box::new(store), "test-queue-suffix")
                .with_declared_len(len)
                .with_read_window_growth(ReadWindowGrowth::Budgeted);
            io.continued_file = continued;
            let mut queue = FileOpenQueue::new(2);
            let first = queue
                .take(0, 2, |_| true, |_| Ok((io.clone(), "f.parquet".into())))
                .unwrap()
                .expect("queue prepared first footer");
            assert_eq!(rows_of(&first.footer), i64::try_from(rows).unwrap());
            let second = queue
                .take(
                    1,
                    2,
                    |_| true,
                    |_| panic!("second footer should come from wave"),
                )
                .unwrap()
                .expect("queue prepared second footer");
            assert_eq!(rows_of(&second.footer), i64::try_from(rows).unwrap());
            assert_eq!(heads.load(Ordering::Relaxed), 0);
            assert_eq!(
                gets.load(Ordering::Relaxed),
                expected_gets,
                "continued={continued}"
            );
        }
    }
}
