//! Bounded Parquet file-open waves over a cursor's already-admitted inventory,
//! and the footer read every Parquet open shares.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{FuturesUnordered, StreamExt};
use parquet::file::{metadata::FooterTail, FOOTER_SIZE};

use crate::read_profile::{self, ParquetRangePath};
use crate::storage::{ObjectMetadata, StorageError, StorageIo};

pub const PG_DATALAKE_FILE_OPEN_MAX: usize = 32;
const MAX_FOOTER_BYTES: usize = 256 * 1024;
const LOOKAHEAD_TIMEOUT: Duration = Duration::from_millis(150);
const LOOKAHEAD_GRACE: Duration = Duration::from_millis(25);

/// Whether a scan trusts the manifest's `file_size_in_bytes` (spec 23 §5):
/// its Parquet opens then send no HEAD. Set by `lakehouse.skip_file_head`
/// and read once, when a scan's plan is prepared.
static SKIP_FILE_HEAD: AtomicBool = AtomicBool::new(false);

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
#[cfg(test)]
pub(crate) fn test_skip_file_head(enabled: bool) -> SkipFileHeadOverride {
    let previous = TEST_SKIP_FILE_HEAD.with(|forced| forced.replace(Some(enabled)));
    SkipFileHeadOverride(previous)
}

/// Restores the forcing that `test_skip_file_head` replaced.
#[cfg(test)]
pub(crate) struct SkipFileHeadOverride(Option<bool>);

#[cfg(test)]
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

    pub(crate) fn requested(&self, first: usize, end: usize) -> usize {
        if first < self.next_wave_start || !self.ahead.is_empty() {
            return 1;
        }
        end.saturating_sub(first).clamp(1, self.width)
    }

    pub(crate) fn stats(&self) -> FileOpenStats {
        FileOpenStats {
            lookahead_buffered: self.ahead.len() as u64,
            ..self.stats
        }
    }

    pub(crate) fn reset(&mut self) {
        self.stats.lookahead_discarded += self.ahead.len() as u64;
        self.ahead.clear();
        self.next_wave_start = 0;
    }

    pub(crate) fn take(
        &mut self,
        first: usize,
        end: usize,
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

        let end = end.min(first.saturating_add(self.width));
        if first < self.next_wave_start || end.saturating_sub(first) < 2 {
            return Ok(None);
        }
        let Some(demand_slot) = FooterSlot::claim(end - first) else {
            return Ok(None);
        };
        let mut lookahead = Vec::new();
        for index in first + 1..end {
            let Some(slot) = FooterSlot::claim(end - first) else {
                break;
            };
            let Ok((io, key)) = resolve(index) else { break };
            lookahead.push((index, slot, io, key));
        }
        if lookahead.is_empty() {
            return Ok(None);
        }

        let (io, key) = resolve(first)?;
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
                    let footer =
                        tokio::time::timeout(LOOKAHEAD_TIMEOUT, load_footer(slot, io, key))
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
            let _ = tokio::time::timeout(LOOKAHEAD_GRACE, async {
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
    // These ranges use a fresh authorized handle. They are kept by the
    // cursor for its own opener and never inserted into the block cache.
    let footer = read_footer(
        &io,
        &key,
        io.declared_len(),
        Some(MAX_FOOTER_BYTES as u64),
        FooterFetch::Direct,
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

/// Read the Parquet footer of `key`.
///
/// The object's length is the manifest's `declared_len` (spec 23 §5) or,
/// without one, a HEAD's. With a declared length the tail is read at once
/// and every response the store gives must name that length: a different
/// object size is an error that names the manifest, and no HEAD follows. A
/// range the cache served made no request, so there is nothing to check.
///
/// `Ok(None)` leaves the footer to the demanding open: the object carries
/// no footer this reader opens, or the metadata exceeds `max_metadata_len`.
pub(crate) async fn read_footer(
    io: &StorageIo,
    key: &str,
    declared_len: Option<u64>,
    max_metadata_len: Option<u64>,
    fetch: FooterFetch<'_>,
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
    let tail_len = FOOTER_SIZE as u64;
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
    let Ok(header) = FooterTail::try_from(tail.as_slice()) else {
        return Ok(None);
    };
    let metadata_len = header.metadata_length();
    if metadata_len == 0
        || header.is_encrypted_footer()
        || max_metadata_len.is_some_and(|max| metadata_len as u64 > max)
    {
        return Ok(None);
    }
    let Some(offset) = tail_offset.checked_sub(metadata_len as u64) else {
        return Ok(None);
    };
    let (metadata, object) = range(offset, metadata_len as u64).await?;
    let metadata = footer_range(
        confirm_len(metadata, object, declared_len, key)?,
        metadata_len as u64,
    )?;
    let mut footer = Vec::with_capacity(metadata_len + FOOTER_SIZE);
    footer.extend_from_slice(&metadata);
    footer.extend_from_slice(&tail);
    Ok(Some(ParquetFooter {
        file_len,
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

    /// One Parquet object under a `file://` root whose HEADs are counted.
    fn local_parquet(rows: usize) -> LocalParquet {
        let id = Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id)]).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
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
            ))
            .unwrap();
        assert!(footer.is_none());
        assert_eq!(file.heads.load(Ordering::Relaxed), 0);
    }
}
