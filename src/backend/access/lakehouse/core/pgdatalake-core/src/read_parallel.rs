//! Bounded Parquet file-open waves over a cursor's already-admitted inventory.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{FuturesUnordered, StreamExt};
use parquet::file::{metadata::FooterTail, FOOTER_SIZE};

use crate::read_profile::{self, ParquetRangePath};
use crate::storage::{StorageError, StorageIo};

pub const PG_DATALAKE_FILE_OPEN_MAX: usize = 32;
const MAX_FOOTER_BYTES: usize = 256 * 1024;
const LOOKAHEAD_TIMEOUT: Duration = Duration::from_millis(150);
const LOOKAHEAD_GRACE: Duration = Duration::from_millis(25);

// Retained encoded metadata and in-flight reservations share one process
// limit. A cursor never waits for a lease held by another cursor.
static FOOTER_SLOTS: AtomicUsize = AtomicUsize::new(0);
const BASE_PROCESS_FOOTER_SLOTS: usize = 8;

struct FooterSlot;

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

pub(crate) struct PreparedFooter {
    pub(crate) io: StorageIo,
    pub(crate) key: String,
    pub(crate) file_len: u64,
    pub(crate) bytes: Bytes,
    _slot: FooterSlot,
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
    let file_len = io.stat_len_async(&key).await?;
    let Some(tail_offset) = file_len.checked_sub(FOOTER_SIZE as u64) else {
        return Ok(None);
    };
    let tail = footer_range(&io, &key, tail_offset, FOOTER_SIZE as u64).await?;
    let Ok(header) = FooterTail::try_from(tail.as_slice()) else {
        return Ok(None);
    };
    let metadata_len = header.metadata_length();
    if metadata_len == 0 || metadata_len > MAX_FOOTER_BYTES || header.is_encrypted_footer() {
        return Ok(None);
    }
    let Some(offset) = tail_offset.checked_sub(metadata_len as u64) else {
        return Ok(None);
    };
    let metadata = footer_range(&io, &key, offset, metadata_len as u64).await?;
    let mut footer = Vec::with_capacity(metadata_len + FOOTER_SIZE);
    footer.extend_from_slice(&metadata);
    footer.extend_from_slice(&tail);
    Ok(Some(PreparedFooter {
        io,
        key,
        file_len,
        bytes: Bytes::from(footer),
        _slot: slot,
    }))
}

async fn footer_range(
    io: &StorageIo,
    key: &str,
    start: u64,
    len: u64,
) -> Result<Vec<u8>, StorageError> {
    // These ranges use a fresh authorized handle. They are kept by the
    // cursor for its own opener and never inserted into the block cache.
    let bytes = io.get_range_async(key, start, len).await?;
    if bytes.len() as u64 != len {
        return Err(StorageError::Decode("short Parquet object range".into()));
    }
    read_profile::add_parquet_range(ParquetRangePath::Footer, len);
    Ok(bytes)
}
