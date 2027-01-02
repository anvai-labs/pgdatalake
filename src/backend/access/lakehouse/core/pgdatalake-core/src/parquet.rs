//! Parquet row reads over object storage (specs/lakehouse/06-execution.md
//! §3). Slice 10: projected row iteration with a simple typed cell model —
//! Int32/Int64 normalize to Int64, Float32/Float64 to Float64; nested types
//! (struct/list/map) decode in the type-matrix slice (doc 05). Iceberg type
//! -> Postgres type mapping happens on the C/FDW side.

use anvai_io_contracts::predicate::ScanPredicate;
#[cfg(test)]
use anvai_io_plan::parquet::MAX_RUN_BYTES as PAIRED_PREFETCH_CAP;
use anvai_io_plan::parquet::{
    plan_touching, MAX_BYTES as PARQUET_TOTAL_WINDOW_BUDGET,
    MAX_SLOTS as PARQUET_MAX_BUDGETED_SLOTS,
};
use arrow::array::ArrayRef;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ProjectionMask;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};

use crate::stat_bounds::be_signed;
use parquet::basic::TimeUnit;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{self, Read as StdRead};
use std::ops::Range;
use std::sync::{Arc, Mutex, OnceLock};

use crate::cache::BlockCache;
use crate::catalog::metadata::IcebergType;
#[cfg(feature = "host-integration")]
use crate::memory::front::{self, ExecutionPermit};
use crate::memory::read::{BufferPermit, ReadBudget};
use crate::num::addressable;
use crate::read_parallel::{read_footer, FooterFetch};
use crate::read_profile::{self, ParquetRangePath};
use crate::storage::{ReadInterrupt, StorageError, StorageIo};

#[cfg(test)]
mod absent_tests;
#[cfg(test)]
mod batch_kind_tests;
#[cfg(test)]
mod batch_view_parity_tests;
mod coalescing;
mod column_data;
pub use column_data::ColumnData;
#[cfg(feature = "host-integration")]
pub(crate) mod column_budget;
mod decimal_mask;
#[cfg(test)]
mod decoded_tests;
#[cfg(test)]
mod delete_mask_tests;
mod direct;
mod filter_first;
mod fixed_bytes;
#[cfg(all(test, feature = "host-integration"))]
mod helper_view_tests;
pub mod publication;
pub use anvai_io_plan::direct::{DirectFilePin, DirectInventory, DirectLimits, DirectPart};
pub use direct::{DirectParquet, DirectSetReader};
#[cfg(test)]
mod direct_tests;
#[cfg(all(test, feature = "host-integration"))]
mod filter_credit_tests;
#[cfg(test)]
#[path = "parquet/footer_types_tests.rs"]
mod footer_types_tests;
#[cfg(test)]
mod funded_header_tests;
mod group_ranges;
mod int96;
#[cfg(all(test, feature = "host-integration"))]
mod publication_tests;

/// Bound the pull size, independently of compressed range windows and cache entries.
/// Keep the floor at the small-group coalescer's existing first-pull contract.
pub const PG_DATALAKE_BATCH_ROWS_DEFAULT: i32 = 1024;
pub const PG_DATALAKE_BATCH_ROWS_MAX: i32 = 131_072;

pub use anvai_io_plan::parquet::projection::DecodeBatchRows;
use anvai_io_plan::parquet::projection::{
    WindowClass, GROWTH_PROBE as PARQUET_GROWTH_PROBE, READ_AHEAD as PARQUET_READ_AHEAD,
};
#[cfg(test)]
use anvai_io_plan::parquet::{
    groups::WINDOW_BYTES as PARQUET_WINDOW_CAP,
    projection::HALF_WINDOW_SLOTS as PARQUET_WIDE_WINDOW_SLOTS,
};

// cbindgen needs literal C constants. Fail either profile on any drift.
const _: () = assert!(DecodeBatchRows::MIN == PG_DATALAKE_BATCH_ROWS_DEFAULT as usize);
const _: () = assert!(DecodeBatchRows::MAX == PG_DATALAKE_BATCH_ROWS_MAX as usize);

#[cfg(feature = "host-integration")]
mod batch_parts;
mod membership;
#[cfg(test)]
mod membership_batch;
mod pages;
mod reduction;
#[cfg(test)]
pub(crate) use membership::TRUSTED_WRITER;
pub use reduction::{PgDatalakeReduction, PgDatalakeReductionDecline};
mod row_filter;
mod row_positions;
mod unmarked_text;
use anvai_io_contracts::predicate::date_literal;
#[cfg(feature = "host-integration")]
pub(crate) use batch_parts::BatchParts;
use decimal_mask::DecimalCoverage;
#[cfg(test)]
use group_ranges::GroupReadPolicy;
#[cfg(any(test, feature = "host-integration"))]
pub(crate) use group_ranges::PG_DATALAKE_GROUP_PREFETCH_OFF as GROUP_PREFETCH_OFF;
use row_filter::RowFilter;

use crate::late_coverage::RowCutoff;

// A stream fetches one window at a time. It never speculates past the
// projected column chunk. Exact page-body reads reuse any overlapping bytes
// and fetch just the missing prefix or suffix.
const PARQUET_FINISH_TAIL: u64 = 256 * 1024;
// The C header needs the literal here: cbindgen reads this crate alone.
pub const PG_DATALAKE_RANGE_PREFETCH_MAX: usize = 16;
const _: () =
    assert!(PG_DATALAKE_RANGE_PREFETCH_MAX == anvai_io_contracts::read_policy::RANGE_PREFETCH_MAX);
pub use anvai_io_contracts::read_policy::ReadWindowGrowth;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WindowBudget {
    slots: usize,
    bytes_per_slot: u64,
    fill_on_continued_miss: bool,
}

impl WindowBudget {
    #[cfg(test)]
    const ORDINARY: Self = Self {
        slots: 4,
        bytes_per_slot: PARQUET_WINDOW_CAP,
        fill_on_continued_miss: false,
    };

    fn for_projection(mode: ReadWindowGrowth, leaves: usize, ceiling: u64) -> Option<Self> {
        let class = match mode {
            ReadWindowGrowth::Off => return None,
            ReadWindowGrowth::On | ReadWindowGrowth::Auto => WindowClass::Narrow,
            ReadWindowGrowth::Budgeted | ReadWindowGrowth::Bulk => WindowClass::Scaled,
        };
        let layout = class.layout(leaves, ceiling)?;
        Some(Self {
            slots: layout.slots,
            bytes_per_slot: layout.bytes_per_slot,
            fill_on_continued_miss: false,
        })
    }
}

#[derive(PartialEq, Eq)]
enum AutoWindowGrowth {
    Inactive,
    AwaitFirstBatch,
    AwaitNextPull,
}

impl AutoWindowGrowth {
    fn observe_batch(&mut self, rows: usize) {
        if rows > 0 && *self == Self::AwaitFirstBatch {
            *self = Self::AwaitNextPull;
        }
    }

    fn promote_on_pull(&mut self) -> bool {
        if *self != Self::AwaitNextPull {
            return false;
        }
        *self = Self::Inactive;
        true
    }
}

/// Parquet footer probes and page ranges use the same authorized storage
/// handle and immutable-object cache. The additional read window is local
/// to this reader and its page-header streams.
#[derive(Clone)]
struct RangedReader {
    io: StorageIo,
    cache: &'static BlockCache,
    key: String,
    len: u64,
    ahead: Arc<ReadAhead>,
    read_budget: Option<Arc<ReadBudget>>,
    /// Chunk starts where only the page header is wanted for now.
    late_bodies: Arc<[u64]>,
    /// Starts of the chunks to read ahead, where not every projected one.
    own_chunks: Option<Arc<[u64]>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ProjectedChunk {
    start: u64,
    end: u64,
    group: usize,
}

#[derive(Default)]
struct ReadAhead {
    // One immutable (handle, key, length) per RangedReader::new. A new
    // open always starts empty, even for the same path on the same lease.
    descriptor: OnceLock<Option<crate::cache::descriptors::OpenIdentity>>,
    projected_chunks: OnceLock<Vec<Range<u64>>>,
    chunk_groups: OnceLock<Vec<usize>>,
    ordered_groups: OnceLock<bool>,
    // Drop both vectors before their credit, on the last shared reader.
    #[cfg(feature = "host-integration")]
    chunk_credit: OnceLock<ExecutionPermit>,
    touching_pairs: OnceLock<Vec<TouchingPair>>,
    footer_start: OnceLock<u64>,
    footer_prefix: Mutex<Option<ReadWindow>>,
    growth: OnceLock<WindowBudget>,
    prefetch_allowed: OnceLock<bool>,
    funded: Mutex<Option<FundedWindow>>,
    windows: Mutex<ReadWindows>,
    // Arrow and the Parquet header reader can stringify an I/O error.
    // Keep the first storage failure shared only by this open's readers.
    storage_failure: OnceLock<StorageError>,
}

struct TouchingPair {
    range: Range<u64>,
    /// Always a suffix of the validated run. Either empty, the part
    /// received with this open's footer, or the complete run.
    bytes: Mutex<Box<[u8]>>,
}

impl TouchingPair {
    fn missing(&self) -> Option<Range<u64>> {
        let end = self.range.end - self.bytes.lock().unwrap().len() as u64;
        (end > self.range.start).then_some(self.range.start..end)
    }

    fn complete(&self, mut prefix: Vec<u8>) {
        let mut suffix = self.bytes.lock().unwrap();
        let length = self.range.end - self.range.start;
        if suffix.len() as u64 != length {
            // The range collector already validated the exact prefix length.
            prefix.extend_from_slice(&suffix);
            debug_assert_eq!(prefix.len() as u64, length);
            *suffix = prefix.into_boxed_slice();
        }
    }
}

fn touching_pairs(
    chunks: &[Range<u64>],
    footer_start: u64,
    ordinary: &mut WindowBudget,
    max_range_bytes: u64,
) -> Vec<TouchingPair> {
    let Some(plan) = plan_touching(
        chunks,
        footer_start,
        ordinary.slots,
        ordinary.bytes_per_slot,
        max_range_bytes,
    ) else {
        return Vec::new();
    };
    ordinary.slots = plan.slots;
    ordinary.bytes_per_slot = plan.bytes_per_slot;
    plan.runs
        .into_iter()
        .map(|range| TouchingPair {
            range,
            bytes: Mutex::default(),
        })
        .collect()
}

#[cfg(test)]
thread_local! { static END_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[derive(Default)]
struct ReadWindows {
    legacy: Option<ReadWindow>,
    // Budgeted projected chunks, least recent first.
    // Non-overlapping nonempty chunks have unique end offsets.
    chunks: VecDeque<(u64, Option<ReadWindow>)>,
    // Highest byte offset completed by get_bytes() per projected chunk (keyed by chunk.end).
    cursors: BTreeMap<u64, u64>,
    // Contiguous lookahead windows queued for a chunk within the same per-file budget.
    queued: BTreeMap<u64, VecDeque<ReadWindow>>,
}

impl ReadWindows {
    fn is_empty(&self) -> bool {
        self.legacy.is_none() && self.chunks.is_empty() && self.queued.is_empty()
    }

    fn advance_cursor(&mut self, chunk_end: u64, end: u64) {
        let entry = self.cursors.entry(chunk_end).or_insert(0);
        if end > *entry {
            *entry = end;
        }
    }

    fn retained_bytes(&self) -> u64 {
        let legacy = self.legacy.as_ref().map_or(0, |w| w.bytes.len() as u64);
        let slots: u64 = self
            .chunks
            .iter()
            .filter_map(|(_, w)| w.as_ref())
            .map(|w| w.bytes.len() as u64)
            .sum();
        let queued: u64 = self
            .queued
            .values()
            .flatten()
            .map(|w| w.bytes.len() as u64)
            .sum();
        legacy + slots + queued
    }

    fn find_slot(&self, chunk_end: u64) -> Option<&ReadWindow> {
        self.chunks
            .iter()
            .find(|(key, _)| *key == chunk_end)
            .and_then(|(_, w)| w.as_ref())
    }

    fn has_slot(&self, chunk_end: u64) -> bool {
        self.chunks.iter().any(|(key, _)| *key == chunk_end)
    }

    fn take_queued_covering(&mut self, chunk_end: u64, start: u64) -> Option<ReadWindow> {
        let queue = self.queued.get_mut(&chunk_end)?;
        while let Some(front) = queue.front() {
            if front.end() <= start {
                queue.pop_front();
            } else {
                break;
            }
        }
        let next = queue
            .front()
            .is_some_and(|w| w.start <= start && start < w.end())
            .then(|| queue.pop_front())
            .flatten();
        if queue.is_empty() {
            self.queued.remove(&chunk_end);
        }
        next
    }

    fn take_contiguous_queued(
        &mut self,
        chunk_end: u64,
        expected_start: u64,
    ) -> Option<ReadWindow> {
        let queue = self.queued.get_mut(&chunk_end)?;
        while let Some(front) = queue.front() {
            if front.end() <= expected_start {
                queue.pop_front();
            } else {
                break;
            }
        }
        let next = queue
            .front()
            .is_some_and(|w| w.start == expected_start)
            .then(|| queue.pop_front())
            .flatten();
        if queue.is_empty() {
            self.queued.remove(&chunk_end);
        }
        next
    }

    fn prune_completed(
        &mut self,
        chunks: &[Range<u64>],
        groups: Option<&[usize]>,
        active_group: usize,
    ) {
        let active = |end: u64, cursors: &BTreeMap<u64, u64>| {
            // Validated ranges are nonempty and disjoint in offset order.
            chunks
                .binary_search_by_key(&end, |range| {
                    #[cfg(test)]
                    END_PROBES.update(|n| n + 1);
                    range.end
                })
                .is_ok_and(|idx| {
                    let group = groups.and_then(|g| g.get(idx).copied()).unwrap_or(0);
                    group == active_group
                        && cursors.get(&end).copied().unwrap_or(chunks[idx].start) < end
                })
        };
        self.chunks.retain(|(end, _)| {
            let keep = active(*end, &self.cursors);
            if !keep {
                self.queued.remove(end);
            }
            keep
        });
        let cursors = &self.cursors;
        self.queued
            .retain(|end, queue| !queue.is_empty() && active(*end, cursors));
    }

    fn slot(&mut self, chunk_end: Option<u64>, slots: usize) -> &mut Option<ReadWindow> {
        let Some(end) = chunk_end else {
            return &mut self.legacy;
        };
        if self.chunks.back().is_none_or(|(key, _)| *key != end) {
            let previous = self
                .chunks
                .iter()
                .position(|(key, _)| *key == end)
                .and_then(|index| self.chunks.remove(index));
            if self.chunks.len() == slots {
                if let Some((evicted, _)) = self.chunks.pop_front() {
                    self.queued.remove(&evicted);
                }
            }
            self.chunks.push_back(previous.unwrap_or((end, None)));
        }
        &mut self.chunks.back_mut().unwrap().1
    }
}

enum PrefetchTarget {
    ReplaceSlot {
        chunk_end: u64,
        start: u64,
    },
    ExtendSlot {
        chunk_end: u64,
        cursor: u64,
        prev_end: u64,
    },
    QueueLookahead {
        chunk_end: u64,
        start: u64,
    },
}

/// Scheduling is independent of the profiling category. Only the
/// separately admitted small batch may overlap its entire request set.
#[derive(Clone, Copy)]
enum RangeBatch {
    Small,
    ContinuedGroup,
    Touching,
    Window,
}

impl RangeBatch {
    fn schedule(self, width: usize) -> (ParquetRangePath, usize) {
        let width = width.clamp(1, PG_DATALAKE_RANGE_PREFETCH_MAX);
        match self {
            Self::Small => (ParquetRangePath::Coalesced, coalescing::MAX_PARALLEL_RANGES),
            Self::ContinuedGroup | Self::Touching => (ParquetRangePath::Coalesced, width),
            Self::Window => (ParquetRangePath::Window, width),
        }
    }
}

struct PrefetchItem {
    range: Range<u64>,
    target: PrefetchTarget,
}

/// A prefetch wave being planned, with what it may still retain.
struct WavePlan<'a> {
    wave: &'a mut Vec<PrefetchItem>,
    concurrency: usize,
    max_retained: u64,
    projected_retained: u64,
    planned_new_slots: usize,
    chunk_tail_end: Vec<(ProjectedChunk, u64)>,
}

/// A candidate is consumed by the first request, even on refusal.
/// Either retain every projected column together, or keep only the
/// demand header. A partial fill can displace the next column's demand
/// credit and strand unread pages when the decoder switches columns.
enum FundedWindow {
    Candidate(Range<u64>, ParquetRangePath),
    Projection(ReadWindow),
    Header(ReadWindow),
    // Unread part of one header that reached the end of its chunk.
    // Only the immediately following sequential refill can consume it.
    PageTail(ReadWindow),
}

impl FundedWindow {
    /// Input is the ordered, validated output of `projected_chunks_with_groups`.
    fn plan(chunks: &[Range<u64>], coalescing: bool, allowance: u64) -> Option<Self> {
        let run = chunks.first()?.start..chunks.last()?.end;
        let size = run.end - run.start;
        let limit = allowance.min(crate::memory::front::MINIMUM_WINDOW);
        // Leave room for a tier byte. No gaps or unprojected bytes.
        if size <= PARQUET_READ_AHEAD || size >= limit {
            return None;
        }
        let path = if chunks.len() == 1 {
            ParquetRangePath::Window
        } else if coalescing && chunks.windows(2).all(|pair| pair[0].end == pair[1].start) {
            ParquetRangePath::Coalesced
        } else {
            return None;
        };
        Some(Self::Candidate(run, path))
    }
}

struct ReadWindow {
    start: u64,
    bytes: Bytes,
}

impl ReadWindow {
    fn end(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }

    /// The stream may outlive the slot. Give it the same compact
    /// debit as a fresh read, without pinning the larger old buffer or
    /// asking the owner for additional credit to serve a hit.
    fn compact_refill(&self, budget: &Arc<ReadBudget>, range: &Range<u64>) -> Option<Bytes> {
        if range.start != self.start || range.end != self.end() {
            return None;
        }
        let permit = budget.claim_local(self.bytes.len() as u64 + 1)?;
        Some(permit.into_bytes(self.bytes.to_vec()))
    }

    fn intersection(&self, range: Range<u64>) -> Option<(u64, Bytes)> {
        let start = self.start.max(range.start);
        let end = self.end().min(range.end);
        if start >= end {
            return None;
        }
        // Both offsets lie within the held bytes.
        let held =
            usize::try_from(start - self.start).ok()?..usize::try_from(end - self.start).ok()?;
        Some((start, self.bytes.slice(held)))
    }

    /// The held bytes from `position` on, when the window reaches it.
    fn held_from(&self, position: u64) -> Option<&[u8]> {
        let offset = usize::try_from(position.checked_sub(self.start)?).ok()?;
        self.bytes.get(offset..)
    }
}

impl RangedReader {
    fn new(io: &StorageIo, cache: &'static BlockCache, key: &str, len: u64) -> Self {
        Self {
            io: io.clone(),
            cache,
            key: key.to_owned(),
            len,
            ahead: Arc::default(),
            read_budget: None,
            late_bodies: Arc::default(),
            own_chunks: None,
        }
    }

    // Speculation can acquire a length through HEAD. Its consumer must
    // enforce the same manifest length gate as a serial open.
    fn descriptor_scope(&self) -> bool {
        self.read_budget.is_none() && self.io.declared_len() == Some(self.len)
    }

    fn descriptor_identity(&self) -> Option<crate::cache::descriptors::OpenIdentity> {
        self.ahead
            .descriptor
            .get_or_init(|| {
                crate::cache::descriptors::OpenIdentity::new(&self.io, &self.key, self.len)
            })
            .clone()
    }

    fn lookup_section(
        &self,
        section: crate::cache::descriptors::Section,
        bytes: &[u8],
    ) -> crate::cache::descriptors::Lookup {
        if self.cache.retain_sections() && self.descriptor_scope() {
            self.cache
                .lookup_descriptor(|| self.descriptor_identity(), bytes, Some(section))
        } else {
            crate::cache::descriptors::Lookup::Parse
        }
    }

    fn section<T>(
        &self,
        section: crate::cache::descriptors::Section,
        bytes: &[u8],
        decode: impl FnOnce(&[u8]) -> Option<crate::cache::descriptors::Physical>,
        validate: impl FnOnce(&crate::cache::descriptors::Physical) -> Option<T>,
    ) -> Option<T> {
        self.decode_section(self.lookup_section(section, bytes), bytes, decode, validate)
    }

    fn decode_section<T>(
        &self,
        lookup: crate::cache::descriptors::Lookup,
        bytes: &[u8],
        decode: impl FnOnce(&[u8]) -> Option<crate::cache::descriptors::Physical>,
        validate: impl FnOnce(&crate::cache::descriptors::Physical) -> Option<T>,
    ) -> Option<T> {
        use crate::cache::descriptors::Lookup;
        if let Lookup::Hit(pin) = lookup {
            return validate(&pin.physical);
        }
        let physical = decode(bytes)?;
        let result = validate(&physical)?;
        if let Lookup::Load(miss) = lookup {
            self.cache.publish(&self.io, miss, bytes, physical);
        }
        Some(result)
    }

    fn observe_declared_footer(&self, footer: &crate::read_parallel::ParquetFooter) {
        self.observe_footer(footer.file_len, &footer.bytes);
        if !footer.prefix.is_empty() {
            if let Some(&end) = self.ahead.footer_start.get() {
                *self.ahead.footer_prefix.lock().unwrap() = Some(ReadWindow {
                    start: end - footer.prefix.len() as u64,
                    bytes: footer.prefix.clone(),
                });
            }
        }
    }

    fn observe_footer(&self, end: u64, bytes: &[u8]) {
        if end == self.len {
            if let Some(tail) = bytes.last_chunk::<8>().filter(|tail| tail[4..] == *b"PAR1") {
                let length = u64::from(u32::from_le_bytes(tail[..4].try_into().unwrap()));
                if let Some(start) = end.checked_sub(8 + length).filter(|start| *start >= 4) {
                    let _ = self.ahead.footer_start.set(start);
                }
            }
        }
    }

    fn fetch(&self, range: Range<u64>, path: ParquetRangePath) -> Result<Vec<u8>, StorageError> {
        if let Some(error) = self.ahead.storage_failure.get() {
            return Err(error.clone());
        }
        let len = range.end - range.start;
        let bytes = self
            .cache
            .get_range_in_window(
                &self.io,
                "",
                &self.key,
                range.start,
                len,
                self.read_budget.as_ref(),
            )
            .and_then(|bytes| {
                if bytes.len() as u64 == len {
                    Ok(bytes)
                } else {
                    Err(StorageError::Decode("short Parquet object range".into()))
                }
            })
            .inspect_err(|error| {
                let _ = self.ahead.storage_failure.set(error.clone());
            })?;
        let path = if self.ahead.projected_chunks.get().is_none() {
            self.observe_footer(range.end, &bytes);
            ParquetRangePath::Footer
        } else {
            path
        };
        read_profile::add_parquet_range(path, len);
        Ok(bytes)
    }

    fn retain_projection(
        &self,
        run: Range<u64>,
        path: ParquetRangePath,
        demand: &Range<u64>,
    ) -> Result<Option<Bytes>, StorageError> {
        if demand.start != run.start || demand.end >= run.end {
            return Ok(None);
        }
        let start = run.start;
        let Some(bytes) =
            crate::memory::read::retain_projection(run.end - start, || self.fetch(run, path))?
        else {
            return Ok(None);
        };
        let visible = bytes.slice(..addressable(demand.end - start, "Parquet range length")?);
        *self.ahead.funded.lock().unwrap() =
            Some(FundedWindow::Projection(ReadWindow { start, bytes }));
        Ok(Some(visible))
    }

    fn fetch_funded(
        &self,
        budget: &Arc<ReadBudget>,
        range: Range<u64>,
        path: ParquetRangePath,
    ) -> Result<Bytes, StorageError> {
        if let Some(interrupt) = self.io.read_interrupt() {
            interrupt.check()?;
        }
        if let Some(error) = self.ahead.storage_failure.get() {
            return Err(error.clone());
        }
        // Use the single-window slot only within this open. Consume it
        // before another debit, and never hold the lock across storage I/O.
        let slot = self.ahead.funded.lock().unwrap().take();
        let mut tail = None;
        let previous = match slot {
            Some(FundedWindow::Candidate(run, source)) => {
                if matches!(path, ParquetRangePath::SequentialExact) {
                    if let Some(bytes) = self.retain_projection(run, source, &range)? {
                        return Ok(bytes);
                    }
                }
                None
            }
            Some(FundedWindow::Projection(window)) => {
                if range.start >= window.start && range.end <= window.end() {
                    let start = addressable(range.start - window.start, "Parquet window offset")?;
                    let length = range.end - range.start;
                    let end = start + addressable(length, "Parquet range length")?;
                    let bytes = window.bytes.slice(start..end);
                    *self.ahead.funded.lock().unwrap() = Some(FundedWindow::Projection(window));
                    if matches!(path, ParquetRangePath::Exact) {
                        read_profile::add_exact_overlap(length, 0);
                    }
                    return Ok(bytes);
                }
                Some(window)
            }
            Some(FundedWindow::Header(header)) => {
                if matches!(path, ParquetRangePath::Exact) {
                    tail = self.page_tail(&header, &range);
                }
                Some(header)
            }
            Some(FundedWindow::PageTail(window)) => {
                if matches!(path, ParquetRangePath::SequentialExact) {
                    if let Some(bytes) = window.compact_refill(budget, &range) {
                        self.remember_header(range.start, &bytes);
                        return Ok(bytes);
                    }
                }
                None
            }
            None => None,
        };
        let mut reread = 0;
        if matches!(path, ParquetRangePath::Exact) {
            if let Some((start, overlap)) = previous.and_then(|w| w.intersection(range.clone())) {
                reread = overlap.len() as u64;
                if start == range.start {
                    if let Some(body) = self.reuse_funded_prefix(budget, &range, overlap)? {
                        if let Some(window) = tail {
                            self.remember_funded(FundedWindow::PageTail(window));
                        }
                        return Ok(body);
                    }
                }
            }
        } else {
            drop(previous);
        }
        drop(tail);
        // A tiered socket reply carries a trailing tier byte. It is
        // removed before handoff, but its capacity remains live.
        let permit = budget
            .claim((range.end - range.start).saturating_add(1))
            .inspect_err(|error| {
                let _ = self.ahead.storage_failure.set(error.clone());
            })?;
        let start = range.start;
        let bytes = permit.into_bytes(self.fetch(range, path)?);
        if reread > 0 {
            read_profile::add_exact_overlap(0, reread);
        }
        if matches!(path, ParquetRangePath::SequentialExact) && self.chunk_end(start).is_some() {
            self.remember_header(start, &bytes);
        }
        Ok(bytes)
    }

    // A dictionary body can end in the middle of a header read. The
    // next sequential refill is covered in full only at the chunk end.
    fn page_tail(&self, header: &ReadWindow, body: &Range<u64>) -> Option<ReadWindow> {
        if body.start < header.start
            || body.end >= header.end()
            || self.chunk_end(body.end) != Some(header.end())
        {
            return None;
        }
        // The guard above puts body.end inside the header's held bytes.
        let consumed = usize::try_from(body.end - header.start).ok()?;
        Some(ReadWindow {
            start: body.end,
            bytes: header.bytes.slice(consumed..),
        })
    }

    fn remember_header(&self, start: u64, bytes: &Bytes) {
        self.remember_funded(FundedWindow::Header(ReadWindow {
            start,
            bytes: bytes.clone(),
        }));
    }

    fn remember_funded(&self, window: FundedWindow) {
        // A concurrent read may already have occupied the slot.
        let mut slot = self.ahead.funded.lock().unwrap();
        if slot.is_none() {
            *slot = Some(window);
        }
    }

    /// Parquet asks for a contiguous body after parsing a streaming header.
    /// Charge the result and the temporary suffix separately, and keep the
    /// header's own permit alive until the copy completes.
    fn reuse_funded_prefix(
        &self,
        budget: &Arc<ReadBudget>,
        range: &Range<u64>,
        prefix: Bytes,
    ) -> Result<Option<Bytes>, StorageError> {
        let length = range.end - range.start;
        let Some(result) = budget.claim_local(length.saturating_add(1)) else {
            return Ok(None);
        };
        let filled = prefix.len() as u64;
        let mut body = Vec::with_capacity(addressable(length, "Parquet range length")?);
        body.extend_from_slice(&prefix);
        drop(prefix);
        if filled < length {
            // A refusal here only rules out assembly. No suffix request
            // has been issued, so retry the original exact demand instead.
            let scratch = match budget.claim(length - filled + 1) {
                Ok(permit) => permit,
                Err(StorageError::MemoryBudgetExhausted(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            let suffix = scratch
                .into_bytes(self.fetch(range.start + filled..range.end, ParquetRangePath::Exact)?);
            body.extend_from_slice(&suffix);
        }
        read_profile::add_exact_overlap(filled, 0);
        Ok(Some(result.into_bytes(body)))
    }

    fn fetch_small_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>, StorageError> {
        // The push decoder owns this one batch exclusively. Transfer any
        // charged suffix for an exact matching run before issuing the wave.
        let pairs = self
            .ahead
            .touching_pairs
            .get()
            .map_or(&[][..], Vec::as_slice);
        let mut missing = Vec::new();
        let mut parts = Vec::with_capacity(ranges.len());
        for range in ranges {
            let suffix = pairs
                .iter()
                .find(|pair| pair.range == *range)
                .map_or_else(Box::default, |pair| {
                    std::mem::take(&mut *pair.bytes.lock().unwrap())
                });
            let end = range.end - suffix.len() as u64;
            if range.start < end {
                missing.push(range.start..end);
            }
            parts.push(suffix);
        }
        let path = ParquetRangePath::Coalesced;
        let mut fetched = match missing.as_slice() {
            [] => Vec::new(),
            [one] => vec![self.fetch(one.clone(), path)?],
            many => self.fetch_ranges_concurrent(many, RangeBatch::Small)?,
        }
        .into_iter();
        Ok(ranges
            .iter()
            .zip(parts)
            .map(|(range, suffix)| {
                if suffix.len() as u64 == range.end - range.start {
                    return Bytes::from(suffix);
                }
                let mut prefix = fetched.next().expect("one result per missing prefix");
                prefix.extend_from_slice(&suffix);
                Bytes::from(prefix)
            })
            .collect())
    }

    fn fetch_ranges_concurrent(
        &self,
        ranges: &[Range<u64>],
        batch: RangeBatch,
    ) -> Result<Vec<Vec<u8>>, StorageError> {
        use futures_util::stream::{self, StreamExt};

        if let Some(error) = self.ahead.storage_failure.get() {
            return Err(error.clone());
        }
        let (path, concurrency) = batch.schedule(self.io.range_prefetch_concurrency);
        self.io
            .read(async {
                let mut stream = stream::iter(ranges.iter().cloned())
                    .map(|range| async move {
                        let len = range.end - range.start;
                        let data = self
                            .cache
                            .get_range_async(&self.io, "", &self.key, range.start, len)
                            .await?;
                        if data.len() as u64 != len {
                            return Err(StorageError::Decode("short Parquet object range".into()));
                        }
                        read_profile::add_parquet_range(path, len);
                        Ok(data)
                    })
                    .buffered(concurrency);
                let mut out = Vec::with_capacity(ranges.len());
                while let Some(result) = stream.next().await {
                    out.push(result?);
                }
                Ok(out)
            })
            .inspect_err(|error| {
                let _ = self.ahead.storage_failure.set(error.clone());
            })
    }

    fn prefetch_enabled(&self) -> bool {
        self.io.range_prefetch_concurrency > 1
            && self.ahead.prefetch_allowed.get() == Some(&true)
            && self.ahead.growth.get().is_some()
    }

    fn max_window_retained_bytes(&self, budget: WindowBudget) -> u64 {
        let pairs_reserved: u64 = self.ahead.touching_pairs.get().map_or(0, |pairs| {
            pairs.iter().map(|p| p.range.end - p.range.start).sum()
        });
        let budget_cap = (budget.slots as u64).saturating_mul(budget.bytes_per_slot);
        budget_cap.min(PARQUET_TOTAL_WINDOW_BUDGET.saturating_sub(pairs_reserved))
    }

    fn body_is_late(&self, start: u64) -> bool {
        self.late_bodies.binary_search(&start).is_ok()
    }

    /// End of a window that begins at `start`.
    fn window_end(&self, start: u64, chunk_end: u64, budget: WindowBudget) -> u64 {
        let size = if self.body_is_late(start) {
            PARQUET_READ_AHEAD
        } else {
            budget.bytes_per_slot
        };
        start.saturating_add(size).min(chunk_end)
    }

    /// The header at `next` does not fit into a window from `start` on.
    fn outgrows_window(&self, start: u64, next: u64) -> bool {
        self.ahead.growth.get().is_some_and(|budget| {
            next.saturating_add(PARQUET_READ_AHEAD) > start.saturating_add(budget.bytes_per_slot)
        })
    }

    fn chunk_covered_by_pair(&self, chunk: ProjectedChunk) -> bool {
        self.ahead
            .touching_pairs
            .get()
            .is_some_and(|pairs| pairs.iter().any(|p| p.range.contains(&chunk.start)))
    }

    fn plan_sibling_and_lookahead_wave(
        &self,
        windows: &ReadWindows,
        budget: WindowBudget,
        demanded: ProjectedChunk,
        demanded_covered_end: u64,
        projected_retained: u64,
        wave: &mut Vec<PrefetchItem>,
    ) {
        let Some(chunks) = self.ahead.projected_chunks.get() else {
            return;
        };
        let concurrency = self
            .io
            .range_prefetch_concurrency
            .clamp(1, PG_DATALAKE_RANGE_PREFETCH_MAX);
        let max_retained = self.max_window_retained_bytes(budget);
        let planned_new_slots = usize::from(!windows.has_slot(demanded.end));
        let mut chunk_tail_end: Vec<(ProjectedChunk, u64)> = Vec::new();
        // No reading on behind a header whose body is not wanted yet.
        if demanded_covered_end - demanded.start > PARQUET_READ_AHEAD
            || !self.body_is_late(demanded.start)
        {
            chunk_tail_end.push((demanded, demanded_covered_end));
        }
        let mut plan = WavePlan {
            wave,
            concurrency,
            max_retained,
            projected_retained,
            planned_new_slots,
            chunk_tail_end,
        };

        // Priority 1: sibling projected chunks in the same row group that need a
        // window fill or whose current window is at least half consumed.
        for chunk in self.ahead.group_chunks(chunks, demanded.group) {
            if plan.wave.len() >= plan.concurrency {
                break;
            }
            if chunk.end == demanded.end
                || self.chunk_covered_by_pair(chunk)
                || self
                    .own_chunks
                    .as_ref()
                    .is_some_and(|own| own.binary_search(&chunk.start).is_err())
            {
                continue;
            }
            self.plan_sibling_window(windows, budget, chunk, &mut plan);
        }
        self.plan_lookahead_windows(windows, budget, demanded, &mut plan);
    }

    /// Plan the window fill or growth of one sibling chunk, if it needs one.
    fn plan_sibling_window(
        &self,
        windows: &ReadWindows,
        budget: WindowBudget,
        chunk: ProjectedChunk,
        plan: &mut WavePlan<'_>,
    ) {
        let cursor = windows
            .cursors
            .get(&chunk.end)
            .copied()
            .unwrap_or(chunk.start)
            .max(chunk.start);
        // Skipped pages move the window on, not the cursor.
        let cursor = windows
            .find_slot(chunk.end)
            .map_or(cursor, |window| window.start.max(cursor));
        if cursor >= chunk.end || (self.body_is_late(cursor) && windows.has_slot(chunk.end)) {
            return;
        }
        let has_queued = windows
            .queued
            .get(&chunk.end)
            .is_some_and(|q| !q.is_empty());
        if has_queued {
            if let Some(last_q) = windows.queued.get(&chunk.end).and_then(|q| q.back()) {
                plan.chunk_tail_end.push((chunk, last_q.end()));
            }
            return;
        }
        let current = windows.find_slot(chunk.end);
        let old_len = current.map_or(0, |w| w.bytes.len() as u64);
        match current {
            Some(w) if w.end() > cursor && cursor >= w.start => {
                let unread = w.end() - cursor;
                if unread <= budget.bytes_per_slot / 2 && w.end() < chunk.end {
                    let new_end = cursor.saturating_add(budget.bytes_per_slot).min(chunk.end);
                    if new_end > w.end() {
                        let new_len = new_end - cursor;
                        let next_retained = plan
                            .projected_retained
                            .saturating_sub(old_len)
                            .saturating_add(new_len);
                        if next_retained <= plan.max_retained {
                            plan.projected_retained = next_retained;
                            plan.wave.push(PrefetchItem {
                                range: w.end()..new_end,
                                target: PrefetchTarget::ExtendSlot {
                                    chunk_end: chunk.end,
                                    cursor,
                                    prev_end: w.end(),
                                },
                            });
                            plan.chunk_tail_end.push((chunk, new_end));
                            return;
                        }
                    }
                }
                plan.chunk_tail_end.push((chunk, w.end()));
            }
            _ => {
                let needs_new_slot = !windows.has_slot(chunk.end);
                if needs_new_slot && windows.chunks.len() + plan.planned_new_slots >= budget.slots {
                    return;
                }
                let fetch_end = self.window_end(cursor, chunk.end, budget);
                let fetch_len = fetch_end - cursor;
                let next_retained = plan
                    .projected_retained
                    .saturating_sub(old_len)
                    .saturating_add(fetch_len);
                if next_retained <= plan.max_retained {
                    plan.projected_retained = next_retained;
                    if needs_new_slot {
                        plan.planned_new_slots += 1;
                    }
                    plan.wave.push(PrefetchItem {
                        range: cursor..fetch_end,
                        target: PrefetchTarget::ReplaceSlot {
                            chunk_end: chunk.end,
                            start: cursor,
                        },
                    });
                    if !self.body_is_late(cursor) {
                        plan.chunk_tail_end.push((chunk, fetch_end));
                    }
                }
            }
        }
    }

    /// Priority 2: when spare concurrency and spare per-file window budget
    /// remain (e.g. narrow/single-column or skewed-column scans), pipeline
    /// contiguous lookahead windows within active chunks of the same group.
    /// Late bodies still need their share of the budget, and so do the chunks
    /// that another reader of this group will ask for.
    fn plan_lookahead_windows(
        &self,
        windows: &ReadWindows,
        budget: WindowBudget,
        demanded: ProjectedChunk,
        plan: &mut WavePlan<'_>,
    ) {
        let reserved = if self.own_chunks.is_some() {
            self.unfilled_windows(windows, budget, demanded, plan.wave)
        } else {
            0
        };
        while plan.wave.len() < plan.concurrency && self.late_bodies.is_empty() {
            let mut added = false;
            for (chunk, tail_end) in &mut plan.chunk_tail_end {
                if plan.wave.len() >= plan.concurrency {
                    break;
                }
                if *tail_end >= chunk.end {
                    continue;
                }
                let next_end = tail_end
                    .saturating_add(budget.bytes_per_slot)
                    .min(chunk.end);
                let fetch_len = next_end - *tail_end;
                if plan
                    .projected_retained
                    .saturating_add(fetch_len)
                    .saturating_add(reserved)
                    > plan.max_retained
                {
                    continue;
                }
                plan.projected_retained += fetch_len;
                plan.wave.push(PrefetchItem {
                    range: *tail_end..next_end,
                    target: PrefetchTarget::QueueLookahead {
                        chunk_end: chunk.end,
                        start: *tail_end,
                    },
                });
                *tail_end = next_end;
                added = true;
            }
            if !added {
                break;
            }
        }
    }

    /// What the windows of the group's other chunks can still grow by.
    fn unfilled_windows(
        &self,
        windows: &ReadWindows,
        budget: WindowBudget,
        demanded: ProjectedChunk,
        wave: &[PrefetchItem],
    ) -> u64 {
        let Some(chunks) = self.ahead.projected_chunks.get() else {
            return 0;
        };
        self.ahead
            .group_chunks(chunks, demanded.group)
            .filter(|chunk| chunk.end != demanded.end)
            .map(|chunk| {
                let cursor = windows.cursors.get(&chunk.end).copied();
                let left = chunk.end - cursor.unwrap_or(chunk.start).max(chunk.start);
                let window = windows.find_slot(chunk.end);
                let planned = wave
                    .iter()
                    .filter(|item| chunk.start <= item.range.start && item.range.start < chunk.end);
                let held = window.map_or(0, |window| window.bytes.len() as u64)
                    + planned
                        .map(|item| item.range.end - item.range.start)
                        .sum::<u64>();
                left.min(budget.bytes_per_slot).saturating_sub(held)
            })
            .sum()
    }

    fn install_prefetch_items(
        windows: &mut ReadWindows,
        budget: WindowBudget,
        items: impl Iterator<Item = (PrefetchTarget, Vec<u8>)>,
    ) {
        for (target, data) in items {
            match target {
                PrefetchTarget::ReplaceSlot { chunk_end, start } => {
                    let bytes = Bytes::from(data.into_boxed_slice());
                    *windows.slot(Some(chunk_end), budget.slots) =
                        Some(ReadWindow { start, bytes });
                }
                PrefetchTarget::ExtendSlot {
                    chunk_end,
                    cursor,
                    prev_end,
                } => {
                    let slot = windows.slot(Some(chunk_end), budget.slots);
                    let prefix = slot
                        .as_ref()
                        .filter(|w| w.end() == prev_end && cursor < prev_end)
                        .and_then(|w| w.held_from(cursor));
                    let window = match prefix {
                        Some(prefix) => {
                            let bytes = Bytes::from(prepend_range(data, prefix).into_boxed_slice());
                            ReadWindow {
                                start: cursor,
                                bytes,
                            }
                        }
                        None => ReadWindow {
                            start: prev_end,
                            bytes: Bytes::from(data.into_boxed_slice()),
                        },
                    };
                    *slot = Some(window);
                }
                PrefetchTarget::QueueLookahead { chunk_end, start } => {
                    let bytes = Bytes::from(data.into_boxed_slice());
                    windows
                        .queued
                        .entry(chunk_end)
                        .or_default()
                        .push_back(ReadWindow { start, bytes });
                }
            }
        }
    }

    fn finish_read<T>(
        &self,
        result: Result<T, impl std::fmt::Display>,
        context: &str,
    ) -> Result<T, StorageError> {
        // A failed storage request is terminal even if the downstream
        // parser recovers from it or returns end of input.
        if let Some(error) = self.ahead.storage_failure.get() {
            return Err(error.clone());
        }
        result.map_err(|error| StorageError::Decode(format!("{context}: {error}")))
    }

    fn promote_window_growth(&self, budget: WindowBudget) {
        let mut windows = self.ahead.windows.lock().unwrap();
        // The first batch can leave part of a small window unread. Give it
        // to the matching chunk slot so the next batch can reuse those bytes.
        if let Some(window) = windows.legacy.take() {
            match self.chunk_end(window.start) {
                Some(end) if window.end() <= end => {
                    *windows.slot(Some(end), budget.slots) = Some(window);
                }
                _ => windows.legacy = Some(window),
            }
        }
        let _ = self.ahead.growth.set(budget);
    }

    fn fill_window(&self, range: Range<u64>, chunk_end: u64) -> Result<Bytes, StorageError> {
        let mut windows = self.ahead.windows.lock().unwrap();
        let budget = self.ahead.growth.get().copied();
        let last = windows.slot(budget.map(|_| chunk_end), budget.map_or(0, |b| b.slots));
        if let Some((start, overlap)) = last
            .as_ref()
            .and_then(|window| window.intersection(range.clone()))
        {
            return if start == range.start {
                Ok(overlap)
            } else {
                drop(windows);
                self.fetch(range.start..start, ParquetRangePath::Window)
                    .map(Bytes::from)
            };
        }
        if let Some(budget) = budget {
            if let Some(queued) = windows.take_queued_covering(chunk_end, range.start) {
                let overlap = queued
                    .intersection(range.clone())
                    .expect("queued window covers range.start");
                *windows.slot(Some(chunk_end), budget.slots) = Some(queued);
                return Ok(overlap.1);
            }
        }
        let start = range.start;
        let visible_len = addressable(range.end - start, "Parquet range length")?;
        if self.prefetch_enabled() {
            if let (Some(budget), Some(demanded)) = (budget, self.chunk_for(start)) {
                if let Some(chunks) = self.ahead.projected_chunks.get() {
                    windows.prune_completed(
                        chunks,
                        self.ahead.chunk_groups.get().map(Vec::as_slice),
                        demanded.group,
                    );
                }
                *windows.slot(Some(chunk_end), budget.slots) = None;
                windows.queued.remove(&chunk_end);
                let fetch_end = self.window_end(start, chunk_end, budget);
                let fetch_len = fetch_end - start;
                let mut wave = vec![PrefetchItem {
                    range: start..fetch_end,
                    target: PrefetchTarget::ReplaceSlot { chunk_end, start },
                }];
                let projected_retained = windows.retained_bytes().saturating_add(fetch_len);
                self.plan_sibling_and_lookahead_wave(
                    &windows,
                    budget,
                    demanded,
                    fetch_end,
                    projected_retained,
                    &mut wave,
                );
                drop(windows);
                let ranges: Vec<Range<u64>> = wave.iter().map(|item| item.range.clone()).collect();
                let fetched = self.fetch_ranges_concurrent(&ranges, RangeBatch::Window)?;
                let mut fetched_iter = fetched.into_iter();
                let demanded_bytes = Bytes::from(
                    fetched_iter
                        .next()
                        .expect("wave always starts with demanded range")
                        .into_boxed_slice(),
                );
                let visible = demanded_bytes.slice(..visible_len);
                let mut windows = self.ahead.windows.lock().unwrap();
                *windows.slot(Some(chunk_end), budget.slots) = Some(ReadWindow {
                    start,
                    bytes: demanded_bytes,
                });
                Self::install_prefetch_items(
                    &mut windows,
                    budget,
                    wave.into_iter()
                        .skip(1)
                        .map(|item| item.target)
                        .zip(fetched_iter),
                );
                #[cfg(test)]
                assert!(
                    windows.retained_bytes() <= self.max_window_retained_bytes(budget),
                    "retained window bytes {} exceeded budget {}",
                    windows.retained_bytes(),
                    self.max_window_retained_bytes(budget)
                );
                return Ok(visible);
            }
        }
        let fetch_end = budget
            .filter(|budget| budget.fill_on_continued_miss)
            .map_or(range.end, |budget| {
                self.window_end(start, chunk_end, budget)
            });
        // This slot does not overlap the demand. Release it before
        // charging another window to the same slot.
        *windows.slot(budget.map(|_| chunk_end), budget.map_or(0, |b| b.slots)) = None;
        let bytes = Bytes::from(
            self.fetch(start..fetch_end, ParquetRangePath::Window)?
                .into_boxed_slice(),
        );
        // A header stream can outlive replacement of this slot. Return
        // only the small requested prefix for the stream to copy.
        let visible = bytes.slice(..visible_len);
        *windows.slot(budget.map(|_| chunk_end), budget.map_or(0, |b| b.slots)) =
            Some(ReadWindow { start, bytes });
        Ok(visible)
    }

    // Only grow when an exact body consumes a buffered prefix and needs
    // more bytes from the same projected chunk. Keep the old bytes until
    // the extended range completes and passes the usual validation.
    fn grow_window(
        &self,
        window: &mut ReadWindow,
        body: Range<u64>,
        chunk_end: u64,
        budget: WindowBudget,
    ) -> Result<Option<Bytes>, StorageError> {
        let window_end = window.end();
        if body.start < window.start || body.start >= window_end || body.end <= window_end {
            return Ok(None);
        }
        let window_cap = budget.bytes_per_slot;
        // On first demand, spend the larger tail only when this read can
        // finish the projected chunk within one retained window, unless
        // fill_on_continued_miss has already admitted full-slot refills.
        let can_finish = chunk_end.saturating_sub(body.end) <= PARQUET_FINISH_TAIL
            && chunk_end - body.start <= window_cap;
        let probe_cap = if !budget.fill_on_continued_miss
            && window.bytes.len() as u64 <= PARQUET_READ_AHEAD
            && !can_finish
        {
            PARQUET_GROWTH_PROBE
        } else {
            window_cap
        };
        let fetch_end = body
            .end
            .saturating_add(probe_cap)
            .min(body.start.saturating_add(window_cap))
            .min(chunk_end);
        if fetch_end <= body.end {
            return Ok(None);
        }
        let length = addressable(body.end - body.start, "Parquet range length")?;
        let prefix =
            &window.bytes[addressable(body.start - window.start, "Parquet window offset")?..];
        let suffix = self.fetch(window_end..fetch_end, ParquetRangePath::Window)?;
        let bytes = Bytes::from(prepend_range(suffix, prefix).into_boxed_slice());
        read_profile::add_exact_overlap(prefix.len() as u64, 0);
        // A decoder can retain the exact page after advancing this slot.
        // Give it just that page so it cannot pin the speculative allocation.
        let result = Bytes::copy_from_slice(&bytes[..length]);
        *window = ReadWindow {
            start: body.start,
            bytes,
        };
        Ok(Some(result))
    }

    fn grow_window_prefetch(
        &self,
        body: Range<u64>,
        chunk_end: u64,
        budget: WindowBudget,
    ) -> Result<Option<Bytes>, StorageError> {
        let Some(demanded) = self.chunk_for(body.start) else {
            return Ok(None);
        };
        let mut windows = self.ahead.windows.lock().unwrap();
        let Some(existing) = windows.find_slot(chunk_end) else {
            return Ok(None);
        };
        let window_start = existing.start;
        let window_end = existing.end();
        let old_len = existing.bytes.len() as u64;
        if body.start < window_start || body.start >= window_end || body.end <= window_end {
            return Ok(None);
        }
        let length = addressable(body.end - body.start, "Parquet range length")?;
        let prefix = existing
            .bytes
            .slice(addressable(body.start - window_start, "Parquet window offset")?..);
        let fetch_end = body
            .start
            .saturating_add(budget.bytes_per_slot)
            .min(chunk_end);
        if fetch_end <= body.end {
            return Ok(None);
        }
        if let Some(chunks) = self.ahead.projected_chunks.get() {
            windows.prune_completed(
                chunks,
                self.ahead.chunk_groups.get().map(Vec::as_slice),
                demanded.group,
            );
        }
        let new_demanded_len = fetch_end - body.start;
        let projected_retained = windows
            .retained_bytes()
            .saturating_sub(old_len)
            .saturating_add(new_demanded_len);
        let mut wave = vec![PrefetchItem {
            range: window_end..fetch_end,
            target: PrefetchTarget::ExtendSlot {
                chunk_end,
                cursor: body.start,
                prev_end: window_end,
            },
        }];
        self.plan_sibling_and_lookahead_wave(
            &windows,
            budget,
            demanded,
            fetch_end,
            projected_retained,
            &mut wave,
        );
        drop(windows);

        let ranges: Vec<Range<u64>> = wave.iter().map(|item| item.range.clone()).collect();
        let fetched = self.fetch_ranges_concurrent(&ranges, RangeBatch::Window)?;
        let mut fetched_iter = fetched.into_iter();
        let suffix = fetched_iter
            .next()
            .expect("wave always starts with demanded range");

        let mut windows = self.ahead.windows.lock().unwrap();
        let slot = windows.slot(Some(chunk_end), budget.slots);
        let bytes = Bytes::from(prepend_range(suffix, &prefix).into_boxed_slice());
        read_profile::add_exact_overlap(prefix.len() as u64, 0);
        let result = Bytes::copy_from_slice(&bytes[..length]);
        *slot = Some(ReadWindow {
            start: body.start,
            bytes,
        });
        windows.advance_cursor(chunk_end, body.end);
        Self::install_prefetch_items(
            &mut windows,
            budget,
            wave.into_iter()
                .skip(1)
                .map(|item| item.target)
                .zip(fetched_iter),
        );
        #[cfg(test)]
        assert!(
            windows.retained_bytes() <= self.max_window_retained_bytes(budget),
            "retained window bytes {} exceeded budget {}",
            windows.retained_bytes(),
            self.max_window_retained_bytes(budget)
        );
        Ok(Some(result))
    }

    fn read_touching_pair(&self, demand: Range<u64>) -> Result<Option<Bytes>, StorageError> {
        let Some(pairs) = self.ahead.touching_pairs.get() else {
            return Ok(None);
        };
        let Some(index) = pairs
            .iter()
            .position(|pair| pair.range.contains(&demand.start))
        else {
            return Ok(None);
        };
        let pair = &pairs[index];
        if demand.end > pair.range.end {
            return self
                .fetch(demand, ParquetRangePath::Exact)
                .map(Bytes::from)
                .map(Some);
        }
        if let Some(missing) = pair.missing() {
            let concurrency = self
                .io
                .range_prefetch_concurrency
                .clamp(1, PG_DATALAKE_RANGE_PREFETCH_MAX);
            if concurrency == 1 {
                pair.complete(self.fetch(missing, ParquetRangePath::Coalesced)?);
            } else {
                let mut targets = vec![pair];
                let mut ranges = vec![missing];
                for (i, candidate) in pairs.iter().enumerate() {
                    if targets.len() >= concurrency {
                        break;
                    }
                    if i != index {
                        if let Some(range) = candidate.missing() {
                            targets.push(candidate);
                            ranges.push(range);
                        }
                    }
                }
                let fetched = self.fetch_ranges_concurrent(&ranges, RangeBatch::Touching)?;
                for (target, data) in targets.into_iter().zip(fetched) {
                    target.complete(data);
                }
            }
        }
        let bytes = pair.bytes.lock().unwrap();
        let start = addressable(demand.start - pair.range.start, "Parquet pair offset")?;
        let end = addressable(demand.end - pair.range.start, "Parquet pair offset")?;
        // A retained decoder page must not keep both compressed chunks alive.
        Ok(Some(Bytes::copy_from_slice(&bytes[start..end])))
    }

    fn chunk_for(&self, start: u64) -> Option<ProjectedChunk> {
        let chunks = self.ahead.projected_chunks.get()?;
        let index = chunks.partition_point(|chunk| chunk.start <= start);
        let idx = index.checked_sub(1)?;
        let range = &chunks[idx];
        (start < range.end).then(|| ProjectedChunk {
            start: range.start,
            end: range.end,
            group: self
                .ahead
                .chunk_groups
                .get()
                .and_then(|g| g.get(idx).copied())
                .unwrap_or(0),
        })
    }

    fn chunk_end(&self, start: u64) -> Option<u64> {
        self.chunk_for(start).map(|chunk| chunk.end)
    }
}

fn prepend_range(mut suffix: Vec<u8>, prefix: &[u8]) -> Vec<u8> {
    let suffix_len = suffix.len();
    suffix.reserve_exact(prefix.len());
    suffix.resize(suffix_len + prefix.len(), 0);
    suffix.copy_within(..suffix_len, prefix.len());
    suffix[..prefix.len()].copy_from_slice(prefix);
    suffix
}

type PhysicalChunk = (Range<u64>, usize, bool);

/// Visit all nonempty physical chunks, including unprojected ones.
/// An invalid offset or an external file disables the entire index.
fn visit_chunks(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    data_end: u64,
    mut visit: impl FnMut(PhysicalChunk),
) -> bool {
    for (group_index, group) in metadata.row_groups().iter().enumerate() {
        for (index, column) in group.columns().iter().enumerate() {
            if column.file_path().is_some() {
                return false;
            }
            let offset = column
                .dictionary_page_offset()
                .unwrap_or_else(|| column.data_page_offset());
            let (Ok(start), Ok(size)) = (
                u64::try_from(offset),
                u64::try_from(column.compressed_size()),
            ) else {
                return false;
            };
            let Some(end) = start.checked_add(size) else {
                return false;
            };
            if start < 4 || end > data_end {
                return false;
            }
            if start < end {
                visit((start..end, group_index, projection.leaf_included(index)));
            }
        }
    }
    true
}

fn sorted_chunks(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    data_end: u64,
    capacity: usize,
) -> Vec<PhysicalChunk> {
    let mut chunks = Vec::with_capacity(capacity);
    if !visit_chunks(metadata, projection, data_end, |chunk| chunks.push(chunk)) {
        return Vec::new();
    }
    chunks.sort_unstable_by_key(|(range, _, _)| range.start);
    if chunks
        .windows(2)
        .any(|pair| pair[0].0.end > pair[1].0.start)
    {
        return Vec::new();
    }
    chunks
}

/// Index physical chunks inside the data section. Keep the ordinary reader
/// if a speculative read cannot stay inside a proved column chunk.
pub(crate) fn projected_chunks_with_groups(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    data_end: u64,
) -> (Vec<Range<u64>>, Vec<usize>) {
    let mut ranges = Vec::new();
    let mut groups = Vec::new();
    for (range, group, included) in sorted_chunks(metadata, projection, data_end, 0) {
        if included {
            ranges.push(range);
            groups.push(group);
        }
    }
    (ranges, groups)
}

#[cfg(feature = "host-integration")]
fn helper_chunk_bytes(scratch: usize, projected: usize) -> Option<(u64, u64)> {
    use std::alloc::Layout;
    let temporary = Layout::array::<PhysicalChunk>(scratch).ok()?.size();
    let ranges = Layout::array::<Range<u64>>(projected).ok()?.size();
    let groups = Layout::array::<usize>(projected).ok()?.size();
    Some((
        u64::try_from(temporary).ok()?,
        u64::try_from(ranges.checked_add(groups)?).ok()?,
    ))
}

impl ReadAhead {
    /// Most physical layouts keep each row group together. Only narrow
    /// to a contiguous interval if the installed group numbers prove it.
    fn group_chunks<'a>(
        &'a self,
        chunks: &'a [Range<u64>],
        group: usize,
    ) -> impl Iterator<Item = ProjectedChunk> + 'a {
        let groups = self.chunk_groups.get();
        let bounds = match groups {
            Some(ids)
                if ids.len() == chunks.len()
                    && *self.ordered_groups.get_or_init(|| ids.is_sorted()) =>
            {
                ids.partition_point(|&g| g < group)..ids.partition_point(|&g| g <= group)
            }
            _ => 0..chunks.len(),
        };
        bounds.filter_map(move |index| {
            let id = groups.and_then(|ids| ids.get(index)).copied().unwrap_or(0);
            (id == group).then(|| ProjectedChunk {
                start: chunks[index].start,
                end: chunks[index].end,
                group,
            })
        })
    }

    fn install_chunks(&self, (ranges, groups): (Vec<Range<u64>>, Vec<usize>)) -> &[Range<u64>] {
        let _ = self.chunk_groups.set(groups);
        self.projected_chunks.get_or_init(|| ranges)
    }

    #[cfg(feature = "host-integration")]
    fn helper_chunks(
        &self,
        metadata: &ParquetMetaData,
        projection: &ProjectionMask,
        data_end: u64,
    ) -> Result<&[Range<u64>], StorageError> {
        let duplicate = || StorageError::Decode("helper chunk map already initialized".into());
        if self.projected_chunks.get().is_some() {
            return Err(duplicate());
        }
        let mut physical = 0usize;
        let mut projected = 0usize;
        let mut ordered = true;
        let mut previous_end = 0;
        let valid = visit_chunks(metadata, projection, data_end, |(range, _, included)| {
            // A saturated count fails its layout check before allocation.
            physical = physical.saturating_add(1);
            projected = projected.saturating_add(usize::from(included));
            ordered &= previous_end <= range.start;
            previous_end = range.end;
        });
        if !valid || projected == 0 {
            return Ok(self.install_chunks(Default::default()));
        }
        // Already ordered, disjoint chunks need no temporary array. Otherwise
        // sort every nonempty range to detect overlap with hidden columns.
        let (scratch, retained) = helper_chunk_bytes(if ordered { 0 } else { physical }, projected)
            .ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper chunk map too large".into())
            })?;
        let _scratch = ExecutionPermit::take(scratch)?;
        let sorted = if ordered {
            None
        } else {
            let sorted = sorted_chunks(metadata, projection, data_end, physical);
            if sorted.is_empty() {
                return Ok(self.install_chunks(Default::default()));
            }
            Some(sorted)
        };
        self.chunk_credit
            .set(ExecutionPermit::take(retained)?)
            .map_err(|_| duplicate())?;
        let mut ranges = Vec::with_capacity(projected);
        let mut groups = Vec::with_capacity(projected);
        let append = |(range, group, included): PhysicalChunk| {
            if included {
                ranges.push(range);
                groups.push(group);
            }
        };
        if let Some(sorted) = sorted {
            sorted.into_iter().for_each(append);
        } else {
            // The immutable footer and mask were validated above.
            visit_chunks(metadata, projection, data_end, append);
        }
        Ok(self.install_chunks((ranges, groups)))
    }
}

#[cfg(test)]
fn projected_chunks(
    metadata: &ParquetMetaData,
    projection: &ProjectionMask,
    data_end: u64,
) -> Vec<Range<u64>> {
    projected_chunks_with_groups(metadata, projection, data_end).0
}

impl Length for RangedReader {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for RangedReader {
    type T = RangedSeqRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(RangedSeqRead {
            reader: self.clone(),
            pos: start,
            readahead_end: self.chunk_end(start),
            buffer: Bytes::new(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let end = start
            .checked_add(length as u64)
            .filter(|end| *end <= self.len)
            .ok_or_else(|| ParquetError::EOF("Parquet object range is outside the file".into()))?;
        if let Some(budget) = &self.read_budget {
            return self
                .fetch_funded(budget, start..end, ParquetRangePath::Exact)
                .map_err(|error| ParquetError::External(Box::new(error)));
        }
        if let Some(bytes) = self
            .read_touching_pair(start..end)
            .map_err(|error| ParquetError::External(Box::new(error)))?
        {
            return Ok(bytes);
        }
        let external = |e| ParquetError::External(Box::new(e));
        let budget = self.ahead.growth.get().copied();
        let tracked_chunk = self.chunk_end(start);
        let key = budget.and(tracked_chunk);
        // Check queued contiguous lookahead windows before growing or hitting the wire.
        if let (Some(chunk_end), Some(budget)) = (key, budget) {
            if let Some(bytes) =
                self.read_queued_lookahead(start..end, length, chunk_end, budget)?
            {
                return Ok(bytes);
            }
        }
        if self.prefetch_enabled() {
            if let (Some(chunk_end), Some(budget)) = (key, budget) {
                if let Some(grown) = self
                    .grow_window_prefetch(start..end, chunk_end, budget)
                    .map_err(external)?
                {
                    return Ok(grown);
                }
            }
        }
        let mut windows = self.ahead.windows.lock().unwrap();
        let last = windows.slot(key, budget.map_or(0, |b| b.slots));
        if let (Some(chunk_end), Some(window), Some(budget)) = (key, last.as_mut(), budget) {
            if let Some(grown) = self
                .grow_window(window, start..end, chunk_end, budget)
                .map_err(external)?
            {
                windows.advance_cursor(chunk_end, end);
                return Ok(grown);
            }
        }
        let overlap = last
            .as_ref()
            .and_then(|window| window.intersection(start..end));
        if overlap.is_none() {
            if let (Some(chunk_end), Some(budget)) =
                (key, budget.filter(|b| b.fill_on_continued_miss))
            {
                let fetch_end = start.saturating_add(budget.bytes_per_slot).min(chunk_end);
                if fetch_end > end {
                    *last = None;
                    let bytes = Bytes::from(
                        self.fetch(start..fetch_end, ParquetRangePath::Window)
                            .map_err(external)?
                            .into_boxed_slice(),
                    );
                    let result = Bytes::copy_from_slice(&bytes[..length]);
                    *windows.slot(Some(chunk_end), budget.slots) =
                        Some(ReadWindow { start, bytes });
                    windows.advance_cursor(chunk_end, end);
                    return Ok(result);
                }
            }
        }
        if let Some(chunk_end) = tracked_chunk.filter(|_| self.io.range_prefetch_concurrency > 1) {
            windows.advance_cursor(chunk_end, end);
        }
        drop(windows);
        self.read_around_overlap(start..end, length, overlap, key.is_some())
    }
}

impl RangedReader {
    /// Serve an exact read that runs past the chunk's window from the queued
    /// lookahead windows behind it, or make the queued window that covers the
    /// read the current one. `None` leaves the read to the caller.
    fn read_queued_lookahead(
        &self,
        range: Range<u64>,
        length: usize,
        chunk_end: u64,
        budget: WindowBudget,
    ) -> parquet::errors::Result<Option<Bytes>> {
        let Range { start, end } = range;
        let external = |e| ParquetError::External(Box::new(e));
        let mut windows = self.ahead.windows.lock().unwrap();
        let needs_stitch = windows
            .find_slot(chunk_end)
            .is_some_and(|w| start >= w.start && start < w.end() && end > w.end());
        if needs_stitch {
            let first_end = windows.find_slot(chunk_end).unwrap().end();
            if let Some(next) = windows.take_contiguous_queued(chunk_end, first_end) {
                let prefix = {
                    let w = windows.find_slot(chunk_end).unwrap();
                    let offset =
                        addressable(start - w.start, "Parquet window offset").map_err(external)?;
                    w.bytes.slice(offset..)
                };
                let mut assembled = Vec::with_capacity(length);
                assembled.extend_from_slice(&prefix);
                let mut current_window = next;
                loop {
                    let left = end - (start + assembled.len() as u64);
                    let held = current_window.bytes.len();
                    let take = usize::try_from(left).map_or(held, |left| left.min(held));
                    assembled.extend_from_slice(&current_window.bytes[..take]);
                    let covered = start + assembled.len() as u64;
                    if covered >= end {
                        *windows.slot(Some(chunk_end), budget.slots) = Some(current_window);
                        windows.advance_cursor(chunk_end, end);
                        read_profile::add_exact_overlap(length as u64, 0);
                        return Ok(Some(Bytes::from(assembled)));
                    }
                    if let Some(more) =
                        windows.take_contiguous_queued(chunk_end, current_window.end())
                    {
                        current_window = more;
                    } else {
                        let missing_start = current_window.end();
                        *windows.slot(Some(chunk_end), budget.slots) = Some(current_window);
                        drop(windows);
                        let tail = self
                            .fetch(missing_start..end, ParquetRangePath::Exact)
                            .map_err(external)?;
                        let overlap_len = assembled.len() as u64;
                        assembled.extend_from_slice(&tail);
                        read_profile::add_exact_overlap(overlap_len, 0);
                        self.ahead
                            .windows
                            .lock()
                            .unwrap()
                            .advance_cursor(chunk_end, end);
                        return Ok(Some(Bytes::from(assembled)));
                    }
                }
            }
        }
        if windows
            .find_slot(chunk_end)
            .is_none_or(|w| w.intersection(start..end).is_none())
        {
            if let Some(queued) = windows.take_queued_covering(chunk_end, start) {
                *windows.slot(Some(chunk_end), budget.slots) = Some(queued);
            }
        }
        Ok(None)
    }

    /// Finish an exact read around the part of it that a window holds. A
    /// `tracked` read copies a wholly held range out of its window.
    fn read_around_overlap(
        &self,
        range: Range<u64>,
        length: usize,
        overlap: Option<(u64, Bytes)>,
        tracked: bool,
    ) -> parquet::errors::Result<Bytes> {
        let Range { start, end } = range;
        let external = |e| ParquetError::External(Box::new(e));
        let fetch = |range| self.fetch(range, ParquetRangePath::Exact).map_err(external);
        let Some((buffer_start, bytes)) = overlap else {
            return fetch(start..end).map(Bytes::from);
        };
        if bytes.len() == length {
            read_profile::add_exact_overlap(length as u64, 0);
            return Ok(if tracked {
                Bytes::copy_from_slice(&bytes)
            } else {
                bytes
            });
        }
        let buffer_end = buffer_start + bytes.len() as u64;
        let reuse_overlap = buffer_start == start || buffer_end == end;
        let result = if buffer_start == start {
            // Forward reads grow the existing suffix allocation by at most
            // one window rather than allocating a second full page body.
            prepend_range(fetch(buffer_end..end)?, &bytes)
        } else if buffer_end == end {
            let mut result = fetch(start..buffer_start)?;
            result.reserve_exact(bytes.len());
            result.extend_from_slice(&bytes);
            result
        } else {
            // A strict interior overlap would require two allocations and
            // two GETs. One exact GET repeats at most the small window.
            fetch(start..end)?
        };
        let overlap_len = bytes.len() as u64;
        if reuse_overlap {
            read_profile::add_exact_overlap(overlap_len, 0);
        } else {
            read_profile::add_exact_overlap(0, overlap_len);
        }
        Ok(Bytes::from(result))
    }
}

struct RangedSeqRead {
    reader: RangedReader,
    pos: u64,
    readahead_end: Option<u64>,
    buffer: Bytes,
}

impl StdRead for RangedSeqRead {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.pos >= self.reader.len {
            return Ok(0);
        }
        if self.buffer.is_empty() {
            self.buffer = if let Some(budget) = &self.reader.read_budget {
                // A stream can outlive its initial chunk. Recheck the current
                // position at each refill. Outside a projected chunk serve
                // only the caller's demand, without retaining a header.
                let size = self
                    .reader
                    .chunk_end(self.pos)
                    .map_or_else(
                        || (buf.len() as u64).min(self.reader.len - self.pos),
                        |end| end - self.pos,
                    )
                    .min(PARQUET_READ_AHEAD);
                self.reader
                    .fetch_funded(
                        budget,
                        self.pos..self.pos + size,
                        ParquetRangePath::SequentialExact,
                    )
                    .map_err(io::Error::other)?
            } else if let Some(end) = self.readahead_end.filter(|end| self.pos < *end) {
                let window_end = self.pos
                    + PARQUET_READ_AHEAD
                        .min(end - self.pos)
                        .min(self.reader.io.range_ceiling());
                let demand = self.pos..window_end;
                if let Some(bytes) = self
                    .reader
                    .read_touching_pair(demand.clone())
                    .map_err(io::Error::other)?
                {
                    bytes
                } else {
                    let bytes = self
                        .reader
                        .fill_window(demand, end)
                        .map_err(io::Error::other)?;
                    // A page header stream can outlive a slot replacement by
                    // get_bytes. Retain at most its own small header buffer.
                    if self.reader.ahead.growth.get().is_some() {
                        Bytes::copy_from_slice(&bytes)
                    } else {
                        bytes
                    }
                }
            } else {
                // The chunk boundary clips speculation only. A reader
                // remains a sequential view through the end of the file.
                let end = self.pos + (buf.len() as u64).min(self.reader.len - self.pos);
                Bytes::from(
                    self.reader
                        .fetch(self.pos..end, ParquetRangePath::SequentialExact)
                        .map_err(io::Error::other)?,
                )
            };
        }
        let count = buf.len().min(self.buffer.len());
        buf[..count].copy_from_slice(&self.buffer.split_to(count));
        self.pos += count as u64;
        Ok(count)
    }
}

/// A decoded cell of one row.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CellValue {
    Null,
    Bool(bool),
    Int64(i64),
    /// Microseconds since the epoch, UTC (Iceberg timestamp semantics,
    /// doc 05 §4; nanosecond sources are truncated). The C/FDW side renders
    /// this as an ISO string for the type input function.
    TimestampMicros(i64),
    Float64(f64),
    Str(String),
    Bytes(Vec<u8>),
}

/// Format micros-since-epoch UTC as `YYYY-MM-DD HH:MM:SS.ffffff+00`
/// (proleptic Gregorian civil-from-days, no external deps).
#[must_use]
pub fn format_timestamp_micros(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let sub = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let (ymd, bc) = pg_year_month_day(y, m, d);
    let text = format!(
        "{ymd} {h:02}:{mi:02}:{s:02}.{f:06}+00",
        h = secs_of_day / 3600,
        mi = (secs_of_day % 3600) / 60,
        s = secs_of_day % 60,
        f = sub
    );
    // PostgreSQL's parser takes `BC` as its own field, wherever it stands;
    // keep it last so the time and offset stay contiguous
    if bc {
        format!("{text} BC")
    } else {
        text
    }
}

/// The ONE place that decides how a year before 1 CE is spelled (#183):
/// `civil_from_days` yields astronomical years (year 0 = 1 BC, negative =
/// earlier), which PostgreSQL rejects — it has no year 0 and wants `1 - y`
/// with a ` BC` suffix instead of a minus sign. Returns the `YYYY-MM-DD`
/// part and whether ` BC` applies; callers append the suffix where their
/// grammar takes it (dates: right after the day; timestamps: last).
#[must_use]
pub(crate) fn pg_year_month_day(y: i64, m: u32, d: u32) -> (String, bool) {
    if y >= 1 {
        (format!("{y:04}-{m:02}-{d:02}"), false)
    } else {
        (format!("{:04}-{m:02}-{d:02}", 1 - y), true)
    }
}

/// Days since 1970-01-01 as PostgreSQL date text, `YYYY-MM-DD` or
/// `YYYY-MM-DD BC` — the shared date renderer for the per-row path
/// (`cell_from_arrow`), the parquet batch fallback (`format_date32`) and
/// the staged-delta / write-side renderer (`writer::format_date_days`).
#[must_use]
pub fn format_pg_date_days(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    let (ymd, bc) = pg_year_month_day(y, m, d);
    if bc {
        format!("{ymd} BC")
    } else {
        ymd
    }
}

/// Format days-since-1970 as PostgreSQL date text (identical bytes to
/// `cell_from_arrow`'s Date32 branch — both go through
/// `format_pg_date_days`, so the batch fallback and the per-row path spell
/// BC the same way, #183).
#[must_use]
pub fn format_date32(days: i32) -> String {
    format_pg_date_days(i64::from(days))
}

/// Format an f64 exactly as the per-row renderer does (shortest repr).
#[must_use]
pub fn format_f64(v: f64) -> String {
    v.to_string()
}

/// Postgres `bytea` hex text form (`\x` followed by two hex digits per byte),
/// matching `byteaout` so the per-row renderer and the batch text path agree.
#[must_use]
pub fn hex_escape_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(2 + bytes.len() * 2);
    hex.push_str("\\x");
    for x in bytes {
        let _ = write!(hex, "{x:02x}");
    }
    hex
}

/// Howard Hinnant's `civil_from_days` algorithm (days since 1970-01-01).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    // day of era [0, 146096]: the mask keeps all 18 bits it can take
    let doe = (z.rem_euclid(146_097).unsigned_abs() & 0x3_ffff) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365; // [0, 399]
    let y = i64::from(yoe) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

mod equality;
pub(crate) use equality::ByteKey;

/// One equality-delete tuple: a data row dies when every listed column
/// matches this entry's value (slice 20, doc 07). `sequence_number` is the
/// delete file's effective sequence — it applies only to data files with a
/// strictly lower sequence (Iceberg v2 applicability).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EqDeleteMatch {
    pub columns: Vec<String>,
    pub values: Vec<CellValue>,
    pub sequence_number: i64,
}

/// Delete filters applied while iterating rows of one data file (slice 20).
#[derive(Debug, Default, Clone)]
pub struct RowDeletes {
    /// Absolute row positions to skip — v2 position deletes for THIS data
    /// file (keyed per file at load time).
    pub positions: std::collections::BTreeSet<u64>,
    deletion_vector: Option<std::sync::Arc<roaring::RoaringTreemap>>,
    check_position_bounds: bool,
    /// Equality delete tuples applicable to this data file.
    pub equality: Vec<EqDeleteMatch>,
    /// Their key columns that hold bytes.
    byte_keys: BTreeMap<String, ByteKey>,
    /// Why the deletes of this file cannot be applied. The open reports it,
    /// unless the footer shows that the file has no row to delete from.
    refused: Option<String>,
}

impl RowDeletes {
    pub(crate) fn refused(reason: String) -> Self {
        Self {
            refused: Some(reason),
            ..Self::default()
        }
    }

    /// The positions and the deletion vector as one set, to apply them.
    fn set(&self) -> DeleteSet<'_> {
        DeleteSet {
            positions: &self.positions,
            vector: self.deletion_vector.as_deref(),
        }
    }
}

/// Every deleted position of one data file, whether a position delete or
/// the deletion vector names it. A view: the two stay as they were loaded.
struct DeleteSet<'a> {
    positions: &'a BTreeSet<u64>,
    vector: Option<&'a roaring::RoaringTreemap>,
}

impl<'a> DeleteSet<'a> {
    fn is_empty(&self) -> bool {
        self.positions.is_empty() && self.vector.is_none()
    }

    fn contains(&self, position: u64) -> bool {
        self.positions.contains(&position)
            || self.vector.is_some_and(|vector| vector.contains(position))
    }

    /// Whether to look up each of the `kept` rows of a mask, rather than to
    /// walk over the deletes of `range`, which is the batch. Either way
    /// clears the same rows, and the counts say which costs less. A vector
    /// knows how many deletes the batch has. The position deletes do not
    /// without a walk: at most all of the file's, and at most one per row.
    fn prefers_lookups(&self, kept: usize, range: std::ops::RangeInclusive<u64>) -> bool {
        let kept = kept as u64;
        let rows = (range.end() - range.start()).saturating_add(1);
        let in_vector = self.vector.map_or(0, |bits| bits.range_cardinality(range));
        let in_positions = (self.positions.len() as u64).min(rows);
        let (lookups, steps) = if in_positions == 0 {
            VECTOR_LOOKUP
        } else {
            POSITION_LOOKUP
        };
        kept * steps <= (in_positions + in_vector) * lookups
    }

    /// The deleted positions of `range`, ascending, each of them once.
    fn walk(&self, range: std::ops::RangeInclusive<u64>) -> DeleteWalk<'a> {
        let vector = self.vector.map(|vector| {
            let mut bits = vector.iter();
            bits.advance_to(*range.start());
            bits.peekable()
        });
        DeleteWalk {
            last: *range.end(),
            positions: self.positions.range(range).copied().peekable(),
            vector,
        }
    }
}

struct DeleteWalk<'a> {
    positions: std::iter::Peekable<std::iter::Copied<std::collections::btree_set::Range<'a, u64>>>,
    vector: Option<std::iter::Peekable<roaring::treemap::Iter<'a>>>,
    last: u64,
}

impl Iterator for DeleteWalk<'_> {
    type Item = u64;

    fn next(&mut self) -> Option<u64> {
        let position = self.positions.peek().copied();
        let bit = self
            .vector
            .as_mut()
            .and_then(|bits| bits.peek().copied())
            .filter(|&bit| bit <= self.last);
        let next = match (position, bit) {
            (Some(position), Some(bit)) => position.min(bit),
            (position, bit) => position.or(bit)?,
        };
        if position == Some(next) {
            self.positions.next();
        }
        if bit == Some(next) {
            self.vector.as_mut().and_then(Iterator::next);
        }
        Some(next)
    }
}

/// Lookups that cost about as much as steps of a walk over the same deletes:
/// one and eight for position deletes, two and three for a deletion vector.
/// These are estimates, and a wrong one costs time, never a row.
const POSITION_LOOKUP: (u64, u64) = (1, 8);
const VECTOR_LOOKUP: (u64, u64) = (2, 3);

/// The rows that are left of `keep`, or of all `rows` rows of a batch, as
/// deletes clear them. Nothing is built before the first row is cleared, and
/// then one mask, whichever step clears.
struct KeptRows<'a> {
    keep: Option<&'a arrow::buffer::BooleanBuffer>,
    rows: usize,
    left: Option<arrow::array::BooleanBufferBuilder>,
}

impl KeptRows<'_> {
    fn clear(&mut self, row: usize) {
        let (keep, rows) = (self.keep, self.rows);
        self.left
            .get_or_insert_with(|| {
                let mut bits = arrow::array::BooleanBufferBuilder::new(rows);
                match keep {
                    // A mask may start at any bit of its buffer.
                    Some(keep) => bits.append_buffer(keep),
                    None => bits.append_n(rows, true),
                }
                bits
            })
            .set_bit(row, false);
    }

    /// Whether a row that `keep` holds is still left.
    fn has(&self, row: usize) -> bool {
        self.left.as_ref().is_none_or(|left| left.get_bit(row))
    }

    /// The rows left, or `None` when no row was cleared.
    fn finish(self) -> Option<arrow::buffer::BooleanBuffer> {
        self.left.map(|mut left| left.finish())
    }
}

// A batch has at most `decode_batch_rows` rows, far below this limit.
fn row_index(row: usize) -> Result<u32, StorageError> {
    u32::try_from(row).map_err(|_| StorageError::Decode("Parquet batch row exceeds 32 bits".into()))
}

/// serde shim: `Arc<RoaringTreemap>` has no Serialize/Deserialize itself, but
/// the bitmap does; serialize the map of bitmaps and re-wrap in Arc on the way
/// out (parallel-plan export/import only).
mod arc_roaring_map {
    type ArcBitmapMap =
        std::collections::BTreeMap<String, (i64, std::sync::Arc<roaring::RoaringTreemap>)>;
    type BitmapMap = std::collections::BTreeMap<String, (i64, roaring::RoaringTreemap)>;

    pub fn serialize<S: serde::Serializer>(m: &ArcBitmapMap, s: S) -> Result<S::Ok, S::Error> {
        use serde::Serialize;
        let plain: BitmapMap = m
            .iter()
            .map(|(k, (seq, bm))| (k.clone(), (*seq, (**bm).clone())))
            .collect();
        plain.serialize(s)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<ArcBitmapMap, D::Error> {
        use serde::Deserialize;
        let raw: BitmapMap = BitmapMap::deserialize(d)?;
        Ok(raw
            .into_iter()
            .map(|(k, (seq, bm))| (k, (seq, std::sync::Arc::new(bm))))
            .collect())
    }
}

/// Delete files loaded for one scan (session-level); sliced into a
/// per-data-file [`RowDeletes`] at rows-open time.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct LoadedDeletes {
    /// data file path -> (delete sequence -> deleted absolute positions).
    /// Per-sequence so `for_task` can enforce v2 applicability: a position
    /// delete with sequence N applies to data files with sequence <= N
    /// (13-review blocker #5 — path/position alone over-applies when a
    /// path is reused by a later write).
    pub positions_by_file: std::collections::BTreeMap<
        String,
        std::collections::BTreeMap<i64, std::collections::BTreeSet<u64>>,
    >,
    #[serde(with = "arc_roaring_map")]
    pub(crate) deletion_vectors:
        std::collections::BTreeMap<String, (i64, std::sync::Arc<roaring::RoaringTreemap>)>,
    pub(crate) scoped_v3: bool,
    /// Every equality delete in this scan uses an unpartitioned delete spec.
    pub(crate) global_equality: bool,
    /// equality delete tuples (from every eq delete file of the snapshot)
    pub equality: Vec<EqDeleteMatch>,
    /// The key columns of these tuples that hold bytes.
    pub(crate) byte_keys: BTreeMap<String, ByteKey>,
}

impl LoadedDeletes {
    fn applicable_deletion_vector(
        &self,
        file_path: &str,
        sequence: i64,
    ) -> Option<&std::sync::Arc<roaring::RoaringTreemap>> {
        self.deletion_vectors
            .get(file_path)
            .filter(|(delete_sequence, _)| *delete_sequence >= sequence)
            .map(|(_, bitmap)| bitmap)
    }

    /// This proof is available only for a scoped v3 plan containing DVs alone.
    #[cfg(feature = "host-integration")]
    pub(crate) fn v3_position_is_live(
        &self,
        file_path: &str,
        sequence: i64,
        position: u64,
    ) -> bool {
        self.scoped_v3
            && self.positions_by_file.is_empty()
            && self.equality.is_empty()
            && self
                .applicable_deletion_vector(file_path, sequence)
                .is_none_or(|bitmap| !bitmap.contains(position))
    }

    /// The delete set for one data file. Applicability rules (doc 07,
    /// slice 20): position deletes are file-scoped (exact path match);
    /// equality deletes apply to data files with a strictly lower sequence
    /// number. Scoped admission verifies that equality deletes are global.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when `partitioned` is set and the loaded
    /// equality deletes are not known to be global.
    pub fn for_task(
        &self,
        file_path: &str,
        task_sequence_number: i64,
        partitioned: bool,
    ) -> Result<RowDeletes, StorageError> {
        if partitioned && !self.global_equality && !self.equality.is_empty() {
            return Err(StorageError::Config(format!(
                "equality deletes on partitioned data file {file_path} are not supported yet \
                 (partition-scoped application is a later M1 slice)"
            )));
        }
        let deletion_vector = self
            .applicable_deletion_vector(file_path, task_sequence_number)
            .cloned();
        // An applicable DV already represents the inherited position deletes.
        let mut positions = std::collections::BTreeSet::new();
        if deletion_vector.is_none() {
            if let Some(by_seq) = self.positions_by_file.get(file_path) {
                for (_, set) in by_seq.range(task_sequence_number..) {
                    positions.extend(set.iter().copied());
                }
            }
        }
        Ok(RowDeletes {
            positions,
            deletion_vector,
            check_position_bounds: self.scoped_v3,
            equality: self
                .equality
                .iter()
                .filter(|m| m.sequence_number > task_sequence_number)
                .cloned()
                .collect(),
            byte_keys: self.byte_keys.clone(),
            refused: None,
        })
    }
}

/// Typed batch view kinds (M3-R1, 13-review perf #3). The discriminants
/// are the numbers C reads in `PgDatalakeBatchColumn.kind`. `ffi.rs` names
/// them for the header and asserts each; a kind added takes a new number,
/// and C must learn it before a reader hands it out.
#[repr(i32)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum BatchKind {
    /// u8 per row, 0/1
    Bool = 1,
    /// i64 per row (Int64/Date64 as stored)
    Int64 = 2,
    /// f64 per row (Float64 as stored)
    Float64 = 3,
    /// i64 micros-since-epoch per row (any timestamp unit, doc 05 §4 rules)
    TimestampUs = 4,
    /// zero-copy UTF-8 spans
    Text = 5,
    /// zero-copy raw spans; interior NUL allowed
    Bytes = 6,
    /// i64 days-since-1970 per row. No Arrow type converts to it since
    /// `Date32Days`; it keeps its number, and C still reads it.
    Date32 = 7,
    /// input-function-compatible text spans, rendered once per batch
    /// (decimal) — identical bytes to the per-row path
    Rendered = 8,
    /// i64 unscaled decimal value per row with `decimal_scale >= 0`
    /// (value = `i64 * 10^(-decimal_scale)`), matching `Decimal128` cells that
    /// fit in `i64`
    Decimal64 = 9,
    /// i32 per row (Int32 as stored)
    Int32 = 10,
    /// f32 per row (Float32 as stored)
    Float32 = 11,
    /// i32 days-since-1970 per row (Arrow Date32 as stored)
    Date32Days = 12,
    /// i128 unscaled decimal value per row with `decimal_scale >= 0`, for a
    /// batch with a live value that does not fit `Decimal64`
    Decimal128 = 13,
    /// i64 microseconds since midnight per row (any time unit)
    Time64Us = 14,
    /// 16 bytes per row (`FixedSizeBinary(16)` as stored, which is a uuid)
    Bytes16 = 15,
}

/// A length-delimited byte range pointing INTO the current arrow batch.
/// Valid only until the next batch call or close — the C consumer must
/// copy anything it keeps.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct BatchSpan {
    pub ptr: *const u8,
    pub len: u64,
}

/// One column of a materialized batch. Matching fixed-width Arrow buffers
/// share ownership, including the slice offset. Conversions materialize a
/// new buffer. C still borrows only until next pull or close.
/// The kind is not stored: it is the variant of `data`.
#[derive(Debug)]
pub struct BatchColumnView {
    /// the values, one variant a kind
    pub data: ColumnData,
    /// byte per row, 1 = NULL
    pub nulls: Vec<u8>,
}

#[cfg(test)]
thread_local! {
    /// How many batches this thread converted for PostgreSQL.
    pub(crate) static CONVERTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One materialized arrow batch: typed column views plus the live-row
/// index list (deletion vectors and position/equality deletes applied —
/// slice 20 + doc 14 V1). C iterates `live_idx` only; positions of dead
/// rows in the buffers are unspecified.
#[derive(Debug)]
pub struct BatchView {
    /// total rows in the arrow batch (live + dead)
    pub rows: usize,
    /// ascending positions of surviving rows WITHIN THE BATCH (buffer
    /// indexes — the file-absolute position of `live_idx`[k] is
    /// `start_abs + live_idx[k]`)
    pub live_idx: Vec<u32>,
    /// file-absolute position of batch row 0 (position deletes are
    /// file-scoped, doc 07)
    pub start_abs: u64,
    /// one view per PROJECTED column (eq-delete internals excluded)
    pub cols: Vec<BatchColumnView>,
}

impl BatchSpan {
    fn of(bytes: &[u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len() as u64,
        }
    }
}

/// One value per physical row. When most rows are live, a plain pass over all
/// of them beats picking the live ones.
fn per_row<T: Copy + Default>(rows: usize, live: &[u32], value: impl Fn(usize) -> T) -> Vec<T> {
    if live.len() >= rows / 4 {
        return (0..rows).map(value).collect();
    }
    let mut out = vec![T::default(); rows];
    for row in live.iter().map(|&row| row as usize) {
        out[row] = value(row);
    }
    out
}

/// A stored timestamp that microseconds cannot hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TimestampOverflow {
    stored: i64,
    unit: &'static str,
}

impl TimestampOverflow {
    /// What fails the read, by batches and by rows alike.
    fn refusal(self, column: Option<&String>) -> StorageError {
        StorageError::Decode(format!(
            "column {:?} value {} {}: timestamp out of range",
            column.map_or("", String::as_str),
            self.stored,
            self.unit
        ))
    }
}

/// A unit coarser than microseconds: how many it holds, and its name in a
/// refusal.
type CoarseUnit = (i64, &'static str);
const SECONDS: CoarseUnit = (1_000_000, "s");
const MILLISECONDS: CoarseUnit = (1_000, "ms");

/// One stored value in microseconds. The product never wraps.
fn to_micros(stored: i64, (factor, unit): CoarseUnit) -> Result<i64, TimestampOverflow> {
    stored
        .checked_mul(factor)
        .ok_or(TimestampOverflow { stored, unit })
}

/// Whether every slot, of a dead or NULL row too, fits in microseconds. One
/// pass without a branch per value, so a batch of ordinary values pays no
/// more than this for the check.
fn all_fit_micros(values: &[i64], factor: i64) -> bool {
    let fits = i64::MIN / factor..=i64::MAX / factor;
    values
        .iter()
        .fold(true, |all, value| all & fits.contains(value))
}

/// Every row of a coarser unit in microseconds. A live value that is not NULL
/// and does not fit fails the batch. The slot of any other row may hold a
/// wrapped product, which never becomes a value of the host.
fn column_micros(
    values: &[i64],
    unit: CoarseUnit,
    nulls: &[u8],
    live: &[u32],
) -> Result<Vec<i64>, TimestampOverflow> {
    if !all_fit_micros(values, unit.0) {
        for row in live.iter().map(|&row| row as usize) {
            if nulls[row] == 0 {
                to_micros(values[row], unit)?;
            }
        }
    }
    Ok(per_row(values.len(), live, |row| {
        values[row].wrapping_mul(unit.0)
    }))
}

fn rendered_spans(rendered: &[String]) -> Vec<BatchSpan> {
    rendered
        .iter()
        .map(|text| BatchSpan::of(text.as_bytes()))
        .collect()
}

/// Text of the array itself: PostgreSQL reads it by pointer and length, so it
/// needs no copy. It cannot take an interior NUL.
fn text_spans<O: arrow::array::OffsetSizeTrait>(
    array: &arrow::array::GenericStringArray<O>,
    live: &[u32],
    name: Option<&String>,
) -> Result<Vec<BatchSpan>, StorageError> {
    use arrow::array::Array as _;
    let mut spans = vec![BatchSpan::of(&[]); array.len()];
    for row in live.iter().map(|&row| row as usize) {
        if array.is_null(row) {
            continue;
        }
        let text = array.value(row).as_bytes();
        if text.contains(&0) {
            return Err(StorageError::Decode(format!(
                "column {:?} value contains an interior NUL byte and \
                     cannot be returned as text",
                name.map_or("", String::as_str)
            )));
        }
        spans[row] = BatchSpan::of(text);
    }
    Ok(spans)
}

/// Three-valued row-group predicate truth over min/max statistics:
/// `Match` (some row could satisfy the conjunct), `NoMatch` (provably
/// empty), `Unknown` (stats missing, inexact, or type-incomparable —
/// keep).
#[derive(Debug, Clone, Copy, PartialEq)]
enum RgTruth {
    Match,
    NoMatch,
    Unknown,
}

/// Borrow text from the predicate and footer for one comparison.
#[derive(Debug)]
enum RgVal<'a> {
    I(i64),
    /// A value changed of unit, in a width no stored value can overflow.
    W(i128),
    S(&'a [u8]),
    B(bool),
}

/// Could ANY value in [min, max] satisfy `op: value`?
fn rg_interval_satisfies(
    op: &str,
    v: &RgVal<'_>,
    min: &RgVal<'_>,
    max: &RgVal<'_>,
) -> Option<bool> {
    use std::cmp::Ordering;
    let ord = |a: &RgVal<'_>, b: &RgVal<'_>| -> Option<std::cmp::Ordering> {
        match (a, b) {
            (RgVal::I(x), RgVal::I(y)) => Some(x.cmp(y)),
            (RgVal::W(x), RgVal::W(y)) => Some(x.cmp(y)),
            (RgVal::S(x), RgVal::S(y)) => Some(x.cmp(y)),
            (RgVal::B(x), RgVal::B(y)) => Some(x.cmp(y)),
            _ => None,
        }
    };
    if ord(min, max)? == Ordering::Greater {
        return None;
    }
    match op {
        "eq" => {
            // v inside [min, max]
            Some(ord(min, v)? != Ordering::Greater && ord(v, max)? != Ordering::Greater)
        }
        "lt" => Some(ord(min, v)? == Ordering::Less),
        "le" => Some(ord(min, v)? != Ordering::Greater),
        "gt" => Some(ord(max, v)? == Ordering::Greater),
        "ge" => Some(ord(v, max)? != Ordering::Greater),
        _ => None,
    }
}

fn rg_json_val(v: &serde_json::Value) -> Option<RgVal<'_>> {
    Some(match v {
        serde_json::Value::Bool(b) => RgVal::B(*b),
        serde_json::Value::Number(n) => RgVal::I(n.as_i64()?),
        serde_json::Value::String(st) => RgVal::S(st.as_bytes()),
        _ => return None,
    })
}

/// The column of a condition, whose statistics are those of the rows to judge.
/// An empty name marks an unavailable field in the pruning map.
fn rg_column<'a>(
    field: &str,
    rg: &'a parquet::file::metadata::RowGroupMetaData,
    names: &[&str],
) -> Option<&'a ColumnChunkMetaData> {
    let index = names.iter().position(|n| !n.is_empty() && *n == field)?;
    rg.columns().get(index)
}

fn rg_bounds(column: &ColumnChunkMetaData) -> Option<(RgVal<'_>, RgVal<'_>)> {
    use parquet::basic::{ConvertedType, LogicalType};
    use parquet::file::statistics::Statistics;
    let st = column.statistics()?;
    // The host may read the column as another type: a decimal, binary or uuid
    // value as text, say. Bytes order text only in a text column.
    let column = column.column_descr();
    let (logical, converted) = (column.logical_type_ref(), column.converted_type());
    let is_text = matches!(logical, Some(LogicalType::String)) || converted == ConvertedType::UTF8;
    // parquet 60: min/max are Option (absent stats = Unknown); pruning
    // only on EXACT bounds (writer-emitted, not stale/truncated)
    macro_rules! exact_bounds {
        ($t:expr) => {
            match (
                $t.min_opt(),
                $t.max_opt(),
                $t.min_is_exact(),
                $t.max_is_exact(),
            ) {
                (Some(a), Some(b), true, true) => (a, b),
                _ => return None,
            }
        };
    }
    // A decimal's statistics are its unscaled value, as an INT32, an INT64 or
    // big-endian bytes. The leaf that compares them asks for the scale the
    // column names.
    if matches!(logical, Some(LogicalType::Decimal(_))) || converted == ConvertedType::DECIMAL {
        let (a, b) = match st {
            Statistics::Int32(t) => {
                let (a, b) = exact_bounds!(t);
                (i128::from(*a), i128::from(*b))
            }
            Statistics::Int64(t) => {
                let (a, b) = exact_bounds!(t);
                (i128::from(*a), i128::from(*b))
            }
            Statistics::ByteArray(t) => {
                let (a, b) = exact_bounds!(t);
                (be_signed(a.data())?, be_signed(b.data())?)
            }
            // The full length of a bound proves nothing: parquet-cpp before
            // Arrow 4 compared decimals byte by byte with the wrong sign, and
            // wrote the result to the newer fields too.
            Statistics::FixedLenByteArray(t) => {
                let (a, b) = exact_bounds!(t);
                (be_signed(a.data())?, be_signed(b.data())?)
            }
            _ => return None,
        };
        return Some((RgVal::W(a), RgVal::W(b)));
    }
    Some(match st {
        Statistics::Boolean(t) => {
            let (a, b) = exact_bounds!(t);
            (RgVal::B(*a), RgVal::B(*b))
        }
        Statistics::Int32(t) => {
            let (a, b) = exact_bounds!(t);
            (RgVal::I(i64::from(*a)), RgVal::I(i64::from(*b)))
        }
        Statistics::Int64(t) => {
            let (a, b) = exact_bounds!(t);
            (RgVal::I(*a), RgVal::I(*b))
        }
        Statistics::ByteArray(t) if is_text => {
            let (a, b) = exact_bounds!(t);
            (RgVal::S(a.data()), RgVal::S(b.data()))
        }
        // Finite float statistics cannot exclude NaN matches under host ordering.
        Statistics::ByteArray(_)
        | Statistics::FixedLenByteArray(_)
        | Statistics::Float(_)
        | Statistics::Double(_)
        | Statistics::Int96(_) => {
            return None;
        }
    })
}

fn rg_column_is_date(column: &ColumnChunkMetaData) -> bool {
    use parquet::basic::{ConvertedType, LogicalType};
    let column = column.column_descr();
    matches!(column.logical_type_ref(), Some(LogicalType::Date))
        || column.converted_type() == ConvertedType::DATE
}

/// The unit in which the file counts a column it stores as a timestamp, and
/// `None` for any other column.
fn rg_timestamp_unit(column: &ColumnChunkMetaData) -> Option<TimeUnit> {
    use parquet::basic::{ConvertedType, LogicalType};
    let column = column.column_descr();
    match column.logical_type_ref() {
        Some(LogicalType::Timestamp(parquet::basic::TimeType { unit, .. })) => Some(match unit {
            TimeUnit::MILLIS => TimeUnit::MILLIS,
            TimeUnit::MICROS => TimeUnit::MICROS,
            TimeUnit::NANOS => TimeUnit::NANOS,
        }),
        _ => match column.converted_type() {
            ConvertedType::TIMESTAMP_MILLIS => Some(TimeUnit::MILLIS),
            ConvertedType::TIMESTAMP_MICROS => Some(TimeUnit::MICROS),
            _ => None,
        },
    }
}

/// The scale in which the file counts a column it stores as a decimal, and
/// `None` for any other column.
fn rg_decimal_scale(column: &ColumnChunkMetaData) -> Option<u32> {
    use parquet::basic::{ConvertedType, LogicalType};
    let declared = column.column_descr();
    let scale = match declared.logical_type_ref() {
        Some(LogicalType::Decimal(parquet::basic::DecimalType { scale, .. })) => *scale,
        _ if declared.converted_type() == ConvertedType::DECIMAL => declared.type_scale(),
        _ => return None,
    };
    u32::try_from(scale).ok()
}

/// Leaf conjunct vs the statistics of one column (three-valued).
fn rg_leaf_truth(
    op: &str,
    value: &serde_json::Value,
    column: Option<&ColumnChunkMetaData>,
) -> RgTruth {
    let Some(column) = column else {
        return RgTruth::Unknown;
    };
    if let Some(decimal) = anvai_io_contracts::predicate::decimal_literal(value) {
        // The constant counts on the scale the column names, or the leaf says
        // nothing.
        let (Some(scale), Some((RgVal::W(lo), RgVal::W(hi)))) =
            (rg_decimal_scale(column), rg_bounds(column))
        else {
            return RgTruth::Unknown;
        };
        let Some(wanted) = decimal.on_scale(scale) else {
            return RgTruth::Unknown;
        };
        return truth_of(rg_interval_satisfies(
            op,
            &RgVal::W(wanted),
            &RgVal::W(lo),
            &RgVal::W(hi),
        ));
    }
    let unit = rg_timestamp_unit(column);
    // A plain number counts microseconds for such a column, as it does for the
    // bounds of a file.
    let micros = anvai_io_contracts::predicate::timestamp_literal(value)
        .or_else(|| value.as_i64().filter(|_| unit.is_some()));
    if let Some(micros) = micros {
        // The host gives a stored value to PostgreSQL in microseconds, and cuts
        // a nanosecond value toward zero. That keeps the smaller values first,
        // so the least and the most it can give lie at the two bounds.
        let (Some(unit), Some((RgVal::I(lo), RgVal::I(hi)))) = (unit, rg_bounds(column)) else {
            return RgTruth::Unknown;
        };
        let host = |stored: i64| match unit {
            TimeUnit::MILLIS => i128::from(stored) * 1_000,
            TimeUnit::MICROS => i128::from(stored),
            TimeUnit::NANOS => i128::from(stored / 1_000),
        };
        return truth_of(rg_interval_satisfies(
            op,
            &RgVal::W(i128::from(micros)),
            &RgVal::W(host(lo)),
            &RgVal::W(host(hi)),
        ));
    }
    let date = date_literal(value);
    let value = date.map_or_else(|| rg_json_val(value), |day| Some(RgVal::I(day.into())));
    let (Some(v), Some((min, max))) = (value, rg_bounds(column)) else {
        return RgTruth::Unknown;
    };
    // A date constant says nothing about a column of plain numbers.
    if date.is_some() && !rg_column_is_date(column) {
        return RgTruth::Unknown;
    }
    truth_of(rg_interval_satisfies(op, &v, &min, &max))
}

fn truth_of(holds: Option<bool>) -> RgTruth {
    match holds {
        Some(true) => RgTruth::Match,
        Some(false) => RgTruth::NoMatch,
        None => RgTruth::Unknown,
    }
}

/// Can a row group hold a row whose `field` is NULL, or one where it is not?
/// A writer that gives no count decides nothing. The caller admits only files
/// of flat columns, where each row has one value or NULL.
fn rg_null_truth(want_null: bool, column: Option<&ColumnChunkMetaData>, rows: i64) -> RgTruth {
    let nulls = column
        .and_then(ColumnChunkMetaData::statistics)
        .and_then(parquet::file::statistics::Statistics::null_count_opt)
        .and_then(|nulls| i64::try_from(nulls).ok());
    match nulls {
        Some(nulls) if nulls <= rows => {
            truth_of(Some(if want_null { nulls > 0 } else { nulls < rows }))
        }
        _ => RgTruth::Unknown,
    }
}

/// AND and OR over leaf truths.
fn rg_pred_truth(
    pred: &ScanPredicate,
    rg: &parquet::file::metadata::RowGroupMetaData,
    names: &[&str],
) -> RgTruth {
    use ScanPredicate as P;
    match pred {
        P::PruningOnly(inner) => rg_pred_truth(inner, rg, names),
        P::And(v) => {
            let mut t = RgTruth::Match;
            for p in v {
                match rg_pred_truth(p, rg, names) {
                    RgTruth::NoMatch => return RgTruth::NoMatch,
                    RgTruth::Unknown => t = RgTruth::Unknown,
                    RgTruth::Match => {}
                }
            }
            t
        }
        P::Or(v) => {
            let mut t = if v.is_empty() {
                RgTruth::Unknown
            } else {
                RgTruth::NoMatch
            };
            for p in v {
                match rg_pred_truth(p, rg, names) {
                    RgTruth::Match => return RgTruth::Match,
                    RgTruth::Unknown => t = RgTruth::Unknown,
                    RgTruth::NoMatch => {}
                }
            }
            t
        }
        P::IsNull { field }
        | P::NotNull { field }
        | P::IntegerIn { field, .. }
        | P::Eq { field, .. }
        | P::Lt { field, .. }
        | P::Le { field, .. }
        | P::Gt { field, .. }
        | P::Ge { field, .. } => {
            rg_condition_truth(pred, rg_column(field, rg, names), rg.num_rows())
        }
    }
}

/// One condition on one column against the statistics of `rows` rows: those of
/// a row group, or of a page. An AND or OR is for the caller.
fn rg_condition_truth(
    pred: &ScanPredicate,
    column: Option<&ColumnChunkMetaData>,
    rows: i64,
) -> RgTruth {
    use ScanPredicate as P;
    match pred {
        P::IsNull { .. } => rg_null_truth(true, column, rows),
        P::NotNull { .. } => rg_null_truth(false, column, rows),
        P::IntegerIn { keys, .. } => {
            let Some((RgVal::I(lo), RgVal::I(hi))) = column.and_then(rg_bounds) else {
                return RgTruth::Unknown;
            };
            truth_of(Some(keys.overlaps(lo, hi)))
        }
        P::Eq { value, .. } => rg_leaf_truth("eq", value, column),
        P::Lt { value, .. } => rg_leaf_truth("lt", value, column),
        P::Le { value, .. } => rg_leaf_truth("le", value, column),
        P::Gt { value, .. } => rg_leaf_truth("gt", value, column),
        P::Ge { value, .. } => rg_leaf_truth("ge", value, column),
        P::And(_) | P::Or(_) | P::PruningOnly(_) => RgTruth::Unknown,
    }
}

pub(crate) type IcebergFields = BTreeMap<String, (i64, IcebergType)>;

/// A column of the table's current schema as an unscoped read needs it
/// (spec 05 §4): the Iceberg field ID a data file's own IDs must agree
/// with, and — when a file may lack the column — what its rows read for
/// it there: NULL of the Arrow type, or the schema's initial default.
/// `absent` is `None` for a required column, or one whose default this
/// reader does not carry: a file lacking it is the schema-drift error.
#[derive(Clone)]
pub(crate) struct SchemaColumn {
    pub(crate) id: i64,
    pub(crate) absent: Option<Absence>,
}

/// The columns of the table's current schema, by name. A file written
/// before an optional column was added lacks it, and its rows read NULL or
/// the column's initial default for it once the file's own field IDs prove
/// that ([`logical_field_index`]).
pub(crate) type SchemaColumns<'a> = &'a BTreeMap<String, SchemaColumn>;

/// Conjuncts borrowed only for file open. Keep the original trees intact
/// so every visitor sees the same OR and pruning-only boundaries.
#[derive(Clone, Copy, Default)]
pub(crate) struct FilePredicates<'a> {
    base: Option<&'a ScanPredicate>,
    join: Option<&'a ScanPredicate>,
    guarded: Option<&'a ScanPredicate>,
    /// The root fields of the schema when the manifest rules the file out.
    /// The file must still prove that its columns are the fields the manifest
    /// describes.
    ruled_out: Option<&'a [crate::catalog::metadata::Field]>,
    // Deliberately absent from storage visitors. Only compile after file binding.
    decimal_batch_mask: Option<&'a ScanPredicate>,
    /// For single rows alone. The hints it comes from are in `base` and decide
    /// files, row groups and pages there.
    rows: Option<&'a ScanPredicate>,
}

impl<'a> FilePredicates<'a> {
    pub(crate) fn new(base: Option<&'a ScanPredicate>, join: Option<&'a ScanPredicate>) -> Self {
        Self {
            base,
            join,
            guarded: None,
            decimal_batch_mask: None,
            ruled_out: None,
            rows: None,
        }
    }

    pub(crate) fn with_rows(self, rows: Option<&'a ScanPredicate>) -> Self {
        Self { rows, ..self }
    }

    pub(crate) fn with_ruled_out(
        self,
        ruled_out: Option<&'a [crate::catalog::metadata::Field]>,
    ) -> Self {
        Self { ruled_out, ..self }
    }

    pub(crate) fn with_decimal_batch_mask(self, mask: Option<&'a ScanPredicate>) -> Self {
        match mask {
            Some(_) => Self {
                decimal_batch_mask: mask,
                ..Self::default()
            },
            None => self,
        }
    }

    // Only the Parquet opener can admit this root, after the schema checks.
    fn with_guarded(self, guarded: Option<&'a ScanPredicate>) -> Self {
        if self.decimal_batch_mask.is_some() {
            self
        } else {
            Self { guarded, ..self }
        }
    }

    /// The file settles what planning left open when every field in it has
    /// its own positive ID and no nested field has the ID of a root of the
    /// schema. A nested field could otherwise own the very metric that a
    /// missing root appears to match.
    fn rules_out(
        self,
        parquet: &parquet::schema::types::SchemaDescriptor,
    ) -> Result<bool, StorageError> {
        let Some(roots) = self.ruled_out else {
            return Ok(false);
        };
        let fields = parquet.root_schema().get_fields();
        let mut count = 0;
        for field in fields {
            visit_file_ids(field, false, &mut |_, _| count += 1);
        }
        let mut found = funded_field_ids(count)?;
        let mut settled = count > 0;
        for field in fields {
            visit_file_ids(field, false, &mut |id, nested| {
                settled &= id.is_some_and(|id| !nested || roots.iter().all(|root| root.id != id));
                found.ids.push(id);
            });
        }
        found.ids.sort_unstable();
        Ok(settled && found.ids.windows(2).all(|pair| pair[0] != pair[1]))
    }

    fn iter(self) -> impl Iterator<Item = &'a ScanPredicate> {
        [self.base, self.join, self.guarded].into_iter().flatten()
    }

    /// What the row filter compiles.
    fn row_conditions(self) -> impl Iterator<Item = &'a ScanPredicate> {
        self.iter().chain(self.rows)
    }
}

/// A shared CTE restriction can prune rows only when the file's projection
/// agrees with the logical schema on which the SQL conversion was proved.
pub(crate) struct GuardedRowGroups<'a> {
    pub(crate) predicate: &'a ScanPredicate,
    pub(crate) schema: &'a crate::catalog::metadata::Schema,
}

/// What one open reads of a data file: the columns it returns, the deletes
/// and predicates that decide its rows, and the table schema its names and
/// field IDs are resolved against.
pub(crate) struct FileRead<'a> {
    pub(crate) projection: &'a [&'a str],
    pub(crate) deletes: RowDeletes,
    pub(crate) predicate: FilePredicates<'a>,
    pub(crate) binding: Option<ScopedFields<'a>>,
    pub(crate) columns: Option<SchemaColumns<'a>>,
    pub(crate) guarded: Option<GuardedRowGroups<'a>>,
    pub(crate) text: TextColumns<'a>,
}

/// Whether the host reads a column of the table as text. A file may store
/// the text as plain bytes ([`unmarked_text`]). `None` takes each column as
/// the file says.
pub(crate) type TextColumns<'a> = Option<&'a dyn Fn(&str) -> bool>;

/// The strings among the columns of a delete file.
#[derive(Clone, Copy, Default)]
pub(crate) struct DeleteText<'a> {
    pub(crate) columns: &'a [&'a str],
    /// The format itself says so: a file with another type for one is wrong.
    pub(crate) only: bool,
    /// Take the other columns in any type that the reader decodes, as an
    /// unscoped read of the data files does.
    pub(crate) any_type: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum ScopedFieldMode {
    Stable,
    StableWithNameMapping,
    Evolved,
    /// Stable binding rules, with footer validation also covering omitted fields.
    StableFullSchema,
}

/// What a file that provably lacks a column reads for it (spec 05 §4):
/// NULL of the column's type, or the schema's initial default — the value
/// Iceberg defines for the rows of files written before the field was
/// added.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Absence {
    Null(arrow::datatypes::DataType),
    Default(arrow::datatypes::DataType, CellValue),
}

/// A missing numeric field has one value per physical row and no nulls.
/// A funded helper owns the aligned vector through the last Arrow slice.
// Fallible only with the feature, where the helper's memory is reserved.
// The reader-only build keeps the Result so the callers need no cfg.
#[cfg_attr(not(feature = "host-integration"), allow(clippy::unnecessary_wraps))]
fn numeric_default<T: arrow::datatypes::ArrowPrimitiveType>(
    value: T::Native,
    rows: usize,
) -> Result<ArrayRef, StorageError>
where
    arrow::array::PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
{
    use arrow::array::PrimitiveArray;

    #[cfg(feature = "host-integration")]
    if front::on_helper() && front::enabled() {
        let bytes = std::alloc::Layout::array::<T::Native>(rows)
            .ok()
            .and_then(|layout| u64::try_from(layout.size()).ok())
            .ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("numeric default too large".into())
            })?;
        let permit = Arc::new(ExecutionPermit::take(bytes)?);
        let values = arrow::buffer::Buffer::from_vec(vec![value; rows]);
        let buffer = crate::retained_batch::retain_buffer(values, &permit);
        return Ok(Arc::new(PrimitiveArray::<T>::new(buffer.into(), None)));
    }
    Ok(Arc::new(PrimitiveArray::<T>::from(vec![Some(value); rows])))
}

#[cfg(feature = "host-integration")]
fn helper_boolean_default(value: bool, rows: usize) -> Result<ArrayRef, StorageError> {
    use arrow::buffer::{BooleanBuffer, Buffer};

    // Rounding up after division also fits for usize::MAX rows.
    let bytes = rows.div_ceil(8);
    let permit = Arc::new(ExecutionPermit::take(bytes as u64)?);
    let mut bits = vec![if value { u8::MAX } else { 0 }; bytes];
    if value && !rows.is_multiple_of(8) {
        bits[bytes - 1] = (1 << (rows % 8)) - 1;
    }
    let buffer = crate::retained_batch::retain_buffer(Buffer::from_vec(bits), &permit);
    Ok(Arc::new(arrow::array::BooleanArray::new(
        BooleanBuffer::new(buffer, 0, rows),
        None,
    )))
}

#[cfg(feature = "host-integration")]
fn helper_utf8_default(value: &str, rows: usize, payload: usize) -> Result<ArrayRef, StorageError> {
    use crate::retained_batch::retain_buffer;
    use arrow::buffer::{Buffer, OffsetBuffer};
    use std::alloc::Layout;

    // The final byte offset already fits i32, but even an empty string
    // needs one offset per physical row and a terminating offset.
    let overflow = || StorageError::MemoryBudgetExhausted("UTF-8 default too large".into());
    let count = rows.checked_add(1).ok_or_else(overflow)?;
    let bytes = Layout::array::<i32>(count)
        .ok()
        .and_then(|layout| layout.size().checked_add(payload))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(overflow)?;
    let permit = Arc::new(ExecutionPermit::take(bytes)?);
    let mut offsets = Vec::with_capacity(count);
    let mut values = Vec::with_capacity(payload);
    offsets.push(0);
    for _ in 0..rows {
        values.extend_from_slice(value.as_bytes());
        offsets.push(i32::try_from(values.len()).map_err(|_| overflow())?);
    }
    let offsets = retain_buffer(Buffer::from_vec(offsets), &permit);
    let values = retain_buffer(Buffer::from_vec(values), &permit);
    let array = arrow::array::StringArray::try_new(OffsetBuffer::new(offsets.into()), values, None)
        .map_err(|error| StorageError::Decode(error.to_string()))?;
    Ok(Arc::new(array))
}

/// Flat all-null storage follows Arrow's `ArrayData::new_null` layout.
/// Reserve every buffer before allocating any. A slice may retain just
/// the validity bitmap or just the values after the worker has exited.
#[cfg(feature = "host-integration")]
fn helper_null_column(
    ty: &arrow::datatypes::DataType,
    rows: usize,
) -> Result<ArrayRef, StorageError> {
    use crate::retained_batch::retain_buffer;
    use arrow::array::{make_array, ArrayData};
    use arrow::buffer::MutableBuffer;
    use arrow::datatypes::{DataType, TimeUnit};

    let overflow = || StorageError::MemoryBudgetExhausted("invalid helper null layout".into());
    let validity = rows.div_ceil(8);
    let (values, empty_payload) = match ty {
        DataType::Null => return Ok(arrow::array::new_null_array(ty, rows)),
        DataType::Boolean => (validity, false),
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => {
            let width = if matches!(ty, DataType::Utf8 | DataType::Binary) {
                4
            } else {
                8
            };
            let offsets = rows
                .checked_add(1)
                .and_then(|n| n.checked_mul(width))
                .ok_or_else(overflow)?;
            (offsets, true)
        }
        DataType::Time32(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        | DataType::Time64(TimeUnit::Second | TimeUnit::Millisecond) => {
            return Err(StorageError::Decode("invalid Arrow time unit".into()));
        }
        _ => {
            let width = match ty {
                DataType::FixedSizeBinary(n) => usize::try_from(*n).map_err(|_| overflow())?,
                DataType::Utf8View | DataType::BinaryView => 16,
                _ => ty.primitive_width().ok_or_else(overflow)?,
            };
            (rows.checked_mul(width).ok_or_else(overflow)?, false)
        }
    };
    // Arrow's zeroed allocation validates alignment but requests exactly
    // the supplied length. The bitmap is bounded by ceil(usize::MAX / 8).
    std::alloc::Layout::from_size_align(values, arrow::alloc::ALIGNMENT).map_err(|_| overflow())?;
    let total = values
        .checked_add(validity)
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(overflow)?;
    let permit = Arc::new(ExecutionPermit::take(total)?);
    let zeroed = |len| {
        MutableBuffer::try_from_len_zeroed(len)
            .map(|buffer| retain_buffer(buffer.into(), &permit))
            .map_err(|error| StorageError::MemoryBudgetExhausted(error.to_string()))
    };
    let mut data = ArrayData::builder(ty.clone())
        .len(rows)
        .null_bit_buffer(Some(zeroed(validity)?))
        .null_count(rows)
        .add_buffer(zeroed(values)?);
    if empty_payload {
        data = data.add_buffer(zeroed(0)?);
    }
    data.build()
        .map(make_array)
        .map_err(|error| StorageError::Decode(error.to_string()))
}

impl Absence {
    fn data_type(&self) -> &arrow::datatypes::DataType {
        match self {
            Absence::Null(ty) | Absence::Default(ty, _) => ty,
        }
    }

    /// A column of `rows` rows, each carrying this absence. A default the
    /// reader does not carry for the column's type is an error, never a
    /// NULL: the column map refuses to build such a pair, and a reader
    /// handed one must not invent values.
    fn column(&self, rows: usize) -> Result<arrow::array::ArrayRef, StorageError> {
        use crate::num::f32_from_f64;
        use arrow::array::{BooleanArray, StringArray};
        use arrow::datatypes::{DataType, Float32Type, Float64Type, Int32Type, Int64Type};
        let uncarried = |ty: &DataType| {
            StorageError::Decode(format!(
                "parquet read: a default the reader does not carry for a column of type {ty}"
            ))
        };
        Ok(match self {
            Absence::Null(ty) => {
                #[cfg(feature = "host-integration")]
                if front::on_helper() && front::enabled() {
                    return helper_null_column(ty, rows);
                }
                arrow::array::new_null_array(ty, rows)
            }
            Absence::Default(DataType::Boolean, CellValue::Bool(b)) => {
                #[cfg(feature = "host-integration")]
                if front::on_helper() && front::enabled() {
                    return helper_boolean_default(*b, rows);
                }
                Arc::new(BooleanArray::from(vec![Some(*b); rows]))
            }
            Absence::Default(ty @ DataType::Int32, CellValue::Int64(v)) => {
                let v = i32::try_from(*v).map_err(|_| uncarried(ty))?;
                numeric_default::<Int32Type>(v, rows)?
            }
            Absence::Default(DataType::Int64, CellValue::Int64(v)) => {
                numeric_default::<Int64Type>(*v, rows)?
            }
            Absence::Default(DataType::Float32, CellValue::Float64(f))
                if f32_from_f64(*f).is_finite() =>
            {
                numeric_default::<Float32Type>(f32_from_f64(*f), rows)?
            }
            Absence::Default(DataType::Float64, CellValue::Float64(f)) => {
                numeric_default::<Float64Type>(*f, rows)?
            }
            Absence::Default(DataType::Utf8, CellValue::Str(value)) => {
                let overflow =
                    || StorageError::Decode("default exceeds Arrow UTF-8 offsets".into());
                let payload = value.len().checked_mul(rows).ok_or_else(overflow)?;
                if payload > i32::MAX as usize {
                    return Err(overflow());
                }
                #[cfg(feature = "host-integration")]
                if front::on_helper() && front::enabled() {
                    return helper_utf8_default(value, rows, payload);
                }
                Arc::new(StringArray::from(vec![Some(value.as_str()); rows]))
            }
            Absence::Default(ty, _) => return Err(uncarried(ty)),
        })
    }
}

/// IDs that may read NULL in an evolved file, including dropped delete keys.
pub(crate) type AbsentFields = BTreeSet<i64>;

/// No expected ID may be missing in this binding.
pub(crate) static NO_ABSENT_FIELDS: AbsentFields = BTreeSet::new();

#[derive(Clone, Copy)]
pub(crate) struct ScopedFields<'a> {
    pub(crate) fields: &'a IcebergFields,
    pub(crate) mode: ScopedFieldMode,
    /// The expected IDs a file may lack. Empty unless the table's admission
    /// found a retained schema without them (module 06b).
    pub(crate) absent: &'a AbsentFields,
}

/// Sort by ID and then source order. Return the earliest second
/// occurrence in that order (binding name or physical root position).
fn sort_scoped_ids<T: Ord + Copy>(entries: &mut [(i64, T)]) -> Option<(i64, T)> {
    entries.sort_unstable();
    entries
        .windows(2)
        .filter(|pair| pair[0].0 == pair[1].0)
        .map(|pair| pair[1])
        .min_by_key(|&(_, position)| position)
}

/// Return logical names in physical root order. Fully ID-less legacy files
/// retain the name lookup only without an explicit Iceberg name mapping.
/// Once IDs are present, an unknown physical field
/// cannot satisfy a projection or supply pruning evidence by name. Evolved
/// reads require every expected ID and its exact type, even for COUNT —
/// except an ID the table's admission found a retained schema without: a
/// file written under that schema lacks the field, and its rows read NULL
/// for it.
fn logical_parquet_names<'a>(
    parquet: &parquet::schema::types::SchemaDescriptor,
    arrow: &'a arrow::datatypes::Schema,
    binding: Option<ScopedFields<'a>>,
) -> Result<Vec<&'a str>, StorageError> {
    let physical = parquet.root_schema().get_fields();
    let physical_names = || arrow.fields().iter().map(|f| f.name().as_str()).collect();
    let Some(binding) = binding else {
        return Ok(physical_names());
    };
    let exact = binding.mode == ScopedFieldMode::Evolved;
    if !exact && !physical.iter().any(|field| field.get_basic_info().has_id()) {
        if binding.mode == ScopedFieldMode::StableWithNameMapping {
            return Err(StorageError::Decode(
                "scoped reads cannot apply the table's name mapping without Parquet field IDs"
                    .into(),
            ));
        }
        return Ok(physical_names());
    }
    if physical.len() != arrow.fields().len()
        || physical
            .iter()
            .zip(arrow.fields())
            .any(|(p, a)| p.name() != a.name())
    {
        return Err(StorageError::Decode(
            "Parquet root fields disagree with the Arrow projection".into(),
        ));
    }
    // Temporary, sorted lookup tables. Drop both before the helper can
    // reuse the debit for the projection or private delete keys.
    #[cfg(feature = "host-integration")]
    let _scratch = if front::on_helper() && front::enabled() {
        use std::alloc::Layout;
        let overflow = || StorageError::MemoryBudgetExhausted("helper scoped IDs too large".into());
        let expected =
            Layout::array::<(i64, &str)>(binding.fields.len()).map_err(|_| overflow())?;
        let actual = Layout::array::<(i64, usize)>(physical.len()).map_err(|_| overflow())?;
        let bytes = expected
            .size()
            .checked_add(actual.size())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(overflow)?;
        ExecutionPermit::take(bytes)?
    } else {
        ExecutionPermit::Free
    };
    let mut expected = Vec::with_capacity(binding.fields.len());
    for (name, (id, _)) in binding.fields {
        expected.push((*id, name.as_str()));
    }
    if let Some((id, _)) = sort_scoped_ids(&mut expected) {
        return Err(StorageError::Decode(format!(
            "duplicate Iceberg field ID {id}"
        )));
    }
    let mut actual = Vec::with_capacity(physical.len());
    for (ordinal, field) in physical.iter().enumerate() {
        let info = field.get_basic_info();
        if info.has_id() && info.id() > 0 {
            actual.push((i64::from(info.id()), ordinal));
        }
    }
    // Defer reporting until the offending root. Earlier type and ID
    // errors must still win, even for a zero-column projection.
    let duplicate = sort_scoped_ids(&mut actual).map(|(_, ordinal)| ordinal);
    let mut names = Vec::with_capacity(physical.len());
    for (ordinal, (field, arrow_field)) in physical.iter().zip(arrow.fields()).enumerate() {
        let info = field.get_basic_info();
        // As in root_field_ids, zero and negative IDs mean unbound.
        // Even an unprojected root can change ordinary name resolution.
        if !info.has_id() || info.id() <= 0 {
            if exact {
                return Err(StorageError::Decode(
                    "evolved reads require Parquet root field IDs".into(),
                ));
            }
            names.push("");
            continue;
        }
        let id = i64::from(info.id());
        if duplicate == Some(ordinal) {
            return Err(StorageError::Decode(format!(
                "duplicate Parquet field ID {id}"
            )));
        }
        let name = expected
            .binary_search_by_key(&id, |&(key, _)| key)
            .map_or("", |index| expected[index].1);
        // The read decides about the bytes of a string, where it has the column.
        let stored = unmarked_text::meant(field, arrow_field.data_type());
        if exact && !name.is_empty() && !unmarked_text::is_string(name, stored, binding.fields) {
            validate_iceberg_type(name, stored, binding.fields)?;
        }
        names.push(name);
    }
    if exact {
        if let Some((id, _)) = expected.iter().find(|(id, _)| {
            actual.binary_search_by_key(id, |&(key, _)| key).is_err()
                && !binding.absent.contains(id)
        }) {
            return Err(StorageError::Decode(format!(
                "evolved Parquet file is missing expected field ID {id}"
            )));
        }
    }
    Ok(names)
}

// The vector must drop before the local debit on every return path.
struct RootFieldIds {
    ids: Vec<Option<i64>>,
    #[cfg(feature = "host-integration")]
    _credit: ExecutionPermit,
}

/// The Iceberg field ID of each root field of a Parquet schema, in file
/// order: `None` where the field carries none (an ID starts at 1: anything
/// else is no ID).
// Fallible only with the feature, where the helper's memory is reserved.
// The reader-only build keeps the Result so the callers need no cfg.
#[cfg_attr(not(feature = "host-integration"), allow(clippy::unnecessary_wraps))]
fn root_field_ids(
    parquet: &parquet::schema::types::SchemaDescriptor,
) -> Result<RootFieldIds, StorageError> {
    let fields = parquet.root_schema().get_fields();
    let mut roots = funded_field_ids(fields.len())?;
    roots.ids.extend(fields.iter().map(|field| file_id(field)));
    Ok(roots)
}

/// The Iceberg ID of one field of a file. An ID starts at 1.
fn file_id(field: &parquet::schema::types::Type) -> Option<i64> {
    let info = field.get_basic_info();
    info.has_id()
        .then(|| i64::from(info.id()))
        .filter(|id| *id > 0)
}

/// Visit the ID of a field and of all fields below it, and whether each is
/// nested. The repeated group inside a list or a map is no Iceberg field.
fn visit_file_ids(
    field: &parquet::schema::types::Type,
    nested: bool,
    visit: &mut impl FnMut(Option<i64>, bool),
) {
    let id = file_id(field);
    let info = field.get_basic_info();
    let wrapper = nested
        && id.is_none()
        && field.is_group()
        && info.has_repetition()
        && info.repetition() == parquet::basic::Repetition::REPEATED;
    if !wrapper {
        visit(id, nested);
    }
    if field.is_group() {
        for child in field.get_fields() {
            visit_file_ids(child, true, visit);
        }
    }
}

/// Room for `count` field IDs, reserved first where a helper opens the file.
#[cfg_attr(not(feature = "host-integration"), allow(clippy::unnecessary_wraps))]
fn funded_field_ids(count: usize) -> Result<RootFieldIds, StorageError> {
    #[cfg(feature = "host-integration")]
    let credit = if front::on_helper() && front::enabled() {
        let bytes = std::alloc::Layout::array::<Option<i64>>(count)
            .ok()
            .and_then(|layout| u64::try_from(layout.size()).ok())
            .ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper field IDs too large".into())
            })?;
        ExecutionPermit::take(bytes)?
    } else {
        ExecutionPermit::Free
    };
    Ok(RootFieldIds {
        ids: Vec::with_capacity(count),
        #[cfg(feature = "host-integration")]
        _credit: credit,
    })
}

/// Resolve a column of the table's schema against a file this read
/// addresses by NAME (the unscoped path). `Ok(Some(i))` is the Arrow field
/// that carries it. `Ok(None)` means the file provably predates the column
/// — the schema lets a file lack it (`absent`), and the file's own field
/// IDs show it — so the file's rows read NULL for it (spec 05 §4: adding an
/// optional column is transparent).
///
/// An ID-bearing file (every root field carries an Iceberg field ID, which
/// starts at 1) is held to the format's rule that a column IS its field
/// ID: among the fields spelled like the column, the one carrying the
/// column's ID is it; the column's ID under another spelling is a rename
/// this path does not resolve (reported with the spelling); a name spelled
/// only under other IDs belongs to a column since dropped, and this column
/// is absent here (its values are not the new column's). Without IDs the
/// name alone decides, and absence proves nothing: such a file cannot tell
/// a column added later from one renamed. A required column, or one with
/// an initial default, never reads NULL for its absence; a defaulted column
/// reads its initial default when the reader carries that value
/// ([`Absence::Default`]).
fn logical_field_index(
    name: &str,
    logical_names: &[&str],
    parquet: &parquet::schema::types::SchemaDescriptor,
    columns: Option<SchemaColumns<'_>>,
) -> Result<Option<usize>, StorageError> {
    // Walk matching positions in place. Collecting a filtered iterator
    // can grow a vector beyond the number of matching roots.
    let mut by_name = logical_names
        .iter()
        .enumerate()
        .filter(|(_, logical)| !logical.is_empty() && **logical == name)
        .map(|(index, _)| index)
        .peekable();
    let first = by_name.peek().copied();
    let by_name_alone = || {
        first
            .map(Some)
            .ok_or_else(|| absent_column(name, logical_names))
    };
    let Some(column) = columns.and_then(|columns| columns.get(name)) else {
        return by_name_alone();
    };
    let fields = parquet.root_schema().get_fields();
    let file_ids = root_field_ids(parquet)?;
    if file_ids.ids.iter().any(Option::is_none) {
        return by_name_alone();
    }
    // Check every spelling match against the original ID vector.
    if let Some(index) = by_name.find(|&index| file_ids.ids[index] == Some(column.id)) {
        return Ok(Some(index));
    }
    if let Some(spelling) = fields
        .iter()
        .zip(&file_ids.ids)
        .find_map(|(field, &file_id)| (file_id == Some(column.id)).then(|| field.name()))
    {
        return Err(StorageError::Config(format!(
            "column {name:?} (Iceberg field ID {}) is written as {spelling:?} in this file; \
             this read resolves columns by name",
            column.id
        )));
    }
    if let Some(old_id) = first.and_then(|index| file_ids.ids[index]) {
        // the name is a dropped column's here, spelled under another ID;
        // this column is absent
        return if column.absent.is_some() {
            Ok(None)
        } else {
            Err(StorageError::Config(format!(
                "column {name:?} (Iceberg field ID {}) is written in this file under field ID {}, \
                 a dropped column of that name; a required column, or one whose default this \
                 reader does not carry, a file lacks does not read as NULL",
                column.id, old_id
            )))
        };
    }
    column
        .absent
        .is_some()
        .then_some(())
        .ok_or_else(|| absent_column(name, logical_names))?;
    Ok(None)
}

/// The schema-drift error for a column a file does not carry and may not
/// read as NULL (doc 03 §5: drift surfaces cleanly).
fn absent_column(name: &str, logical_names: &[&str]) -> StorageError {
    StorageError::Config(format!(
        "column {name:?} not in parquet schema for projection {logical_names:?}; a column a \
         file lacks reads as NULL, or as the schema's initial default, only when it is \
         optional in the table's schema and the file's Iceberg field IDs prove the column \
         was not yet written"
    ))
}

// Offset width and display zone do not change the logical primitive or
// the stored instant. Time units and timestamp zone presence must agree.
fn compatible_arrow_type(
    expected: &arrow::datatypes::DataType,
    actual: &arrow::datatypes::DataType,
) -> bool {
    use arrow::datatypes::DataType as DT;
    match (expected, actual) {
        (DT::Utf8, DT::LargeUtf8) | (DT::Binary, DT::LargeBinary) => true,
        (DT::Timestamp(left, Some(_)), DT::Timestamp(right, Some(_))) => left == right,
        _ => expected == actual,
    }
}

fn validate_iceberg_type(
    name: &str,
    physical: &arrow::datatypes::DataType,
    fields: &IcebergFields,
) -> Result<(), StorageError> {
    let (_, logical) = fields.get(name).ok_or_else(|| {
        StorageError::Decode(format!(
            "field {name:?} is absent from the admitted Iceberg schema"
        ))
    })?;
    let expected = crate::physical_type::arrow_type(logical);
    if expected
        .as_ref()
        .is_some_and(|ty| compatible_arrow_type(ty, physical))
    {
        Ok(())
    } else {
        Err(StorageError::Decode(format!(
            "field {name:?} has incompatible physical type {physical} for Iceberg {logical:?}"
        )))
    }
}

/// The stored types that a rewrite copies into a column of the table. It takes
/// the cells of a file as text, so the text of another type may be another
/// value: bytes are copied as the text `\x62`, a fraction is cut. Each type
/// here has only values that the table's type holds, or the host's input of the
/// text or the writer refuses the value (integers and decimals past the range
/// or the digits of the column, a text that is no UUID). Timestamps and times are the exception: they
/// are stored in microseconds, whatever the file has. [`unmarked_text`] reads
/// plain bytes as a string, and [`fixed_bytes`] a value of fixed length as bytes.
#[cfg(feature = "host-integration")]
fn check_copied_type(
    column: &crate::writer::WriteColumn,
    stored: &arrow::datatypes::DataType,
) -> Result<(), StorageError> {
    use crate::catalog::metadata::IcebergType as Table;
    use arrow::datatypes::DataType as File;
    let same = match (&column.ty, stored) {
        (Table::Boolean, File::Boolean)
        | (Table::Int | Table::Long | Table::Decimal { .. }, File::Int32 | File::Int64)
        | (Table::Float, File::Float32)
        | (Table::Double, File::Int32 | File::Float32 | File::Float64)
        | (Table::Date, File::Date32)
        | (Table::Time, File::Time32(_) | File::Time64(_))
        | (Table::Timestamp, File::Date32 | File::Timestamp(..))
        | (Table::Timestamptz, File::Timestamp(..))
        | (Table::String | Table::Uuid, File::Utf8)
        | (Table::Uuid, File::FixedSizeBinary(16))
        | (Table::Binary, File::Binary | File::FixedSizeBinary(_)) => true,
        (Table::Decimal { scale, .. }, File::Decimal128(_, held)) => {
            i64::from(*held) <= i64::from(*scale)
        }
        (Table::String, _) => unmarked_text::holds(stored),
        _ => false,
    };
    if same {
        return Ok(());
    }
    Err(StorageError::UnsupportedTable(format!(
        "column {:?} is {:?} in the table and {stored} in this file, so a rewrite could store \
         other values than the file holds. Rewrite the table's files with an engine that stores \
         the column as the table declares it",
        column.name, column.ty
    )))
}

fn validate_read_field(
    name: &str,
    ty: &arrow::datatypes::DataType,
    binding: Option<ScopedFields<'_>>,
) -> Result<(), StorageError> {
    if !is_supported_arrow_type(ty) {
        return Err(StorageError::Config(format!(
            "column {name:?} has unsupported type {ty} in this reader; \
             unsupported columns must not surface as NULL"
        )));
    }
    if let Some(binding) = binding {
        validate_iceberg_type(name, ty, binding.fields)?;
    }
    Ok(())
}

type BatchReader = Box<dyn Iterator<Item = Result<RecordBatch, StorageError>> + Send>;

// Fields drop in declaration order. Drop every page iterator before
// making its group indices available to another helper.
struct OrdinaryBatches {
    reader: parquet::arrow::arrow_reader::ParquetRecordBatchReader,
    ranged: RangedReader,
    #[cfg(feature = "host-integration")]
    _indices: ExecutionPermit,
}

impl Iterator for OrdinaryBatches {
    type Item = Result<RecordBatch, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.ranged
            .finish_read(self.reader.next().transpose(), "parquet decode mid-scan")
            .transpose()
    }
}

#[cfg(feature = "host-integration")]
fn helper_group_indices(groups: usize, copies: usize) -> Result<ExecutionPermit, StorageError> {
    let bytes = std::alloc::Layout::array::<usize>(groups)
        .ok()
        .and_then(|layout| layout.size().checked_mul(copies))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| {
            StorageError::MemoryBudgetExhausted("helper group indices too large".into())
        })?;
    ExecutionPermit::take(bytes)
}

/// Protocol adapters resolve names, evolution and delete keys first.
/// The physical projection reads each selected root once in file order.
struct PhysicalProjection {
    roots: Vec<usize>,
}

impl PhysicalProjection {
    fn new(mut roots: Vec<usize>) -> Self {
        roots.sort_unstable();
        roots.dedup();
        Self { roots }
    }

    fn check_single_file(metadata: &ParquetMetaData) -> Result<(), StorageError> {
        // Summary footers may refer to other files. The decoder would
        // otherwise apply their offsets to this handle and return local
        // values. Validate every group before any rows can escape.
        if metadata
            .row_groups()
            .iter()
            .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
            .any(|column| column.file_path().is_some_and(|path| !path.is_empty()))
        {
            return Err(StorageError::Decode(
                "external column chunks require separate file grants".into(),
            ));
        }
        Ok(())
    }

    fn single_file_mask(&self, metadata: &ParquetMetaData) -> Result<ProjectionMask, StorageError> {
        Self::check_single_file(metadata)?;
        Ok(ProjectionMask::roots(
            metadata.file_metadata().schema_descr(),
            self.roots.iter().copied(),
        ))
    }

    #[cfg(feature = "host-integration")]
    fn helper_mask(
        &self,
        metadata: &ParquetMetaData,
    ) -> Result<(ExecutionPermit, ProjectionMask), StorageError> {
        Self::check_single_file(metadata)?;
        let schema = metadata.file_metadata().schema_descr();
        // Roots are unique, sorted and resolved against this file.
        if self.roots.len() == schema.root_schema().get_fields().len() {
            return Ok((ExecutionPermit::Free, ProjectionMask::all()));
        }
        // Parquet 60.1 stores a Vec<bool> indexed by physical leaf. Use
        // the sorted roots directly to avoid a second, root-sized mask.
        let count = schema.num_columns();
        let bytes = std::alloc::Layout::array::<bool>(count)
            .ok()
            .and_then(|layout| u64::try_from(layout.size()).ok())
            .ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper leaf mask too large".into())
            })?;
        let credit = ExecutionPermit::take(bytes)?;
        let leaves = (0..count).filter(|&leaf| {
            self.roots
                .binary_search(&schema.get_column_root_idx(leaf))
                .is_ok()
        });
        Ok((credit, ProjectionMask::leaves(schema, leaves)))
    }

    fn batch_rows(
        &self,
        schema: &SchemaRef,
        missing: bool,
        rows: DecodeBatchRows,
    ) -> DecodeBatchRows {
        rows.for_widths(
            missing,
            self.roots
                .iter()
                .map(|&i| schema.field(i).data_type().primitive_width()),
        )
    }

    fn rank(&self, field: usize) -> usize {
        self.roots
            .binary_search(&field)
            .expect("field index is in the selected set by construction")
    }
}

// One physical byte decoder for whole objects. Each adapter binds its
// projection and visibility before handing us physical column ordinals.
// A batch is decoded when it is asked for, so a file that is damaged further
// on gives its error there.
fn file_batches(
    bytes: Bytes,
    builder: ParquetRecordBatchReaderBuilder<Bytes>,
    columns: &PhysicalProjection,
    interrupt: Option<&ReadInterrupt>,
) -> Result<BatchReader, StorageError> {
    let projection = columns.single_file_mask(builder.metadata())?;
    let scalars = int96::count(&builder, columns);
    let reader: BatchReader = if scalars > 0 {
        int96::open(builder, bytes, columns, scalars, None)?
    } else {
        Box::new(
            builder
                .with_projection(projection)
                .build()
                .map_err(|e| StorageError::Decode(format!("parquet reader: {e}")))?
                .map(|batch| batch.map_err(|e| StorageError::Decode(format!("parquet read: {e}")))),
        )
    };
    #[cfg(test)]
    let reader = decoded_tests::counted(reader);
    let (mut reader, interrupt) = (reader, interrupt.cloned());
    // Ask the host on every pull, including the one that observes EOF.
    Ok(Box::new(std::iter::from_fn(move || {
        if let Some(Err(error)) = interrupt.as_ref().map(ReadInterrupt::check) {
            return Some(Err(error));
        }
        reader.next()
    })))
}

enum BatchSource {
    Reading(BatchReader),
    Pruned(BatchReader, row_positions::SelectedRows),
    Placed(filter_first::PlacedBatches),
    Exhausted,
    Failed(StorageError),
}

struct ParsedFooter {
    metadata: ArrowReaderMetadata,
    pin: Option<Arc<crate::cache::descriptors::Entry>>,
}

/// Projected row iterator over one parquet object.
pub struct ParquetRows {
    /// Batches are decoded on demand, also those of a delete file, which
    /// `open_all` fetches whole.
    batches: BatchSource,
    footer_pin: Option<Arc<crate::cache::descriptors::Entry>>,
    current: Option<RecordBatch>,
    row: usize,
    column_names: Vec<String>,
    column_indices: Vec<usize>,
    /// Repeated projections only. First output slot per decoded column,
    /// built on the first visible pull and never retaining array references.
    visible_first: Option<Box<[usize]>>,
    /// width of the caller's projection (`column_indices` may exceed it —
    /// eq-delete internal columns ride beyond this mark)
    projection_len: usize,
    /// 2a: row groups skipped by exact min/max stats at open (0 when the
    /// predicate kept everything, stats were absent, or the schema is not
    /// flat 1:1)
    pub(crate) row_groups_pruned: usize,
    pub(crate) row_groups_total: usize,
    /// Rows left unread by the bounds of their pages, those of whole groups
    /// not among them.
    #[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
    pub(crate) page_rows_skipped: u64,
    /// Rows whose other columns were not decoded, since no filter column
    /// admits them. Grows while the file is read.
    decode_rows_skipped: Arc<std::sync::atomic::AtomicU64>,
    /// Physical bits examined and cleared by final batch masks, before deletes.
    pub(crate) mask_examined: u64,
    pub(crate) mask_rejected: u64,
    /// 2b: compiled row-level filter (None = no filter / nothing dropped)
    row_filter: Option<RowFilter>,
    /// Where the scan puts the cutoff of a top N, while this file is read.
    late: Option<Arc<RowCutoff>>,
    /// The aggregate above asks only which keys have two distinct values.
    reduction: Option<reduction::Reduction>,
    // Drop the filter before refunding its copied UTF-8 contents.
    #[cfg(feature = "host-integration")]
    _filter_text_credit: ExecutionPermit,
    /// The file gave a row, whether or not a condition or a delete drops it.
    pub(crate) read_rows: bool,
    num_rows_in_current: usize,
    /// Absolute position of the current row within the FILE (position
    /// deletes are file-scoped, doc 07).
    batch_start_abs: u64,
    deletes: RowDeletes,
    /// Bound hidden and projected fields per equality-key layout.
    eq_col_indices: Vec<equality::Layout>,
    /// Columns of the projection or the equality-delete keys this file
    /// provably lacks (schema evolution, spec 05 §4): every batch gains
    /// that many columns of their own types after the file's own -- NULL,
    /// or the schema's initial default -- and the index maps point the
    /// absent names at them.
    null_columns: usize,
    /// What each of those columns carries, in their order.
    absent_as: Vec<Absence>,
    /// The file's projected fields followed by one per absent name.
    null_schema: Option<SchemaRef>,
    /// The columns of a decoded batch that hold text as plain bytes.
    unmarked: Option<unmarked_text::Columns>,
    /// The projected columns whose stored bytes the host wants.
    bytes: fixed_bytes::Columns,
    // Drop current, names, indices, defaults, private fields and the
    // schema's reference slice before refunding the cursor's credit.
    #[cfg(feature = "host-integration")]
    _projection_credit: ExecutionPermit,
}

impl std::fmt::Debug for ParquetRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetRows")
            .field("row", &self.row)
            .field("num_rows_in_current", &self.num_rows_in_current)
            .field("batch_start_abs", &self.batch_start_abs)
            .finish_non_exhaustive()
    }
}

/// The rows of a batch to hand over, as `keep_mask` forms them.
struct KeepMask {
    /// One bit for each physical row, or `None` for every row.
    rows: Option<arrow::buffer::BooleanBuffer>,
    /// The bits of a final mask whose cleared bits are not counted yet.
    /// `rows` is then that mask as the scan's conditions gave it, so the
    /// row list has its set bits, and counting them there saves a pass
    /// over the mask. The caller owes `mask_rejected` the difference.
    uncounted: Option<usize>,
}

// Fields drop in declaration order. On early return the allocation
// must be gone before another worker can spend its credit.
struct LiveIndices<T> {
    rows: Vec<u32>,
    credit: T,
}

// Neither list needs more slots than requested names. Physical matches
// are capped by the file roots and missing names by the table column map.
#[cfg(feature = "host-integration")]
fn helper_name_capacity(
    limit: usize,
    projected: usize,
    keys: impl Iterator<Item = usize>,
) -> usize {
    let mut capacity = projected.min(limit);
    for width in keys {
        if capacity == limit {
            break;
        }
        capacity += width.min(limit - capacity);
    }
    capacity
}

// The temporary vector and Arrow's Fields slice each hold this many
// bytes of references. Individual fields can outlive both containers.
#[cfg(feature = "host-integration")]
fn helper_schema_bytes(physical: usize, missing: usize) -> Option<u64> {
    if missing == 0 {
        return Some(0);
    }
    let slots = physical.checked_add(missing)?;
    let layout = std::alloc::Layout::array::<arrow::datatypes::FieldRef>(slots).ok()?;
    u64::try_from(layout.size()).ok()
}

#[cfg(feature = "host-integration")]
fn helper_absence_bytes(
    missing: &[&str],
    projected: usize,
    columns: Option<SchemaColumns<'_>>,
) -> Option<u64> {
    let slots = std::alloc::Layout::array::<Absence>(missing.len())
        .ok()?
        .size();
    // Only the suffix used exclusively by equality deletes stays private
    // to this cursor. Projected fields can outlive even the batch buffers.
    let bytes = missing
        .get(projected..)?
        .iter()
        .try_fold(slots, |total, name| {
            total
                .checked_add(size_of::<arrow::datatypes::Field>())?
                .checked_add(name.len())
        })?;
    let bytes = missing.iter().try_fold(bytes, |total, name| {
        let payload = match columns?.get(*name)?.absent.as_ref()? {
            Absence::Default(_, CellValue::Str(value)) => value.len(),
            Absence::Default(_, CellValue::Bytes(value)) => value.len(),
            _ => 0,
        };
        total.checked_add(payload)
    })?;
    u64::try_from(bytes).ok()
}

#[cfg(feature = "host-integration")]
fn helper_read_set_layout(
    roots: usize,
    projected: usize,
    key_widths: impl Iterator<Item = usize>,
) -> Option<(usize, u64)> {
    use std::alloc::Layout;
    let capacity = helper_name_capacity(roots, projected, key_widths);
    let names = Layout::array::<&str>(capacity).ok()?.size();
    let indices = Layout::array::<usize>(capacity).ok()?.size();
    Some((capacity, u64::try_from(names.checked_add(indices)?).ok()?))
}

#[cfg(feature = "host-integration")]
fn helper_projection_bytes(
    mut lengths: impl ExactSizeIterator<Item = usize>,
    layouts: usize,
    mut key_widths: impl Iterator<Item = usize>,
) -> Option<u64> {
    use std::alloc::Layout;
    let names = Layout::array::<String>(lengths.len()).ok()?.size();
    let indices = Layout::array::<usize>(lengths.len()).ok()?.size();
    let bytes = lengths.try_fold(names.checked_add(indices)?, |total, len| {
        total.checked_add(Layout::array::<u8>(len).ok()?.size())
    })?;
    let keys = Layout::array::<equality::Layout>(layouts).ok()?.size();
    let bytes = key_widths.try_fold(bytes.checked_add(keys)?, |total, width| {
        total.checked_add(Layout::array::<usize>(width).ok()?.size())
    })?;
    u64::try_from(bytes).ok()
}

/// Decode data and delete files in the units of their Parquet statistics.
/// An embedded Arrow schema can describe a DATE in days as Date64 in
/// milliseconds. Applying that hint would make pruning and decoding disagree.
fn footer_types_only(metadata: &ParquetMetaData) -> Result<ArrowReaderOptions, ParquetError> {
    use arrow::datatypes::{DataType, TimeUnit};
    use parquet::basic::Type::INT96;

    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let desc = metadata.file_metadata().schema_descr();
    let roots = desc.root_schema().get_fields();
    // Only top-level primitive columns can be projected. Walk roots, not
    // leaves, so an unprojected nested field cannot shift column positions.
    let legacy = |field: &parquet::schema::types::Type| {
        field.is_primitive() && field.get_physical_type() == INT96
    };
    if !roots.iter().any(|field| legacy(field)) {
        return Ok(options);
    }

    // INT96 stores a Julian day and nanos within the day. Converting the
    // entire instant to i64 nanos first wraps dates outside 1677..2262.
    // Declare the output unit here. The scalar cursor in int96.rs
    // computes signed microseconds before discarding any precision.
    let mut schema = parquet::arrow::parquet_to_arrow_schema(desc, None)?;
    let mut fields = schema.fields.to_vec();
    for (field, root) in fields.iter_mut().zip(roots) {
        // Repeated INT96 is a list and an UNKNOWN annotation denotes Null.
        // Neither is a scalar timestamp, even in an unprojected column.
        if legacy(root)
            && matches!(
                field.data_type(),
                DataType::Timestamp(TimeUnit::Nanosecond, None)
            )
        {
            *field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(TimeUnit::Microsecond, None)),
            );
        }
    }
    schema.fields = fields.into();
    Ok(options.with_schema(Arc::new(schema)))
}

fn decoder_metadata(metadata: Arc<ParquetMetaData>) -> Result<ArrowReaderMetadata, ParquetError> {
    let options = footer_types_only(&metadata)?;
    ArrowReaderMetadata::try_new(metadata, options)
}

fn file_reader<T: ChunkReader + 'static>(
    source: T,
) -> Result<ParquetRecordBatchReaderBuilder<T>, ParquetError> {
    let physical = ParquetMetaDataReader::new().parse_and_finish(&source)?;
    let metadata = decoder_metadata(Arc::new(unmarked_text::unchecked_as_bytes(physical)?))?;
    Ok(ParquetRecordBatchReaderBuilder::new_with_metadata(
        source, metadata,
    ))
}

impl ParquetRows {
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn delete_first_row(&mut self) {
        self.deletes.positions.insert(0);
    }

    /// A group read by its filter columns, in which no row matched.
    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn from_unmatched_group(batch: &RecordBatch) -> Self {
        let empty = RecordBatch::new_empty(batch.schema());
        let mut rows = Self::from_test_batches(std::iter::empty());
        rows.batches = BatchSource::Placed(Box::new(std::iter::once(Ok((0, empty)))));
        rows
    }

    #[cfg(test)]
    pub(crate) fn from_test_batches(
        batches: impl Iterator<Item = Result<RecordBatch, StorageError>> + Send + 'static,
    ) -> Self {
        Self {
            footer_pin: None,
            batches: BatchSource::Reading(Box::new(batches)),
            current: None,
            row: 0,
            column_names: vec!["s".to_owned()],
            column_indices: vec![0],
            visible_first: None,
            #[cfg(feature = "host-integration")]
            _projection_credit: ExecutionPermit::Free,
            projection_len: 1,
            row_groups_pruned: 0,
            row_groups_total: 0,
            page_rows_skipped: 0,
            decode_rows_skipped: Arc::default(),
            mask_examined: 0,
            mask_rejected: 0,
            row_filter: None,
            late: None,
            reduction: None,
            #[cfg(feature = "host-integration")]
            _filter_text_credit: ExecutionPermit::Free,
            num_rows_in_current: 0,
            read_rows: false,
            batch_start_abs: 0,
            deletes: RowDeletes::default(),
            eq_col_indices: Vec::new(),
            null_columns: 0,
            null_schema: None,
            absent_as: Vec::new(),
            unmarked: None,
            bytes: fixed_bytes::Columns::default(),
        }
    }

    /// Open a parquet object with a projection (column names, in the
    /// requested order). Unknown columns are a Config error (doc 03 §5:
    /// schema drift surfaces cleanly).
    ///
    /// # Errors
    ///
    /// Returns the storage error unchanged when the footer or a range cannot be
    /// read, `StorageError::Decode` when the object is not a Parquet file this
    /// reader decodes, and `StorageError::Config` when a projected column is
    /// not in the file.
    pub fn open(io: &StorageIo, key: &str, projection: &[&str]) -> Result<Self, StorageError> {
        Self::open_internal(
            io,
            key,
            projection,
            RowDeletes::default(),
            None,
            crate::cache::global(),
            None,
        )
    }

    /// Open with delete filters applied (slice 20, doc 07). Equality-delete
    /// columns outside the projection join the internal read set (never
    /// exposed); an eq column missing from the file is a Config error.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::open`] does, and returns `StorageError::Config` when an
    /// equality-delete column is not in the file.
    pub fn open_with_deletes(
        io: &StorageIo,
        key: &str,
        projection: &[&str],
        deletes: RowDeletes,
        predicate: Option<&ScanPredicate>,
    ) -> Result<Self, StorageError> {
        Self::open_with_field_ids(io, key, projection, deletes, predicate, None, None)
    }

    /// `columns` describes the table's current schema (spec 05 §4): a
    /// column the schema lets a file lack reads as NULL, or as its initial
    /// default, for the file's rows when the file's field IDs prove the
    /// absence; any other absence is an error ([`logical_field_index`]).
    pub(crate) fn open_with_field_ids(
        io: &StorageIo,
        key: &str,
        projection: &[&str],
        deletes: RowDeletes,
        predicate: Option<&ScanPredicate>,
        binding: Option<ScopedFields<'_>>,
        columns: Option<SchemaColumns<'_>>,
    ) -> Result<Self, StorageError> {
        Self::open_with_guarded_row_groups(
            io,
            key,
            FileRead {
                projection,
                deletes,
                predicate: FilePredicates::new(predicate, None),
                binding,
                columns,
                guarded: None,
                text: None,
            },
        )
    }

    pub(crate) fn open_with_guarded_row_groups(
        io: &StorageIo,
        key: &str,
        read: FileRead<'_>,
    ) -> Result<Self, StorageError> {
        Self::open_internal_columns(io, key, read, crate::cache::global())
    }

    /// Open a file whose rows are copied into a new file of the table through
    /// their text. `read_columns` is what a scan of the table finds its columns
    /// by, so the copy has the values that the scan reads. A column whose text
    /// would be another value there is an error that names it.
    #[cfg(feature = "host-integration")]
    pub(crate) fn open_to_copy(
        io: &StorageIo,
        key: &str,
        projection: &[&str],
        columns: &[crate::writer::WriteColumn],
        read_columns: SchemaColumns<'_>,
    ) -> Result<Self, StorageError> {
        let read_budget = ReadBudget::start(io.read_interrupt())?;
        let mut ranged = RangedReader::new(io, crate::cache::global(), key, io.stat_len(key)?);
        ranged.read_budget = read_budget;
        let builder = ranged.finish_read(file_reader(ranged.clone()), "parquet open")?;
        let schema = builder.schema();
        let names = logical_parquet_names(builder.parquet_schema(), schema, None)?;
        let found =
            |name| logical_field_index(name, &names, builder.parquet_schema(), Some(read_columns));
        for column in columns {
            if let Some(index) = found(&column.name)? {
                let root = &builder.parquet_schema().root_schema().get_fields()[index];
                let stored = schema.field(index).data_type();
                check_copied_type(column, unmarked_text::meant(root, stored))?;
            }
        }
        let text = |name: &str| {
            let string = crate::catalog::metadata::IcebergType::String;
            columns.iter().any(|c| c.name == name && c.ty == string)
        };
        let read = FileRead {
            projection,
            deletes: RowDeletes::default(),
            predicate: FilePredicates::default(),
            binding: None,
            columns: Some(read_columns),
            guarded: None,
            text: Some(&text),
        };
        let bytes = |column: &&crate::writer::WriteColumn| {
            column.ty == crate::catalog::metadata::IcebergType::Binary
        };
        let bytes = columns.iter().filter(bytes).map(|c| c.name.clone());
        let bytes: Vec<String> = bytes.collect();
        let mut rows = Self::open_projected(ranged, builder, read)?;
        rows.take_as_bytes(&bytes)?;
        Ok(rows)
    }

    /// Decode physical types as in an ordinary scan. For a rewrite, also
    /// reject ambiguous field names or types in an embedded Arrow schema.
    /// Field metadata alone need not be identical.
    #[cfg(feature = "host-integration")]
    pub(crate) fn open_for_rewrite(
        io: &StorageIo,
        key: &str,
        file_len: u64,
        projection: &[&str],
        binding: ScopedFields<'_>,
    ) -> Result<Self, StorageError> {
        use arrow::datatypes::{DataType, Field};

        let mut ranged = RangedReader::new(io, crate::cache::global(), key, file_len);
        ranged.read_budget = ReadBudget::start(io.read_interrupt())?;
        let builder = ranged.finish_read(file_reader(ranged.clone()), "parquet rewrite open")?;
        let physical = builder.schema();
        // Without an embedded schema the library would infer nanoseconds
        // for INT96. That default is not a second schema to validate.
        let metadata = builder.metadata().file_metadata().key_value_metadata();
        let hinted = if metadata.is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry.key == parquet::arrow::ARROW_SCHEMA_META_KEY && entry.value.is_some()
            })
        }) {
            Arc::new(
                parquet::arrow::parquet_to_arrow_schema(builder.parquet_schema(), metadata)
                    .map_err(|e| StorageError::Decode(e.to_string()))?,
            )
        } else {
            Arc::clone(physical)
        };
        let names = logical_parquet_names(builder.parquet_schema(), physical, Some(binding))?;
        let roots = builder.parquet_schema().root_schema().get_fields();
        let differs = |root, name, field: &Field, hint: &Field| {
            let stored = unmarked_text::meant(root, field.data_type());
            // No hint of text leaves the bytes of a text that is marked.
            let hinted = match hint.data_type() {
                DataType::Binary => unmarked_text::meant(root, hint.data_type()),
                other => other,
            };
            field.name() != hint.name()
                || !(compatible_arrow_type(stored, hinted)
                    || (*hinted == DataType::Utf8
                        && unmarked_text::is_string(name, stored, binding.fields)))
                || (!name.is_empty() && name != field.name())
        };
        if hinted.fields().len() != physical.fields().len()
            || names
                .into_iter()
                .enumerate()
                .any(|(i, name)| differs(&roots[i], name, physical.field(i), hinted.field(i)))
        {
            return Err(StorageError::Decode(
                "ambiguous Parquet rewrite schema".into(),
            ));
        }
        let text = |name: &str| {
            matches!(
                binding.fields.get(name),
                Some((_, crate::catalog::metadata::IcebergType::String))
            )
        };
        Self::open_projected(
            ranged,
            builder,
            FileRead {
                projection,
                deletes: RowDeletes::default(),
                predicate: FilePredicates::default(),
                binding: Some(binding),
                columns: None,
                guarded: None,
                text: Some(&text),
            },
        )
    }

    pub(crate) fn open_with_footer(
        footer: crate::read_parallel::PreparedFooter,
        read: FileRead<'_>,
    ) -> Result<Self, StorageError> {
        use crate::read_parallel::PreparedFooter;

        let PreparedFooter {
            io,
            key,
            footer,
            slot,
        } = footer;
        let ranged = RangedReader::new(&io, crate::cache::global(), &key, footer.file_len);
        ranged.observe_declared_footer(&footer);
        let metadata = Self::parse_footer(&ranged, &footer)?;
        // The slot guards the retained footer bytes: released once parsed.
        drop(footer);
        drop(slot);
        Self::open_with_metadata(ranged, metadata, read)
    }

    /// Parse a footer already read at `footer.file_len`.
    fn parse_footer(
        ranged: &RangedReader,
        footer: &crate::read_parallel::ParquetFooter,
    ) -> Result<ParsedFooter, StorageError> {
        use crate::cache::descriptors::Lookup;

        let scoped = ranged.descriptor_scope() && footer.file_len == ranged.len;
        let lookup = if scoped {
            crate::read_profile::observe_metadata(|work| {
                work.opens += 1;
                work.footer_bytes += footer.bytes.len() as u64;
            });
            ranged
                .cache
                .lookup_descriptor(|| ranged.descriptor_identity(), &footer.bytes, None)
        } else {
            Lookup::Parse
        };
        let (metadata, pin) = match lookup {
            Lookup::Hit(pin) => {
                let crate::cache::descriptors::Physical::Footer(metadata) = &pin.physical else {
                    unreachable!("footer keys hold only footers")
                };
                (metadata.clone(), Some(pin))
            }
            lookup => {
                if scoped {
                    crate::read_profile::observe_metadata(|work| work.parses += 1);
                }
                let mut reader = ParquetMetaDataReader::new();
                reader
                    .try_parse_sized(&footer.bytes, footer.file_len)
                    .map_err(|err| StorageError::Decode(format!("parquet open: {err}")))?;
                // Before it is cached, so that a hit needs no copy.
                let physical = reader
                    .finish()
                    .and_then(unmarked_text::unchecked_as_bytes)
                    .map_err(|err| StorageError::Decode(format!("parquet open: {err}")))?;
                if scoped {
                    crate::read_profile::observe_metadata(|work| work.parsed += 1);
                }
                let metadata = Arc::new(physical);
                let pin = if let Lookup::Load(miss) = lookup {
                    ranged
                        .cache
                        .publish_footer(&ranged.io, miss, &footer.bytes, metadata.clone())
                } else {
                    None
                };
                (metadata, pin)
            }
        };
        decoder_metadata(metadata)
            .map(|metadata| ParsedFooter { metadata, pin })
            .map_err(|err| StorageError::Decode(format!("parquet open: {err}")))
    }

    fn open_with_metadata(
        ranged: RangedReader,
        parsed: ParsedFooter,
        read: FileRead<'_>,
    ) -> Result<Self, StorageError> {
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(ranged.clone(), parsed.metadata);
        let mut rows = Self::open_projected(ranged, builder, read)?;
        rows.footer_pin = parsed.pin;
        Ok(rows)
    }

    /// Open with no schema-evolution context: a projected column absent
    /// from the file is an error whatever the table's schema says of it.
    fn open_internal(
        io: &StorageIo,
        key: &str,
        projection: &[&str],
        deletes: RowDeletes,
        predicate: Option<&ScanPredicate>,
        cache: &'static BlockCache,
        binding: Option<ScopedFields<'_>>,
    ) -> Result<Self, StorageError> {
        Self::open_internal_columns(
            io,
            key,
            FileRead {
                projection,
                deletes,
                predicate: FilePredicates::new(predicate, None),
                binding,
                columns: None,
                guarded: None,
                text: None,
            },
            cache,
        )
    }

    /// `columns` describes the table's current schema (spec 05 §4): a
    /// column the schema lets a file lack reads as NULL, or as its initial
    /// default, for the file's rows when the file's field IDs prove the
    /// absence; any other absence is an error ([`logical_field_index`]).
    fn open_internal_columns(
        io: &StorageIo,
        key: &str,
        read: FileRead<'_>,
        cache: &'static BlockCache,
    ) -> Result<Self, StorageError> {
        // P0b (spec 15 §6.3a): ranged, cached, projection-pruned open.
        // The builder reads ONLY the footer/metadata (two small ranged
        // GETs); column chunks are fetched per projected column when the
        // reader materializes — the whole-file get_bytes this used to do
        // fetched every column of every row group regardless.
        let read_budget = ReadBudget::start(io.read_interrupt())?;
        let declared = io.declared_len();
        if read_budget.is_some() || declared.is_none() {
            let file_len = match declared {
                Some(len) => len,
                None => io.stat_len(key)?,
            };
            let mut ranged = RangedReader::new(io, cache, key, file_len);
            ranged.read_budget = read_budget;
            let builder = ranged.finish_read(file_reader(ranged.clone()), "parquet open")?;
            return Self::open_projected(ranged, builder, read);
        }
        let file_len = declared.expect("the declared-length path requires a length");
        // The manifest declares the length (spec 23 §5): no HEAD. The footer
        // ranges take the cache the builder's own reads would have, so a
        // statement that opens the file again is served what it already read.
        let footer = io
            .read(read_footer(
                io,
                key,
                Some(file_len),
                None,
                FooterFetch::Cached(cache),
                io.read_window_growth.prefetch_footer(io.continued_file),
            ))?
            .ok_or_else(|| {
                StorageError::Decode(format!(
                    "parquet open: {key} has no Parquet footer at the manifest's length"
                ))
            })?;
        let ranged = RangedReader::new(io, cache, key, footer.file_len);
        ranged.observe_declared_footer(&footer);
        let metadata = Self::parse_footer(&ranged, &footer)?;
        Self::open_with_metadata(ranged, metadata, read)
    }

    fn open_projected(
        mut ranged: RangedReader,
        builder: ParquetRecordBatchReaderBuilder<RangedReader>,
        read: FileRead<'_>,
    ) -> Result<Self, StorageError> {
        let FileRead {
            projection,
            mut deletes,
            predicate,
            binding,
            columns,
            guarded,
            text,
        } = read;
        prepare_deletes(&mut deletes, builder.metadata())?;
        let ruled_out = predicate.rules_out(builder.parquet_schema())?;
        // Without its binding, no field of the file is resolved or checked.
        let binding = binding.filter(|_| !ruled_out);
        let stand_in = AbsentProjection::of(ruled_out, projection, &mut deletes)?;
        let columns = stand_in.as_ref().map(|absent| &absent.columns).or(columns);
        let arrow_schema = builder.schema().clone();
        let mut set = ReadSet::resolve(
            builder.parquet_schema(),
            &arrow_schema,
            projection,
            &deletes.equality,
            binding,
            columns,
        )?;
        let text = text.filter(|_| !ruled_out);
        let (arrow_schema, unmarked) =
            set.unmarked_text(&arrow_schema, builder.parquet_schema(), text)?;
        set.check_types(&arrow_schema, builder.parquet_schema(), binding)?;
        let shared = set.admit_guarded(guarded, builder.parquet_schema(), &arrow_schema)?;
        let decimal_mask = predicate.decimal_batch_mask.and_then(|mask| {
            let coverage = DecimalCoverage::bind(binding?, builder.parquet_schema())?;
            Some((mask, coverage))
        });
        let roots = predicate.with_guarded(shared.map(|guard| guard.predicate));
        let predicate = roots.iter().next().map(|_| roots).filter(|_| !ruled_out);
        let reuse_roots = set.reuses_roots();
        #[cfg(feature = "host-integration")]
        let roots_credit = set.roots_credit(reuse_roots)?;
        let file_roots = PhysicalRead {
            physical: set.physical(reuse_roots),
            #[cfg(feature = "host-integration")]
            roots_credit,
            reuse_roots,
            #[cfg(feature = "host-integration")]
            funded_helper: set.funded_helper,
        };
        let read_order = file_roots.order(&set.read_field_indices);
        ranged.io.decode_batch_rows = file_roots.physical.batch_rows(
            &arrow_schema,
            !set.missing.is_empty(),
            ranged.io.decode_batch_rows,
        );
        let plan = ReadPlan::new(&ranged, builder, &file_roots, &deletes, predicate)?;
        let statistics = StatisticNames {
            names: &mut set.logical_names,
            binding,
            columns,
            read_order,
            projected_fields: set.projected_fields,
            ruled_out,
        };
        let plan = plan.prune(&ranged, &arrow_schema, predicate, statistics)?;

        // Pruning is the last consumer. Refund before the reader copies
        // the selected group list for each projected leaf.
        drop(set.logical_names);
        #[cfg(feature = "host-integration")]
        drop(set.logical_credit);

        let resolved = Resolved {
            projection,
            columns,
            predicate,
            arrow_schema: &arrow_schema,
            keys: &deletes.equality,
            physical: &file_roots.physical,
            read_order,
            read_names: &set.read_names,
            projected_fields: set.projected_fields,
            missing: &set.missing,
            projected_missing: set.projected_missing,
            unmarked: unmarked.as_ref(),
            #[cfg(feature = "host-integration")]
            funded_helper: set.funded_helper,
            #[cfg(feature = "host-integration")]
            roots,
            decimal_mask,
        };
        let layout = plan.read(ranged, &resolved)?;
        // From here on the columns are known by their place in a batch.
        let unmarked = unmarked.map(|columns| columns.in_batch(&file_roots.physical));

        // Both the augmented schema and the final delete-key ranks are
        // complete. The transferred vector still uses the read-set debit.
        drop(file_roots.physical);
        #[cfg(feature = "host-integration")]
        drop(file_roots.roots_credit);
        drop(set.missing);
        #[cfg(feature = "host-integration")]
        drop(set.missing_credit);
        drop(set.read_names);
        drop(set.read_field_indices);
        #[cfg(feature = "host-integration")]
        drop(set.read_credit);

        let mut column_names = Vec::with_capacity(projection.len());
        column_names.extend(projection.iter().map(|name| (*name).to_owned()));
        let mut rows = layout.into_rows(deletes, column_names);
        rows.unmarked = unmarked;
        Ok(rows)
    }

    /// Plans the windows that read the projected chunks.
    /// `predicate` decides whether the bytes ahead of the footer are kept for
    /// the page indexes; `budgeted` says a read budget admitted this open.
    fn plan_windows<'r>(
        ranged: &'r RangedReader,
        builder: &ParquetRecordBatchReaderBuilder<RangedReader>,
        proj_mask: &ProjectionMask,
        deletes: &RowDeletes,
        predicate: Option<FilePredicates<'_>>,
        chunks: &'r [Range<u64>],
        budgeted: bool,
    ) -> WindowPlan<'r> {
        let io = &ranged.io;
        let mut budget = if io.read_window_growth == ReadWindowGrowth::Off || chunks.is_empty() {
            None
        } else {
            let leaf_count = (0..builder.parquet_schema().num_columns())
                .filter(|&index| proj_mask.leaf_included(index))
                .take(PARQUET_MAX_BUDGETED_SLOTS + 1)
                .count();
            WindowBudget::for_projection(io.read_window_growth, leaf_count, io.range_ceiling()).map(
                |mut budget| {
                    // In a single row group each selected chunk is consumed in
                    // order. Conditions run on decoded batches and do not change
                    // that. Once continuation is
                    // observed (batch 1+ of file 1, or at open on a later file),
                    // fill an existing slot in one request instead of repeating
                    // 8 KiB header and 64 KiB growth-probe GETs — for both narrow
                    // (1..=4 leaves) and wide (5..=64 leaves) projections.
                    budget.fill_on_continued_miss = budget.slots >= 1
                        && builder.metadata().num_row_groups() == 1
                        && deletes.positions.is_empty()
                        && deletes.equality.is_empty()
                        && deletes.deletion_vector.is_none();
                    budget
                },
            )
        };
        // Admission owns a single charged slot. Never activate ordinary
        // growth, coalescing or prefetch alongside it.
        if budgeted {
            if let Some(window) = budget.take().filter(|w| {
                w.fill_on_continued_miss
                    && io.continued_file
                    && io.read_interrupt().is_some()
                    && single_unindexed(builder.metadata())
            }) {
                *ranged.ahead.funded.lock().unwrap() =
                    FundedWindow::plan(chunks, io.read_coalescing, window.bytes_per_slot);
            }
        }
        let eligible = budget.is_some_and(|budget| budget.fill_on_continued_miss);
        let promote_at_open = io
            .read_window_growth
            .promote_at_open(io.continued_file, eligible);
        // The first bulk file, like a later file, has no consumed prefixes.
        // Charge each touching run against the existing window budget.
        let prefix = ranged.ahead.footer_prefix.lock().unwrap().take();
        let tail = prefix
            .as_ref()
            .filter(|_| predicate.is_some())
            .map(|prefix| (prefix.start, prefix.bytes.clone()));
        WindowPlan {
            chunks,
            budget,
            eligible,
            promote_at_open,
            tail,
            prefix,
        }
    }

    /// Charges the touching runs of chunks against the window budget, then
    /// settles prefetch and the growth that starts with the open.
    fn arm_windows(ranged: &RangedReader, metadata: &ParquetMetaData, plan: &mut WindowPlan<'_>) {
        let io = &ranged.io;
        if (io.continued_file || io.read_window_growth == ReadWindowGrowth::Bulk)
            && io.read_coalescing
            && plan.eligible
            && single_unindexed(metadata)
        {
            if let (Some(&footer), Some(ordinary)) =
                (ranged.ahead.footer_start.get(), plan.budget.as_mut())
            {
                let mut runs = touching_pairs(plan.chunks, footer, ordinary, io.range_ceiling());
                if let Some(prefix) = plan.prefix.take() {
                    for run in &mut runs {
                        if let Some((_, bytes)) = prefix.intersection(run.range.clone()) {
                            // Copy only the charged suffix, never pin the rest of the tail.
                            *run.bytes.get_mut().unwrap() = Box::from(bytes.as_ref());
                        }
                    }
                }
                let _ = ranged.ahead.touching_pairs.set(runs);
            }
        }
        plan.budget = plan.budget.filter(|ordinary| ordinary.slots != 0);
        let budget = plan.budget;
        let prefetch_allowed = io.range_prefetch_concurrency > 1
            && budget.is_some()
            && metadata.page_index().is_none()
            && metadata.row_groups().iter().all(|group| {
                group
                    .columns()
                    .iter()
                    .all(|column| column.index_page_offset().is_none())
            });
        let _ = ranged.ahead.prefetch_allowed.set(prefetch_allowed);
        if let Some(budget) = budget.filter(|_| plan.promote_at_open) {
            let _ = ranged.ahead.growth.set(budget);
        }
    }

    /// Places the projection and the absent columns in the masked batch.
    fn place_outputs(
        resolved: &Resolved<'_>,
        #[cfg(feature = "host-integration")] credits: (ExecutionPermit, ExecutionPermit),
    ) -> PlacedOutputs {
        let Resolved {
            projection,
            columns,
            arrow_schema,
            physical,
            missing,
            ..
        } = *resolved;
        let projection_len = projection.len();
        let null_columns = missing.len();
        // Declare credit first so an unwind frees all local vectors first.
        #[cfg(feature = "host-integration")]
        let (projection_credit, schema_scratch) = credits;
        // projected column c -> its position in the masked batch
        let mut column_indices = Vec::with_capacity(projection_len);
        column_indices.extend(projection.iter().map(|name| resolved.position(name)));
        let absent_as = absences(missing, null_columns, columns);
        let null_schema = (null_columns > 0)
            .then(|| augmented_schema(arrow_schema, physical, missing, &absent_as));
        // Arrow converts Vec<FieldRef> to Arc<[FieldRef]>. Only the
        // latter survives construction, under projection_credit.
        #[cfg(feature = "host-integration")]
        drop(schema_scratch);
        PlacedOutputs {
            null_schema,
            absent_as,
            column_indices,
            #[cfg(feature = "host-integration")]
            projection_credit,
        }
    }

    /// Compiles the row filter and places the equality-delete keys in the
    /// masked batch.
    fn lay_out(
        resolved: &Resolved<'_>,
        outputs: PlacedOutputs,
        opened: Opened,
        #[cfg(feature = "host-integration")] filter_text_credit: ExecutionPermit,
    ) -> RowsLayout {
        let Resolved {
            projection,
            keys,
            projected_fields,
            missing,
            projected_missing,
            ..
        } = *resolved;
        let PlacedOutputs {
            null_schema,
            absent_as,
            column_indices,
            #[cfg(feature = "host-integration")]
            projection_credit,
        } = outputs;
        let projection_len = projection.len();
        let null_columns = missing.len();
        let layouts = equality::layouts(keys).count();
        // 2b (doc 06 §1 step 6): compile the row-level filter against the
        // projection. Predicate fields outside the projection are dropped
        // (PG re-checks every row); conservative by construction.
        let row_filter = resolved.row_filter(projection);

        // eq columns resolve within the masked batch too (they may be
        // projected or internal-only); one the file lacks meets NULL -- or
        // its initial default -- in every row, exactly as that row's value
        // reads, so the delete matches what it would match in SQL
        // (`col IS NULL` keys match a NULL, any other value none)
        let mut eq_col_indices = Vec::with_capacity(layouts);
        let mut end = 0;
        for group in equality::layouts(keys) {
            end += group.len();
            let indices = group[0]
                .columns
                .iter()
                .map(|c| resolved.position(c))
                .collect();
            eq_col_indices.push(equality::Layout { end, indices });
        }
        RowsLayout {
            eq_col_indices,
            row_filter,
            #[cfg(feature = "host-integration")]
            filter_text_credit,
            null_schema,
            absent_as,
            column_indices,
            #[cfg(feature = "host-integration")]
            projection_credit,
            null_columns,
            projection_len,
            // The read set counts distinct outputs before private keys.
            distinct_outputs: projected_fields + projected_missing,
            opened,
        }
    }

    /// Open with ALL columns of the file's own schema (no projection).
    ///
    /// # Errors
    ///
    /// Returns the storage error unchanged when the object cannot be read, and
    /// `StorageError::Decode` when it is not a Parquet file this reader
    /// decodes. Its pages are decoded as the rows are read, so damage in one
    /// of them is an error of [`Self::advance`].
    pub fn open_all(io: &StorageIo, key: &str) -> Result<Self, StorageError> {
        Self::open_eager_with_field_ids(io, key, None)
    }

    pub(crate) fn open_eager_with_field_ids(
        io: &StorageIo,
        key: &str,
        binding: Option<ScopedFields<'_>>,
    ) -> Result<Self, StorageError> {
        Self::open_eager(io, key, binding, DeleteText::default())
    }

    /// Open a whole delete file whose columns `text` are strings of the table or
    /// of the format. A byte array without the annotation of a string is read
    /// as one. Every error of its content names the file.
    pub(crate) fn open_deletes(
        io: &StorageIo,
        key: &str,
        binding: Option<ScopedFields<'_>>,
        text: DeleteText<'_>,
    ) -> Result<Self, StorageError> {
        let file = key.to_owned();
        let named = move |error| match error {
            StorageError::Decode(what) => {
                StorageError::Decode(format!("delete file {file}: {what}"))
            }
            other => other,
        };
        let mut rows = Self::open_eager(io, key, binding, text).map_err(&named)?;
        if let BatchSource::Reading(batches) = rows.batches {
            let batches = batches.map(move |batch| batch.map_err(&named));
            rows.batches = BatchSource::Reading(Box::new(batches));
        }
        Ok(rows)
    }

    fn open_eager(
        io: &StorageIo,
        key: &str,
        binding: Option<ScopedFields<'_>>,
        text: DeleteText<'_>,
    ) -> Result<Self, StorageError> {
        let raw = if crate::memory::front::enabled() {
            if let Some(interrupt) = io.read_interrupt() {
                interrupt.check()?;
            }
            let len = match io.declared_len() {
                Some(len) => len,
                None => io.stat_len(key)?,
            };
            let permit = BufferPermit::exact(len)?;
            permit.into_bytes(io.get_parquet_bytes_exact(key, len, None)?)
        } else {
            Bytes::from(io.get_bytes(key)?)
        };
        let interrupt = io.read_interrupt();
        if let Some(interrupt) = interrupt {
            interrupt.check()?;
        }
        let builder = file_reader(raw.clone())
            .map_err(|e| StorageError::Decode(format!("parquet open: {e}")))?;
        let logical_names =
            logical_parquet_names(builder.parquet_schema(), builder.schema(), binding)?;
        let mut columns = Vec::with_capacity(logical_names.len());
        let mut names = Vec::with_capacity(logical_names.len());
        let mut unmarked = Vec::new();
        let roots = builder.parquet_schema().root_schema().get_fields();
        for (i, name) in logical_names.into_iter().enumerate() {
            if binding.is_some_and(|binding| !binding.fields.contains_key(name)) {
                continue;
            }
            let mut ty = builder.schema().field(i).data_type();
            let string = text.columns.contains(&name);
            if unmarked_text::is_marked(&roots[i]) || (string && unmarked_text::holds(ty)) {
                unmarked.push(names.len());
                ty = &arrow::datatypes::DataType::Utf8;
            } else if string && text.only && *ty != arrow::datatypes::DataType::Utf8 {
                return Err(StorageError::Decode(format!(
                    "field {name:?} has incompatible physical type {ty} for Iceberg String"
                )));
            }
            if let Some(binding) = binding {
                if !is_supported_arrow_type(ty) {
                    return Err(StorageError::Decode(format!(
                        "delete key {name:?} has unsupported type {ty}"
                    )));
                }
                if !text.any_type {
                    validate_iceberg_type(name, ty, binding.fields)?;
                }
            }
            names.push(name.to_owned());
            columns.push(i);
        }
        let indices: Vec<usize> = (0..names.len()).collect();
        let mut batches = file_batches(raw, builder, &PhysicalProjection::new(columns), interrupt)?;
        if !unmarked.is_empty() {
            batches = Box::new(batches.map(move |batch| {
                unmarked_text::read(batch?, &unmarked).map_err(StorageError::Decode)
            }));
        }
        Ok(Self {
            footer_pin: None,
            num_rows_in_current: 0,
            read_rows: false,
            batches: BatchSource::Reading(batches),
            current: None,
            row: 0,
            column_names: names,
            projection_len: indices.len(),
            column_indices: indices,
            visible_first: None,
            #[cfg(feature = "host-integration")]
            _projection_credit: ExecutionPermit::Free,
            row_groups_pruned: 0,
            row_groups_total: 0,
            page_rows_skipped: 0,
            decode_rows_skipped: Arc::default(),
            mask_examined: 0,
            mask_rejected: 0,
            row_filter: None,
            late: None,
            reduction: None,
            #[cfg(feature = "host-integration")]
            _filter_text_credit: ExecutionPermit::Free,
            batch_start_abs: 0,
            deletes: RowDeletes::default(),
            eq_col_indices: Vec::new(),
            null_columns: 0,
            null_schema: None,
            absent_as: Vec::new(),
            unmarked: None,
            bytes: fixed_bytes::Columns::default(),
        })
    }

    /// Rows so far whose other columns were not decoded, since the filter
    /// columns rule them out.
    #[must_use]
    pub fn decode_rows_skipped(&self) -> u64 {
        self.decode_rows_skipped
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[must_use]
    pub fn column_names(&self) -> &[String] {
        &self.column_names
    }

    /// Release input and decoded buffers when the host has terminated its cursor.
    #[cfg(feature = "host-integration")]
    pub(crate) fn discard_batches(&mut self) {
        self.current = None;
        if !matches!(self.batches, BatchSource::Failed(_)) {
            self.batches = BatchSource::Exhausted;
        }
    }

    fn stop_after_error(&mut self, error: StorageError) -> StorageError {
        self.batches = BatchSource::Failed(error.clone());
        self.current = None;
        error
    }

    fn advance_batch(&mut self) -> Result<bool, StorageError> {
        // Preserve the absolute position counters, but release this cursor's
        // arrays before the decoder allocates the next batch. A selected
        // tail or an owned projection keeps its own Arrow references.
        self.current = None;
        let next = match &mut self.batches {
            BatchSource::Reading(batches) => batches.next().transpose().map(|batch| {
                batch.map(|batch| {
                    (
                        self.batch_start_abs + self.num_rows_in_current as u64,
                        batch,
                    )
                })
            }),
            BatchSource::Pruned(batches, rows) => rows.next_batch(batches),
            BatchSource::Placed(batches) => batches.next().transpose(),
            BatchSource::Exhausted => return Ok(false),
            BatchSource::Failed(error) => return Err(error.clone()),
        };
        let Some((start, batch)) = next.map_err(|error| self.stop_after_error(error))? else {
            self.batches = BatchSource::Exhausted;
            return Ok(false);
        };
        let batch = match &self.unmarked {
            None => batch,
            Some(columns) => match unmarked_text::read(batch, &columns.roots) {
                Ok(batch) => batch,
                Err(what) => {
                    let error = StorageError::Decode(format!("parquet decode mid-scan: {what}"));
                    return Err(self.stop_after_error(error));
                }
            },
        };
        let batch = if self.null_columns == 0 {
            batch
        } else {
            match self.augment_batch(batch) {
                Ok(batch) => batch,
                Err(error) => return Err(self.stop_after_error(error)),
            }
        };
        self.batch_start_abs = start;
        self.num_rows_in_current = batch.num_rows();
        // A group without a match gives an empty batch in its place.
        self.read_rows |= batch.num_rows() != 0 || matches!(self.batches, BatchSource::Placed(_));
        self.current = Some(batch);
        self.row = 0;
        Ok(true)
    }

    /// Join the columns this file lacks to a decoded batch (schema
    /// evolution, spec 05 §4): the file's own columns first, then one
    /// column per absent name, in `missing` order -- NULL of the column's
    /// type, or the schema's initial default.
    fn augment_batch(&self, batch: RecordBatch) -> Result<RecordBatch, StorageError> {
        let schema = self
            .null_schema
            .as_ref()
            .filter(|schema| schema.fields().len() == batch.num_columns() + self.null_columns)
            .ok_or_else(|| {
                StorageError::Decode(format!(
                    "parquet read: batch has {} columns where the file's schema promised {}",
                    batch.num_columns(),
                    self.null_schema
                        .as_ref()
                        .map_or(0, |schema| schema.fields().len() - self.null_columns)
                ))
            })?;
        let (_, mut columns, rows) = batch.into_parts();
        columns.reserve_exact(self.null_columns);
        for offset in 0..self.null_columns {
            let absence = self.absent_as.get(offset).ok_or_else(|| {
                StorageError::Decode(format!(
                    "parquet read: appended column {} carries neither NULL nor a default",
                    schema.field(columns.len()).name()
                ))
            })?;
            columns.push(absence.column(rows)?);
        }
        // A projected batch can outlive this cursor. Discard any excess
        // capacity from the decoder before transferring the column slots.
        RecordBatch::try_new_with_options(
            schema.clone(),
            columns.into_boxed_slice().into_vec(),
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|error| StorageError::Decode(format!("parquet read: {error}")))
    }

    /// Advance to the next row across batch boundaries. `Ok(false)` means
    /// EOF. An error terminates the cursor and is returned on every
    /// subsequent advance. After `Ok(true)`, `checked_value()` accesses the row.
    ///
    /// # Errors
    ///
    /// Returns the storage error unchanged when a range cannot be read, and
    /// `StorageError::Decode` when a row group does not decode or a batch has
    /// other columns than the file's schema promised. The same error is
    /// returned again on every later call.
    pub fn advance(&mut self) -> Result<bool, StorageError> {
        loop {
            if self.current.is_some() && self.row + 1 < self.num_rows_in_current {
                self.row += 1;
            } else if !self.advance_batch()? {
                return Ok(false);
            }
            if self.num_rows_in_current != 0 && !self.current_row_deleted() {
                return Ok(true);
            }
        }
    }

    /// Is the currently-selected row killed by a delete (slice 20)?
    /// Position deletes match the file-absolute position; equality deletes
    /// match when every listed column equals the delete tuple.
    fn current_row_deleted(&self) -> bool {
        self.row_deleted_at(self.row)
    }

    /// Same check, for an arbitrary row of `current`. The row cursor asks
    /// it of each row. A batch gets one mask instead, see `keep_mask`.
    fn row_deleted_at(&self, row: usize) -> bool {
        #[cfg(test)]
        delete_mask_tests::probe::count(|counts| counts.row_probes += 1);
        let abs = self.batch_start_abs + row as u64;
        if self.deletes.positions.contains(&abs)
            || self
                .deletes
                .deletion_vector
                .as_ref()
                .is_some_and(|bitmap| bitmap.contains(abs))
        {
            return true;
        }
        self.equality_deleted_at(row)
    }

    /// Does an equality delete match this row of `current`?
    fn equality_deleted_at(&self, row: usize) -> bool {
        use arrow::array::Array as _;
        let mut start = 0;
        for layout in &self.eq_col_indices {
            let keys = &self.deletes.equality[start..layout.end];
            // A timestamp that microseconds cannot hold equals no key, so
            // this key list leaves its row live. The read fails only if it
            // projects that column; otherwise the row is returned without it.
            let mut beyond = false;
            let matched = equality::matches(keys, &layout.indices, |name, index| {
                let col = self.current.as_ref().expect("current row").column(index);
                if col.is_null(row) {
                    CellValue::Null
                } else {
                    let key = self.deletes.byte_keys.get(name).copied();
                    equality::cell(col, row, key).unwrap_or_else(|_| {
                        beyond = true;
                        CellValue::Null
                    })
                }
            });
            if matched && !beyond {
                return true;
            }
            start = layout.end;
        }
        false
    }

    /// The rows the conditions of the scan do not exclude, before deletes.
    fn filter_mask(&self) -> Option<arrow::buffer::BooleanBuffer> {
        let batch = self.current.as_ref().expect("just set");
        let filter = self.row_filter.as_ref()?;
        filter.keeps(batch, &self.column_indices[..self.projection_len])
    }

    /// Hand over these columns as the file stores them, where it stores values
    /// of a fixed width. Call it before the first row is read.
    pub(crate) fn take_as_bytes(&mut self, names: &[String]) -> Result<(), StorageError> {
        self.bytes = fixed_bytes::Columns::named(names, &self.column_names)?;
        Ok(())
    }

    /// Leave out the rows that the newest cutoff rules out, from the next
    /// batch on.
    pub(crate) fn follow_cutoff(&mut self, cutoff: Option<&Arc<RowCutoff>>) {
        self.late = cutoff.cloned();
    }

    /// The rows that conditions found while the scan runs do not exclude:
    /// the cutoff of a top N. One bit for each row of `batch`, or `None` to
    /// exclude nothing, as where the key is not projected or the file stores
    /// another type under its name. `projection` maps a projected column to
    /// its place in the batch.
    fn late_mask(
        &self,
        batch: &RecordBatch,
        projection: &[usize],
    ) -> Option<arrow::buffer::BooleanBuffer> {
        debug_assert_eq!(batch.num_rows(), self.num_rows_in_current);
        debug_assert_eq!(projection.len(), self.projection_len);
        #[cfg(test)]
        if let Some(late) = delete_mask_tests::probe::late() {
            return late.of(batch, projection);
        }
        let top = self.late.as_ref()?.newest()?;
        let names = self.column_names.iter().take(projection.len());
        let column = names.into_iter().position(|name| *name == top.field)?;
        let stored = batch.columns().get(*projection.get(column)?)?.data_type();
        RowFilter::up_to(column, stored, &top)?.keeps(batch, projection)
    }

    /// The file positions of the rows of `current`, unless it has none. No
    /// file has a row beyond the last position there is, since row counts
    /// are signed, so the end stops there instead of failing.
    fn batch_positions(&self) -> Option<std::ops::RangeInclusive<u64>> {
        let last = self.num_rows_in_current.checked_sub(1)?;
        Some(self.batch_start_abs..=self.batch_start_abs.saturating_add(last as u64))
    }

    /// The rows of `current` to hand over: one bit for each physical row,
    /// or no mask when no condition gave one and no delete cleared a row.
    /// A mask of a condition stays a mask, also with every bit set. The
    /// steps keep this order: the conditions of the scan, which alone count
    /// as the final mask; late conditions; positions and the deletion
    /// vector; equality deletes, asked only of rows the earlier steps left.
    fn keep_mask(&mut self) -> Result<KeepMask, StorageError> {
        row_index(self.num_rows_in_current)?;
        let filter = self.filter_mask();
        let keep = self.without_late(filter.clone())?;
        // Nothing was counted above, so an error leaves both counts as they
        // were. They move here, before the delete steps, which cannot fail:
        // a value that an equality delete cannot compare matches no key.
        let mut kept = None;
        let mut uncounted = None;
        if let Some(filter) = &filter {
            self.mask_examined += filter.len() as u64;
            // A late mask gives another buffer, except that two masks of
            // no bits may share one: those have nothing to narrow.
            let alone = filter.is_empty() || keep.as_ref().is_some_and(|keep| keep.ptr_eq(filter));
            if alone && self.deletes.set().is_empty() && self.eq_col_indices.is_empty() {
                uncounted = Some(filter.len());
            } else {
                let set = filter.count_set_bits();
                #[cfg(test)]
                delete_mask_tests::probe::count(|counts| counts.popcounts += 1);
                self.mask_rejected += (filter.len() - set) as u64;
                kept = alone.then_some(set);
            }
        }
        Ok(KeepMask {
            rows: self.without_deleted(keep, kept),
            uncounted,
        })
    }

    /// `keep`, or every row of `current`, narrowed by its late mask when
    /// there is one.
    fn without_late(
        &self,
        keep: Option<arrow::buffer::BooleanBuffer>,
    ) -> Result<Option<arrow::buffer::BooleanBuffer>, StorageError> {
        let batch = self.current.as_ref().expect("just set");
        let projection = &self.column_indices[..self.projection_len];
        let Some(late) = self.late_mask(batch, projection) else {
            return Ok(keep);
        };
        if late.len() != self.num_rows_in_current {
            return Err(StorageError::Decode(format!(
                "a late mask of {} bits met a Parquet batch of {} rows",
                late.len(),
                self.num_rows_in_current
            )));
        }
        let (before, left) = match keep {
            Some(keep) => (keep.count_set_bits(), &keep & &late),
            None => (late.len(), late),
        };
        if let Some(cutoff) = &self.late {
            cutoff.count_skipped((before - left.count_set_bits()) as u64);
        }
        Ok(Some(left))
    }

    /// `keep`, or every row of `current`, without the rows a delete covers.
    /// `kept` is the number of rows `keep` holds, where the caller has it.
    fn without_deleted(
        &self,
        keep: Option<arrow::buffer::BooleanBuffer>,
        kept: Option<usize>,
    ) -> Option<arrow::buffer::BooleanBuffer> {
        let rows = self.num_rows_in_current;
        let deleted = self.deletes.set();
        let mut left = KeptRows {
            keep: keep.as_ref(),
            rows,
            left: None,
        };
        let positions = (!deleted.is_empty()).then(|| self.batch_positions());
        if let Some(positions) = positions.flatten() {
            let start = *positions.start();
            let kept = keep.as_ref().map(|mask| {
                kept.unwrap_or_else(|| {
                    #[cfg(test)]
                    delete_mask_tests::probe::count(|counts| counts.popcounts += 1);
                    mask.count_set_bits()
                })
            });
            match (&keep, kept) {
                // No row is left to clear. Whether deletes cover the batch
                // is asked apart.
                (Some(_), Some(0)) => {
                    #[cfg(test)]
                    delete_mask_tests::probe::count(|counts| counts.mask_skips += 1);
                }
                (Some(mask), Some(kept)) if deleted.prefers_lookups(kept, positions.clone()) => {
                    #[cfg(test)]
                    delete_mask_tests::probe::count(|counts| counts.mask_lookups.0 += 1);
                    for row in mask.set_indices() {
                        #[cfg(test)]
                        delete_mask_tests::probe::count(|counts| counts.mask_lookups.1 += 1);
                        let at = start.checked_add(row as u64);
                        if at.is_some_and(|at| deleted.contains(at)) {
                            left.clear(row);
                        }
                    }
                }
                _ => {
                    #[cfg(test)]
                    delete_mask_tests::probe::count(|counts| counts.mask_walks += 1);
                    for position in deleted.walk(positions) {
                        if let Ok(row) = usize::try_from(position - start) {
                            left.clear(row);
                        }
                    }
                }
            }
        }
        if !self.eq_col_indices.is_empty() {
            let mut ask = |row: usize| {
                if left.has(row) {
                    #[cfg(test)]
                    delete_mask_tests::probe::count(|counts| counts.mask_equality += 1);
                    if self.equality_deleted_at(row) {
                        left.clear(row);
                    }
                }
            };
            match &keep {
                Some(mask) => mask.set_indices().for_each(&mut ask),
                None => (0..rows).for_each(&mut ask),
            }
        }
        let left = left.finish();
        left.or(keep)
    }

    /// Do deletes cover every physical row of `current`, those that a
    /// condition dropped among them? The first row that none covers
    /// answers, so a batch that merely has no row to hand over costs
    /// little. A batch without rows is not covered.
    fn deletes_cover_batch(&self) -> bool {
        let Some(positions) = self.batch_positions() else {
            return false;
        };
        #[cfg(test)]
        delete_mask_tests::probe::count(|counts| counts.cover_walks += 1);
        let start = *positions.start();
        let mut dead = self.deletes.set().walk(positions).peekable();
        (0..self.num_rows_in_current).all(|row| {
            #[cfg(test)]
            delete_mask_tests::probe::count(|counts| counts.cover_rows += 1);
            let at = start.checked_add(row as u64);
            at.is_some_and(|at| dead.next_if_eq(&at).is_some()) || self.equality_deleted_at(row)
        })
    }

    /// The rows of `keep`, or of the whole batch, as a list. Room is always
    /// reserved for every physical row, as it was paid for.
    fn live_indices(
        &self,
        keep: Option<&arrow::buffer::BooleanBuffer>,
    ) -> Result<Vec<u32>, StorageError> {
        let rows = row_index(self.num_rows_in_current)?;
        let mut indices = Vec::with_capacity(self.num_rows_in_current);
        if let Some(keep) = keep {
            for row in keep.set_indices() {
                indices.push(row_index(row)?);
            }
        } else {
            indices.extend(0..rows);
        }
        Ok(indices)
    }

    fn visible_projection(&mut self, width: usize) -> (&[usize], &[usize]) {
        let indices = &self.column_indices[..self.projection_len];
        let Some(first) = &mut self.visible_first else {
            return (indices, &[]);
        };
        if first.is_empty() {
            *first = vec![usize::MAX; width].into_boxed_slice();
            for (slot, &index) in indices.iter().enumerate() {
                first[index] = first[index].min(slot);
            }
        }
        (indices, first)
    }

    /// Pull one physical batch and compact its projected rows into independent
    /// Arrow buffers. Rows excluded by a condition, the cutoff of a top N or a
    /// delete are left out first, then those that a reduction does not need. A
    /// zero-row batch gives the host an opportunity to poll before requesting
    /// the next physical batch.
    pub(crate) fn next_visible_batch(
        &mut self,
        schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>, StorageError> {
        if !self.advance_batch()? {
            return Ok(None);
        }
        row_index(self.num_rows_in_current).map_err(|error| self.stop_after_error(error))?;
        let keep = self
            .keep_mask()
            .map_err(|error| self.stop_after_error(error))?;
        // The reduction comes last: it may only choose among rows that stay.
        let mut live = self
            .live_indices(keep.rows.as_ref())
            .map_err(|error| self.stop_after_error(error))?;
        self.reduce_live(&mut live)
            .map_err(|error| self.stop_after_error(error))?;
        let batch = self.current.take().expect("just set");
        if schema.fields().len() != self.projection_len
            || schema
                .fields()
                .iter()
                .zip(&self.column_names)
                .any(|(field, name)| field.name() != name)
        {
            return Err(self.stop_after_error(StorageError::Decode(
                "owned Parquet batch schema disagrees with the logical projection".into(),
            )));
        }
        let (indices, first) = self.visible_projection(batch.num_columns());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(indices.len());
        for (field, &index) in schema.fields().iter().zip(indices) {
            // A first occurrence names the still vacant output slot.
            if let Some(column) = first
                .get(index)
                .and_then(|&slot| columns.get(slot))
                .filter(|column| column.data_type() == field.data_type())
            {
                columns.push(column.clone());
            } else {
                let column = match compact_visible_column(field, batch.column(index), &live) {
                    Ok(column) => column,
                    Err(error) => return Err(self.stop_after_error(error)),
                };
                columns.push(column);
            }
        }
        let options = RecordBatchOptions::new().with_row_count(Some(live.len()));
        RecordBatch::try_new_with_options(schema.clone(), columns, &options)
            .map(Some)
            .map_err(|error| self.stop_after_error(StorageError::Decode(error.to_string())))
    }

    /// Materialize the next arrow batch with live rows as a typed view
    /// (M3-R1, 13-review perf #3): one pass per column instead of one
    /// `CString` per cell. Skips batches whose every row is dead. The views
    /// borrow `current`'s buffers — valid until the following
    /// `next_batch`/`advance` call or drop. Deletes/DVs are already applied
    /// via `live_idx`; the C consumer never sees dead rows.
    /// An error terminates the cursor and is returned on subsequent advances.
    ///
    /// # Errors
    ///
    /// Fails as [`Self::advance`] does, and with `StorageError::Decode` when a
    /// batch has more rows than 32 bits index or a column of the batch cannot
    /// be presented as its typed view.
    pub fn next_batch(&mut self) -> Result<Option<BatchView>, StorageError> {
        let Some(LiveIndices { rows, credit: () }) = self.next_live_indices(|_| Ok(()))? else {
            return Ok(None);
        };
        self.current_view(rows).map(Some)
    }

    fn next_live_indices<T>(
        &mut self,
        reserve: impl Fn(usize) -> Result<T, StorageError>,
    ) -> Result<Option<LiveIndices<T>>, StorageError> {
        loop {
            if !self.advance_batch()? {
                return Ok(None);
            }
            // The host polls after a group without a match, however many follow.
            if self.num_rows_in_current == 0 && !matches!(self.batches, BatchSource::Placed(_)) {
                continue;
            }
            // The vector reserves one slot per physical row before deletes.
            let credit =
                reserve(self.num_rows_in_current).map_err(|error| self.stop_after_error(error))?;
            let keep = self
                .keep_mask()
                .map_err(|error| self.stop_after_error(error))?;
            let mut live_idx = self
                .live_indices(keep.rows.as_ref())
                .map_err(|error| self.stop_after_error(error))?;
            // The list is the mask's set bits, so its cleared bits are the rest.
            if let Some(bits) = keep.uncounted {
                self.mask_rejected += (bits - live_idx.len()) as u64;
            }
            // Hand a batch over even without rows, so that the host can poll
            // between batches, unless deletes cover it all. A mask without a
            // bit does not show that: a condition may have dropped the rows.
            if live_idx.is_empty() && self.deletes_cover_batch() {
                continue;
            }
            // Every row above was decided. Nothing below asks which are left.
            self.reduce_live(&mut live_idx)
                .map_err(|error| self.stop_after_error(error))?;
            // A delete compares the values as the two files store them.
            let batch = self.current.take().expect("just set");
            let batch = self.bytes.read(batch, &self.column_indices);
            self.current = Some(batch.map_err(|error| self.stop_after_error(error))?);
            return Ok(Some(LiveIndices {
                rows: live_idx,
                credit,
            }));
        }
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn observed_projection(&self) -> Option<(&RecordBatch, &[usize])> {
        Some((
            self.current.as_ref()?,
            self.column_indices.get(..self.projection_len)?,
        ))
    }

    fn current_view(&mut self, live_idx: Vec<u32>) -> Result<BatchView, StorageError> {
        let batch = self.current.as_ref().expect("just set");
        // Conditions and deletes ran on the Arrow batch. Convert what is left.
        let cols = Self::batch_columns(
            batch,
            self.column_indices[..self.projection_len].iter().copied(),
            &self.column_names,
            &live_idx,
        )
        .map_err(|error| self.stop_after_error(error))?;
        Ok(BatchView {
            rows: self.num_rows_in_current,
            live_idx,
            start_abs: self.batch_start_abs,
            cols,
        })
    }

    /// Convert the `live` rows. Every buffer keeps one slot per physical row,
    /// so positions stay valid. Text, binary, decimal and rendered columns are
    /// checked and filled for live rows only; borrowed columns are taken as
    /// they are. The other kinds go through `per_row`, which passes over every
    /// row once a quarter or more of them are live. The slot of a row that is
    /// not live never becomes a value of the host. It may take part in the
    /// host's range check of the whole batch, which only picks the slower path.
    /// Both readers borrow text and binary spans from the supplied Arrow arrays.
    /// Their callers retain those arrays until the next pull or close.
    pub(crate) fn batch_columns(
        batch: &arrow::record_batch::RecordBatch,
        indices: impl ExactSizeIterator<Item = usize>,
        names: &[String],
        live: &[u32],
    ) -> Result<Vec<BatchColumnView>, StorageError> {
        Self::array_columns(batch.columns(), indices, names, live)
    }

    /// The helper queue keeps the validated batch's arrays without its schema.
    pub(crate) fn array_columns(
        columns: &[ArrayRef],
        indices: impl ExactSizeIterator<Item = usize>,
        names: &[String],
        live: &[u32],
    ) -> Result<Vec<BatchColumnView>, StorageError> {
        use arrow::array::Array as _;
        #[cfg(test)]
        CONVERTED.set(CONVERTED.get() + 1);
        let mut cols = Vec::with_capacity(indices.len());
        for (c, arr_idx) in indices.enumerate() {
            let col = &columns[arr_idx];
            let nrows = col.len();
            let nulls = if col.null_count() == 0 {
                vec![0u8; nrows]
            } else {
                per_row(nrows, live, |r| u8::from(col.is_null(r)))
            };
            let data = column_data::column_data(col, &nulls, live, names.get(c))?;
            cols.push(BatchColumnView { data, nulls });
        }
        Ok(cols)
    }

    /// The converted views borrow only projected arrays. Release the cursor's
    /// other arrays before the worker can wait for output credit. Keep the
    /// augmented schema local to the cursor even for an identity projection.
    #[cfg(any(test, feature = "host-integration"))]
    fn take_projected_batch(&mut self) -> Result<RecordBatch, StorageError> {
        let batch = self.current.take().expect("current batch");
        let indices = &self.column_indices[..self.projection_len];
        let projected = if indices.iter().copied().eq(0..batch.num_columns()) {
            if self.null_schema.is_none() {
                return Ok(batch);
            }
            // The cursor funds the augmented schema's field slots. Give
            // the output its own slots but transfer the column vector.
            batch
                .schema_ref()
                .project(indices)
                .and_then(|schema| batch.with_schema(Arc::new(schema)))
        } else {
            batch.project(indices)
        };
        projected.map_err(|error| self.stop_after_error(StorageError::Decode(error.to_string())))
    }

    /// Keep the SQL cursor's deletion, predicate and conversion checks, but
    /// send only owned projected arrays. Private equality keys stay here.
    /// `reserve` funds the row index before it is filled, one slot per physical
    /// row. What it returns travels with the index. A refusal ends the cursor.
    #[cfg(feature = "host-integration")]
    pub(crate) fn next_batch_parts<T>(
        &mut self,
        reserve: impl Fn(usize) -> Result<T, StorageError>,
    ) -> Result<Option<BatchParts<T>>, StorageError> {
        let Some(live) = self.next_live_indices(reserve)? else {
            return Ok(None);
        };
        // The views keep a slot for every physical row. Under a budget they are
        // temporary: fund them before conversion and release them after the
        // check, before projection. Otherwise they travel with the batch.
        let credit = column_budget::worker(
            self.current.as_ref().expect("current batch"),
            &self.column_indices[..self.projection_len],
        )
        .map_err(|error| self.stop_after_error(error))?;
        let view = self.current_view(live.rows)?;
        let converted = (!crate::memory::front::enabled()).then_some(view.cols);
        drop(credit);
        let data = self.take_projected_batch()?;
        Ok(Some(BatchParts {
            start_abs: view.start_abs,
            live_idx: view.live_idx,
            index_credit: live.credit,
            data,
            cols: converted,
        }))
    }

    /// A validated replacement writes directly to Arrow. PostgreSQL's
    /// bytea text rendering belongs only to the SQL reader.
    #[cfg(feature = "host-integration")]
    pub(crate) fn rewrite_value(&self, col_idx: usize) -> Result<CellValue, StorageError> {
        use arrow::array::Array as _;
        let column = self
            .current
            .as_ref()
            .and_then(|batch| {
                self.column_indices
                    .get(col_idx)
                    .and_then(|&i| batch.columns().get(i))
            })
            .ok_or_else(|| StorageError::Decode("missing rewrite column".into()))?;
        if self.row >= column.len() {
            return Err(StorageError::Decode("missing rewrite row".into()));
        }
        if column.is_null(self.row) {
            return Ok(CellValue::Null);
        }
        let cell = stored_cell(column, self.row)
            .map_err(|beyond| beyond.refusal(self.column_names.get(col_idx)))?;
        match cell {
            CellValue::Null => Err(StorageError::Decode(
                "unsupported non-null rewrite value".into(),
            )),
            value => Ok(value),
        }
    }

    /// Cell `col_idx` of the current row. Out-of-range column or a call
    /// before `advance()` returns Null (the FDW drives `advance()` first).
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Decode` when the cell is a timestamp in seconds
    /// or milliseconds that microseconds cannot hold, with the message a read
    /// by batches gives for the same row.
    pub fn checked_value(&self, col_idx: usize) -> Result<CellValue, StorageError> {
        self.value_at(col_idx, self.row)
    }

    /// [`Self::checked_value`] as a key of an equality delete, which keeps the
    /// bytes of a binary value: they equal the text that a writer stored
    /// without saying so.
    pub(crate) fn delete_key(
        &self,
        col_idx: usize,
        key: Option<ByteKey>,
    ) -> Result<CellValue, StorageError> {
        use arrow::array::Array as _;
        match self.decoded_column(col_idx) {
            Some(col) if self.row < self.num_rows_in_current && !col.is_null(self.row) => {
                equality::cell(col, self.row, key)
                    .map_err(|beyond| beyond.refusal(self.column_names.get(col_idx)))
            }
            _ => Ok(CellValue::Null),
        }
    }

    /// [`Self::checked_value`] for row `row` of the current batch.
    pub(crate) fn value_at(&self, col_idx: usize, row: usize) -> Result<CellValue, StorageError> {
        use arrow::array::Array as _;
        let Some(col) = self.decoded_column(col_idx) else {
            return Ok(CellValue::Null);
        };
        if row >= self.num_rows_in_current || col.is_null(row) {
            return Ok(CellValue::Null);
        }
        if let Some(bytes) = self.bytes.cell(col_idx, col, row) {
            return Ok(bytes);
        }
        cell_from_arrow(col, row).map_err(|beyond| beyond.refusal(self.column_names.get(col_idx)))
    }

    /// Pull the next batch that has rows and return how many, or `None` at
    /// the end of the file. Nothing is filtered: this is for a file whose
    /// every row counts, such as a delete file, and the caller reads the
    /// columns as arrays. An error ends the cursor, as in [`Self::advance`].
    pub(crate) fn next_decoded(&mut self) -> Result<Option<usize>, StorageError> {
        while self.advance_batch()? {
            if self.num_rows_in_current != 0 {
                return Ok(Some(self.num_rows_in_current));
            }
        }
        Ok(None)
    }

    /// Column `col_idx` of the current batch as it was decoded, with the
    /// rows that a condition or a delete would drop.
    pub(crate) fn decoded_column(&self, col_idx: usize) -> Option<&ArrayRef> {
        let batch = self.current.as_ref()?;
        // A projection beyond the batch is a fault, so it is no `None`.
        Some(batch.column(*self.column_indices.get(col_idx)?))
    }

    /// [`Self::checked_value`], for a test whose cells all have a value.
    #[cfg(test)]
    pub(crate) fn value(&self, col_idx: usize) -> CellValue {
        self.checked_value(col_idx).expect("a cell with a value")
    }
}

/// The projection of a file that is ruled out: every column absent, whatever
/// the file spells its fields. None of them is read, so none needs its name.
struct AbsentProjection {
    columns: std::collections::BTreeMap<String, SchemaColumn>,
    #[cfg(feature = "host-integration")]
    _credit: ExecutionPermit,
}

impl AbsentProjection {
    fn of(
        ruled_out: bool,
        projection: &[&str],
        deletes: &mut RowDeletes,
    ) -> Result<Option<Self>, StorageError> {
        if !ruled_out {
            let refused = deletes.refused.take();
            return refused.map_or(Ok(None), |reason| Err(StorageError::Config(reason)));
        }
        #[cfg(feature = "host-integration")]
        let credit = if front::on_helper() && front::enabled() {
            let bytes: usize = projection.iter().map(|name| name.len()).sum();
            ExecutionPermit::take(bytes as u64)?
        } else {
            ExecutionPermit::Free
        };
        // Its rows are gone, and with them what their delete keys resolve to.
        deletes.equality = Vec::new();
        // No file has a field with this ID, so the lookup finds none.
        let absent = SchemaColumn {
            id: 0,
            absent: Some(Absence::Null(arrow::datatypes::DataType::Null)),
        };
        let names = projection.iter().map(|name| (*name).to_owned());
        Ok(Some(Self {
            columns: names.map(|name| (name, absent.clone())).collect(),
            #[cfg(feature = "host-integration")]
            _credit: credit,
        }))
    }
}

/// Checks the deletes against the file and prepares the equality-delete keys.
fn prepare_deletes(
    deletes: &mut RowDeletes,
    metadata: &ParquetMetaData,
) -> Result<(), StorageError> {
    if deletes
        .equality
        .iter()
        .any(|key| key.columns.len() != key.values.len())
    {
        return Err(StorageError::Decode(
            "equality delete key width differs from its columns".into(),
        ));
    }
    equality::prepare(&mut deletes.equality);
    let last_position = deletes
        .deletion_vector
        .as_ref()
        .and_then(|bitmap| bitmap.max())
        .or_else(|| {
            if deletes.check_position_bounds {
                deletes.positions.last().copied()
            } else {
                None
            }
        });
    if let Some(last_position) = last_position {
        let record_count = metadata.file_metadata().num_rows();
        let record_count = u64::try_from(record_count).ok();
        if record_count.is_none_or(|count| last_position >= count) {
            return Err(StorageError::Decode(
                "delete position exceeds the Parquet row count".into(),
            ));
        }
    }
    Ok(())
}

/// The width of each layout of equality-delete keys.
#[cfg(feature = "host-integration")]
fn key_widths(keys: &[EqDeleteMatch]) -> impl Iterator<Item = usize> + '_ {
    equality::layouts(keys).map(|group| group[0].columns.len())
}

/// No page of the file's single row group is indexed.
fn single_unindexed(metadata: &ParquetMetaData) -> bool {
    metadata.page_index().is_none()
        && metadata
            .row_group(0)
            .columns()
            .iter()
            .all(|column| column.index_page_offset().is_none())
}

/// The roots an open reads, resolved against the file's own schema. The
/// fields drop in this order: the later vector first, and each vector before
/// the credit a funded helper took for it.
struct ReadSet<'a> {
    /// Names the schema lists and the file's field IDs prove absent, the
    /// projection's before those of private keys.
    missing: Vec<&'a str>,
    #[cfg(feature = "host-integration")]
    missing_credit: ExecutionPermit,
    /// The Arrow root of each of `read_names`.
    read_field_indices: Vec<usize>,
    /// The projection's columns, then those of the equality-delete keys,
    /// each once.
    read_names: Vec<&'a str>,
    #[cfg(feature = "host-integration")]
    read_credit: ExecutionPermit,
    /// One name per Arrow root.
    logical_names: Vec<&'a str>,
    #[cfg(feature = "host-integration")]
    logical_credit: ExecutionPermit,
    #[cfg(feature = "host-integration")]
    funded_helper: bool,
    /// How many of `read_names` the projection named.
    projected_fields: usize,
    /// How many of `missing` the projection named.
    projected_missing: usize,
}

impl<'a> ReadSet<'a> {
    /// Resolves the projection and the equality-delete keys against the
    /// file's roots.
    fn resolve(
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        arrow_schema: &'a arrow::datatypes::Schema,
        projection: &'a [&'a str],
        keys: &'a [EqDeleteMatch],
        binding: Option<ScopedFields<'a>>,
        columns: Option<SchemaColumns<'_>>,
    ) -> Result<Self, StorageError> {
        // One borrowed name per Arrow root, even for omitted columns and
        // unknown IDs. Declare the debit first so it drops last.
        #[cfg(feature = "host-integration")]
        let funded_helper = front::on_helper() && front::enabled();
        #[cfg(feature = "host-integration")]
        let logical_credit = if funded_helper {
            let bytes = std::alloc::Layout::array::<&str>(arrow_schema.fields().len())
                .ok()
                .and_then(|layout| u64::try_from(layout.size()).ok())
                .ok_or_else(|| {
                    StorageError::MemoryBudgetExhausted("helper logical names too large".into())
                })?;
            ExecutionPermit::take(bytes)?
        } else {
            ExecutionPermit::Free
        };
        let logical_names = logical_parquet_names(parquet_schema, arrow_schema, binding)?;

        // Internal read set — names and their arrow-schema positions, in
        // read order, used for BOTH type validation and the reader's
        // ProjectionMask: the projection's columns, then those of the
        // equality-delete keys, each once. A column no field of the file
        // carries is schema evolution's ordinary case — an optional field
        // added after the file was written — and every row of the file
        // reads NULL for it, or the schema's initial default, when its
        // field IDs prove that; everything else absent is the schema-drift
        // error it always was (#224).
        // Both temporary vectors drop before their credit on errors and
        // unwind. Borrow the names from the projection and delete keys.
        #[cfg(feature = "host-integration")]
        let (read_capacity, read_credit) = if funded_helper {
            let (capacity, bytes) =
                helper_read_set_layout(logical_names.len(), projection.len(), key_widths(keys))
                    .ok_or_else(|| {
                        StorageError::MemoryBudgetExhausted("helper read set too large".into())
                    })?;
            (capacity, ExecutionPermit::take(bytes)?)
        } else {
            (projection.len(), ExecutionPermit::Free)
        };
        #[cfg(not(feature = "host-integration"))]
        let read_capacity = projection.len();
        let mut read_names: Vec<&str> = Vec::with_capacity(read_capacity);
        let mut read_field_indices = Vec::with_capacity(read_capacity);
        #[cfg(feature = "host-integration")]
        let mut missing_credit = ExecutionPermit::Free;
        let mut projected_missing = 0;
        let mut missing: Vec<&str> = Vec::new();
        let eq_names =
            equality::layouts(keys).flat_map(|group| group[0].columns.iter().map(String::as_str));
        let mut projected_fields = 0;
        for (ordinal, name) in projection.iter().copied().chain(eq_names).enumerate() {
            if let Some(index) = logical_field_index(name, &logical_names, parquet_schema, columns)?
            {
                if !read_names.contains(&name) {
                    read_names.push(name);
                    read_field_indices.push(index);
                    if ordinal < projection.len() {
                        projected_fields += 1;
                    }
                }
                continue;
            }
            // No allocation until the first proven absence. Each
            // distinct name must have an entry in this same map.
            #[cfg(feature = "host-integration")]
            if funded_helper && missing.is_empty() {
                let capacity = helper_name_capacity(
                    columns.expect("absent field has a schema").len(),
                    projection.len(),
                    key_widths(keys),
                );
                let bytes = std::alloc::Layout::array::<&str>(capacity)
                    .ok()
                    .and_then(|layout| u64::try_from(layout.size()).ok())
                    .ok_or_else(|| {
                        StorageError::MemoryBudgetExhausted("helper absent names too large".into())
                    })?;
                missing_credit = ExecutionPermit::take(bytes)?;
                missing = Vec::with_capacity(capacity);
            }
            if !missing.contains(&name) {
                missing.push(name);
                // Outputs precede all private keys. A repeated key that
                // also appears in the projection stays in this prefix.
                if ordinal < projection.len() {
                    projected_missing = missing.len();
                }
            }
        }
        Ok(Self {
            missing,
            #[cfg(feature = "host-integration")]
            missing_credit,
            read_field_indices,
            read_names,
            #[cfg(feature = "host-integration")]
            read_credit,
            logical_names,
            #[cfg(feature = "host-integration")]
            logical_credit,
            #[cfg(feature = "host-integration")]
            funded_helper,
            projected_fields,
            projected_missing,
        })
    }

    /// A funded helper already owns the read-order vector. Strictly
    /// increasing roots are also the sorted, unique physical projection.
    #[cfg(feature = "host-integration")]
    fn reuses_roots(&self) -> bool {
        self.funded_helper
            && self
                .read_field_indices
                .windows(2)
                .all(|pair| pair[0] < pair[1])
    }

    #[cfg(not(feature = "host-integration"))]
    #[allow(clippy::unused_self)] // the host build asks the read set
    const fn reuses_roots(&self) -> bool {
        false
    }

    /// The schema as the read sees it: a column of text is text, also where
    /// the file stores it as plain bytes. Those columns come with it.
    fn unmarked_text(
        &self,
        stored: &SchemaRef,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        text: TextColumns<'_>,
    ) -> Result<(SchemaRef, Option<unmarked_text::Columns>), StorageError> {
        let roots = parquet_schema.root_schema().get_fields();
        unmarked_text::Columns::find(stored, |root| {
            if unmarked_text::is_marked(&roots[root]) {
                return true;
            }
            let Some(text) = text else {
                return false;
            };
            let read = self.read_field_indices.iter().position(|&i| i == root);
            let name = read.map_or(self.logical_names[root], |place| self.read_names[place]);
            !name.is_empty() && text(name)
        })
    }

    /// Refuses a read of a type this reader does not decode.
    fn check_types(
        &self,
        arrow_schema: &arrow::datatypes::Schema,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        binding: Option<ScopedFields<'_>>,
    ) -> Result<(), StorageError> {
        // 13-review #8: unsupported Arrow types must fail BEFORE rows are
        // returned — the per-cell fallthrough maps unknown types to SQL
        // NULL, which silently fabricates data. eq columns are validated
        // too: an unmatchable key type would make deletes never apply.
        for (i, name) in self.read_names.iter().enumerate() {
            let ty = arrow_schema.field(self.read_field_indices[i]).data_type();
            validate_read_field(name, ty, binding)?;
        }
        if let Some(scope) = binding.filter(|scope| scope.mode == ScopedFieldMode::StableFullSchema)
        {
            for name in scope
                .fields
                .keys()
                .filter(|name| !self.read_names.contains(&name.as_str()))
            {
                // With a stable schema, an omitted field must be present.
                // Use the same field lookup as the full-width read.
                let index = logical_field_index(name, &self.logical_names, parquet_schema, None)?
                    .ok_or_else(|| absent_column(name, &self.logical_names))?;
                validate_read_field(name, arrow_schema.field(index).data_type(), binding)?;
            }
        }
        Ok(())
    }

    /// The shared restriction, where this file may be read under it.
    fn admit_guarded<'g>(
        &self,
        guarded: Option<GuardedRowGroups<'g>>,
        parquet_schema: &parquet::schema::types::SchemaDescriptor,
        arrow_schema: &arrow::datatypes::Schema,
    ) -> Result<Option<GuardedRowGroups<'g>>, StorageError> {
        // A legacy file can resolve a different field by name after a
        // drop and re-add. Even an ID-bearing file may have a different
        // physical type under schema evolution. Read those files under
        // the producer's ordinary predicate only.
        Ok(
            if guarded.is_some()
                && root_field_ids(parquet_schema)?
                    .ids
                    .iter()
                    .any(Option::is_none)
            {
                None
            } else {
                guarded.filter(|guard| {
                    self.read_names
                        .iter()
                        .zip(&self.read_field_indices)
                        .all(|(name, &index)| {
                            guard
                                .schema
                                .fields
                                .iter()
                                .find(|field| field.name == *name)
                                .and_then(|field| crate::physical_type::arrow_type(&field.r#type))
                                .is_some_and(|expected| {
                                    compatible_arrow_type(
                                        &expected,
                                        arrow_schema.field(index).data_type(),
                                    )
                                })
                        })
                })
            },
        )
    }

    /// A funded helper's credit for the projection's own copy of the roots.
    #[cfg(feature = "host-integration")]
    fn roots_credit(&self, reuse_roots: bool) -> Result<ExecutionPermit, StorageError> {
        Ok(if self.funded_helper && !reuse_roots {
            // The live slice proves this layout and excludes spare slots
            // reserved for duplicate or absent names.
            let bytes = u64::try_from(std::mem::size_of_val(self.read_field_indices.as_slice()))
                .map_err(|_| {
                    StorageError::MemoryBudgetExhausted("helper physical roots too large".into())
                })?;
            ExecutionPermit::take(bytes)?
        } else {
            ExecutionPermit::Free
        })
    }

    /// The physical projection of the read set.
    fn physical(&mut self, reuse_roots: bool) -> PhysicalProjection {
        if reuse_roots {
            PhysicalProjection {
                roots: std::mem::take(&mut self.read_field_indices),
            }
        } else {
            let mut roots = Vec::with_capacity(self.read_field_indices.len());
            roots.extend_from_slice(&self.read_field_indices);
            PhysicalProjection::new(roots)
        }
    }
}

/// The physical projection of an open. It drops before the credit a funded
/// helper took for its own copy of the roots.
struct PhysicalRead {
    physical: PhysicalProjection,
    #[cfg(feature = "host-integration")]
    roots_credit: ExecutionPermit,
    /// The projection took the read set's own vector.
    reuse_roots: bool,
    #[cfg(feature = "host-integration")]
    funded_helper: bool,
}

impl PhysicalRead {
    /// The Arrow root of each read name, in read order.
    fn order<'s>(&'s self, read_field_indices: &'s [usize]) -> &'s [usize] {
        if self.reuse_roots {
            &self.physical.roots
        } else {
            read_field_indices
        }
    }
}

/// How an open reads ahead in the file's projected chunks. `tail` drops
/// before `prefix`.
struct WindowPlan<'r> {
    chunks: &'r [Range<u64>],
    budget: Option<WindowBudget>,
    /// A continued miss fills an existing slot in one request.
    eligible: bool,
    promote_at_open: bool,
    /// What the page indexes of a filtered read may take from `prefix`.
    tail: Option<(u64, Bytes)>,
    /// The bytes ahead of the footer that its read brought.
    prefix: Option<ReadWindow>,
}

/// The file's root names, for as far as a root's statistics may prune.
struct StatisticNames<'n, 'a> {
    names: &'n mut Vec<&'a str>,
    binding: Option<ScopedFields<'n>>,
    columns: Option<SchemaColumns<'n>>,
    read_order: &'n [usize],
    projected_fields: usize,
    /// The manifest ruled the file out, so no group is asked.
    ruled_out: bool,
}

impl<'n, 'a> StatisticNames<'n, 'a> {
    /// Blanks the name of each root whose statistics must not prune.
    fn admitted(self, md: &ParquetMetaData) -> Result<&'n mut [&'a str], StorageError> {
        let names = self.names.as_mut_slice();
        if self.binding.is_some() {
            // Missing and repeated projections add no physical
            // field. Everything beyond this prefix is read only
            // for equality deletes and cannot supply statistics.
            let projected = &self.read_order[..self.projected_fields];
            for (index, name) in names.iter_mut().enumerate() {
                if !projected.contains(&index) {
                    *name = "";
                }
            }
        } else if let Some(columns) = self.columns {
            // a field that merely spells a column's name is not that
            // column: in a file that carries field IDs a field IS
            // its ID (spec 05 §4), and a dropped column of that name
            // is spelled here under another ID -- its statistics
            // must not stand in for the column's, or a predicate on
            // the column prunes by values no row reads. A field under
            // the column's own ID keeps its name, projected or not:
            // its statistics are the statistics of the values those
            // rows read: the read resolves the column to that
            // field and to no other ([`logical_field_index`]). A
            // file without field IDs is pruned by name, as it
            // always was -- there the read resolves by name too.
            let field_ids = root_field_ids(md.file_metadata().schema_descr())?;
            if field_ids.ids.iter().all(Option::is_some) {
                for (index, name) in names.iter_mut().enumerate() {
                    if name.is_empty() {
                        continue;
                    }
                    if let Some(column) = columns.get(*name) {
                        if field_ids.ids[index] != Some(column.id) {
                            *name = "";
                        }
                    }
                }
            }
        }
        Ok(names)
    }
}

/// What an open resolved, lent to the steps that build its cursor.
#[derive(Clone, Copy)]
struct Resolved<'a> {
    projection: &'a [&'a str],
    columns: Option<SchemaColumns<'a>>,
    predicate: Option<FilePredicates<'a>>,
    arrow_schema: &'a SchemaRef,
    /// The equality-delete keys, prepared.
    keys: &'a [EqDeleteMatch],
    physical: &'a PhysicalProjection,
    read_order: &'a [usize],
    read_names: &'a [&'a str],
    projected_fields: usize,
    missing: &'a [&'a str],
    projected_missing: usize,
    /// The columns whose text the file stores as plain bytes.
    unmarked: Option<&'a unmarked_text::Columns>,
    #[cfg(feature = "host-integration")]
    funded_helper: bool,
    /// The conditions of the read, whether or not any is left to compile.
    #[cfg(feature = "host-integration")]
    roots: FilePredicates<'a>,
    /// The mask over decimal batches, with what this file binds of it.
    decimal_mask: Option<(&'a ScanPredicate, DecimalCoverage)>,
}

impl Resolved<'_> {
    /// Both decoding stages must use the same admission and validation.
    fn row_filter(&self, names: &[&str]) -> Option<RowFilter> {
        let filter = match self.decimal_mask {
            Some((mask, coverage)) => RowFilter::compile_decimal(mask, names, coverage),
            None => RowFilter::compile_all(self.predicate?, names),
        };
        (!filter.is_empty()).then_some(filter)
    }

    /// A column's position in the masked batch: its own when the file
    /// carries it, else the column `augment_batch` appends after the
    /// file's columns, in `missing` order.
    fn position(&self, name: &str) -> usize {
        match self.read_names.iter().position(|&n| n == name) {
            Some(p) => self.physical.rank(self.read_order[p]),
            None => {
                self.physical.roots.len()
                    + self
                        .missing
                        .iter()
                        .position(|m| *m == name)
                        .expect("absent name")
            }
        }
    }
}

#[cfg(feature = "host-integration")]
impl Resolved<'_> {
    /// A funded helper's credit for the texts the row filter copies.
    fn filter_text_credit(&self) -> Result<ExecutionPermit, StorageError> {
        Ok(if self.funded_helper {
            // Include temporary OR alternatives before grouping or refusal.
            let bytes = RowFilter::text_bytes(self.roots, self.projection)
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| {
                    StorageError::MemoryBudgetExhausted("helper filter text too large".into())
                })?;
            ExecutionPermit::take(bytes)?
        } else {
            ExecutionPermit::Free
        })
    }

    /// A funded helper's credit for the cursor's projection, and for the
    /// scratch list of the augmented schema's fields.
    fn layout_credits(&self) -> Result<(ExecutionPermit, ExecutionPermit), StorageError> {
        let base = self.physical.roots.len();
        let null_columns = self.missing.len();
        let layouts = equality::layouts(self.keys).count();
        if self.funded_helper {
            let fields = helper_schema_bytes(base, null_columns).ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper schema too large".into())
            })?;
            let bytes = helper_projection_bytes(
                self.projection.iter().map(|name| name.len()),
                layouts,
                key_widths(self.keys),
            )
            .and_then(|bytes| {
                bytes.checked_add(helper_absence_bytes(
                    self.missing,
                    self.projected_missing,
                    self.columns,
                )?)
            })
            .and_then(|bytes| bytes.checked_add(fields))
            .ok_or_else(|| {
                StorageError::MemoryBudgetExhausted("helper projection too large".into())
            })?;
            Ok((
                ExecutionPermit::take(bytes)?,
                ExecutionPermit::take(fields)?,
            ))
        } else {
            Ok((ExecutionPermit::Free, ExecutionPermit::Free))
        }
    }
}

/// What each absent column carries: NULL of its type, or the schema's
/// initial default for the rows of files written before it.
fn absences(
    missing: &[&str],
    null_columns: usize,
    columns: Option<SchemaColumns<'_>>,
) -> Vec<Absence> {
    if null_columns > 0 {
        let columns = columns.expect("an absent column is one the schema lists");
        missing
            .iter()
            .map(|name| {
                columns
                    .get(*name)
                    .expect("absent column")
                    .absent
                    .clone()
                    .expect("an absent column reads NULL or its default")
            })
            .collect()
    } else {
        Vec::new()
    }
}

/// The masked batch's fields (the file's, in its order), then one field of
/// the column's own type per absent name.
fn augmented_schema(
    arrow_schema: &SchemaRef,
    physical: &PhysicalProjection,
    missing: &[&str],
    absent_as: &[Absence],
) -> SchemaRef {
    let mut fields = Vec::with_capacity(physical.roots.len() + missing.len());
    for &index in &physical.roots {
        fields.push(Arc::clone(&arrow_schema.fields()[index]));
    }
    for (name, absence) in missing.iter().zip(absent_as) {
        fields.push(Arc::new(arrow::datatypes::Field::new(
            (*name).to_string(),
            absence.data_type().clone(),
            true,
        )));
    }
    Arc::new(arrow::datatypes::Schema::new(fields))
}

/// Starts window growth with the pull the budget waits for.
fn defer_window_growth(
    mut reader: BatchReader,
    ranged: RangedReader,
    deferred_budget: Option<WindowBudget>,
) -> BatchReader {
    let mut auto = if deferred_budget.is_some() {
        AutoWindowGrowth::AwaitFirstBatch
    } else {
        AutoWindowGrowth::Inactive
    };
    Box::new(std::iter::from_fn(move || {
        // Both public cursors request physical batches here, before
        // position/equality deletes or row filters run on that batch.
        if let Some(budget) = deferred_budget.filter(|_| auto.promote_on_pull()) {
            ranged.promote_window_growth(budget);
        }
        let batch = reader.next();
        if let Some(Ok(batch)) = &batch {
            auto.observe_batch(batch.num_rows());
        }
        batch
    }))
}

/// The batch source of an open. The fields drop in this order.
struct Opened {
    batches: BatchReader,
    placed: Option<filter_first::PlacedBatches>,
    decode_rows_skipped: Arc<std::sync::atomic::AtomicU64>,
    selected_rows: Option<row_positions::SelectedRows>,
    page_rows_skipped: u64,
    row_groups_pruned: usize,
    row_groups_total: usize,
}

/// Where the projection and the absent columns lie in the masked batch. The
/// fields drop in this order.
struct PlacedOutputs {
    null_schema: Option<SchemaRef>,
    absent_as: Vec<Absence>,
    column_indices: Vec<usize>,
    #[cfg(feature = "host-integration")]
    projection_credit: ExecutionPermit,
}

/// An opened file's cursor, short of its deletes and its column names. The
/// fields drop in this order.
struct RowsLayout {
    eq_col_indices: Vec<equality::Layout>,
    row_filter: Option<RowFilter>,
    #[cfg(feature = "host-integration")]
    filter_text_credit: ExecutionPermit,
    null_schema: Option<SchemaRef>,
    absent_as: Vec<Absence>,
    column_indices: Vec<usize>,
    #[cfg(feature = "host-integration")]
    projection_credit: ExecutionPermit,
    null_columns: usize,
    projection_len: usize,
    /// The distinct columns the projection names, read or absent.
    distinct_outputs: usize,
    opened: Opened,
}

impl RowsLayout {
    fn into_rows(self, deletes: RowDeletes, column_names: Vec<String>) -> ParquetRows {
        let Self {
            eq_col_indices,
            row_filter,
            #[cfg(feature = "host-integration")]
            filter_text_credit,
            null_schema,
            absent_as,
            column_indices,
            #[cfg(feature = "host-integration")]
            projection_credit,
            null_columns,
            projection_len,
            distinct_outputs,
            opened,
        } = self;
        let Opened {
            batches,
            placed,
            decode_rows_skipped,
            selected_rows,
            page_rows_skipped,
            row_groups_pruned,
            row_groups_total,
        } = opened;
        ParquetRows {
            footer_pin: None,
            num_rows_in_current: 0,
            read_rows: false,
            batches: match (placed, selected_rows) {
                (Some(placed), _) => BatchSource::Placed(placed),
                (None, Some(rows)) => BatchSource::Pruned(batches, rows),
                (None, None) => BatchSource::Reading(batches),
            },
            current: None,
            row: 0,
            column_names,
            column_indices,
            visible_first: (distinct_outputs < projection_len).then(Box::default),
            #[cfg(feature = "host-integration")]
            _projection_credit: projection_credit,
            projection_len,
            batch_start_abs: 0,
            deletes,
            eq_col_indices,
            row_groups_pruned,
            row_groups_total,
            page_rows_skipped,
            decode_rows_skipped,
            mask_examined: 0,
            mask_rejected: 0,
            row_filter,
            late: None,
            reduction: None,
            #[cfg(feature = "host-integration")]
            _filter_text_credit: filter_text_credit,
            null_columns,
            null_schema,
            absent_as,
            unmarked: None,
            bytes: fixed_bytes::Columns::default(),
        }
    }
}

/// What an open decided about its reads, with the builder that carries it.
/// The fields drop in this order: the later first, the mask's credit last.
struct ReadPlan {
    selected_rows: Option<row_positions::SelectedRows>,
    row_groups_pruned: usize,
    single_selected_group: Option<usize>,
    row_groups_total: usize,
    builder: ParquetRecordBatchReaderBuilder<RangedReader>,
    /// How many leaves a funded helper's reader copies the group list for.
    #[cfg(feature = "host-integration")]
    leaves: usize,
    #[cfg(feature = "host-integration")]
    source_credit: ExecutionPermit,
    group_capacity: usize,
    legacy_group_credit: Option<BufferPermit>,
    kept_groups: Option<Vec<usize>>,
    continued_projection: Option<ProjectionMask>,
    coalescing_projection: Option<ProjectionMask>,
    page_choice: Option<pages::PageChoice>,
    page_projection: Option<ProjectionMask>,
    /// Neither a read budget nor INT96 keeps the read to the ordinary decoder.
    alternate: bool,
    /// How many INT96 columns the projection reads.
    scalars: usize,
    tail: Option<(u64, Bytes)>,
    /// What is left of the bytes ahead of the footer, kept as long as the
    /// plan.
    _prefix: Option<ReadWindow>,
    promote_at_open: bool,
    budget: Option<WindowBudget>,
    budgeted: bool,
    #[cfg(feature = "host-integration")]
    mask_credit: ExecutionPermit,
}

impl ReadPlan {
    /// Builds the mask, plans the windows and chooses the decoders.
    fn new(
        ranged: &RangedReader,
        builder: ParquetRecordBatchReaderBuilder<RangedReader>,
        roots: &PhysicalRead,
        deletes: &RowDeletes,
        predicate: Option<FilePredicates<'_>>,
    ) -> Result<Self, StorageError> {
        let physical = &roots.physical;
        let io = &ranged.io;
        // Declare the debit before the mask and the projected builder so
        // both drop before a refund on any early return.
        #[cfg(feature = "host-integration")]
        let (mask_credit, proj_mask) = if roots.funded_helper {
            physical.helper_mask(builder.metadata())?
        } else {
            (
                ExecutionPermit::Free,
                physical.single_file_mask(builder.metadata())?,
            )
        };
        #[cfg(not(feature = "host-integration"))]
        let proj_mask = physical.single_file_mask(builder.metadata())?;
        let budgeted = ranged.read_budget.is_some();
        let chunks = match ranged.ahead.footer_start.get() {
            None => ranged.ahead.install_chunks(Default::default()),
            #[cfg(feature = "host-integration")]
            Some(&end) if budgeted && front::on_helper() => {
                ranged
                    .ahead
                    .helper_chunks(builder.metadata(), &proj_mask, end)?
            }
            Some(&end) => ranged.ahead.install_chunks(projected_chunks_with_groups(
                builder.metadata(),
                &proj_mask,
                end,
            )),
        };
        let mut windows = ParquetRows::plan_windows(
            ranged, &builder, &proj_mask, deletes, predicate, chunks, budgeted,
        );
        // INT96 must be decoded before row selection. Keep file and group
        // pruning, but skip alternate decoders that round within the day.
        let scalars = int96::count(&builder, physical);
        let legacy = scalars > 0;
        let alternate = !budgeted && !legacy;
        let page_projection = predicate.filter(|_| alternate).map(|_| proj_mask.clone());
        let page_choice = None;
        ParquetRows::arm_windows(ranged, builder.metadata(), &mut windows);
        let coalescing_projection = (alternate && (io.read_coalescing || io.parallel_small_ranges))
            .then(|| proj_mask.clone());
        let continued_projection = (alternate
            && io.group_read_policy.enabled(io.read_coalescing)
            && deletes.positions.is_empty()
            && deletes.equality.is_empty()
            && deletes.deletion_vector.is_none()
            && builder.metadata().num_row_groups() > 1)
            .then(|| proj_mask.clone());
        let kept_groups = None;
        let legacy_group_credit = None;
        // parquet 60.1 builds a default list of all groups when we omit
        // with_row_groups. Reserve one full list before either allocation.
        // Budgeted reads use the ordinary reader and no Arrow row filters.
        #[cfg(feature = "host-integration")]
        let (group_capacity, source_credit, leaves) = if budgeted && front::on_helper() {
            let groups = builder.metadata().num_row_groups();
            let leaves = (0..builder.parquet_schema().num_columns())
                .filter(|&index| proj_mask.leaf_included(index))
                .count();
            (groups, helper_group_indices(groups, 1)?, leaves)
        } else {
            (0, ExecutionPermit::Free, 0)
        };
        #[cfg(not(feature = "host-integration"))]
        let group_capacity = 0;
        let builder = builder
            .with_projection(proj_mask)
            .with_batch_size(io.decode_batch_rows.get());

        // 2a (spec 15 §6.3a / doc 06 §1 step 5): row-group stats pruning.
        // A row group is SKIPPED only when some conjunct PROVES emptiness
        // against EXACT min/max stats — everything else is kept, and PG
        // re-checks every surviving row locally anyway (never-trust law).
        // Flat 1:1 schemas only: stats are keyed by leaf column ordinal,
        // which for our flat tables equals the arrow field index.
        let row_groups_total = builder.metadata().num_row_groups();
        let single_selected_group = (row_groups_total == 1).then_some(0);
        let row_groups_pruned = 0usize;
        let selected_rows = None;
        Ok(Self {
            selected_rows,
            row_groups_pruned,
            single_selected_group,
            row_groups_total,
            builder,
            #[cfg(feature = "host-integration")]
            leaves,
            #[cfg(feature = "host-integration")]
            source_credit,
            group_capacity,
            legacy_group_credit,
            kept_groups,
            continued_projection,
            coalescing_projection,
            page_choice,
            page_projection,
            alternate,
            scalars,
            tail: windows.tail,
            _prefix: windows.prefix,
            promote_at_open: windows.promote_at_open,
            budget: windows.budget,
            budgeted,
            #[cfg(feature = "host-integration")]
            mask_credit,
        })
    }

    /// Reads no row group: the manifest ruled the file out.
    fn without_groups(mut self) -> Result<Self, StorageError> {
        let md = self.builder.metadata();
        self.selected_rows = Some(row_positions::SelectedRows::from_groups(md, &[])?);
        self.row_groups_pruned = self.row_groups_total;
        self.single_selected_group = None;
        self.kept_groups = Some(Vec::new());
        self.builder = self.builder.with_row_groups(Vec::new());
        Ok(self)
    }

    /// Keeps the row groups, and where the page indexes serve the pages, that
    /// the conditions do not prove empty.
    fn prune(
        mut self,
        ranged: &RangedReader,
        arrow_schema: &SchemaRef,
        predicate: Option<FilePredicates<'_>>,
        statistics: StatisticNames<'_, '_>,
    ) -> Result<Self, StorageError> {
        if statistics.ruled_out {
            return self.without_groups();
        }
        self.builder = if let Some(pred) = predicate {
            let md = self.builder.metadata();
            let flat = md.num_row_groups() > 0
                && arrow_schema.fields().len() == md.row_group(0).columns().len()
                && md
                    .file_metadata()
                    .schema_descr()
                    .columns()
                    .iter()
                    .all(|column| column.path().parts().len() == 1 && column.max_rep_level() == 0);
            if flat {
                let names = statistics.admitted(md)?;
                let mut keep = Vec::with_capacity(self.group_capacity);
                for rg_idx in 0..md.num_row_groups() {
                    if pred.iter().all(|root| {
                        rg_pred_truth(root, md.row_group(rg_idx), names) != RgTruth::NoMatch
                    }) {
                        keep.push(rg_idx);
                    }
                }
                if !self.budgeted {
                    membership::prune(
                        ranged,
                        md,
                        arrow_schema,
                        names,
                        pred,
                        &mut keep,
                        membership::MAX_SPAN,
                    )?;
                }
                if let Some(mask) = &self.page_projection {
                    let question = pages::Question::new(md, mask, names, pred, &keep);
                    let options = footer_types_only(md)
                        .map_err(|err| StorageError::Decode(format!("parquet open: {err}")))?;
                    self.page_choice = question.choose(ranged, options, self.tail.take())?;
                    if let Some(choice) = &self.page_choice {
                        keep.clone_from(&choice.groups);
                    }
                }
                self.single_selected_group = match keep.as_slice() {
                    [index] => Some(*index),
                    _ => None,
                };
                self.row_groups_pruned = md.num_row_groups() - keep.len();
                if let Some(choice) = &self.page_choice {
                    self.selected_rows = Some(choice.positions());
                    self.builder.with_row_groups(keep)
                } else if self.row_groups_pruned > 0 {
                    self.selected_rows = Some(row_positions::SelectedRows::from_groups(md, &keep)?);
                    if self.scalars > 0 {
                        let bytes = keep
                            .len()
                            .checked_mul(std::mem::size_of::<usize>())
                            .ok_or_else(|| {
                                StorageError::Decode("INT96 row group list overflow".into())
                            })?;
                        self.legacy_group_credit = Some(BufferPermit::exact(bytes as u64)?);
                    }
                    if !self.budgeted || self.scalars > 0 {
                        self.kept_groups = Some(keep.clone());
                    }
                    self.builder.with_row_groups(keep)
                } else {
                    self.builder
                }
            } else {
                self.builder
            }
        } else {
            self.builder
        };
        Ok(self)
    }

    /// The kept groups, or every group of the file.
    fn all_or(row_groups_total: usize, kept: Option<Vec<usize>>) -> Vec<usize> {
        kept.unwrap_or_else(|| (0..row_groups_total).collect())
    }

    /// The group-at-a-time read of a continued scan, where the plan allows it.
    fn continued_groups(&mut self, ranged: &RangedReader) -> Option<group_ranges::ContinuedGroups> {
        self.continued_projection.take().and_then(|mask| {
            let metadata = decoder_metadata(self.builder.metadata().clone());
            let kept = Self::all_or(self.row_groups_total, self.kept_groups.clone());
            group_ranges::continued_groups(ranged, metadata.ok()?, mask, kept)
        })
    }

    /// The single read of a small selected group, where the plan allows it.
    fn coalesced_read(&mut self, ranged: &RangedReader) -> Option<coalescing::CoalescedRead> {
        self.coalescing_projection
            .take()
            .zip(self.single_selected_group)
            .and_then(|(mask, group_index)| {
                coalescing::CoalescedRead::prepare(
                    ranged,
                    self.builder.metadata(),
                    mask,
                    ranged.io.parallel_small_ranges,
                    group_index,
                )
            })
    }

    /// Reads the filter's columns first, where the plan allows it, no
    /// coalesced read stands in (`uncoalesced`) and that reader takes the
    /// file. A refusal hands the continued groups back.
    fn place_filter_first(
        &mut self,
        ranged: &RangedReader,
        uncoalesced: bool,
        resolved: &Resolved<'_>,
        continued: &mut Option<group_ranges::ContinuedGroups>,
        decode_rows_skipped: &Arc<std::sync::atomic::AtomicU64>,
    ) -> Option<filter_first::PlacedBatches> {
        let Resolved {
            physical,
            read_order,
            read_names,
            projected_fields,
            ..
        } = *resolved;
        if !self.alternate
            || self.page_choice.is_some()
            || !uncoalesced
            || self.row_groups_total == 0
        {
            return None;
        }
        // The columns of the file that the filter asks, by their place among
        // those that are read. One the file lacks stays with the host.
        let known = &read_names[..projected_fields];
        let mut required = resolved.row_filter(known)?.columns();
        if resolved.decimal_mask.is_some() {
            // Conversion dependencies may be absent from the predicate.
            // Keep their logical names paired with their physical ranks.
            for (place, &root) in read_order[..projected_fields].iter().enumerate() {
                if matches!(
                    resolved.arrow_schema.field(root).data_type(),
                    arrow::datatypes::DataType::Decimal128(..)
                ) {
                    required.insert(place);
                }
            }
            if required.len() == physical.roots.len() {
                return None;
            }
        }
        let mut asked: Vec<(usize, &str)> = required
            .into_iter()
            .map(|place| (physical.rank(read_order[place]), known[place]))
            .collect();
        asked.sort_unstable();
        asked.dedup_by_key(|(place, _)| *place);
        let names: Vec<&str> = asked.iter().map(|(_, name)| *name).collect();
        let filter = resolved.row_filter(&names)?;
        if let Ok(metadata) = decoder_metadata(self.builder.metadata().clone()) {
            let source = Box::new(filter_first::Source {
                ranged: ranged.clone(),
                metadata,
                roots: physical.roots.clone(),
                asked: asked.into_iter().map(|(place, _)| place).collect(),
                filter,
                unmarked: resolved.unmarked.map_or(&[][..], |c| &c.roots).into(),
                kept: Self::all_or(self.row_groups_total, self.kept_groups.take()),
                continued: continued.take(),
                growth: self.budget.filter(|_| !self.promote_at_open),
                skipped: decode_rows_skipped.clone(),
            });
            match filter_first::read(source) {
                Ok(batches) => return Some(batches),
                Err(source) => *continued = source.continued,
            }
        }
        None
    }

    /// Opens the batch source the plan chose and lays the cursor out.
    fn read(
        mut self,
        ranged: RangedReader,
        resolved: &Resolved<'_>,
    ) -> Result<RowsLayout, StorageError> {
        let physical = resolved.physical;
        let mut continued = self.continued_groups(&ranged);

        // P0b3: the reader is stored LAZILY — row groups decode on demand
        // as the consumer walks rows (early termination skips the rest).
        let coalesced = self.coalesced_read(&ranged);
        let decode_rows_skipped = Arc::<std::sync::atomic::AtomicU64>::default();
        let placed = self.place_filter_first(
            &ranged,
            coalesced.is_none(),
            resolved,
            &mut continued,
            &decode_rows_skipped,
        );
        let page_rows_skipped = self.page_choice.as_ref().map_or(0, |choice| choice.skipped);
        let batches: BatchReader =
            if let Some((choice, mask)) = self.page_choice.zip(self.page_projection) {
                choice.read(&ranged, mask)
            } else if let Some(read) = coalesced {
                Box::new(std::iter::once_with(move || read.read(&ranged)))
            } else if placed.is_some() {
                Box::new(std::iter::empty())
            } else {
                let reader: BatchReader = if let Some(continued) = continued {
                    continued.read()
                } else {
                    // ReaderRowGroups::column_chunks clones the kept list
                    // once per projected leaf while the original still lives.
                    #[cfg(feature = "host-integration")]
                    let indices = if self.leaves == 0 {
                        ExecutionPermit::Free
                    } else {
                        helper_group_indices(
                            self.row_groups_total - self.row_groups_pruned,
                            self.leaves,
                        )?
                    };
                    if self.scalars > 0 {
                        let mut reader = int96::open(
                            self.builder,
                            ranged.clone(),
                            physical,
                            self.scalars,
                            self.kept_groups,
                        )?;
                        let handle = ranged.clone();
                        let legacy_group_credit = self.legacy_group_credit;
                        Box::new(std::iter::from_fn(move || {
                            #[cfg(feature = "host-integration")]
                            let _indices = &indices;
                            let _groups = &legacy_group_credit;
                            let next = reader.next();
                            match handle.ahead.storage_failure.get() {
                                Some(err) => Some(Err(err.clone())),
                                None => next,
                            }
                        }))
                    } else {
                        let reader = ranged.finish_read(self.builder.build(), "parquet reader")?;
                        Box::new(OrdinaryBatches {
                            reader,
                            ranged: ranged.clone(),
                            #[cfg(feature = "host-integration")]
                            _indices: indices,
                        })
                    }
                };
                // Off has no budget. Every non-promoted budget waits for demand.
                let deferred_budget = self.budget.filter(|_| !self.promote_at_open);
                defer_window_growth(reader, ranged, deferred_budget)
            };

        // The synchronous reader consumed the mask and original group list.
        // Only the per-leaf group copies survive.
        #[cfg(feature = "host-integration")]
        drop((self.mask_credit, self.source_credit));

        // A funded helper pays for the cursor's layout before it is built.
        #[cfg(feature = "host-integration")]
        let credits = resolved.layout_credits()?;
        let opened = Opened {
            batches,
            placed,
            decode_rows_skipped,
            selected_rows: self.selected_rows,
            page_rows_skipped,
            row_groups_pruned: self.row_groups_pruned,
            row_groups_total: self.row_groups_total,
        };
        let outputs = ParquetRows::place_outputs(
            resolved,
            #[cfg(feature = "host-integration")]
            credits,
        );
        // The scratch list of fields is refunded. The filter's texts are
        // paid for before the filter is compiled.
        #[cfg(feature = "host-integration")]
        let filter_text_credit = resolved.filter_text_credit()?;
        Ok(ParquetRows::lay_out(
            resolved,
            outputs,
            opened,
            #[cfg(feature = "host-integration")]
            filter_text_credit,
        ))
    }
}

fn compact_visible_column(
    field: &arrow::datatypes::Field,
    column: &ArrayRef,
    live: &[u32],
) -> Result<ArrayRef, StorageError> {
    use arrow::array::{
        Array, AsArray, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array,
    };
    use arrow::datatypes::{DataType as DT, Date32Type, Decimal128Type, Int32Type, Int64Type};

    // Rebuild each array including its validity bits. Slices can still expose
    // ancestor buffers, and values at null positions can contain data too.
    let indices = || live.iter().map(|&row| row as usize);
    let visible: ArrayRef = match (field.data_type(), column.data_type()) {
        (DT::Boolean, DT::Boolean) => {
            let input = column.as_boolean();
            Arc::new(BooleanArray::from_iter(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            ))
        }
        (DT::Int32, DT::Int32) => {
            let input = column.as_primitive::<Int32Type>();
            Arc::new(Int32Array::from_iter(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            ))
        }
        (DT::Int64, DT::Int64) => {
            let input = column.as_primitive::<Int64Type>();
            Arc::new(Int64Array::from_iter(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            ))
        }
        (DT::Date32, DT::Date32) => {
            let input = column.as_primitive::<Date32Type>();
            Arc::new(Date32Array::from_iter(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            ))
        }
        (DT::Decimal128(precision, scale), physical) if field.data_type() == physical => {
            let input = column.as_primitive::<Decimal128Type>();
            // A precision tag alone does not guarantee that the values fit it.
            // Validate only live, non-null values. Keep the amount as i128.
            let output = Decimal128Array::from_iter(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            )
            .with_precision_and_scale(*precision, *scale)
            .map_err(|_| StorageError::Decode("invalid owned decimal type".into()))?;
            output.validate_decimal_precision(*precision).map_err(|_| {
                StorageError::Decode("visible decimal exceeds declared precision".into())
            })?;
            Arc::new(output)
        }
        (DT::Utf8, DT::Utf8) => {
            let input = column.as_string::<i32>();
            compact_visible_strings(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            )?
        }
        (DT::Utf8, DT::LargeUtf8) => {
            let input = column.as_string::<i64>();
            compact_visible_strings(
                indices().map(|row| input.is_valid(row).then(|| input.value(row))),
            )?
        }
        (logical, physical) => {
            return Err(StorageError::Decode(format!(
                "field {:?} with physical type {physical} cannot be returned as owned {logical}",
                field.name()
            )));
        }
    };
    Ok(visible)
}

fn compact_visible_strings<'a>(
    values: impl ExactSizeIterator<Item = Option<&'a str>> + Clone,
) -> Result<ArrayRef, StorageError> {
    let bytes = values.clone().flatten().try_fold(0_i32, |total, value| {
        total.checked_add(i32::try_from(value.len()).ok()?)
    });
    let bytes = bytes.and_then(|bytes| usize::try_from(bytes).ok());
    let bytes = bytes.ok_or_else(|| {
        StorageError::Decode("visible string values exceed the Arrow UTF-8 offset range".into())
    })?;
    let mut builder = arrow::array::StringBuilder::with_capacity(values.len(), bytes);
    for value in values {
        builder.append_option(value);
    }
    Ok(Arc::new(builder.finish()))
}

/// The Arrow types this reader converts WITHOUT loss or fabrication
/// (13-review #8). Open-time validation rejects anything else loudly.
fn is_supported_arrow_type(ty: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as DT;
    match ty {
        DT::Boolean
        | DT::Int32
        | DT::Int64
        | DT::Date64
        | DT::Date32
        | DT::Time32(_)
        | DT::Time64(_)
        | DT::Timestamp(_, _)
        | DT::Float32
        | DT::Float64
        | DT::Utf8
        | DT::LargeUtf8
        | DT::Binary
        | DT::LargeBinary
        | DT::Decimal128(_, _)
        | DT::FixedSizeBinary(_) => true,
        // nested types land with the type-matrix slice (doc 05)
        _ => false,
    }
}

/// [`cell_from_arrow`] with the bytes of a binary value, not PostgreSQL's
/// rendering of them.
fn stored_cell(col: &dyn arrow::array::Array, row: usize) -> Result<CellValue, TimestampOverflow> {
    match col.as_any().downcast_ref::<arrow::array::BinaryArray>() {
        Some(bytes) if !col.is_null(row) => Ok(CellValue::Bytes(bytes.value(row).to_vec())),
        _ => cell_from_arrow(col, row),
    }
}

fn cell_from_arrow(
    col: &dyn arrow::array::Array,
    row: usize,
) -> Result<CellValue, TimestampOverflow> {
    use arrow::array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
        Float32Array, Float64Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    };
    use arrow::datatypes::DataType as DT;
    let down = |a: &dyn arrow::array::Array| {
        a.as_any()
            .downcast_ref::<arrow::array::PrimitiveArray<arrow::datatypes::Int32Type>>()
            .map(|a| a.value(row))
    };
    Ok(match col.data_type() {
        DT::Boolean => col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .map_or(CellValue::Null, |a| CellValue::Bool(a.value(row))),
        DT::Int32 => down(col).map_or(CellValue::Null, |v| CellValue::Int64(i64::from(v))),
        DT::Date64 => col
            .as_any()
            .downcast_ref::<arrow::array::Date64Array>()
            .map_or(CellValue::Null, |a| CellValue::Int64(a.value(row))),
        DT::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(CellValue::Null, |a| CellValue::Int64(a.value(row))),
        // temporal arrays are their own primitive types (timestamp columns
        // caught live with PyIceberg-written fixtures, slice 12)
        // date/time -> PostgreSQL-input-compatible TEXT (slice 21)
        DT::Date32 => col
            .as_any()
            .downcast_ref::<Date32Array>()
            .map_or(CellValue::Null, |a| {
                // same renderer as the batch fallback: PostgreSQL's
                // spelling for years before 1 CE (#183) — the row-version
                // fetch and the COW rewrite read cells through here
                CellValue::Str(format_pg_date_days(i64::from(a.value(row))))
            }),
        DT::Time32(unit) => time32_cell(col, *unit, row),
        DT::Time64(unit) => time64_cell(col, *unit, row),
        DT::Timestamp(unit, _) => return timestamp_cell(col, *unit, row),
        DT::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map_or(CellValue::Null, |a| {
                CellValue::Float64(f64::from(a.value(row)))
            }),
        DT::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map_or(CellValue::Null, |a| CellValue::Float64(a.value(row))),
        // LargeUtf8 has its OWN array type — downcasting it to StringArray
        // failed silently and surfaced SQL NULL (13-review #8)
        DT::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(a.value(row).to_string())
            }),
        DT::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(a.value(row).to_string())
            }),
        // binary -> bytea hex text ('\x…', bytea_in-compatible; slice 21)
        DT::Binary => col
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map_or(CellValue::Null, |a| {
                let b = a.value(row);
                CellValue::Str(crate::parquet::hex_escape_bytes(b))
            }),
        // LargeBinary likewise has its own array type (13-review #8)
        DT::LargeBinary => {
            col.as_any()
                .downcast_ref::<LargeBinaryArray>()
                .map_or(CellValue::Null, |a| {
                    let b = a.value(row);
                    CellValue::Str(crate::parquet::hex_escape_bytes(b))
                })
        }
        // decimal -> canonical unscaled/scale TEXT (numeric_in-compatible;
        // slice 21 conformance gate)
        DT::Decimal128(_, scale) => col
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_decimal128(a.value(row), *scale))
            }),
        // 16-byte fixed binary is the parquet shape of Iceberg `uuid`
        // (canonical hyphenated text for uuid_in; `fixed(16)` columns are
        // rare and render the same — noted in HANDOFF). Other sizes are
        // plain `fixed[N]` bytes.
        DT::FixedSizeBinary(16) => col
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_uuid16(a.value(row)))
            }),
        DT::FixedSizeBinary(_) => col
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .map_or(CellValue::Null, |a| CellValue::Bytes(a.value(row).to_vec())),
        // nested types land with the type-matrix slice (doc 05)
        _ => CellValue::Null,
    })
}

/// Times of second or millisecond precision, as text.
#[inline]
fn time32_cell(
    col: &dyn arrow::array::Array,
    unit: arrow::datatypes::TimeUnit,
    row: usize,
) -> CellValue {
    use arrow::array::{Time32MillisecondArray, Time32SecondArray};
    match unit {
        arrow::datatypes::TimeUnit::Second => col
            .as_any()
            .downcast_ref::<Time32SecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_time(i64::from(a.value(row)) * 1_000_000))
            }),
        arrow::datatypes::TimeUnit::Millisecond => col
            .as_any()
            .downcast_ref::<Time32MillisecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_time(i64::from(a.value(row)) * 1_000))
            }),
        _ => CellValue::Null,
    }
}

/// Times of microsecond or nanosecond precision, as text.
#[inline]
fn time64_cell(
    col: &dyn arrow::array::Array,
    unit: arrow::datatypes::TimeUnit,
    row: usize,
) -> CellValue {
    use arrow::array::{Time64MicrosecondArray, Time64NanosecondArray};
    match unit {
        arrow::datatypes::TimeUnit::Microsecond => col
            .as_any()
            .downcast_ref::<Time64MicrosecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_time(a.value(row)))
            }),
        arrow::datatypes::TimeUnit::Nanosecond => col
            .as_any()
            .downcast_ref::<Time64NanosecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::Str(format_time(a.value(row) / 1_000))
            }),
        // Time64 cannot hold second/millisecond precision; kept
        // unreachable for enum exhaustiveness
        _ => CellValue::Null,
    }
}

/// Timestamps in microseconds.
#[inline]
fn timestamp_cell(
    col: &dyn arrow::array::Array,
    unit: arrow::datatypes::TimeUnit,
    row: usize,
) -> Result<CellValue, TimestampOverflow> {
    use arrow::array::{
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    Ok(match unit {
        arrow::datatypes::TimeUnit::Second => {
            match col.as_any().downcast_ref::<TimestampSecondArray>() {
                Some(a) => CellValue::TimestampMicros(to_micros(a.value(row), SECONDS)?),
                None => CellValue::Null,
            }
        }
        arrow::datatypes::TimeUnit::Millisecond => {
            match col.as_any().downcast_ref::<TimestampMillisecondArray>() {
                Some(a) => CellValue::TimestampMicros(to_micros(a.value(row), MILLISECONDS)?),
                None => CellValue::Null,
            }
        }
        arrow::datatypes::TimeUnit::Microsecond => col
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::TimestampMicros(a.value(row))
            }),
        // nanosecond sources truncate to micros (doc 05 §4)
        arrow::datatypes::TimeUnit::Nanosecond => col
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .map_or(CellValue::Null, |a| {
                CellValue::TimestampMicros(a.value(row) / 1_000)
            }),
    })
}

/// Exact UTF-8 length, including sign, leading zero and decimal point.
fn decimal128_len(v: i128, scale: i8) -> usize {
    let digits = v.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 1;
    let scale = usize::from(scale.max(0).unsigned_abs());
    digits.max(scale + 1) + usize::from(scale > 0) + usize::from(v < 0)
}

/// Canonical decimal TEXT from an unscaled i128 and scale (trailing scale
/// digits always shown: 12345/2 -> "123.45", -500/2 -> "-5.00").
pub(crate) fn format_decimal128(v: i128, scale: i8) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(decimal128_len(v, scale));
    let scale = usize::from(scale.max(0).unsigned_abs());
    let width = scale + 1;
    if v < 0 {
        result.push('-');
    }
    write!(result, "{:0width$}", v.unsigned_abs()).expect("writing to String");
    if scale > 0 {
        result.insert(result.len() - scale, '.');
    }
    result
}

/// `HH:MM:SS.ffffff` from a time of day in microseconds. The fraction always
/// has six digits: a narrower one would drop the leading zeros of a value
/// under a tenth of a second.
pub(crate) fn format_time(us: i64) -> String {
    let h = us / 3_600_000_000;
    let mi = (us / 60_000_000) % 60;
    let s = (us / 1_000_000) % 60;
    let f = us % 1_000_000;
    format!("{h:02}:{mi:02}:{s:02}.{f:06}")
}

/// Canonical lowercase hyphenated UUID from 16 big-endian bytes.
pub(crate) fn format_uuid16(b: &[u8]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-\
         {:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_lookup_preserves_physical_order_for_interleaved_columns() {
        for (groups, expected) in [
            (vec![0, 1, 1, 3], vec![10, 20]),
            (vec![1, 0, 3, 1], vec![0, 30]),
        ] {
            let ahead = ReadAhead::default();
            let chunks =
                ahead.install_chunks(((0..4).map(|i| i * 10..i * 10 + 5).collect(), groups));
            assert_eq!(
                ahead
                    .group_chunks(chunks, 1)
                    .map(|chunk| chunk.start)
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(ahead.group_chunks(chunks, 2).count(), 0);
        }
    }

    #[test]
    fn late_chunk_cleanup_uses_the_sorted_end_index() {
        let ranges: Vec<_> = (0..4096).map(|i| i * 10..i * 10 + 7).collect();
        let groups: Vec<_> = (0..4096).map(|i| i % 2).collect();
        let mut windows = ReadWindows::default();
        windows
            .chunks
            .extend([(40957, None), (40947, None), (40958, None)]);
        END_PROBES.set(0);
        windows.prune_completed(&ranges, Some(&groups), 1);
        assert_eq!(windows.chunks.len(), 1);
        assert_eq!(windows.chunks[0].0, 40957);
        assert!(END_PROBES.get() <= 48, "{} probes", END_PROBES.get());
    }

    #[test]
    fn augmented_identity_moves_only_the_required_column_slots() {
        use arrow::array::ListArray;
        use arrow::datatypes::Int64Type;

        for capacity in [2, 1, 64] {
            let nested: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
                Some(vec![Some(1), None]),
                None,
            ]));
            let original = Arc::new(Field::new("items", nested.data_type().clone(), true));
            let added = Arc::new(Field::new("extra", DataType::Int64, true));
            let mut columns = Vec::<ArrayRef>::with_capacity(capacity);
            columns.push(nested);
            let physical = columns.as_ptr();
            let batch =
                RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![original.clone()])), columns)
                    .unwrap();
            let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
            let mut schema = ArrowSchema::new(vec![original, added]);
            schema.metadata.insert("key", "value");
            rows.null_schema = Some(Arc::new(schema));
            rows.null_columns = 1;
            rows.absent_as = vec![Absence::Null(DataType::Int64)];
            rows.column_indices = vec![0, 1];
            rows.projection_len = 2;

            assert!(rows.advance_batch().unwrap());
            let augmented = rows.current.as_ref().unwrap();
            let slots = augmented.columns().as_ptr();
            let expected = augmented.project(&[0, 1]).unwrap();
            let data = rows.take_projected_batch().unwrap();
            assert_eq!(data, expected);
            let schema = rows.null_schema.as_ref().unwrap();
            assert!(!Arc::ptr_eq(schema, &data.schema()));
            assert_ne!(schema.fields().as_ptr(), data.schema().fields().as_ptr());
            for (before, after) in schema.fields().iter().zip(data.schema().fields()) {
                assert!(Arc::ptr_eq(before, after));
            }
            if capacity == 2 {
                assert_eq!(physical, slots, "augmentation replaced a sufficient vector");
            }
            assert_eq!(
                slots,
                data.columns().as_ptr(),
                "projection copied the vector"
            );
            assert_eq!(data.into_parts().1.capacity(), 2);
        }
    }

    #[test]
    fn owned_projection_matches_arrow_and_releases_the_cursor_batch() {
        let mut batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
        ])
        .unwrap();
        batch.schema_metadata_mut().insert("key", "value");
        for indices in [vec![0, 1], vec![1, 0], vec![1, 1], vec![0], vec![]] {
            let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch.clone())));
            rows.projection_len = indices.len();
            rows.column_indices = indices.clone();
            assert!(rows.advance_batch().unwrap());
            let data = rows.take_projected_batch().unwrap();
            assert!(rows.current.is_none());
            assert_eq!(data, batch.project(&indices).unwrap());
            assert_eq!(data.num_rows(), 2);
            assert_eq!(
                Arc::ptr_eq(&data.schema(), &batch.schema()),
                indices == [0, 1]
            );
        }
    }

    #[test]
    fn release_batch_before_each_decoder_pull() {
        // Check at entry to the decoder, including pulls hidden by deletes
        // and the final pull that discovers EOF or cancellation.
        for cancel in [false, true] {
            let mut starts = [0, 2, 4].into_iter();
            let mut previous = std::sync::Weak::<Int64Array>::new();
            let mut rows = ParquetRows::from_test_batches(std::iter::from_fn(move || {
                assert!(
                    previous.upgrade().is_none(),
                    "previous batch still owned at decoder entry"
                );
                let Some(start) = starts.next() else {
                    return cancel.then_some(Err(StorageError::ReadInterrupted));
                };
                let ids = Arc::new(Int64Array::from(vec![start, start + 1]));
                previous = Arc::downgrade(&ids);
                Some(Ok(
                    RecordBatch::try_from_iter([("s", ids as ArrayRef)]).unwrap()
                ))
            }));
            rows.deletes.positions.extend([2, 3, 4]);
            rows.row_filter = Some(RowFilter::compile(
                &ScanPredicate::Ge {
                    field: "s".into(),
                    value: 2.into(),
                },
                &["s"],
            ));
            let first = rows.next_batch().unwrap().unwrap();
            assert_eq!(first.live_idx, Vec::<u32>::new());
            let last = rows.next_batch().unwrap().unwrap();
            assert_eq!(last.start_abs, 4);
            assert_eq!(last.live_idx, [1]);
            assert_eq!(last.cols[0].i64s(), [4, 5]);
            for _ in 0..2 {
                if cancel {
                    assert!(matches!(
                        rows.next_batch(),
                        Err(StorageError::ReadInterrupted)
                    ));
                } else {
                    assert!(rows.next_batch().unwrap().is_none());
                }
            }
        }
    }

    #[test]
    fn visible_date_decimal_keep_exact_values_and_erase_hidden_slots() {
        use arrow::array::{Array, Date32Array, Decimal128Array};
        use arrow::buffer::NullBuffer;

        let mask = Some(NullBuffer::from(vec![true, false, true, true]));
        let dates: ArrayRef = Arc::new(Date32Array::new(
            vec![-1, 20198, 20431, 11016].into(),
            mask.clone(),
        ));
        let amount: ArrayRef = Arc::new(
            Decimal128Array::new(vec![-9_007_199_254_740_993, 777, 888, 123].into(), mask)
                .with_precision_and_scale(20, 2)
                .unwrap(),
        );
        for (column, ty) in [
            (dates.clone(), DataType::Date32),
            (amount.clone(), DataType::Decimal128(20, 2)),
        ] {
            let field = Field::new("value", ty.clone(), true);
            let output = compact_visible_column(&field, &column, &[0, 1, 3]).unwrap();
            assert_eq!(output.data_type(), &ty);
            assert_eq!(output.len(), 3);
            assert_eq!(output.null_count(), 1);
            assert!(output.is_null(1));
            if ty == DataType::Date32 {
                let dates = output.as_any().downcast_ref::<Date32Array>().unwrap();
                assert_eq!(dates.values().as_ref(), &[-1, 0, 11016]);
            } else {
                let amounts = output.as_any().downcast_ref::<Decimal128Array>().unwrap();
                assert_eq!(amounts.values().as_ref(), &[-9_007_199_254_740_993, 0, 123]);
            }
        }
        for (col, ty) in [
            (&dates, DataType::Int32),
            (&amount, DataType::Decimal128(20, 1)),
            (&amount, DataType::Decimal128(21, 2)),
        ] {
            let field = Field::new("value", ty, true);
            assert!(compact_visible_column(&field, col, &[0]).is_err());
        }
    }

    /// Pins the bytea-hex text form shared by the per-row, batch, and delta
    /// render paths: `\x` prefix + two lowercase hex digits per byte
    /// (byteaout hex-mode compatible). All three consumers MUST agree —
    /// `hex_escape_bytes` consolidation (lint pass) deliberately changed the
    /// per-row path from bare hex to this form.
    #[test]
    fn hex_escape_bytes_bytea_form() {
        assert_eq!(hex_escape_bytes(b""), "\\x");
        assert_eq!(hex_escape_bytes(b"AB"), "\\x4142");
        assert_eq!(hex_escape_bytes(&[0x00, 0xff, 0x7f]), "\\x00ff7f");
        assert_eq!(hex_escape_bytes(b"abc"), "\\x616263");
    }
    use crate::storage::{parse_location, StorageIo};
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    #[test]
    fn visible_decimal_checks_only_surviving_amounts() {
        use arrow::array::Decimal128Array;
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![999, -999, -1000, 1000])
                .with_precision_and_scale(3, 2)
                .unwrap(),
        );
        let field = Field::new("price", DataType::Decimal128(3, 2), false);
        assert_eq!(
            compact_visible_column(&field, &values, &[0, 1])
                .unwrap()
                .len(),
            2
        );
        for i in [2, 3] {
            assert!(compact_visible_column(&field, &values, &[i]).is_err());
        }
    }

    #[test]
    fn visible_date_decimal_parquet_respects_projection_and_positions() {
        use arrow::array::{Date32Array, Decimal128Array};
        let dir = tempfile::tempdir().unwrap();
        let date = Date32Array::from(vec![Some(-1), Some(11), None, Some(0)]);
        let price = Decimal128Array::from(vec![Some(-100), Some(222), Some(333), None])
            .with_precision_and_scale(7, 2)
            .unwrap();
        let source = RecordBatch::try_from_iter([
            ("sold", Arc::new(date) as ArrayRef),
            ("amount", Arc::new(price) as ArrayRef),
        ])
        .unwrap();
        let file = std::fs::File::create(dir.path().join("sales.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, source.schema(), None).unwrap();
        writer.write(&source).unwrap();
        writer.close().unwrap();
        let io = evolution_io(dir.path());
        let mut deletes = RowDeletes::default();
        deletes.positions.insert(1);
        let mut rows = ParquetRows::open_with_deletes(
            &io,
            "sales.parquet",
            &["amount", "sold"],
            deletes,
            None,
        )
        .unwrap();
        let schema = Arc::new(source.schema().project(&[1, 0]).unwrap());
        let visible = rows.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(visible.num_rows(), 3);
        let price = visible
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(
            price.iter().collect::<Vec<_>>(),
            [Some(-100), Some(333), None]
        );
        let date = visible
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        assert_eq!(date.iter().collect::<Vec<_>>(), [Some(-1), None, Some(0)]);
        assert!(rows.next_visible_batch(&schema).unwrap().is_none());
    }

    #[test]
    fn visible_projection_skips_unique_slots_and_reuses_repeat_positions() {
        let dir = tempfile::tempdir().unwrap();
        write_fixture(dir.path(), "rows.parquet");
        let io = evolution_io(dir.path());
        let open = |names: &[&str]| ParquetRows::open(&io, "rows.parquet", names).unwrap();
        let mut unique = open(&["name", "id"]);
        assert_eq!(unique.visible_projection(2).1, &[] as &[usize]);
        let mut repeated = open(&["name", "id", "name", "id"]);
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = repeated.next_visible_batch(&schema).unwrap().unwrap();
        assert!(Arc::ptr_eq(batch.column(0), batch.column(2)));
        assert!(Arc::ptr_eq(batch.column(1), batch.column(3)));
        let borrowed = Arc::downgrade(batch.column(0));
        drop(batch);
        assert!(borrowed.upgrade().is_none());

        // A repeated source cannot substitute for another logical type.
        let mut wrong = open(&["id", "id"]);
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("id", DataType::Int32, false),
        ]));
        assert!(matches!(
            wrong.next_visible_batch(&schema),
            Err(StorageError::Decode(message)) if message.contains("cannot be returned as owned")
        ));
    }

    /// Eight rows under a shared delete mask: text, a number and a flag with
    /// NULLs, and a hidden column for the equality delete.
    fn shared_delete_mask_batch() -> RecordBatch {
        use arrow::array::{BooleanArray, Int32Array, LargeStringArray};
        use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
        let mut values = Vec::new();
        let mut offsets = vec![0];
        for value in [
            "prefix",
            "keep",
            "position",
            "equality",
            "filtered",
            "null-data",
            "also",
            "suffix",
        ] {
            values.extend_from_slice(value.as_bytes());
            offsets.push(i64::try_from(values.len()).unwrap());
        }
        RecordBatch::try_from_iter([
            (
                "physical_s",
                Arc::new(LargeStringArray::new(
                    OffsetBuffer::new(offsets.into()),
                    values.into(),
                    Some(NullBuffer::from(vec![
                        true, true, true, true, true, false, true, true,
                    ])),
                )) as ArrayRef,
            ),
            (
                "physical_n",
                Arc::new(Int32Array::new(
                    vec![71, 2, 3, 4, 1, 81, 5, 91].into(),
                    Some(NullBuffer::from(vec![
                        false, true, true, true, true, false, true, false,
                    ])),
                )) as ArrayRef,
            ),
            (
                "hidden",
                Arc::new(Int64Array::from_iter_values(0..8)) as ArrayRef,
            ),
            (
                "physical_b",
                Arc::new(BooleanArray::new(
                    BooleanBuffer::from(vec![true, true, false, true, true, true, false, true]),
                    Some(NullBuffer::from(vec![
                        false, true, true, true, true, false, true, false,
                    ])),
                )) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    #[test]
    fn visible_batches_compact_shared_delete_mask() {
        use arrow::array::{Array, BooleanArray, Int32Array};

        let batch = shared_delete_mask_batch();
        let names = ["n", "s", "s", "b"];
        let rows = || {
            let mut rows = ParquetRows::from_test_batches(
                [Ok(batch.slice(0, 1)), Ok(batch.slice(1, 6))].into_iter(),
            );
            rows.column_names = names.map(str::to_owned).to_vec();
            rows.column_indices = vec![1, 0, 0, 3];
            rows.visible_first = Some(Box::default());
            rows.projection_len = names.len();
            rows.deletes.positions.extend([0, 2]);
            rows.deletes.equality.push(EqDeleteMatch {
                columns: vec!["hidden".into()],
                values: vec![CellValue::Int64(3)],
                sequence_number: 1,
            });
            rows.eq_col_indices.push(equality::Layout {
                end: 1,
                indices: Box::new([2]),
            });
            rows
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("n", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, true),
        ]));
        let mut borrowed = rows();
        let view = borrowed.next_batch().unwrap().unwrap();
        assert_eq!(view.start_abs, 1);
        assert_eq!(view.live_idx, vec![0, 3, 4, 5]);
        assert!(borrowed.next_batch().unwrap().is_none());

        let mut owned = rows();
        assert_eq!(
            owned
                .next_visible_batch(&schema)
                .unwrap()
                .unwrap()
                .num_rows(),
            0
        );
        let first = owned.visible_first.as_ref().unwrap();
        assert_eq!(&**first, &[1, 0, usize::MAX, 3]);
        let positions = first.as_ptr();
        let visible = owned.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(owned.visible_first.as_ref().unwrap().as_ptr(), positions);
        assert!(owned.next_visible_batch(&schema).unwrap().is_none());
        drop(owned);
        assert_eq!(visible.schema(), schema);
        assert_eq!(visible.num_rows(), view.live_idx.len());
        assert!(Arc::ptr_eq(visible.column(1), visible.column(2)));
        for column in [1, 2] {
            let strings = visible
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(
                strings.iter().collect::<Vec<_>>(),
                [Some("keep"), Some("filtered"), None, Some("also")]
            );
            assert_eq!(strings.value_data(), b"keepfilteredalso");
            assert_eq!(strings.value_offsets(), [0, 4, 12, 12, 16]);
            assert_eq!(strings.offset(), 0);
        }
        let ints = visible
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            ints.iter().collect::<Vec<_>>(),
            [Some(2), Some(1), None, Some(5)]
        );
        assert_eq!(&ints.values()[..], [2, 1, 0, 5]);
        let bools = visible
            .column(3)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(
            bools.iter().collect::<Vec<_>>(),
            [Some(true), Some(true), None, Some(false)]
        );
        assert_eq!(bools.values().values(), [3]);
    }

    #[test]
    fn only_rows_that_survive_filter_and_deletes_are_converted() {
        use arrow::array::{BinaryArray, Int32Array, StringArray};
        let n = 40;
        let ids = Int32Array::from_iter_values(0..n);
        // Bad text everywhere but in the two rows that survive.
        let text = |row| if row == 7 || row == 9 { "ok" } else { "a\0b" };
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as ArrayRef),
            (
                "t",
                Arc::new(StringArray::from_iter_values((0..n).map(text))) as ArrayRef,
            ),
            (
                "b",
                Arc::new(BinaryArray::from_iter_values(
                    (0..n).map(|r| [u8::try_from(r).unwrap() + 1]),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
        rows.projection_len = 3;
        rows.column_indices = vec![0, 1, 2];
        rows.column_names = ["id", "t", "b"].map(String::from).to_vec();
        rows.deletes.positions.insert(8);
        let between = ScanPredicate::And(vec![
            ScanPredicate::Ge {
                field: "id".into(),
                value: 7.into(),
            },
            ScanPredicate::Lt {
                field: "id".into(),
                value: 10.into(),
            },
        ]);
        rows.row_filter = Some(RowFilter::compile(&between, &["id", "t", "b"]));
        let view = rows.next_batch().unwrap().unwrap();
        // Positions stay those of the file.
        assert_eq!((view.rows, view.start_abs), (40, 0));
        assert_eq!(view.live_idx, [7, 9]);
        assert_eq!((view.cols[0].i32s()[7], view.cols[0].i32s()[9]), (7, 9));
        assert_eq!(
            (view.cols[1].spans()[9].len, view.cols[2].spans()[9].len),
            (2, 1)
        );
        // The numbers are the array's own, dead rows included. Nothing else of
        // the other rows was read or converted.
        assert_eq!(view.cols[0].i32s()[8], 8);
        assert_eq!(
            (view.cols[1].spans()[8].len, view.cols[2].spans()[8].len),
            (0, 0)
        );
    }

    #[test]
    fn final_mask_counts_only_executed_batches_before_deletes() {
        use arrow::array::Int32Array;
        for deleted in [false, true] {
            let batches = [Some(1), Some(2), None].map(|value| {
                let ids = Arc::new(Int32Array::from(vec![value; 65])) as ArrayRef;
                Ok(RecordBatch::try_from_iter([("id", ids)]).unwrap())
            });
            let mut rows = ParquetRows::from_test_batches(batches.into_iter());
            rows.projection_len = 1;
            rows.column_indices = vec![0];
            rows.column_names = vec!["id".into()];
            if deleted {
                rows.deletes.positions.extend([0, 65, 130]);
            }
            let predicate = ScanPredicate::Eq {
                field: "id".into(),
                value: 1.into(),
            };
            rows.row_filter = Some(RowFilter::compile(&predicate, &["id"]));
            assert_eq!((rows.mask_examined, rows.mask_rejected), (0, 0));
            let expected = (u32::from(deleted)..65).collect::<Vec<_>>();
            assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, expected);
            assert_eq!((rows.mask_examined, rows.mask_rejected), (65, 0));
            assert_eq!(
                rows.next_batch().unwrap().unwrap().live_idx,
                Vec::<u32>::new()
            );
            assert_eq!((rows.mask_examined, rows.mask_rejected), (130, 65));
            // Comparison NULLs survive for the host's recheck.
            assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, expected);
            assert!(rows.next_batch().unwrap().is_none());
            assert_eq!((rows.mask_examined, rows.mask_rejected), (195, 65));
        }
    }

    #[test]
    fn final_mask_absent_for_an_incompatible_comparison() {
        use arrow::array::Int32Array;
        let ids = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
        rows.projection_len = 1;
        rows.column_indices = vec![0];
        rows.column_names = vec!["id".into()];
        let predicate = ScanPredicate::Eq {
            field: "id".into(),
            value: "text".into(),
        };
        rows.row_filter = Some(RowFilter::compile(&predicate, &["id"]));
        assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [0, 1]);
        assert_eq!((rows.mask_examined, rows.mask_rejected), (0, 0));
    }

    #[test]
    fn a_filtered_batch_without_rows_still_returns_to_the_host() {
        use arrow::array::Int32Array;
        // The condition keeps one row of each batch, and a delete covers it.
        let batches = (0..5).map(|_| {
            let ids = Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef;
            Ok(RecordBatch::try_from_iter([("id", ids)]).unwrap())
        });
        let mut rows = ParquetRows::from_test_batches(batches);
        rows.projection_len = 1;
        rows.column_indices = vec![0];
        rows.column_names = vec!["id".into()];
        rows.deletes
            .positions
            .extend((0..5).map(|batch| batch * 4 + 1));
        let second = ScanPredicate::Eq {
            field: "id".into(),
            value: 2.into(),
        };
        rows.row_filter = Some(RowFilter::compile(&second, &["id"]));
        for _ in 0..5 {
            assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [0_u32; 0]);
        }
        assert!(rows.next_batch().unwrap().is_none());
    }

    #[test]
    fn a_large_batch_applies_every_condition_and_delete_at_its_own_row() {
        use arrow::array::{Int32Array, StringArray};
        const ROWS: i32 = 3_000;
        let wanted = |id: i32| id % 3 == 0;
        let words = (0..ROWS).map(|id| if wanted(id) { "yes" } else { "no" });
        let batch = |first: i32| {
            RecordBatch::try_from_iter([
                (
                    "k",
                    Arc::new(StringArray::from_iter_values(words.clone())) as ArrayRef,
                ),
                (
                    "id",
                    Arc::new(Int32Array::from_iter_values(first..first + ROWS)) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        // The second batch has file positions of its own.
        let batches = [Ok(batch(0)), Ok(batch(ROWS))];
        let mut rows = ParquetRows::from_test_batches(batches.into_iter());
        rows.projection_len = 2;
        rows.column_indices = vec![0, 1];
        rows.column_names = ["k", "id"].map(String::from).to_vec();
        let by_position = [0, 1_026, 2_997, 3_003];
        let by_vector = [3, 1_500, 2_100, 5_997];
        rows.deletes.positions.extend(by_position);
        rows.deletes.deletion_vector = Some(Arc::new(by_vector.into_iter().collect()));
        let yes = ScanPredicate::Eq {
            field: "k".into(),
            value: "yes".into(),
        };
        rows.row_filter = Some(RowFilter::compile(&yes, &["k", "id"]));
        let mut got = Vec::new();
        while let Some(view) = rows.next_batch().unwrap() {
            for row in view.live_idx.iter().map(|&row| row as usize) {
                assert_eq!(view.cols[0].spans()[row].len, 3);
                got.push(i64::from(view.cols[1].i32s()[row]));
            }
        }
        let want: Vec<i64> = (0..i64::from(2 * ROWS))
            .filter(|id| id % 3 == 0)
            .filter(|&id| {
                let at = u64::try_from(id).unwrap();
                !by_position.contains(&at) && !by_vector.contains(&at)
            })
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn a_batch_that_deletes_cover_whole_stays_hidden_under_a_filter() {
        use arrow::array::Int32Array;
        // The condition holds for a deleted row, and then for no row at all.
        for wanted in [2, 99] {
            let batches = [[1, 2], [3, 4]].map(|ids| {
                let ids = Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef;
                Ok(RecordBatch::try_from_iter([("id", ids)]).unwrap())
            });
            let mut rows = ParquetRows::from_test_batches(batches.into_iter());
            rows.projection_len = 1;
            rows.column_indices = vec![0];
            rows.column_names = vec!["id".into()];
            rows.deletes.positions.extend([0, 1]);
            let wanted = ScanPredicate::Eq {
                field: "id".into(),
                value: wanted.into(),
            };
            rows.row_filter = Some(RowFilter::compile(&wanted, &["id"]));
            let only = rows.next_batch().unwrap().unwrap();
            assert_eq!((only.start_abs, only.live_idx.len()), (2, 0));
            assert!(rows.next_batch().unwrap().is_none());
        }
    }

    #[test]
    fn a_wide_decimal_in_an_excluded_row_leaves_the_fast_form() {
        let wide = i128::from(i64::MAX) + 1;
        let prices = arrow::array::Decimal128Array::from(vec![Some(125), Some(wide), None])
            .with_precision_and_scale(38, 2)
            .unwrap();
        let batch = RecordBatch::try_from_iter([("p", Arc::new(prices) as ArrayRef)]).unwrap();
        let convert = |live: &[u32]| {
            let views = ParquetRows::batch_columns(&batch, 0..1, &[], live).unwrap();
            views.into_iter().next().unwrap()
        };
        let fast = convert(&[0, 2]);
        assert_eq!((fast.kind(), fast.i64s()[0]), (BatchKind::Decimal64, 125));
        assert_eq!(fast.nulls, [0, 0, 1]);
        let stored = convert(&[0, 1]);
        assert_eq!(stored.kind(), BatchKind::Decimal128);
        assert_eq!((stored.decimal_scale(), stored.i128s()[1]), (2, wide));
    }

    #[test]
    fn visible_batches_preserve_arrow_text_and_terminal_schema_errors() {
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec![Some("a\0b"), None])) as _,
        )])
        .unwrap();
        let mut rows =
            ParquetRows::from_test_batches([Ok(batch.clone()), Ok(batch.clone())].into_iter());
        let schema = batch.schema();
        let visible = rows.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(visible, batch);
        let wrong = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            DataType::Int64,
            true,
        )]));
        for schema in [&wrong, &schema] {
            assert!(matches!(
                rows.next_visible_batch(schema),
                Err(StorageError::Decode(_))
            ));
        }
    }

    #[test]
    fn visible_batch_empty_projection_keeps_positive_row_count() {
        let schema = Arc::new(ArrowSchema::empty());
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            Vec::new(),
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(4)),
        )
        .unwrap();
        let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
        rows.column_names.clear();
        rows.column_indices.clear();
        rows.projection_len = 0;
        rows.deletes.positions.extend([0, 3]);
        let visible = rows.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(visible.num_columns(), 0);
        assert_eq!(visible.num_rows(), 2);
        assert!(rows.next_visible_batch(&schema).unwrap().is_none());
    }

    /// Write a 3-row parquet fixture (id long, name string with a NULL).
    fn write_fixture(dir: &std::path::Path, name: &str) {
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new(
                "at",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                true,
            ),
        ]);
        let at_array = arrow::array::TimestampMicrosecondArray::from(vec![
            Some(1_700_000_000_000_000i64),
            None,
            Some(1_700_000_100_000_000i64),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
                Arc::new(at_array),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn scoped_date_uses_the_physical_parquet_date() {
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let write = |key: &str, array: Arc<dyn arrow::array::Array>| {
            let field = Field::new("old_date", array.data_type().clone(), false).with_metadata(
                std::collections::HashMap::from([("PARQUET:field_id".into(), "1".into())]),
            );
            let batch =
                RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![array]).unwrap();
            let file = std::fs::File::create(dir.path().join(key)).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        };
        write(
            "date.parquet",
            Arc::new(arrow::array::Date32Array::from(vec![1])),
        );
        write(
            "hint.parquet",
            Arc::new(arrow::array::Date64Array::from(vec![86_400_000])),
        );
        let location =
            crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
        let io = StorageIo::open(&location, None).unwrap();
        let fields = IcebergFields::from([("date".into(), (1, IcebergType::Date))]);
        let binding = Some(ScopedFields {
            fields: &fields,
            mode: ScopedFieldMode::Stable,
            absent: &crate::parquet::NO_ABSENT_FIELDS,
        });
        let mut rows =
            ParquetRows::open_eager_with_field_ids(&io, "date.parquet", binding).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("1970-01-02".into()));
        // The writer stored Date64 as plain INT64. Both APIs return that integer.
        let open = || ParquetRows::open(&io, "hint.parquet", &["old_date"]).unwrap();
        let mut row = open();
        assert!(row.advance().unwrap());
        assert_eq!(row.value(0), CellValue::Int64(86_400_000));
        let mut batches = open();
        let batch = batches.next_batch().unwrap().unwrap();
        assert_eq!(batch.cols[0].kind(), BatchKind::Int64);
        assert_eq!(batch.cols[0].i64s(), [86_400_000]);
        assert_eq!(batch.cols[0].nulls, [0]);

        // Equality deletes use the row decoder even for batch consumers.
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["old_date".into()],
            values: vec![CellValue::Int64(86_400_000)],
            sequence_number: 1,
        });
        let mut filtered =
            ParquetRows::open_with_deletes(&io, "hint.parquet", &["old_date"], deletes, None)
                .unwrap();
        assert!(filtered.next_batch().unwrap().is_none());

        let Err(error) = ParquetRows::open_eager_with_field_ids(&io, "hint.parquet", binding)
        else {
            panic!("an Arrow Date64 hint reinterpreted an unannotated Parquet INT64");
        };
        assert!(
            error
                .to_string()
                .contains("incompatible physical type Int64"),
            "{error}"
        );
    }

    /// Write `id` (long) and `val` (string) rows 1..=3 whose fields carry
    /// the given Iceberg field IDs (`None` writes no IDs at all), then an
    /// optional third string column.
    pub(super) fn write_evolution_file(
        dir: &std::path::Path,
        key: &str,
        ids: Option<[i64; 2]>,
        third: Option<(&str, Option<i64>)>,
    ) {
        let field = |name: &str, ty: DataType, id: Option<i64>| {
            let mut field = Field::new(name, ty, true);
            if let Some(id) = id {
                field = field.with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    id.to_string(),
                )]));
            }
            field
        };
        let mut fields = vec![
            field("id", DataType::Int64, ids.map(|ids| ids[0])),
            field("val", DataType::Utf8, ids.map(|ids| ids[1])),
        ];
        let mut columns: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ];
        if let Some((name, id)) = third {
            fields.push(field(name, DataType::Utf8, id));
            columns.push(Arc::new(StringArray::from(vec!["x", "y", "z"])));
        }
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let file = std::fs::File::create(dir.join(key)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn file_predicates_borrow_each_root_and_respect_the_file_guard() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "ids", Some([1, 2]), None);
        write_evolution_file(dir.path(), "legacy", None, None);
        let io = evolution_io(dir.path());
        let lower = |n: i64| ScanPredicate::Ge {
            field: "id".into(),
            value: n.into(),
        };
        let base = lower(2);
        let join = ScanPredicate::Le {
            field: "id".into(),
            value: 2.into(),
        };
        let ordinary = FilePredicates::new(Some(&base), Some(&join));
        let only = ScanPredicate::PruningOnly(Box::new(lower(3)));
        let mut roots = ordinary.with_guarded(Some(&only)).iter();
        for expected in [&base, &join, &only] {
            assert!(std::ptr::eq(roots.next().unwrap(), expected));
        }
        assert!(roots.next().is_none());

        let read = |file: &str, ty: &str, guard: &ScanPredicate| {
            let schema = serde_json::from_value(serde_json::json!({
                "type":"struct", "schema-id":0, "fields":[
                    {"id":1, "name":"id", "required":false, "type":ty}
                ]
            }))
            .unwrap();
            let mut rows = ParquetRows::open_with_guarded_row_groups(
                &io,
                file,
                FileRead {
                    projection: &["id"],
                    deletes: RowDeletes::default(),
                    predicate: ordinary,
                    binding: None,
                    columns: None,
                    guarded: Some(GuardedRowGroups {
                        predicate: guard,
                        schema: &schema,
                    }),
                    text: None,
                },
            )
            .unwrap();
            let mut ids = Vec::new();
            while let Some(view) = rows.next_batch().unwrap() {
                for i in view.live_idx {
                    ids.push((
                        view.start_abs + u64::from(i),
                        view.cols[0].i64s()[i as usize],
                    ));
                }
            }
            (rows.row_groups_pruned, ids)
        };
        // Both ordinary roots filter rows. A pruning-only root can reject
        // the whole group, but cannot remove row 2 from a surviving group.
        let middle = || (0, vec![(1, 2)]);
        assert_eq!(read("ids", "long", &only), middle());
        assert_eq!(read("ids", "long", &lower(3)), (0, vec![]));
        let reject = ScanPredicate::PruningOnly(Box::new(lower(4)));
        assert_eq!(read("ids", "long", &reject), (1, vec![]));
        assert_eq!(read("legacy", "long", &reject), middle());
        assert_eq!(read("ids", "string", &reject), middle());
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_read_set_caps_slots_at_the_number_of_roots() {
        let stride = (size_of::<&str>() + size_of::<usize>()) as u64;
        let layout = |roots, projected, widths: &[usize]| {
            helper_read_set_layout(roots, projected, widths.iter().copied())
        };
        assert_eq!(layout(3, 0, &[]), Some((0, 0)));
        assert_eq!(layout(3, 0, &[1, 1]), Some((2, 2 * stride)));
        assert_eq!(layout(3, 1, &[usize::MAX]), Some((3, 3 * stride)));
        assert_eq!(layout(2, usize::MAX, &[1]), Some((2, 2 * stride)));
        assert_eq!(layout(usize::MAX, usize::MAX, &[]), None);
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_field_ids_charge_one_lookup_and_preserve_evolution() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            let descriptor = |key, third| {
                write_evolution_file(dir.path(), key, Some([1, 2]), Some(("extra", third)));
                let file = std::fs::File::open(dir.path().join(key)).unwrap();
                ParquetRecordBatchReaderBuilder::try_new(file).unwrap()
            };
            let all = descriptor("all.parquet", Some(3));
            let mixed = descriptor("mixed.parquet", None);
            let names = ["id", "val", "extra"];
            let columns = BTreeMap::from([
                (
                    "extra".into(),
                    SchemaColumn {
                        id: 7,
                        absent: Some(Absence::Null(DataType::Utf8)),
                    },
                ),
                (
                    "val".into(),
                    SchemaColumn {
                        id: 2,
                        absent: None,
                    },
                ),
                (
                    "renamed".into(),
                    SchemaColumn {
                        id: 3,
                        absent: None,
                    },
                ),
            ]);
            let lookup =
                |name, logical: &[&str], file: &ParquetRecordBatchReaderBuilder<std::fs::File>| {
                    logical_field_index(name, logical, file.parquet_schema(), Some(&columns))
                };
            let bytes = (3 * size_of::<Option<i64>>()) as u64;
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            let held = ExecutionPermit::take(1).unwrap();
            for file in [&all, &mixed] {
                assert!(
                    matches!(
                        lookup("extra", &names, file),
                        Err(StorageError::MemoryBudgetExhausted(_))
                    ),
                    "field lookup ran one ID byte short"
                );
            }
            // An unknown name needs no ID comparison.
            assert_eq!(lookup("id", &names, &all).unwrap(), Some(0));
            drop(held);
            assert_eq!(credit.free(), bytes);
            // Complete IDs prove a dropped name. A single missing ID
            // restores name-only lookup even for an earlier root.
            assert_eq!(lookup("extra", &names, &all).unwrap(), None);
            assert_eq!(lookup("extra", &names, &mixed).unwrap(), Some(2));
            let repeated = ["val", "val", "extra"];
            assert_eq!(lookup("val", &repeated, &all).unwrap(), Some(1));
            assert_eq!(lookup("val", &repeated, &mixed).unwrap(), Some(0));
            assert!(matches!(
                lookup("renamed", &names, &all),
                Err(StorageError::Config(message)) if message.contains("written as \"extra\"")
            ));
            assert_eq!(credit.free(), bytes);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_field_ids_fund_guards_and_pruning_even_without_outputs() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "ids.parquet", Some([1, 2]), None);
            let io = evolution_io(dir.path());
            let predicate = ScanPredicate::Ge {
                field: "id".into(),
                value: 4.into(),
            };
            let schema = serde_json::from_value(serde_json::json!({
                "type":"struct", "schema-id":0, "fields":[
                    {"id":1, "name":"id", "required":false, "type":"long"}
                ]
            }))
            .unwrap();
            // The name was reused. Pruning under the new ID must keep
            // the group even though the old maximum is below 4.
            let columns = BTreeMap::from([(
                "id".into(),
                SchemaColumn {
                    id: 7,
                    absent: Some(Absence::Null(DataType::Int64)),
                },
            )]);
            let open = |guarded: bool| {
                ParquetRows::open_with_guarded_row_groups(
                    &io,
                    "ids.parquet",
                    FileRead {
                        projection: &[],
                        deletes: RowDeletes::default(),
                        predicate: FilePredicates::new((!guarded).then_some(&predicate), None),
                        binding: None,
                        columns: (!guarded).then_some(&columns),
                        guarded: guarded.then_some(GuardedRowGroups {
                            predicate: &predicate,
                            schema: &schema,
                        }),
                        text: None,
                    },
                )
            };
            let names = 2 * size_of::<&str>();
            let ids = 2 * size_of::<Option<i64>>();
            let pruning = (2 * size_of::<bool>() + size_of::<usize>()) as u64;
            let total = front::MINIMUM_WINDOW + (names + ids) as u64 + pruning;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            for guarded in [true, false] {
                let spare = if guarded { pruning } else { 0 };
                let hold = ExecutionPermit::take(spare).unwrap();
                let byte = ExecutionPermit::take(1).unwrap();
                assert!(
                    matches!(open(guarded), Err(StorageError::MemoryBudgetExhausted(_))),
                    "group check ran one ID byte short, guarded={guarded}"
                );
                drop(byte);
                let rows = open(guarded).unwrap();
                assert_eq!(rows.row_groups_pruned, usize::from(guarded));
                drop(rows);
                drop(hold);
                assert_eq!(credit.free(), total);
            }
        })
        .join()
        .unwrap();
    }

    #[test]
    fn scoped_ids_keep_binding_and_file_error_order() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "duplicate", Some([9, 9]), None);
        write_evolution_file(dir.path(), "renamed", Some([9, 4]), None);
        let io = evolution_io(dir.path());
        let check = |file, fields: &IcebergFields| {
            let error = ParquetRows::open_with_field_ids(
                &io,
                file,
                &[],
                RowDeletes::default(),
                None,
                Some(ScopedFields {
                    fields,
                    mode: ScopedFieldMode::Evolved,
                    absent: &NO_ABSENT_FIELDS,
                }),
                None,
            )
            .unwrap_err();
            let StorageError::Decode(message) = error else {
                panic!("unexpected scoped read error: {error:?}");
            };
            message
        };
        let fields = IcebergFields::from([
            ("a".into(), (9, IcebergType::String)),
            ("b".into(), (2, IcebergType::Long)),
            ("c".into(), (9, IcebergType::Long)),
            ("d".into(), (2, IcebergType::Long)),
        ]);
        // The second occurrence of 9 precedes the second occurrence of 2.
        assert_eq!(check("duplicate", &fields), "duplicate Iceberg field ID 9");
        let wrong = IcebergFields::from([("a".into(), (9, IcebergType::String))]);
        assert!(check("duplicate", &wrong).contains("incompatible physical type"));
        let missing = IcebergFields::from([
            ("a".into(), (8, IcebergType::Long)),
            ("b".into(), (2, IcebergType::Long)),
        ]);
        // An unknown physical ID still participates in duplicate checks.
        assert_eq!(check("duplicate", &missing), "duplicate Parquet field ID 9");
        assert_eq!(
            check("renamed", &missing),
            "evolved Parquet file is missing expected field ID 2"
        );
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_scoped_ids_fund_both_lookups_until_name_resolution() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "ids", Some([9, 4]), None);
            write_evolution_file(dir.path(), "legacy", None, None);
            let io = evolution_io(dir.path());
            let fields = IcebergFields::from([
                ("renamed".into(), (9, IcebergType::Long)),
                ("optional".into(), (3, IcebergType::Long)),
                ("other".into(), (5, IcebergType::Long)),
            ]);
            let absent = BTreeSet::from([3, 5]);
            let open = |file, mode| {
                ParquetRows::open_with_field_ids(
                    &io,
                    file,
                    &[],
                    RowDeletes::default(),
                    None,
                    Some(ScopedFields {
                        fields: &fields,
                        mode,
                        absent: &absent,
                    }),
                    None,
                )
            };
            let names = 2 * size_of::<&str>();
            let scratch = 3 * size_of::<(i64, &str)>() + 2 * size_of::<(i64, usize)>();
            let total = front::MINIMUM_WINDOW + (names + scratch) as u64;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let byte = ExecutionPermit::take(1).unwrap();
            for mode in [ScopedFieldMode::Stable, ScopedFieldMode::Evolved] {
                assert!(
                    matches!(
                        open("ids", mode),
                        Err(StorageError::MemoryBudgetExhausted(_))
                    ),
                    "scoped ID lookup opened one byte short"
                );
            }
            drop(byte);
            assert_eq!(credit.free(), total);
            let rows = open("ids", ScopedFieldMode::Evolved).unwrap();
            assert_eq!(credit.free(), (names + scratch) as u64);
            drop(rows);
            // An ID-less stable file skips both lookups.
            let held = ExecutionPermit::take(
                scratch as u64 - (2 * size_of::<bool>() + size_of::<usize>()) as u64,
            )
            .unwrap();
            drop(open("legacy", ScopedFieldMode::Stable).unwrap());
            drop(held);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_logical_names_precede_field_id_checks_and_refund_on_error() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "no_ids.parquet", None, None);
            let io = evolution_io(dir.path());
            let fields = IcebergFields::from([("id".into(), (1, IcebergType::Long))]);
            let binding = ScopedFields {
                fields: &fields,
                mode: ScopedFieldMode::Evolved,
                absent: &NO_ABSENT_FIELDS,
            };
            let open = || {
                ParquetRows::open_with_field_ids(
                    &io,
                    "no_ids.parquet",
                    &[],
                    RowDeletes::default(),
                    None,
                    Some(binding),
                    None,
                )
            };

            // Two file roots even with one expected field and no outputs.
            let names = (2 * size_of::<&str>()) as u64;
            let scratch = (size_of::<(i64, &str)>() + 2 * size_of::<(i64, usize)>()) as u64;
            let total = front::MINIMUM_WINDOW + names + scratch;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            for (held_bytes, refused) in [(scratch + 1, names), (1, scratch)] {
                let held = ExecutionPermit::take(held_bytes).unwrap();
                assert!(matches!(
                    open(),
                    Err(StorageError::MemoryBudgetExhausted(message))
                        if message == format!("{refused} bytes for a Parquet buffer")
                ));
                drop(held);
                assert_eq!(credit.free(), total);
            }
            assert!(matches!(
                open(),
                Err(StorageError::Decode(message))
                    if message.contains("require Parquet root field IDs")
            ));
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_read_set_precedes_lookup_and_releases_partial_results() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "test.parquet", None, Some(("third", None)));
            let io = evolution_io(dir.path());
            let mut deletes = RowDeletes::default();
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["absent".into()],
                values: vec![CellValue::Int64(3)],
                sequence_number: 1,
            });
            let open = || {
                ParquetRows::open_with_deletes(&io, "test.parquet", &["id"], deletes.clone(), None)
            };
            // Two requested names in a three-field file. Resolving the
            // private key fails after the public field was appended.
            let slots = (2 * (size_of::<&str>() + size_of::<usize>())) as u64;
            // All three logical names stay live during lookup, including
            // the two file fields outside the projection.
            let names = (3 * size_of::<&str>()) as u64;
            let total = front::MINIMUM_WINDOW + names + slots;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(), Err(StorageError::MemoryBudgetExhausted(_))),
                "private lookup began without funding logical names and the read set"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            assert!(
                matches!(open(), Err(StorageError::Config(message)) if message.contains("absent"))
            );
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_mask_funds_omitted_leaves_only_until_reader_build() {
        use arrow::array::StructArray;

        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            let values = Arc::new(Int64Array::from(vec![42])) as ArrayRef;
            let children = (0..32)
                .map(|i| {
                    (
                        Arc::new(Field::new(format!("v{i}"), DataType::Int64, false)),
                        values.clone(),
                    )
                })
                .collect::<Vec<_>>();
            // Root 1 is leaf 32. Only that primitive is selected.
            let batch = RecordBatch::try_from_iter([
                ("omitted", Arc::new(StructArray::from(children)) as ArrayRef),
                ("id", values),
            ])
            .unwrap();
            let file = std::fs::File::create(dir.path().join("mask.parquet")).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            // Make the iterator copy larger than the two logical names
            // it replaces, so the peak still tests the mask during build.
            let groups = 5;
            for _ in 0..groups {
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
            let io = evolution_io(dir.path());
            let open = || ParquetRows::open(&io, "mask.parquet", &["id"]);
            let read_set = size_of::<&str>() + size_of::<usize>();
            let map = groups * (size_of::<Range<u64>>() + size_of::<usize>());
            let list = groups * size_of::<usize>();
            let mask = 33 * size_of::<bool>();
            let total = front::MINIMUM_WINDOW + (read_set + map + 2 * list + mask) as u64;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(), Err(StorageError::MemoryBudgetExhausted(_))),
                "partial projection opened one leaf-mask byte short"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            let mut rows = open().unwrap();
            let retained = size_of::<String>() + size_of::<usize>() + 2;
            assert_eq!(credit.free(), (read_set + mask + list - retained) as u64);
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Int64(42));
            drop(rows);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    /// `groups.parquet`: twenty rows of `id` and `val`, one row to a group.
    #[cfg(feature = "host-integration")]
    fn write_one_row_groups(dir: &std::path::Path) {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=20)) as ArrayRef,
            ),
            (
                "val",
                Arc::new(Int64Array::from_iter_values(21..=40)) as ArrayRef,
            ),
        ])
        .unwrap();
        let file = std::fs::File::create(dir.join("groups.parquet")).unwrap();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_group_indices_overlap_the_run_list_and_outlive_build() {
        assert!(helper_group_indices(usize::MAX, 1).is_err());
        assert!(helper_group_indices(2, usize::MAX).is_err());
        assert!(helper_group_indices(0, usize::MAX).is_ok());
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_one_row_groups(dir.path());
            let io = evolution_io(dir.path());
            let pred = ScanPredicate::Ge {
                field: "id".into(),
                value: 19.into(),
            };
            let names = ["id", "id", "val"];
            let open = |pred: &ScanPredicate| {
                ParquetRows::open_with_deletes(
                    &io,
                    "groups.parquet",
                    &names,
                    RowDeletes::default(),
                    Some(pred),
                )
            };
            let original = (20 * size_of::<usize>()) as u64;
            let copies = (2 * 2 * size_of::<usize>()) as u64;
            let runs = size_of::<Range<u64>>() as u64;
            let retained = (3 * (size_of::<usize>() + size_of::<String>()) + 7) as u64;
            // The map covers all groups, including those pruned later.
            let map = (40 * (size_of::<Range<u64>>() + size_of::<usize>())) as u64;
            let read_set = (2 * (size_of::<&str>() + size_of::<usize>())) as u64;
            let total = front::MINIMUM_WINDOW + original + copies + runs + map + read_set;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(&pred), Err(StorageError::MemoryBudgetExhausted(_))),
                "selected-group builder opened one byte short"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            for discard in [true, false] {
                let mut rows = open(&pred).unwrap();
                assert_eq!((rows.row_groups_total, rows.row_groups_pruned), (20, 18));
                assert_eq!(credit.free(), original + read_set - retained);
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(1), CellValue::Int64(19));
                assert_eq!(credit.free(), original + read_set - retained);
                if discard {
                    rows.discard_batches();
                } else {
                    assert!(rows.advance().unwrap());
                    assert_eq!(rows.value(2), CellValue::Int64(40));
                    assert!(!rows.advance().unwrap());
                }
                assert_eq!(credit.free(), total - retained);
                drop(rows);
                assert_eq!(credit.free(), total);
            }

            // With just one kept group the page iterators need fewer
            // bytes than the names. Pruning still needs both names when
            // it reserves the selected run.
            let last = ScanPredicate::Ge {
                field: "id".into(),
                value: 20.into(),
            };
            let logical = (2 * size_of::<&str>()) as u64;
            let held = ExecutionPermit::take(copies - logical + 1).unwrap();
            assert!(matches!(
                open(&last),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            drop(held);
            assert_eq!(credit.free(), total);
            let mut rows = open(&last).unwrap();
            assert_eq!(rows.row_groups_pruned, 19);
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Int64(20));
            drop(rows);
            assert_eq!(credit.free(), total);

            // No predicate and no projected leaves: Arrow still needs the
            // original list during build, but no page iterator retains it.
            let mask = (2 * size_of::<bool>()) as u64;
            let spare = copies + runs + map + read_set - mask - logical;
            let withheld = front::ExecutionPermit::take(spare + 1).unwrap();
            assert!(matches!(
                ParquetRows::open(&io, "groups.parquet", &[]),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            drop(withheld);
            let withheld = front::ExecutionPermit::take(spare).unwrap();
            let empty = ParquetRows::open(&io, "groups.parquet", &[]).unwrap();
            assert_eq!(credit.free(), original + mask + logical);
            drop(empty);
            drop(withheld);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn augmented_schema_shares_selected_physical_fields() {
        let dir = tempfile::tempdir().unwrap();
        let key = "old.parquet";
        write_evolution_file(dir.path(), key, Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let len = std::fs::metadata(dir.path().join(key)).unwrap().len();
        let ranged = RangedReader::new(&io, crate::cache::global(), key, len);
        let builder = ParquetRecordBatchReaderBuilder::try_new(ranged.clone()).unwrap();
        let source = builder.schema().clone();
        let columns = BTreeMap::from([(
            "extra".to_string(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Int64)),
            },
        )]);
        let rows = ParquetRows::open_projected(
            ranged,
            builder,
            FileRead {
                projection: &["extra", "val", "val"],
                deletes: RowDeletes::default(),
                predicate: FilePredicates::default(),
                binding: None,
                columns: Some(&columns),
                guarded: None,
                text: None,
            },
        )
        .unwrap();
        let schema = rows.null_schema.as_ref().unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(1).name(), "extra");
        assert!(
            Arc::ptr_eq(&schema.fields()[0], &source.fields()[1]),
            "augmented schema copied a physical field"
        );

        let mut identity = ParquetRows::open_with_field_ids(
            &io,
            key,
            &["val", "extra"],
            RowDeletes::default(),
            None,
            None,
            Some(&columns),
        )
        .unwrap();
        assert!(identity.advance_batch().unwrap());
        let current = identity.current.as_ref().unwrap();
        let slots = current.columns().as_ptr();
        let expected = current.project(&[0, 1]).unwrap();
        let output = identity.take_projected_batch().unwrap();
        drop(identity);
        assert_eq!(output, expected);
        assert_eq!(slots, output.columns().as_ptr());
        assert_eq!(output.schema().field(0).metadata()["PARQUET:field_id"], "2");
    }

    /// Five columns no file carries: one reads a default, four read NULL.
    #[cfg(feature = "host-integration")]
    fn five_absent_columns() -> BTreeMap<String, SchemaColumn> {
        let mut columns = BTreeMap::new();
        for (name, id) in [("a", 3), ("b", 4), ("c", 5), ("privé", 6), ("秘", 7)] {
            let value = if id == 3 {
                Absence::Default(DataType::Utf8, CellValue::Str("été".into()))
            } else {
                Absence::Null(DataType::Int64)
            };
            columns.insert(
                name.to_owned(),
                SchemaColumn {
                    id,
                    absent: Some(value),
                },
            );
        }
        columns
    }

    #[cfg(feature = "host-integration")]
    fn eight_private_keys() -> RowDeletes {
        let mut deletes = RowDeletes::default();
        // Eight keys share one index layout. The private field is
        // NULL in this file, so none of the keys removes a row.
        for key in 0..8 {
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["privé".into()],
                values: vec![CellValue::Int64(key)],
                sequence_number: 1,
            });
        }
        deletes
    }

    /// `private` and `first` are the bytes of the private key's layout and of
    /// its field in the augmented schema.
    #[cfg(feature = "host-integration")]
    fn private_layout_alone_is_charged_per_tuple(
        io: &StorageIo,
        deletes: &RowDeletes,
        columns: &BTreeMap<String, SchemaColumn>,
        credit: &ReadBudget,
        total: u64,
        private: usize,
        first: usize,
    ) {
        // With no outputs the one private layout needs just one
        // read-set slot, even though the file has two roots.
        let field = size_of::<arrow::datatypes::FieldRef>();
        let scratch = (2 * size_of::<&str>() + size_of::<usize>() + field) as u64;
        let retained = (private + size_of::<Absence>() + field + first) as u64;
        let available = front::MINIMUM_WINDOW + scratch + retained;
        let held = ExecutionPermit::take(total - available).unwrap();
        let empty = || {
            ParquetRows::open_with_field_ids(
                io,
                "old.parquet",
                &[],
                deletes.clone(),
                None,
                None,
                Some(columns),
            )
        };
        let byte = ExecutionPermit::take(1).unwrap();
        assert!(matches!(
            empty(),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        drop(byte);
        assert_eq!(credit.free(), available);
        let rows = empty().expect("private layout charged per tuple");
        assert_eq!(credit.free(), scratch);
        assert_eq!(rows.null_columns, 1);
        assert_eq!(rows.column_indices, [] as [usize; 0]);
        let hidden = Arc::downgrade(&rows.null_schema.as_ref().unwrap().fields()[0]);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _cursor = rows;
            std::panic::resume_unwind(Box::new(()));
        }));
        assert!(unwind.is_err());
        assert!(hidden.upgrade().is_none());
        assert_eq!(credit.free(), available);
        drop(held);
        assert_eq!(credit.free(), total);
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_missing_fields_outnumber_roots_and_keep_their_defaults() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
            let io = evolution_io(dir.path());
            let columns = five_absent_columns();
            let deletes = eight_private_keys();
            let open = || {
                // One repeated private name, a second private name and
                // a key that also appears in the projection.
                let mut mixed = deletes.clone();
                mixed.equality.push(EqDeleteMatch {
                    columns: vec!["privé".into(), "秘".into(), "b".into()],
                    values: vec![CellValue::Int64(1), CellValue::Null, CellValue::Null],
                    sequence_number: 1,
                });
                ParquetRows::open_with_field_ids(
                    &io,
                    "old.parquet",
                    &["a", "b", "a", "c"],
                    mixed,
                    None,
                    None,
                    Some(&columns),
                )
            };
            // Only the matched read set is capped at two roots. No
            // physical leaf survives projection, so there is no chunk map.
            let read_set = 2 * (size_of::<&str>() + size_of::<usize>());
            let missing = 5 * size_of::<&str>();
            let output = 4 * (size_of::<String>() + size_of::<usize>() + 1);
            let private = size_of::<equality::Layout>() + size_of::<usize>();
            let mixed = size_of::<equality::Layout>() + 3 * size_of::<usize>();
            let first = size_of::<Field>() + "privé".len();
            let second = size_of::<Field>() + "秘".len();
            let defaults = 5 * size_of::<Absence>() + "été".len();
            // Both the construction vector and the retained Arrow
            // slice have one reference per distinct missing field.
            let fields = 5 * size_of::<arrow::datatypes::FieldRef>();
            let retained = (output + private + mixed + defaults + fields + first + second) as u64;
            let scratch = (read_set + missing + fields) as u64;
            let total = front::MINIMUM_WINDOW + scratch + retained;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(), Err(StorageError::MemoryBudgetExhausted(_))),
                "private missing fields opened one byte short"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            let mut rows = open().unwrap();
            assert_eq!(credit.free(), scratch);
            assert_eq!(rows.column_indices, [0, 1, 0, 2]);
            assert_eq!(rows.null_columns, 5);
            assert_eq!(rows.eq_col_indices.len(), 2);
            assert_eq!(&*rows.eq_col_indices[0].indices, &[3]);
            assert_eq!(&*rows.eq_col_indices[1].indices, &[3, 4, 1]);
            let schema = rows.null_schema.as_ref().unwrap();
            let hidden = [3, 4].map(|i| Arc::downgrade(&schema.fields()[i]));
            // Allow the separately funded Arrow buffers during decode.
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(2), CellValue::Str("été".into()));
            rows.discard_batches();
            assert_eq!(credit.free(), total - retained);
            assert!(hidden.iter().all(|field| field.upgrade().is_some()));
            drop(rows);
            assert!(hidden.iter().all(|field| field.upgrade().is_none()));
            assert_eq!(credit.free(), total);

            private_layout_alone_is_charged_per_tuple(
                &io, &deletes, &columns, &credit, total, private, first,
            );
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_missing_names_overlap_lookup_and_refund_on_error() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
            let io = evolution_io(dir.path());
            let columns = BTreeMap::from([
                ("extra".to_owned(), SchemaColumn {id: 3, absent: Some(Absence::Null(DataType::Int64))}),
                ("renamed".to_owned(), SchemaColumn {id: 1, absent: None}),
            ]);
            let open = || ParquetRows::open_with_field_ids(
                &io, "old.parquet", &["extra", "renamed"], RowDeletes::default(),
                None, None, Some(&columns),
            );
            let names = 2 * size_of::<&str>();
            let read_set = 2 * (size_of::<&str>() + size_of::<usize>());
            let missing = 2 * size_of::<&str>();
            let ids = 2 * size_of::<Option<i64>>();
            let total = front::MINIMUM_WINDOW + (names + read_set + missing + ids) as u64;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open(), Err(StorageError::MemoryBudgetExhausted(_))),
                "lookup ran without credit for the missing names"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            assert!(matches!(open(), Err(StorageError::Config(reason)) if reason.contains("written as \"id\"")));
            assert_eq!(credit.free(), total);
        }).join().unwrap();
    }

    /// `extra`, absent from the file, reads the default 9.
    #[cfg(feature = "host-integration")]
    fn extra_reads_nine() -> BTreeMap<String, SchemaColumn> {
        BTreeMap::from([(
            "extra".to_string(),
            SchemaColumn {
                id: 4,
                absent: Some(Absence::Default(DataType::Int64, CellValue::Int64(9))),
            },
        )])
    }

    #[cfg(feature = "host-integration")]
    fn id_val_extra_fields() -> IcebergFields {
        IcebergFields::from([
            ("id".into(), (1, IcebergType::Long)),
            ("val".into(), (2, IcebergType::String)),
            ("extra".into(), (4, IcebergType::Long)),
        ])
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_roots_reuse_file_order_and_copy_only_reordered_matches() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(
                dir.path(),
                "first.parquet",
                Some([1, 2]),
                Some(("other", Some(3))),
            );
            let io = evolution_io(dir.path());
            let columns = extra_reads_nine();
            let fields = id_val_extra_fields();
            let absent = BTreeSet::from([4]);
            let scope = ScopedFields {
                fields: &fields,
                mode: ScopedFieldMode::Evolved,
                absent: &absent,
            };
            let open = |names: &[&str], minimum: i64| {
                let pred = ScanPredicate::Ge {
                    field: "id".into(),
                    value: minimum.into(),
                };
                ParquetRows::open_with_field_ids(
                    &io,
                    "first.parquet",
                    names,
                    RowDeletes::default(),
                    Some(&pred),
                    Some(scope),
                    Some(&columns),
                )
            };
            // Four outputs, three root slots, only two physical matches.
            let ordered = ["id", "extra", "val", "val"];
            let reordered = ["val", "extra", "val", "id"];
            let retained = (4 * (size_of::<String>() + size_of::<usize>()) + 13) as u64;
            let read_set = (3 * (size_of::<&str>() + size_of::<usize>())) as u64;
            let groups = (2 * size_of::<usize>()) as u64;
            let map = (2 * (size_of::<Range<u64>>() + size_of::<usize>())) as u64;
            let roots = (2 * size_of::<usize>()) as u64;
            // The absent name is temporary. Its default stays in the cursor.
            let missing = size_of::<&str>() as u64;
            let default = size_of::<Absence>() as u64;
            // One slot per physical match and absent name. The duplicate
            // output adds no slot. The two arrays overlap during conversion.
            let fields = (3 * size_of::<arrow::datatypes::FieldRef>()) as u64;
            let total = front::MINIMUM_WINDOW
                + retained
                + read_set
                + groups
                + map
                + roots
                + missing
                + default
                + 2 * fields;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));

            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(
                    open(&reordered, 1),
                    Err(StorageError::MemoryBudgetExhausted(_))
                ),
                "sorted root copy opened one byte short"
            );
            drop(held);
            assert_eq!(credit.free(), total);
            for (names, copy_bytes, indices, id_column) in [
                (ordered, 0, [0, 2, 1, 1], 0),
                (reordered, roots, [1, 2, 1, 0], 3),
            ] {
                let held = ExecutionPermit::take(roots - copy_bytes).unwrap();
                let mut rows = open(&names, 1).unwrap();
                assert_eq!(rows.column_indices, indices);
                assert_eq!(credit.free(), read_set + copy_bytes + missing + fields);
                let schema = rows.null_schema.as_ref().unwrap();
                assert_eq!(schema.field(0).name(), "id");
                assert_eq!(schema.field(1).name(), "val");
                assert_eq!(schema.field(2).name(), "extra");
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(1), CellValue::Int64(9));
                assert_eq!(rows.value(2), CellValue::Str("a".into()));
                assert_eq!(rows.value(id_column), CellValue::Int64(1));
                drop(rows);
                let mut excluded = open(&names, 4).unwrap();
                assert_eq!(
                    (excluded.row_groups_total, excluded.row_groups_pruned),
                    (1, 1)
                );
                assert!(!excluded.advance().unwrap());
                drop(excluded);
                drop(held);
                assert_eq!(credit.free(), total);
            }
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_projection_funds_private_equality_indices_until_cursor_drop() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "test.parquet", None, None);
            let io = evolution_io(dir.path());
            let mut deletes = RowDeletes::default();
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["val".into(), "id".into()],
                values: vec![CellValue::Str("a".into()), CellValue::Int64(1)],
                sequence_number: 1,
            });
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["id".into()],
                values: vec![CellValue::Int64(3)],
                sequence_number: 1,
            });
            // Empty output projection. All three index slots are private.
            let retained = (2 * size_of::<equality::Layout>() + 3 * size_of::<usize>()) as u64;
            // Both private leaves retain one group index.
            let copies = (2 * size_of::<usize>()) as u64;
            let map = (2 * (size_of::<Range<u64>>() + size_of::<usize>())) as u64;
            let read_set = (2 * (size_of::<&str>() + size_of::<usize>())) as u64;
            // Private matches are val then id, opposite file order.
            let roots = (2 * size_of::<usize>()) as u64;
            let total = front::MINIMUM_WINDOW + retained + copies + map + read_set + roots;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let open =
                || ParquetRows::open_with_deletes(&io, "test.parquet", &[], deletes.clone(), None);
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(matches!(
                open(),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            drop(held);
            assert_eq!(credit.free(), total);

            let mut rows = open().unwrap();
            assert_eq!(credit.free(), read_set + roots);
            assert_eq!(&*rows.eq_col_indices[0].indices, &[1, 0]);
            assert_eq!(&*rows.eq_col_indices[1].indices, &[0]);
            assert_eq!(rows.column_names(), &[] as &[String]);
            assert!(rows.advance().unwrap());
            assert_eq!(rows.row, 1);
            assert!(!rows.advance().unwrap());
            assert_eq!(
                credit.free(),
                front::MINIMUM_WINDOW + copies + map + read_set + roots
            );
            drop(rows);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_projection_checks_layout_and_total_overflow() {
        assert_eq!(helper_schema_bytes(usize::MAX, 0), Some(0));
        assert_eq!(helper_schema_bytes(usize::MAX, 1), None);
        assert_eq!(helper_schema_bytes(0, usize::MAX), None);
        assert_eq!(
            helper_projection_bytes(std::iter::empty(), usize::MAX, std::iter::empty()),
            None
        );
        assert_eq!(
            helper_projection_bytes(std::iter::empty(), 1, [usize::MAX].into_iter()),
            None
        );
        let large = isize::MAX as usize / size_of::<usize>();
        assert_eq!(
            helper_projection_bytes(std::iter::empty(), 2, [large; 2].into_iter()),
            None
        );
        assert_eq!(
            helper_projection_bytes(std::iter::repeat_n(0, usize::MAX), 0, std::iter::empty()),
            None
        );
        assert_eq!(
            helper_projection_bytes([usize::MAX].into_iter(), 0, std::iter::empty()),
            None
        );
        assert_eq!(
            helper_projection_bytes([isize::MAX as usize; 2].into_iter(), 0, std::iter::empty()),
            None
        );
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_projection_retains_duplicate_utf8_until_cursor_drop() {
        std::thread::spawn(|| {
            let dir = tempfile::tempdir().unwrap();
            write_evolution_file(dir.path(), "test.parquet", None, Some(("été", None)));
            let io = evolution_io(dir.path());
            let retained = (2 * (size_of::<String>() + 5 + size_of::<usize>())) as u64;
            // Duplicate outputs share one physical leaf iterator.
            let copy = size_of::<usize>() as u64;
            let map = (size_of::<Range<u64>>() + size_of::<usize>()) as u64;
            let read_set = (2 * (size_of::<&str>() + size_of::<usize>())) as u64;
            let total = front::MINIMUM_WINDOW + retained + copy + map + read_set;
            let credit = ReadBudget::for_test(total);
            front::install_helper(Some(credit.clone()));
            let open = |names: &[&str]| ParquetRows::open(&io, "test.parquet", names);
            let names = ["été", "été"];
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(matches!(
                open(&names),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            drop(held);
            assert_eq!(credit.free(), total);

            let mut rows = open(&names).unwrap();
            assert_eq!(credit.free(), read_set);
            rows.discard_batches();
            assert_eq!(rows.column_names(), names);
            assert_eq!(rows.column_indices, [0, 0]);
            assert_eq!(credit.free(), front::MINIMUM_WINDOW + copy + map + read_set);
            // The empty cursor returns its temporary mask and group list at open.
            let empty = open(&[]).unwrap();
            assert_eq!(credit.free(), copy + map + read_set);
            drop(rows);
            assert_eq!(credit.free(), retained + copy + map + read_set);
            drop(empty);
            assert_eq!(credit.free(), total);
        })
        .join()
        .unwrap();
    }

    /// `extra` through the two edge files of the ID gate: a field ID of 0
    /// is no ID (the file is read by name, as before), and of two fields
    /// spelled alike the one carrying the column's ID is the column.
    #[test]
    fn the_id_gate_takes_a_real_id_and_the_matching_of_alike_names() {
        let dir = tempfile::tempdir().unwrap();
        let write = |key: &str, third: (&str, i64), fourth: Option<(&str, i64)>| {
            let field = |name: &str, ty: DataType, id: i64| {
                Field::new(name, ty, true).with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    id.to_string(),
                )]))
            };
            let mut fields = vec![
                field("id", DataType::Int64, 1),
                field("val", DataType::Utf8, 2),
                field(third.0, DataType::Utf8, third.1),
            ];
            let mut columns: Vec<Arc<dyn arrow::array::Array>> = vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(StringArray::from(vec!["x", "y", "z"])),
            ];
            if let Some((name, id)) = fourth {
                fields.push(field(name, DataType::Utf8, id));
                columns.push(Arc::new(StringArray::from(vec!["p", "q", "r"])));
            }
            let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
            let file = std::fs::File::create(dir.path().join(key)).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        };
        write("zero.parquet", ("extra", 0), None);
        write("alike.parquet", ("extra", 3), Some(("extra", 4)));
        let io = evolution_io(dir.path());
        let schema = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 4,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        let read = |key: &str| {
            let mut rows = ParquetRows::open_with_field_ids(
                &io,
                key,
                &["id", "extra"],
                RowDeletes::default(),
                None,
                None,
                Some(&schema),
            )
            .unwrap();
            let mut seen = Vec::new();
            while rows.advance().unwrap() {
                seen.push(rows.value(1));
            }
            seen
        };
        assert_eq!(
            read("zero.parquet"),
            vec![
                CellValue::Str("x".into()),
                CellValue::Str("y".into()),
                CellValue::Str("z".into())
            ],
            "a field ID of 0 is no ID: the name decides, as before"
        );
        assert_eq!(
            read("alike.parquet"),
            vec![
                CellValue::Str("p".into()),
                CellValue::Str("q".into()),
                CellValue::Str("r".into())
            ],
            "of two fields spelled alike, the one with the column's ID is the column"
        );
    }

    /// A name the remote schema does not carry at all is served by name
    /// alone: with no schema entry there is no ID to hold the file to, and
    /// the file's field of that name is the column, as it always was.
    #[test]
    fn a_name_the_schema_does_not_carry_is_served_by_name() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(
            dir.path(),
            "reused.parquet",
            Some([1, 2]),
            Some(("extra", Some(3))),
        );
        let io = evolution_io(dir.path());
        let columns: BTreeMap<String, SchemaColumn> = BTreeMap::new();
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "reused.parquet",
            &["extra"],
            RowDeletes::default(),
            None,
            None,
            Some(&columns),
        )
        .unwrap();
        let mut seen = Vec::new();
        while rows.advance().unwrap() {
            seen.push(rows.value(0));
        }
        assert_eq!(
            seen,
            vec![
                CellValue::Str("x".into()),
                CellValue::Str("y".into()),
                CellValue::Str("z".into())
            ]
        );
    }

    pub(super) fn evolution_io(dir: &std::path::Path) -> StorageIo {
        crate::storage::test_allow_local_stores();
        StorageIo::open(
            &parse_location(&format!("file://{}", dir.display())).unwrap(),
            None,
        )
        .unwrap()
    }

    /// The columns `id` and `val`, and a third that a file may lack.
    fn id_val_and(name: &str, absent: Absence) -> BTreeMap<String, SchemaColumn> {
        BTreeMap::from([
            (
                "id".to_owned(),
                SchemaColumn {
                    id: 1,
                    absent: None,
                },
            ),
            (
                "val".to_owned(),
                SchemaColumn {
                    id: 2,
                    absent: None,
                },
            ),
            (
                name.to_owned(),
                SchemaColumn {
                    id: 3,
                    absent: Some(absent),
                },
            ),
        ])
    }

    /// Three rows of `id` and `val` under field IDs 1 and 2, with or without
    /// `grade` under 3.
    fn write_with_grade(dir: &std::path::Path, key: &str, with_grade: bool) {
        let field = |name: &str, ty: DataType, id: i64| {
            Field::new(name, ty, true).with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".to_string(),
                id.to_string(),
            )]))
        };
        let mut fields = vec![
            field("id", DataType::Int64, 1),
            field("val", DataType::Utf8, 2),
        ];
        let mut columns: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ];
        if with_grade {
            fields.push(field("grade", DataType::Int64, 3));
            columns.push(Arc::new(Int64Array::from(vec![9, 7, 9])));
        }
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let file = std::fs::File::create(dir.join(key)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// The `id`s that survive an equality delete on `grade`.
    fn survivors_of_a_grade_delete(
        io: &StorageIo,
        key: &str,
        value: CellValue,
        fields: &IcebergFields,
        absent: &BTreeSet<i64>,
        columns: Option<&BTreeMap<String, SchemaColumn>>,
    ) -> Result<Vec<i64>, StorageError> {
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["grade".into()],
            values: vec![value],
            sequence_number: 0,
        });
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            key,
            &["id", "val"],
            deletes,
            None,
            Some(ScopedFields {
                fields,
                mode: ScopedFieldMode::Evolved,
                absent,
            }),
            columns,
        )?;
        let mut seen = Vec::new();
        while rows.advance().unwrap() {
            let CellValue::Int64(id) = rows.value(0) else {
                panic!("id");
            };
            seen.push(id);
        }
        Ok(seen)
    }

    /// Module 06b, a scoped read of a table that dropped a column (spec 05
    /// §4). The plan carries the dropped field in the expected set and among
    /// the IDs a file may lack: an equality delete keyed on it resolves, by
    /// ID, in files that carry it and reads NULL where it is missing.
    /// Without it in the expected
    /// set the delete's key cannot be resolved at all.
    #[test]
    fn a_scoped_read_resolves_a_delete_key_on_a_dropped_field() {
        let dir = tempfile::tempdir().unwrap();
        write_with_grade(dir.path(), "before_drop.parquet", true);
        write_with_grade(dir.path(), "after_drop.parquet", false);
        let io = evolution_io(dir.path());
        let with_dropped: IcebergFields = BTreeMap::from([
            ("id".to_owned(), (1, IcebergType::Long)),
            ("val".to_owned(), (2, IcebergType::String)),
            ("grade".to_owned(), (3, IcebergType::Long)),
        ]);
        let snapshot_only: IcebergFields = BTreeMap::from([
            ("id".to_owned(), (1, IcebergType::Long)),
            ("val".to_owned(), (2, IcebergType::String)),
        ]);
        let dropped_absent = BTreeSet::from([3]);
        let nothing_absent = BTreeSet::new();
        let columns = id_val_and("grade", Absence::Null(DataType::Int64));
        let survivors = |key: &str,
                         value: CellValue,
                         fields: &IcebergFields,
                         absent: &BTreeSet<i64>,
                         columns: Option<&BTreeMap<String, SchemaColumn>>| {
            survivors_of_a_grade_delete(&io, key, value, fields, absent, columns)
        };

        // the file written before the drop carries the key: the delete applies
        assert_eq!(
            survivors(
                "before_drop.parquet",
                CellValue::Int64(9),
                &with_dropped,
                &dropped_absent,
                Some(&columns)
            )
            .unwrap(),
            vec![2],
            "the rows whose dropped column equalled the key are deleted"
        );
        // the file written after the drop lacks the key: it reads NULL there,
        // and this non-NULL key matches nothing
        assert_eq!(
            survivors(
                "after_drop.parquet",
                CellValue::Int64(9),
                &with_dropped,
                &dropped_absent,
                Some(&columns)
            )
            .unwrap(),
            vec![1, 2, 3],
        );
        // An applicable NULL equality key matches every missing value.
        assert_eq!(
            survivors(
                "after_drop.parquet",
                CellValue::Null,
                &with_dropped,
                &dropped_absent,
                Some(&columns)
            )
            .unwrap(),
            Vec::<i64>::new()
        );
        // without the dropped field in the expected set — the plan before
        // this slice — the key resolves nowhere
        let snapshot_columns: BTreeMap<String, SchemaColumn> = columns
            .iter()
            .filter(|(name, _)| name.as_str() != "grade")
            .map(|(name, column)| (name.clone(), column.clone()))
            .collect();
        for key in ["before_drop.parquet", "after_drop.parquet"] {
            let error = survivors(
                key,
                CellValue::Int64(9),
                &snapshot_only,
                &nothing_absent,
                Some(&snapshot_columns),
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("column \"grade\" not in parquet schema"),
                "{key}: {error}"
            );
        }
    }

    /// Opens `key` under the evolved binding of `fields`, without deletes or
    /// conditions.
    fn open_evolved(
        io: &StorageIo,
        key: &str,
        projection: &[&str],
        fields: &IcebergFields,
        absent: &AbsentFields,
        columns: Option<&BTreeMap<String, SchemaColumn>>,
    ) -> Result<ParquetRows, StorageError> {
        ParquetRows::open_with_field_ids(
            io,
            key,
            projection,
            RowDeletes::default(),
            None,
            Some(ScopedFields {
                fields,
                mode: ScopedFieldMode::Evolved,
                absent,
            }),
            columns,
        )
    }

    /// Module 06b, a scoped read of a table that evolved by adding fields.
    /// The admission names the IDs a file may lack (`ScopedFields::absent`),
    /// and only those read NULL where a file lacks them; any other missing
    /// expected ID is the refusal it was, even for COUNT.
    #[test]
    fn a_scoped_read_reads_null_only_for_the_fields_the_admission_named() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "before.parquet", Some([1, 2]), None);
        write_evolution_file(
            dir.path(),
            "after.parquet",
            Some([1, 2]),
            Some(("extra", Some(3))),
        );
        let io = evolution_io(dir.path());
        let fields: IcebergFields = BTreeMap::from([
            ("id".to_owned(), (1, IcebergType::Long)),
            ("val".to_owned(), (2, IcebergType::String)),
            ("extra".to_owned(), (3, IcebergType::String)),
        ]);
        let columns = id_val_and("extra", Absence::Null(DataType::Utf8));
        let absent = BTreeSet::from([3]);
        let projection = ["id", "val", "extra"];

        // a file written before the field was added: its rows read NULL for it
        let mut rows = open_evolved(
            &io,
            "before.parquet",
            &projection,
            &fields,
            &absent,
            Some(&columns),
        )
        .unwrap();
        for (row, (id, val)) in [(1, "a"), (2, "b"), (3, "c")].into_iter().enumerate() {
            assert!(rows.advance().unwrap(), "row {}", row + 1);
            assert_eq!(rows.value(0), CellValue::Int64(id));
            assert_eq!(rows.value(1), CellValue::Str(val.into()));
            assert_eq!(rows.value(2), CellValue::Null);
        }
        assert!(!rows.advance().unwrap(), "exhausted");

        // a file written after the field was added carries it
        let mut rows = open_evolved(
            &io,
            "after.parquet",
            &projection,
            &fields,
            &absent,
            Some(&columns),
        )
        .unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(2), CellValue::Str("x".into()));

        // COUNT over the old file is admitted
        open_evolved(&io, "before.parquet", &[], &fields, &absent, Some(&columns)).unwrap();

        // without the admission's word the same file is refused, projection
        // and COUNT alike
        for projection in [&projection[..], &[][..]] {
            let Err(error) = open_evolved(
                &io,
                "before.parquet",
                projection,
                &fields,
                &NO_ABSENT_FIELDS,
                Some(&columns),
            ) else {
                panic!("a file lacking a field the admission did not name was accepted");
            };
            assert!(
                error.to_string().contains("missing expected field ID 3"),
                "{error}"
            );
        }

        // a field the admission did not name is refused, whichever else is
        let gone: IcebergFields = BTreeMap::from([
            ("id".to_owned(), (1, IcebergType::Long)),
            ("extra".to_owned(), (3, IcebergType::String)),
            ("gone".to_owned(), (9, IcebergType::String)),
        ]);
        let Err(error) = open_evolved(
            &io,
            "before.parquet",
            &["id", "extra", "gone"],
            &gone,
            &absent,
            None,
        ) else {
            panic!("a missing field outside the admission's word was accepted");
        };
        assert!(
            error.to_string().contains("missing expected field ID 9"),
            "{error}"
        );
    }

    /// `id`, `val` and four columns that read a default where a file lacks
    /// them.
    fn defaulted_columns() -> BTreeMap<String, SchemaColumn> {
        BTreeMap::from([
            (
                "id".to_owned(),
                SchemaColumn {
                    id: 1,
                    absent: None,
                },
            ),
            (
                "val".to_owned(),
                SchemaColumn {
                    id: 2,
                    absent: None,
                },
            ),
            (
                "grade".to_owned(),
                SchemaColumn {
                    id: 3,
                    absent: Some(Absence::Default(DataType::Int64, CellValue::Int64(7))),
                },
            ),
            (
                "ok".to_owned(),
                SchemaColumn {
                    id: 4,
                    absent: Some(Absence::Default(DataType::Boolean, CellValue::Bool(true))),
                },
            ),
            (
                "ratio".to_owned(),
                SchemaColumn {
                    id: 5,
                    absent: Some(Absence::Default(DataType::Float64, CellValue::Float64(0.5))),
                },
            ),
            (
                "label".to_owned(),
                SchemaColumn {
                    id: 6,
                    absent: Some(Absence::Default(
                        DataType::Utf8,
                        CellValue::Str("none".into()),
                    )),
                },
            ),
        ])
    }

    fn int_field_with_id(name: &str, id: i64) -> Field {
        Field::new(name, DataType::Int64, true).with_metadata(std::collections::HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]))
    }

    fn a_dropped_column_of_the_name_reads_the_default(
        dir: &std::path::Path,
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // the column's name spelled in a file under ANOTHER ID belongs to a
        // dropped column: the defaulted column is absent there and reads
        // its default, never the dropped values
        write_evolution_file(
            dir,
            "old_grade.parquet",
            Some([1, 2]),
            Some(("grade", Some(9))),
        );
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            "old_grade.parquet",
            &["id", "grade"],
            RowDeletes::default(),
            None,
            None,
            Some(defaulted),
        )
        .unwrap();
        for id in [1, 2, 3] {
            assert!(rows.advance().unwrap(), "row {id}");
            assert_eq!(rows.value(0), CellValue::Int64(id));
            assert_eq!(rows.value(1), CellValue::Int64(7));
        }
        assert!(!rows.advance().unwrap(), "exhausted");
    }

    fn a_stored_value_wins_over_the_default(
        dir: &std::path::Path,
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // a stored value wins over the default, a stored NULL included
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                int_field_with_id("id", 1),
                int_field_with_id("grade", 3),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![Some(5), None, Some(6)])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join("stored_grade.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            "stored_grade.parquet",
            &["id", "grade"],
            RowDeletes::default(),
            None,
            None,
            Some(defaulted),
        )
        .unwrap();
        for (id, grade) in [(1, 5), (2, 0), (3, 6)] {
            assert!(rows.advance().unwrap(), "row {id}");
            assert_eq!(rows.value(0), CellValue::Int64(id));
            if id == 2 {
                assert_eq!(rows.value(1), CellValue::Null);
            } else {
                assert_eq!(rows.value(1), CellValue::Int64(grade));
            }
        }
        assert!(!rows.advance().unwrap(), "exhausted");
    }

    fn statistics_under_a_dropped_id_prune_nothing(
        dir: &std::path::Path,
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // the same file with numeric values under the dropped ID: its
        // statistics (9..9) are not the column's, so a predicate on the
        // column prunes nothing -- every row reads 7, and `grade = 7` and
        // `grade < 8` return them all
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                int_field_with_id("id", 1),
                int_field_with_id("grade", 9),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![9, 9, 9])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join("old_grade_int.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        for predicate in [
            ScanPredicate::Eq {
                field: "grade".into(),
                value: serde_json::json!(7),
            },
            ScanPredicate::Lt {
                field: "grade".into(),
                value: serde_json::json!(8),
            },
        ] {
            let mut rows = ParquetRows::open_with_field_ids(
                io,
                "old_grade_int.parquet",
                &["id", "grade"],
                RowDeletes::default(),
                Some(&predicate),
                None,
                Some(defaulted),
            )
            .unwrap();
            for id in [1, 2, 3] {
                assert!(rows.advance().unwrap(), "row {id} under {predicate:?}");
                assert_eq!(rows.value(0), CellValue::Int64(id));
                assert_eq!(rows.value(1), CellValue::Int64(7));
            }
            assert!(!rows.advance().unwrap(), "exhausted under {predicate:?}");
        }
    }

    fn the_columns_own_statistics_still_prune(
        dir: &std::path::Path,
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // a predicate on a column the file carries under its own ID still
        // prunes by the file's statistics, projected or not: the blanking
        // spares a field that IS the column (round 3: the first form of the
        // fix disabled pruning for every predicate-only column)
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                int_field_with_id("id", 1),
                int_field_with_id("grade", 3),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join("prunable.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let predicate = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Gt {
            field: "grade".into(),
            value: serde_json::json!(10),
        }));
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            "prunable.parquet",
            &["id"],
            RowDeletes::default(),
            Some(&predicate),
            None,
            Some(defaulted),
        )
        .unwrap();
        assert_eq!(
            rows.row_groups_pruned, 1,
            "the column's own statistics prune"
        );
        assert!(!rows.advance().unwrap(), "every row was pruned");

        // a file without field IDs is pruned by name, as it always was:
        // there is no ID to hold the field to, and the read resolves the
        // column by name too
        let plain = |name: &str| arrow::datatypes::Field::new(name, DataType::Int64, true);
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![plain("id"), plain("grade")])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join("no_ids.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            "no_ids.parquet",
            &["id"],
            RowDeletes::default(),
            Some(&predicate),
            None,
            Some(defaulted),
        )
        .unwrap();
        assert_eq!(rows.row_groups_pruned, 1, "pruned by name: no IDs here");
        assert!(!rows.advance().unwrap(), "every row was pruned");
    }

    fn an_equality_delete_meets_the_default(
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // an equality delete keyed on the column meets the default
        let remaining = |key: CellValue| {
            let mut deletes = RowDeletes::default();
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["label".into()],
                values: vec![key],
                sequence_number: 0,
            });
            let mut rows = ParquetRows::open_with_field_ids(
                io,
                "before.parquet",
                &["id"],
                deletes,
                None,
                None,
                Some(defaulted),
            )
            .unwrap();
            let mut seen = Vec::new();
            while rows.advance().unwrap() {
                let CellValue::Int64(id) = rows.value(0) else {
                    panic!("id");
                };
                seen.push(id);
            }
            seen
        };
        assert!(
            remaining(CellValue::Str("none".into())).is_empty(),
            "a key equal to the default deletes every row of the file"
        );
        assert_eq!(
            remaining(CellValue::Str("other".into())),
            vec![1, 2, 3],
            "any other key matches nothing"
        );
    }

    fn an_uncarried_default_is_an_error(
        io: &StorageIo,
        defaulted: &BTreeMap<String, SchemaColumn>,
    ) {
        // a default the reader does not carry for the column's type is an
        // error at the first batch, never a NULL column (the column map
        // refuses to build such a pair; a reader handed one invents nothing)
        let mut uncarried = defaulted.clone();
        uncarried.insert(
            "label".to_owned(),
            SchemaColumn {
                id: 6,
                absent: Some(Absence::Default(DataType::Date32, CellValue::Int64(0))),
            },
        );
        let mut rows = ParquetRows::open_with_field_ids(
            io,
            "before.parquet",
            &["label"],
            RowDeletes::default(),
            None,
            None,
            Some(&uncarried),
        )
        .unwrap();
        let Err(error) = rows.advance() else {
            panic!("a default the reader does not carry read as NULL");
        };
        assert!(
            error
                .to_string()
                .contains("a default the reader does not carry"),
            "{error}"
        );
    }

    /// Spec 05 §4 on the unscoped read path: a column the table's schema
    /// added with an initial default reads that default from a file written
    /// before the column, of every type the reader carries a default for —
    /// never NULL — and an equality delete keyed on the column meets the
    /// default in every row of such a file, as it meets a stored value.
    #[test]
    fn a_defaulted_column_added_after_a_file_reads_the_default() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "before.parquet", Some([1, 2]), None);
        write_evolution_file(
            dir.path(),
            "has_grade.parquet",
            Some([1, 2]),
            Some(("grade", Some(3))),
        );
        let io = evolution_io(dir.path());
        let defaulted = defaulted_columns();
        let projection = ["id", "val", "grade", "ok", "ratio", "label"];

        // the file written before the columns were added carries the defaults
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "before.parquet",
            &projection,
            RowDeletes::default(),
            None,
            None,
            Some(&defaulted),
        )
        .unwrap();
        for (row, (id, val)) in [(1, "a"), (2, "b"), (3, "c")].into_iter().enumerate() {
            assert!(rows.advance().unwrap(), "row {}", row + 1);
            assert_eq!(rows.value(0), CellValue::Int64(id));
            assert_eq!(rows.value(1), CellValue::Str(val.into()));
            assert_eq!(rows.value(2), CellValue::Int64(7));
            assert_eq!(rows.value(3), CellValue::Bool(true));
            assert_eq!(rows.value(4), CellValue::Float64(0.5));
            assert_eq!(rows.value(5), CellValue::Str("none".into()));
        }
        assert!(!rows.advance().unwrap(), "exhausted");

        // a file written after carries its own values
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "has_grade.parquet",
            &projection,
            RowDeletes::default(),
            None,
            None,
            Some(&defaulted),
        )
        .unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(2), CellValue::Str("x".into()));

        // COUNT is admitted
        ParquetRows::open_with_field_ids(
            &io,
            "before.parquet",
            &[],
            RowDeletes::default(),
            None,
            None,
            Some(&defaulted),
        )
        .unwrap();

        a_dropped_column_of_the_name_reads_the_default(dir.path(), &io, &defaulted);
        a_stored_value_wins_over_the_default(dir.path(), &io, &defaulted);
        statistics_under_a_dropped_id_prune_nothing(dir.path(), &io, &defaulted);
        the_columns_own_statistics_still_prune(dir.path(), &io, &defaulted);
        an_equality_delete_meets_the_default(&io, &defaulted);
        an_uncarried_default_is_an_error(&io, &defaulted);
    }

    /// Spec 05 §4: an int and a float default read through the constant
    /// column the builder makes for them — an Int32 and a Float32 column of
    /// the column's own type (the defaulted read above pins long, boolean,
    /// double and string).
    #[test]
    fn an_int_and_a_float_default_read_as_their_own_column_types() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "before.parquet", Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let defaulted: BTreeMap<String, SchemaColumn> = BTreeMap::from([
            (
                "id".to_owned(),
                SchemaColumn {
                    id: 1,
                    absent: None,
                },
            ),
            (
                "val".to_owned(),
                SchemaColumn {
                    id: 2,
                    absent: None,
                },
            ),
            (
                "count".to_owned(),
                SchemaColumn {
                    id: 3,
                    absent: Some(Absence::Default(DataType::Int32, CellValue::Int64(-3))),
                },
            ),
            (
                "rate".to_owned(),
                SchemaColumn {
                    id: 4,
                    absent: Some(Absence::Default(
                        DataType::Float32,
                        CellValue::Float64(0.25),
                    )),
                },
            ),
        ]);
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "before.parquet",
            &["id", "count", "rate"],
            RowDeletes::default(),
            None,
            None,
            Some(&defaulted),
        )
        .unwrap();
        for id in [1, 2, 3] {
            assert!(rows.advance().unwrap(), "row {id}");
            assert_eq!(rows.value(0), CellValue::Int64(id));
            assert_eq!(rows.value(1), CellValue::Int64(-3), "the int default");
            assert_eq!(rows.value(2), CellValue::Float64(0.25), "the float default");
        }
        assert!(!rows.advance().unwrap(), "exhausted");
    }

    /// Spec 05 §4: the constant-column builder carries the pairs the column
    /// map builds — a default as a column of its own type — and refuses a
    /// pair the map never hands it: an int default beyond 32 bits, a float
    /// default beyond single precision, a default of a type it does not
    /// carry. It invents no value and no NULL for those.
    #[test]
    fn a_constant_column_carries_a_carried_default_and_refuses_any_other() {
        use arrow::array::{Float32Array, Int32Array};
        let int = Absence::Default(DataType::Int32, CellValue::Int64(-3))
            .column(3)
            .unwrap();
        assert_eq!(int.data_type(), &DataType::Int32);
        assert_eq!(
            int.as_any().downcast_ref::<Int32Array>().unwrap().value(1),
            -3
        );
        let float = Absence::Default(DataType::Float32, CellValue::Float64(0.25))
            .column(3)
            .unwrap();
        assert_eq!(float.data_type(), &DataType::Float32);
        assert_eq!(
            float
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(2),
            0.25
        );
        let nulls = Absence::Null(DataType::Date32).column(3).unwrap();
        assert_eq!(nulls.data_type(), &DataType::Date32);
        assert!((0..3).all(|row| nulls.is_null(row)));
        for (absence, ty) in [
            (
                Absence::Default(DataType::Int32, CellValue::Int64(7_000_000_000)),
                "Int32",
            ),
            (
                Absence::Default(DataType::Float32, CellValue::Float64(1e39)),
                "Float32",
            ),
            (
                Absence::Default(DataType::Date32, CellValue::Int64(0)),
                "Date32",
            ),
        ] {
            let error = absence.column(3).unwrap_err().to_string();
            assert!(
                error.contains(&format!("for a column of type {ty}")),
                "{error}"
            );
        }
    }

    /// Spec 05 §4 on the unscoped read path (#224): a file written before an
    /// OPTIONAL column was added lacks it, and its rows read NULL for it —
    /// through the per-row, batch and owned readers alike. A projection of
    /// the absent column alone keeps the file's rows.
    #[test]
    fn optional_column_added_after_a_file_reads_null() {
        use arrow::array::Array as _;
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let optional = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        let open = || {
            ParquetRows::open_with_field_ids(
                &io,
                "old.parquet",
                &["id", "extra", "val"],
                RowDeletes::default(),
                None,
                None,
                Some(&optional),
            )
            .unwrap()
        };
        assert_eq!(open().column_names(), ["id", "extra", "val"]);

        let mut rows = open();
        for (i, val) in ["a", "b", "c"].into_iter().enumerate() {
            assert!(rows.advance().unwrap(), "row {i}");
            assert_eq!(
                rows.value(0),
                CellValue::Int64(i64::try_from(i).unwrap() + 1)
            );
            assert_eq!(
                rows.value(1),
                CellValue::Null,
                "the absent column reads NULL"
            );
            assert_eq!(rows.value(2), CellValue::Str(val.into()));
        }
        assert!(!rows.advance().unwrap(), "exhausted");

        let view = open().next_batch().unwrap().unwrap();
        assert_eq!(view.rows, 3);
        assert_eq!(view.live_idx, vec![0, 1, 2]);
        assert_eq!(view.cols[0].kind(), BatchKind::Int64);
        assert_eq!(
            view.cols[1].kind(),
            BatchKind::Text,
            "NULLs of the column's own type"
        );
        assert_eq!(
            view.cols[1].nulls,
            vec![1, 1, 1],
            "every row of the absent column is NULL"
        );
        assert!(view.cols[1].spans().iter().all(|span| span.len == 0));
        assert_eq!(view.cols[2].kind(), BatchKind::Text);

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("extra", DataType::Utf8, true),
            Field::new("val", DataType::Utf8, true),
        ]));
        let batch = open().next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.column(1).data_type(), &DataType::Utf8);
        assert_eq!((0..3).filter(|&r| batch.column(1).is_null(r)).count(), 3);
        let val = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(val.value(1), "b");

        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            &["extra", "extra"],
            RowDeletes::default(),
            None,
            None,
            Some(&optional),
        )
        .unwrap();
        assert_eq!(rows.column_names(), ["extra", "extra"]);
        for _ in 1..=3 {
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Null);
            assert_eq!(rows.value(1), CellValue::Null);
        }
        assert!(!rows.advance().unwrap(), "exhausted");
    }

    /// The NULL is proven, never assumed: without the table's optional
    /// columns, for a column the schema does not list, or against a file
    /// without field IDs (added later and renamed are indistinguishable by
    /// name) the absent column stays the schema-drift error, and a rename
    /// this path cannot resolve names the spelling it found.
    #[test]
    fn absent_column_without_proof_stays_an_error() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
        write_evolution_file(dir.path(), "idless.parquet", None, None);
        write_evolution_file(
            dir.path(),
            "renamed.parquet",
            Some([1, 2]),
            Some(("extra_old", Some(3))),
        );
        let io = evolution_io(dir.path());
        let optional = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        let none: BTreeMap<String, SchemaColumn> = BTreeMap::new();
        let required = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: None,
            },
        )]);
        for (key, optional, why) in [
            ("old.parquet", None, "no schema-evolution context"),
            (
                "old.parquet",
                Some(&none),
                "a name the schema does not have",
            ),
            (
                "old.parquet",
                Some(&required),
                "a required column, or one whose default this reader does not carry",
            ),
            (
                "idless.parquet",
                Some(&optional),
                "a file without field IDs",
            ),
        ] {
            let Err(error) = ParquetRows::open_with_field_ids(
                &io,
                key,
                &["id", "extra"],
                RowDeletes::default(),
                None,
                None,
                optional,
            ) else {
                panic!("{why}: an unproven absent column opened");
            };
            assert!(
                error
                    .to_string()
                    .contains("column \"extra\" not in parquet schema"),
                "{why}: {error}"
            );
        }
        let Err(error) = ParquetRows::open_with_field_ids(
            &io,
            "renamed.parquet",
            &["extra"],
            RowDeletes::default(),
            None,
            None,
            Some(&optional),
        ) else {
            panic!("a renamed column read as NULL");
        };
        assert!(
            error.to_string().contains("written as \"extra_old\""),
            "{error}"
        );
    }

    /// A column IS its field ID (the format's column-projection rule): on an
    /// ID-bearing file a field found by name must carry the column's ID. A
    /// name reused after a drop — the file's `extra` is the dropped ID 3,
    /// the schema's `extra` is the new ID 7 — never serves the dropped
    /// column's values as the new one: the new column is absent here and
    /// reads NULL, or is refused when the schema does not let a file lack
    /// it. A matching ID reads the column.
    #[test]
    fn a_dropped_columns_name_does_not_stand_for_the_new_column() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(
            dir.path(),
            "reused.parquet",
            Some([1, 2]),
            Some(("extra", Some(3))),
        );
        let io = evolution_io(dir.path());
        let values = |schema: &BTreeMap<String, SchemaColumn>| {
            let mut rows = ParquetRows::open_with_field_ids(
                &io,
                "reused.parquet",
                &["id", "extra"],
                RowDeletes::default(),
                None,
                None,
                Some(schema),
            )
            .unwrap();
            let mut seen = Vec::new();
            while rows.advance().unwrap() {
                seen.push(rows.value(1));
            }
            seen
        };
        let mut reused = BTreeMap::new();
        reused.insert(
            "extra".to_owned(),
            SchemaColumn {
                id: 7,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        );
        assert_eq!(
            values(&reused),
            vec![CellValue::Null; 3],
            "the dropped column's values are not the new column's"
        );
        let mut required = BTreeMap::new();
        required.insert(
            "extra".to_owned(),
            SchemaColumn {
                id: 7,
                absent: None,
            },
        );
        let Err(error) = ParquetRows::open_with_field_ids(
            &io,
            "reused.parquet",
            &["extra"],
            RowDeletes::default(),
            None,
            None,
            Some(&required),
        ) else {
            panic!("a dropped column's values served a required column");
        };
        assert!(
            error
                .to_string()
                .contains("written in this file under field ID 3"),
            "{error}"
        );
        let same = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        assert_eq!(
            values(&same),
            vec![
                CellValue::Str("x".into()),
                CellValue::Str("y".into()),
                CellValue::Str("z".into())
            ],
            "a matching ID is the column"
        );
    }

    /// The owned reader owns a narrow set of types and refuses the rest
    /// whether the column is present or absent: an absent column of a type
    /// it cannot own fails cleanly, it does not panic.
    #[test]
    fn owned_reader_refuses_an_absent_column_it_cannot_own() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("d", DataType::Float64, true),
        ]));
        let columns = BTreeMap::from([(
            "d".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Float64)),
            },
        )]);
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            &["id", "d"],
            RowDeletes::default(),
            None,
            None,
            Some(&columns),
        )
        .unwrap();
        let Err(error) = rows.next_visible_batch(&schema) else {
            panic!("the owned reader took a column of a type it cannot own");
        };
        assert!(
            error.to_string().contains("cannot be returned as owned"),
            "{error}"
        );
    }

    /// An equality delete keyed on a column this file lacks meets NULL in
    /// every row (the Iceberg projection rule): a key value matches none of
    /// them, a NULL key — `col IS NULL` — matches all; without the proof
    /// the key stays an error rather than a silent skip.
    #[test]
    fn equality_delete_on_an_absent_optional_column_reads_null() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let optional = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        let surviving_ids =
            |value: CellValue, optional: Option<&BTreeMap<String, SchemaColumn>>| {
                let mut deletes = RowDeletes::default();
                deletes.equality.push(EqDeleteMatch {
                    columns: vec!["extra".into()],
                    values: vec![value],
                    sequence_number: 0,
                });
                let mut rows = ParquetRows::open_with_field_ids(
                    &io,
                    "old.parquet",
                    &["id"],
                    deletes,
                    None,
                    None,
                    optional,
                )
                .unwrap();
                let mut seen = Vec::new();
                while rows.advance().unwrap() {
                    let CellValue::Int64(id) = rows.value(0) else {
                        panic!("id");
                    };
                    seen.push(id);
                }
                seen
            };
        assert_eq!(
            surviving_ids(CellValue::Str("x".into()), Some(&optional)),
            vec![1, 2, 3],
            "a value matches no NULL"
        );
        assert!(
            surviving_ids(CellValue::Null, Some(&optional)).is_empty(),
            "a NULL key deletes every row of the file"
        );
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["extra".into()],
            values: vec![CellValue::Str("x".into())],
            sequence_number: 0,
        });
        let Err(error) = ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            &["id"],
            deletes,
            None,
            None,
            None,
        ) else {
            panic!("an equality key the file lacks opened without proof");
        };
        assert!(
            error
                .to_string()
                .contains("column \"extra\" not in parquet schema"),
            "{error}"
        );
    }

    /// A pushed predicate on the absent column meets an all-NULL column it
    /// cannot compare: every row stays for the host's own re-check
    /// (never-trust law).
    #[test]
    fn predicate_on_an_absent_optional_column_keeps_rows() {
        let dir = tempfile::tempdir().unwrap();
        write_evolution_file(dir.path(), "old.parquet", Some([1, 2]), None);
        let io = evolution_io(dir.path());
        let optional = BTreeMap::from([(
            "extra".to_owned(),
            SchemaColumn {
                id: 3,
                absent: Some(Absence::Null(DataType::Utf8)),
            },
        )]);
        let predicate = ScanPredicate::Eq {
            field: "extra".into(),
            value: serde_json::json!("x"),
        };
        let mut rows = ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            &["id", "extra"],
            RowDeletes::default(),
            Some(&predicate),
            None,
            Some(&optional),
        )
        .unwrap();
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(view.live_idx, vec![0, 1, 2]);

        // So do the rows of a batch that the host will own.
        let mut owned = ParquetRows::open_with_field_ids(
            &io,
            "old.parquet",
            &["id", "extra"],
            RowDeletes::default(),
            Some(&predicate),
            None,
            Some(&optional),
        )
        .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("extra", DataType::Utf8, true),
        ]));
        let batch = owned.next_visible_batch(&schema).unwrap().unwrap();
        assert_eq!((batch.num_rows(), batch.column(1).null_count()), (3, 3));
    }

    /// TDD anchor (M1 slice 10): projected rows over object storage with
    /// NULL handling — the executor's per-task read path.
    #[test]
    fn reads_projected_rows_with_nulls() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        write_fixture(dir.path(), "a.parquet");
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut rows = ParquetRows::open(&io, "a.parquet", &["id", "name", "at"]).unwrap();
        assert_eq!(rows.column_names(), ["id", "name", "at"]);

        assert!(rows.advance().unwrap(), "row 0");
        assert_eq!(rows.value(0), CellValue::Int64(1));
        assert_eq!(rows.value(1), CellValue::Str("alpha".into()));
        assert_eq!(
            rows.value(2),
            CellValue::TimestampMicros(1_700_000_000_000_000),
            "timestamp micros decode (slice 12 regression)"
        );

        assert!(rows.advance().unwrap(), "row 1");
        assert_eq!(rows.value(0), CellValue::Int64(2));
        assert_eq!(rows.value(1), CellValue::Null);
        assert_eq!(rows.value(2), CellValue::Null);

        assert!(rows.advance().unwrap(), "row 2");
        assert_eq!(rows.value(0), CellValue::Int64(3));
        assert_eq!(rows.value(1), CellValue::Str("gamma".into()));
        assert_eq!(
            rows.value(2),
            CellValue::TimestampMicros(1_700_000_100_000_000)
        );
        assert_eq!(
            format_timestamp_micros(1_700_000_000_000_000),
            "2023-11-14 22:13:20.000000+00"
        );

        assert!(!rows.advance().unwrap(), "exhausted");
    }

    #[test]
    fn decimal_batch_mask_excludes_all_storage_roots() {
        let hint = ScanPredicate::NotNull { field: "id".into() };
        let roots = FilePredicates::new(Some(&hint), Some(&hint))
            .with_decimal_batch_mask(Some(&hint))
            .with_guarded(Some(&hint));
        assert!(roots.iter().next().is_none());
        assert!(RowFilter::compile_all(roots, &["id"]).is_empty());
    }

    #[test]
    fn stable_full_schema_projection_checks_omitted_fields() {
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        write_evolution_file(dir.path(), "with-ids.parquet", Some([1, 2]), None);
        write_evolution_file(dir.path(), "without-ids.parquet", None, None);

        for key in ["with-ids.parquet", "without-ids.parquet"] {
            for (name, id, ty, failure) in [
                ("val", 2, IcebergType::String, None),
                (
                    "absent",
                    3,
                    IcebergType::String,
                    Some("not in parquet schema"),
                ),
                (
                    "val",
                    2,
                    IcebergType::Long,
                    Some("incompatible physical type"),
                ),
            ] {
                let expected = IcebergFields::from([
                    ("id".into(), (1, IcebergType::Long)),
                    (name.into(), (id, ty)),
                ]);
                let result = ParquetRows::open_with_field_ids(
                    &io,
                    key,
                    &["id"],
                    RowDeletes::default(),
                    None,
                    Some(ScopedFields {
                        fields: &expected,
                        mode: ScopedFieldMode::StableFullSchema,
                        absent: &NO_ABSENT_FIELDS,
                    }),
                    None,
                );
                match (result, failure) {
                    (Ok(mut rows), None) => {
                        assert!(rows.advance().unwrap());
                        assert_eq!(rows.value(0), CellValue::Int64(1));
                    }
                    (Err(error), Some(message)) => {
                        assert!(error.to_string().contains(message), "{key}: {error}");
                    }
                    _ => panic!("{key}: unexpected result for {name}"),
                }
            }
        }
    }

    #[test]
    fn evolved_count_refuses_unproven_physical_fields() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let expected = IcebergFields::from([("id".to_owned(), (1, IcebergType::Long))]);
        let binding = Some(ScopedFields {
            fields: &expected,
            mode: ScopedFieldMode::Evolved,
            absent: &crate::parquet::NO_ABSENT_FIELDS,
        });

        for (field_id, why) in [
            (None, "require Parquet root field IDs"),
            (Some(2_i32), "missing expected field ID 1"),
            (Some(1), "incompatible physical type Int32 for Iceberg Long"),
        ] {
            let mut field = Field::new("id", DataType::Int32, true);
            if let Some(id) = field_id {
                field = field.with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".into(),
                    id.to_string(),
                )]));
            }
            let batch = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![field])),
                vec![Arc::new(arrow::array::Int32Array::from(vec![3]))],
            )
            .unwrap();
            let name = format!("{field_id:?}.parquet");
            let file = std::fs::File::create(dir.path().join(&name)).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let Err(error) = ParquetRows::open_with_field_ids(
                &io,
                &name,
                &[],
                RowDeletes::default(),
                None,
                binding,
                None,
            ) else {
                panic!("empty projection accepted an unproven schema: {field_id:?}");
            };
            assert!(error.to_string().contains(why), "{error:?}");
        }
    }

    /// Projection: only the named columns come back, in the requested order.
    #[test]
    fn projection_selects_and_orders_columns() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        write_fixture(dir.path(), "a.parquet");
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut rows = ParquetRows::open(&io, "a.parquet", &["name", "id"]).unwrap();
        assert_eq!(rows.column_names(), ["name", "id"]);
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("alpha".into()));
        assert_eq!(rows.value(1), CellValue::Int64(1));
    }

    /// Unknown projection columns are a clean config error (doc 03 §5:
    /// schema drift surfaces with a diff, not a crash).
    #[test]
    fn unknown_projection_column_errors() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        write_fixture(dir.path(), "a.parquet");
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let err = ParquetRows::open(&io, "a.parquet", &["nope"]).unwrap_err();
        assert!(matches!(err, StorageError::Config(_)), "{err}");
    }

    /// Write an N-row single-column (id long) parquet fixture; returns the
    /// values written. Slice 20 delete tests.
    fn write_ids(dir: &std::path::Path, name: &str, ids: &[i64]) -> String {
        let schema = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int64Array::from(ids.to_vec()))],
        )
        .unwrap();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ids.to_vec()
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }

    /// TDD anchor (M1 slice 20): position deletes skip exact absolute row
    /// positions (v2 (`file_path`, pos) delete files).
    #[test]
    fn position_deletes_skip_rows() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        write_ids(dir.path(), "a.parquet", &[1, 2, 3, 4, 5]);
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut deletes = RowDeletes::default();
        deletes.positions.insert(1); // id=2
        deletes.positions.insert(4); // id=5

        let mut rows =
            ParquetRows::open_with_deletes(&io, "a.parquet", &["id"], deletes, None).unwrap();
        let mut seen = Vec::new();
        while rows.advance().unwrap() {
            match rows.value(0) {
                CellValue::Int64(v) => seen.push(v),
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(seen, vec![1, 3, 4]);
    }

    /// TDD anchor (M1 slice 20): equality deletes drop rows matching any
    /// delete tuple on the listed columns; the eq column may be outside the
    /// projection (it is read internally, not exposed).
    #[test]
    fn equality_deletes_drop_matching_rows() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        // data: id 1..=5 with a name column
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
            ],
        )
        .unwrap();
        let path = dir.path().join("data.parquet");
        let f = std::fs::File::create(&path).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        // eq delete: any row with id == 3 dies
        let mut deletes = RowDeletes::default();
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["id".into()],
            values: vec![CellValue::Int64(3)],
            sequence_number: 1,
        });

        // A large set of misses should bind this hidden field only once.
        for key in 10..110 {
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["id".into()],
                values: vec![CellValue::Int64(key)],
                sequence_number: 2,
            });
        }

        // project name only: the eq column (id) is read internally
        let mut rows =
            ParquetRows::open_with_deletes(&io, "data.parquet", &["name"], deletes, None).unwrap();
        assert_eq!(rows.eq_col_indices.len(), 1);
        let mut seen = Vec::new();
        while rows.advance().unwrap() {
            match rows.value(0) {
                CellValue::Str(v) => seen.push(v),
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(seen, vec!["a", "b", "d", "e"]);
    }

    #[test]
    fn decimal_rendering_uses_one_exact_allocation_even_at_extremes() {
        for (v, scale, expected) in [
            (0, 2, "0.00"),
            (-1, 5, "-0.00001"),
            (12345, 2, "123.45"),
            (-500, 2, "-5.00"),
            (7, -1, "7"),
            (i128::MIN, 0, "-170141183460469231731687303715884105728"),
            (i128::MAX, 38, "1.70141183460469231731687303715884105727"),
        ] {
            let text = super::format_decimal128(v, scale);
            assert_eq!(text, expected);
            assert_eq!(text.capacity(), expected.len());
        }
    }

    /// TDD anchor (M1 slice 21, conformance gate): decimal128 columns
    /// decode to their canonical decimal TEXT (numeric_in-compatible) —
    /// previously Null.
    #[test]
    fn decodes_decimal128_to_canonical_text() {
        use arrow::array::Decimal128Array;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = ArrowSchema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(12, 2),
            true,
        )]);
        let arr: Decimal128Array = vec![Some(12345i128), Some(-500i128), None]
            .into_iter()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(12, 2)
            .unwrap();
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(arr)]).unwrap();
        let f = std::fs::File::create(dir.path().join("d.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut rows = ParquetRows::open(&io, "d.parquet", &["amount"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("123.45".into()));
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("-5.00".into()));
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Null);
        assert!(!rows.advance().unwrap());
    }

    /// TDD anchor (M1 slice 21, conformance gate): uuid columns (parquet
    /// FLBA(16) with the UUID logical type) decode to the canonical
    /// hyphenated lowercase form — previously Null.
    #[test]
    fn decodes_uuid_to_canonical_text() {
        use arrow::array::FixedSizeBinaryArray;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = ArrowSchema::new(vec![Field::new("uid", DataType::FixedSizeBinary(16), true)]);
        let b = FixedSizeBinaryArray::try_from(vec![
            Some(
                {
                    let mut v = vec![0u8; 16];
                    v[6] = 0x12;
                    v
                }
                .as_slice(),
            ),
            None,
        ])
        .unwrap();
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(b)]).unwrap();
        let f = std::fs::File::create(dir.path().join("u.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut rows = ParquetRows::open(&io, "u.parquet", &["uid"]).unwrap();
        assert!(rows.advance().unwrap());
        // 16 zero bytes with 0x12 at offset 6 -> group3 = 1200
        assert_eq!(
            rows.value(0),
            CellValue::Str("00000000-0000-1200-0000-000000000000".into())
        );
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Null);
        assert!(!rows.advance().unwrap());
    }

    #[test]
    fn row_group_pruning_preserves_position_deletes() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("grp", DataType::Utf8, false),
        ]));
        let file = std::fs::File::create(dir.path().join("rgd.parquet")).unwrap();
        let mut w = ArrowWriter::try_new(
            file,
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(50))
                    .build(),
            ),
        )
        .unwrap();
        let ids: Vec<i64> = (1..=100).collect();
        let grps: Vec<String> = ids.iter().map(|i| format!("g{}", (i - 1) / 50)).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(grps.clone())),
            ],
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = StorageIo::open(
            &crate::storage::Location::Local {
                root: dir.path().to_str().unwrap().to_string(),
            },
            None,
        )
        .unwrap();
        let ge60 = ScanPredicate::Ge {
            field: "id".into(),
            value: serde_json::json!(60),
        };

        // Position 65 deletes id 66 in the retained group. Position 15
        // belongs to the skipped group and must never alias that same id.
        for position in [65, 15] {
            let deletes = RowDeletes {
                positions: [position].into(),
                ..RowDeletes::default()
            };
            let mut rows =
                ParquetRows::open_with_deletes(&io, "rgd.parquet", &["id"], deletes, Some(&ge60))
                    .unwrap();
            assert_eq!((rows.row_groups_total, rows.row_groups_pruned), (2, 1));
            let mut got = Vec::new();
            while let Some(batch) = rows.next_batch().unwrap() {
                for row in batch.live_idx {
                    got.push((
                        batch.start_abs + u64::from(row),
                        batch.cols[0].i64s()[row as usize],
                    ));
                }
            }
            let expected: Vec<_> = (59..100)
                .filter(|i| *i != position)
                .map(|i| (i, i64::try_from(i).unwrap() + 1))
                .collect();
            assert_eq!(got, expected);
        }
    }

    /// A struct with one physical leaf can have the same number of
    /// top-level fields and leaf chunks as a flat file.
    #[test]
    fn single_leaf_struct_stays_on_full_row_group_coverage() {
        use arrow::array::{ArrayRef, Int64Array, StructArray};
        use arrow::datatypes::{DataType, Field};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let id: ArrayRef = Arc::new(Int64Array::from(vec![0, 1, 2, 3]));
        let nested = StructArray::from(vec![(
            Arc::new(Field::new("inner", DataType::Int64, false)),
            id.clone(),
        )]);
        let batch =
            RecordBatch::try_from_iter([("id", id), ("s", Arc::new(nested) as ArrayRef)]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = std::fs::File::create(dir.path().join("nested.parquet")).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        crate::storage::test_allow_local_stores();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let pred = ScanPredicate::Ge {
            field: "id".into(),
            value: 2.into(),
        };
        let deletes = RowDeletes {
            positions: [2].into(),
            ..RowDeletes::default()
        };
        let mut rows =
            ParquetRows::open_with_deletes(&io, "nested.parquet", &["id"], deletes, Some(&pred))
                .unwrap();
        assert_eq!((rows.row_groups_total, rows.row_groups_pruned), (2, 0));
        let mut got = Vec::new();
        while let Some(batch) = rows.next_batch().unwrap() {
            for row in batch.live_idx {
                got.push((
                    batch.start_abs + u64::from(row),
                    batch.cols[0].i64s()[row as usize],
                ));
            }
        }
        assert_eq!(got, [(3, 3)]);
    }

    #[test]
    fn floating_predicates_leave_rows_for_postgres() {
        use arrow::array::{Float32Array, Float64Array};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as _),
            (
                "single",
                Arc::new(Float32Array::from(vec![
                    Some(f32::NAN),
                    Some(0.0),
                    Some(2.0),
                    None,
                ])) as _,
            ),
            (
                "double",
                Arc::new(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(0.0),
                    Some(2.0),
                    None,
                ])) as _,
            ),
        ])
        .unwrap();
        let file = std::fs::File::create(dir.path().join("floats.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(
            file,
            batch.schema(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2))
                    .build(),
            ),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        for field in ["single", "double"] {
            for value in [serde_json::json!(1), serde_json::json!(1.5)] {
                let predicate = ScanPredicate::Gt {
                    field: field.into(),
                    value,
                };
                let mut rows = ParquetRows::open_with_deletes(
                    &io,
                    "floats.parquet",
                    &["id", field],
                    RowDeletes::default(),
                    Some(&predicate),
                )
                .unwrap();
                assert_eq!(rows.row_groups_pruned, 0, "{predicate:?}");
                let mut got = Vec::new();
                while let Some(batch) = rows.next_batch().unwrap() {
                    got.extend(
                        batch
                            .live_idx
                            .iter()
                            .map(|&index| batch.cols[0].i64s()[index as usize]),
                    );
                }
                assert_eq!(got, [1, 2, 3, 4], "{predicate:?}");
            }
        }
    }

    #[test]
    fn floating_literals_do_not_compile_lossy_integer_filters() {
        let predicate = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(9_007_199_254_740_992.0),
        };
        assert!(RowFilter::compile(&predicate, &["id"]).is_empty());
    }

    /// 2a (spec 15 §6.3a / doc 06 §1 step 5): row-group stats pruning.
    /// Two row groups (ids 1..=100, writer `max_row_group_size` = 50): a
    /// predicate provably empty for group 1 (id >= 60) must skip it —
    /// `rows_open` returns only group 2's ids and reports 1 pruned group.
    /// A predicate every group could match reports 0.
    #[test]
    fn inverted_row_group_bounds_cannot_exclude_rows() {
        for op in ["eq", "lt", "le", "gt", "ge"] {
            assert_eq!(
                rg_interval_satisfies(op, &RgVal::I(20), &RgVal::I(30), &RgVal::I(10)),
                None
            );
        }
    }

    #[test]
    fn row_group_text_comparisons_borrow_the_literal_and_exact_bounds() {
        use parquet::basic::{ConvertedType, Type as Physical};
        use parquet::file::statistics::{Statistics, ValueStatistics};
        use parquet::schema::types::{SchemaDescriptor, Type};

        let field = Type::primitive_type_builder("city", Physical::BYTE_ARRAY)
            .with_converted_type(ConvertedType::UTF8)
            .build()
            .unwrap();
        let root = Type::group_type_builder("schema").with_fields(vec![Arc::new(field)]);
        let schema = SchemaDescriptor::new(Arc::new(root.build().unwrap()));
        let chunk = |exact| {
            let stats =
                ValueStatistics::new(Some("Å".into()), Some("Århus".into()), None, Some(0), false)
                    .with_max_is_exact(exact);
            ColumnChunkMetaData::builder(schema.column(0))
                .set_statistics(Statistics::ByteArray(stats))
                .build()
                .unwrap()
        };
        let column = chunk(true);
        let literal = serde_json::json!("År");
        let Some(RgVal::S(value)) = rg_json_val(&literal) else {
            panic!("expected text literal");
        };
        let Some((RgVal::S(lo), RgVal::S(hi))) = rg_bounds(&column) else {
            panic!("expected exact text bounds");
        };
        let stats = column.statistics().unwrap();
        assert_eq!(
            (value.as_ptr(), lo.as_ptr(), hi.as_ptr()),
            (
                literal.as_str().unwrap().as_ptr(),
                stats.min_bytes_opt().unwrap().as_ptr(),
                stats.max_bytes_opt().unwrap().as_ptr()
            )
        );
        assert_eq!(rg_leaf_truth("eq", &literal, Some(&column)), RgTruth::Match);
        let above = serde_json::json!("Århus!");
        assert_eq!(rg_leaf_truth("ge", &above, Some(&column)), RgTruth::NoMatch);
        assert_eq!(
            rg_leaf_truth("ge", &above, Some(&chunk(false))),
            RgTruth::Unknown
        );
    }

    /// One row group of two rows in every type a constant is compared with.
    fn a_group_of_each_compared_type() -> RecordBatch {
        use arrow::array::{
            ArrayRef, BinaryArray, Decimal128Array, FixedSizeBinaryArray, Int64Array, StringArray,
        };

        let decimal = |precision| {
            Arc::new(
                Decimal128Array::from(vec![250, 1000])
                    .with_precision_and_scale(precision, 2)
                    .unwrap(),
            ) as ArrayRef
        };
        RecordBatch::try_from_iter([
            (
                "text",
                Arc::new(StringArray::from(vec!["b", "c"])) as ArrayRef,
            ),
            ("binary", Arc::new(BinaryArray::from(vec![&b"b"[..], b"c"]))),
            (
                "uuid",
                Arc::new(
                    FixedSizeBinaryArray::try_from_iter([[1u8; 16], [2; 16]].into_iter()).unwrap(),
                ),
            ),
            ("wide", decimal(30)),
            ("long", decimal(15)),
            ("short", decimal(9)),
            ("number", Arc::new(Int64Array::from(vec![250, 1000]))),
            (
                "plain",
                Arc::new(arrow::array::Int32Array::from(vec![250, 1000])),
            ),
            (
                "clock",
                Arc::new(arrow::array::Time32MillisecondArray::from(vec![250, 1000])),
            ),
            (
                "day",
                Arc::new(arrow::array::Date32Array::from(vec![250, 1000])),
            ),
            (
                "milli",
                Arc::new(arrow::array::TimestampMillisecondArray::from(vec![
                    250, 1000,
                ])) as ArrayRef,
            ),
            (
                "micro",
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
                    250, 1000,
                ])) as ArrayRef,
            ),
            (
                "nano",
                Arc::new(arrow::array::TimestampNanosecondArray::from(vec![
                    250, 1000,
                ])) as ArrayRef,
            ),
            // What the host makes of these lies below zero.
            (
                "cold",
                Arc::new(arrow::array::TimestampNanosecondArray::from(vec![
                    -1999, -999,
                ])) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    /// `truth` answers for the group of [`a_group_of_each_compared_type`].
    fn decimal_constants_speak_to_decimal_columns(
        truth: &impl Fn(&str, &'static str, serde_json::Value) -> RgTruth,
    ) {
        let (yes, no) = (RgTruth::Match, RgTruth::NoMatch);
        // A decimal constant speaks to a decimal column in any of the three
        // shapes it is stored in, counted on the column's scale. The group
        // holds 2.50 and 10.00.
        let decimal = |text: &str| serde_json::json!({ "decimal": text });
        for field in ["short", "long", "wide"] {
            assert_eq!(truth(field, "eq", decimal("2.50")), yes, "{field}");
            assert_eq!(truth(field, "eq", decimal("2.5")), yes, "{field}");
            assert_eq!(truth(field, "eq", decimal("2.5000")), yes, "{field}");
            assert_eq!(truth(field, "lt", decimal("2.5")), no, "{field}");
            assert_eq!(truth(field, "le", decimal("2.5")), yes, "{field}");
            assert_eq!(truth(field, "gt", decimal("9.99")), yes, "{field}");
            assert_eq!(truth(field, "ge", decimal("10.01")), no, "{field}");
            assert_eq!(truth(field, "eq", decimal("-1")), no, "{field}");
            // Finer than the column counts, or declared at another scale.
            assert_eq!(
                truth(field, "eq", decimal("2.501")),
                RgTruth::Unknown,
                "{field}"
            );
            let declared = serde_json::json!({ "decimal": "2.50", "column_scale": 2 });
            assert_eq!(truth(field, "eq", declared), yes, "{field}");
            let elsewhere = serde_json::json!({ "decimal": "2.50", "column_scale": 4 });
            assert_eq!(truth(field, "eq", elsewhere), RgTruth::Unknown, "{field}");
        }
        for field in ["number", "plain", "clock", "day", "text", "milli", "micro"] {
            assert_eq!(
                truth(field, "eq", decimal("5")),
                RgTruth::Unknown,
                "{field}"
            );
        }
    }

    /// A host may declare another type than the file's: `text` over a decimal,
    /// binary or uuid field reads the rendered value, whose order is not the
    /// order of the stored bytes. Only text statistics speak for text, and a
    /// decimal's only for a decimal constant.
    #[test]
    fn statistics_speak_only_for_values_the_host_compares() {
        use parquet::arrow::ArrowWriter;
        use parquet::file::reader::FileReader;

        let batch = a_group_of_each_compared_type();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let reader =
            parquet::file::reader::SerializedFileReader::new(bytes::Bytes::from(file)).unwrap();
        let group = reader.metadata().row_group(0);
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let truth =
            |field: &str, op, value| rg_leaf_truth(op, &value, rg_column(field, group, &names));

        for field in ["binary", "uuid", "wide", "long", "short"] {
            for op in ["eq", "lt", "le", "gt", "ge"] {
                for value in [serde_json::json!("a"), serde_json::json!("z")] {
                    assert_eq!(truth(field, op, value), RgTruth::Unknown, "{field} {op}");
                }
                for value in [serde_json::json!(5), serde_json::json!(5000)] {
                    assert_eq!(truth(field, op, value), RgTruth::Unknown, "{field} {op}");
                }
                let moment = serde_json::json!({ "timestamp": 5 });
                assert_eq!(truth(field, op, moment), RgTruth::Unknown, "{field} {op}");
            }
        }
        // A date constant speaks to a date column only.
        let day = |days: i32| serde_json::json!({ "date": days });
        assert_eq!(truth("day", "lt", day(250)), RgTruth::NoMatch);
        assert_eq!(truth("day", "le", day(250)), RgTruth::Match);
        assert_eq!(truth("day", "gt", day(1000)), RgTruth::NoMatch);
        for field in ["number", "plain", "clock", "text"] {
            assert_eq!(truth(field, "eq", day(5)), RgTruth::Unknown, "{field}");
        }
        // A timestamp constant speaks, in microseconds, to a column the file
        // stores as a timestamp, in whichever unit it counts.
        let stamp = |micros: i64| serde_json::json!({ "timestamp": micros });
        let (yes, no) = (RgTruth::Match, RgTruth::NoMatch);
        assert_eq!(truth("milli", "lt", stamp(250_000)), no);
        assert_eq!(truth("milli", "eq", stamp(1_000_000)), yes);
        assert_eq!(truth("milli", "gt", stamp(1_000_000)), no);
        assert_eq!(truth("micro", "eq", stamp(250)), yes);
        assert_eq!(truth("micro", "lt", stamp(1000)), yes);
        assert_eq!(truth("micro", "ge", stamp(1001)), no);
        // The host cuts nanoseconds toward zero, so `nano` holds 0 and 1.
        assert_eq!(truth("nano", "eq", stamp(0)), yes);
        assert_eq!(truth("nano", "eq", stamp(1)), yes);
        assert_eq!(truth("nano", "lt", stamp(0)), no);
        assert_eq!(truth("nano", "gt", stamp(1)), no);
        // and `cold` holds -1 and 0.
        assert_eq!(truth("cold", "eq", stamp(-1)), yes);
        assert_eq!(truth("cold", "eq", stamp(0)), yes);
        assert_eq!(truth("cold", "lt", stamp(-1)), no);
        assert_eq!(truth("cold", "le", stamp(-1)), yes);
        assert_eq!(truth("cold", "gt", stamp(0)), no);
        assert_eq!(truth("cold", "ge", stamp(0)), yes);
        assert_eq!(truth("cold", "ge", stamp(1)), no);
        for field in ["number", "plain", "clock", "day", "text"] {
            assert_eq!(truth(field, "eq", stamp(5)), RgTruth::Unknown, "{field}");
        }
        for field in ["milli", "micro", "nano", "cold"] {
            assert_eq!(truth(field, "eq", day(5)), RgTruth::Unknown, "{field}");
        }
        // A plain number counts microseconds for such a column, as it does for
        // the bounds of a file.
        assert_eq!(truth("milli", "eq", serde_json::json!(250_000)), yes);
        assert_eq!(truth("milli", "eq", serde_json::json!(250)), no);
        decimal_constants_speak_to_decimal_columns(&truth);
        // The types they do speak for still exclude the group.
        assert_eq!(
            truth("text", "lt", serde_json::json!("b")),
            RgTruth::NoMatch
        );
        assert_eq!(truth("text", "ge", serde_json::json!("c")), RgTruth::Match);
        assert_eq!(
            truth("number", "lt", serde_json::json!(5)),
            RgTruth::NoMatch
        );
    }

    /// A row group goes by its NULL counts only where the writer gives one that
    /// fits it, and by an OR only when every part of it excludes the group.
    #[test]
    fn null_counts_and_alternatives_decide_for_row_groups() {
        use parquet::basic::Type as Physical;
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        use parquet::file::statistics::Statistics;
        use parquet::schema::types::{SchemaDescriptor, Type};

        let column = Type::primitive_type_builder("a", Physical::INT32);
        let fields = vec![Arc::new(column.build().unwrap())];
        let group = Type::group_type_builder("schema").with_fields(fields);
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(group.build().unwrap())));
        let row_group = |bounds: Option<(i32, i32)>, nulls: Option<Option<u64>>| {
            let mut chunk = ColumnChunkMetaData::builder(schema.column(0));
            if let Some(nulls) = nulls {
                let (min, max) = bounds.unzip();
                chunk = chunk.set_statistics(Statistics::int32(min, max, None, nulls, false));
            }
            RowGroupMetaData::builder(schema.clone())
                .set_num_rows(10)
                .set_column_metadata(vec![chunk.build().unwrap()])
                .build()
                .unwrap()
        };
        let truth = |group: &RowGroupMetaData, text: &str| {
            let predicate = serde_json::from_str(text).unwrap();
            let predicate = crate::scan::predicate_from_json(&predicate).unwrap();
            rg_pred_truth(&predicate, group, &["a"])
        };
        let (yes, no, unknown) = (RgTruth::Match, RgTruth::NoMatch, RgTruth::Unknown);
        let (null, value) = (
            r#"{"op":"is_null","field":"a"}"#,
            r#"{"op":"not_null","field":"a"}"#,
        );
        for (nulls, is_null, not_null) in [
            (Some(Some(0)), no, yes),
            (Some(Some(3)), yes, yes),
            (Some(Some(10)), yes, no),
            (Some(Some(11)), unknown, unknown),
            (Some(None), unknown, unknown),
            (None, unknown, unknown),
        ] {
            let group = row_group(None, nulls);
            assert_eq!(truth(&group, null), is_null, "{nulls:?}");
            assert_eq!(truth(&group, value), not_null, "{nulls:?}");
        }
        let group = row_group(Some((5, 9)), Some(Some(0)));
        let (below, inside, elsewhere) = (
            r#"{"op":"lt","field":"a","value":5}"#,
            r#"{"op":"eq","field":"a","value":7}"#,
            r#"{"op":"eq","field":"b","value":7}"#,
        );
        for (parts, want) in [
            (vec![below, null], no),
            (vec![below, inside], yes),
            (vec![inside, below], yes),
            (vec![below, elsewhere], unknown),
            (vec![elsewhere, below], unknown),
            (vec![elsewhere, inside], yes),
        ] {
            let any = format!(r#"{{"or":[{}]}}"#, parts.join(","));
            assert_eq!(truth(&group, &any), want, "{any}");
        }
        assert_eq!(
            rg_pred_truth(&ScanPredicate::Or(vec![]), &group, &["a"]),
            unknown
        );
        // A name taken out of the pruning map decides nothing.
        let test = ScanPredicate::IsNull {
            field: String::new(),
        };
        assert_eq!(rg_pred_truth(&test, &group, &[""]), unknown);
    }

    /// A decimal's bounds in bytes count when the writer calls both exact. Some
    /// were cut short, and older writers ordered them wrongly.
    #[test]
    fn decimal_bounds_in_bytes_count_when_marked_exact() {
        use parquet::basic::{ConvertedType, Type as Physical};
        use parquet::data_type::{ByteArray, FixedLenByteArray};
        use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
        use parquet::file::statistics::{Statistics, ValueStatistics};
        use parquet::schema::types::{SchemaDescriptor, Type};

        let schema = |physical| {
            let column = Type::primitive_type_builder("amount", physical)
                .with_length(if physical == Physical::BYTE_ARRAY {
                    -1
                } else {
                    4
                })
                .with_converted_type(ConvertedType::DECIMAL)
                .with_precision(9)
                .with_scale(2)
                .build()
                .unwrap();
            let group = Type::group_type_builder("schema").with_fields(vec![Arc::new(column)]);
            Arc::new(SchemaDescriptor::new(Arc::new(group.build().unwrap())))
        };
        let truth = |schema: &Arc<SchemaDescriptor>, bounds: Statistics, op: &str, text: &str| {
            let chunk = ColumnChunkMetaData::builder(schema.column(0))
                .set_statistics(bounds)
                .build()
                .unwrap();
            let group = RowGroupMetaData::builder(schema.clone())
                .set_column_metadata(vec![chunk])
                .build()
                .unwrap();
            let value = serde_json::json!({ "decimal": text });
            rg_leaf_truth(op, &value, rg_column("amount", &group, &["amount"]))
        };
        let bytes = |data: &[u8]| Some(ByteArray::from(data.to_vec()));
        // -1.00 to 5.00
        let (low, high) = ((-100_i32).to_be_bytes(), 500_i32.to_be_bytes());
        let decided = [
            ("lt", "-1", RgTruth::NoMatch),
            ("le", "-1", RgTruth::Match),
            ("gt", "5", RgTruth::NoMatch),
            ("ge", "5", RgTruth::Match),
            ("eq", "5", RgTruth::Match),
        ];

        // Four fixed bytes, and as few as each value needs.
        let fixed = schema(Physical::FIXED_LEN_BYTE_ARRAY);
        let free = schema(Physical::BYTE_ARRAY);
        for (min_exact, max_exact) in [(true, true), (true, false), (false, true), (false, false)] {
            for (op, text, want) in decided {
                let want = if min_exact && max_exact {
                    want
                } else {
                    RgTruth::Unknown
                };
                let (min, max) = (bytes(&low), bytes(&high));
                let bounds = ValueStatistics::new(
                    min.map(FixedLenByteArray::from),
                    max.map(FixedLenByteArray::from),
                    None,
                    Some(0),
                    false,
                )
                .with_min_is_exact(min_exact)
                .with_max_is_exact(max_exact);
                let got = truth(&fixed, Statistics::FixedLenByteArray(bounds), op, text);
                assert_eq!(got, want, "{op} {text}");
                let bounds =
                    ValueStatistics::new(bytes(&low[3..]), bytes(&high[2..]), None, Some(0), false)
                        .with_min_is_exact(min_exact)
                        .with_max_is_exact(max_exact);
                let got = truth(&free, Statistics::ByteArray(bounds), op, text);
                assert_eq!(got, want, "{op} {text}");
            }
        }
    }

    #[test]
    fn row_groups_of_older_files_state_their_timestamp_unit() {
        use parquet::basic::{ConvertedType, Type as Physical};
        use parquet::data_type::Int64Type;
        use parquet::file::reader::FileReader;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;

        // Older writers state the unit in the converted type alone.
        let names = ["milli", "micro"];
        let units = [
            ConvertedType::TIMESTAMP_MILLIS,
            ConvertedType::TIMESTAMP_MICROS,
        ];
        let fields = names.iter().zip(units).map(|(name, unit)| {
            let column = Type::primitive_type_builder(name, Physical::INT64);
            Arc::new(column.with_converted_type(unit).build().unwrap())
        });
        let schema = Type::group_type_builder("schema")
            .with_fields(fields.collect())
            .build()
            .unwrap();
        let mut file = Vec::new();
        let mut writer =
            SerializedFileWriter::new(&mut file, Arc::new(schema), Arc::default()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        while let Some(mut column) = group.next_column().unwrap() {
            let values = column.typed::<Int64Type>();
            values
                .write_batch(&[250, 1000], Some(&[1, 1]), None)
                .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();
        let reader =
            parquet::file::reader::SerializedFileReader::new(bytes::Bytes::from(file)).unwrap();
        let group = reader.metadata().row_group(0);
        for column in group.columns() {
            assert!(column.column_descr().logical_type_ref().is_none());
        }
        let truth = |field: &str, op, micros: i64| {
            let moment = serde_json::json!({ "timestamp": micros });
            rg_leaf_truth(op, &moment, rg_column(field, group, &names))
        };
        let (yes, no) = (RgTruth::Match, RgTruth::NoMatch);
        assert_eq!(truth("milli", "ge", 1_000_000), yes);
        assert_eq!(truth("milli", "gt", 1_000_000), no);
        assert_eq!(truth("milli", "lt", 250_000), no);
        assert_eq!(truth("micro", "ge", 1000), yes);
        assert_eq!(truth("micro", "gt", 1000), no);
        assert_eq!(truth("micro", "lt", 250), no);
    }

    #[test]
    fn row_group_stats_pruning_skips_and_counts() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("grp", DataType::Utf8, false),
        ]));
        let file = std::fs::File::create(dir.path().join("rg.parquet")).unwrap();
        let mut w = ArrowWriter::try_new(
            file,
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(50))
                    .build(),
            ),
        )
        .unwrap();
        let ids: Vec<i64> = (1..=100).collect();
        let grps: Vec<String> = ids.iter().map(|i| format!("g{}", (i - 1) / 50)).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(grps.clone())),
            ],
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = StorageIo::open(
            &crate::storage::Location::Local {
                root: dir.path().to_str().unwrap().to_string(),
            },
            None,
        )
        .unwrap();
        let at_least_60 = ScanPredicate::Ge {
            field: "id".into(),
            value: serde_json::json!(60),
        };
        let above_50 = ScanPredicate::Gt {
            field: "id".into(),
            value: serde_json::json!(50),
        };
        for pred in [at_least_60, above_50] {
            let mut rows = ParquetRows::open_with_deletes(
                &io,
                "rg.parquet",
                &["id"],
                RowDeletes::default(),
                Some(&pred),
            )
            .unwrap();
            assert_eq!(rows.row_groups_pruned, 1, "group 1 (ids 1..=50) pruned");

            let mut got = Vec::new();
            while rows.advance().unwrap() {
                match rows.value(0) {
                    CellValue::Int64(v) => got.push(v),
                    other => panic!("unexpected {other:?}"),
                }
            }
            assert_eq!(got, (51..=100).collect::<Vec<i64>>());
        }

        // a predicate every group could match keeps both groups
        let le100 = ScanPredicate::Le {
            field: "id".into(),
            value: serde_json::json!(100),
        };
        let rows = ParquetRows::open_with_deletes(
            &io,
            "rg.parquet",
            &["id"],
            RowDeletes::default(),
            Some(&le100),
        )
        .unwrap();
        assert_eq!(rows.row_groups_pruned, 0);
    }

    #[test]
    fn decodes_date_time_binary_to_input_compatible_text() {
        use arrow::array::{Date32Array, Time64MicrosecondArray};

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = ArrowSchema::new(vec![
            Field::new("d", DataType::Date32, true),
            Field::new(
                "t",
                DataType::Time64(arrow::datatypes::TimeUnit::Microsecond),
                true,
            ),
            Field::new("b", DataType::Binary, true),
        ]);
        // date 0 = 1970-01-01; 19723 days = 2024-01-01
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Date32Array::from(vec![0, 19723])),
                Arc::new(Time64MicrosecondArray::from(vec![
                    36_610_000_000i64, // 10:10:10.000000
                    0,
                ])),
                {
                    let mut b = arrow::array::BinaryBuilder::with_capacity(8, 16);
                    b.append_value([0xdeu8, 0xad, 0xbe, 0xefu8]);
                    b.append_null();
                    Arc::new(b.finish())
                },
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("dtb.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        let mut rows = ParquetRows::open(&io, "dtb.parquet", &["d", "t", "b"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("1970-01-01".into()));
        assert_eq!(rows.value(1), CellValue::Str("10:10:10.000000".into()));
        assert_eq!(rows.value(2), CellValue::Str("\\xdeadbeef".into()));
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), CellValue::Str("2024-01-01".into()));
        assert_eq!(rows.value(1), CellValue::Str("00:00:00.000000".into()));
        assert_eq!(rows.value(2), CellValue::Null);
        assert!(!rows.advance().unwrap());
    }
}

#[cfg(test)]
mod pos_delete_applicability_tests {
    use super::*;

    fn loaded_with_seq(seq: i64, positions: &[u64]) -> LoadedDeletes {
        let mut ld = LoadedDeletes::default();
        let e = ld
            .positions_by_file
            .entry("file:///t/data/f.parquet".into())
            .or_default()
            .entry(seq)
            .or_default();
        for p in positions {
            e.insert(*p);
        }
        ld
    }

    /// ACCEPTANCE (13-review blocker #5, position-delete applicability):
    /// a position delete with sequence 5 applies to data files with
    /// sequence <= 5, and must NOT touch a data file whose sequence is
    /// higher (rows written after the delete was issued). The old
    /// path/position-only map applied unconditionally.
    #[test]
    fn position_delete_sequence_applicability() {
        let ld = loaded_with_seq(5, &[0, 2]);
        // data file seq 3 <= 5: applies
        let rd = ld.for_task("file:///t/data/f.parquet", 3, false).unwrap();
        assert!(rd.positions.contains(&0) && rd.positions.contains(&2));
        // data file seq 7 > 5: written after the delete -> NOT applied
        let rd = ld.for_task("file:///t/data/f.parquet", 7, false).unwrap();
        assert!(rd.positions.is_empty());
    }

    #[test]
    fn applicable_vector_replaces_position_deletes_and_keeps_global_equality() {
        let file = "file:///t/data/f.parquet";
        let sibling = "file:///t/data/sibling.parquet";
        let mut loaded = loaded_with_seq(9, &[0, 4]);
        let bitmap: roaring::RoaringTreemap = [2, 4].into();
        let bitmap = std::sync::Arc::new(bitmap);
        loaded
            .deletion_vectors
            .insert(file.into(), (5, bitmap.clone()));
        loaded.equality.push(EqDeleteMatch {
            columns: vec!["id".into()],
            values: vec![CellValue::Int64(7)],
            sequence_number: 6,
        });
        assert!(matches!(
            loaded.for_task(file, 5, true),
            Err(StorageError::Config(_))
        ));
        loaded.scoped_v3 = true;
        loaded.global_equality = true;

        let matching = loaded.for_task(file, 5, true).unwrap();
        assert!(matching.positions.is_empty());
        assert!(std::sync::Arc::ptr_eq(
            matching.deletion_vector.as_ref().unwrap(),
            &bitmap
        ));
        assert_eq!(matching.equality.len(), 1);

        let later = loaded.for_task(file, 6, true).unwrap();
        assert_eq!(later.positions, [0, 4].into());
        assert!(later.deletion_vector.is_none());
        assert_eq!(later.equality, [] as [EqDeleteMatch; 0]);

        let sibling = loaded.for_task(sibling, 5, true).unwrap();
        assert!(sibling.deletion_vector.is_none());
        assert!(sibling.positions.is_empty());
        assert_eq!(sibling.equality.len(), 1);
    }

    #[test]
    fn deletion_vector_preserves_file_positions_with_empty_projection() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let file = std::fs::File::create(dir.path().join("rg.parquet")).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(properties)).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![10, 11, 12, 13]))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let io = StorageIo::open(
            &crate::storage::Location::Local {
                root: dir.path().to_str().unwrap().to_owned(),
            },
            None,
        )
        .unwrap();
        let predicate = ScanPredicate::Ge {
            field: "id".into(),
            value: serde_json::json!(12),
        };
        let deletes = RowDeletes {
            deletion_vector: Some(Arc::new([0, 2].into())),
            ..RowDeletes::default()
        };
        let mut rows =
            ParquetRows::open_with_deletes(&io, "rg.parquet", &[], deletes, Some(&predicate))
                .unwrap();
        assert_eq!((rows.row_groups_total, rows.row_groups_pruned), (2, 1));
        let mut positions = Vec::new();
        while let Some(batch) = rows.next_batch().unwrap() {
            assert!(batch.cols.is_empty());
            positions.extend(
                batch
                    .live_idx
                    .into_iter()
                    .map(|row| batch.start_abs + u64::from(row)),
            );
        }
        assert_eq!(positions, [3]);

        let invalid = RowDeletes {
            deletion_vector: Some(Arc::new([4].into())),
            ..RowDeletes::default()
        };
        assert!(
            matches!(ParquetRows::open_with_deletes(&io, "rg.parquet", &[], invalid, None), Err(StorageError::Decode(message)) if message.contains("Parquet row count"))
        );
    }

    /// Empty-projection scans must still apply position deletes: the old
    /// `open_all` branch in `rows_open` silently counted deleted rows. This
    /// exercises `open_with_deletes` with an empty projection: `advance()`
    /// skips deleted absolute rows even though no columns are read.
    #[test]
    fn empty_projection_still_applies_positions() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field as AF, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let aschema = ArrowSchema::new(vec![AF::new("id", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(
            Arc::new(aschema),
            vec![Arc::new(Int64Array::from(vec![10, 11, 12]))],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("f.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let mut ld = LoadedDeletes::default();
        let e = ld
            .positions_by_file
            .entry(format!("file://{}/f.parquet", dir.path().display()))
            .or_default()
            .entry(9)
            .or_default();
        e.insert(1); // row 11 is deleted

        let key = "f.parquet".to_string();
        let io = StorageIo::open(
            &crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let rd = ld
            .for_task(
                &format!("file://{}/f.parquet", dir.path().display()),
                9,
                false,
            )
            .unwrap();
        let rows = ParquetRows::open_with_deletes(&io, &key, &[], rd, None).unwrap();
        let mut seen = 0;
        let mut r = rows;
        while r.advance().unwrap() {
            seen += 1;
        }
        assert_eq!(seen, 2, "deleted row 11 skipped even with empty projection");
    }
    // ---- P0b: ranged, cached, projection-pruned opens (spec 15 §6.3a) ----

    /// A fat second column that is NOT projected must never be fetched,
    /// and a repeat open of the same file must fetch nothing (immutable-
    /// path cache law, §6.2). Deterministic via a TEST-LOCAL cache (the
    /// global cache is shared across test threads).
    #[test]
    fn ranged_open_is_projection_lazy_and_repeat_free() {
        use crate::storage::parse_location;
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, true),
        ]);
        let n = 2000usize;
        let ids: Vec<i64> = (0..i64::try_from(n).unwrap()).collect();
        let pad: Vec<String> = (0..n).map(|i| format!("{i:0>120}")).collect();
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(pad)),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("fat.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();
        let cache: &'static BlockCache = Box::leak(Box::new(BlockCache::new(8 << 20)));
        let file_len = io.stat_len("fat.parquet").unwrap();
        assert!(
            file_len > 150_000,
            "fixture too small to prove laziness: {file_len}"
        );

        // open + FULL read of the narrow projection: the fat column must
        // not ride along (whole-file open fetched {file_len} every time)
        let before = cache.fetched_bytes();
        let mut rows = ParquetRows::open_internal(
            &io,
            "fat.parquet",
            &["id"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut count = 0;
        while rows.advance().unwrap() {
            count += 1;
        }
        assert_eq!(count, n);
        let delta = cache.fetched_bytes() - before;
        assert!(
            delta * 4 < file_len,
            "projected open fetched {delta} of {file_len} bytes — not projection-lazy"
        );

        // second full open, same projection: pure cache hits
        let before2 = cache.fetched_bytes();
        let mut rows = ParquetRows::open_internal(
            &io,
            "fat.parquet",
            &["id"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut count2 = 0;
        while rows.advance().unwrap() {
            count2 += 1;
        }
        assert_eq!(count2, n);
        assert_eq!(
            cache.fetched_bytes() - before2,
            0,
            "repeat scan fetched bytes — the immutable-path cache must serve it"
        );
    }

    /// Byte-equivalence: the ranged path returns exactly the rows the
    /// whole-object (Bytes) oracle returns — same ids, same order, same
    /// nulls (500 rows incl. NULL names; `open_all` keeps the oracle role).
    #[test]
    fn ranged_open_rows_match_whole_file_oracle() {
        use crate::storage::parse_location;
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let n = 500usize;
        let ids: Vec<i64> = (0..i64::try_from(n).unwrap()).collect();
        let names: Vec<Option<String>> = (0..n)
            .map(|i| {
                if i % 7 == 0 {
                    None
                } else {
                    Some(format!("n-{i}"))
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names.clone())),
            ],
        )
        .unwrap();
        let f = std::fs::File::create(dir.path().join("eq.parquet")).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(f, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let io = StorageIo::open(
            &parse_location(&format!("file://{}", dir.path().display())).unwrap(),
            None,
        )
        .unwrap();

        // ranged open (P0b path), both columns
        let cache: &'static BlockCache = Box::leak(Box::new(BlockCache::new(4 << 20)));
        let mut rows = ParquetRows::open_internal(
            &io,
            "eq.parquet",
            &["id", "name"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut got: Vec<(i64, Option<String>)> = Vec::new();
        while rows.advance().unwrap() {
            let id = match rows.value(0) {
                CellValue::Int64(v) => v,
                other => panic!("id cell wrong: {other:?}"),
            };
            let name = match rows.value(1) {
                CellValue::Null => None,
                CellValue::Str(s) => Some(s),
                other => panic!("name cell wrong: {other:?}"),
            };
            got.push((id, name));
        }
        let want: Vec<(i64, Option<String>)> = (0..i64::try_from(n).unwrap())
            .map(|i| (i, names[usize::try_from(i).unwrap()].clone()))
            .collect();
        assert_eq!(got, want, "ranged rows differ from the whole-file oracle");
    }

    // Use an HTTP provider so wire requests are counted, including failed
    // reads and requests whose cache behavior has no effect on network I/O.
    struct HeldRange {
        started: Arc<std::sync::atomic::AtomicBool>,
        release: std::sync::mpsc::Receiver<()>,
        complete: bool,
    }

    // How long a test waits for overlapping reads. Only a failing test waits
    // this long, so the value leaves room for a loaded machine.
    const OVERLAP_WAIT: std::time::Duration = std::time::Duration::from_secs(20);
    // A held response outlasts that wait. If it ended first, a reader that
    // sends one request at a time could reach the expected count. It must
    // also end before the storage client gives up on the held request. A
    // reader then asks for the rest of the body again, and that request
    // would count as an overlapping read.
    const HELD_RESPONSE: std::time::Duration =
        std::time::Duration::from_secs(OVERLAP_WAIT.as_secs() + 5);
    const _: () =
        assert!(HELD_RESPONSE.as_secs() < crate::storage::transport::REQUEST_TIMEOUT.as_secs());

    pub(super) struct RangeFixture {
        server: std::sync::Arc<tiny_http::Server>,
        worker: Option<std::thread::JoinHandle<()>>,
        ranges: std::sync::Arc<std::sync::Mutex<Vec<std::ops::Range<usize>>>>,
        fail_next: std::sync::Arc<std::sync::atomic::AtomicBool>,
        deny_next_head: Arc<std::sync::atomic::AtomicBool>,
        held_ranges: Arc<Mutex<VecDeque<HeldRange>>>,
        pub(super) io: StorageIo,
    }

    impl RangeFixture {
        pub(super) fn fail_next(&self) {
            self.fail_next
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        /// Whether the request that was to fail came. Takes the order back.
        pub(super) fn failed(&self) -> bool {
            !self
                .fail_next
                .swap(false, std::sync::atomic::Ordering::Relaxed)
        }

        /// Answers the requests of one fixture until its server is unblocked.
        fn serve(
            listener: &tiny_http::Server,
            payload: &[u8],
            requests: &Mutex<Vec<std::ops::Range<usize>>>,
            fail: &std::sync::atomic::AtomicBool,
            deny_head: &std::sync::atomic::AtomicBool,
            held_queue: &Mutex<VecDeque<HeldRange>>,
        ) {
            use std::io::Write;
            use std::sync::atomic::Ordering;

            let mut held_responses = Vec::new();
            let etag = tiny_http::Header::from_bytes("ETag", "\"fixture\"").unwrap();
            let last_modified =
                tiny_http::Header::from_bytes("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT")
                    .unwrap();
            for req in listener.incoming_requests() {
                assert_eq!(req.url(), "/fixture/data");
                assert!(req.headers().iter().any(|header| {
                    header.field.equiv("Authorization")
                        && header.value.as_str().contains("Credential=test-key/")
                }));
                let reply = if req.method() == &tiny_http::Method::Head {
                    if deny_head.swap(false, Ordering::Relaxed) {
                        tiny_http::Response::from_data(Vec::new()).with_status_code(401)
                    } else {
                        tiny_http::Response::from_data(payload.to_vec())
                    }
                } else {
                    assert_eq!(req.method(), &tiny_http::Method::Get);
                    let (start, end) = req
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv("Range"))
                        .unwrap()
                        .value
                        .as_str()
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    let start: usize = start.parse().unwrap();
                    let end = end.parse::<usize>().unwrap() + 1;
                    requests.lock().unwrap().push(start..end);
                    assert!(start < end && end <= payload.len());
                    let hold = held_queue.lock().unwrap().pop_front();
                    if let Some(hold) = hold {
                        assert!(end - start > 1);
                        let mut connection = req.into_writer();
                        write!(
                        connection,
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{}/{}\r\nETag: \"fixture\"\r\nLast-Modified: Sat, 21 Nov 2026 14:00:00 GMT\r\n\r\n",
                        end - start,
                        end - 1,
                        payload.len()
                    )
                    .unwrap();
                        connection.write_all(&[payload[start]]).unwrap();
                        connection.flush().unwrap();
                        hold.started.store(true, Ordering::Release);
                        let tail = hold.complete.then(|| payload[start + 1..end].to_vec());
                        held_responses.push(std::thread::spawn(move || {
                            let _ = hold.release.recv_timeout(HELD_RESPONSE);
                            if let Some(tail) = tail {
                                let _ = connection.write_all(&tail);
                                let _ = connection.flush();
                            }
                            drop(connection);
                        }));
                        continue;
                    }
                    if fail.swap(false, Ordering::Relaxed) {
                        tiny_http::Response::from_data(b"fixture private provider body".to_vec())
                            .with_status_code(403)
                    } else {
                        tiny_http::Response::from_data(payload[start..end].to_vec())
                            .with_status_code(206)
                            .with_header(
                                tiny_http::Header::from_bytes(
                                    "Content-Range",
                                    format!("bytes {start}-{}/{}", end - 1, payload.len()),
                                )
                                .unwrap(),
                            )
                    }
                };
                req.respond(
                    reply
                        .with_chunked_threshold(usize::MAX)
                        .with_header(etag.clone())
                        .with_header(last_modified.clone()),
                )
                .unwrap();
            }
            for response in held_responses {
                response.join().unwrap();
            }
        }

        pub(super) fn new(payload: Vec<u8>) -> Self {
            use std::sync::atomic::AtomicBool;

            let server = std::sync::Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
            let ranges = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let fail_next = Arc::new(AtomicBool::new(false));
            let deny_next_head = Arc::new(AtomicBool::new(false));
            let held_ranges = Arc::new(Mutex::new(VecDeque::<HeldRange>::new()));
            let listener = server.clone();
            let requests = ranges.clone();
            let fail = fail_next.clone();
            let deny_head = deny_next_head.clone();
            let held_queue = held_ranges.clone();
            let worker = std::thread::spawn(move || {
                Self::serve(
                    &listener,
                    &payload,
                    &requests,
                    &fail,
                    &deny_head,
                    &held_queue,
                );
            });
            let io = StorageIo::open_bound_s3(
                &crate::storage::Location::S3 {
                    bucket: "fixture".into(),
                    key: "data".into(),
                },
                &crate::storage::S3Options {
                    endpoint: Some(format!("http://{}", server.server_addr())),
                    region: Some("us-east-1".into()),
                    access_key_id: Some("test-key".into()),
                    secret_access_key: Some("test-secret".into()),
                    path_style: true,
                },
            )
            .unwrap();
            Self {
                server,
                worker: Some(worker),
                ranges,
                fail_next,
                deny_next_head,
                held_ranges,
                io,
            }
        }

        pub(super) fn ranges(&self) -> Vec<std::ops::Range<usize>> {
            self.ranges.lock().unwrap().clone()
        }

        /// Waits until the held GET and `want` GETs after the first `before`
        /// have arrived, and returns how many have.
        fn overlapping(
            &self,
            held: &std::sync::atomic::AtomicBool,
            before: usize,
            want: usize,
        ) -> usize {
            let deadline = std::time::Instant::now() + OVERLAP_WAIT;
            loop {
                let count = self.ranges().len() - before;
                let arrived = held.load(std::sync::atomic::Ordering::Acquire) && count >= want;
                if arrived || std::time::Instant::now() >= deadline {
                    return count;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }

        fn hold_next_range(
            &self,
            started: Arc<std::sync::atomic::AtomicBool>,
        ) -> std::sync::mpsc::Sender<()> {
            let (release, held) = std::sync::mpsc::channel();
            self.held_ranges.lock().unwrap().push_back(HeldRange {
                started,
                release: held,
                complete: false,
            });
            release
        }

        fn hold_next_range_and_complete(
            &self,
            started: Arc<std::sync::atomic::AtomicBool>,
        ) -> std::sync::mpsc::Sender<()> {
            let (release, held) = std::sync::mpsc::channel();
            self.held_ranges.lock().unwrap().push_back(HeldRange {
                started,
                release: held,
                complete: true,
            });
            release
        }
    }

    impl Drop for RangeFixture {
        fn drop(&mut self) {
            self.server.unblock();
            self.worker.take().unwrap().join().unwrap();
        }
    }

    #[test]
    fn arrow_batch_view_reuses_primitive_buffers_until_release() {
        use arrow::array::{ArrayRef, Float64Array, Int64Array};
        let a = Int64Array::from(vec![Some(1), Some(12), None, Some(-4)]).slice(1, 3);
        let b = Float64Array::from(vec![1., 2., 3., 4.]).slice(1, 3);
        let pa = a.values().as_ptr();
        let pb = b.values().as_ptr();
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(a) as ArrayRef),
            ("b", Arc::new(b) as ArrayRef),
        ])
        .unwrap();
        let mut cursor = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
        cursor.column_indices.push(1);
        cursor.column_names.push("b".into());
        cursor.projection_len = 2;
        let view = cursor.next_batch().unwrap().unwrap();
        assert_eq!(view.cols[0].i64s().as_ptr(), pa);
        assert_eq!(view.cols[1].f64s().as_ptr(), pb);
        drop(cursor);
        assert_eq!(view.cols[0].nulls, [0, 1, 0]);
        assert_eq!(view.cols[0].i64s()[2], -4);
        assert_eq!(view.cols[1].f64s()[0], 2.);
    }

    #[test]
    fn decode_batch_rows_bound_wide_and_evolving_schemas() {
        use arrow::datatypes::DataType;
        let large = DecodeBatchRows::new(131_072).unwrap();
        assert_eq!(
            large.for_widths(false, [DataType::Int64.primitive_width()]),
            large
        );
        assert_eq!(
            large.for_widths(false, [DataType::Utf8.primitive_width()]),
            DecodeBatchRows::default()
        );
        assert_eq!(large.for_widths(true, []), DecodeBatchRows::default());
        assert!(
            large
                .for_widths(
                    false,
                    std::iter::repeat_n(DataType::Int64.primitive_width(), 64)
                )
                .get()
                < 16_384
        );
        let default = Absence::Default(DataType::Utf8, CellValue::Str("x".repeat(16_384)));
        assert!(matches!(
            default.column(131_072),
            Err(StorageError::Decode(_))
        ));
        assert!(matches!(
            default.column(usize::MAX),
            Err(StorageError::Decode(_))
        ));
        assert!(default.column(1).is_ok());
    }

    #[test]
    fn decode_batch_rows_bounds() {
        assert_eq!(DecodeBatchRows::default().get(), 1024);
        for rows in [0, 1023, 131_073, usize::MAX] {
            assert!(DecodeBatchRows::new(rows).is_none());
        }
        for rows in [1024, 8192, 131_072] {
            assert_eq!(DecodeBatchRows::new(rows).unwrap().get(), rows);
        }
    }

    #[test]
    fn decode_batch_rows_preserve_tail_and_absolute_positions() {
        use arrow::array::Int64Array;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.parquet");
        let (io, key) = crate::scan::open_for(&format!("file://{}", path.display()), None).unwrap();
        let values: arrow::array::ArrayRef = Arc::new(Int64Array::from_iter_values(0..131_089));
        let data = RecordBatch::try_from_iter([("id", values.clone()), ("score", values)]).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(131_072))
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(path).unwrap(),
            data.schema(),
            Some(properties),
        )
        .unwrap();
        writer.write(&data).unwrap();
        writer.close().unwrap();

        for rows in [131_072, 1024, 8192, 131_072] {
            let mut options = io.clone();
            options.decode_batch_rows = DecodeBatchRows::new(rows).unwrap();
            options.read_coalescing = true;
            let mut cursor = ParquetRows::open(&options, &key, &["id", "score"]).unwrap();
            let mut seen = 0;
            while let Some(batch) = cursor.next_batch().unwrap() {
                assert_eq!(batch.start_abs, seen as u64);
                assert_eq!(batch.rows, rows.min(131_089 - seen));
                assert_eq!(batch.cols[1].i64s()[0], i64::try_from(seen).unwrap());
                assert_eq!(batch.live_idx.len(), batch.rows);
                seen += batch.rows;
            }
            assert_eq!(seen, 131_089);
        }
    }

    fn advance_failure_fixture(rows: usize) -> Vec<u8> {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::{Compression, ZstdLevel};
        use parquet::file::properties::WriterProperties;

        let id = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows).unwrap(),
        )) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id.clone()), ("score", id)]).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1024))
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    fn open_advance_fixture(
        io: &StorageIo,
        projection: &[&str],
        cache: &'static BlockCache,
    ) -> Result<ParquetRows, StorageError> {
        let fields = IcebergFields::from([
            ("id".into(), (1, IcebergType::Long)),
            ("score".into(), (2, IcebergType::Long)),
        ]);
        ParquetRows::open_internal(
            io,
            "data",
            projection,
            RowDeletes::default(),
            None,
            cache,
            Some(ScopedFields {
                fields: &fields,
                mode: ScopedFieldMode::Stable,
                absent: &crate::parquet::NO_ABSENT_FIELDS,
            }),
        )
    }

    fn corrupt_zstd_frame(data: &mut [u8], start: u64, len: u64) {
        let chunk =
            &mut data[usize::try_from(start).unwrap()..usize::try_from(start + len).unwrap()];
        let zstd_magic = [0x28, 0xb5, 0x2f, 0xfd];
        let magic = chunk
            .windows(zstd_magic.len())
            .position(|w| w == zstd_magic)
            .unwrap();
        chunk[magic..magic + zstd_magic.len()].fill(0);
    }

    #[test]
    fn native_delete_load_checks_cancellation_before_next_batch() {
        use crate::storage::ReadCancellation;

        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("deletes.parquet");
        let (io, key) = crate::scan::open_for(&format!("file://{}", path.display()), None).unwrap();
        for corrupt_later_batch in [false, true] {
            let rows = if corrupt_later_batch { 2048 } else { 128 };
            let mut payload = advance_failure_fixture(rows);
            if corrupt_later_batch {
                let metadata =
                    ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&payload))
                        .unwrap();
                let (start, len) = metadata.metadata().row_group(1).column(0).byte_range();
                corrupt_zstd_frame(&mut payload, start, len);
            }
            std::fs::write(&path, payload).unwrap();
            let cancellation = ReadCancellation::default();
            let native_io = io.clone().with_cancellation(cancellation.clone());
            let fields = IcebergFields::from([("id".into(), (1, IcebergType::Long))]);
            let mut deletes = ParquetRows::open_eager_with_field_ids(
                &native_io,
                &key,
                Some(ScopedFields {
                    fields: &fields,
                    mode: ScopedFieldMode::Stable,
                    absent: &crate::parquet::NO_ABSENT_FIELDS,
                }),
            )
            .unwrap();
            for row in 0..rows.min(1024) {
                assert!(deletes.advance().unwrap());
                assert_eq!(
                    deletes.value(0),
                    CellValue::Int64(i64::try_from(row).unwrap())
                );
                if row == 0 {
                    // Model cancellation while the caller builds delete membership
                    // from this batch. The next checkpoint is a physical pull.
                    cancellation.cancel();
                }
            }
            for _ in 0..2 {
                assert!(matches!(
                    deletes.advance(),
                    Err(StorageError::ReadInterrupted)
                ));
            }
            if corrupt_later_batch {
                // The rows before the damage come first, and the error stays.
                let mut rows = ParquetRows::open_all(&io, &key).unwrap();
                for _ in 0..1024 {
                    assert!(rows.advance().unwrap());
                }
                for _ in 0..2 {
                    assert!(matches!(rows.advance(), Err(StorageError::Decode(_))));
                }
            }
        }
    }

    #[test]
    fn ordinary_advance_failure_is_terminal() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let payload = Bytes::from(advance_failure_fixture(2048));
        let metadata = ParquetRecordBatchReaderBuilder::try_new(payload.clone()).unwrap();
        let (late_start, late_len) = metadata.metadata().row_group(1).column(0).byte_range();
        let mut corrupt_payload = payload.to_vec();
        // Damage the compressed frame in the second group's projected data
        // column. The page header, footer and first group stay intact.
        corrupt_zstd_frame(&mut corrupt_payload, late_start, late_len);

        for (source, denied, diagnostic) in [
            (payload.to_vec(), true, "object provider denied access"),
            (corrupt_payload, false, "Unknown frame descriptor"),
        ] {
            let fixture = RangeFixture::new(source);
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let open = || open_advance_fixture(&fixture.io, &["id"], cache).unwrap();

            let mut early = open();
            let footer_reads = fixture.ranges().len();
            let first = early.next_batch().unwrap().unwrap();
            assert_eq!(first.cols[0].i64s(), (0..1024).collect::<Vec<_>>());
            drop(early);
            let reads = fixture.ranges();
            assert!(reads.len() > footer_reads);
            assert!(reads[footer_reads..]
                .iter()
                .all(|range| range.end as u64 <= late_start));

            for by_batch in [false, true] {
                let mut rows = open();
                let BatchSource::Reading(mut source) =
                    std::mem::replace(&mut rows.batches, BatchSource::Exhausted)
                else {
                    panic!("expected an open batch source");
                };
                let pulls = Arc::new(AtomicUsize::new(0));
                let counted = pulls.clone();
                rows.batches = BatchSource::Reading(Box::new(std::iter::from_fn(move || {
                    counted.fetch_add(1, Ordering::Relaxed);
                    source.next()
                })));
                if by_batch {
                    let first = rows.next_batch().unwrap().unwrap();
                    assert_eq!(first.start_abs, 0);
                    assert_eq!(first.cols[0].i64s(), (0..1024).collect::<Vec<_>>());
                } else {
                    for value in 0..1024 {
                        assert!(rows.advance().unwrap());
                        assert_eq!(rows.value(0), CellValue::Int64(value));
                    }
                }
                let prefix_reads = fixture.ranges().len();
                if denied {
                    fixture.fail_next.store(true, Ordering::Relaxed);
                }
                let error = if by_batch {
                    rows.next_batch().unwrap_err()
                } else {
                    rows.advance().unwrap_err()
                };
                let message = match &error {
                    StorageError::ReadDenied(message) if denied => message,
                    StorageError::Decode(message) if !denied => message,
                    _ => panic!("unexpected read outcome: {error:?}"),
                };
                assert!(message.contains(diagnostic), "{error}");
                let failed_reads = fixture.ranges();
                assert!(failed_reads.len() > prefix_reads);
                assert!(failed_reads[prefix_reads].start as u64 >= late_start);
                assert_eq!(pulls.load(Ordering::Relaxed), 2);
                assert_eq!(rows.advance().unwrap_err().to_string(), error.to_string());
                assert_eq!(
                    rows.next_batch().unwrap_err().to_string(),
                    error.to_string()
                );
                assert_eq!(pulls.load(Ordering::Relaxed), 2);
                assert_eq!(fixture.ranges(), failed_reads);
            }
        }
    }

    #[test]
    fn coalesced_batch_advance_failure_is_terminal() {
        use std::sync::atomic::Ordering;

        let payload = Bytes::from(advance_failure_fixture(1024));
        let metadata = ParquetRecordBatchReaderBuilder::try_new(payload.clone()).unwrap();
        let group = metadata.metadata().row_group(0);
        let first_byte = group.column(0).byte_range().0;
        let (last_start, last_len) = group.column(1).byte_range();
        let fixture = RangeFixture::new(payload.to_vec());
        let mut io = fixture.io.clone();
        io.read_coalescing = true;
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let open = || open_advance_fixture(&io, &["id", "score"], cache).unwrap();

        let mut rows = open();
        let mut independent = open();
        let footer_reads = fixture.ranges().len();
        fixture.fail_next.store(true, Ordering::Relaxed);
        let error = rows.next_batch().unwrap_err();
        assert!(
            matches!(&error, StorageError::ReadDenied(message) if message == "object provider denied access"),
            "{error}"
        );
        let failed_reads = fixture.ranges();
        let expected_union =
            usize::try_from(first_byte).unwrap()..usize::try_from(last_start + last_len).unwrap();
        assert_eq!(
            &failed_reads[footer_reads..],
            std::slice::from_ref(&expected_union)
        );
        assert_eq!(
            rows.next_batch().unwrap_err().to_string(),
            error.to_string()
        );
        assert_eq!(fixture.ranges(), failed_reads);

        assert_eq!(independent.next_batch().unwrap().unwrap().rows, 1024);
        let independent_reads = fixture.ranges();
        assert!(matches!(rows.advance(), Err(StorageError::ReadDenied(_))));
        assert_eq!(fixture.ranges(), independent_reads);

        let mut fresh = open();
        assert_eq!(fresh.next_batch().unwrap().unwrap().rows, 1024);
        assert!(fresh.next_batch().unwrap().is_none());
        let eof_reads = fixture.ranges();
        assert!(!fresh.advance().unwrap());
        assert!(fresh.next_batch().unwrap().is_none());
        assert_eq!(fixture.ranges(), eof_reads);
    }

    #[test]
    fn parquet_open_retains_typed_head_and_footer_denials() {
        use std::sync::atomic::Ordering;

        let fixture = RangeFixture::new(advance_failure_fixture(1024));
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let open = || open_advance_fixture(&fixture.io, &["id"], cache);

        fixture.deny_next_head.store(true, Ordering::Relaxed);
        let Err(StorageError::ReadDenied(diagnostic)) = open() else {
            panic!("expected typed HEAD denial");
        };
        assert_eq!(diagnostic, "object provider rejected authentication");
        assert_eq!(fixture.ranges(), Vec::<Range<usize>>::new());

        fixture.fail_next.store(true, Ordering::Relaxed);
        let Err(StorageError::ReadDenied(diagnostic)) = open() else {
            panic!("expected typed footer denial");
        };
        assert_eq!(diagnostic, "object provider denied access");
        assert_eq!(fixture.ranges().len(), 1);
        assert_eq!(open().unwrap().next_batch().unwrap().unwrap().rows, 1024);
    }

    #[test]
    fn identical_decoder_diagnostics_keep_the_operation_outcome() {
        use std::sync::atomic::Ordering;

        let payload = advance_failure_fixture(1024);
        let metadata =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(payload.clone())).unwrap();
        let (start, len) = metadata.metadata().row_group(0).column(0).byte_range();
        let mut corrupt_payload = payload.clone();
        corrupt_zstd_frame(&mut corrupt_payload, start, len);

        let denied_fixture = RangeFixture::new(payload);
        let corrupt_fixture = RangeFixture::new(corrupt_payload);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let make_reader = |provider: &RangeFixture| {
            RangedReader::new(
                &provider.io,
                cache,
                "data",
                provider.io.stat_len("data").unwrap(),
            )
        };
        let denied = make_reader(&denied_fixture);
        let corrupt = make_reader(&corrupt_fixture);
        let decoder = |reader: &RangedReader| {
            ParquetRecordBatchReaderBuilder::try_new(reader.clone())
                .unwrap()
                .build()
                .unwrap()
        };
        let mut denied_decoder = decoder(&denied);
        let mut corrupt_decoder = decoder(&corrupt);
        denied_fixture.fail_next.store(true, Ordering::Relaxed);
        assert!(denied_decoder.next().unwrap().is_err());
        let codec_error = corrupt_decoder.next().unwrap().unwrap_err();
        assert!(codec_error.to_string().contains("Unknown frame descriptor"));

        // Feed the same downstream diagnostic to both operations. The
        // storage outcome belongs to the reader that received it.
        let finish = |reader: &RangedReader| {
            reader.finish_read::<()>(Err(&codec_error), "parquet decode mid-scan")
        };
        assert!(matches!(finish(&denied), Err(StorageError::ReadDenied(_))));
        assert!(
            matches!(finish(&corrupt), Err(StorageError::Decode(message)) if message.contains("Unknown frame descriptor"))
        );
    }

    #[test]
    #[cfg(feature = "host-integration")]
    fn cancelled_parquet_reads_remain_terminal() {
        use std::cell::RefCell;
        use std::sync::atomic::{AtomicBool, Ordering};

        thread_local! {
            static HELD: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
        }
        extern "C" fn interrupted() -> bool {
            HELD.with(|held| {
                held.borrow()
                    .as_ref()
                    .is_some_and(|started| started.load(Ordering::Acquire))
            })
        }

        for (coalesced, growth) in [
            (false, ReadWindowGrowth::Off),
            (true, ReadWindowGrowth::Off),
            (false, ReadWindowGrowth::Auto),
        ] {
            let fixture =
                RangeFixture::new(advance_failure_fixture(if coalesced { 1024 } else { 2048 }));
            let mut io = fixture
                .io
                .clone()
                .with_read_window_growth(growth)
                .with_read_interrupt(Some(interrupted));
            io.read_coalescing = coalesced;
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let open = || open_advance_fixture(&io, &["id", "score"], cache);
            let started = Arc::new(AtomicBool::new(false));
            HELD.with(|held| *held.borrow_mut() = Some(started.clone()));

            if !coalesced {
                let release = fixture.hold_next_range(started.clone());
                let result = open();
                release.send(()).unwrap();
                assert!(matches!(result, Err(StorageError::ReadInterrupted)));
                assert!(started.swap(false, Ordering::AcqRel));
                assert_eq!(fixture.ranges().len(), 1);
            }

            let mut rows = open().unwrap();
            let mut independent = open().unwrap();
            if !coalesced {
                assert_eq!(rows.next_batch().unwrap().unwrap().rows, 1024);
            }
            let prefix = fixture.ranges().len();
            let release = fixture.hold_next_range(started.clone());
            let result = rows.next_batch();
            release.send(()).unwrap();
            assert!(matches!(result, Err(StorageError::ReadInterrupted)));
            assert!(started.swap(false, Ordering::AcqRel));
            let failed_ranges = fixture.ranges();
            assert_eq!(failed_ranges.len(), prefix + 1);
            assert!(matches!(rows.advance(), Err(StorageError::ReadInterrupted)));
            assert!(matches!(
                rows.next_batch(),
                Err(StorageError::ReadInterrupted)
            ));
            assert_eq!(fixture.ranges(), failed_ranges);

            assert_eq!(independent.next_batch().unwrap().unwrap().rows, 1024);
            HELD.with(|held| *held.borrow_mut() = None);
        }
    }

    #[test]
    fn sparse_small_batch_overlaps_signed_ranges_without_fetching_the_gap() {
        use arrow::array::{ArrayRef, Int64Array};
        use parquet::arrow::ArrowWriter;
        use std::sync::atomic::AtomicBool;

        let values = Arc::new(Int64Array::from_iter_values(0..64)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([
            ("id", values.clone()),
            ("gap", values.clone()),
            ("score", Arc::new(Int64Array::from_iter_values(100..164))),
        ])
        .unwrap();
        let properties = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&data)).unwrap();
        let column_range = |index| {
            let (start, len) = builder.metadata().row_group(0).column(index).byte_range();
            usize::try_from(start).unwrap()..usize::try_from(start + len).unwrap()
        };
        let expected = [column_range(0), column_range(2)];

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture.io.clone();
        io.parallel_small_ranges = true;
        let cancellation = crate::storage::ReadCancellation::default();
        let interrupted_io = io.clone().with_cancellation(cancellation.clone());
        let mut rows = open_advance_fixture(&interrupted_io, &["score", "id"], cache).unwrap();
        let prefix = fixture.ranges().len();

        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range(held.clone());
        std::thread::scope(|scope| {
            let recorded = scope.spawn(|| {
                fixture.overlapping(&held, prefix, 2);
                let mut requested = fixture.ranges()[prefix..].to_vec();
                requested.sort_by_key(|range| range.start);
                // Cancel with the first response still outstanding.
                cancellation.cancel();
                requested
            });
            assert!(matches!(
                rows.next_batch(),
                Err(StorageError::ReadInterrupted)
            ));
            drop(release);
            assert_eq!(recorded.join().unwrap(), expected);
        });

        let after_cancel = fixture.ranges();
        assert!(matches!(rows.advance(), Err(StorageError::ReadInterrupted)));
        assert_eq!(fixture.ranges(), after_cancel);

        let mut retry = open_advance_fixture(&io, &["score", "id"], cache).unwrap();
        let mut count = 0;
        while retry.advance().unwrap() {
            assert_eq!(retry.value(0), CellValue::Int64(count + 100));
            assert_eq!(retry.value(1), CellValue::Int64(count));
            count += 1;
        }
        assert_eq!(count, 64);
    }

    pub(super) fn funded_reader(io: &StorageIo, len: u64, credit: u64) -> RangedReader {
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut reader = RangedReader::new(io, cache, "data", len);
        reader.read_budget = Some(ReadBudget::for_test(credit));
        reader
            .ahead
            .projected_chunks
            .set(std::iter::once(4..len - 8).collect())
            .unwrap();
        reader
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn funded_range_gap_must_fit_beside_the_demand() {
        use crate::memory::front::set_enabled;
        // Keep the full demand below the loopback server’s chunked threshold.
        const LENGTH: usize = 16_384;
        const DEMAND: u64 = LENGTH as u64;
        const GAP: u64 = DEMAND - 4096;
        for (spare, first) in [(0, 0), (GAP - 1, 0), (GAP, 4096)] {
            let (origin, io, key) = crate::reuse::ranges::funded_range_fixture();
            let mut reader = RangedReader::new(&io, crate::cache::global(), key, 65_536);
            let window = ReadBudget::for_test(DEMAND + 1 + spare);
            reader.read_budget = Some(window.clone());
            let mark = origin.mark();
            set_enabled(true);
            let reply = reader.get_bytes(0, LENGTH);
            set_enabled(false);
            let body = reply.unwrap();
            let requests = origin.since(mark);
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].byte_range, Some((first, Some(DEMAND - 1))));
            assert!(requests[0].if_match.is_some());
            assert_eq!(&body[..], &[17; LENGTH]);
            assert_eq!(window.free(), spare);
            drop(body);
            assert_eq!(window.free(), DEMAND + 1 + spare);
        }
    }

    #[test]
    fn funded_projection_never_reserves_a_partial_run() {
        let cap = crate::memory::front::MINIMUM_WINDOW;
        // A decoder slice of the first column must not displace execution
        // credit for an oversized second column under a 576 KiB limit.
        let mixed = [4..165_302, 165_302..969_470];
        assert!(FundedWindow::plan(&mixed, true, 1 << 20).is_none());
        let adjacent = [4..165_302, 165_302..207_363];
        assert!(FundedWindow::plan(&adjacent, false, cap).is_none());
        assert!(FundedWindow::plan(&[4..165_301, 165_302..207_363], true, cap).is_none());
        assert!(FundedWindow::plan(&adjacent, true, 207_359).is_none());
        let Some(FundedWindow::Candidate(range, ParquetRangePath::Coalesced)) =
            FundedWindow::plan(&adjacent, true, 207_360)
        else {
            panic!("missing full run")
        };
        assert_eq!(range, 4..207_363);
        assert!(matches!(
            FundedWindow::plan(&adjacent[..1], false, cap),
            Some(FundedWindow::Candidate(_, ParquetRangePath::Window))
        ));
    }

    #[test]
    fn funded_projection_hits_and_partial_overlap_keep_the_original_accounting() {
        let fixture = RangeFixture::new(vec![53; 32_768]);
        let reader = funded_reader(&fixture.io, 32_768, 65_536);
        let chunk = ReadWindow {
            start: 4,
            bytes: Bytes::from(vec![53; 32_756]),
        };
        *reader.ahead.funded.lock().unwrap() = Some(FundedWindow::Projection(chunk));
        read_profile::set_enabled(true);
        let mut stream = reader.get_read(4).unwrap();
        stream.read_exact(&mut [0; 32]).unwrap();
        let kept = reader.get_bytes(36, 20_000).unwrap();
        reader
            .get_read(25_000)
            .unwrap()
            .read_exact(&mut [0; 16])
            .unwrap();
        reader
            .get_read(8196)
            .unwrap()
            .read_exact(&mut [0; 16])
            .unwrap();
        assert_eq!(fixture.ranges(), Vec::<Range<usize>>::new());
        // A request crossing the end of the chunk needs only the missing suffix.
        let tail = reader.get_bytes(32_750, 16).unwrap();
        read_profile::set_enabled(false);
        let profile = read_profile::parquet_ranges(true);
        assert_eq!(&tail[..], &[53; 16]);
        assert_eq!(&kept[..], vec![53; 20_000]);
        let ranges = fixture.ranges();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0], 32_760..32_766);
        assert_eq!(profile.exact_reused_bytes, 20_010);
        assert_eq!(profile.exact_reread_bytes, 0);
    }

    #[test]
    fn funded_header_reuses_prefix_and_charges_the_last_slice() {
        let payload: Vec<u8> = (0..=250).cycle().take(240_661).collect();
        let fixture = RangeFixture::new(payload.clone());
        let credit = crate::memory::front::MINIMUM_WINDOW;
        let reader = funded_reader(&fixture.io, payload.len() as u64, credit);
        let budget = Arc::clone(reader.read_budget.as_ref().unwrap());
        let mut stream = reader.get_read(4).unwrap();
        let mut header = [0; 20];
        stream.read_exact(&mut header).unwrap();
        assert_eq!(header, payload[4..24]);
        drop(stream);
        let body = reader.clone().get_bytes(24, 160_101).unwrap();
        assert_eq!(&body[..], &payload[24..160_125]);
        assert_eq!(fixture.ranges(), [4..8196, 8196..160_125]);
        let tail = body.slice(100..);
        drop(body);
        drop(reader);
        assert_eq!(budget.free(), credit - 160_102);
        drop(tail);
        assert_eq!(budget.free(), credit);
    }

    #[test]
    fn funded_header_refill_respects_the_next_projected_chunk() {
        let fixture = RangeFixture::new(vec![37; 2048]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut reader = RangedReader::new(&fixture.io, cache, "data", 2048);
        reader.read_budget = Some(ReadBudget::for_test(4096));
        reader
            .ahead
            .projected_chunks
            .set(vec![4..12, 12..64])
            .unwrap();
        let mut stream = reader.get_read(4).unwrap();
        stream.read_exact(&mut [0; 9]).unwrap();
        assert_eq!(fixture.ranges(), [4..12, 12..64]);
        assert_eq!(&reader.get_bytes(14, 6).unwrap()[..], &[37; 6]);
        assert_eq!(fixture.ranges(), [4..12, 12..64]);
        // Chunk boundaries clip speculation, never legitimate sequential demand.
        stream.read_exact(&mut [0; 52]).unwrap();
        assert_eq!(fixture.ranges(), [4..12, 12..64, 64..65]);
    }

    #[test]
    fn funded_header_hit_honors_cancellation_and_the_chunk_boundary() {
        let fixture = RangeFixture::new(vec![42; 1024]);
        let cancel = crate::storage::ReadCancellation::default();
        let io = fixture.io.clone().with_cancellation(cancel.clone());
        let reader = funded_reader(&io, 1024, 4096);
        let mut stream = reader.get_read(4).unwrap();
        stream.read_exact(&mut [0; 15]).unwrap();
        let body = reader.get_bytes(19, 100).unwrap();
        assert_eq!(&body[..], &[42; 100]);
        assert_eq!(fixture.ranges(), std::slice::from_ref(&(4..1016)));
        reader
            .get_read(200)
            .unwrap()
            .read_exact(&mut [0; 9])
            .unwrap();
        cancel.cancel();
        assert!(reader.get_bytes(209, 10).is_err());
        assert_eq!(fixture.ranges(), [4..1016, 200..1016]);
    }

    #[test]
    fn funded_header_scratch_and_destination_are_both_charged_during_io() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let fixture = RangeFixture::new(vec![17; 32_768]);
        let reader = funded_reader(&fixture.io, 32_768, 65_536);
        let budget = reader.read_budget.as_ref().unwrap();
        let mut stream = reader.get_read(4).unwrap();
        stream.read_exact(&mut [0; 20]).unwrap();
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range_and_complete(held.clone());
        std::thread::scope(|scope| {
            let read = scope.spawn(|| reader.get_bytes(24, 16_000).unwrap());
            let deadline = Instant::now() + Duration::from_secs(3);
            while !held.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
            let free = budget.free();
            drop(release);
            let body = read.join().unwrap();
            assert!(held.load(Ordering::Acquire));
            assert_eq!(free, 65_536 - 8193 - 16_001 - (16_024 - 8196 + 1));
            assert_eq!(budget.free(), 65_536 - 8193 - 16_001);
            assert_eq!(&body[..], &[17; 16_000]);
        });
        drop(stream);
        assert_eq!(budget.free(), 65_536);
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn funded_header_pressure_preserves_the_original_exact_read() {
        use crate::memory::front::set_enabled;
        // No owner can extend the test window. In the first case the
        // destination cannot coexist with the prefix. In the second only
        // the temporary suffix would need an additional grant.
        for credit in [20_001, 29_000] {
            let fixture = RangeFixture::new(vec![72; 32_768]);
            let reader = funded_reader(&fixture.io, 32_768, credit);
            reader
                .get_read(4)
                .unwrap()
                .read_exact(&mut [0; 20])
                .unwrap();
            set_enabled(true);
            read_profile::set_enabled(true);
            let body = reader.get_bytes(24, 20_000);
            read_profile::set_enabled(false);
            set_enabled(false);
            let profile = read_profile::parquet_ranges(true);
            assert_eq!(profile.exact_reread_bytes, 8172);
            assert_eq!(profile.exact_reused_bytes, 0);
            assert_eq!(&body.unwrap()[..], &vec![72; 20_000]);
            assert_eq!(fixture.ranges(), [4..8196, 24..20_024]);
            assert_eq!(reader.read_budget.as_ref().unwrap().free(), credit);
        }
    }

    #[test]
    fn funded_header_profile_counts_only_successful_overlap() {
        let fixture = RangeFixture::new(vec![53; 32_768]);
        let reader = funded_reader(&fixture.io, 32_768, 65_536);
        read_profile::set_enabled(true);
        reader
            .get_read(8)
            .unwrap()
            .read_exact(&mut [0; 16])
            .unwrap();
        reader.get_bytes(4, 16_000).unwrap();
        reader
            .get_read(8)
            .unwrap()
            .read_exact(&mut [0; 16])
            .unwrap();
        reader.get_bytes(24, 39).unwrap();
        reader
            .get_read(8)
            .unwrap()
            .read_exact(&mut [0; 16])
            .unwrap();
        fixture
            .fail_next
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(reader.get_bytes(4, 16_000).is_err());
        read_profile::set_enabled(false);
        let profile = read_profile::parquet_ranges(true);
        assert_eq!(profile.exact_reused_bytes, 39);
        assert_eq!(profile.exact_reread_bytes, 8192);
    }

    #[test]
    fn funded_header_suffix_failure_is_terminal_and_releases_both_claims() {
        let fixture = RangeFixture::new(vec![19; 32_768]);
        let reader = funded_reader(&fixture.io, 32_768, 65_536);
        reader
            .get_read(4)
            .unwrap()
            .read_exact(&mut [0; 20])
            .unwrap();
        fixture
            .fail_next
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(reader.get_bytes(24, 16_000).is_err());
        assert!(reader.get_bytes(24, 16_000).is_err());
        assert_eq!(fixture.ranges(), [4..8196, 8196..16_024]);
        assert_eq!(reader.read_budget.as_ref().unwrap().free(), 65_536);
    }

    #[test]
    fn projected_pages_coalesce_without_fetching_the_adjacent_column() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, false),
        ]));
        let ids = (0..256).collect::<Vec<i64>>();
        let pad = (0..256).map(|id| format!("{id:0>512}")).collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(pad)),
            ],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(64))
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let metadata =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&data)).unwrap();
        let mut unprojected = Vec::new();
        let mut projected = Vec::new();
        for group in metadata.metadata().row_groups() {
            let bounds = |index| {
                let (start, len) = group.column(index).byte_range();
                usize::try_from(start).unwrap()..usize::try_from(start + len).unwrap()
            };
            projected.push(bounds(0));
            unprojected.push(bounds(1));
        }
        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(128 << 10)));
        let mut rows = ParquetRows::open_internal(
            &fixture.io,
            "data",
            &["id"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut got = Vec::new();
        while rows.advance().unwrap() {
            got.push(rows.value(0));
        }
        assert_eq!(
            got,
            ids.into_iter().map(CellValue::Int64).collect::<Vec<_>>()
        );
        let ranges = fixture.ranges();
        let gets = ranges.len();
        let bytes: usize = ranges.iter().map(std::ops::Range::len).sum();
        let tiny_gets = ranges.iter().filter(|range| range.len() <= 4).count();
        eprintln!("projection wire sample gets={gets} bytes={bytes} tiny_gets={tiny_gets}");
        let data_ranges = ranges
            .iter()
            .filter(|range| {
                projected
                    .iter()
                    .any(|chunk| range.start < chunk.end && chunk.start < range.end)
            })
            .collect::<Vec<_>>();
        let actual: usize = data_ranges.iter().map(|range| range.len()).sum();
        let expected: usize = projected.iter().map(std::ops::Range::len).sum();
        assert_eq!(actual, expected, "duplicate or missing projected bytes");
        assert!(!ranges.iter().any(|range| unprojected
            .iter()
            .any(|chunk| range.start < chunk.end && chunk.start < range.end)));
        assert!(
            data_ranges.len() <= projected.len(),
            "expected one GET per small projected chunk, saw {} for {} chunks",
            data_ranges.len(),
            projected.len()
        );
    }

    // Compare demand exposed up front by the locked Arrow push decoder
    // with bytes actually consumed by the current synchronous reader.
    /// Joins ranges that touch. They must not overlap.
    fn adjacent_runs(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
        ranges.sort_unstable_by_key(|range| range.start);
        let mut runs: Vec<Range<u64>> = Vec::new();
        for range in ranges {
            if let Some(previous) = runs.last_mut() {
                assert!(previous.end <= range.start);
                if previous.end == range.start {
                    previous.end = range.end;
                    continue;
                }
            }
            runs.push(range);
        }
        runs
    }

    fn build_push(
        metadata: &Arc<ParquetMetaData>,
        mask: &ProjectionMask,
        limit: Option<usize>,
    ) -> parquet::arrow::push_decoder::ParquetPushDecoder {
        let builder = parquet::arrow::push_decoder::ParquetPushDecoderBuilder::try_new_decoder(
            metadata.clone(),
        )
        .unwrap()
        .with_projection(mask.clone())
        .with_batch_size(1024);
        match limit {
            Some(limit) => builder.with_limit(limit),
            None => builder,
        }
        .build()
        .unwrap()
    }

    /// Three row groups of three integer columns in pages of 128 rows, behind
    /// a server that records the ranges asked of it.
    struct DemandCase {
        group_rows: usize,
        batch: arrow::record_batch::RecordBatch,
        data: Bytes,
        reader: ParquetRecordBatchReaderBuilder<Bytes>,
        metadata: Arc<ParquetMetaData>,
        indexed: Arc<ParquetMetaData>,
        fixture: RangeFixture,
        cache: &'static BlockCache,
    }

    /// What the synchronous reader and the push decoder asked for the first
    /// batch of two columns.
    struct FirstDemand<'a> {
        columns: [usize; 2],
        names: &'a [String; 2],
        offset: i64,
        mask: ProjectionMask,
        wire: &'a [Range<usize>],
        baseline_start: usize,
        first_batch_reads: &'a [Range<usize>],
        due: &'a [Range<u64>],
        first: &'a arrow::record_batch::RecordBatch,
        actual: usize,
        proposed: u64,
    }

    impl DemandCase {
        fn new(group_rows: usize) -> Self {
            use arrow::array::Int64Array;
            use parquet::file::metadata::PageIndexPolicy;
            use parquet::file::properties::WriterProperties;

            let n = group_rows * 3;
            let values = 0..i64::try_from(n).unwrap();
            let column = |offset| -> arrow::array::ArrayRef {
                std::sync::Arc::new(Int64Array::from_iter_values(
                    values.clone().map(|v| v + offset),
                ))
            };
            let batch = arrow::record_batch::RecordBatch::try_from_iter([
                ("id", column(0)),
                ("score", column(10)),
                ("other", column(20)),
            ])
            .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(group_rows))
                .set_data_page_row_count_limit(128)
                .set_write_batch_size(128)
                .set_dictionary_enabled(false)
                .build();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))
                    .unwrap();
            writer.write(&batch).unwrap();
            let data = Bytes::from(writer.into_inner().unwrap());
            let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
            let metadata = reader.metadata().clone();
            let indexed = ParquetRecordBatchReaderBuilder::try_new_with_options(
                data.clone(),
                ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Required),
            )
            .unwrap()
            .metadata()
            .clone();
            assert_eq!(metadata.num_row_groups(), 3);
            let fixture = RangeFixture::new(data.to_vec());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            Self {
                group_rows,
                batch,
                data,
                reader,
                metadata,
                indexed,
                fixture,
                cache,
            }
        }

        fn ranges_for(&self, columns: [usize; 2]) -> [Range<u64>; 2] {
            let first_group = self.metadata.row_group(0);
            columns.map(|i| {
                let (start, len) = first_group.column(i).byte_range();
                start..start + len
            })
        }

        /// Reads the first 1024 rows through the cursor. Returns how many
        /// ranges the open itself asked for.
        fn read_first_rows(&self, names: &[String; 2], offset: i64) -> usize {
            let case = self;
            let mut current = ParquetRows::open_internal(
                &case.fixture.io,
                "data",
                &[&names[0], &names[1]],
                RowDeletes::default(),
                None,
                case.cache,
                None,
            )
            .unwrap();
            let after_footer = case.fixture.ranges().len();
            for row in 0..1024 {
                assert!(current.advance().unwrap());
                assert_eq!(current.value(0), CellValue::Int64(row));
                assert_eq!(current.value(1), CellValue::Int64(row + offset));
            }
            drop(current);
            after_footer
        }

        fn first_batch_demand(&self, columns: [usize; 2]) {
            use arrow::array::Int64Array;
            use parquet::DecodeResult;

            let case = self;
            let names = columns.map(|i| case.batch.schema().field(i).name().clone());
            let baseline_start = case.fixture.ranges().len();
            let offset = if columns[1] == 1 { 10 } else { 20 };
            let after_footer = case.read_first_rows(&names, offset);
            let wire = case.fixture.ranges();
            let first_batch_reads = &wire[after_footer..];

            // The adapter receives already-parsed footer metadata. Count
            // data ranges separately from opening the file in both paths.
            let mask = ProjectionMask::roots(case.reader.parquet_schema(), columns);
            let mut push = build_push(&case.metadata, &mask, None);
            let DecodeResult::NeedsData(due) = push.try_decode().unwrap() else {
                panic!("expected a demand set before the first batch");
            };
            let expected = case.ranges_for(columns);
            assert_eq!(due, expected);
            let adjacent = due[0].end == due[1].start;
            assert_eq!(adjacent, columns[1] == 1);
            assert!(first_batch_reads.iter().all(|r| expected
                .iter()
                .any(|span| span.start <= r.start as u64 && r.end as u64 <= span.end)));
            let candidate =
                RangedReader::new(&case.fixture.io, case.cache, "data", case.data.len() as u64);
            let bytes = due
                .iter()
                .map(|range| {
                    Bytes::from(
                        candidate
                            .fetch(range.clone(), ParquetRangePath::Exact)
                            .unwrap(),
                    )
                })
                .collect();
            push.push_ranges(due.clone(), bytes).unwrap();
            let DecodeResult::Data(first) = push.try_decode().unwrap() else {
                panic!("expected the first batch after supplying the demand set");
            };
            assert_eq!(first.num_rows(), 1024);
            for (index, source) in columns.into_iter().enumerate() {
                let actual = first
                    .column(index)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let want = case
                    .batch
                    .column(source)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(actual.values().as_ref(), &want.values()[..1024]);
            }
            let actual: usize = first_batch_reads.iter().map(std::ops::Range::len).sum();
            let proposed: u64 = due.iter().map(|r| r.end - r.start).sum();
            if case.group_rows == 1024 {
                assert_eq!(proposed, u64::try_from(actual).unwrap());
                assert!(first_batch_reads.len() > due.len());
            } else {
                case.indexed_first_batch_demand(&FirstDemand {
                    columns,
                    names: &names,
                    offset,
                    mask,
                    wire: &wire,
                    baseline_start,
                    first_batch_reads,
                    due: &due,
                    first: &first,
                    actual,
                    proposed,
                });
            }
            eprintln!(
            "C.2 trace group_rows={} columns={columns:?} sync_ranges={} sync_bytes={actual} push_ranges={} push_bytes={proposed} exact_union_ranges={}",
            case.group_rows,
            first_batch_reads.len(),
            due.len(),
            if adjacent { 1 } else { due.len() },
        );
        }

        /// With small pages the reader asks for less than whole chunks.
        fn indexed_first_batch_demand(&self, seen: &FirstDemand<'_>) {
            use parquet::DecodeResult;

            let case = self;
            assert!(seen.proposed > u64::try_from(seen.actual).unwrap());
            let page_index = case.indexed.page_index_for_row_group(0);
            for col in seen.columns {
                assert_eq!(page_index.page_locations(col).unwrap().len(), 32);
            }

            // Neither a loaded offset index alone nor a limit without
            // one narrows a full-chunk demand for this decoder.
            for (metadata, limit) in [(&case.indexed, None), (&case.metadata, Some(1024))] {
                let DecodeResult::NeedsData(ranges) = build_push(metadata, &seen.mask, limit)
                    .try_decode()
                    .unwrap()
                else {
                    panic!("expected full-chunk demand");
                };
                assert_eq!(ranges, seen.due);
            }

            // An explicit row limit with a loaded index exposes the
            // first eight pages per column. The remaining pages of
            // each chunk separate the two runs even for neighbors.
            let mut limited = build_push(&case.indexed, &seen.mask, Some(1024));
            let DecodeResult::NeedsData(pages) = limited.try_decode().unwrap() else {
                panic!("expected first-batch page demand");
            };
            assert_eq!(pages.len(), 16);
            let runs = adjacent_runs(pages.clone());
            assert_eq!(runs.len(), 2);
            assert_eq!(
                runs,
                adjacent_runs(
                    seen.first_batch_reads
                        .iter()
                        .map(|range| range.start as u64..range.end as u64)
                        .collect()
                )
            );
            let parts = pages
                .iter()
                .map(|range| {
                    case.data.slice(
                        usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap(),
                    )
                })
                .collect();
            limited.push_ranges(pages, parts).unwrap();
            let DecodeResult::Data(batch) = limited.try_decode().unwrap() else {
                panic!("expected the selected pages to decode the first batch");
            };
            assert_eq!(&batch, seen.first);
            assert!(matches!(
                limited.try_decode().unwrap(),
                DecodeResult::Finished
            ));

            // The FDW consumer can stop after its first row without
            // telling this reader an output limit. Its enabled path
            // must preserve the original wire demand on these groups.
            let mut io = case.fixture.io.clone();
            io.read_coalescing = true;
            let enabled_start = case.fixture.ranges().len();
            let mut enabled = ParquetRows::open_internal(
                &io,
                "data",
                &[&seen.names[0], &seen.names[1]],
                RowDeletes::default(),
                None,
                case.cache,
                None,
            )
            .unwrap();
            assert!(enabled.advance().unwrap());
            assert_eq!(enabled.value(0), CellValue::Int64(0));
            assert_eq!(enabled.value(1), CellValue::Int64(seen.offset));
            drop(enabled);
            assert_eq!(
                &case.fixture.ranges()[enabled_start..],
                &seen.wire[seen.baseline_start..]
            );

            eprintln!(
                "C.2 indexed first-batch trace columns={:?} page_runs={} page_bytes={}",
                seen.columns,
                runs.len(),
                seen.actual
            );
        }
    }

    #[test]
    fn push_decoder_range_demand_for_first_batch() {
        for group_rows in [1024, 4096] {
            let case = DemandCase::new(group_rows);
            for columns in [[0, 1], [0, 2]] {
                case.first_batch_demand(columns);
            }
        }
    }

    #[test]
    fn experimental_ranges_fetch_only_the_continued_group() {
        let bytes = advance_failure_fixture(3072);
        let meta =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&bytes)).unwrap();
        let group = meta.metadata().row_group(1);
        let (start, _) = group.column(0).byte_range();
        let (end_start, end_size) = group.column(1).byte_range();
        let expected =
            usize::try_from(start).unwrap()..usize::try_from(end_start + end_size).unwrap();
        let fixture = RangeFixture::new(bytes);
        let mut io = fixture.io.clone();
        let read = |io: &StorageIo, rows_to_read| {
            let before = fixture.ranges().len();
            let mut rows = ParquetRows::open_internal(
                io,
                "data",
                &["id", "score"],
                RowDeletes::default(),
                None,
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            for row in 0..rows_to_read {
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(0), CellValue::Int64(row));
                assert_eq!(rows.value(1), CellValue::Int64(row));
            }
            fixture.ranges()[before..].to_vec()
        };
        let ordinary = read(&io, 1);
        io.read_coalescing = true;
        assert_eq!(read(&io, 1), ordinary);
        let ranges = read(&io, 2048);
        let group_ranges: Vec<_> = ranges
            .into_iter()
            .filter(|r| r.start < expected.end && r.end > expected.start)
            .collect();
        assert_eq!(group_ranges, vec![expected]);
    }

    /// Files of real writers whose filters lack values; the program beside each
    /// wrote it. Those of `empty` hold nothing. `half` of Arrow for Go lacks 98
    /// alone, and `half` of parquet-go most values. Both hold their bounds.
    #[test]
    fn bloom_filters_of_faulty_writers_do_not_decide() {
        let empty = &include_bytes!("../tests/fixtures/arrow_go_18_7/empty.parquet")[..];
        let arrow = &include_bytes!("../tests/fixtures/arrow_go_18_7/half.parquet")[..];
        let other = &include_bytes!("../tests/fixtures/parquet_go_0_32/half.parquet")[..];
        for (name, bytes, value, want) in [
            ("empty", empty, 98_i64, 20),
            ("empty", empty, 100, 20),
            ("arrow", arrow, 98, 2),
            ("arrow", arrow, 100, 20),
            ("other", other, 98, 2),
            ("other", other, 1000, 2),
        ] {
            let fixture = RangeFixture::new(bytes.to_vec());
            let mut rows = ParquetRows::open_internal(
                &fixture.io,
                "data",
                &["n"],
                RowDeletes::default(),
                Some(&ScanPredicate::Eq {
                    field: "n".into(),
                    value: value.into(),
                }),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view.live_idx.len();
            }
            assert_eq!(found, want, "{name} {value}");
        }
    }

    #[derive(Clone, Copy)]
    struct BloomCase<'a> {
        writer: &'a str,
        /// Keys of the footer.
        marks: &'a [&'a str],
        statistics: bool,
        /// Values the filters lack, by their place in the group.
        lacks: &'a [i64],
    }

    // Group g of four has 4g, 4g + 20, up to 4g + 1,260, each in 32 rows,
    // behind a column that has one value.
    fn bloom_value(group: i64, place: i64) -> i64 {
        place * 20 + group * 4
    }

    /// Four groups whose filters on `a` are rewritten to hold all but the
    /// values the case says they lack.
    fn bloom_file(case: &BloomCase) -> RangeFixture {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::bloom_filter::Sbbf;
        use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
        use parquet::file::properties::{BloomFilterPosition, EnabledStatistics, WriterProperties};

        let a = Int64Array::from_iter_values((0..8192).map(|n| bloom_value(n / 2048, n % 64)));
        let one = Int64Array::from_iter_values((0..8192).map(|_| 5));
        let batch = RecordBatch::try_from_iter([
            ("one", Arc::new(one) as ArrayRef),
            ("a", Arc::new(a) as _),
        ])
        .unwrap();
        let statistics = if case.statistics {
            EnabledStatistics::Chunk
        } else {
            EnabledStatistics::None
        };
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2048))
            .set_dictionary_enabled(false)
            .set_statistics_enabled(statistics)
            .set_column_bloom_filter_enabled("a".into(), true)
            .set_column_bloom_filter_max_ndv("a".into(), 128)
            .set_column_bloom_filter_fpp("a".into(), 0.00001)
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_created_by(case.writer.to_owned())
            .set_key_value_metadata(Some(
                case.marks
                    .iter()
                    .map(|key| KeyValue::new((*key).to_owned(), String::from("{}")))
                    .collect(),
            ))
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let mut bytes = writer.into_inner().unwrap();
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes.clone()))
            .unwrap();
        for (group, columns) in (0..).zip(metadata.row_groups()) {
            let start = usize::try_from(columns.column(1).bloom_filter_offset().unwrap()).unwrap();
            let length = usize::try_from(columns.column(1).bloom_filter_length().unwrap()).unwrap();
            let block = &mut bytes[start..start + length];
            // The header is shorter than the smallest filter.
            let bits = length - (1 << length.ilog2());
            block[bits..].fill(0);
            let mut filter = Sbbf::from_bytes(block).unwrap();
            for place in (0..64).filter(|place| !case.lacks.contains(place)) {
                filter.insert(&bloom_value(group, place));
            }
            let mut changed = Vec::new();
            filter.write(&mut changed).unwrap();
            block.copy_from_slice(&changed);
        }
        RangeFixture::new(bytes)
    }

    /// Only a filter that holds the bounds of its group decides, in a file
    /// whose writer is known to put every value into it.
    #[test]
    fn a_bloom_filter_that_may_lack_values_does_not_decide() {
        let read = |fixture: &RangeFixture, value: i64| {
            let mut rows = ParquetRows::open_internal(
                &fixture.io,
                "data",
                &["one", "a"],
                RowDeletes::default(),
                Some(&ScanPredicate::Eq {
                    field: "a".into(),
                    value: value.into(),
                }),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view.live_idx.len();
            }
            (rows.row_groups_pruned, found)
        };
        let check = |case: BloomCase, decides: bool| {
            let fixture = bloom_file(&case);
            let name = (case.writer, case.marks, case.statistics, case.lacks);
            // 784 is in the second group alone, 778 in none. Both lie within
            // the bounds of every group.
            let (one, none) = if decides { (3, 4) } else { (0, 0) };
            assert_eq!(read(&fixture, 784), (one, 32), "{name:?}");
            assert_eq!(read(&fixture, 778), (none, 0), "{name:?}");
        };
        let good = BloomCase {
            writer: TRUSTED_WRITER,
            marks: &[],
            statistics: true,
            lacks: &[],
        };
        let all: Vec<i64> = (0..64).collect();
        for lacks in [&all[..], &[0, 39], &[63, 39]] {
            check(BloomCase { lacks, ..good }, false);
        }
        check(
            BloomCase {
                statistics: false,
                ..good
            },
            false,
        );
        check(good, true);
        for writer in [
            "parquet-go version 18.7.0",
            "parquet-mr version 1.18.2",
            // Its tool `parquet-concat` copies filters of any writer.
            "parquet-rs version 60.1.0",
            "",
        ] {
            check(BloomCase { writer, ..good }, false);
        }
        let java = BloomCase {
            writer: "parquet-mr version 1.18.2",
            marks: &["iceberg.schema"],
            ..good
        };
        check(java, true);
        check(
            BloomCase {
                lacks: &[0, 39],
                ..java
            },
            false,
        );
        check(
            BloomCase {
                marks: &["iceberg.schema", "original.created.by"],
                ..java
            },
            false,
        );
    }

    /// The Bloom filters of one column say nothing about the other part of an
    /// OR, and decide beside it below an AND.
    #[test]
    fn a_bloom_filter_does_not_decide_for_the_other_part_of_an_or() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        let a = Int64Array::from_iter_values((0..8192).map(|n| n % 64 * 20));
        let b =
            Int64Array::from_iter_values((0..8192).map(
                |n| {
                    if n == 5000 {
                        777
                    } else {
                        n % 1000 * 2
                    }
                },
            ));
        let batch =
            RecordBatch::try_from_iter([("a", Arc::new(a) as ArrayRef), ("b", Arc::new(b) as _)])
                .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2048))
            .set_dictionary_enabled(false)
            .set_column_bloom_filter_enabled("a".into(), true)
            .set_column_bloom_filter_max_ndv("a".into(), 128)
            .set_column_bloom_filter_fpp("a".into(), 0.00001)
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_created_by(TRUSTED_WRITER.to_owned())
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let fixture = RangeFixture::new(writer.into_inner().unwrap());
        let equal = |field: &str, value: i64| ScanPredicate::Eq {
            field: field.into(),
            value: value.into(),
        };
        // No row has `a` = 778, which lies within the bounds of every group.
        let parts = vec![equal("a", 778), equal("b", 777)];
        for (predicate, want) in [
            (equal("a", 778), (4, 0)),
            (ScanPredicate::And(parts.clone()), (4, 0)),
            (ScanPredicate::Or(parts), (0, 1)),
        ] {
            let mut rows = ParquetRows::open_internal(
                &fixture.io,
                "data",
                &["a", "b"],
                RowDeletes::default(),
                Some(&predicate),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view.live_idx.len();
            }
            assert_eq!((rows.row_groups_pruned, found), want, "{predicate:?}");
        }
    }

    /// Text decides by the bytes of the constant, an OR of equalities on one
    /// column as a list, and an AND by the first column that has filters.
    #[test]
    fn a_bloom_filter_decides_for_text() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::datatypes::DataType;
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        // Four groups. Each holds `k000` to `k998`, even ones only; the third
        // holds the odd `k777` and a text beyond ASCII as well, the first and the
        // third the empty text: were only one group left, no filter were asked.
        let text = |n: usize| match n {
            5000 => Some("k777".to_owned()),
            5001 => Some("k7\u{e9}".to_owned()),
            5002 => None,
            1003 | 5003 => Some(String::new()),
            _ => Some(format!("k{:03}", n % 500 * 2)),
        };
        let column = Arc::new(StringArray::from_iter((0..8192).map(text))) as ArrayRef;
        let file = |stored: &DataType| {
            let column = arrow::compute::cast(&column, stored).unwrap();
            let batch = RecordBatch::try_from_iter([("t", column.clone()), ("bare", column)]);
            let batch = batch.unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2048))
                .set_dictionary_enabled(false)
                .set_column_bloom_filter_enabled("t".into(), true)
                .set_column_bloom_filter_max_ndv("t".into(), 600)
                .set_column_bloom_filter_fpp("t".into(), 0.0001)
                .set_bloom_filter_position(BloomFilterPosition::End)
                .set_created_by(TRUSTED_WRITER.to_owned())
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            RangeFixture::new(writer.into_inner().unwrap())
        };
        let files = [DataType::Utf8, DataType::LargeUtf8].map(|stored| (file(&stored), stored));
        let equal = |field: &str, value: &str| ScanPredicate::Eq {
            field: field.into(),
            value: value.into(),
        };
        let or = |parts: &[ScanPredicate]| ScanPredicate::Or(parts.to_vec());
        let and = |parts: &[ScanPredicate]| ScanPredicate::And(parts.to_vec());
        let null = || ScanPredicate::IsNull { field: "t".into() };
        let below = ScanPredicate::Lt {
            field: "t".into(),
            value: "k002".into(),
        };
        // A row whose text is NULL is left to the host: one in the third group.
        for (predicate, want) in [
            (equal("t", "k777"), (3, 2)),
            (equal("t", "k7\u{e9}"), (3, 2)),
            (equal("t", ""), (2, 3)),
            // The same letters, longer, shorter, or none of them.
            (equal("t", "k775"), (4, 0)),
            (equal("t", "k7"), (4, 0)),
            (equal("t", "k1000"), (4, 0)),
            (equal("t", "k100"), (0, 18)),
            (or(&[equal("t", "k777"), equal("t", "k779")]), (3, 2)),
            (or(&[equal("t", "k771"), equal("t", "k779")]), (4, 0)),
            (or(&[equal("t", "k771"), equal("t", "k100")]), (0, 18)),
            // An IN as the host writes it.
            (
                crate::scan::predicate_from_json(&serde_json::json!({"and": [{"or": [
                    {"op": "eq", "field": "t", "value": "k777"},
                    {"op": "eq", "field": "t", "value": "k779"},
                ]}]}))
                .unwrap(),
                (3, 2),
            ),
            // Each of these holds for rows the filters of `t` know nothing of.
            (or(&[equal("t", "k771"), equal("bare", "k777")]), (0, 2)),
            (or(&[equal("t", "k771"), below.clone()]), (0, 19)),
            (or(&[equal("t", "k771"), null()]), (0, 1)),
            (
                or(&[equal("t", "k771"), and(&[equal("t", "k100")])]),
                (0, 18),
            ),
            (ScanPredicate::Or(vec![]), (0, 8192)),
            // `bare` has no filters; `t` has.
            (and(&[equal("bare", "k777"), equal("t", "k777")]), (3, 2)),
            (and(&[equal("t", "k777"), equal("bare", "k777")]), (3, 2)),
            (equal("bare", "k777"), (0, 2)),
        ] {
            for (fixture, stored) in &files {
                let mut rows = ParquetRows::open_internal(
                    &fixture.io,
                    "data",
                    &["t", "bare"],
                    RowDeletes::default(),
                    Some(&predicate),
                    Box::leak(Box::new(BlockCache::new(0))),
                    None,
                )
                .unwrap();
                let mut found = 0;
                while let Some(view) = rows.next_batch().unwrap() {
                    found += view.live_idx.len();
                }
                assert_eq!(
                    (rows.row_groups_pruned, found),
                    want,
                    "{stored} {predicate:?}"
                );
            }
        }
    }

    /// Filters as Iceberg writers lay them out: behind the last group, those
    /// of all columns of one group side by side, and far larger than the
    /// 64 KiB that one read once was limited to.
    #[test]
    fn a_bloom_filter_of_a_common_size_and_place_decides() {
        use crate::published_reader::{RangeAdmission, ReadCancellation};
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        const ROWS: usize = 40_000;
        let bytes_of = |groups: usize, width: usize, distinct: u64| {
            // Even numbers, each in every group, and texts made of them.
            let numbers = |group: usize| (0..ROWS).map(move |n| (n * 7919 + group) % ROWS * 2);
            let batches: Vec<_> = (0..groups)
                .map(|group| {
                    let text = numbers(group).map(|n| Some(format!("{n:0width$}")));
                    let number = numbers(group).map(|n| i64::try_from(n).unwrap());
                    RecordBatch::try_from_iter([
                        ("t", Arc::new(StringArray::from_iter(text)) as ArrayRef),
                        ("n", Arc::new(Int64Array::from_iter_values(number)) as _),
                    ])
                    .unwrap()
                })
                .collect();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(ROWS))
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(64 * 1024)
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_max_ndv(distinct)
                .set_bloom_filter_fpp(0.01)
                .set_bloom_filter_position(BloomFilterPosition::End)
                .set_created_by(TRUSTED_WRITER.to_owned())
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batches[0].schema(), Some(properties)).unwrap();
            for batch in &batches {
                writer.write(batch).unwrap();
            }
            writer.into_inner().unwrap()
        };
        let file = |groups, width, distinct| RangeFixture::new(bytes_of(groups, width, distinct));
        let read_with = |io: &StorageIo, fixture: &RangeFixture, predicate: &ScanPredicate| {
            let before = fixture.ranges().len();
            let mut rows = ParquetRows::open_internal(
                io,
                "data",
                &["t", "n"],
                RowDeletes::default(),
                Some(predicate),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view.live_idx.len();
            }
            let bytes: usize = fixture.ranges()[before..]
                .iter()
                .map(ExactSizeIterator::len)
                .sum();
            (rows.row_groups_pruned, found, bytes)
        };
        let read = |fixture: &RangeFixture, predicate: &ScanPredicate| {
            read_with(&fixture.io, fixture, predicate)
        };
        let text = |n: usize, width: usize| ScanPredicate::Eq {
            field: "t".into(),
            value: format!("{n:0width$}").into(),
        };
        let number = |n: i64| ScanPredicate::Eq {
            field: "n".into(),
            value: n.into(),
        };
        // Three groups, whose filters take 64 KiB each.
        let many = file(3, 40, ROWS as u64);
        let (pruned, found, bytes) = read(&many, &text(777, 40));
        assert_eq!((pruned, found), (3, 0));
        let (_, found, all) = read(&many, &text(778, 40));
        assert_eq!(found, 3);
        assert!(bytes * 4 < all, "{bytes} of {all}");
        // They and those of `n` between lie within 1 MiB, not within 256 KiB: a
        // host that admits no such range gets them in several.
        for (kib, slots) in [(1024, 1), (256, 1), (256, 4)] {
            let owner = RangeAdmission::new(2, kib * 1024).unwrap();
            let token = ReadCancellation::default().with_range_admission(&owner);
            let mut io = many.io.clone().with_cancellation(token);
            io.range_prefetch_concurrency = slots;
            assert_eq!(read_with(&io, &many, &text(777, 40)).0, 3, "{kib}");
            let (pruned, found, _) = read_with(&io, &many, &text(778, 40));
            assert_eq!((pruned, found), (0, 3), "{kib}");
        }
        // A group without a filter is read, and the others are still decided.
        let partly = without_filter(bytes_of(3, 40, ROWS as u64), 1, "t");
        let partly = RangeFixture::new(partly);
        assert_eq!(read(&partly, &text(777, 40)).0, 2);
        let (pruned, found, _) = read(&partly, &text(778, 40));
        assert_eq!((pruned, found), (0, 3));
        // One group.
        assert_eq!(read(&file(1, 40, ROWS as u64), &text(777, 40)).0, 1);
        // One small group is read without asking: the request could save little.
        assert_eq!(read(&file(1, 10, ROWS as u64), &text(777, 10)).0, 0);
        // The filters of `n` are more than a quarter of its values here.
        assert_eq!(read(&file(3, 6, 4 * ROWS as u64), &number(777)).0, 0);
    }

    /// The same file, but its footer names no filter for one column of a group.
    fn without_filter(data: Vec<u8>, group: usize, name: &str) -> Vec<u8> {
        let data = Bytes::from(data);
        let md = ArrowReaderMetadata::load(&data, ArrowReaderOptions::new()).unwrap();
        let md = md.metadata();
        let groups = md.row_groups().iter().enumerate().map(|(number, meta)| {
            let columns = meta.columns().iter().map(|column| {
                let named = column.column_descr().name() == name;
                let mut column = column.clone().into_builder();
                if number == group && named {
                    column = column.set_bloom_filter_offset(None);
                    column = column.set_bloom_filter_length(None);
                }
                column.build().unwrap()
            });
            let meta = meta.clone().into_builder();
            meta.set_column_metadata(columns.collect()).build().unwrap()
        });
        let changed = ParquetMetaData::new(md.file_metadata().clone(), groups.collect());
        let footer = u32::from_le_bytes(data[data.len() - 8..][..4].try_into().unwrap());
        let mut bytes = data[..data.len() - 8 - footer as usize].to_vec();
        parquet::file::metadata::ParquetMetaDataWriter::new(&mut bytes, &changed)
            .finish()
            .unwrap();
        bytes
    }

    /// Of two conditions the one whose filters speak of more groups is asked,
    /// in whatever order they come.
    #[test]
    fn a_partly_filtered_column_does_not_displace_a_full_one() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        let file = |rows: usize| {
            let texts = (0..3 * rows).map(|n| format!("{:040}", n * 7919 % rows * 2));
            let texts: ArrayRef = Arc::new(StringArray::from_iter_values(texts));
            let batch = RecordBatch::try_from_iter([("a", texts.clone()), ("b", texts)]).unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows))
                .set_dictionary_enabled(false)
                .set_compression(parquet::basic::Compression::UNCOMPRESSED)
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_position(BloomFilterPosition::End)
                .set_created_by(TRUSTED_WRITER.to_owned())
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        };
        let is = |field: &str, n: usize| ScanPredicate::Eq {
            field: field.into(),
            value: format!("{n:040}").into(),
        };
        let absent = |field: &str| is(field, 777);
        let partly = RangeFixture::new(without_filter(file(40_000), 1, "a"));
        // Less than 1 MiB in all groups: worth one condition, not another.
        let small = RangeFixture::new(file(7_000));
        let second = ScanPredicate::And(vec![is("a", 778), absent("b")]);
        for (fixture, predicate, skipped) in [
            (&partly, absent("a"), 2),
            (&partly, absent("b"), 3),
            (
                &partly,
                ScanPredicate::And(vec![absent("a"), absent("b")]),
                3,
            ),
            (
                &partly,
                ScanPredicate::And(vec![absent("b"), absent("a")]),
                3,
            ),
            (&partly, second.clone(), 3),
            (&small, second.clone(), 0),
            (&small, absent("b"), 3),
        ] {
            let rows = ParquetRows::open_internal(
                &fixture.io,
                "data",
                &["a", "b"],
                RowDeletes::default(),
                Some(&predicate),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            assert_eq!(rows.row_groups_pruned, skipped, "{predicate:?}");
        }
    }

    /// Two conditions are asked. First the one whose filters speak of the most
    /// groups, then the one with the fewest requests, then the first in the
    /// statement.
    #[test]
    fn a_second_condition_is_asked_for_the_groups_left() {
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        const ROWS: usize = 150_000;
        // The filters of all columns lie side by side: one request for those of
        // the wide `t` and `u`, one for each of `n`.
        let numbers = || (0..3 * ROWS).map(|n| i64::try_from(n * 7919 % ROWS * 2).unwrap());
        let texts = StringArray::from_iter_values(numbers().map(|n| format!("{n:040}")));
        let texts: ArrayRef = Arc::new(texts);
        let batch = RecordBatch::try_from_iter([
            ("t", texts.clone()),
            ("n", Arc::new(Int64Array::from_iter_values(numbers())) as _),
            ("u", texts),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS))
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_fpp(0.01)
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_created_by(TRUSTED_WRITER.to_owned())
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let data = Bytes::from(bytes.clone());
        let full = RangeFixture::new(bytes.clone());
        let partly = RangeFixture::new(without_filter(bytes, 1, "t"));
        let text = |field: &str, n: i64| ScanPredicate::Eq {
            field: field.into(),
            value: format!("{n:040}").into(),
        };
        let number = |n: i64| ScanPredicate::Eq {
            field: "n".into(),
            value: n.into(),
        };
        // Groups skipped, and requests for filters.
        let read = |fixture: &RangeFixture, parts: Vec<ScanPredicate>| {
            let before = fixture.ranges().len();
            let rows = ParquetRows::open_internal(
                &fixture.io,
                "data",
                &["t", "n", "u"],
                RowDeletes::default(),
                Some(&ScanPredicate::And(parts)),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let filters = |range: &std::ops::Range<usize>| range.len() > 100 * 1024;
            let ranges = fixture.ranges();
            let asked = ranges[before..].iter().filter(|range| filters(range));
            (rows.row_groups_pruned, asked.count())
        };
        // Odd values are in no group, even ones in each.
        let (no, yes) = (777, 778);
        assert_eq!(read(&full, vec![text("t", no)]), (3, 1));
        assert_eq!(read(&full, vec![number(no)]), (3, 3));
        for (t, n, expected) in [(no, yes, (3, 1)), (no, no, (3, 1)), (yes, no, (3, 4))] {
            assert_eq!(read(&full, vec![text("t", t), number(n)]), expected);
            assert_eq!(read(&full, vec![number(n), text("t", t)]), expected);
        }
        // The first of equals, and one column once.
        assert_eq!(read(&full, vec![text("t", no), text("u", yes)]), (3, 1));
        assert_eq!(read(&full, vec![text("t", yes), text("u", no)]), (3, 2));
        assert_eq!(read(&full, vec![text("t", yes), text("t", no)]), (0, 1));
        // No third condition.
        let three = vec![text("t", yes), text("u", yes), number(no)];
        assert_eq!(read(&full, three), (0, 2));
        // All requests of a file share one budget: here two groups of `n` remain.
        let md = ArrowReaderMetadata::load(&data, ArrowReaderOptions::new()).unwrap();
        let filter = |group: usize, column: usize| {
            let column = md.metadata().row_group(group).column(column);
            let start = u64::try_from(column.bloom_filter_offset().unwrap()).unwrap();
            start..start + u64::try_from(column.bloom_filter_length().unwrap()).unwrap()
        };
        let (texts, one) = (filter(0, 0).start..filter(2, 0).end, filter(0, 1));
        let ranged = RangedReader::new(
            &full.io,
            Box::leak(Box::new(BlockCache::new(0))),
            "data",
            data.len() as u64,
        );
        ranged.ahead.footer_start.set(data.len() as u64).unwrap();
        let keep = |second: ScanPredicate, budget: u64| {
            let mut keep = vec![0, 1, 2];
            membership::prune(
                &ranged,
                md.metadata(),
                md.schema(),
                &["t", "n", "u"],
                FilePredicates::new(Some(&text("t", yes)), Some(&second)),
                &mut keep,
                budget,
            )
            .unwrap();
            keep
        };
        let texts = texts.end - texts.start;
        let two = texts + 2 * (one.end - one.start);
        assert_eq!(keep(number(no), two), [2]);
        // One request for `u` would exceed it too.
        assert_eq!(keep(text("u", no), two), [2]);
        // All of `n` in three requests come before two groups of `t` in one.
        assert_eq!(read(&partly, vec![text("t", no), number(no)]), (3, 3));
    }

    /// Several requests for filters are on their way together, as many as the
    /// scan has slots, and their bytes come back in order.
    #[test]
    fn requests_for_filters_overlap() {
        use std::sync::atomic::AtomicBool;
        let bytes: Vec<u8> = (0..4096_u32)
            .map(|n| u8::try_from(n / 16).unwrap())
            .collect();
        let spans = [16..48, 1600..1632, 3200..3232];
        for slots in [2, 4] {
            let fixture = RangeFixture::new(bytes.clone());
            let mut io = fixture.io.clone();
            io.range_prefetch_concurrency = slots;
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let ranged = RangedReader::new(&io, cache, "data", 4096);
            let held = Arc::new(AtomicBool::new(false));
            // The first two answers wait, so that a third request needs a slot.
            let first = fixture.hold_next_range_and_complete(held.clone());
            let second = fixture.hold_next_range_and_complete(held.clone());
            std::thread::scope(|scope| {
                let read = scope.spawn(|| membership::fetch(&ranged, &spans).unwrap());
                let together = slots.min(spans.len());
                let mut count = fixture.overlapping(&held, 0, together);
                if slots < spans.len() {
                    std::thread::sleep(std::time::Duration::from_millis(200));
                    count = fixture.ranges().len();
                }
                drop((first, second));
                let read = read.join().unwrap();
                assert_eq!(count, together);
                for (span, found) in spans.iter().zip(read) {
                    assert_eq!(
                        found,
                        bytes[usize::try_from(span.start).unwrap()
                            ..usize::try_from(span.end).unwrap()]
                    );
                }
            });
        }
    }

    /// Each filter speaks of its own group, also when one before it is gone and
    /// when several requests bring them.
    #[test]
    fn a_bloom_filter_decides_for_its_own_group() {
        use crate::published_reader::{RangeAdmission, ReadCancellation};
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::{BloomFilterPosition, WriterProperties};
        const ROWS: usize = 100_000;
        // The bounds of group 0 rule it out. The others share a range, and none
        // holds a value of another.
        let value = |group: usize, n: usize| {
            let first = if group == 0 { 'a' } else { 'k' };
            format!("{first}{:039}", n * 4 + group)
        };
        let batches: Vec<_> = (0..4)
            .map(|group| {
                let text = StringArray::from_iter_values((0..ROWS).map(|n| value(group, n)));
                RecordBatch::try_from_iter([("t", Arc::new(text) as ArrayRef)]).unwrap()
            })
            .collect();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROWS))
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .set_data_page_size_limit(64 * 1024)
            .set_bloom_filter_enabled(true)
            .set_bloom_filter_max_ndv(ROWS as u64)
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_created_by(TRUSTED_WRITER.to_owned())
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batches[0].schema(), Some(properties)).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        let data = writer.into_inner().unwrap();
        let len = data.len() as u64;
        let fixture = RangeFixture::new(data);
        // A different value on each open must still pick its own group.
        let cache = Box::leak(Box::new(BlockCache::new(16 * 1024 * 1024)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        let io = fixture.io.clone().with_declared_len(len);
        crate::read_profile::set_enabled(true);
        for group in 1..4 {
            let predicate = ScanPredicate::Eq {
                field: "t".into(),
                value: value(group, 777).into(),
            };
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["t"],
                RowDeletes::default(),
                Some(&predicate),
                cache,
                None,
            )
            .unwrap();
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view.live_idx.len();
            }
            assert_eq!((rows.row_groups_pruned, found), (3, 1));
        }
        assert_eq!(crate::read_profile::metadata_work().bloom_hits, 6);
        crate::read_profile::set_enabled(false);
        // One request, or one for each filter of 128 KiB.
        for (kib, slots) in [(1024, 1), (256, 1), (256, 4)] {
            let owner = RangeAdmission::new(2, kib * 1024).unwrap();
            let token = ReadCancellation::default().with_range_admission(&owner);
            let mut io = fixture.io.clone().with_cancellation(token);
            io.range_prefetch_concurrency = slots;
            for group in 1..4 {
                let predicate = ScanPredicate::Eq {
                    field: "t".into(),
                    value: value(group, 777).into(),
                };
                let mut rows = ParquetRows::open_internal(
                    &io,
                    "data",
                    &["t"],
                    RowDeletes::default(),
                    Some(&predicate),
                    Box::leak(Box::new(BlockCache::new(0))),
                    None,
                )
                .unwrap();
                let mut found = 0;
                while let Some(view) = rows.next_batch().unwrap() {
                    found += view.live_idx.len();
                }
                assert_eq!((rows.row_groups_pruned, found), (3, 1), "{kib} {group}");
            }
        }
    }

    /// Our writer leaves the filters where the reader takes them, and under a
    /// name it trusts. Without the property nothing is skipped.
    #[test]
    #[cfg(feature = "host-integration")]
    fn filters_of_our_writer_decide() {
        use anvai_io_writer::{emit_parquet, WritePolicy};
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use std::io::Read;
        // A group holds more than 1 MiB of `n`: the filters of `t` lie
        // between those of `n`, so each needs a request.
        const ROWS: i64 = 480_000;
        let mixed = |n: i64| n.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64.cast_signed());
        let batch = RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int64Array::from_iter_values((0..ROWS).map(mixed))) as ArrayRef,
            ),
            (
                "t",
                Arc::new(StringArray::from_iter_values(
                    (0..ROWS).map(|n| format!("{:016x}", mixed(n))),
                )),
            ),
        ])
        .unwrap();
        for (asked, skipped) in [(true, 2), (false, 0)] {
            let properties = ["n", "t"]
                .map(|c| format!("write.parquet.bloom-filter-enabled.column.{c}"))
                .map(|key| (key, asked.to_string()));
            let policy =
                WritePolicy::resolve(r#"{"parquet_row_group_rows":160000}"#, &properties.into())
                    .unwrap();
            let mut bytes = Vec::new();
            emit_parquet(batch.schema(), policy, [Ok(batch.clone())], |mut file| {
                assert_eq!(bytes.len(), 0, "one file");
                file.spool.read_to_end(&mut bytes).unwrap();
                Ok(())
            })
            .unwrap();
            let fixture = RangeFixture::new(bytes);
            for (n, present) in [(200_678, true), (ROWS + 5, false)] {
                let number = ScanPredicate::Eq {
                    field: "n".into(),
                    value: mixed(n).into(),
                };
                let text = ScanPredicate::Eq {
                    field: "t".into(),
                    value: format!("{:016x}", mixed(n)).into(),
                };
                // The first list misses. Only the final alternative can keep the group.
                let chunk = |key| ScanPredicate::IntegerIn {
                    field: "n".into(),
                    keys: vec![mixed(key)].try_into().unwrap(),
                };
                let chunks = ScanPredicate::Or(vec![chunk(ROWS + 5), chunk(n)]);
                for predicate in [number, text, chunks] {
                    let mut rows = ParquetRows::open_internal(
                        &fixture.io,
                        "data",
                        &["n", "t"],
                        RowDeletes::default(),
                        Some(&predicate),
                        Box::leak(Box::new(BlockCache::new(0))),
                        None,
                    )
                    .unwrap();
                    let mut found = 0;
                    while let Some(view) = rows.next_batch().unwrap() {
                        found += view.live_idx.len();
                    }
                    let skipped = if asked && !present { 3 } else { skipped };
                    assert_eq!(rows.row_groups_pruned, skipped, "{predicate:?}");
                    if matches!(predicate, ScanPredicate::Or(_)) {
                        // The join lists only prune. Every surviving row reaches the host.
                        assert_eq!(found, (3 - skipped) * 160_000);
                        assert_eq!(rows.mask_examined, 0);
                    } else {
                        assert_eq!(found, usize::from(present), "{predicate:?}");
                    }
                }
            }
        }
    }

    /// A condition reads the groups it keeps as a scan without one reads all:
    /// each after the first in one range, a pruned one not at all, and every
    /// row at its position in the file.
    #[test]
    fn conditions_keep_the_reads_of_continued_groups() {
        let bytes = advance_failure_fixture(5 * 1024);
        let meta =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&bytes)).unwrap();
        assert_eq!(meta.metadata().num_row_groups(), 5);
        let span = |group: usize| {
            let group = meta.metadata().row_group(group);
            let (start, _) = group.column(0).byte_range();
            let (end, size) = group.column(1).byte_range();
            usize::try_from(start).unwrap()..usize::try_from(end + size).unwrap()
        };
        let fixture = RangeFixture::new(bytes);
        let mut io = fixture.io.clone();
        io.read_coalescing = true;
        let compare = |lower: bool, value: i64| {
            let (field, value) = ("id".to_owned(), serde_json::json!(value));
            if lower {
                ScanPredicate::Ge { field, value }
            } else {
                ScanPredicate::Lt { field, value }
            }
        };
        // Every group; without the first; without the middle one.
        let all = ScanPredicate::Or(vec![compare(true, 1000), compare(false, 1000)]);
        let tail = compare(true, 1024);
        let sides = ScanPredicate::Or(vec![compare(false, 2048), compare(true, 3072)]);
        for (predicate, kept) in [
            (None, vec![0, 1, 2, 3, 4]),
            (Some(&all), vec![0, 1, 2, 3, 4]),
            (Some(&tail), vec![1, 2, 3, 4]),
            (Some(&sides), vec![0, 1, 3, 4]),
        ] {
            let before = fixture.ranges().len();
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["id", "score"],
                RowDeletes::default(),
                predicate,
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            let mut got = Vec::new();
            while let Some(view) = rows.next_batch().unwrap() {
                for &row in &view.live_idx {
                    let position = view.start_abs + u64::from(row);
                    assert_eq!(
                        view.cols[0].i64s()[row as usize],
                        i64::try_from(position).unwrap()
                    );
                    got.push(position);
                }
            }
            let want: Vec<u64> = kept
                .iter()
                .flat_map(|&group| group as u64 * 1024..(group as u64 + 1) * 1024)
                .collect();
            assert_eq!(got, want, "{predicate:?}");
            let ranges = fixture.ranges()[before..].to_vec();
            for group in 0..5 {
                let span = span(group);
                let read: Vec<_> = ranges
                    .iter()
                    .filter(|r| r.start < span.end && r.end > span.start)
                    .collect();
                if !kept.contains(&group) {
                    assert!(read.is_empty(), "{predicate:?} {group} {read:?}");
                } else if group == kept[0] {
                    // The caller may stop after the first batch.
                    assert_ne!(read, [&span], "{predicate:?} {group}");
                } else {
                    assert_eq!(read, [&span], "{predicate:?} {group}");
                }
            }
        }
    }

    #[test]
    fn continued_groups_preserve_the_first_pull_with_a_short_first_group() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let id = Arc::new(Int64Array::from_iter_values(0..1056)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", id.clone()), ("score", id)]).unwrap();
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch.slice(0, 32)).unwrap();
        writer.flush().unwrap();
        writer.write(&batch.slice(32, 1024)).unwrap();
        let fixture = RangeFixture::new(writer.into_inner().unwrap());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let first_pull = |io: &StorageIo| {
            let before = fixture.ranges().len();
            let mut rows = ParquetRows::open_internal(
                io,
                "data",
                &["id", "score"],
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap();
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Int64(0));
            assert_eq!(rows.value(1), CellValue::Int64(0));
            fixture.ranges()[before..].to_vec()
        };
        let mut io = fixture.io.clone();
        let ordinary = first_pull(&io);
        io.read_coalescing = true;
        assert_eq!(first_pull(&io), ordinary);
    }

    /// Three row groups of `group` rows. The file's middle group holds the
    /// IDs from `second` to `end`.
    fn middle_group_written_last(group: u64, second: u64, end: u64) -> Bytes {
        use arrow::array::Int64Array;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let id = Arc::new(Int64Array::from_iter_values(
            (0..group)
                .chain(second..end)
                .chain(group..second)
                .map(|id| i64::try_from(id).unwrap()),
        ));
        let batch = RecordBatch::try_from_iter([
            ("id", id.clone() as arrow::array::ArrayRef),
            ("score", id as arrow::array::ArrayRef),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(usize::try_from(group).unwrap()))
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        Bytes::from(writer.into_inner().unwrap())
    }

    #[test]
    fn experimental_ranges_keep_the_pruned_middle_group_unread() {
        // Fit the original target, then cross two default batch boundaries per group.
        for group in [257_u64, 2049] {
            let second = 2 * group;
            let end = 3 * group;
            let data = middle_group_written_last(group, second, end);
            let builder = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
            let middle = builder.metadata().row_group(1);
            let (start, _) = middle.column(0).byte_range();
            let (last, len) = middle.column(1).byte_range();
            let skipped = usize::try_from(start).unwrap()..usize::try_from(last + len).unwrap();
            let fixture = RangeFixture::new(data.to_vec());
            let mut io = fixture.io.clone();
            io.group_read_policy = GroupReadPolicy::from_settings(32_768, 9_000);
            let pred = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Lt {
                field: "id".into(),
                value: i64::try_from(second).unwrap().into(),
            }));
            // The same delete state and
            // residual are applied to full coverage and to the first and last groups.
            let scan = |io: &StorageIo, predicate: Option<&ScanPredicate>| {
                let deletes = RowDeletes {
                    positions: [3, group + 3, second + 4].into(),
                    deletion_vector: Some(Arc::new([4, group + 4, second + 5].into())),
                    ..RowDeletes::default()
                };
                let mut rows = ParquetRows::open_internal(
                    io,
                    "data",
                    &["id", "score"],
                    deletes,
                    predicate,
                    Box::leak(Box::new(BlockCache::new(0))),
                    None,
                )
                .unwrap();
                let after_footer = fixture.ranges().len();
                let mut result = Vec::new();
                let mut pulls = 0;
                while let Some(batch) = rows.next_batch().unwrap() {
                    pulls += 1;
                    for row in batch.live_idx {
                        let index = row as usize;
                        let id = batch.cols[0].i64s()[index];
                        if id < i64::try_from(second).unwrap() {
                            result.push((
                                batch.start_abs + u64::from(row),
                                id,
                                batch.cols[1].i64s()[index],
                            ));
                        }
                    }
                }
                (
                    result,
                    pulls,
                    rows.row_groups_pruned,
                    fixture.ranges()[after_footer..].to_vec(),
                )
            };
            let (control, _, full_pruned, full_reads) = scan(&io, None);
            let (observed, pulls, pruned, reads) = scan(&io, Some(&pred));
            let mut large = io.clone();
            large.decode_batch_rows = DecodeBatchRows::new(131_072).unwrap();
            let (large_rows, large_pulls, large_pruned, large_reads) = scan(&large, Some(&pred));
            assert_eq!(large_pruned, pruned);
            assert_eq!(large_rows, observed);
            if group > 1024 {
                assert!(large_pulls < pulls);
            }
            let expected: Vec<_> = (0..group)
                .chain(second..end)
                .filter(|pos| ![3, 4, second + 4, second + 5].contains(pos))
                .map(|pos| {
                    let id = i64::try_from(if pos < group { pos } else { pos - group }).unwrap();
                    (pos, id, id)
                })
                .collect();
            assert_eq!((full_pruned, pruned), (0, 1));
            assert_eq!(control, expected);
            assert_eq!(observed, expected);
            let overlaps = |read: &std::ops::Range<usize>| {
                read.start < skipped.end && skipped.start < read.end
            };
            assert!(full_reads.iter().any(overlaps));
            assert!(reads.iter().all(|read| !overlaps(read)));
            assert!(large_reads.iter().all(|read| !overlaps(read)));
            let bytes = |ranges: &[std::ops::Range<usize>]| {
                ranges.iter().map(std::ops::Range::len).sum::<usize>()
            };
            eprintln!(
                "post-footer data ranges: full={} GETs/{} bytes, pruned={} GETs/{} bytes",
                full_reads.len(),
                bytes(&full_reads),
                reads.len(),
                bytes(&reads)
            );
            assert!(bytes(&reads) < bytes(&full_reads));
        }
    }

    #[test]
    fn coalescing_fetches_only_the_selected_middle_group() {
        let bytes = advance_failure_fixture(3072);
        let meta = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&bytes))
            .unwrap();
        let group = meta.metadata().row_group(1);
        let (start, _) = group.column(0).byte_range();
        let (end_start, end_size) = group.column(1).byte_range();
        let fixture = RangeFixture::new(bytes);
        let mut io = fixture.io.clone();
        io.read_coalescing = true;
        let hint = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Eq {
            field: "id".into(),
            value: 1050.into(),
        }));
        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["id", "score"],
            RowDeletes::default(),
            Some(&hint),
            Box::leak(Box::new(BlockCache::new(0))),
            None,
        )
        .unwrap();
        assert_eq!((rows.row_groups_total, rows.row_groups_pruned), (3, 2));
        let before = fixture.ranges().len();
        let batch = rows.next_batch().unwrap().unwrap();
        assert_eq!(
            batch.start_abs, 1024,
            "first original row of the middle group"
        );
        assert_eq!(batch.live_idx.len(), 1024);
        assert_eq!(batch.cols[0].i64s(), (1024..2048).collect::<Vec<_>>());
        assert_eq!(batch.cols[1].i64s(), batch.cols[0].i64s());
        assert!(rows.next_batch().unwrap().is_none());
        let expected =
            usize::try_from(start).unwrap()..usize::try_from(end_start + end_size).unwrap();
        assert_eq!(&fixture.ranges()[before..], std::slice::from_ref(&expected));
    }

    #[test]
    fn coalescing_admits_one_small_adjacent_group_without_extra_bytes() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;
        use std::sync::Arc;

        for (rows, projection, should_merge) in [
            (1024, ["id", "score"], true),
            (1024, ["id", "other"], false),
            (4096, ["id", "score"], false),
        ] {
            let col = |offset| -> ArrayRef {
                Arc::new(Int64Array::from_iter_values(
                    (0..i64::from(rows)).map(|id| id + offset),
                ))
            };
            let batch = RecordBatch::try_from_iter([
                ("id", col(0)),
                ("score", col(10)),
                ("other", col(20)),
            ])
            .unwrap();
            let properties = WriterProperties::builder()
                .set_data_page_row_count_limit(128)
                .set_write_batch_size(128)
                .set_dictionary_enabled(false)
                .build();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties))
                    .unwrap();
            writer.write(&batch).unwrap();
            let fixture = RangeFixture::new(writer.into_inner().unwrap());
            let cache = Box::leak(Box::new(BlockCache::new(0)));

            let mut stats = Vec::new();
            for coalescing in [false, true] {
                let mut io = fixture.io.clone();
                io.read_coalescing = coalescing;
                let prior_requests = fixture.ranges().len();
                read_profile::set_enabled(true);
                let mut reader = ParquetRows::open_internal(
                    &io,
                    "data",
                    &projection,
                    RowDeletes::default(),
                    None,
                    cache,
                    None,
                )
                .unwrap();
                let footer_requests = fixture.ranges().len();
                let offset = if projection[1] == "score" { 10 } else { 20 };
                for row in 0..1024 {
                    assert!(reader.advance().unwrap());
                    assert_eq!(reader.value(0), CellValue::Int64(row));
                    assert_eq!(reader.value(1), CellValue::Int64(row + offset));
                }
                drop(reader);
                let ranges = fixture.ranges();
                let data_ranges = &ranges[footer_requests..];
                let attributed = read_profile::parquet_ranges(true);
                read_profile::set_enabled(false);
                assert_eq!(
                    attributed.footer.reads,
                    (footer_requests - prior_requests) as u64
                );
                if coalescing && should_merge {
                    assert_eq!(attributed.coalesced.reads, 1);
                    assert_eq!(attributed.coalesced.bytes, data_ranges[0].len() as u64);
                    assert_eq!(attributed.window.reads + attributed.exact.reads, 0);
                } else {
                    assert_eq!(attributed.coalesced.reads, 0);
                }
                stats.push((
                    data_ranges.len(),
                    data_ranges.iter().map(std::ops::Range::len).sum::<usize>(),
                ));
            }
            assert_eq!(stats[1].1, stats[0].1, "{projection:?}");
            if should_merge {
                assert!(stats[0].0 > 1);
                assert_eq!(stats[1].0, 1, "{projection:?}");
            } else {
                assert_eq!(stats[1], stats[0], "{projection:?}");
            }
        }
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_chunks_overlap_sort_storage_and_follow_the_last_reader() {
        assert_eq!(helper_chunk_bytes(usize::MAX, 1), None);
        assert_eq!(helper_chunk_bytes(1, usize::MAX), None);
        assert_eq!(helper_chunk_bytes(0, 0), Some((0, 0)));
        std::thread::spawn(|| {
            let data = Bytes::from(advance_failure_fixture(2048));
            let len = data.len() as u64;
            let decoded = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
            let metadata = decoded.metadata();
            assert_eq!(metadata.num_row_groups(), 2);
            let fixture = RangeFixture::new(data.to_vec());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            // Both groups have a hidden chunk. Even unprojected ranges
            // must be checked for overlap with projected ones.
            let scratch = (4 * size_of::<(Range<u64>, usize, bool)>()) as u64;
            let map = (2 * (size_of::<Range<u64>>() + size_of::<usize>())) as u64;
            let read_set = (size_of::<&str>() + size_of::<usize>()) as u64;
            let mask = (2 * size_of::<bool>()) as u64;
            let logical = (2 * size_of::<&str>()) as u64;
            let full = front::MINIMUM_WINDOW + scratch + map + read_set + mask + logical;
            let credit = ReadBudget::for_test(full);
            front::install_helper(Some(credit.clone()));
            let open = |indices: [usize; 2]| {
                let metadata = Arc::new(ParquetMetaData::new(
                    metadata.file_metadata().clone(),
                    indices.map(|i| metadata.row_group(i).clone()).into(),
                ));
                let metadata =
                    ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new()).unwrap();
                let mut ranged = RangedReader::new(&fixture.io, cache, "data", len);
                ranged.observe_footer(len, &data);
                ranged.read_budget = ReadBudget::start(None)?;
                let ahead = ranged.ahead.clone();
                let rows = ParquetRows::open_with_metadata(
                    ranged,
                    super::ParsedFooter {
                        metadata,
                        pin: None,
                    },
                    FileRead {
                        projection: &["id"],
                        deletes: RowDeletes::default(),
                        predicate: FilePredicates::default(),
                        binding: None,
                        columns: None,
                        guarded: None,
                        text: None,
                    },
                )?;
                Ok::<_, StorageError>((rows, ahead))
            };

            let held = ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(open([1, 0]), Err(StorageError::MemoryBudgetExhausted(_))),
                "out-of-order chunk map opened one byte short"
            );
            drop(held);
            assert_eq!(credit.free(), full);
            let (mut rows, ahead) = open([1, 0]).unwrap();
            assert_eq!(ahead.chunk_groups.get().unwrap(), &[1, 0]);
            assert_eq!(ahead.projected_chunks.get().unwrap().len(), 2);
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(0), CellValue::Int64(1024));
            drop(rows);
            assert_eq!(credit.free(), full - map);
            drop(ahead);
            assert_eq!(credit.free(), full);

            let (rows, ahead) = open([0, 0]).unwrap();
            assert_eq!(ahead.projected_chunks.get().unwrap().len(), 0);
            assert_eq!(ahead.chunk_groups.get().unwrap().len(), 0);
            drop(rows);
            assert_eq!(credit.free(), full);
        })
        .join()
        .unwrap();
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn helper_chunks_skip_empty_ranges_and_reject_hidden_overlap() {
        std::thread::spawn(|| {
            let data = Bytes::from(advance_failure_fixture(64));
            let end = data.len() as u64;
            let decoded = ParquetRecordBatchReaderBuilder::try_new(data).unwrap();
            let metadata = decoded.metadata();
            let mask = ProjectionMask::leaves(decoded.parquet_schema(), [0]);
            let group = metadata.row_group(0);
            let start = group.column(0).data_page_offset();
            let map = (size_of::<Range<u64>>() + size_of::<usize>()) as u64;
            let full = (2 * size_of::<(Range<u64>, usize, bool)>()) as u64;
            let credit = ReadBudget::for_test(full);
            front::install_helper(Some(credit.clone()));
            for (offset, size, count) in [
                (start, 0, 1),
                (start, 1, 0),
                (3, 1, 0),
                (i64::try_from(end).unwrap(), 1, 0),
            ] {
                let mut columns = group.columns().to_vec();
                columns[1] = columns[1]
                    .clone()
                    .into_builder()
                    .set_data_page_offset(offset)
                    .set_total_compressed_size(size)
                    .build()
                    .unwrap();
                let altered = group
                    .clone()
                    .into_builder()
                    .set_column_metadata(columns)
                    .build()
                    .unwrap();
                let footer = ParquetMetaData::new(metadata.file_metadata().clone(), vec![altered]);
                let expected = projected_chunks_with_groups(&footer, &mask, end);
                let ahead = ReadAhead::default();
                let ranges = ahead.helper_chunks(&footer, &mask, end).unwrap();
                assert_eq!(ranges.len(), count);
                assert_eq!(ranges, expected.0);
                assert_eq!(ahead.chunk_groups.get().unwrap(), &expected.1);
                assert!(matches!(
                    ahead.helper_chunks(&footer, &mask, end),
                    Err(StorageError::Decode(_))
                ));
                assert_eq!(credit.free(), full - map * count as u64);
                drop(ahead);
                assert_eq!(credit.free(), full);
            }
        })
        .join()
        .unwrap();
    }

    #[test]
    fn coalescing_declines_a_projected_chunk_crossing_the_footer() {
        let data = Bytes::from(advance_failure_fixture(64));
        let file_len = data.len() as u64;
        let decoded = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
        let metadata = decoded.metadata();
        let group = metadata.row_group(0);
        let mut columns = group.columns().to_vec();
        let (start, _) = columns[1].byte_range();
        columns[1] = columns[1]
            .clone()
            .into_builder()
            .set_total_compressed_size(i64::try_from(file_len - start).unwrap())
            .build()
            .unwrap();
        let overlong = group
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        let overlong = Arc::new(ParquetMetaData::new(
            metadata.file_metadata().clone(),
            vec![overlong],
        ));
        let fixture = RangeFixture::new(data.to_vec());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let ranged = RangedReader::new(&fixture.io, cache, "data", file_len);
        ranged.observe_footer(file_len, &data);
        let mask = ProjectionMask::all();
        let chunks = projected_chunks(&overlong, &mask, file_len);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[1].end, file_len);
        assert!(chunks[1].end > *ranged.ahead.footer_start.get().unwrap());
        ranged.ahead.projected_chunks.set(chunks).unwrap();
        assert!(coalescing::CoalescedRead::prepare(&ranged, &overlong, mask, false, 0).is_none());
        let io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        let ranged = RangedReader::new(&io, cache, "data", file_len);
        ranged.observe_footer(file_len, &data);
        let metadata = ArrowReaderMetadata::try_new(overlong, ArrowReaderOptions::new()).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(ranged.clone(), metadata);
        let _rows = ParquetRows::open_projected(
            ranged.clone(),
            builder,
            FileRead {
                projection: &["id", "score"],
                deletes: RowDeletes::default(),
                predicate: FilePredicates::default(),
                binding: None,
                columns: None,
                guarded: None,
                text: None,
            },
        )
        .unwrap();
        assert_eq!(ranged.ahead.projected_chunks.get().unwrap().len(), 0);
        assert_eq!(fixture.ranges().len(), 0);
    }

    #[test]
    fn coalescing_declines_legacy_index_page_metadata() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;

        let values = Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("id", values.clone()), ("seq", values)]).unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = Bytes::from(writer.into_inner().unwrap());
        let file_len = data.len() as u64;
        let decoded = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap();
        let metadata = decoded.metadata();
        let group = metadata.row_group(0);
        let mut columns = group.columns().to_vec();
        columns[0] = columns[0]
            .clone()
            .into_builder()
            .set_index_page_offset(Some(columns[0].data_page_offset()))
            .build()
            .unwrap();
        let indexed = group
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .unwrap();
        let indexed = Arc::new(ParquetMetaData::new(
            metadata.file_metadata().clone(),
            vec![indexed],
        ));
        let fixture = RangeFixture::new(data.to_vec());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let ranged = RangedReader::new(&fixture.io, cache, "data", file_len);
        ranged.observe_footer(file_len, &data);
        let mask = ProjectionMask::all();
        ranged
            .ahead
            .projected_chunks
            .set(projected_chunks(metadata, &mask, file_len))
            .unwrap();
        assert!(
            coalescing::CoalescedRead::prepare(&ranged, metadata, mask.clone(), false, 0).is_some()
        );
        assert!(coalescing::CoalescedRead::prepare(&ranged, &indexed, mask, false, 0).is_none());
        assert_eq!(fixture.ranges().len(), 0);
    }

    #[test]
    fn coalesced_batch_applies_hidden_equality_key_and_absolute_position_deletes() {
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let fixture = RangeFixture::new(writer.into_inner().unwrap());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut reads = Vec::new();
        for coalescing in [false, true] {
            let mut io = fixture.io.clone();
            io.read_coalescing = coalescing;
            let mut deletes = RowDeletes::default();
            deletes.positions.insert(1);
            deletes.equality.push(EqDeleteMatch {
                columns: vec!["id".into()],
                values: vec![CellValue::Int64(3)],
                sequence_number: 1,
            });
            let mut rows =
                ParquetRows::open_internal(&io, "data", &["name"], deletes, None, cache, None)
                    .unwrap();
            let footer_requests = fixture.ranges().len();
            for expected in ["a", "d", "e"] {
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(0), CellValue::Str(expected.into()));
            }
            assert!(!rows.advance().unwrap());
            let ranges = fixture.ranges();
            let data = &ranges[footer_requests..];
            reads.push((
                data.len(),
                data.iter().map(std::ops::Range::len).sum::<usize>(),
            ));
        }
        assert_eq!(reads[1], (1, reads[0].1), "{reads:?}");
        assert!(reads[0].0 > 1, "{reads:?}");
    }

    #[test]
    fn continued_page_demand_grows_a_shared_window_in_one_projected_chunk() {
        let start = 8;
        let page_bytes = 29 * 1024;
        let end = start + 5 * page_bytes;
        let next = end + 4096;
        let file_len = next + 1024;
        let payload: Vec<u8> = (0..file_len)
            .map(|offset| u8::try_from(offset % 127).unwrap())
            .collect();
        let mut attempts = Vec::new();

        for growth in [false, true] {
            let fixture = RangeFixture::new(payload.clone());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let reader = RangedReader::new(&fixture.io, cache, "data", file_len as u64);
            if growth {
                reader.ahead.growth.set(WindowBudget::ORDINARY).unwrap();
            }
            reader
                .ahead
                .projected_chunks
                .set(vec![start as u64..end as u64, next as u64..file_len as u64])
                .unwrap();

            drop(reader.get_read(start as u64).unwrap());
            assert_eq!(fixture.ranges().len(), 0);
            for page in 0..5 {
                let page_start = start + page * page_bytes;
                let body_start = page_start + 4;
                let body_end = page_start + page_bytes;
                let mut header = [0; 4];
                reader
                    .get_read(page_start as u64)
                    .unwrap()
                    .read_exact(&mut header)
                    .unwrap();
                assert_eq!(header, payload[page_start..body_start]);
                if page == 0 {
                    assert_eq!(
                        fixture.ranges(),
                        vec![start..start + usize::try_from(PARQUET_READ_AHEAD).unwrap()]
                    );
                }
                assert_eq!(
                    reader
                        .get_bytes(body_start as u64, body_end - body_start)
                        .unwrap()[..],
                    payload[body_start..body_end]
                );
                if page == 0 {
                    let initial = fixture.ranges();
                    assert_eq!(initial.len(), 2);
                    assert_eq!(initial[1].end, if growth { end } else { body_end });
                }
            }
            let ranges = fixture.ranges();
            let mut covered = start;
            for range in &ranges {
                assert_eq!(range.start, covered, "gap, overlap or cross-chunk fetch");
                covered = range.end;
            }
            assert_eq!(covered, end);
            attempts.push(ranges.len());

            reader
                .get_read(next as u64)
                .unwrap()
                .read_exact(&mut [0; 1])
                .unwrap();
            let including_next = fixture.ranges();
            assert_eq!(including_next.len(), ranges.len() + 1);
            assert_eq!(including_next.last().unwrap(), &(next..file_len));
        }
        assert_eq!(attempts, [10, 2]);
    }

    #[test]
    fn live_page_header_does_not_pin_a_replaced_window() {
        let end = 2 * PARQUET_WINDOW_CAP;
        let fixture = RangeFixture::new(vec![42; usize::try_from(end).unwrap()]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let reader = RangedReader::new(&fixture.io, cache, "data", end);
        reader.ahead.growth.set(WindowBudget::ORDINARY).unwrap();
        reader
            .ahead
            .projected_chunks
            .set(std::iter::once(0..end).collect())
            .unwrap();

        let mut pos = 0;
        for body_len in [64 * 1024, 128 * 1024, 1_000_000] {
            let mut header = reader.get_read(pos).unwrap();
            header.read_exact(&mut [0; 4]).unwrap();
            {
                let windows = reader.ahead.windows.lock().unwrap();
                let window = windows.chunks.back().unwrap().1.as_ref().unwrap();
                assert!(
                    window.bytes.is_unique(),
                    "the live header still owns the speculative allocation"
                );
            }
            // The page reader keeps this stream alive across get_bytes.
            let body = reader.get_bytes(pos + 4, body_len).unwrap();
            assert_eq!(body.len(), body_len);
            let mut byte = [0];
            header.read_exact(&mut byte).unwrap();
            assert_eq!(byte, [42]);
            pos += 4 + body_len as u64;
        }
    }

    #[test]
    fn first_continuation_only_expands_when_it_can_finish_the_chunk() {
        let start = 8_usize;
        let body_start = start + 4;
        for (body_len, tail, expected_tail) in [
            (32 * 1024, 256 * 1024, 256 * 1024),
            (32 * 1024, 256 * 1024 + 1, 64 * 1024),
            (900 * 1024, 180 * 1024, 64 * 1024),
        ] {
            let body_end = body_start + body_len;
            let end = body_end + tail;
            let fixture = RangeFixture::new(vec![42; end]);
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let reader = RangedReader::new(&fixture.io, cache, "data", end as u64);
            reader.ahead.growth.set(WindowBudget::ORDINARY).unwrap();
            reader
                .ahead
                .projected_chunks
                .set(std::iter::once(start as u64..end as u64).collect())
                .unwrap();
            reader
                .get_read(start as u64)
                .unwrap()
                .read_exact(&mut [0; 4])
                .unwrap();
            let page = reader.get_bytes(body_start as u64, body_len).unwrap();
            assert!(page.iter().all(|&byte| byte == 42));
            assert_eq!(page.len(), body_len);
            let first_end = start + usize::try_from(PARQUET_READ_AHEAD).unwrap();
            assert_eq!(
                fixture.ranges(),
                [start..first_end, first_end..body_end + expected_tail]
            );
            if expected_tail == tail {
                reader
                    .get_read((end - 1) as u64)
                    .unwrap()
                    .read_exact(&mut [0; 1])
                    .unwrap();
                assert_eq!(fixture.ranges().len(), 2);
            }
        }
    }

    #[test]
    fn growing_windows_survive_interleaved_projected_chunks() {
        let page_bytes = 29 * 1024;
        let chunk_bytes = 3 * page_bytes;
        let starts = [8, 8 + chunk_bytes + 4096];
        let file_end = starts[1] + chunk_bytes;
        let fixture = RangeFixture::new(vec![42; file_end]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let reader = RangedReader::new(&fixture.io, cache, "data", file_end as u64);
        reader.ahead.growth.set(WindowBudget::ORDINARY).unwrap();
        reader
            .ahead
            .projected_chunks
            .set(
                starts
                    .iter()
                    .map(|&start| start as u64..(start + chunk_bytes) as u64)
                    .collect(),
            )
            .unwrap();
        for page in 0..3 {
            for start in starts {
                let pos = start + page * page_bytes;
                let mut header = [0; 4];
                reader
                    .get_read(pos as u64)
                    .unwrap()
                    .read_exact(&mut header)
                    .unwrap();
                assert_eq!(header, [42; 4]);
                let body = reader.get_bytes((pos + 4) as u64, page_bytes - 4).unwrap();
                assert!(body.iter().all(|value| *value == 42));
            }
        }
        let initial = usize::try_from(PARQUET_READ_AHEAD).unwrap();
        assert_eq!(
            fixture.ranges(),
            vec![
                starts[0]..starts[0] + initial,
                starts[0] + initial..starts[0] + chunk_bytes,
                starts[1]..starts[1] + initial,
                starts[1] + initial..starts[1] + chunk_bytes,
            ]
        );
    }

    #[test]
    fn window_growth_refusal_preserves_prefix_and_oversized_body_stays_exact() {
        let start = 8;
        let length = 2 * usize::try_from(PARQUET_WINDOW_CAP).unwrap();
        let body_end = start + 4 + length;
        let file_end = body_end + 16 * 1024;
        let fixture = RangeFixture::new(vec![42; file_end]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let read_prefix = || {
            let reader = RangedReader::new(&fixture.io, cache, "data", file_end as u64);
            reader.ahead.growth.set(WindowBudget::ORDINARY).unwrap();
            reader
                .ahead
                .projected_chunks
                .set(std::iter::once(start as u64..file_end as u64).collect())
                .unwrap();
            reader
                .get_read(start as u64)
                .unwrap()
                .read_exact(&mut [0; 1])
                .unwrap();
            reader
        };
        let reader = read_prefix();
        let initial_end = start + usize::try_from(PARQUET_READ_AHEAD).unwrap();
        fixture
            .fail_next
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(reader.get_bytes((start + 4) as u64, 32 * 1024).is_err());
        reader
            .get_read(start as u64)
            .unwrap()
            .read_exact(&mut [0; 1])
            .unwrap();
        let large = read_prefix().get_bytes((start + 4) as u64, length).unwrap();
        assert_eq!(large.len(), length);
        assert!(large.iter().all(|value| *value == 42));
        let ranges = fixture.ranges();
        assert_eq!(ranges[0], start..initial_end);
        assert_eq!(ranges[1], initial_end..start + 4 + (32 + 64) * 1024);
        assert_eq!(ranges[2], start..initial_end);
        assert_eq!(ranges[3], initial_end..body_end);
        assert_eq!(ranges.len(), 4);
    }

    #[test]
    fn auto_window_growth_requires_a_second_physical_batch_pull() {
        let mut growth = AutoWindowGrowth::AwaitFirstBatch;
        assert!(!growth.promote_on_pull());
        growth.observe_batch(0);
        assert!(!growth.promote_on_pull());
        growth.observe_batch(1024);
        assert!(growth.promote_on_pull());
        growth.observe_batch(1024);
        assert!(!growth.promote_on_pull());
    }

    #[test]
    fn auto_window_growth_keeps_the_first_batch_window_bytes() {
        let start = 8;
        let end = start + 96 * 1024;
        let fixture = RangeFixture::new(vec![42; end]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let reader = RangedReader::new(&fixture.io, cache, "data", end as u64);
        reader
            .ahead
            .projected_chunks
            .set(std::iter::once(start as u64..end as u64).collect())
            .unwrap();
        let mut header = [0; 4];
        reader
            .get_read(start as u64)
            .unwrap()
            .read_exact(&mut header)
            .unwrap();
        assert_eq!(header, [42; 4]);
        let first_end = start + usize::try_from(PARQUET_READ_AHEAD).unwrap();
        let first = fixture.ranges();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0], start..first_end);
        reader.promote_window_growth(WindowBudget::ORDINARY);
        assert_eq!(fixture.ranges(), first);
        let page = reader.get_bytes((start + 4) as u64, 16 * 1024).unwrap();
        assert!(page.iter().all(|&byte| byte == 42));
        assert_eq!(fixture.ranges(), [start..first_end, first_end..end]);
    }

    #[test]
    fn auto_window_growth_can_promote_before_the_first_live_batch() {
        use arrow::array::StringArray;
        use parquet::file::properties::WriterProperties;

        let values = Arc::new(StringArray::from_iter_values(
            (0..3072).map(|row| format!("{row:0>64}")),
        ));
        let batch = RecordBatch::try_from_iter([("payload", values as _)]).unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(256)
            .set_write_batch_size(256)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let payload = writer.into_inner().unwrap();
        let fixture = RangeFixture::new(payload);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut attempts = Vec::new();
        for growth in [ReadWindowGrowth::Off, ReadWindowGrowth::Auto] {
            let io = fixture.io.clone().with_read_window_growth(growth);
            let mut deletes = RowDeletes::default();
            deletes.positions.extend(0..1024);
            let prior = fixture.ranges().len();
            let mut rows =
                ParquetRows::open_internal(&io, "data", &["payload"], deletes, None, cache, None)
                    .unwrap();
            let live = rows.next_batch().unwrap().unwrap();
            assert_eq!(live.rows, 1024);
            assert_eq!(live.live_idx.len(), 1024);
            assert_eq!(rows.value(0), CellValue::Str(format!("{:0>64}", 1024)));
            attempts.push(fixture.ranges().len() - prior);
        }
        assert!(attempts[1] < attempts[0], "{attempts:?}");
    }

    #[test]
    fn window_growth_keeps_delete_positions_and_later_groups_lazy() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;

        let group_rows = 2048;
        let count = 2 * group_rows;
        let values: Vec<_> = (0..count).map(|row| format!("{:0>512}", row / 2)).collect();
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(
                    0..i64::try_from(count).unwrap(),
                )) as _,
            ),
            (
                "payload",
                Arc::new(StringArray::from_iter_values(&values)) as _,
            ),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .set_data_page_row_count_limit(64)
            .set_write_batch_size(64)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let payload = Bytes::from(writer.into_inner().unwrap());
        let metadata = ParquetRecordBatchReaderBuilder::try_new(payload.clone()).unwrap();
        let later_group = metadata.metadata().row_group(1).column(0).byte_range().0;
        let mut requests = Vec::new();
        let mut open_requests = Vec::new();
        let mut first_requests = Vec::new();
        for growth in [
            ReadWindowGrowth::Off,
            ReadWindowGrowth::On,
            ReadWindowGrowth::Auto,
        ] {
            let fixture = RangeFixture::new(payload.to_vec());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let io = fixture.io.clone().with_read_window_growth(growth);
            let open = || {
                let mut deletes = RowDeletes::default();
                deletes.positions.extend([1, group_rows as u64]);
                deletes.equality.push(EqDeleteMatch {
                    columns: vec!["id".into()],
                    values: vec![CellValue::Int64(3)],
                    sequence_number: 1,
                });
                ParquetRows::open_internal(&io, "data", &["payload"], deletes, None, cache, None)
                    .unwrap()
            };
            let mut rows = open();
            let footer = fixture.ranges();
            let footer_count = footer.len();
            open_requests.push(footer);
            assert!(rows.advance().unwrap());
            let first = fixture.ranges();
            assert!(first.len() > footer_count);
            assert!(first[footer_count..]
                .iter()
                .all(|r| r.end as u64 <= later_group));
            first_requests.push(first);
            assert_eq!(rows.value(0), CellValue::Str(values[0].clone()));
            for (pos, expected) in values.iter().enumerate().skip(1) {
                if [1, 3, group_rows].contains(&pos) {
                    continue;
                }
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(0), CellValue::Str(expected.clone()));
            }
            assert!(!rows.advance().unwrap());
            let all_ranges = fixture.ranges();
            requests.push((
                all_ranges.len(),
                all_ranges.iter().map(Range::len).sum::<usize>(),
            ));
            if growth == ReadWindowGrowth::Auto {
                // A fresh open on the same handle pays the same first-batch
                // demand as Off, even after this scan activated growth.
                let mut reopened = open();
                let view = reopened.next_batch().unwrap().unwrap();
                assert_eq!(view.rows, 1024);
                assert_eq!(view.live_idx.len(), 1022);
                assert_eq!(&fixture.ranges()[all_ranges.len()..], first_requests[0]);
            }
        }
        assert_eq!(open_requests[2], open_requests[0]);
        assert_eq!(first_requests[2], first_requests[0]);
        assert!(requests[1].0 < requests[0].0, "{requests:?}");
        assert_eq!(requests[1].1, requests[0].1, "{requests:?}");
        assert!(requests[2].0 < requests[0].0, "{requests:?}");
        assert_eq!(requests[2].1, requests[0].1, "{requests:?}");
        eprintln!("window-growth fixture (requests, bytes), Off/On/Auto: {requests:?}");
    }

    /// From five to sixty-four leaves a budgeted window has a slot for each
    /// leaf, and the slots together keep within four window caps.
    fn a_budgeted_window_fits_the_retained_budget() {
        for leaves in 5..=PARQUET_WIDE_WINDOW_SLOTS {
            let budget =
                WindowBudget::for_projection(ReadWindowGrowth::Budgeted, leaves, u64::MAX).unwrap();
            assert_eq!(budget.slots, leaves);
            assert_eq!(budget.bytes_per_slot, 512 * 1024);
            assert!(budget.bytes_per_slot * budget.slots as u64 <= 4 * PARQUET_WINDOW_CAP);
        }
        for leaves in (PARQUET_WIDE_WINDOW_SLOTS + 1)..=64 {
            let budget = WindowBudget::for_projection(ReadWindowGrowth::Budgeted, leaves, u64::MAX)
                .unwrap_or_else(|| panic!("expected budgeted window for {leaves} leaves"));
            assert_eq!(budget.slots, leaves);
            assert!(budget.bytes_per_slot >= PARQUET_GROWTH_PROBE);
            assert_eq!(budget.bytes_per_slot % PARQUET_READ_AHEAD, 0);
            assert!(budget.bytes_per_slot * budget.slots as u64 <= 4 * PARQUET_WINDOW_CAP);
            assert!(
                WindowBudget::for_projection(ReadWindowGrowth::Auto, leaves, u64::MAX).is_none()
            );
            assert!(WindowBudget::for_projection(ReadWindowGrowth::On, leaves, u64::MAX).is_none());
        }
        assert_eq!(
            WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 9, u64::MAX)
                .unwrap()
                .bytes_per_slot,
            448 * 1024
        );
        assert_eq!(
            WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 16, u64::MAX)
                .unwrap()
                .bytes_per_slot,
            256 * 1024
        );
        assert_eq!(
            WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 34, u64::MAX)
                .unwrap()
                .bytes_per_slot,
            120 * 1024
        );
        assert_eq!(
            WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 64, u64::MAX)
                .unwrap()
                .bytes_per_slot,
            64 * 1024
        );
        assert!(WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 65, u64::MAX).is_none());
    }

    #[test]
    fn budgeted_window_growth_preserves_the_first_pull_and_reduces_wide_requests() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;

        let columns = ["a", "b", "c", "d", "e", "f"];
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..2048).map(|row| format!("{row:0>64}")),
        ));
        let batch =
            RecordBatch::try_from_iter(columns.iter().map(|&column| (column, values.clone())))
                .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(256)
            .set_write_batch_size(256)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let payload = writer.into_inner().unwrap();
        let mut ranges = Vec::new();
        let mut first_pull = Vec::new();
        for growth in [
            ReadWindowGrowth::Off,
            ReadWindowGrowth::On,
            ReadWindowGrowth::Auto,
            ReadWindowGrowth::Budgeted,
        ] {
            let fixture = RangeFixture::new(payload.clone());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let io = fixture.io.clone().with_read_window_growth(growth);
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &columns,
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap();
            assert!(rows.advance().unwrap());
            assert_eq!(rows.value(5), CellValue::Str("0".repeat(64)));
            assert_eq!(
                rows.current.as_ref().unwrap().columns(),
                batch.slice(0, 1024).columns()
            );
            first_pull.push(fixture.ranges());
            assert_eq!(rows.next_batch().unwrap().unwrap().rows, 1024);
            assert_eq!(
                rows.current.as_ref().unwrap().columns(),
                batch.slice(1024, 1024).columns()
            );
            assert!(rows.next_batch().unwrap().is_none());
            ranges.push(fixture.ranges());
        }
        assert_eq!(ranges[1], ranges[0]);
        assert_eq!(ranges[2], ranges[0]);
        assert_eq!(first_pull[3], first_pull[0]);
        assert!(ranges[3].len() < ranges[0].len(), "{ranges:?}");
        a_budgeted_window_fits_the_retained_budget();
    }

    /// Where each column chunk of the first row group lies in the file.
    fn first_group_chunks(metadata: &ParquetRecordBatchReaderBuilder<Bytes>) -> Vec<Range<usize>> {
        metadata
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .map(|column| {
                let (start, len) = column.byte_range();
                usize::try_from(start).unwrap()..usize::try_from(start + len).unwrap()
            })
            .collect()
    }

    #[test]
    fn budgeted_window_growth_covers_projections_wider_than_eight_columns() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;

        // 9-column and 12-column projections (e.g. TPC-DS q68/q72 projecting 9 columns
        // of store_sales): preserve the ordinary first-pull prefix while reducing
        // continued-scan requests within the same 4 MiB per-file retained budget.
        for ncols in [9usize, 12usize] {
            let col_names: Vec<String> = (0..ncols).map(|i| format!("c{i}")).collect();
            let columns: Vec<&str> = col_names.iter().map(String::as_str).collect();
            let count = 2048usize;
            let values: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..count).map(|row| format!("{row:0>128}")),
            ));
            let batch =
                RecordBatch::try_from_iter(columns.iter().map(|&column| (column, values.clone())))
                    .unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(count))
                .set_data_page_row_count_limit(256)
                .set_write_batch_size(256)
                .set_dictionary_enabled(false)
                .build();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))
                    .unwrap();
            writer.write(&batch).unwrap();
            let payload = writer.into_inner().unwrap();
            let metadata =
                ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&payload)).unwrap();
            let chunks = first_group_chunks(&metadata);

            let mut ranges = Vec::new();
            let mut first_pull = Vec::new();
            for growth in [
                ReadWindowGrowth::Off,
                ReadWindowGrowth::Auto,
                ReadWindowGrowth::Budgeted,
            ] {
                let fixture = RangeFixture::new(payload.clone());
                let cache = Box::leak(Box::new(BlockCache::new(0)));
                let io = fixture.io.clone().with_read_window_growth(growth);
                let mut rows = ParquetRows::open_internal(
                    &io,
                    "data",
                    &columns,
                    RowDeletes::default(),
                    None,
                    cache,
                    None,
                )
                .unwrap();
                assert!(rows.advance().unwrap());
                assert_eq!(rows.value(ncols - 1), CellValue::Str("0".repeat(128)));
                assert_eq!(
                    rows.current.as_ref().unwrap().columns(),
                    batch.slice(0, 1024).columns()
                );
                first_pull.push(fixture.ranges());
                let mut offset = 1024;
                while let Some(view) = rows.next_batch().unwrap() {
                    let nrows = view.rows;
                    assert_eq!(
                        rows.current.as_ref().unwrap().columns(),
                        batch.slice(offset, nrows).columns()
                    );
                    offset += nrows;
                }
                assert_eq!(offset, count);
                ranges.push(fixture.ranges());
            }
            assert_eq!(ranges[1], ranges[0], "{ncols} cols: Auto must decline >4");
            assert_eq!(
                first_pull[2], first_pull[0],
                "{ncols} cols: Budgeted must preserve first-pull prefix"
            );
            let continued_off = ranges[0].len() - first_pull[0].len();
            let continued_budgeted = ranges[2].len() - first_pull[2].len();
            assert!(
                continued_budgeted <= ncols && continued_budgeted * 4 < continued_off,
                "{ncols} cols: expected <= {ncols} continued GETs (<1/4 of off={continued_off}), got budgeted={continued_budgeted}"
            );
            let slot_cap = usize::try_from(
                WindowBudget::for_projection(ReadWindowGrowth::Budgeted, ncols, u64::MAX)
                    .unwrap()
                    .bytes_per_slot,
            )
            .unwrap();
            let continued = &ranges[2][first_pull[2].len()..];
            for range in continued {
                assert!(
                    range.len() <= slot_cap,
                    "{ncols} cols: {range:?} > {slot_cap}"
                );
                assert!(chunks
                    .iter()
                    .any(|c| c.start <= range.start && range.end <= c.end));
            }
        }
    }

    /// Cancels the read once the server holds its next range. The pull that
    /// was waiting for the range reports the interruption.
    fn cancel_at_the_next_range(
        fixture: &RangeFixture,
        cancellation: &crate::storage::ReadCancellation,
        rows: &mut ParquetRows,
    ) {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let started = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range(started.clone());
        std::thread::scope(|scope| {
            let canceller = scope.spawn(|| {
                let deadline = Instant::now() + Duration::from_secs(3);
                while !started.load(Ordering::Acquire) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                cancellation.cancel();
                assert!(started.load(Ordering::Acquire));
            });
            assert!(matches!(
                rows.next_batch(),
                Err(StorageError::ReadInterrupted)
            ));
            drop(release);
            canceller.join().unwrap();
        });
    }

    /// `continued` is the part of `scan` after the first pull.
    fn bounded_windows_cover_each_chunk(
        scan: &[Range<usize>],
        continued: &[Range<usize>],
        chunks: Vec<Range<usize>>,
    ) {
        assert!(
            continued.iter().any(|range| range.len() == 512 * 1024),
            "a continued miss should fetch a full bounded window ({} GETs)",
            continued.len()
        );
        assert!(continued.len() <= 28, "{} continued GETs", continued.len());
        for range in continued {
            assert!(range.len() <= 512 * 1024);
            assert!(chunks
                .iter()
                .any(|c| c.start <= range.start && range.end <= c.end));
        }
        for chunk in chunks {
            let mut covered = chunk.start;
            let mut data: Vec<_> = scan
                .iter()
                .filter(|r| r.start < chunk.end && chunk.start < r.end)
                .collect();
            data.sort_by_key(|r| r.start);
            for range in data {
                assert!(
                    chunk.start <= range.start && range.start <= covered && range.end <= chunk.end
                );
                covered = covered.max(range.end);
            }
            assert_eq!(covered, chunk.end);
        }
    }

    #[test]
    fn continued_wide_scan_refills_bounded_chunk_windows() {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;

        let columns = ["a", "b", "c", "d", "e", "f"];
        let count = 8192;
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..count).map(|row| format!("{row:0>192}")),
        ));
        let batch =
            RecordBatch::try_from_iter(columns.iter().map(|&column| (column, values.clone())))
                .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(count))
            .set_data_page_row_count_limit(128)
            .set_write_batch_size(128)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let payload = writer.into_inner().unwrap();
        let metadata =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&payload)).unwrap();
        assert_eq!(metadata.metadata().num_row_groups(), 1);
        let chunks = first_group_chunks(&metadata);

        let fixture = RangeFixture::new(payload);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let open = |io: &StorageIo| {
            ParquetRows::open_internal(
                io,
                "data",
                &columns,
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap()
        };
        {
            let mut stopped = open(&fixture.io);
            assert!(stopped.advance().unwrap());
            assert_eq!(stopped.value(0), CellValue::Str("0".repeat(192)));
        }
        let prefix = fixture.ranges();
        let io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        let mut rows = open(&io);
        let mut offset = 0;
        while let Some(view) = rows.next_batch().unwrap() {
            let nrows = view.rows;
            assert_eq!(
                rows.current.as_ref().unwrap().columns(),
                batch.slice(offset, nrows).columns()
            );
            offset += nrows;
        }
        assert_eq!(offset, count);
        let ranges = fixture.ranges();
        let scan = &ranges[prefix.len()..];
        assert_eq!(&scan[..prefix.len()], prefix);
        let continued = &scan[prefix.len()..];
        bounded_windows_cover_each_chunk(scan, continued, chunks);

        let cancellation = crate::storage::ReadCancellation::default();
        let mut interrupted = open(&io.clone().with_cancellation(cancellation.clone()));
        assert_eq!(interrupted.next_batch().unwrap().unwrap().rows, 1024);
        cancel_at_the_next_range(&fixture, &cancellation, &mut interrupted);
        let after_cancel = fixture.ranges();
        assert!(matches!(
            interrupted.next_batch(),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(fixture.ranges(), after_cancel);
        drop(interrupted);

        let mut retry = open(&io);
        assert_eq!(retry.next_batch().unwrap().unwrap().rows, 1024);
        assert_eq!(&fixture.ranges()[after_cancel.len()..], prefix);
        let mut offset = 1024;
        while let Some(view) = retry.next_batch().unwrap() {
            let nrows = view.rows;
            assert_eq!(
                retry.current.as_ref().unwrap().columns(),
                batch.slice(offset, nrows).columns()
            );
            offset += nrows;
        }
        assert_eq!(offset, count);
    }

    #[test]
    fn touching_prefetch_charges_exact_bytes_and_reserves_ordinary_windows() {
        let mib = 1024 * 1024;
        let end = 4 + 2 * mib;
        let next = end + 1;
        let chunks = [
            4..4 + mib,
            4 + mib..end,
            next..next + mib / 2,
            next + mib / 2..next + mib,
            next + mib + 1..next + mib + 2,
            next + mib + 3..next + mib + 4,
        ];
        let initial =
            WindowBudget::for_projection(ReadWindowGrowth::Budgeted, 6, u64::MAX).unwrap();
        let mut ordinary = initial;
        let pairs = touching_pairs(&chunks, 8 * mib, &mut ordinary, u64::MAX);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].range, 4..end);
        assert_eq!(ordinary.slots, 4);
        assert_eq!(ordinary.bytes_per_slot, mib / 4);
        assert_eq!(
            pairs[0].range.end - pairs[0].range.start
                + ordinary.slots as u64 * ordinary.bytes_per_slot,
            initial.slots as u64 * initial.bytes_per_slot,
        );

        let mut ordinary = initial;
        assert!(touching_pairs(
            &[4..4 + mib, 4 + mib..end + 1],
            8 * mib,
            &mut ordinary,
            u64::MAX
        )
        .is_empty());
        assert_eq!(ordinary, initial);
    }

    /// `a` and `b` are wide, the others narrow, and `hidden` lies between
    /// `b` and `c`.
    fn two_wide_columns_and_a_hidden_one(
        count: usize,
    ) -> (arrow::record_batch::RecordBatch, Vec<u8>) {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::file::properties::WriterProperties;

        let batch =
            RecordBatch::try_from_iter(["a", "b", "hidden", "c", "d", "e", "f"].into_iter().map(
                |column| {
                    let width = if matches!(column, "a" | "b") {
                        416
                    } else {
                        128
                    };
                    let values: ArrayRef = Arc::new(StringArray::from_iter_values(
                        (0..count).map(move |row| format!("{row:0>width$}")),
                    ));
                    (column, values)
                },
            ))
            .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(128)
            .set_write_batch_size(128)
            .set_dictionary_enabled(false)
            .build();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let payload = writer.into_inner().unwrap();
        (batch, payload)
    }

    /// A read of one byte of a touching pair fetches and keeps the whole pair.
    fn a_touching_pair_is_retained_whole(
        io: &StorageIo,
        cache: &'static BlockCache,
        file_len: u64,
        pair: &Range<usize>,
    ) {
        let reader = RangedReader::new(io, cache, "data", file_len);
        let range = pair.start as u64..pair.end as u64;
        assert!(reader
            .ahead
            .touching_pairs
            .set(vec![TouchingPair {
                range: range.clone(),
                bytes: Mutex::default(),
            }])
            .is_ok());
        reader
            .read_touching_pair(range.start..range.start + 1)
            .unwrap();
        let retained = reader.ahead.touching_pairs.get().unwrap()[0]
            .bytes
            .lock()
            .unwrap();
        assert_eq!(retained.len(), pair.len());
    }

    /// An exact read that starts in a chunk's window and ends past it takes
    /// the rest from the windows queued behind it: no more of a queued window
    /// than the read still lacks, and no more than the window holds.
    #[test]
    fn a_stitched_read_takes_only_what_it_lacks_from_a_queued_window() {
        use parquet::file::reader::ChunkReader;

        let payload: Vec<u8> = (0..=255).collect();
        let fixture = RangeFixture::new(payload.clone());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let reader = RangedReader::new(&fixture.io, cache, "data", 256);
        let chunks = vec![0..200, 200..256];
        assert!(reader.ahead.projected_chunks.set(chunks).is_ok());
        assert!(reader.ahead.growth.set(WindowBudget::ORDINARY).is_ok());
        let window = |range: Range<usize>| ReadWindow {
            start: range.start as u64,
            bytes: Bytes::copy_from_slice(&payload[range]),
        };
        {
            let mut windows = reader.ahead.windows.lock().unwrap();
            *windows.slot(Some(200), WindowBudget::ORDINARY.slots) = Some(window(0..40));
            windows
                .queued
                .insert(200, [window(40..120), window(120..130)].into());
        }

        // Twenty bytes are left to take from a queued window of eighty.
        let bytes = reader.get_bytes(10, 50).unwrap();
        assert_eq!(bytes.as_ref(), &payload[10..60]);
        assert_eq!(fixture.ranges().len(), 0);
        {
            let windows = reader.ahead.windows.lock().unwrap();
            let held = windows.find_slot(200).unwrap();
            assert_eq!((held.start, held.end()), (40, 120));
            assert_eq!(windows.cursors.get(&200), Some(&60));
        }

        // Forty bytes are left and the next queued window holds ten: the
        // read takes the ten and asks the store for the rest.
        let bytes = reader.get_bytes(100, 60).unwrap();
        assert_eq!(bytes.as_ref(), &payload[100..160]);
        let wire = fixture.ranges();
        assert_eq!((wire.len(), wire.first()), (1, Some(&(130..160))));
        let windows = reader.ahead.windows.lock().unwrap();
        let held = windows.find_slot(200).unwrap();
        assert_eq!((held.start, held.end()), (120, 130));
        assert!(windows.queued.is_empty());
    }

    #[test]
    fn requested_later_file_merges_touching_chunks_in_one_bounded_window() {
        let columns = ["a", "b", "c", "d", "e", "f"];
        let count = 2048;
        let (batch, payload) = two_wide_columns_and_a_hidden_one(count);
        let metadata =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&payload)).unwrap();
        let group = metadata.metadata().row_group(0);
        let chunk = |index| {
            let (start, len) = group.column(index).byte_range();
            usize::try_from(start).unwrap()..usize::try_from(start + len).unwrap()
        };
        let span = |first, last| {
            let (first, last) = (chunk(first), chunk(last));
            first.start..last.end
        };
        for idx in [0, 3, 4, 5] {
            assert_eq!(chunk(idx).end, chunk(idx + 1).start);
        }
        let pairs = [span(0, 1), span(3, 6)];
        assert!((1_048_577..=2_097_152).contains(&pairs[0].len()));
        assert!(pairs[1].len() <= usize::try_from(PAIRED_PREFETCH_CAP).unwrap());
        let hidden = chunk(2);
        let file_len = payload.len() as u64;
        let fixture = RangeFixture::new(payload);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let open = |io: &StorageIo| {
            ParquetRows::open_internal(
                io,
                "data",
                &columns,
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap()
        };
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        {
            let mut limit = open(&io);
            assert!(limit.advance().unwrap());
            assert_eq!(limit.value(0), CellValue::Str("0".repeat(416)));
        }
        let prefix = fixture.ranges();
        io.read_coalescing = true;
        {
            let mut limit = open(&io);
            assert!(limit.advance().unwrap());
        }
        assert_eq!(&fixture.ranges()[prefix.len()..], prefix);
        io.continued_file = true;
        let cancellation = crate::storage::ReadCancellation::default();
        let mut rows = open(&io.clone().with_cancellation(cancellation.clone()));
        let footer_end = fixture.ranges().len();
        cancel_at_the_next_range(&fixture, &cancellation, &mut rows);
        let cancelled = fixture.ranges();
        assert_eq!(&cancelled[footer_end..], &pairs[..1]);
        assert!(matches!(
            rows.next_batch(),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(fixture.ranges(), cancelled);
        drop(rows);
        let mut retry = open(&io);
        let start = fixture.ranges().len();
        let expected = batch.project(&[0, 1, 3, 4, 5, 6]).unwrap();
        let mut offset = 0;
        while let Some(view) = retry.next_batch().unwrap() {
            let nrows = view.rows;
            assert_eq!(
                retry.current.as_ref().unwrap().columns(),
                expected.slice(offset, nrows).columns()
            );
            offset += nrows;
        }
        assert_eq!(offset, count);
        let ranges = fixture.ranges();
        assert_eq!(&ranges[start..], &pairs);
        assert!(pairs
            .iter()
            .all(|p| p.end <= hidden.start || p.start >= hidden.end));

        a_touching_pair_is_retained_whole(&io, cache, file_len, &pairs[0]);
    }

    #[test]
    fn footer_reuse_rebinds_and_keeps_pins_charged_after_reset() {
        use crate::cache::MetadataMode;
        let file = advance_failure_fixture(32);
        let len = file.len();
        let fixture = RangeFixture::new(file);
        let io = fixture.io.clone().with_declared_len(len as u64);
        let cache = Box::leak(Box::new(BlockCache::new(256 * 1024)));
        cache.set_metadata_mode(MetadataMode::Footer);
        crate::read_profile::set_enabled(true);
        let first = open_advance_fixture(&io, &["id"], cache).unwrap();
        let second = open_advance_fixture(&io, &["score"], cache).unwrap();
        assert_eq!(first.column_names, ["id"]);
        assert_eq!(second.column_names, ["score"]);
        let work = crate::read_profile::metadata_work();
        assert_eq!((work.opens, work.parses, work.hits), (2, 1, 1));
        let live = cache.metadata_stats();
        assert_eq!(live.entries, 1);
        assert!(live.charged > 0);
        cache.set_max_bytes(0);
        assert_eq!(cache.metadata_stats().entries, 0);
        assert_eq!(cache.metadata_stats().charged, live.charged);
        drop(first);
        assert_eq!(cache.metadata_stats().charged, live.charged);
        drop(second);
        assert_eq!(cache.metadata_stats().charged, 0);
        cache.set_max_bytes(256 * 1024);
        cache.set_metadata_mode(MetadataMode::Shadow);
        for _ in 0..2 {
            open_advance_fixture(&io, &["id"], cache).unwrap();
        }
        let work = crate::read_profile::metadata_work();
        assert_eq!(
            (work.opens, work.parses, work.matches, work.hits),
            (4, 3, 2, 1)
        );
        cache.set_metadata_mode(MetadataMode::Off);
        assert_eq!(cache.metadata_stats().charged, 0);
        crate::read_profile::set_enabled(false);
    }

    #[test]
    fn footer_pressure_reclaims_only_idle_entries() {
        use crate::cache::{descriptors::Lookup, MetadataMode};
        let file = advance_failure_fixture(32);
        let len = file.len() as u64;
        let fixture = RangeFixture::new(file.clone());
        let io = &fixture.io;
        let physical = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&Bytes::from(file.clone()))
                .unwrap(),
        );
        let cache = BlockCache::new(1024 * 1024);
        cache.set_metadata_mode(MetadataMode::Footer);
        let lookup = |path: &str| cache.lookup_footer(io, path, len, &file);
        let publish = |path: &str| {
            let Lookup::Load(miss) = lookup(path) else {
                panic!("expected a miss for {path}");
            };
            cache.publish_footer(io, miss, &file, physical.clone())
        };

        let first = publish("first").unwrap();
        let unit = cache.metadata_stats().charged;
        // The shipping ceiling fits two entries exactly, with no spare byte.
        cache.set_max_bytes((200 * unit).div_ceil(13));
        drop(publish("second").expect("13% fits the second footer"));
        // One extra byte needs both slots. No partial eviction on refusal.
        let Lookup::Load(miss) = lookup("large") else {
            panic!("expected a miss");
        };
        let mut larger = file.clone();
        larger.push(0);
        assert!(cache
            .publish_footer(io, miss, &larger, physical.clone())
            .is_none());
        assert_eq!(cache.metadata_stats().entries, 2);

        // The oldest entry has an active reader. Replacing the idle
        // entry should succeed without unpublishing the first one.
        let third = publish("third").expect("idle second footer can fund third");
        assert!(matches!(lookup("second"), Lookup::Load(_)));
        assert!(publish("fourth").is_none());
        assert!(matches!(lookup("first"), Lookup::Hit(_)));
        assert!(matches!(lookup("third"), Lookup::Hit(_)));
        assert_eq!(cache.metadata_stats().pinned, 2 * unit);

        // A reset hides both entries but does not refund their pins.
        cache.set_metadata_mode(MetadataMode::Full);
        assert!(matches!(lookup("fourth"), Lookup::Parse));
        drop(first);
        drop(publish("fourth").unwrap());
        // One retired pin and one idle entry. Reclaim the latter.
        drop(publish("fifth").expect("retired bytes count against the cap"));
        assert!(matches!(lookup("fourth"), Lookup::Load(_)));
        assert_eq!(cache.metadata_stats().charged, 2 * unit);
        drop(third);
        assert_eq!(cache.metadata_stats().charged, unit);
    }

    #[test]
    fn footer_publication_is_scoped_and_fenced() {
        use crate::cache::{descriptors::Lookup, MetadataMode};
        let file = advance_failure_fixture(32);
        let len = file.len() as u64;
        let fixture = RangeFixture::new(file.clone());
        let other = RangeFixture::new(file.clone());
        let cache = BlockCache::new(256 * 1024);
        cache.set_metadata_mode(MetadataMode::Footer);
        let io = &fixture.io;
        let physical = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&Bytes::from(file.clone()))
                .unwrap(),
        );
        let load = || match cache.lookup_footer(io, "data", len, &file) {
            Lookup::Load(miss) => miss,
            _ => panic!("expected an empty directory"),
        };
        let stale = load();
        cache.set_metadata_mode(MetadataMode::Off);
        cache.set_metadata_mode(MetadataMode::Footer);
        assert!(cache
            .publish_footer(io, stale, &file, physical.clone())
            .is_none());
        let mut misses: Vec<_> = (0..8).map(|_| load()).collect();
        let installed = std::thread::scope(|s| {
            let jobs: Vec<_> = misses
                .drain(..)
                .map(|miss| {
                    let (cache, data, metadata) = (&cache, &file, physical.clone());
                    s.spawn(move || cache.publish_footer(io, miss, data, metadata).is_some())
                })
                .collect();
            jobs.into_iter()
                .filter_map(|job| job.join().unwrap().then_some(()))
                .count()
        });
        assert_eq!(installed, 1);
        assert!(matches!(
            cache.lookup_footer(io, "data", len, &file),
            Lookup::Hit(_)
        ));
        assert!(matches!(
            cache.lookup_footer(io, "data", len, &file[1..]),
            Lookup::Parse
        ));
        assert!(matches!(
            cache.lookup_footer(io, "data", len + 1, &file),
            Lookup::Load(_)
        ));
        assert!(matches!(
            cache.lookup_footer(&other.io, "data", len, &file),
            Lookup::Load(_)
        ));
        let block = vec![0; 32768];
        for n in 0..9 {
            cache.keep_bytes(io, &format!("block-{n}"), &block, true);
        }
        assert!(cache.memory_stats().evicted > 0);
        assert!(cache.memory_stats().charged + cache.metadata_stats().charged <= 256 * 1024);
        assert!(matches!(
            cache.lookup_footer(io, "data", len, &file),
            Lookup::Hit(_)
        ));
        drop(fixture);
        assert_eq!(cache.metadata_stats().charged, 0);
    }

    #[test]
    fn head_derived_lookahead_bypasses_descriptor_scope() {
        let file = advance_failure_fixture(32);
        let len = file.len() as u64;
        let fixture = RangeFixture::new(file);
        let cache = Box::leak(Box::new(BlockCache::new(256 * 1024)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        let io = &fixture.io;
        let bytes = io
            .read(read_footer(
                io,
                "data",
                None,
                None,
                FooterFetch::Cached(cache),
                false,
            ))
            .unwrap()
            .unwrap();
        let ranged = RangedReader::new(io, cache, "data", len);
        crate::read_profile::set_enabled(true);
        let parsed = ParquetRows::parse_footer(&ranged, &bytes).unwrap();
        assert!(
            parsed.pin.is_none(),
            "HEAD-derived bytes entered descriptor retention"
        );
        assert_eq!(cache.metadata_stats().entries, 0);
        assert_eq!(crate::read_profile::metadata_work().opens, 0);
        crate::read_profile::set_enabled(false);
    }

    #[test]
    fn footer_profile_counts_logical_work_even_when_bytes_hit() {
        let file = advance_failure_fixture(32);
        let len = file.len();
        let fixture = RangeFixture::new(file);
        let io = fixture.io.clone().with_declared_len(len as u64);
        let cache = Box::leak(Box::new(BlockCache::new(256 * 1024)));
        let snapshot = || {
            let doc: serde_json::Value =
                serde_json::from_str(&crate::memory::global_json(None)).unwrap();
            doc["parquet_metadata"].clone()
        };
        crate::read_profile::set_enabled(true);
        let first = open_advance_fixture(&io, &["id"], cache).unwrap();
        let ranges = fixture.ranges();
        let second = open_advance_fixture(&io, &["score"], cache).unwrap();
        assert_eq!(first.row_groups_total, second.row_groups_total);
        assert_eq!(fixture.ranges(), ranges);
        let observed = snapshot();
        assert_eq!(observed["opens"], 2);
        assert_eq!(observed["parses"], 2);
        assert_eq!(observed["parsed"], 2);
        assert!(observed["footer_bytes"].as_u64().unwrap() > 16);
        crate::read_profile::set_enabled(false);
        open_advance_fixture(&io, &["id"], cache).unwrap();
        assert_eq!(snapshot(), observed);
    }

    #[test]
    fn range_profile_partitions_successful_reads_and_reuse() {
        use crate::read_profile::{
            parquet_ranges, set_enabled, PgDatalakeParquetRanges, PgDatalakeRangeTotals,
        };

        let fixture = RangeFixture::new(vec![4; 64]);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let reader = RangedReader::new(&fixture.io, cache, "data", 64);
        set_enabled(true);
        reader.get_bytes(60, 4).unwrap();
        reader
            .ahead
            .projected_chunks
            .set(std::iter::once(8..24).collect())
            .unwrap();
        reader.get_read(8).unwrap().read_exact(&mut [0; 1]).unwrap();
        reader.get_bytes(12, 18).unwrap();
        reader.get_bytes(4, 28).unwrap();
        reader
            .get_read(40)
            .unwrap()
            .read_exact(&mut [0; 3])
            .unwrap();
        fixture
            .fail_next
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(reader.get_bytes(44, 5).is_err());
        set_enabled(false);
        RangedReader::new(&fixture.io, cache, "data", 64)
            .get_bytes(44, 5)
            .unwrap();

        let profile = parquet_ranges(true);
        assert_eq!(profile.footer, PgDatalakeRangeTotals { reads: 1, bytes: 4 });
        assert_eq!(
            profile.exact,
            PgDatalakeRangeTotals {
                reads: 2,
                bytes: 34
            }
        );
        assert_eq!(
            profile.window,
            PgDatalakeRangeTotals {
                reads: 1,
                bytes: 16
            }
        );
        assert_eq!(
            profile.sequential_exact,
            PgDatalakeRangeTotals { reads: 1, bytes: 3 }
        );
        assert_eq!(profile.coalesced, PgDatalakeRangeTotals::default());
        assert_eq!(profile.exact_reused_bytes, 12);
        assert_eq!(profile.exact_reread_bytes, 16);
        assert_eq!(parquet_ranges(false), PgDatalakeParquetRanges::default());
        assert_eq!(
            fixture.ranges(),
            vec![60..64, 8..24, 24..30, 4..32, 40..43, 44..49, 44..49]
        );
    }

    #[test]
    fn range_window_resumes_and_shares_bytes_after_the_stream_is_dropped() {
        let start = 8;
        let window_end = start + usize::try_from(PARQUET_READ_AHEAD).unwrap();
        let chunk_end = window_end + 1024;
        let file_end = chunk_end + 12;
        let data: Vec<u8> = (0..file_end)
            .map(|position| u8::try_from(position % 127).unwrap())
            .collect();
        let fixture = RangeFixture::new(data.clone());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let new_reader = || {
            let reader = RangedReader::new(&fixture.io, cache, "data", file_end as u64);
            reader
                .ahead
                .projected_chunks
                .set(std::iter::once(start as u64..chunk_end as u64).collect())
                .unwrap();
            reader
        };
        let reader = new_reader();

        let unused = reader.get_read(start as u64).unwrap();
        drop(unused);
        assert_eq!(fixture.ranges().len(), 0);

        let mut header = reader.get_read(start as u64).unwrap();
        let mut byte = [0];
        fixture
            .fail_next
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(header.read(&mut byte).is_err());
        assert!(header.read(&mut byte).is_err());
        assert_eq!(fixture.ranges(), vec![start..window_end]);

        let reader = new_reader();
        let mut header = reader.get_read(start as u64).unwrap();
        header.read_exact(&mut byte).unwrap();
        assert_eq!(byte[0], data[start]);
        drop(header);

        let mut resumed = reader.get_read((start + 1) as u64).unwrap();
        resumed.read_exact(&mut byte).unwrap();
        assert_eq!(byte[0], data[start + 1]);
        drop(resumed);

        let body_start = start + 3;
        let body_end = window_end + 32;
        assert_eq!(
            reader
                .get_bytes(body_start as u64, body_end - body_start)
                .unwrap()[..],
            data[body_start..body_end]
        );
        assert_eq!(
            fixture.ranges(),
            vec![start..window_end, start..window_end, window_end..body_end],
            "a fresh reader loads its prefix once and reuses it across header and body reads"
        );

        let mut tail = reader.get_read((chunk_end - 3) as u64).unwrap();
        let mut buf = [0; 10];
        assert_eq!(tail.read(&mut buf).unwrap(), 3);
        assert_eq!(&buf[..3], &data[chunk_end - 3..chunk_end]);
        assert_eq!(tail.read(&mut buf[..5]).unwrap(), 5);
        assert_eq!(&buf[..5], &data[chunk_end..chunk_end + 5]);
        assert_eq!(tail.read(&mut buf).unwrap(), 7);
        assert_eq!(&buf[..7], &data[chunk_end + 5..file_end]);
        assert_eq!(tail.read(&mut buf).unwrap(), 0);
        // A request enclosing the full window uses one exact range rather
        // than two large fragments. The stream can still use the old window.
        assert_eq!(reader.get_bytes(0, file_end).unwrap()[..], data[..]);
        let mut eof = reader.get_read((file_end - 2) as u64).unwrap();
        assert_eq!(eof.read(&mut buf).unwrap(), 2);
        assert_eq!(eof.read(&mut buf).unwrap(), 0);
        assert_eq!(&buf[..2], &data[file_end - 2..file_end]);
        assert!(reader.get_bytes((file_end - 1) as u64, 2).is_err());
        assert!(reader.get_bytes(u64::MAX, 2).is_err());
        assert_eq!(
            fixture.ranges(),
            vec![
                start..window_end,
                start..window_end,
                window_end..body_end,
                chunk_end - 3..chunk_end,
                chunk_end..chunk_end + 5,
                chunk_end + 5..file_end,
                0..file_end,
                file_end - 2..file_end,
            ]
        );
    }

    /// One uncompressed row group in pages of 8 KiB. Row `i` of a column
    /// holds the column's base plus `i`.
    fn uncompressed_int_columns(rows_n: usize, columns: &[(&str, i64)]) -> Vec<u8> {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        let col = |base: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..i64::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch =
            RecordBatch::try_from_iter(columns.iter().map(|&(name, base)| (name, col(base))))
                .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(8 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    #[test]
    fn range_prefetch_overlaps_continued_column_windows_and_preserves_first_pull() {
        use std::sync::atomic::AtomicBool;

        // 4 projected columns separated by an unprojected gap column so
        // coalescing cannot merge them; 4096 rows => multiple 1024-row batches
        // and multiple 8 KiB pages per column.
        let rows_n = 4096usize;
        let data = uncompressed_int_columns(
            rows_n,
            &[
                ("c0", 0),
                ("gap0", 10_000),
                ("c1", 20_000),
                ("gap1", 30_000),
                ("c2", 40_000),
                ("c3", 50_000),
            ],
        );

        let projection = ["c0", "c1", "c2", "c3"];

        // Control: budgeted with range_prefetch_concurrency = 1.
        let control_fixture = RangeFixture::new(data.clone());
        let control_cache = Box::leak(Box::new(BlockCache::new(0)));
        let control_io = control_fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        let mut control_rows = ParquetRows::open_internal(
            &control_io,
            "data",
            &projection,
            RowDeletes::default(),
            None,
            control_cache,
            None,
        )
        .unwrap();
        let first_batch = control_rows.next_batch().unwrap().unwrap();
        assert_eq!(first_batch.live_idx.len(), 1024);
        let control_first_pull = control_fixture.ranges();

        // Candidate: budgeted with range_prefetch_concurrency = 4.
        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.range_prefetch_concurrency = 4;
        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &projection,
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();

        // Batch 0 must keep exact first-pull wire parity (no premature prefetch).
        let b0 = rows.next_batch().unwrap().unwrap();
        assert_eq!(b0.live_idx.len(), 1024);
        assert_eq!(
            fixture.ranges(),
            control_first_pull,
            "first pull must not issue speculative prefetch before continuation"
        );

        // Batch 1 (continued scan): hold the first range GET mid-body and assert
        // that sibling column-chunk range GETs arrive concurrently before release.
        let prefix = fixture.ranges().len();
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range_and_complete(held.clone());
        let overlap_count = std::thread::scope(|scope| {
            let observer = scope.spawn(|| {
                let in_flight = fixture.overlapping(&held, prefix, 4);
                let _ = release.send(());
                in_flight
            });
            let mut total = b0.live_idx.len();
            while let Some(batch) = rows.next_batch().unwrap() {
                for &idx in &batch.live_idx {
                    let r = i64::try_from(batch.start_abs + u64::from(idx)).unwrap();
                    assert_eq!(batch.cols[0].i64s()[idx as usize], r);
                    assert_eq!(batch.cols[1].i64s()[idx as usize], 20_000 + r);
                    assert_eq!(batch.cols[2].i64s()[idx as usize], 40_000 + r);
                    assert_eq!(batch.cols[3].i64s()[idx as usize], 50_000 + r);
                }
                total += batch.live_idx.len();
            }
            assert_eq!(total, rows_n);
            observer.join().unwrap()
        });
        assert!(
            overlap_count >= 4,
            "expected >=4 concurrent column-window GETs while first response was held, observed {overlap_count}"
        );
    }

    /// P1-2 (review): a COMPLETE scan at depth=4 must issue the same GET set
    /// and byte total as depth=1 — wire parity for the whole scan, not just
    /// the first pull. Guards against lookahead-then-discard, `ExtendSlot`
    /// fallback re-fetches, and over-queuing beyond eventual demand.
    #[test]
    fn range_prefetch_full_scan_wire_parity_depth1_vs_depth4() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        let rows_n = 4096usize;
        let col = |base: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..i64::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch = RecordBatch::try_from_iter([
            ("c0", col(0)),
            ("gap", col(10_000)),
            ("c1", col(20_000)),
            ("gap2", col(30_000)),
            ("c2", col(40_000)),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(8 * 1024)
            .set_max_row_group_row_count(Some(1024))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let drain = |concurrency: usize| -> (Vec<std::ops::Range<usize>>, usize, usize) {
            let fixture = RangeFixture::new(data.clone());
            let cache = Box::leak(Box::new(BlockCache::new(0)));
            let mut io = fixture
                .io
                .clone()
                .with_read_window_growth(ReadWindowGrowth::Budgeted);
            io.range_prefetch_concurrency = concurrency;
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["c0", "c1", "c2"],
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap();
            let mut batches = 0usize;
            let mut live = 0usize;
            while let Some(b) = rows.next_batch().unwrap() {
                batches += 1;
                live += b.live_idx.len();
            }
            let ranges = fixture.ranges();
            let bytes: usize = ranges.iter().map(|r| r.end - r.start).sum();
            (ranges, bytes, live + batches)
        };

        let (r1, b1, l1) = drain(1);
        let (r4, b4, l4) = drain(4);
        assert_eq!(l1, l4, "row/batch totals must match across depths");
        // Depth>=1 waves merge touching windows into single GETs (fewer
        // requests, same span), so GET-set identity is too strict. The wire
        // invariants: identical byte UNION (coverage), identical byte TOTAL,
        // and no extra requests at higher depth.
        let union = |rs: &[std::ops::Range<usize>]| -> Vec<(usize, usize)> {
            let mut sorted = rs.to_vec();
            sorted.sort_by_key(|r| (r.start, r.end));
            let mut out: Vec<(usize, usize)> = Vec::new();
            for r in sorted {
                match out.last_mut() {
                    Some(last) if r.start <= last.1 => last.1 = last.1.max(r.end),
                    _ => out.push((r.start, r.end)),
                }
            }
            out
        };
        assert_eq!(
            union(&r1),
            union(&r4),
            "complete-scan byte coverage must be identical at depth 1 and depth 4"
        );
        assert_eq!(b1, b4, "complete-scan wire byte total must be identical");
        assert!(
            r4.len() <= r1.len(),
            "depth 4 must not issue more GETs than depth 1 ({} > {})",
            r4.len(),
            r1.len()
        );
    }

    #[test]
    fn range_prefetch_overlaps_single_column_lookahead_windows() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::AtomicBool;

        // Single column > 2.5 MiB uncompressed so it spans multiple 1 MiB windows.
        let rows_n = 360_000usize;
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows_n).unwrap(),
        ));
        let batch = RecordBatch::try_from_iter([("c0", col)]).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(64 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.range_prefetch_concurrency = 4;
        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["c0"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();

        let b0 = rows.next_batch().unwrap().unwrap();
        assert_eq!(b0.live_idx.len(), 1024);

        let prefix = fixture.ranges().len();
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range_and_complete(held.clone());
        let overlap_count = std::thread::scope(|scope| {
            let observer = scope.spawn(|| {
                let in_flight = fixture.overlapping(&held, prefix, 3);
                let _ = release.send(());
                in_flight
            });
            let mut total = b0.live_idx.len();
            let mut sum: i64 = (0..1024).sum();
            while let Some(batch) = rows.next_batch().unwrap() {
                for &idx in &batch.live_idx {
                    let v = batch.cols[0].i64s()[idx as usize];
                    assert_eq!(v, i64::try_from(batch.start_abs + u64::from(idx)).unwrap());
                    sum += v;
                }
                total += batch.live_idx.len();
            }
            assert_eq!(total, rows_n);
            assert_eq!(
                sum,
                (i64::try_from(rows_n).unwrap() - 1) * i64::try_from(rows_n).unwrap() / 2
            );
            observer.join().unwrap()
        });
        assert!(
            overlap_count >= 3,
            "expected >=3 concurrent contiguous lookahead windows on 2.8 MiB single column, observed {overlap_count}"
        );
    }

    #[test]
    fn range_prefetch_cancellation_aborts_in_flight_wave_and_retries_cleanly() {
        use std::sync::atomic::AtomicBool;

        let rows_n = 4096usize;
        let data = uncompressed_int_columns(
            rows_n,
            &[
                ("c0", 0),
                ("gap0", 10_000),
                ("c1", 20_000),
                ("gap1", 30_000),
                ("c2", 40_000),
            ],
        );

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let cancellation = crate::storage::ReadCancellation::default();
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted)
            .with_cancellation(cancellation.clone());
        io.range_prefetch_concurrency = 4;

        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["c0", "c1", "c2"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        assert_eq!(rows.next_batch().unwrap().unwrap().live_idx.len(), 1024);

        let prefix = fixture.ranges().len();
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range(held.clone());
        let observed = std::thread::scope(|scope| {
            let watcher = scope.spawn(|| {
                let in_flight = fixture.overlapping(&held, prefix, 3);
                cancellation.cancel();
                in_flight
            });
            assert!(matches!(
                rows.next_batch(),
                Err(StorageError::ReadInterrupted)
            ));
            drop(release);
            watcher.join().unwrap()
        });
        assert!(
            observed >= 3,
            "expected >=3 concurrent requests before cancel, saw {observed}"
        );
        // Cancellation is sticky and triggers no further wire traffic.
        let after_cancel = fixture.ranges();
        assert!(matches!(
            rows.next_batch(),
            Err(StorageError::ReadInterrupted)
        ));
        assert_eq!(fixture.ranges(), after_cancel);

        // Fresh retry at the same pin returns exact oracle rows.
        let mut retry_io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        retry_io.range_prefetch_concurrency = 4;
        let mut retry = ParquetRows::open_internal(
            &retry_io,
            "data",
            &["c0", "c1", "c2"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut total = 0usize;
        while let Some(batch) = retry.next_batch().unwrap() {
            for &idx in &batch.live_idx {
                let r = i64::try_from(batch.start_abs + u64::from(idx)).unwrap();
                assert_eq!(batch.cols[0].i64s()[idx as usize], r);
                assert_eq!(batch.cols[1].i64s()[idx as usize], 20_000 + r);
                assert_eq!(batch.cols[2].i64s()[idx as usize], 40_000 + r);
            }
            total += batch.live_idx.len();
        }
        assert_eq!(total, rows_n);
    }

    #[test]
    fn range_prefetch_revocation_fails_closed_mid_wave() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::Ordering;

        let rows_n = 4096usize;
        let col = |base: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..i64::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch =
            RecordBatch::try_from_iter([("c0", col(0)), ("gap", col(10_000)), ("c1", col(20_000))])
                .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(8 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.range_prefetch_concurrency = 4;

        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["c0", "c1"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        assert_eq!(rows.next_batch().unwrap().unwrap().live_idx.len(), 1024);

        // Inject HTTP 403 on the next range GET in the prefetch wave.
        fixture.fail_next.store(true, Ordering::Release);
        assert!(matches!(
            rows.next_batch(),
            Err(StorageError::ReadDenied(_))
        ));
        let after_deny = fixture.ranges();
        assert!(matches!(
            rows.next_batch(),
            Err(StorageError::ReadDenied(_))
        ));
        assert_eq!(fixture.ranges(), after_deny);
    }

    #[test]
    fn range_prefetch_overlaps_continued_group_ranges() {
        // Two separated chunks cannot be combined. Exercise ordinary growth.
        check_group_overlap(false);
    }

    #[test]
    fn continued_group_respects_configured_width() {
        // Four chunks become three windows. Exercise continued group delivery.
        check_group_overlap(true);
    }

    fn check_group_overlap(merge: bool) {
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        // Gaps exceed 64 KiB. Only adjacent projected leaves can combine.
        let rows_n = 2048usize;
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows_n).unwrap(),
        ));
        let gap: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..rows_n).map(|i| format!("{i:0>96}")),
        ));
        let scores: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..i64::try_from(rows_n).unwrap()).map(|i| i * 3),
        ));
        let mut columns = vec![
            ("id", ids.clone()),
            ("gap", gap.clone()),
            ("score", scores.clone()),
        ];
        let mut projection = vec!["id", "score"];
        if merge {
            columns.extend([("next", ids), ("gap2", gap), ("last", scores)]);
            projection.extend(["next", "last"]);
        }
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(Some(1024))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.read_coalescing = true;
        io.group_read_policy = GroupReadPolicy::from_settings(16_384, GROUP_PREFETCH_OFF);
        io.range_prefetch_concurrency = if merge { 2 } else { 4 };

        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &projection,
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        // Pull row group 0 first.
        let b0 = rows.next_batch().unwrap().unwrap();
        assert_eq!(b0.live_idx.len(), 1024);

        // Entering row group 1: hold first range and confirm second window overlaps.
        let prefix = fixture.ranges().len();
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range_and_complete(held.clone());
        // Arrival order can differ from submission order. Block both slots
        // so neither can legitimately admit a third request during the probe.
        let second = merge.then(|| fixture.hold_next_range_and_complete(held.clone()));
        let overlap = std::thread::scope(|scope| {
            let observer = scope.spawn(|| {
                let mut count = fixture.overlapping(&held, prefix, 2);
                if merge {
                    // Leave a third request, beyond the width, time to show.
                    std::thread::sleep(Duration::from_millis(500));
                    count = fixture.ranges().len() - prefix;
                }
                let _ = release.send(());
                if let Some(sender) = second {
                    let _ = sender.send(());
                }
                count
            });
            let b1 = rows.next_batch().unwrap().unwrap();
            assert_eq!(b1.live_idx.len(), 1024);
            for &idx in &b1.live_idx {
                let r = i64::try_from(b1.start_abs + u64::from(idx)).unwrap();
                assert_eq!(b1.cols[0].i64s()[idx as usize], r);
                assert_eq!(b1.cols[1].i64s()[idx as usize], r * 3);
                if merge {
                    assert_eq!(b1.cols[2].i64s()[idx as usize], r);
                    assert_eq!(b1.cols[3].i64s()[idx as usize], r * 3);
                }
            }
            assert!(rows.next_batch().unwrap().is_none());
            observer.join().unwrap()
        });
        if merge {
            assert_eq!(fixture.ranges().len() - prefix, 3);
            assert_eq!(overlap, 2, "continued group exceeded configured width");
        }
        assert!(
            overlap >= 2,
            "expected >=2 concurrent windows on continued row group, observed {overlap}"
        );
    }

    #[test]
    fn range_prefetch_respects_deletes_and_four_mib_retained_cap() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        // 2 columns of ~2.8 MiB each (> 4 MiB combined) + position & equality deletes.
        let rows_n = 360_000usize;
        let col0: ArrayRef = Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows_n).unwrap(),
        ));
        let col1: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..i64::try_from(rows_n).unwrap()).map(|i| i % 97),
        ));
        let batch = RecordBatch::try_from_iter([("id", col0), ("tag", col1)]).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(64 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let mut deletes = RowDeletes::default();
        deletes.positions.insert(1);
        deletes.positions.insert(2048);
        deletes.positions.insert(150_000);
        deletes.equality.push(EqDeleteMatch {
            columns: vec!["tag".into()],
            values: vec![CellValue::Int64(13)],
            sequence_number: 2,
        });

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.range_prefetch_concurrency = 8;

        let mut rows =
            ParquetRows::open_internal(&io, "data", &["id"], deletes.clone(), None, cache, None)
                .unwrap();
        let mut live_count = 0usize;
        let mut checksum = 0i64;
        while let Some(batch) = rows.next_batch().unwrap() {
            for &idx in &batch.live_idx {
                let abs = batch.start_abs + u64::from(idx);
                assert!(!deletes.positions.contains(&abs));
                assert_ne!(i64::try_from(abs).unwrap() % 97, 13);
                assert_eq!(
                    batch.cols[0].i64s()[idx as usize],
                    i64::try_from(abs).unwrap()
                );
                live_count += 1;
                checksum = checksum.wrapping_add(i64::try_from(abs).unwrap());
            }
        }
        let expected_live: Vec<i64> = (0..i64::try_from(rows_n).unwrap())
            .filter(|&i| !deletes.positions.contains(&u64::try_from(i).unwrap()) && i % 97 != 13)
            .collect();
        assert_eq!(live_count, expected_live.len());
        assert_eq!(
            checksum,
            expected_live
                .iter()
                .fold(0i64, |acc, &v| acc.wrapping_add(v))
        );
    }

    fn narrow_scan_data() -> Vec<u8> {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        let rows_n = 16_384usize;
        let col = |base: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..i64::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch = RecordBatch::try_from_iter([
            ("c0", col(0)),
            ("gap0", col(100_000)),
            ("c1", col(200_000)),
            ("gap1", col(300_000)),
            ("c2", col(400_000)),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(16 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    #[test]
    fn range_parent_constrains_bulk_runs_before_issuing_demand() {
        use crate::published_reader::{RangeAdmission, ReadCancellation};
        let data = narrow_scan_data();
        let len = data.len() as u64;
        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        // At 224 KiB the prefetch budget can hold both adjacent chunks.
        // Only the request ceiling prevents a single oversized merge.
        for (kb, expected_ranges) in [(1024, 2), (224, 3), (192, 3), (64, 7)] {
            let before = fixture.ranges().len();
            let owner = RangeAdmission::new(2, kb * 1024).unwrap();
            let mut io = fixture
                .io
                .clone()
                .with_declared_len(len)
                .with_read_window_growth(ReadWindowGrowth::Bulk)
                .with_cancellation(ReadCancellation::default().with_range_admission(&owner));
            io.read_coalescing = true;
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["c0", "gap0"],
                RowDeletes::default(),
                None,
                cache,
                None,
            )
            .unwrap();
            let mut count = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                for &idx in &view.live_idx {
                    assert_eq!(view.cols[0].i64s()[idx as usize], count);
                    assert_eq!(view.cols[1].i64s()[idx as usize], 100_000 + count);
                    count += 1;
                }
            }
            assert_eq!(count, 16_384);
            let seen = fixture.ranges();
            let ranges = &seen[before..];
            assert_eq!(ranges.len(), expected_ranges, "budget {kb} KiB");
            assert_eq!(owner.stats().admitted, ranges.len() as u64);
            let largest = ranges.iter().map(Range::len).max().unwrap();
            assert!(largest <= kb * 1024);
            assert_eq!(owner.stats().peak_requests, 1);
            eprintln!(
                "budget_kib={kb} signed_ranges={} range_bytes={} max_range={largest} rows={count}",
                ranges.len(),
                ranges.iter().map(Range::len).sum::<usize>()
            );
        }
    }

    // Fixed assignment simulates independent scan sessions. Only the first
    // file per participant lacks EOF evidence. No shared cache or scheduler.
    #[test]
    fn bulk_first_file_cost_is_independent_of_participant_count() {
        let bulk: ReadWindowGrowth = serde_json::from_str(r#""bulk""#).unwrap();
        let data = narrow_scan_data();
        let len = data.len() as u64;
        let fixture = RangeFixture::new(data);
        fixture
            .deny_next_head
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let scan = |mode, participants, projection: &[&str], stop| {
            let start = fixture.ranges().len();
            for file in 0..12 {
                let mut io = fixture
                    .io
                    .clone()
                    .with_declared_len(len)
                    .with_read_window_growth(mode);
                io.continued_file = file >= participants;
                io.read_coalescing = true;
                let mut rows = ParquetRows::open_internal(
                    &io,
                    "data",
                    projection,
                    RowDeletes::default(),
                    None,
                    cache,
                    None,
                )
                .unwrap();
                let mut count = 0;
                while let Some(view) = rows.next_batch().unwrap() {
                    for &idx in &view.live_idx {
                        for (name, col) in projection.iter().zip(&view.cols) {
                            let base = match *name {
                                "c0" => 0,
                                "gap0" => 100_000,
                                "c1" => 200_000,
                                "gap1" => 300_000,
                                "c2" => 400_000,
                                _ => unreachable!(),
                            };
                            assert_eq!(col.i64s()[idx as usize], base + count);
                        }
                        count += 1;
                    }
                    if stop {
                        break;
                    }
                }
                if stop {
                    assert_eq!(count, 1024);
                    break;
                }
                assert_eq!(count, 16_384);
            }
            let ranges = fixture.ranges();
            let traffic = (
                ranges.len() - start,
                ranges[start..].iter().map(Range::len).sum::<usize>(),
            );
            eprintln!(
                "{mode:?} participants={participants} leaves={} stop={stop} {traffic:?}",
                projection.len()
            );
            traffic
        };
        let sparse = ["c0", "c1", "c2"];
        let wide = ["c0", "gap0", "c1", "gap1", "c2"];
        let ordinary = ReadWindowGrowth::Budgeted;
        assert_eq!(
            scan(ordinary, 4, &sparse, true),
            scan(ReadWindowGrowth::Off, 4, &sparse, true)
        );
        assert!(scan(bulk, 4, &sparse, true).1 > scan(ordinary, 4, &sparse, true).1);
        for (projection, per_file) in [(&sparse[..], 4), (&wide[..], 2)] {
            let three = scan(ordinary, 3, projection, false);
            let four = scan(ordinary, 4, projection, false);
            assert!(four.0 > three.0);
            let eager = scan(bulk, 3, projection, false);
            assert_eq!(eager, scan(bulk, 4, projection, false));
            assert_eq!(eager.0, 12 * per_file);
            assert!(eager.0 < three.0);
            assert!(eager.1 <= four.1 + 4 * 16 * 1024);
        }
    }

    /// Gap 2a (q3 shape): narrow (1..=4 column) single-RG projections preserve
    /// exact file-1 Batch-0 LIMIT-1 wire parity under `Budgeted`, then promote
    /// at open on continued files (`io.continued_file = true`) with
    /// `fill_on_continued_miss` so each projected column chunk lands in 1 GET
    /// (<= 3 data GETs for 3 non-adjacent columns, vs ~18-20 before), including
    /// when a `PruningOnly` join predicate is present.
    #[test]
    fn continued_narrow_scan_promotes_at_open_and_preserves_first_file_limit_one() {
        let rows_n = 16_384;
        let data = narrow_scan_data();
        let file_len = data.len() as u64;
        assert!(file_len >= crate::read_parallel::FOOTER_PREFETCH_MIN_FILE_LEN);

        let projection = ["c0", "c1", "c2"];

        // File 1 Batch-0 wire parity: Off vs Budgeted (io.continued_file = false).
        let off_fix = RangeFixture::new(data.clone());
        let off_cache = Box::leak(Box::new(BlockCache::new(0)));
        let off_io = off_fix.io.clone().with_declared_len(file_len);
        let mut off_rows = ParquetRows::open_internal(
            &off_io,
            "data",
            &projection,
            RowDeletes::default(),
            None,
            off_cache,
            None,
        )
        .unwrap();
        assert_eq!(off_rows.next_batch().unwrap().unwrap().live_idx.len(), 1024);
        let off_first_pull = off_fix.ranges();

        let bud_fix = RangeFixture::new(data.clone());
        let bud_cache = Box::leak(Box::new(BlockCache::new(0)));
        let bud_io = bud_fix
            .io
            .clone()
            .with_declared_len(file_len)
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        let mut bud_rows = ParquetRows::open_internal(
            &bud_io,
            "data",
            &projection,
            RowDeletes::default(),
            None,
            bud_cache,
            None,
        )
        .unwrap();
        assert_eq!(bud_rows.next_batch().unwrap().unwrap().live_idx.len(), 1024);
        assert_eq!(
            bud_fix.ranges(),
            off_first_pull,
            "file 1 Batch 0 must keep exact wire parity with Off"
        );

        // File 2 (io.continued_file = true): 1 suffix footer GET + 3 column GETs = 4 total,
        // without predicate, with a PruningOnly join hint and with a condition.
        let join_hint = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Ge {
            field: "c0".into(),
            value: serde_json::json!(0),
        }));
        // Conditions of the scan itself change nothing about it either.
        let own = ScanPredicate::Or(vec![
            ScanPredicate::IsNull { field: "c1".into() },
            ScanPredicate::Ge {
                field: "c0".into(),
                value: serde_json::json!(0),
            },
        ]);
        for pred in [None, Some(&join_hint), Some(&own)] {
            let cont_fix = RangeFixture::new(data.clone());
            let cont_cache = Box::leak(Box::new(BlockCache::new(0)));
            let mut cont_io = cont_fix
                .io
                .clone()
                .with_declared_len(file_len)
                .with_read_window_growth(ReadWindowGrowth::Budgeted);
            cont_io.continued_file = true;
            let mut rows = ParquetRows::open_internal(
                &cont_io,
                "data",
                &projection,
                RowDeletes::default(),
                pred,
                cont_cache,
                None,
            )
            .unwrap();
            let mut total = 0usize;
            while let Some(view) = rows.next_batch().unwrap() {
                for &idx in &view.live_idx {
                    let r = i64::try_from(view.start_abs + u64::from(idx)).unwrap();
                    assert_eq!(view.cols[0].i64s()[idx as usize], r);
                    assert_eq!(view.cols[1].i64s()[idx as usize], 200_000 + r);
                    assert_eq!(view.cols[2].i64s()[idx as usize], 400_000 + r);
                }
                total += view.live_idx.len();
            }
            assert_eq!(total, rows_n);
            let total_gets = cont_fix.ranges().len();
            assert!(
                total_gets <= 4,
                "expected <= 4 GETs (1 footer + 3 chunks) on continued 3-col file, got {total_gets}: {:?}",
                cont_fix.ranges()
            );
        }
    }

    #[test]
    fn small_and_regular_batches_consume_the_footer_overlap() {
        use arrow::array::{ArrayRef, Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        let cache = Box::leak(Box::new(BlockCache::new(0)));

        for n in [512i64, 1024, 1025] {
            let text = "z".repeat(400);
            let batch = RecordBatch::try_from_iter([
                (
                    "payload",
                    Arc::new(StringArray::from_iter_values((0..n).map(|_| text.as_str())))
                        as ArrayRef,
                ),
                (
                    "x",
                    Arc::new(Int64Array::from_iter_values(0..n)) as ArrayRef,
                ),
                (
                    "y",
                    Arc::new(Int64Array::from_iter_values(n..2 * n)) as ArrayRef,
                ),
            ])
            .unwrap();
            let props = WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .build();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            let data = writer.into_inner().unwrap();
            let len = data.len() as u64;
            assert!(len >= crate::read_parallel::FOOTER_PREFETCH_MIN_FILE_LEN);
            for mode in [ReadWindowGrowth::Bulk, ReadWindowGrowth::Budgeted] {
                let fixture = RangeFixture::new(data.clone());
                let mut io = fixture
                    .io
                    .clone()
                    .with_declared_len(len)
                    .with_read_window_growth(mode);
                io.read_coalescing = true;
                io.continued_file = mode == ReadWindowGrowth::Budgeted;
                let mut rows = ParquetRows::open_internal(
                    &io,
                    "data",
                    &["x", "y"],
                    RowDeletes::default(),
                    None,
                    cache,
                    None,
                )
                .unwrap();
                let mut total = 0;
                while let Some(batch) = rows.next_batch().unwrap() {
                    for &idx in &batch.live_idx {
                        assert_eq!(batch.cols[0].i64s()[idx as usize], total);
                        assert_eq!(batch.cols[1].i64s()[idx as usize], n + total);
                        total += 1;
                    }
                }
                assert_eq!(total, n);
                let ranges = fixture.ranges();

                assert_eq!(
                    ranges.len(),
                    if n == 512 { 1 } else { 2 },
                    "{n} {mode:?} {ranges:?}"
                );
                assert!(ranges.iter().skip(1).all(|r| r.end <= ranges[0].start));
            }
        }
    }

    /// Gap 2a (inventory shape): four adjacent projected columns totaling
    /// <= 2 MiB on a continued single-RG file collapse into ONE touching-run
    /// data GET (+ 1 suffix footer GET = 2 GETs total for the entire file).
    #[test]
    fn continued_four_adjacent_columns_merge_into_one_touching_run() {
        use arrow::array::{ArrayRef, Int32Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;

        let rows_n = 16_384usize;
        let col = |base: i32| -> ArrayRef {
            Arc::new(Int32Array::from_iter_values(
                (0..i32::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch = RecordBatch::try_from_iter([
            ("inv_date_sk", col(1_000_000)),
            ("inv_item_sk", col(2_000_000)),
            ("inv_warehouse_sk", col(3_000_000)),
            ("inv_quantity_on_hand", col(0)),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(16 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let file_len = data.len() as u64;
        assert!(file_len >= crate::read_parallel::FOOTER_PREFETCH_MIN_FILE_LEN);

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_declared_len(file_len)
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.read_coalescing = true;
        io.continued_file = true;

        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &[
                "inv_date_sk",
                "inv_item_sk",
                "inv_warehouse_sk",
                "inv_quantity_on_hand",
            ],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let mut total = 0usize;
        while let Some(view) = rows.next_batch().unwrap() {
            for &idx in &view.live_idx {
                let r = i32::try_from(view.start_abs + u64::from(idx)).unwrap();
                assert_eq!(view.cols[0].i32s()[idx as usize], 1_000_000 + r);
                assert_eq!(view.cols[3].i32s()[idx as usize], r);
            }
            total += view.live_idx.len();
        }
        let ranges = fixture.ranges();
        assert!(
            ranges[1].end <= ranges[0].start,
            "touching run re-read footer bytes: {ranges:?}"
        );
        assert_eq!(total, rows_n);
        assert_eq!(
            fixture.ranges().len(),
            2,
            "expected exactly 2 GETs (1 suffix footer + 1 touching run), got {:?}",
            fixture.ranges()
        );
    }

    /// Gap 2b: on a continued 3-column single-RG file (`io.continued_file = true`),
    /// `range_prefetch_concurrency = 4` overlaps all 3 non-adjacent projected
    /// column-chunk GETs in ONE concurrent HTTP wave right from Batch 0.
    #[test]
    fn continued_file_fill_window_overlaps_all_three_columns_in_one_wave() {
        use arrow::array::{ArrayRef, Int64Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::AtomicBool;

        let rows_n = 16_384usize;
        let col = |base: i64| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                (0..i64::try_from(rows_n).unwrap()).map(|i| base + i),
            ))
        };
        let batch = RecordBatch::try_from_iter([
            ("c0", col(0)),
            ("gap0", col(100_000)),
            ("c1", col(200_000)),
            ("gap1", col(300_000)),
            ("c2", col(400_000)),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(16 * 1024)
            .set_max_row_group_row_count(Some(rows_n))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();
        let file_len = data.len() as u64;

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut io = fixture
            .io
            .clone()
            .with_declared_len(file_len)
            .with_read_window_growth(ReadWindowGrowth::Budgeted);
        io.continued_file = true;
        io.range_prefetch_concurrency = 4;

        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["c0", "c1", "c2"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let after_footer = fixture.ranges().len();
        assert_eq!(after_footer, 1, "expected 1 suffix footer GET");

        // Hold the first data-chunk GET and observe all 3 column GETs arrive
        // concurrently in the same wave before releasing.
        let held = Arc::new(AtomicBool::new(false));
        let release = fixture.hold_next_range_and_complete(held.clone());
        let overlap = std::thread::scope(|scope| {
            let observer = scope.spawn(|| {
                let in_flight = fixture.overlapping(&held, after_footer, 3);
                let _ = release.send(());
                in_flight
            });
            let mut total = 0usize;
            while let Some(view) = rows.next_batch().unwrap() {
                for &idx in &view.live_idx {
                    let r = i64::try_from(view.start_abs + u64::from(idx)).unwrap();
                    assert_eq!(view.cols[0].i64s()[idx as usize], r);
                    assert_eq!(view.cols[1].i64s()[idx as usize], 200_000 + r);
                    assert_eq!(view.cols[2].i64s()[idx as usize], 400_000 + r);
                }
                total += view.live_idx.len();
            }
            assert_eq!(total, rows_n);
            observer.join().unwrap()
        });
        assert_eq!(
            overlap, 3,
            "expected all 3 column chunks overlapped in one wave, observed {overlap}"
        );
        assert_eq!(
            fixture.ranges().len(),
            4,
            "expected 4 total GETs (1 footer + 3 overlapped chunks), got {:?}",
            fixture.ranges()
        );
    }

    /// Gap 2c: `Decimal128` columns whose values fit in `i64` with `scale >= 0`
    /// emit `BatchKind::Decimal64` directly (zero `format_decimal128` `String`
    /// allocations), and a batch with a value beyond `i64` emits
    /// `BatchKind::Decimal128`, without a `String` either.
    #[test]
    fn decimal128_batch_emits_decimal64_and_keeps_wide_values_as_stored() {
        use arrow::array::{ArrayRef, Decimal128Array};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let narrow: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                Some(0),
                Some(-1),
                Some(12_345),
                None,
                Some(-9_999_999),
            ])
            .with_precision_and_scale(7, 2)
            .unwrap(),
        );
        let wide: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                Some(123_456_789_012_345_678_901_234_567_890_i128),
                Some(-1),
                Some(0),
                None,
                Some(42),
            ])
            .with_precision_and_scale(38, 4)
            .unwrap(),
        );
        let batch = RecordBatch::try_from_iter([("price", narrow), ("big", wide)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = writer.into_inner().unwrap();

        let fixture = RangeFixture::new(data);
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let mut rows = ParquetRows::open_internal(
            &fixture.io,
            "data",
            &["price", "big"],
            RowDeletes::default(),
            None,
            cache,
            None,
        )
        .unwrap();
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(view.cols[0].kind(), BatchKind::Decimal64);
        assert_eq!(view.cols[0].decimal_scale(), 2);
        assert_eq!(view.cols[0].rendered().len(), 0);
        assert_eq!(view.cols[0].i64s(), vec![0, -1, 12_345, 0, -9_999_999]);
        assert_eq!(view.cols[0].nulls, vec![0, 0, 0, 1, 0]);

        assert_eq!(view.cols[1].kind(), BatchKind::Decimal128);
        assert_eq!(view.cols[1].decimal_scale(), 4);
        assert_eq!(view.cols[1].rendered().len(), 0);
        let big = view.cols[1].i128s();
        assert_eq!(big[..3], [123_456_789_012_345_678_901_234_567_890, -1, 0]);
        assert_eq!(view.cols[1].nulls[3], 1);
    }
}

#[cfg(test)]
mod bc_year_tests {
    use super::{civil_from_days, format_date32, format_pg_date_days, format_timestamp_micros};

    const DAY: i64 = 86_400 * 1_000_000;

    /// Two whole 400-year cycles, a day at a time from 0000-03-01, against
    /// the rule of the calendar itself, then single days far from them.
    #[test]
    fn civil_dates_follow_the_gregorian_calendar_day_by_day() {
        let (mut year, mut month, mut day) = (0_i64, 3_u32, 1_u32);
        for days in -719_468..-719_468 + 2 * 146_097 {
            assert_eq!(civil_from_days(days), (year, month, day), "{days}");
            let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            let length = match month {
                2 if leap => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            if day < length {
                day += 1;
            } else if month < 12 {
                (month, day) = (month + 1, 1);
            } else {
                (year, month, day) = (year + 1, 1, 1);
            }
        }
        assert_eq!((year, month, day), (800, 3, 1));
        for (days, date) in [
            (0, (1970, 1, 1)),
            (-1, (1969, 12, 31)),
            (11_016, (2000, 2, 29)),
            (2_932_896, (9999, 12, 31)),
            (-719_469, (0, 2, 29)),
            (-2_440_550, (-4712, 1, 1)),
            (-719_468 - 146_097, (-400, 3, 1)),
            (-719_468 - 146_097 - 1, (-400, 2, 29)),
            (i64::from(i32::MAX), (5_881_580, 7, 11)),
            (i64::from(i32::MIN), (-5_877_641, 6, 23)),
        ] {
            assert_eq!(civil_from_days(days), date, "{days}");
        }
    }

    #[test]
    fn dates_before_1_ce_are_spelled_the_postgresql_way() {
        // civil_from_days yields astronomical years; PostgreSQL has no year 0
        // and wants ` BC`, so every BC date rendered the old way failed at
        // the input function (#183)
        assert_eq!(format_pg_date_days(-2_440_550), "4713-01-01 BC");
        assert_eq!(format_pg_date_days(-755_687), "0100-01-01 BC");
        assert_eq!(format_pg_date_days(-719_528), "0001-01-01 BC");
        assert_eq!(format_date32(-719_528), "0001-01-01 BC");
        // AD is unchanged, including the first AD day
        assert_eq!(format_pg_date_days(-719_162), "0001-01-01");
        assert_eq!(format_pg_date_days(0), "1970-01-01");
        assert_eq!(format_date32(19_723), "2024-01-01");
    }

    #[test]
    fn timestamps_before_1_ce_carry_bc_last() {
        assert_eq!(
            format_timestamp_micros(-2_440_550 * DAY + 3661 * 1_000_000 + 500_000),
            "4713-01-01 01:01:01.500000+00 BC"
        );
        assert_eq!(
            format_timestamp_micros(-719_528 * DAY),
            "0001-01-01 00:00:00.000000+00 BC"
        );
        assert_eq!(format_timestamp_micros(0), "1970-01-01 00:00:00.000000+00");
        assert_eq!(
            format_timestamp_micros(1_700_000_000_000_000),
            "2023-11-14 22:13:20.000000+00"
        );
    }
}
