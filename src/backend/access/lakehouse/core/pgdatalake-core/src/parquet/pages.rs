//! Pages that cannot hold a wanted row are not read. The column index of a
//! file gives the bounds of each page of a column, the offset index the rows
//! and the place of each page. Both are optional: one that is absent, does not
//! fit the footer or does not pay leaves the row group whole.
use super::{
    row_positions::SelectedRows, BatchReader, RangeBatch, RangedReader, RgTruth, StorageError,
};
use crate::read_profile::ParquetRangePath;
use anvai_io_contracts::predicate::ScanPredicate;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::page_index::PageIndexBuilder;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::column_index::{ColumnIndexMetaData, PrimitiveColumnIndex};
use parquet::file::page_index::index_reader::{decode_column_index, decode_offset_index};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::statistics::Statistics;
use parquet::DecodeResult;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

/// One read of page indexes, with what lies between those asked for.
const MAX_INDEX: u64 = 1024 * 1024;

/// The indexes are at most this part of what the groups hold of the projection.
const INDEX_SHARE: u64 = 16;

/// What the pages of one group may take: they are in memory together.
const MAX_GROUP: u64 = 16 * 1024 * 1024;

/// Pages this close come in one read.
const MAX_GAP: u64 = 64 * 1024;

/// One read of pages, unless a single page is larger.
const MAX_READ: u64 = 8 * 1024 * 1024;

/// Rows of one group, ascending and apart.
type Rows = Vec<Range<u64>>;

/// A page of a column a condition names.
struct Page {
    rows: Range<u64>,
    /// The column with the statistics of this page alone.
    column: ColumnChunkMetaData,
    /// Every row is NULL.
    empty: bool,
}

/// What is left to read of a file.
pub(super) struct PageChoice {
    pub(super) groups: Vec<usize>,
    /// Rows of the file.
    runs: Vec<Range<u64>>,
    selection: RowSelection,
    metadata: ArrowReaderMetadata,
    /// Rows of the groups that are read, in pages that are not.
    pub(super) skipped: u64,
}

/// A condition on the groups of a file that are still to be read.
pub(super) struct Question<'a> {
    md: &'a Arc<ParquetMetaData>,
    names: &'a [&'a str],
    pred: &'a ScanPredicate,
    keep: &'a [usize],
    /// The columns to read.
    leaves: BTreeSet<usize>,
}

fn fields<'a>(pred: &'a ScanPredicate, found: &mut BTreeSet<&'a str>) {
    use ScanPredicate as P;
    match pred {
        P::PruningOnly(inner) => fields(inner, found),
        P::And(parts) | P::Or(parts) => parts.iter().for_each(|part| fields(part, found)),
        P::IsNull { field }
        | P::NotNull { field }
        | P::IntegerIn { field, .. }
        | P::Eq { field, .. }
        | P::Lt { field, .. }
        | P::Le { field, .. }
        | P::Gt { field, .. }
        | P::Ge { field, .. } => {
            found.insert(field);
        }
    }
}

/// Ascending ranges, those that touch or overlap joined.
fn joined(mut rows: Rows) -> Rows {
    rows.sort_unstable_by_key(|run| run.start);
    let mut out: Rows = Vec::with_capacity(rows.len());
    for run in rows.into_iter().filter(|run| run.start < run.end) {
        match out.last_mut() {
            Some(last) if run.start <= last.end => last.end = last.end.max(run.end),
            _ => out.push(run),
        }
    }
    out
}

fn common(left: &[Range<u64>], right: &[Range<u64>]) -> Rows {
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::new();
    while let (Some(a), Some(b)) = (left.get(i), right.get(j)) {
        let both = a.start.max(b.start)..a.end.min(b.end);
        if both.start < both.end {
            out.push(both);
        }
        if a.end <= b.end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// The rows for which the condition may hold. An AND leaves what each part
/// leaves, an OR what any part leaves: the pages of two columns need not end at
/// the same row. A column without pages says nothing.
fn candidates(
    pred: &ScanPredicate,
    names: &[&str],
    pages: &BTreeMap<usize, Vec<Page>>,
    count: u64,
) -> Rows {
    use ScanPredicate as P;
    let every = || std::iter::once(0..count).collect::<Rows>();
    let field = match pred {
        P::PruningOnly(inner) => return candidates(inner, names, pages, count),
        P::And(parts) => {
            return parts.iter().fold(every(), |left, part| {
                common(&left, &candidates(part, names, pages, count))
            })
        }
        P::Or(parts) if parts.is_empty() => return every(),
        P::Or(parts) => {
            let any = parts
                .iter()
                .flat_map(|part| candidates(part, names, pages, count));
            return joined(any.collect());
        }
        P::IsNull { field }
        | P::NotNull { field }
        | P::IntegerIn { field, .. }
        | P::Eq { field, .. }
        | P::Lt { field, .. }
        | P::Le { field, .. }
        | P::Gt { field, .. }
        | P::Ge { field, .. } => field,
    };
    let Some(pages) = position(names, field).and_then(|index| pages.get(&index)) else {
        return every();
    };
    let kept = pages.iter().filter(|page| {
        if page.empty {
            // No comparison holds for a NULL.
            return matches!(pred, P::IsNull { .. });
        }
        let rows = i64::try_from(page.rows.end - page.rows.start).unwrap_or(-1);
        super::rg_condition_truth(pred, Some(&page.column), rows) != RgTruth::NoMatch
    });
    joined(kept.map(|page| page.rows.clone()).collect())
}

/// An empty name marks a field no condition may use.
fn position(names: &[&str], field: &str) -> Option<usize> {
    names
        .iter()
        .position(|name| !name.is_empty() && *name == field)
}

/// The rows of each page, if the index fits the column: its pages lie in the
/// column one behind the other, and their rows cover the group.
fn page_rows(
    index: &OffsetIndexMetaData,
    column: &ColumnChunkMetaData,
    count: u64,
) -> Option<Rows> {
    let start = u64::try_from(column.data_page_offset()).ok()?;
    let first = u64::try_from(column.dictionary_page_offset().unwrap_or(i64::MAX)).ok()?;
    let limit = start
        .min(first)
        .checked_add(u64::try_from(column.compressed_size()).ok()?)?;
    let pages = index.page_locations();
    let mut at = start;
    let mut rows = Vec::with_capacity(pages.len());
    for (number, page) in pages.iter().enumerate() {
        let offset = u64::try_from(page.offset).ok()?;
        let size = u64::try_from(page.compressed_page_size).ok()?;
        let row = u64::try_from(page.first_row_index).ok()?;
        let next = match pages.get(number + 1) {
            Some(next) => u64::try_from(next.first_row_index).ok()?,
            None => count,
        };
        let fits = if number == 0 {
            offset == start && row == 0
        } else {
            offset >= at
        };
        if !fits || size == 0 || row >= next {
            return None;
        }
        at = offset.checked_add(size)?;
        rows.push(row..next);
    }
    (!rows.is_empty() && at <= limit).then_some(rows)
}

/// The least and the most of all pages.
fn bounds<T: Copy + PartialOrd>(index: &PrimitiveColumnIndex<T>) -> Option<(T, T)> {
    let least = index.min_values_iter().flatten().copied();
    let most = index.max_values_iter().flatten().copied();
    Some((
        least.reduce(|a, b| if b < a { b } else { a })?,
        most.reduce(|a, b| if b > a { b } else { a })?,
    ))
}

/// The pages of a column with their statistics, if they agree with those of
/// the whole group in the footer. Bounds of texts and bytes may be shortened
/// without a mark, so only the count of NULLs is taken from those columns.
fn column_pages(
    index: &ColumnIndexMetaData,
    rows: &[Range<u64>],
    column: &ColumnChunkMetaData,
) -> Option<Vec<Page>> {
    use ColumnIndexMetaData as C;
    if usize::try_from(index.num_pages()).ok()? != rows.len() {
        return None;
    }
    let whole = column.statistics()?;
    // Without these counts nothing speaks against a page marked as all NULL.
    let nulls: Vec<u64> = index
        .null_counts()?
        .iter()
        .map(|&count| u64::try_from(count).ok())
        .collect::<Option<_>>()?;
    if nulls.len() != rows.len() || nulls.iter().sum::<u64>() != whole.null_count_opt()? {
        return None;
    }
    macro_rules! agree {
        ($index:expr, $whole:expr) => {{
            let exact = $whole.min_is_exact() && $whole.max_is_exact();
            let total = $whole.min_opt().copied().zip($whole.max_opt().copied());
            if bounds($index) != total || (total.is_some() && !exact) {
                return None;
            }
        }};
    }
    match (index, whole) {
        (C::BOOLEAN(index), Statistics::Boolean(whole)) => agree!(index, whole),
        (C::INT32(index), Statistics::Int32(whole)) => agree!(index, whole),
        (C::INT64(index), Statistics::Int64(whole)) => agree!(index, whole),
        (C::BOOLEAN(_) | C::INT32(_) | C::INT64(_), _) => return None,
        _ => {}
    }
    let mut pages = Vec::with_capacity(rows.len());
    for (number, rows) in rows.iter().enumerate() {
        let empty = index.is_null_page(number);
        let nulls = nulls[number];
        // A page of NULLs alone counts them all, any other fewer.
        if empty != (nulls == rows.end - rows.start) {
            return None;
        }
        let nulls = Some(nulls);
        let statistics = match index {
            C::BOOLEAN(index) => Statistics::boolean(
                index.min_value(number).copied(),
                index.max_value(number).copied(),
                None,
                nulls,
                false,
            ),
            C::INT32(index) => Statistics::int32(
                index.min_value(number).copied(),
                index.max_value(number).copied(),
                None,
                nulls,
                false,
            ),
            C::INT64(index) => Statistics::int64(
                index.min_value(number).copied(),
                index.max_value(number).copied(),
                None,
                nulls,
                false,
            ),
            _ => Statistics::byte_array(None, None, None, nulls, false),
        };
        pages.push(Page {
            rows: rows.clone(),
            column: column
                .clone()
                .into_builder()
                .set_statistics(statistics)
                .build()
                .ok()?,
            empty,
        });
    }
    Some(pages)
}

fn place(offset: Option<i64>, length: Option<i32>, end: u64) -> Option<Range<u64>> {
    let start = u64::try_from(offset?).ok()?;
    let stop = start.checked_add(u64::try_from(length?).ok()?)?;
    (start >= 4 && start < stop && stop <= end).then_some(start..stop)
}

/// The indexes to read: the bounds of the columns `asked`, the places of the
/// pages of those and of every column of the projection. One missing place
/// leaves the pages of that group unknown, and the file as it was.
struct Wanted {
    bounds: BTreeMap<(usize, usize), Range<u64>>,
    places: BTreeMap<(usize, usize), Range<u64>>,
    span: Range<u64>,
}

impl<'a> Question<'a> {
    pub(super) fn new(
        md: &'a Arc<ParquetMetaData>,
        projection: &ProjectionMask,
        names: &'a [&'a str],
        pred: &'a ScanPredicate,
        keep: &'a [usize],
    ) -> Self {
        Self {
            md,
            names,
            pred,
            keep,
            leaves: (0..names.len())
                .filter(|&leaf| projection.leaf_included(leaf))
                .collect(),
        }
    }

    /// The pages to read, or nothing if that does not pay: it has to leave out
    /// half of the rows. `tail` is what came with the footer.
    pub(super) fn choose(
        &self,
        ranged: &RangedReader,
        options: ArrowReaderOptions,
        tail: Option<(u64, Bytes)>,
    ) -> Result<Option<PageChoice>, StorageError> {
        let Some(&footer) = ranged.ahead.footer_start.get() else {
            return Ok(None);
        };
        let mut asked = BTreeSet::new();
        fields(self.pred, &mut asked);
        let asked: BTreeSet<usize> = asked
            .into_iter()
            .filter_map(|field| position(self.names, field))
            .collect();
        if asked.is_empty() || self.leaves.is_empty() || self.md.page_index().is_some() {
            return Ok(None);
        }
        let ceiling = ranged.io.range_ceiling();
        let Some(wanted) = self.wanted(&asked, footer) else {
            return Ok(None);
        };
        let span = wanted.span.clone();
        let held = tail.filter(|(start, bytes)| {
            *start <= span.start && span.end <= start + bytes.len() as u64
        });
        let (start, bytes) = match held {
            Some(held) => held,
            None if span.end - span.start > ceiling => return Ok(None),
            None => (
                span.start,
                Bytes::from(ranged.fetch(span, ParquetRangePath::Coalesced)?),
            ),
        };
        let cut = |at: &Range<u64>| &bytes[(at.start - start) as usize..(at.end - start) as usize];
        Ok(self.decide(options, &wanted, ceiling, cut))
    }

    fn wanted(&self, asked: &BTreeSet<usize>, footer: u64) -> Option<Wanted> {
        let (md, leaves) = (self.md, &self.leaves);
        let mut bounds = BTreeMap::new();
        let mut places = BTreeMap::new();
        let mut payload = 0_u64;
        for &group in self.keep {
            let columns = md.row_group(group).columns();
            for &leaf in leaves {
                payload = payload
                    .checked_add(u64::try_from(columns.get(leaf)?.compressed_size()).ok()?)?;
            }
            for &leaf in asked.union(leaves) {
                let column = columns.get(leaf)?;
                if column.file_path().is_some() {
                    return None;
                }
                let at = place(
                    column.offset_index_offset(),
                    column.offset_index_length(),
                    footer,
                );
                places.insert((group, leaf), at?);
                if asked.contains(&leaf) {
                    let at = (column.column_index_offset(), column.column_index_length());
                    if let Some(at) = place(at.0, at.1, footer) {
                        bounds.insert((group, leaf), at);
                    }
                }
            }
        }
        let every = || bounds.values().chain(places.values());
        let span = every().map(|at| at.start).min()?..every().map(|at| at.end).max()?;
        let size = span.end - span.start;
        (!bounds.is_empty() && size <= MAX_INDEX && size.checked_mul(INDEX_SHARE)? <= payload)
            .then_some(Wanted {
                bounds,
                places,
                span,
            })
    }

    fn decide<'b>(
        &self,
        options: ArrowReaderOptions,
        wanted: &Wanted,
        ceiling: u64,
        cut: impl Fn(&Range<u64>) -> &'b [u8],
    ) -> Option<PageChoice> {
        let (md, leaves) = (self.md, &self.leaves);
        let mut index = PageIndexBuilder::default();
        index.allocate_offset_indexes(md.num_row_groups(), self.names.len());
        let mut groups = Vec::with_capacity(self.keep.len());
        let mut runs = Vec::new();
        let mut chosen = Vec::new();
        let (mut kept, mut total, mut before) = (0, 0, 0);
        let mut start = 0_u64;
        for (number, group) in md.row_groups().iter().enumerate() {
            let count = u64::try_from(group.num_rows()).ok()?;
            let first = start;
            start = start.checked_add(count)?;
            if self.keep.binary_search(&number).is_err() {
                continue;
            }
            total += count;
            let mut places = BTreeMap::new();
            let mut pages = BTreeMap::new();
            for (&(_, leaf), at) in wanted.places.range((number, 0)..(number + 1, 0)) {
                let places_of = decode_offset_index(cut(at)).ok()?;
                let rows = page_rows(&places_of, group.column(leaf), count)?;
                if let Some(at) = wanted.bounds.get(&(number, leaf)) {
                    let column = group.column(leaf);
                    let found = decode_column_index(cut(at), column.column_type())
                        .ok()
                        .and_then(|index| column_pages(&index, &rows, column));
                    if let Some(found) = found {
                        pages.insert(leaf, found);
                    }
                }
                places.insert(leaf, (places_of, rows));
            }
            let rows = candidates(self.pred, self.names, &pages, count);
            if rows.is_empty() {
                continue;
            }
            if !affordable(group, leaves, &places, &rows, ceiling) {
                return None;
            }
            // The selection counts the rows of the groups that are read.
            chosen.extend(
                rows.iter()
                    .map(|run| (before + run.start) as usize..(before + run.end) as usize),
            );
            runs.extend(rows.iter().map(|run| first + run.start..first + run.end));
            kept += rows.iter().map(|run| run.end - run.start).sum::<u64>();
            before = before.checked_add(count)?;
            for (leaf, (places, _)) in places {
                index.put_offset_index(places, number, leaf);
            }
            groups.push(number);
        }
        if kept.checked_mul(2)? > total {
            return None;
        }
        let metadata = ParquetMetaData::clone(md)
            .into_builder()
            .set_page_index(Some(Arc::new(index.build())))
            .build();
        Some(PageChoice {
            selection: RowSelection::from_consecutive_ranges(
                chosen.into_iter(),
                usize::try_from(before).ok()?,
            ),
            metadata: ArrowReaderMetadata::try_new(Arc::new(metadata), options).ok()?,
            skipped: before - kept,
            groups,
            runs: joined(runs),
        })
    }
}

/// Whether the wanted pages of one group fit in memory, and each in one read.
fn affordable(
    group: &RowGroupMetaData,
    leaves: &BTreeSet<usize>,
    places: &BTreeMap<usize, (OffsetIndexMetaData, Rows)>,
    wanted: &[Range<u64>],
    ceiling: u64,
) -> bool {
    let mut held = 0_u64;
    for leaf in leaves {
        let Some((index, rows)) = places.get(leaf) else {
            return false;
        };
        let column = group.column(*leaf);
        let dictionary = column
            .dictionary_page_offset()
            .map_or(0, |at| (column.data_page_offset() - at).max(0) as u64);
        let mut largest = dictionary;
        held = held.saturating_add(dictionary);
        for (page, rows) in index.page_locations().iter().zip(rows) {
            // The first range that ends behind the start of the page.
            let near = wanted.partition_point(|run| run.end <= rows.start);
            if wanted.get(near).is_some_and(|run| run.start < rows.end) {
                let size = page.compressed_page_size.max(0) as u64;
                largest = largest.max(size);
                held = held.saturating_add(size);
            }
        }
        if largest > ceiling {
            return false;
        }
    }
    held <= MAX_GROUP
}

/// Neighbouring ranges in one read, in the order of the file.
fn reads(due: &[Range<u64>], ceiling: u64) -> Vec<Range<u64>> {
    let mut sorted = due.to_vec();
    sorted.sort_unstable_by_key(|range| range.start);
    let mut out: Vec<Range<u64>> = Vec::new();
    for range in sorted {
        match out.last_mut() {
            Some(last)
                if range.start.saturating_sub(last.end) <= MAX_GAP
                    && range.end.max(last.end) - last.start <= MAX_READ.min(ceiling) =>
            {
                last.end = last.end.max(range.end);
            }
            _ => out.push(range),
        }
    }
    out
}

fn fetch(ranged: &RangedReader, due: &[Range<u64>]) -> Result<Vec<Bytes>, StorageError> {
    let reads = reads(due, ranged.io.range_ceiling());
    let fetched: Vec<Bytes> = if ranged.io.range_prefetch_concurrency > 1 && reads.len() > 1 {
        ranged
            .fetch_ranges_concurrent(&reads, RangeBatch::ContinuedGroup)?
            .into_iter()
            .map(Bytes::from)
            .collect()
    } else {
        reads
            .iter()
            .map(|read| {
                ranged
                    .fetch(read.clone(), ParquetRangePath::Coalesced)
                    .map(Bytes::from)
            })
            .collect::<Result<_, _>>()?
    };
    due.iter()
        .map(|range| {
            let held = reads.partition_point(|read| read.start <= range.start);
            let (read, bytes) = held
                .checked_sub(1)
                .and_then(|held| reads.get(held).zip(fetched.get(held)))
                .filter(|(read, _)| range.end <= read.end)
                .ok_or_else(|| StorageError::Decode("Parquet page outside its read".into()))?;
            Ok(bytes.slice((range.start - read.start) as usize..(range.end - read.start) as usize))
        })
        .collect()
}

impl PageChoice {
    pub(super) fn positions(&self) -> SelectedRows {
        SelectedRows::from_runs(self.runs.iter().cloned())
    }

    /// Reads the pages group by group, each when its first row is asked for.
    pub(super) fn read(
        self,
        ranged: &RangedReader,
        projection: ProjectionMask,
    ) -> Result<BatchReader, StorageError> {
        let decode = |error: parquet::errors::ParquetError| StorageError::Decode(error.to_string());
        let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(self.metadata)
            .with_projection(projection)
            .with_batch_size(ranged.io.decode_batch_rows.get())
            .with_row_groups(self.groups)
            .with_row_selection(self.selection)
            .build()
            .map_err(decode)?;
        let ranged = ranged.clone();
        Ok(Box::new(std::iter::from_fn(move || loop {
            match decoder.try_decode().map_err(decode) {
                Ok(DecodeResult::Data(batch)) => return Some(Ok(batch)),
                Ok(DecodeResult::Finished) => return None,
                Ok(DecodeResult::NeedsData(due)) => {
                    let pushed = fetch(&ranged, &due)
                        .and_then(|parts| decoder.push_ranges(due, parts).map_err(decode));
                    if let Err(error) = pushed {
                        return Some(Err(error));
                    }
                }
                Err(error) => return Some(Err(error)),
            }
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::super::pos_delete_applicability_tests::RangeFixture;
    use super::*;
    use crate::cache::BlockCache;
    use crate::parquet::ReadWindowGrowth;
    use crate::parquet::{ParquetRows, RowDeletes};
    use crate::range_admission::RangeAdmission;
    use crate::storage::{ReadCancellation, StorageIo};
    use anvai_io_contracts::predicate::IntegerSet;
    use arrow::array::{
        ArrayRef, BooleanArray, Date32Array, Decimal128Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Type;
    use parquet::file::metadata::ColumnIndexBuilder;
    use parquet::file::page_index::offset_index::PageLocation;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
    use serde_json::json;

    const ROWS: usize = 24_000;

    /// A generator that needs no crate: xorshift.
    struct Dice(u64);

    impl Dice {
        fn below(&mut self, end: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % end as u64) as usize
        }
    }

    /// `up` ascends, `near` ascends roughly, `any` has no order, `gaps` has
    /// long runs of NULL. Each value follows from the row.
    fn value(column: &str, row: usize) -> Option<i64> {
        let row = row as i64;
        let mixed = row.wrapping_mul(7919).rem_euclid(ROWS as i64);
        match column {
            "up" | "day" | "moment" => Some(row / 3),
            "flag" => (row % 17 != 0).then_some(i64::from(row > 9_100)),
            "money" => Some(row - 12_000),
            "near" => Some(row + mixed % 900),
            "any" => (mixed % 11 != 0).then_some(mixed),
            "gaps" => ((row / 2500) % 3 != 1 && row % 13 != 0).then_some(row),
            _ => unreachable!(),
        }
    }

    const COLUMNS: [&str; 8] = [
        "up", "near", "any", "gaps", "day", "flag", "moment", "money",
    ];

    /// The constant a host sends for this value of the column.
    fn literal(column: &str, number: i64) -> serde_json::Value {
        match column {
            "day" => json!({ "date": number }),
            "moment" => json!({ "timestamp": number }),
            "flag" => json!(number > 0),
            "money" => {
                let sign = if number < 0 { "-" } else { "" };
                let digits = number.abs();
                json!({"decimal": format!("{sign}{}.{:02}", digits / 100, digits % 100)})
            }
            _ => json!(number),
        }
    }

    fn number(literal: &serde_json::Value) -> i64 {
        let decimal = || literal["decimal"].as_str()?.replace('.', "").parse().ok();
        literal
            .as_i64()
            .or_else(|| literal.as_bool().map(i64::from))
            .or_else(|| literal["date"].as_i64())
            .or_else(|| literal["timestamp"].as_i64())
            .or_else(decimal)
            .unwrap()
    }

    fn batch() -> RecordBatch {
        let long = |name: &str| {
            Arc::new(Int64Array::from_iter((0..ROWS).map(|row| value(name, row)))) as ArrayRef
        };
        let short =
            |name: &'static str| (0..ROWS).map(move |row| value(name, row).map(|v| v as i32));
        let text = (0..ROWS).map(|row| Some(format!("{row:0100}")));
        RecordBatch::try_from_iter([
            ("up", long("up")),
            ("near", long("near")),
            ("text", Arc::new(StringArray::from_iter(text)) as _),
            ("any", Arc::new(Int32Array::from_iter(short("any"))) as _),
            ("gaps", long("gaps")),
            ("day", Arc::new(Date32Array::from_iter(short("day"))) as _),
            (
                "flag",
                Arc::new(BooleanArray::from_iter(
                    (0..ROWS).map(|row| value("flag", row).map(|v| v > 0)),
                )) as _,
            ),
            (
                "moment",
                Arc::new(TimestampMicrosecondArray::from_iter(
                    (0..ROWS).map(|row| value("moment", row)),
                )) as _,
            ),
            (
                "money",
                Arc::new(
                    Decimal128Array::from_iter(
                        (0..ROWS).map(|row| value("money", row).map(i128::from)),
                    )
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
                ) as _,
            ),
        ])
        .unwrap()
    }

    fn file(statistics: EnabledStatistics) -> Vec<u8> {
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(8_000))
            .set_data_page_row_count_limit(500)
            .set_write_batch_size(100)
            .set_column_data_page_size_limit("text".into(), 7_000)
            .set_statistics_enabled(statistics)
            .set_dictionary_enabled(false)
            .set_column_dictionary_enabled("near".into(), true)
            .build();
        let batch = batch();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    fn condition(dice: &mut Dice, depth: usize) -> ScanPredicate {
        use ScanPredicate as P;
        if depth > 0 && dice.below(2) == 0 {
            let parts = (0..=dice.below(3))
                .map(|_| condition(dice, depth - 1))
                .collect();
            return if dice.below(2) == 0 {
                P::And(parts)
            } else {
                P::Or(parts)
            };
        }
        let column = COLUMNS[dice.below(COLUMNS.len())];
        let field = column.to_owned();
        let number = value(column, dice.below(ROWS)).unwrap_or(-1) + dice.below(3) as i64 - 1;
        let value = literal(column, number);
        match dice.below(9) {
            8 if column == "up" || column == "any" => P::IntegerIn {
                field,
                keys: IntegerSet::from_json(&json!([number, number + 40, number + 9_000])).unwrap(),
            },
            0 => P::Lt { field, value },
            1 => P::Le { field, value },
            2 => P::Gt { field, value },
            3 => P::Ge { field, value },
            4 => P::IsNull { field },
            5 => P::NotNull { field },
            _ => P::Eq { field, value },
        }
    }

    fn holds(pred: &ScanPredicate, row: usize) -> bool {
        use ScanPredicate as P;
        let compare = |field: &str, wanted: &serde_json::Value, test: fn(i64, i64) -> bool| {
            let wanted = number(wanted);
            value(field, row).is_some_and(|value| test(value, wanted))
        };
        match pred {
            P::PruningOnly(inner) => holds(inner, row),
            P::And(parts) => parts.iter().all(|part| holds(part, row)),
            P::Or(parts) => parts.iter().any(|part| holds(part, row)),
            P::IsNull { field } => value(field, row).is_none(),
            P::NotNull { field } => value(field, row).is_some(),
            P::Eq { field, value } => compare(field, value, |a, b| a == b),
            P::Lt { field, value } => compare(field, value, |a, b| a < b),
            P::Le { field, value } => compare(field, value, |a, b| a <= b),
            P::Gt { field, value } => compare(field, value, |a, b| a > b),
            P::Ge { field, value } => compare(field, value, |a, b| a >= b),
            P::IntegerIn { field, keys } => {
                value(field, row).is_some_and(|value| keys.overlaps(value, value))
            }
        }
    }

    /// The rows returned, each checked against its position; pages skipped or
    /// not.
    fn read(io: &StorageIo, predicate: &ScanPredicate, deletes: RowDeletes) -> (Vec<usize>, bool) {
        let mut io = io.clone().with_read_window_growth(ReadWindowGrowth::Bulk);
        io.read_coalescing = true;
        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &[
                "any", "text", "up", "near", "gaps", "day", "flag", "moment", "money",
            ],
            deletes,
            Some(predicate),
            Box::leak(Box::new(BlockCache::new(0))),
            None,
        )
        .unwrap();
        let mut found = Vec::new();
        while let Some(view) = rows.next_batch().unwrap() {
            for &index in &view.live_idx {
                let row = view.start_abs as usize + index as usize;
                assert_eq!(view.cols[2].i64s[index as usize], value("up", row).unwrap());
                assert_eq!(
                    view.cols[3].i64s[index as usize],
                    value("near", row).unwrap()
                );
                found.push(row);
            }
        }
        (found, rows.page_rows_skipped > 0)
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
        StorageIo::test_handle(Box::new(store), "pages")
    }

    #[test]
    fn no_wanted_row_is_lost_with_its_page() {
        let indexed = memory(file(EnabledStatistics::Page));
        let bare = memory(file(EnabledStatistics::Chunk));
        let mut dice = Dice(0x5EED_1234_ABCD);
        let mut skipped = 0;
        for _ in 0..150 {
            let predicate = condition(&mut dice, 2);
            let wanted: Vec<usize> = (0..ROWS).filter(|&row| holds(&predicate, row)).collect();
            for (io, pages) in [(&indexed, true), (&bare, false)] {
                let (found, chosen) = read(io, &predicate, RowDeletes::default());
                assert!(found.is_sorted(), "{predicate:?}");
                let lost = wanted.iter().find(|row| found.binary_search(row).is_err());
                assert_eq!(lost, None, "{predicate:?}");
                assert!(pages || !chosen);
                skipped += usize::from(chosen);
            }
        }
        assert!(skipped > 30, "{skipped}");
    }

    #[test]
    fn a_page_is_read_alone_and_deletes_keep_their_rows() {
        let indexed = RangeFixture::new(file(EnabledStatistics::Page));
        let bare = RangeFixture::new(file(EnabledStatistics::Chunk));
        let cost = |fixture: &RangeFixture, predicate: &ScanPredicate, deletes: RowDeletes| {
            let before = fixture.ranges().len();
            let (found, chosen) = read(&fixture.io, predicate, deletes);
            let ranges = &fixture.ranges()[before..];
            let bytes: usize = ranges.iter().map(ExactSizeIterator::len).sum();
            (found, chosen, ranges.len(), bytes)
        };
        let one = ScanPredicate::Eq {
            field: "up".into(),
            value: json!(4_000),
        };
        let (found, chosen, reads, bytes) = cost(&indexed, &one, RowDeletes::default());
        assert_eq!((found, chosen), (vec![12_000, 12_001, 12_002], true));
        let (found, chosen, whole_reads, whole) = cost(&bare, &one, RowDeletes::default());
        assert_eq!((found.len(), chosen), (3, false));
        println!("pages {reads} reads {bytes} bytes, group {whole_reads} reads {whole} bytes");
        assert!(bytes * 2 < whole, "{bytes} of {whole}");
        let mut deletes = RowDeletes::default();
        deletes.positions.extend([12_001, 500]);
        let (found, chosen, _, _) = cost(&indexed, &one, deletes);
        assert_eq!((found, chosen), (vec![12_000, 12_002], true));
        // More than half of what the groups hold is wanted.
        let most = ScanPredicate::Ge {
            field: "up".into(),
            value: json!(3_000),
        };
        assert!(!cost(&indexed, &most, RowDeletes::default()).1);
        // Every page may hold it: the groups are read as before.
        let any = ScanPredicate::Eq {
            field: "any".into(),
            value: json!(5_001),
        };
        assert!(!cost(&indexed, &any, RowDeletes::default()).1);
    }

    fn column(kind: Type, statistics: Statistics) -> ColumnChunkMetaData {
        let field = SchemaType::primitive_type_builder("c", kind)
            .build()
            .unwrap();
        let descriptor = ColumnDescriptor::new(Arc::new(field), 1, 0, ColumnPath::from("c"));
        ColumnChunkMetaData::builder(Arc::new(descriptor))
            .set_dictionary_page_offset(Some(50))
            .set_data_page_offset(100)
            .set_total_compressed_size(350)
            .set_statistics(statistics)
            .build()
            .unwrap()
    }

    fn places(pages: &[(i64, i32, i64)]) -> OffsetIndexMetaData {
        OffsetIndexMetaData {
            page_locations: pages
                .iter()
                .map(
                    |&(offset, compressed_page_size, first_row_index)| PageLocation {
                        offset,
                        compressed_page_size,
                        first_row_index,
                    },
                )
                .collect(),
            unencoded_byte_array_data_bytes: None,
        }
    }

    #[test]
    fn a_page_index_that_does_not_fit_its_column_is_not_used() {
        let column = column(
            Type::INT64,
            Statistics::int64(Some(1), Some(9), None, Some(10), false),
        );
        let rows = |pages: &[(i64, i32, i64)]| page_rows(&places(pages), &column, 30);
        assert_eq!(
            rows(&[(100, 100, 0), (200, 100, 10), (300, 100, 20)]),
            Some(vec![0..10, 10..20, 20..30])
        );
        // Another writer may leave room between two pages.
        assert!(rows(&[(100, 90, 0), (200, 100, 10)]).is_some());
        for damaged in [
            &[][..],
            &[(200, 100, 0), (300, 100, 10)],
            &[(100, 100, 5), (200, 100, 10)],
            &[(100, 101, 0), (200, 100, 10)],
            &[(100, 100, 0), (200, 100, 10), (150, 50, 20)],
            &[(100, 100, 0), (200, 201, 10)],
            &[(100, 100, 0), (200, 100, 10), (300, 100, 10)],
            &[(100, 100, 0), (200, 100, 20), (300, 100, 10)],
            &[(100, 100, 0), (200, 100, 30)],
            &[(100, 0, 0), (100, 100, 10)],
            &[(100, -1, 0), (200, 100, 10)],
            &[(100, 100, 0), (200, 100, -10)],
        ] {
            assert_eq!(rows(damaged), None, "{damaged:?}");
        }
    }

    #[test]
    fn page_bounds_that_contradict_the_footer_are_not_used() {
        let rows: Rows = vec![0..10, 10..20, 20..30];
        let index = |pages: &[(bool, i64, i64, i64)]| {
            let mut builder = ColumnIndexBuilder::new(Type::INT64);
            for &(empty, least, most, nulls) in pages {
                let bytes = |value: i64| {
                    if empty {
                        Vec::new()
                    } else {
                        value.to_le_bytes().to_vec()
                    }
                };
                builder.append(empty, bytes(least), bytes(most), nulls, None);
            }
            builder.build().unwrap()
        };
        let whole = |least, most, nulls| Statistics::int64(least, most, None, nulls, false);
        let used = |pages: &[(bool, i64, i64, i64)], statistics: Statistics| {
            column_pages(&index(pages), &rows, &column(Type::INT64, statistics)).is_some()
        };
        let good = [(false, 1, 4, 2), (true, 0, 0, 10), (false, 3, 9, 0)];
        assert!(used(&good, whole(Some(1), Some(9), Some(12))));
        // Of the footer: other bounds, other or no counts, none at all.
        assert!(!used(&good, whole(Some(0), Some(9), Some(12))));
        assert!(!used(&good, whole(Some(1), Some(10), Some(12))));
        assert!(!used(&good, whole(Some(1), Some(9), Some(11))));
        assert!(!used(&good, whole(Some(1), Some(9), None)));
        assert!(!used(&good, whole(None, None, Some(12))));
        let shortened = match whole(Some(1), Some(9), Some(12)) {
            Statistics::Int64(whole) => Statistics::Int64(whole.with_max_is_exact(false)),
            _ => unreachable!(),
        };
        assert!(!used(&good, shortened));
        // Of the pages: another number, a page wrongly marked, or not marked.
        assert!(!used(&good[..2], whole(Some(1), Some(4), Some(12))));
        let marked = [(false, 1, 9, 2), (true, 0, 0, 9), (false, 3, 9, 0)];
        assert!(!used(&marked, whole(Some(1), Some(9), Some(11))));
        let unmarked = [(false, 1, 4, 2), (false, 2, 2, 10), (false, 3, 9, 0)];
        assert!(!used(&unmarked, whole(Some(1), Some(9), Some(12))));
        // Another type than the footer says.
        let short = Statistics::int32(Some(1), Some(9), None, Some(12), false);
        assert!(!used(&good, short));
    }

    #[test]
    fn a_condition_leaves_the_rows_it_cannot_decide() {
        let index = {
            let mut builder = ColumnIndexBuilder::new(Type::INT64);
            for (least, most) in [(1_i64, 4_i64), (5, 9)] {
                builder.append(
                    false,
                    least.to_le_bytes().to_vec(),
                    most.to_le_bytes().to_vec(),
                    0,
                    None,
                );
            }
            builder.build().unwrap()
        };
        let whole = Statistics::int64(Some(1), Some(9), None, Some(0), false);
        let found = column_pages(&index, &[0..10, 10..20], &column(Type::INT64, whole)).unwrap();
        let pages = BTreeMap::from([(1, found)]);
        let left = |pred: &ScanPredicate| candidates(pred, &["", "known", "unknown"], &pages, 20);
        let at = |field: &str, value: i64| ScanPredicate::Eq {
            field: field.into(),
            value: json!(value),
        };
        assert_eq!(left(&at("known", 7)), vec![10..20]);
        assert_eq!(left(&at("known", 70)), Rows::new());
        for undecided in [at("unknown", 7), at("absent", 7), at("", 7)] {
            assert_eq!(left(&undecided), vec![0..20], "{undecided:?}");
            let any = ScanPredicate::Or(vec![at("known", 7), undecided.clone()]);
            assert_eq!(left(&any), vec![0..20], "{undecided:?}");
            let both = ScanPredicate::And(vec![at("known", 7), undecided]);
            assert_eq!(left(&both), vec![10..20]);
        }
        // A page of NULLs answers only the question for NULLs, and a page with
        // no bounds that count, as those of a text, answers none.
        let whole = Statistics::byte_array(None, None, None, Some(12), false);
        let mut builder = ColumnIndexBuilder::new(Type::BYTE_ARRAY);
        builder.append(true, vec![], vec![], 10, None);
        builder.append(false, b"a".to_vec(), b"b".to_vec(), 2, None);
        let index = builder.build().unwrap();
        let found = column_pages(&index, &[0..10, 10..20], &column(Type::BYTE_ARRAY, whole));
        let pages = BTreeMap::from([(1, found.unwrap())]);
        let left = |pred: &ScanPredicate| candidates(pred, &["", "known", "unknown"], &pages, 20);
        let field = String::from("known");
        let value = json!("z");
        assert_eq!(
            left(&ScanPredicate::IsNull {
                field: field.clone()
            }),
            vec![0..20]
        );
        assert_eq!(
            left(&ScanPredicate::NotNull {
                field: field.clone()
            }),
            vec![10..20]
        );
        assert_eq!(left(&ScanPredicate::Eq { field, value }), vec![10..20]);
        assert_eq!(left(&ScanPredicate::Or(vec![])), vec![0..20]);
        assert_eq!(left(&ScanPredicate::And(vec![])), vec![0..20]);
    }

    #[test]
    fn a_read_of_pages_keeps_its_limits() {
        let k = 1024;
        let due = [0..k, 60 * k..61 * k, 200 * k..201 * k];
        assert_eq!(reads(&due, u64::MAX), vec![0..61 * k, 200 * k..201 * k]);
        assert_eq!(reads(&due, 60 * k), due.to_vec());
        let pages: Vec<_> = (0..12)
            .map(|page| page * k * k..(page + 1) * k * k)
            .collect();
        assert_eq!(
            reads(&pages, u64::MAX),
            vec![0..8 * k * k, 8 * k * k..12 * k * k]
        );
        let file = file(EnabledStatistics::Page);
        let md = ArrowReaderMetadata::load(&Bytes::from(file), ArrowReaderOptions::new()).unwrap();
        let group = md.metadata().row_group(0);
        let fits = |sizes: &[i32], ceiling| {
            let mut at = group.column(0).data_page_offset();
            let mut found = Vec::new();
            for (number, &size) in sizes.iter().enumerate() {
                found.push((at, size, number as i64 * 10));
                at += i64::from(size);
            }
            let rows = (0..sizes.len() as u64)
                .map(|page| page * 10..page * 10 + 10)
                .collect();
            let places = BTreeMap::from([(0, (places(&found), rows))]);
            // All pages but the first.
            let wanted = 10..sizes.len() as u64 * 10;
            let wanted = std::slice::from_ref(&wanted);
            affordable(group, &BTreeSet::from([0]), &places, wanted, ceiling)
        };
        let mib = 1024 * 1024;
        assert!(fits(&[mib, mib, mib], mib as u64));
        assert!(!fits(&[1, mib, mib + 1], mib as u64));
        assert!(
            fits(&[mib + 1, mib, mib], mib as u64),
            "the first is not read"
        );
        assert!(fits(&[mib, 8 * mib, 8 * mib], u64::MAX));
        assert!(!fits(&[mib, 8 * mib, 8 * mib + 1], u64::MAX));
    }

    /// The index of pages that hold next to nothing costs more than they do,
    /// and one read of an index stays within the limit of the host.
    #[test]
    fn an_index_is_not_read_at_any_price() {
        let file = |rows: i64, page: usize| {
            let values = Int64Array::from_iter_values((0..rows).map(|row| row * 1_000_003));
            let batch = RecordBatch::try_from_iter([("up", Arc::new(values) as ArrayRef)]).unwrap();
            let properties = WriterProperties::builder()
                .set_data_page_row_count_limit(page)
                .set_write_batch_size(page)
                .set_dictionary_enabled(false)
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.into_inner().unwrap()
        };
        let pred = ScanPredicate::Eq {
            field: "up".into(),
            value: json!(5_000_015),
        };
        for (count, page, limit, pays) in [
            (20_000, 1_000, 1 << 20, true),
            (20_000, 10, 1 << 20, false),
            (900_000, 1_000, 1 << 20, true),
            (900_000, 1_000, 12 << 10, false),
        ] {
            let ranges = RangeAdmission::new(4, limit).unwrap();
            let token = ReadCancellation::default().with_range_admission(&ranges);
            let mut rows = ParquetRows::open_internal(
                &memory(file(count, page)).with_cancellation(token),
                "data",
                &["up"],
                RowDeletes::default(),
                Some(&pred),
                Box::leak(Box::new(BlockCache::new(0))),
                None,
            )
            .unwrap();
            assert_eq!(rows.page_rows_skipped > 0, pays, "{page} {limit}");
            let mut found = 0;
            while let Some(view) = rows.next_batch().unwrap() {
                found += view
                    .live_idx
                    .iter()
                    .filter(|&&row| view.cols[0].i64s[row as usize] == 5_000_015)
                    .count();
            }
            assert_eq!(found, 1);
        }
    }
}
