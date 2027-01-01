//! Pages that cannot hold a wanted row are not read. The column index of a
//! file gives the bounds of each page of a column, the offset index the rows
//! and the place of each page. Both are optional: one that is absent, does not
//! fit the footer or does not pay leaves the row group whole.
use super::{
    row_positions::SelectedRows, BatchReader, FilePredicates, RangeBatch, RangedReader, RgTruth,
    StorageError,
};
use crate::cache::descriptors::{Kind, Lookup, Physical, Section};
use crate::num::addressable;
use crate::read_profile::{observe_metadata, ParquetRangePath};
use anvai_io_contracts::predicate::ScanPredicate;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::errors::ParquetError;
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

/// What is held at once, with the bytes between the pages of one read.
const MAX_WINDOW: u64 = 16 * 1024 * 1024;

/// The first pages of a file: a reader that stops early pays for little more.
const FIRST_WINDOW: u64 = 256 * 1024;

/// Pages this close come in one read, while the bytes between pages exceed
/// those of the pages by no more than this.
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
    windows: Vec<Window>,
    metadata: ArrowReaderMetadata,
    /// Rows of the groups that are read, in pages that are not.
    pub(super) skipped: u64,
}

/// Rows of one group whose pages are held together.
struct Window {
    group: usize,
    selection: RowSelection,
}

/// Where the pages of a column of one group lie, and their rows.
struct Places {
    dictionary: Option<Range<u64>>,
    pages: Vec<Range<u64>>,
    rows: Rows,
}

/// A condition on the groups of a file that are still to be read.
pub(super) struct Question<'a> {
    md: &'a Arc<ParquetMetaData>,
    names: &'a [&'a str],
    predicates: FilePredicates<'a>,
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

/// Intersect the candidates of the file roots or the children of an AND.
/// A single condition already owns the result.
fn conjunction<'a>(
    parts: impl Iterator<Item = &'a ScanPredicate>,
    names: &[&str],
    pages: &BTreeMap<usize, Vec<Page>>,
    count: u64,
) -> Rows {
    parts
        .map(|part| candidates(part, names, pages, count))
        .reduce(|left, right| common(&left, &right))
        .unwrap_or_else(|| std::iter::once(0..count).collect())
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
        P::And(parts) => return conjunction(parts.iter(), names, pages, count),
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

/// Whether an offset index can hold as many pages as its list declares. The
/// decoder reserves memory for that number before it reads the first, and a
/// process that does not get it ends. It does so only for a list that is the
/// first field; seven bytes are the least a page takes.
fn declares_what_it_holds(index: &[u8]) -> bool {
    let [0x19, list, size @ ..] = index else {
        return true;
    };
    if list >> 4 != 15 {
        return true;
    }
    let mut pages = 0_u64;
    for (number, &byte) in size.iter().take(5).enumerate() {
        pages |= u64::from(byte & 0x7f) << (7 * number);
        if byte & 0x80 == 0 {
            return pages <= index.len() as u64 / 7;
        }
    }
    false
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

/// Check each interval before combining it. Other pages can supply both
/// group extrema even when one page has its bounds reversed.
fn bounds_agree<T: Copy + Ord>(index: &PrimitiveColumnIndex<T>, group: Option<(T, T)>) -> bool {
    let mut bounds: Option<(T, T)> = None;
    for pair in index.min_values_iter().zip(index.max_values_iter()) {
        let (lo, hi) = match pair {
            (None, None) => continue, // All NULL.
            (Some(&lo), Some(&hi)) if lo <= hi => (lo, hi),
            _ => return false,
        };
        bounds = Some(match bounds {
            Some((min, max)) => (min.min(lo), max.max(hi)),
            None => (lo, hi),
        });
    }
    bounds == group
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
    let sum = nulls.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n))?;
    if nulls.len() != rows.len() || sum != whole.null_count_opt()? {
        return None;
    }
    macro_rules! agree {
        ($index:expr, $whole:expr) => {{
            let exact = $whole.min_is_exact() && $whole.max_is_exact();
            let total = $whole.min_opt().copied().zip($whole.max_opt().copied());
            if (total.is_some() && !exact) || !bounds_agree($index, total) {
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
        let count = rows.end - rows.start;
        if nulls > count || empty != (nulls == count) {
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
            // Page predicates use the physical type and page statistics.
            // Leave chunk offsets, histograms and encoding data in the footer.
            column: ColumnChunkMetaData::builder(column.column_descr_ptr())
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
        predicates: FilePredicates<'a>,
        keep: &'a [usize],
    ) -> Self {
        Self {
            md,
            names,
            predicates,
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
        for pred in self.predicates.iter() {
            fields(pred, &mut asked);
        }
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
        let cut = |at: &Range<u64>| {
            let held =
                usize::try_from(at.start - start).ok()?..usize::try_from(at.end - start).ok()?;
            Some(&bytes[held])
        };
        Ok(self.decide(ranged, options, &wanted, ceiling, cut))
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
        ranged: &RangedReader,
        options: ArrowReaderOptions,
        wanted: &Wanted,
        ceiling: u64,
        cut: impl Fn(&Range<u64>) -> Option<&'b [u8]>,
    ) -> Option<PageChoice> {
        let (md, leaves) = (self.md, &self.leaves);
        let mut decoder_index = None;
        let mut groups = Vec::with_capacity(self.keep.len());
        let mut runs = Vec::new();
        let mut windows = Vec::new();
        let mut target = FIRST_WINDOW;
        let (mut kept, mut total, mut before) = (0, 0, 0_u64);
        let mut start = 0_u64;
        for (number, group) in md.row_groups().iter().enumerate() {
            let count = u64::try_from(group.num_rows()).ok()?;
            let first = start;
            start = start.checked_add(count)?;
            if self.keep.binary_search(&number).is_err() {
                continue;
            }
            total += count;
            let GroupIndexes { mut places, pages } =
                group_indexes(ranged, wanted, number, group, count, &cut)?;
            let rows = conjunction(self.predicates.iter(), self.names, &pages, count);
            if rows.is_empty() {
                continue;
            }
            let columns = leaves
                .iter()
                .map(|leaf| {
                    let (index, rows) = places.get_mut(leaf)?;
                    Places::new(group.column(*leaf), index, rows)
                })
                .collect::<Option<Vec<_>>>()?;
            let count_of = usize::try_from(count).ok()?;
            for rows in split(&columns, &rows, ceiling, &mut target)? {
                let rows = rows
                    .into_iter()
                    .map(|run| {
                        Some(usize::try_from(run.start).ok()?..usize::try_from(run.end).ok()?)
                    })
                    .collect::<Option<Vec<_>>>()?;
                windows.push(Window {
                    group: number,
                    selection: RowSelection::from_consecutive_ranges(rows.into_iter(), count_of),
                });
            }
            runs.extend(rows.iter().map(|run| first + run.start..first + run.end));
            kept += rows.iter().map(|run| run.end - run.start).sum::<u64>();
            before = before.checked_add(count)?;
            // The offset matrix spans the whole file. Allocate it only
            // once a group actually needs a decoder.
            let index = decoder_index.get_or_insert_with(|| {
                let mut index = PageIndexBuilder::default();
                index.allocate_offset_indexes(md.num_row_groups(), self.names.len());
                index
            });
            for (leaf, (places, _)) in places {
                index.put_offset_index(places, number, leaf);
            }
            groups.push(number);
        }
        if kept.checked_mul(2)? > total {
            return None;
        }
        let metadata = if let Some(index) = decoder_index {
            observe_metadata(|work| work.decoder_group_copies += md.num_row_groups() as u64);
            Arc::new(
                ParquetMetaData::clone(md)
                    .into_builder()
                    .set_page_index(Some(Arc::new(index.build())))
                    .build(),
            )
        } else {
            Arc::clone(md)
        };
        Some(PageChoice {
            windows,
            metadata: ArrowReaderMetadata::try_new(metadata, options).ok()?,
            skipped: before - kept,
            groups,
            runs: joined(runs),
        })
    }
}

/// What the page indexes of one row group say.
struct GroupIndexes {
    /// The offset index of each wanted column, with the rows of its pages.
    places: BTreeMap<usize, (OffsetIndexMetaData, Rows)>,
    /// The pages of each column a condition names, where its index serves.
    pages: BTreeMap<usize, Vec<Page>>,
}

/// Decodes the wanted indexes of the group `number`, which has `count` rows.
/// `None` when an index cannot be used.
fn group_indexes<'b>(
    ranged: &RangedReader,
    wanted: &Wanted,
    number: usize,
    group: &RowGroupMetaData,
    count: u64,
    cut: &impl Fn(&Range<u64>) -> Option<&'b [u8]>,
) -> Option<GroupIndexes> {
    let mut places = BTreeMap::new();
    let mut pages = BTreeMap::new();
    for (&(_, leaf), at) in wanted.places.range((number, 0)..(number + 1, 0)) {
        let offsets = cut(at)?;
        if !declares_what_it_holds(offsets) {
            return None;
        }
        let section = |kind, start| Section {
            group: number,
            leaf,
            start,
            kind,
        };
        let column = group.column(leaf);
        // The builder takes ownership. Keep the ordinary path
        // move-only when optional retention is unavailable.
        // A single page cannot narrow a group by subdividing it.
        // Compact Thrift field 1 (list), one struct. Use the prefix
        // only to decline retention. Always run the same decoder.
        let retain = ranged.cache.retain_sections()
            && ranged.descriptor_scope()
            && !offsets.starts_with(&[0x19, 0x1c]);
        let lookup = if retain {
            ranged.lookup_section(section(Kind::Offset, at.start), offsets)
        } else {
            Lookup::Parse
        };
        // A refused offset is private to this decoder. Move it
        // into the plan. Column bounds qualify independently.
        let (places_of, rows) = if matches!(lookup, Lookup::Parse) {
            let places = decode_offset_index(offsets).ok()?;
            let rows = page_rows(&places, column, count)?;
            (places, rows)
        } else {
            ranged.decode_section(
                lookup,
                offsets,
                |input| decode_offset_index(input).ok().map(Physical::Offset),
                |physical| {
                    let Physical::Offset(places) = physical else {
                        return None;
                    };
                    let rows = page_rows(places, column, count)?;
                    observe_metadata(|work| {
                        work.offset_locations_copied += rows.len() as u64;
                    });
                    Some((places.clone(), rows))
                },
            )?
        };
        if let Some(at) = wanted.bounds.get(&(number, leaf)) {
            let ty = column.column_type();
            let found = if retain && rows.len() > 1 {
                ranged.section(
                    section(Kind::Column(ty), at.start),
                    cut(at)?,
                    |input| decode_column_index(input, ty).ok().map(Physical::Column),
                    |physical| {
                        let Physical::Column(index) = physical else {
                            return None;
                        };
                        column_pages(index, &rows, column)
                    },
                )
            } else {
                decode_column_index(cut(at)?, ty)
                    .ok()
                    .and_then(|index| column_pages(&index, &rows, column))
            };
            if let Some(found) = found {
                observe_metadata(|work| work.page_columns_built += found.len() as u64);
                pages.insert(leaf, found);
            }
        }
        places.insert(leaf, (places_of, rows));
    }
    observe_metadata(|work| work.predicate_groups += 1);
    Some(GroupIndexes { places, pages })
}

impl Places {
    fn new(
        column: &ColumnChunkMetaData,
        index: &OffsetIndexMetaData,
        rows: &mut Rows,
    ) -> Option<Self> {
        let first = u64::try_from(column.data_page_offset()).ok()?;
        let dictionary = match column.dictionary_page_offset() {
            Some(at) => Some(u64::try_from(at).ok()?..first).filter(|at| at.start < at.end),
            None => None,
        };
        let pages = index
            .page_locations()
            .iter()
            .map(|page| {
                let start = u64::try_from(page.offset).ok()?;
                Some(start..start.checked_add(u64::try_from(page.compressed_page_size).ok()?)?)
            })
            .collect::<Option<_>>()?;
        Some(Self {
            dictionary,
            pages,
            rows: std::mem::take(rows),
        })
    }
}

/// What the decoder asks for to read these rows, in the order of the file.
fn due(columns: &[Places], wanted: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut found = Vec::new();
    for column in columns {
        found.extend(column.dictionary.clone());
        let mut next = 0;
        for run in wanted {
            next = next.max(column.rows.partition_point(|page| page.end <= run.start));
            while column
                .rows
                .get(next)
                .is_some_and(|page| page.start < run.end)
            {
                found.push(column.pages[next].clone());
                next += 1;
            }
        }
    }
    found.sort_unstable_by_key(|range| range.start);
    found
}

fn bytes(ranges: &[Range<u64>]) -> u64 {
    ranges.iter().map(|range| range.end - range.start).sum()
}

/// What is held to decode the ranges due after those `before`: ranges of both
/// are kept, the others come in reads with the bytes between them.
fn held(before: &[Range<u64>], due: &[Range<u64>], ceiling: u64) -> u64 {
    let (kept, fresh): (Vec<_>, Vec<_>) = due.iter().cloned().partition(|range| {
        before
            .binary_search_by_key(&range.start, |old| old.start)
            .is_ok()
    });
    bytes(&kept) + bytes(&reads(&fresh, ceiling))
}

/// The wanted rows of one group in windows that end where a page ends. The
/// first ones are small, later ones grow up to the limit. Nothing if a page
/// exceeds a read of the host, the least window exceeds the limit, or the
/// windows decode more than twice what is wanted.
fn split(
    columns: &[Places],
    wanted: &[Range<u64>],
    ceiling: u64,
    target: &mut u64,
) -> Option<Vec<Rows>> {
    let every = due(columns, wanted);
    if every.iter().any(|range| range.end - range.start > ceiling) {
        return None;
    }
    let end = wanted.last()?.end;
    let mut edges: Vec<u64> = columns
        .iter()
        .flat_map(|column| column.rows.iter().map(|page| page.end))
        .filter(|&edge| edge < end)
        .collect();
    edges.push(end);
    edges.sort_unstable();
    edges.dedup();
    let mut windows = Vec::new();
    let mut before = Vec::new();
    let mut decoded = 0_u64;
    let mut from = wanted.first()?.start;
    loop {
        let least = edges.partition_point(|&edge| edge <= from);
        let until = |edge: usize| {
            let rows = common(wanted, std::slice::from_ref(&(from..edges[edge])));
            let due = due(columns, &rows);
            let size = held(&before, &due, ceiling);
            (rows, due, size)
        };
        let mut best = until(least);
        if best.2 > MAX_WINDOW {
            return None;
        }
        // In growing steps first: the cost follows the size of the window.
        let (mut low, mut high) = (least, edges.len());
        let mut step = 1;
        while high - low > 1 {
            let middle = usize::midpoint(low, high).min(low.saturating_add(step));
            step = step.saturating_mul(2);
            let tried = until(middle);
            if tried.2 <= *target {
                (low, best) = (middle, tried);
            } else {
                high = middle;
            }
        }
        let (rows, due, size) = best;
        *target = (*target).max(size).saturating_mul(4).min(MAX_WINDOW);
        decoded = decoded.saturating_add(bytes(&due));
        windows.push(rows);
        before = due;
        let past = edges[low];
        let Some(next) = wanted.iter().find(|run| run.end > past) else {
            break;
        };
        from = next.start.max(past);
    }
    // A page is decoded once for each window it reaches into. Columns whose
    // pages end at many different rows can make that dear.
    (decoded <= bytes(&every).saturating_mul(2)).then_some(windows)
}

/// Neighbouring ranges in one read, in the order of the file.
fn reads(due: &[Range<u64>], ceiling: u64) -> Vec<Range<u64>> {
    let mut sorted = due.to_vec();
    sorted.sort_unstable_by_key(|range| range.start);
    let mut out: Vec<Range<u64>> = Vec::new();
    // Of the last read: the bytes asked for, and those between them.
    let (mut asked, mut between) = (0, 0);
    for range in sorted {
        let size = range.end - range.start;
        match out.last_mut() {
            Some(last)
                if range.start.saturating_sub(last.end) <= MAX_GAP
                    && between + range.start.saturating_sub(last.end) <= asked + size + MAX_GAP
                    && range.end.max(last.end) - last.start <= MAX_READ.min(ceiling) =>
            {
                between += range.start.saturating_sub(last.end);
                asked += size;
                last.end = last.end.max(range.end);
            }
            _ => {
                (asked, between) = (size, 0);
                out.push(range);
            }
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
            let start = addressable(range.start - read.start, "Parquet read offset")?;
            let end = addressable(range.end - read.start, "Parquet read offset")?;
            Ok(bytes.slice(start..end))
        })
        .collect()
}

impl PageChoice {
    pub(super) fn positions(&self) -> SelectedRows {
        SelectedRows::from_runs(self.runs.iter().cloned())
    }

    /// Reads the pages window by window, each when its first row is asked for.
    pub(super) fn read(self, ranged: &RangedReader, projection: ProjectionMask) -> BatchReader {
        let mut windows = Windows {
            left: self.windows.into_iter(),
            metadata: self.metadata,
            projection,
            ranged: ranged.clone(),
            decoder: None,
            held: Vec::new(),
        };
        Box::new(std::iter::from_fn(move || {
            let next = windows.next_batch().transpose();
            if matches!(next, Some(Err(_))) {
                windows.left = Vec::new().into_iter();
                windows.decoder = None;
            }
            next
        }))
    }
}

struct Windows {
    left: std::vec::IntoIter<Window>,
    metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    ranged: RangedReader,
    decoder: Option<ParquetPushDecoder>,
    /// The pages of the window that is decoded, or of the one before it.
    held: Vec<(Range<u64>, Bytes)>,
}

impl Windows {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, StorageError> {
        let decode = |error: ParquetError| StorageError::Decode(error.to_string());
        loop {
            let Some(decoder) = &mut self.decoder else {
                let Some(window) = self.left.next() else {
                    return Ok(None);
                };
                self.decoder = Some(
                    ParquetPushDecoderBuilder::new_with_metadata(self.metadata.clone())
                        .with_projection(self.projection.clone())
                        .with_batch_size(self.ranged.io.decode_batch_rows.get())
                        .with_row_groups(vec![window.group])
                        .with_row_selection(window.selection)
                        .build()
                        .map_err(decode)?,
                );
                continue;
            };
            match decoder.try_decode().map_err(decode)? {
                DecodeResult::Data(batch) => return Ok(Some(batch)),
                DecodeResult::Finished => self.decoder = None,
                DecodeResult::NeedsData(due) => {
                    let parts = pages(&self.ranged, &mut self.held, &due)?;
                    decoder.push_ranges(due, parts).map_err(decode)?;
                }
            }
        }
    }
}

/// The ranges due. One that is held already is not read again; the others that
/// were held are let go before the next read.
fn pages(
    ranged: &RangedReader,
    held: &mut Vec<(Range<u64>, Bytes)>,
    due: &[Range<u64>],
) -> Result<Vec<Bytes>, StorageError> {
    let wanted: BTreeSet<_> = due.iter().map(|range| (range.start, range.end)).collect();
    held.retain_mut(|(range, bytes)| {
        // A copy, or the whole read it came with would stay.
        let kept = wanted.contains(&(range.start, range.end));
        if kept {
            *bytes = Bytes::copy_from_slice(bytes);
        }
        kept
    });
    let kept: BTreeMap<u64, Bytes> = held
        .drain(..)
        .map(|(range, bytes)| (range.start, bytes))
        .collect();
    let mut parts: Vec<Option<Bytes>> = due
        .iter()
        .map(|range| kept.get(&range.start).cloned())
        .collect();
    let fresh: Vec<Range<u64>> = due
        .iter()
        .zip(&parts)
        .filter(|(_, part)| part.is_none())
        .map(|(range, _)| range.clone())
        .collect();
    let mut fetched = fetch(ranged, &fresh)?.into_iter();
    for part in &mut parts {
        if part.is_none() {
            *part = fetched.next();
        }
    }
    let parts: Vec<Bytes> = parts.into_iter().flatten().collect();
    *held = due.iter().cloned().zip(parts.iter().cloned()).collect();
    Ok(parts)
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
            usize::try_from(self.0 % end as u64).unwrap()
        }
    }

    /// `up` ascends, `near` ascends roughly, `any` has no order, `gaps` has
    /// long runs of NULL. Each value follows from the row.
    fn value(column: &str, row: usize) -> Option<i64> {
        let row = i64::try_from(row).unwrap();
        let mixed = row
            .wrapping_mul(7919)
            .rem_euclid(i64::try_from(ROWS).unwrap());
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
        let short = |name: &'static str| {
            (0..ROWS).map(move |row| value(name, row).map(|v| i32::try_from(v).unwrap()))
        };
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
        let number = value(column, dice.below(ROWS)).unwrap_or(-1)
            + i64::try_from(dice.below(3)).unwrap()
            - 1;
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
                let row = usize::try_from(view.start_abs).unwrap() + index as usize;
                assert_eq!(
                    view.cols[2].i64s()[index as usize],
                    value("up", row).unwrap()
                );
                assert_eq!(
                    view.cols[3].i64s()[index as usize],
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

        // Exact negative cents straddle a page boundary in the middle group.
        // The same row must survive with only footer statistics.
        let cent = ScanPredicate::Eq {
            field: "money".into(),
            value: json!({"decimal": "-0.01"}),
        };
        let (found, chosen, reads, bytes) = cost(&indexed, &cent, RowDeletes::default());
        assert_eq!((found, chosen), (vec![11_999], true));
        let (found, chosen, whole_reads, whole) = cost(&bare, &cent, RowDeletes::default());
        assert_eq!((found, chosen), (vec![11_999], false));
        println!(
            "decimal pages {reads} reads {bytes} bytes, group {whole_reads} reads {whole} bytes"
        );
        assert!(bytes < whole, "{bytes} of {whole}");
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

    /// The pages of nearly half of the rows come in windows: a reader that
    /// stops pays for the first.
    #[test]
    fn a_reader_that_stops_early_reads_the_first_window() {
        let fixture = RangeFixture::new(file(EnabledStatistics::Page));
        let mut io = fixture.io.clone();
        io.read_coalescing = true;
        let bound = |value: i64| ("up".to_owned(), json!(value));
        let below = |value| {
            let (field, value) = bound(value);
            ScanPredicate::Lt { field, value }
        };
        let (field, value) = bound(2_700);
        let second = ScanPredicate::And(vec![ScanPredicate::Ge { field, value }, below(3_990)]);
        let halves = ScanPredicate::Or(vec![below(1_300), second]);
        let mut rows = ParquetRows::open_internal(
            &io,
            "data",
            &["any", "text", "up", "near", "gaps"],
            RowDeletes::default(),
            Some(&halves),
            Box::leak(Box::new(BlockCache::new(0))),
            None,
        )
        .unwrap();
        assert!(rows.page_rows_skipped > 0);
        let opened = fixture.ranges().len();
        assert!(rows.next_batch().unwrap().is_some());
        let read =
            |ranges: &[Range<usize>]| ranges.iter().map(ExactSizeIterator::len).sum::<usize>();
        let first = read(&fixture.ranges()[opened..]);
        while rows.next_batch().unwrap().is_some() {}
        let all = read(&fixture.ranges()[opened..]);
        assert!(
            first <= usize::try_from(FIRST_WINDOW).unwrap() && first * 4 < all,
            "{first} of {all}"
        );
    }

    #[test]
    fn a_page_of_two_windows_is_read_once() {
        let content: Vec<u8> = (0..400_000_u32)
            .map(|at| (at / 7).to_le_bytes()[0])
            .collect();
        let fixture = RangeFixture::new(content.clone());
        let cache = Box::leak(Box::new(BlockCache::new(0)));
        let ranged = RangedReader::new(&fixture.io, cache, "data", 400_000);
        let mut held = Vec::new();
        let mut asked = 0;
        // Alive to the end, so that no address is used again.
        let mut all: Vec<Vec<Bytes>> = Vec::new();
        let dictionary = 10..20;
        for (due, reads) in [
            (vec![10..20, 100_000..100_500, 300_000..300_100], 3),
            // The dictionary and the last page stay, the page between goes.
            (vec![10..20, 200_000..200_500, 300_000..300_100], 1),
            (vec![10..20, 100_000..100_500], 1),
            (vec![dictionary.clone()], 0),
        ] {
            let parts = pages(&ranged, &mut held, &due).unwrap();
            for (range, part) in due.iter().zip(&parts) {
                assert_eq!(
                    part,
                    &content[usize::try_from(range.start).unwrap()
                        ..usize::try_from(range.end).unwrap()]
                );
            }
            assert_eq!(parts.len(), due.len());
            assert_eq!(held.len(), due.len());
            assert_eq!(fixture.ranges().len() - asked, reads, "{due:?}");
            asked += reads;
            // What stays is a copy, or it would keep the read it came with.
            assert!(all.iter().all(|old| old[0].as_ptr() != parts[0].as_ptr()));
            all.push(parts);
        }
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
    fn page_planning_takes_the_validated_row_ranges() {
        let column = column(
            Type::INT64,
            Statistics::int64(Some(1), Some(9), None, Some(10), false),
        );
        let index = places(&[(100, 100, 0), (200, 100, 10), (300, 100, 20)]);
        let mut rows = page_rows(&index, &column, 30).unwrap();
        let allocation = rows.as_ptr();
        let layout = Places::new(&column, &index, &mut rows).unwrap();
        assert_eq!(layout.rows, [0..10, 10..20, 20..30]);
        assert_eq!(layout.rows.as_ptr(), allocation);
        assert_eq!(rows.capacity(), 0);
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
        let chunk = column(Type::INT64, whole(Some(1), Some(9), Some(12)));
        let pages = column_pages(&index(&good), &rows, &chunk).unwrap();
        for page in &pages {
            // Bind type and per-page statistics without copying chunk locations.
            assert!(Arc::ptr_eq(
                &page.column.column_descr_ptr(),
                &chunk.column_descr_ptr()
            ));
            assert_eq!(page.column.dictionary_page_offset(), None);
        }
        assert_eq!(
            pages[0].column.statistics(),
            Some(&whole(Some(1), Some(4), Some(2)))
        );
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
        // Counts whose sum wraps to that of the footer.
        let wraps = [
            (false, 1, 4, i64::MAX),
            (false, 2, 2, i64::MAX),
            (false, 3, 9, 14),
        ];
        assert!(!used(&wraps, whole(Some(1), Some(9), Some(12))));
        // Another type than the footer says.
        let short = Statistics::int32(Some(1), Some(9), None, Some(12), false);
        assert!(!used(&good, short));
    }

    #[test]
    fn page_null_counts_cannot_exceed_page_rows_even_when_the_sum_agrees() {
        let rows = [0..10, 10..20, 20..30];
        let whole = Statistics::byte_array(None, None, None, Some(11), false);
        let column = column(Type::BYTE_ARRAY, whole);
        let left = |counts: [i64; 3]| {
            let mut index = ColumnIndexBuilder::new(Type::BYTE_ARRAY);
            for nulls in counts {
                index.append(false, vec![1], vec![2], nulls, None);
            }
            let mut pages = BTreeMap::new();
            if let Some(found) = column_pages(&index.build().unwrap(), &rows, &column) {
                pages.insert(0, found);
            }
            let pred = ScanPredicate::IsNull { field: "c".into() };
            candidates(&pred, &["c"], &pages, 30)
        };
        assert_eq!(left([9, 2, 0]), vec![0..20]);
        // A corrupt count on the first page invalidates the zeroes on the others.
        assert_eq!(left([11, 0, 0]), vec![0..30]);
    }

    #[test]
    fn page_bounds_must_be_ordered_even_when_group_extrema_agree() {
        use parquet::basic::ConvertedType;

        for (kind, whole, low, high) in [
            (
                Type::BOOLEAN,
                Statistics::boolean(Some(false), Some(true), None, Some(0), false),
                vec![0],
                vec![1],
            ),
            (
                Type::INT32,
                Statistics::int32(Some(-1), Some(1), None, Some(0), false),
                (-1_i32).to_le_bytes().to_vec(),
                1_i32.to_le_bytes().to_vec(),
            ),
            (
                Type::INT64,
                Statistics::int64(Some(-1), Some(1), None, Some(0), false),
                (-1_i64).to_le_bytes().to_vec(),
                1_i64.to_le_bytes().to_vec(),
            ),
        ] {
            let mut field = SchemaType::primitive_type_builder("c", kind);
            if kind != Type::BOOLEAN {
                field = field
                    .with_converted_type(ConvertedType::DECIMAL)
                    .with_precision(9)
                    .with_scale(2);
            }
            let descriptor = ColumnDescriptor::new(
                Arc::new(field.build().unwrap()),
                1,
                0,
                ColumnPath::from("c"),
            );
            let column = ColumnChunkMetaData::builder(Arc::new(descriptor))
                .set_statistics(whole)
                .build()
                .unwrap();
            let used = |min, max| {
                let mut index = ColumnIndexBuilder::new(kind);
                index.append(false, low.clone(), high.clone(), 0, None);
                index.append(false, min, max, 0, None);
                column_pages(&index.build().unwrap(), &[0..10, 10..20], &column).is_some()
            };
            assert!(used(low.clone(), low.clone()), "{kind:?}");
            assert!(!used(high.clone(), low.clone()), "{kind:?}");
        }
    }

    #[test]
    fn file_predicates_intersect_pages_without_splitting_alternatives() {
        let pages = (1..=5)
            .map(|n| Page {
                rows: n - 1..n,
                column: column(
                    Type::INT64,
                    Statistics::int64(
                        Some(i64::try_from(n).unwrap()),
                        Some(i64::try_from(n).unwrap()),
                        None,
                        Some(0),
                        false,
                    ),
                ),
                empty: false,
            })
            .collect();
        let pages = BTreeMap::from([(0, pages)]);
        let at = |n: i64| ScanPredicate::Eq {
            field: "k".into(),
            value: n.into(),
        };
        let base = ScanPredicate::Or(vec![at(1), at(3), at(5)]);
        let join = ScanPredicate::Le {
            field: "k".into(),
            value: 3.into(),
        };
        let guard = ScanPredicate::PruningOnly(Box::new(ScanPredicate::Ge {
            field: "k".into(),
            value: 2.into(),
        }));
        let parts = FilePredicates::new(Some(&base), Some(&join));
        let left = |parts: FilePredicates<'_>| conjunction(parts.iter(), &["k"], &pages, 5);
        assert_eq!(left(parts), vec![0..1, 2..3]);
        assert_eq!(left(parts.with_guarded(Some(&guard))), vec![2..3]);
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
        // The bytes between pages stay in proportion to those of the pages.
        let far: Vec<_> = (0..40)
            .map(|page| page * 50 * k..page * 50 * k + k)
            .collect();
        let read = reads(&far, u64::MAX);
        assert!(bytes(&read) <= 2 * bytes(&far) + read.len() as u64 * MAX_GAP);
        assert!((10..=40).contains(&read.len()), "{read:?}");
    }

    /// Columns with a dictionary and pages of the given sizes and rows.
    fn laid_out(columns: &[(u64, &[(u64, u64)])]) -> Vec<Places> {
        let mut at = 4;
        let mut take = |size: u64| {
            at += size;
            at - size..at
        };
        let mut found = Vec::new();
        for (dictionary, pages) in columns {
            let dictionary = Some(take(*dictionary)).filter(|at| at.start < at.end);
            let mut row = 0;
            let rows = pages.iter().map(|page| {
                row += page.1;
                row - page.1..row
            });
            let rows = rows.collect();
            let pages = pages.iter().map(|page| take(page.0)).collect();
            found.push(Places {
                dictionary,
                pages,
                rows,
            });
        }
        found
    }

    #[test]
    fn a_window_keeps_its_limits() {
        const MIB: u64 = 1024 * 1024;
        // One window, of all the rows that were wanted.
        let whole = |rows: Range<u64>| Some(vec![rows]);
        let sized = |sizes: &[u64], dictionary: u64, wanted: Range<u64>, ceiling: u64| {
            let pages: Vec<_> = sizes.iter().map(|&size| (size, 10)).collect();
            let columns = laid_out(&[(dictionary, &pages)]);
            let mut target = MAX_WINDOW;
            split(
                &columns,
                std::slice::from_ref(&wanted),
                ceiling,
                &mut target,
            )
            .map(|windows| windows.concat())
        };
        // A page or a dictionary beyond a read of the host, if it is wanted.
        assert_eq!(sized(&[MIB; 3], 0, 10..30, MIB), whole(10..30));
        assert_eq!(sized(&[1, MIB, MIB + 1], 0, 10..30, MIB), None);
        assert_eq!(sized(&[MIB + 1, MIB, MIB], 0, 10..30, MIB), whole(10..30));
        assert_eq!(sized(&[MIB; 3], MIB, 10..30, MIB), whole(10..30));
        assert_eq!(sized(&[MIB; 3], MIB + 1, 10..30, MIB), None);
        // More than the limit takes two windows, a page beyond it none.
        let halves = sized(&[MIB, 8 * MIB, 8 * MIB + 1], 0, 10..30, u64::MAX);
        assert_eq!(halves, Some(vec![10..20, 20..30]));
        assert_eq!(sized(&[MAX_WINDOW], 0, 0..10, u64::MAX), whole(0..10));
        assert_eq!(sized(&[MAX_WINDOW + 1], 0, 0..10, u64::MAX), None);
        // The dictionary is held with the page, and so are the bytes between.
        assert_eq!(sized(&[MAX_WINDOW - 5], 6, 0..10, u64::MAX), None);
        let near = laid_out(&[(0, &[(8 * MIB - 10, 10), (20, 10), (8 * MIB - 10, 10)])]);
        assert_eq!(
            held(&[], &due(&near, &[0..10, 20..30]), u64::MAX),
            16 * MIB - 20
        );
        let near = laid_out(&[(0, &[(k(200), 10), (k(60), 10), (k(200), 10)])]);
        assert_eq!(held(&[], &due(&near, &[0..10, 20..30]), u64::MAX), k(460));
    }

    #[test]
    fn pages_that_end_at_different_rows_do_not_cost_more() {
        let all = |columns: &[Places], runs: &[Range<u64>]| {
            split(columns, runs, u64::MAX, &mut FIRST_WINDOW.clone())
        };
        // A thousand columns of 220 kB. Where each ends its pages at rows of its
        // own, every window would decode a page of each again.
        let shaped = |step: u64| {
            let pages: Vec<Vec<(u64, u64)>> = (0..1_000)
                .map(|column| {
                    let first = 1_000 + column * step;
                    let mut pages = vec![(11_000, first)];
                    pages.extend([(11_000, 1_000); 18]);
                    pages.push((11_000, 20_000 - 18_000 - first));
                    pages
                })
                .collect();
            let columns: Vec<_> = pages.iter().map(|pages| (0, pages.as_slice())).collect();
            laid_out(&columns)
        };
        let wanted = 0..20_000;
        let wanted = std::slice::from_ref(&wanted);
        assert!(all(&shaped(0), wanted).is_some());
        assert_eq!(all(&shaped(1).split_off(1), wanted), None);
        // A page that stays from window to window is part of each.
        let long = laid_out(&[(0, &[(8 << 20, 1_000)]), (0, &[(200_000, 10); 100])]);
        let wanted = 0..1_000;
        let windows = all(&long, std::slice::from_ref(&wanted)).unwrap();
        assert!(windows.len() > 1);
        for rows in &windows {
            assert!(bytes(&due(&long, rows)) <= MAX_WINDOW, "{rows:?}");
        }
        // A page of several wanted runs is asked for once.
        let runs: Rows = (0..10).map(|run| run * 100..run * 100 + 10).collect();
        let found = due(&long, &runs);
        assert_eq!(found.len(), 11);
        assert!(found.is_sorted_by(|a, b| a.end <= b.start));
    }

    const fn k(count: u64) -> u64 {
        count * 1024
    }

    #[test]
    fn windows_grow_and_give_each_row_once() {
        let mut dice = Dice(0x0BAD_CAFE);
        for round in 0..300 {
            let count = 100 + dice.below(4_000) as u64;
            let shapes: Vec<(u64, Vec<(u64, u64)>)> = (0..=dice.below(6))
                .map(|_| {
                    let mut left = count;
                    let mut pages = Vec::new();
                    while left > 0 {
                        let rows = left.min(1 + dice.below(400) as u64);
                        pages.push((1 + dice.below(900_000) as u64, rows));
                        left -= rows;
                    }
                    (dice.below(3) as u64 * 40_000, pages)
                })
                .collect();
            let shapes: Vec<_> = shapes.iter().map(|(d, p)| (*d, p.as_slice())).collect();
            let columns = laid_out(&shapes);
            let mut wanted = Rows::new();
            let mut row = dice.below(50) as u64;
            while row < count {
                let end = count.min(row + 1 + dice.below(300) as u64);
                wanted.push(row..end);
                row = end + 1 + dice.below(300) as u64;
            }
            if wanted.is_empty() {
                continue;
            }
            let mut target = FIRST_WINDOW;
            let Some(windows) = split(&columns, &wanted, u64::MAX, &mut target) else {
                continue;
            };
            assert_eq!(joined(windows.concat()), wanted, "{round}");
            assert!(windows.concat().is_sorted_by(|a, b| a.end <= b.start));
            let mut before = Vec::new();
            for rows in &windows {
                let now = due(&columns, rows);
                assert!(held(&before, &now, u64::MAX) <= MAX_WINDOW, "{round}");
                before = now;
            }
        }
        // Ten columns, forty pages of 100 KiB each: the first window is one page
        // of each, and a few windows take the rest.
        let pages = [(k(100), 10); 40];
        let columns = laid_out(&[(0, pages.as_slice()); 10]);
        let mut target = FIRST_WINDOW;
        let wanted = 0..400;
        let windows = split(
            &columns,
            std::slice::from_ref(&wanted),
            u64::MAX,
            &mut target,
        )
        .unwrap();
        assert_eq!(windows[0], vec![0..10]);
        assert!((3..=5).contains(&windows.len()), "{windows:?}");
    }

    /// The decoder would reserve memory for as many pages as the list says.
    #[test]
    fn an_offset_index_that_declares_too_many_pages_is_not_decoded() {
        let mut huge = vec![0x19, 0xFC, 0xFF, 0xFF, 0xFF, 0xFF, 0x07];
        assert!(!declares_what_it_holds(&huge));
        huge.extend([0; 700]);
        assert!(!declares_what_it_holds(&huge));
        // 707 bytes hold 101 pages of seven.
        let mut full = vec![0; 707];
        full[..3].copy_from_slice(&[0x19, 0xFC, 101]);
        assert!(declares_what_it_holds(&full));
        full[2] = 102;
        assert!(!declares_what_it_holds(&full));
        assert!(!declares_what_it_holds(&[0x19, 0xFC, 0x80]));
        assert!(!declares_what_it_holds(&[
            0x19, 0xFC, 0x80, 0x80, 0x80, 0x80, 0x80, 0
        ]));
        // What a writer leaves, with few pages and with many.
        for page in [500, 8_000] {
            let file = Bytes::from(paged(20_000, page));
            let options = ArrowReaderOptions::new();
            let md = ArrowReaderMetadata::load(&file, options).unwrap();
            let column = md.metadata().row_group(0).column(0);
            let at = place(
                column.offset_index_offset(),
                column.offset_index_length(),
                file.len() as u64,
            )
            .unwrap();
            let index = &file[usize::try_from(at.start).unwrap()..usize::try_from(at.end).unwrap()];
            assert!(declares_what_it_holds(index));
            assert!(decode_offset_index(index).is_ok());
        }
        // In a file, the damage costs the pages and no row.
        let mut file = paged(20_000, 1_000);
        let md = ArrowReaderMetadata::load(&Bytes::from(file.clone()), ArrowReaderOptions::new())
            .unwrap();
        let at = md.metadata().row_group(0).column(0).offset_index_offset();
        let at = usize::try_from(at.unwrap()).unwrap();
        assert_eq!(file[at..at + 2], [0x19, 0xFC]);
        file[at + 2..at + 7].copy_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x07]);
        let mut rows = open(&memory(file), &one());
        assert_eq!(rows.page_rows_skipped, 0);
        assert_eq!(matches_of(&mut rows), 1);
    }

    /// With the length of the file known, the indexes come from the bytes read
    /// with the footer only if all of them are there.
    #[test]
    fn indexes_partly_read_with_the_footer_are_read_again() {
        for page in [20, 40, 60, 80, 100, 150, 250, 1_000] {
            let file = paged(60_000, page);
            let mut io = memory(file.clone())
                .with_declared_len(file.len() as u64)
                .with_read_window_growth(ReadWindowGrowth::Bulk);
            io.read_coalescing = true;
            assert_eq!(matches_of(&mut open(&io, &one())), 1, "{page}");
        }
    }

    /// The memory of such a helper is counted by whole chunks.
    #[cfg(feature = "host-integration")]
    #[test]
    fn a_helper_with_a_memory_budget_reads_whole_groups() {
        use crate::memory::front;
        std::thread::spawn(|| {
            let io = memory(paged(20_000, 1_000));
            assert!(open(&io, &one()).page_rows_skipped > 0);
            front::install_helper(Some(crate::memory::read::ReadBudget::for_test(1 << 28)));
            let mut rows = open(&io, &one());
            assert_eq!(rows.page_rows_skipped, 0);
            assert_eq!(matches_of(&mut rows), 1);
        })
        .join()
        .unwrap();
    }

    /// One ascending column, with pages of so many rows.
    fn paged(rows: i64, page: usize) -> Vec<u8> {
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
    }

    #[test]
    fn single_page_indexes_do_not_compete_with_footers() {
        let data = paged(20_000, 20_000);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        let cache = Box::leak(Box::new(BlockCache::new(2 * 1024 * 1024)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        for _ in 0..2 {
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["up"],
                RowDeletes::default(),
                Some(&one()),
                cache,
                None,
            )
            .unwrap();
            assert_eq!(matches_of(&mut rows), 1);
            assert_eq!(
                cache.metadata_stats().entries,
                1,
                "only the footer is reusable"
            );
        }
    }

    fn read_indexed_value(
        io: &StorageIo,
        cache: &'static BlockCache,
        n: i64,
    ) -> crate::cache::MetadataStats {
        let predicate = ScanPredicate::Eq {
            field: "up".into(),
            value: json!(n * 1_000_003),
        };
        check_indexed_values(io, cache, &predicate, &[n * 1_000_003])
    }

    fn check_indexed_values(
        io: &StorageIo,
        cache: &'static BlockCache,
        predicate: &ScanPredicate,
        expected: &[i64],
    ) -> crate::cache::MetadataStats {
        let mut rows = ParquetRows::open_internal(
            io,
            "data",
            &["up"],
            RowDeletes::default(),
            Some(predicate),
            cache,
            None,
        )
        .unwrap();
        assert!(rows.page_rows_skipped > 0);
        let mut found = Vec::new();
        while let Some(batch) = rows.next_batch().unwrap() {
            for &i in &batch.live_idx {
                found.push(batch.cols[0].i64s()[i as usize]);
            }
        }
        assert_eq!(found, expected, "{predicate:?}");
        cache.metadata_stats()
    }

    #[test]
    fn a_footer_only_budget_moves_offsets_and_rechecks_after_growth() {
        use crate::read_profile;

        let data = paged(20_000, 1_000);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        let cache = Box::leak(Box::new(BlockCache::new(2 << 20)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Footer);
        let cost = read_indexed_value(&io, cache, 1_000).charged;
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        cache.set_max_bytes((100 * cost).div_ceil(13));
        read_profile::set_enabled(true);
        for n in [5, 19_999] {
            assert_eq!(read_indexed_value(&io, cache, n).charged, cost);
        }
        let work = read_profile::metadata_work();
        assert_eq!(
            (work.parses, work.hits, work.page_columns_built),
            (1, 1, 40)
        );
        assert_eq!(work.offset_locations_copied, 0);
        assert_eq!(work.sizing_attempts, 1);
        // One footer miss, then a hit with a second lock for confirmation.
        assert_eq!(work.lookup_locks, 3);

        cache.set_max_bytes(2 << 20);
        // The first read hits the footer and misses both indexes.
        // The next read confirms all three hits.
        read_indexed_value(&io, cache, 19_999);
        let restored = read_profile::metadata_work().lookup_locks;
        assert_eq!(restored - work.lookup_locks, 4);
        read_indexed_value(&io, cache, 5);
        let work = read_profile::metadata_work();
        read_profile::set_enabled(false);
        assert_eq!(work.lookup_locks - restored, 6);
        assert_eq!((work.hits, work.offset_hits, work.column_hits), (3, 1, 1));
        assert_eq!(cache.metadata_stats().pinned, 0);
        cache.set_max_bytes(0);
    }

    #[test]
    fn page_planning_without_a_declared_length_moves_offsets() {
        use crate::read_profile;
        let io = memory(paged(20_000, 1_000));
        let cache = Box::leak(Box::new(BlockCache::new(2 << 20)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        read_profile::set_enabled(true);
        let stats = read_indexed_value(&io, cache, 1_000);
        let work = read_profile::metadata_work();
        read_profile::set_enabled(false);
        cache.set_max_bytes(0);
        assert_eq!(stats.entries, 0);
        assert_eq!(work.page_columns_built, 20);
        assert_eq!(work.offset_locations_copied, 0);
    }

    #[test]
    fn page_planning_excludes_every_group_without_copying_the_footer() {
        use crate::read_profile;
        let data = paged(20_000, 1_000);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        let cache = Box::leak(Box::new(BlockCache::new(2 << 20)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        // Inside the group bounds, between the first and second pages.
        let gap = ScanPredicate::Eq {
            field: "up".into(),
            value: json!(1_000 * 1_000_003 - 1),
        };
        read_profile::set_enabled(true);
        {
            let mut rows = ParquetRows::open_internal(
                &io,
                "data",
                &["up"],
                RowDeletes::default(),
                Some(&gap),
                cache,
                None,
            )
            .unwrap();
            assert_eq!(rows.row_groups_pruned, 1);
            assert!(rows.next_batch().unwrap().is_none());
        }
        let empty = read_profile::metadata_work();
        read_indexed_value(&io, cache, 1_000);
        let work = read_profile::metadata_work();
        read_profile::set_enabled(false);
        cache.set_max_bytes(0);
        assert_eq!(empty.predicate_groups, 1);
        assert_eq!(empty.decoder_group_copies, 0);
        assert_eq!((work.offset_hits, work.column_hits), (1, 1));
        assert_eq!(work.decoder_group_copies, 1);
    }

    #[test]
    fn nested_disjunction_rebinds_on_every_metadata_cache_open() {
        use crate::cache::MetadataMode::{Footer, Full, Off, Shadow};
        use crate::read_profile;
        use ScanPredicate as P;

        let data = paged(20_000, 1_000);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        let cache = Box::leak(Box::new(BlockCache::new(2 << 20)));
        let value = |row: i64| row * 1_000_003;
        read_profile::set_enabled(true);
        for (mode, warm_matches, warm_hits, warm_indexes) in [
            (Off, 0, 0, 0),
            (Shadow, 1, 0, 0),
            (Footer, 1, 1, 0),
            (Full, 1, 1, 1),
        ] {
            cache.set_metadata_mode(mode);
            // The nested range crosses a page at 999. Its OR alternative
            // moves from after the range to before it on the last two scans.
            for (scan, start) in [0, 999, 13_000, 19_997].into_iter().enumerate() {
                let other = (start + 10_000) % 20_000;
                let predicate = P::Or(vec![
                    P::And(vec![
                        P::Ge {
                            field: "up".into(),
                            value: json!(value(start)),
                        },
                        P::And(vec![P::Lt {
                            field: "up".into(),
                            value: json!(value(start + 3)),
                        }]),
                    ]),
                    P::Eq {
                        field: "up".into(),
                        value: json!(value(other)),
                    },
                ]);
                let mut expected = [start, start + 1, start + 2, other].map(value);
                expected.sort_unstable();
                read_profile::observe_metadata(|work| {
                    *work = read_profile::MetadataWork::default();
                });
                check_indexed_values(&io, cache, &predicate, &expected);

                let work = read_profile::metadata_work();
                let warm = u64::from(scan != 0);
                assert_eq!(work.opens, 1);
                assert_eq!(work.matches, warm * warm_matches);
                assert_eq!(work.hits, warm * warm_hits);
                assert_eq!(work.parses, 1 - work.hits);
                let profile = serde_json::to_value(work).unwrap();
                let lookups = warm_matches + 2 * warm_indexes;
                assert_eq!(profile["identities"], warm_matches);
                assert_eq!(profile["lookup_locks"], lookups * (1 + warm));
                assert_eq!(profile["sizing_attempts"], lookups * (1 - warm));
                assert_eq!(
                    profile["input_copy_bytes"].as_u64().unwrap() > 0,
                    scan == 0 && lookups > 0
                );
                assert_eq!(profile["offset_locations_copied"], 20 * warm_indexes);
                assert_eq!(profile["page_columns_built"], 20);
                assert_eq!(profile["predicate_groups"], 1);
                assert_eq!(profile["decoder_group_copies"], 1);
                assert_eq!(work.offset_hits, warm * warm_indexes);
                assert_eq!(work.column_hits, warm * warm_indexes);
                assert_eq!(cache.metadata_stats().pinned, 0);
            }
        }
        cache.set_metadata_mode(Off);
        assert_eq!(cache.metadata_stats().charged, 0);
        cache.set_max_bytes(0);
        read_profile::set_enabled(false);
    }

    #[test]
    fn repeated_indexes_rebind_the_current_predicate() {
        let data = paged(20_000, 1_000);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        let cache = Box::leak(Box::new(BlockCache::new(2 * 1024 * 1024)));
        cache.set_metadata_mode(crate::cache::MetadataMode::Full);
        crate::read_profile::set_enabled(true);
        for n in [5, 19_999] {
            read_indexed_value(&io, cache, n);
        }
        let work = crate::read_profile::metadata_work();
        assert_eq!((work.hits, work.offset_hits, work.column_hits), (1, 1, 1));
        crate::read_profile::set_enabled(false);
    }

    /// Hold the file and total capacity fixed. Successive shares fit the
    /// footer, then its offset index, then also the column bounds.
    #[test]
    fn metadata_capacity_sweep() {
        use crate::read_profile;

        const TOTAL: u64 = 112 * 1024;
        let data = paged(20_000, 1_250);
        let len = data.len() as u64;
        let io = memory(data).with_declared_len(len);
        read_profile::set_enabled(true);
        let mut baseline = None;
        for (percent, expected_hits) in [
            (0, (0, 0, 0)),
            (5, (1, 0, 0)),
            (10, (1, 1, 0)),
            (13, (1, 1, 0)),
            (20, (1, 1, 1)),
        ] {
            let cache = Box::leak(Box::new(BlockCache::new(TOTAL)));
            cache.set_metadata_mode(crate::cache::MetadataMode::Full);
            // Exercise the shipping ceiling without an override.
            if percent != 13 {
                cache.set_metadata_percent_for_test(percent);
            }
            let entries = expected_hits.0 + expected_hits.1 + expected_hits.2;
            let scan = |phase: &str, row, expected: (u64, u64, u64), admissions: u64| {
                let before = cache.fetched_bytes();
                read_profile::observe_metadata(|work| {
                    *work = read_profile::MetadataWork::default();
                });
                let live = read_indexed_value(&io, cache, row);
                let work = read_profile::metadata_work();
                let held = cache.metadata_stats();
                let raw = cache.stats().4;
                let fetched = cache.fetched_bytes() - before;
                let hits = (work.hits, work.offset_hits, work.column_hits);
                eprintln!(
                    "{percent}% {phase} parses={} hits={hits:?} charged={} raw={raw} fetched={fetched}",
                    work.parses, held.charged
                );
                assert_eq!(work.opens, 1);
                assert!(work.footer_bytes > 0);
                assert_eq!(work.parses + work.hits, 1);
                assert_eq!(work.parsed, work.parses);
                assert_eq!(work.evictions, 0);
                assert_eq!(held.entries as u64, entries);
                assert_eq!(live.pinned > 0, percent != 0);
                assert!(live.pinned <= live.charged);
                assert_eq!(live.charged, held.charged);
                assert_eq!(held.pinned, 0);
                assert_eq!(held.resident, held.charged);
                assert!(held.charged <= TOTAL * percent / 100);
                assert!(raw > 0 && raw + held.charged <= TOTAL);
                assert_eq!(hits, expected);
                assert_eq!(work.admissions, admissions);
                (held.charged, fetched)
            };
            let (charge, cold) = scan("cold", 5, (0, 0, 0), entries);
            let (warm_charge, warm) = scan("warm", 19_999, expected_hits, 0);
            assert_eq!(charge, warm_charge);
            assert!(cold > 0);
            assert_eq!(*baseline.get_or_insert((cold, warm)), (cold, warm));

            // A single disjoint cache key borrows every remaining byte
            // and evicts all raw ranges from the earlier opens.
            let remaining = TOTAL - charge;
            cache
                .get_range(&io, "pressure", "data", 0, remaining)
                .unwrap();
            let (_, _, _, blocks, bytes) = cache.stats();
            assert_eq!((blocks, bytes), (1, remaining));
            assert_eq!(scan("pressure", 5, expected_hits, 0), (charge, cold));
            cache.set_max_bytes(0);
        }
        read_profile::set_enabled(false);
    }

    fn one() -> ScanPredicate {
        ScanPredicate::Eq {
            field: "up".into(),
            value: json!(5_000_015),
        }
    }

    fn open(io: &StorageIo, predicate: &ScanPredicate) -> ParquetRows {
        ParquetRows::open_internal(
            io,
            "data",
            &["up"],
            RowDeletes::default(),
            Some(predicate),
            Box::leak(Box::new(BlockCache::new(0))),
            None,
        )
        .unwrap()
    }

    fn matches_of(rows: &mut ParquetRows) -> usize {
        let mut found = 0;
        while let Some(view) = rows.next_batch().unwrap() {
            let values = &view.cols[0].i64s();
            let live = view.live_idx.iter();
            found += live
                .filter(|&&row| values[row as usize] == 5_000_015)
                .count();
        }
        found
    }

    /// The index of pages that hold next to nothing costs more than they do,
    /// and one read of an index stays within the limit of the host.
    #[test]
    fn an_index_is_not_read_at_any_price() {
        for (count, page, limit, pays) in [
            (20_000, 1_000, 1 << 20, true),
            (20_000, 10, 1 << 20, false),
            (900_000, 1_000, 1 << 20, true),
            (900_000, 1_000, 12 << 10, false),
        ] {
            let ranges = RangeAdmission::new(4, limit).unwrap();
            let token = ReadCancellation::default().with_range_admission(&ranges);
            let io = memory(paged(count, page)).with_cancellation(token);
            let mut rows = open(&io, &one());
            assert_eq!(rows.page_rows_skipped > 0, pays, "{page} {limit}");
            assert_eq!(matches_of(&mut rows), 1);
        }
    }
}
