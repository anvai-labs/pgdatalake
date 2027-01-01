//! The filter columns of a row group are decoded first. Where few runs of rows
//! match, the other columns are decoded for those rows alone.
//!
//! The filter columns are held until the others join them, so they are read and
//! decoded once. Once the rows cannot pay (`selection_pays`), or too much would
//! be held, the group goes on batch by batch as it would have.
//!
//! A host may want a few rows only. So a file that comes first in its scan looks
//! no further than its first batch with a match, and hands that over whole. When
//! the host asks for more it looks ahead, and goes on with the columns it has
//! open up to the last match of the group. None is opened or read twice.
use super::group_ranges::ContinuedGroups;
use super::row_filter::RowFilter;
use super::row_positions::SelectedRows;
use super::{unmarked_text, BatchReader, RangedReader, StorageError, WindowBudget};
use crate::num::addressable;
use crate::storage::RowDemand;
use anvai_io_plan::parquet::filter_first::{looking_on_pays, selection_pays};
use arrow::array::{ArrayRef, BooleanArray};
use arrow::compute::{concat_batches, filter_record_batch};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use parquet::arrow::ProjectionMask;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Decoded filter columns that are held for one group.
const MAX_HELD: usize = 16 * 1024 * 1024;

/// A group of fewer batches gives a selection nothing to skip.
const MIN_BATCHES: usize = 4;

/// Rows without a match before the read of the filter columns alone is worth
/// large windows.
const SMALL_WINDOWS: u64 = 16 * 1024;

/// Rows of the file with their first position.
pub(super) type PlacedBatches =
    Box<dyn Iterator<Item = Result<(u64, RecordBatch), StorageError>> + Send>;

/// What the open of a file knows.
pub(super) struct Source {
    pub(super) ranged: RangedReader,
    pub(super) metadata: ArrowReaderMetadata,
    /// The physical columns of the projection, ascending.
    pub(super) roots: Vec<usize>,
    /// Those of them that `filter` asks, by their place in `roots`, ascending.
    pub(super) asked: Vec<usize>,
    /// The roots of the file whose text is stored as plain bytes.
    pub(super) unmarked: Box<[usize]>,
    /// Compiled against the columns of `asked`.
    pub(super) filter: RowFilter,
    pub(super) kept: Vec<usize>,
    /// Small groups whose ranges are planned are read as planned.
    pub(super) continued: Option<ContinuedGroups>,
    /// Larger windows once a second batch is wanted.
    pub(super) growth: Option<WindowBudget>,
    /// Rows whose other columns were not decoded.
    pub(super) skipped: Arc<AtomicU64>,
}

enum Group {
    /// The rest of a group, batch by batch from this row on.
    Whole { rows: BatchReader, at: u64 },
    Selected {
        rows: BatchReader,
        places: SelectedRows,
    },
    /// The first batch with a match is handed over. `others` stands behind it.
    Started {
        part: Part,
        asked: Decoder,
        others: Decoder,
    },
}

/// The rows of a group that are left to read.
#[derive(Clone, Copy)]
struct Part {
    index: usize,
    /// Position of the group in the file.
    first: u64,
    done: u64,
    count: u64,
}

/// Batches of some columns of one group, with its text as text: the filter
/// takes no other value for it.
struct Decoder {
    reader: ParquetRecordBatchReader,
    unmarked: Vec<usize>,
}

impl Iterator for Decoder {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.reader.next()?.map_err(|error| error.to_string());
        Some(if self.unmarked.is_empty() {
            batch
        } else {
            batch.and_then(|batch| unmarked_text::read(batch, &self.unmarked))
        })
    }
}

struct FilterFirst {
    source: Box<Source>,
    schema: SchemaRef,
    asked: ProjectionMask,
    others: ProjectionMask,
    /// First row and number of rows of each kept group.
    groups: std::vec::IntoIter<(usize, u64, u64)>,
    current: Option<Group>,
    /// No row was handed over yet, and the scan may want no more than a few.
    early: bool,
}

#[cfg(test)]
thread_local! {
    /// The read as it was, to compare with.
    static OFF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(MAX_HELD) };
}

fn max_held() -> usize {
    #[cfg(test)]
    return HELD.get();
    #[cfg(not(test))]
    MAX_HELD
}

/// Gives the source back where the read stays as it is.
pub(super) fn read(source: Box<Source>) -> Result<PlacedBatches, Box<Source>> {
    #[cfg(test)]
    if OFF.get() {
        return Err(source);
    }
    let metadata = source.metadata.metadata();
    let rows = source.ranged.io.decode_batch_rows.get();
    let mut groups = Vec::with_capacity(source.kept.len());
    let mut start = 0_u64;
    let least = (rows * MIN_BATCHES) as u64;
    // A short group that is not the last would end a batch early.
    let mut short = false;
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let Ok(count) = u64::try_from(group.num_rows()) else {
            return Err(source);
        };
        if source.kept.binary_search(&index).is_ok() {
            if short {
                return Err(source);
            }
            short = count < least;
            groups.push((index, start, count));
        }
        start = start.saturating_add(count);
    }
    if groups.len() < 1 + usize::from(short)
        || source.asked.is_empty()
        || source.asked.len() == source.roots.len()
        || i64::try_from(start) != Ok(metadata.file_metadata().num_rows())
    {
        return Err(source);
    }
    let Ok(schema) = source.metadata.schema().project(&source.roots) else {
        return Err(source);
    };
    let unmarked: Vec<usize> = (0..source.roots.len())
        .filter(|&place| source.unmarked.contains(&source.roots[place]))
        .collect();
    let schema = unmarked_text::as_text(&schema, &unmarked);
    let descriptor = metadata.file_metadata().schema_descr();
    let mask = |asked: bool| {
        let places = 0..source.roots.len();
        let places = places.filter(|place| source.asked.binary_search(place).is_ok() == asked);
        ProjectionMask::roots(descriptor, places.map(|place| source.roots[place]))
    };
    let (asked, others) = (mask(true), mask(false));
    let mut read = FilterFirst {
        schema,
        asked,
        others,
        groups: groups.into_iter(),
        current: None,
        early: source.ranged.io.row_demand == RowDemand::First,
        source,
    };
    Ok(Box::new(std::iter::from_fn(move || {
        let next = read.next_batch().transpose();
        if matches!(next, Some(Err(_))) {
            read.groups = Vec::new().into_iter();
            read.current = None;
        }
        next
    })))
}

/// Joins the filter columns with the others, in the order of the file.
struct Join {
    schema: SchemaRef,
    asked: Vec<usize>,
}

fn uneven() -> StorageError {
    StorageError::Decode("Parquet columns of a group end at different rows".into())
}

impl Join {
    /// Both give a batch, or both have ended.
    fn pair(
        &self,
        asked: Option<RecordBatch>,
        others: Option<RecordBatch>,
    ) -> Result<Option<RecordBatch>, StorageError> {
        match (asked, others) {
            (Some(asked), Some(others)) => self.batch(&asked, &others).map(Some),
            (None, None) => Ok(None),
            _ => Err(uneven()),
        }
    }

    fn batch(
        &self,
        asked: &RecordBatch,
        others: &RecordBatch,
    ) -> Result<RecordBatch, StorageError> {
        let (mut first, mut second) = (asked.columns().iter(), others.columns().iter());
        let columns: Option<Vec<ArrayRef>> = (0..self.schema.fields().len())
            .map(|place| {
                if self.asked.binary_search(&place).is_ok() {
                    first.next().cloned()
                } else {
                    second.next().cloned()
                }
            })
            .collect();
        columns
            .filter(|_| asked.num_rows() == others.num_rows())
            .and_then(|columns| RecordBatch::try_new(self.schema.clone(), columns).ok())
            .ok_or_else(|| StorageError::Decode("Parquet columns of a group disagree".into()))
    }
}

/// What a look at the filter's columns of a group found.
struct Looked {
    /// The batches read, in order.
    held: VecDeque<RecordBatch>,
    matches: Matches,
    /// Whether all of the group was looked at.
    complete: bool,
}

/// Runs of matching rows found so far.
#[derive(Default)]
struct Matches {
    masks: Vec<BooleanArray>,
    runs: u64,
    rows: u64,
    /// The last row seen matched.
    open: bool,
}

impl Matches {
    fn add(&mut self, mask: BooleanArray) {
        for (start, end) in mask.values().set_slices() {
            self.rows += (end - start) as u64;
            self.runs += u64::from(start != 0 || !self.open);
        }
        self.open = !mask.is_empty() && mask.value(mask.len() - 1);
        self.masks.push(mask);
    }

    /// Rows of the file, each run apart from the next.
    fn runs(&self, first: u64) -> Vec<Range<u64>> {
        let mut runs: Vec<Range<u64>> = Vec::new();
        let mut at = first;
        for mask in &self.masks {
            for (start, end) in mask.values().set_slices() {
                let run = at + start as u64..at + end as u64;
                match runs.last_mut() {
                    Some(last) if last.end == run.start => last.end = run.end,
                    _ => runs.push(run),
                }
            }
            at += mask.len() as u64;
        }
        runs
    }
}

impl FilterFirst {
    fn next_batch(&mut self) -> Result<Option<(u64, RecordBatch)>, StorageError> {
        loop {
            self.current = match self.current.take() {
                Some(Group::Whole { mut rows, at }) => {
                    if let Some(batch) = rows.next().transpose()? {
                        let next = at + batch.num_rows() as u64;
                        self.current = Some(Group::Whole { rows, at: next });
                        // A planned group may hold no match either.
                        if self.early {
                            let mask = self.source.filter.keeps(&batch, &self.source.asked);
                            self.early = mask.is_some_and(|mask| mask.count_set_bits() == 0);
                        }
                        return Ok(Some((at, batch)));
                    }
                    None
                }
                Some(Group::Selected {
                    mut rows,
                    mut places,
                }) => {
                    if let Some(found) = places.next_batch(&mut rows)? {
                        self.current = Some(Group::Selected { rows, places });
                        return Ok(Some(found));
                    }
                    None
                }
                Some(Group::Started {
                    part,
                    asked,
                    others,
                }) => Some(self.look_ahead(part, asked, Some(others))?),
                None => {
                    let Some((index, first, count)) = self.groups.next() else {
                        return Ok(None);
                    };
                    let part = Part {
                        index,
                        first,
                        done: 0,
                        count,
                    };
                    if let Some(rows) = self.planned(index) {
                        Some(Group::Whole { rows, at: first })
                    } else if self.early {
                        return self.start(part).map(Some);
                    } else {
                        let asked = self.decoder(index, &self.asked, None)?;
                        Some(self.look_ahead(part, asked, None)?)
                    }
                }
            };
        }
    }

    fn planned(&mut self, index: usize) -> Option<BatchReader> {
        let continued = self.source.continued.as_mut()?;
        continued.planned(index).then(|| continued.group(index))
    }

    fn grow_windows(&mut self) {
        if let Some(budget) = self.source.growth.take() {
            self.source.ranged.promote_window_growth(budget);
        }
    }

    fn skip(&self, rows: u64) {
        self.source.skipped.fetch_add(rows, Ordering::Relaxed);
    }

    /// The first batch of a group that holds a match, or an empty one.
    fn start(&mut self, mut part: Part) -> Result<(u64, RecordBatch), StorageError> {
        let ranged = self.source.ranged.clone();
        let mut asked = self.decoder(part.index, &self.asked, None)?;
        let places: Vec<usize> = (0..self.source.asked.len()).collect();
        while let Some(batch) =
            ranged.finish_read(asked.next().transpose(), "Parquet filter columns")?
        {
            let rows = batch.num_rows() as u64;
            let mask = self.source.filter.keeps(&batch, &places);
            if mask.is_some_and(|mask| mask.count_set_bits() == 0) {
                part.done += rows;
                // The others may be wanted for one batch. Large windows would
                // bring each of them in at once.
                if part.done >= SMALL_WINDOWS {
                    self.grow_windows();
                }
                continue;
            }
            self.early = false;
            // Few rows are read and dropped, as the whole read would: in small
            // windows a skip costs a request for each small page.
            let skipped = if part.done >= SMALL_WINDOWS {
                part.done
            } else {
                0
            };
            self.skip(skipped);
            let behind = if skipped == 0 {
                None
            } else {
                Some(RowSelection::from(vec![
                    RowSelector::skip(addressable(skipped, "Parquet rows to skip")?),
                    RowSelector::select(addressable(part.count - skipped, "Parquet rows to read")?),
                ]))
            };
            let mut others = self.decoder(part.index, &self.others, behind)?;
            let mut read = skipped;
            let second = loop {
                let second = ranged.finish_read(others.next().transpose(), "Parquet columns")?;
                if read >= part.done {
                    break second;
                }
                read += second.ok_or_else(uneven)?.num_rows() as u64;
                self.grow_windows();
            };
            let at = part.first + part.done;
            let batch = self.join().pair(Some(batch), second)?;
            part.done += rows;
            self.current = Some(Group::Started {
                part,
                asked,
                others,
            });
            return batch.map(|batch| (at, batch)).ok_or_else(uneven);
        }
        if part.done != part.count {
            return Err(uneven());
        }
        self.skip(part.done);
        Ok((part.first, RecordBatch::new_empty(self.schema.clone())))
    }

    fn join(&self) -> Join {
        Join {
            schema: self.schema.clone(),
            asked: self.source.asked.clone(),
        }
    }

    fn decoder(
        &self,
        index: usize,
        columns: &ProjectionMask,
        selection: Option<RowSelection>,
    ) -> Result<Decoder, StorageError> {
        let mut ranged = self.source.ranged.clone();
        ranged.own_chunks = Some(self.chunks(index, columns));
        if selection.is_some() {
            ranged.late_bodies = self.late_dictionaries(index);
        }
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            ranged.clone(),
            self.source.metadata.clone(),
        )
        .with_projection(columns.clone())
        .with_batch_size(ranged.io.decode_batch_rows.get())
        .with_row_groups(vec![index]);
        let builder = match selection {
            Some(selection) => builder.with_row_selection(selection),
            None => builder,
        };
        Ok(Decoder {
            reader: ranged.finish_read(builder.build(), "Parquet group reader")?,
            unmarked: self.unmarked(columns),
        })
    }

    /// The columns of such a projection that hold text as plain bytes.
    fn unmarked(&self, columns: &ProjectionMask) -> Vec<usize> {
        if self.source.unmarked.is_empty() {
            return Vec::new();
        }
        let asked = *columns == self.asked;
        let places = 0..self.source.roots.len();
        places
            .filter(|place| self.source.asked.binary_search(place).is_ok() == asked)
            .enumerate()
            .filter(|(_, place)| self.source.unmarked.contains(&self.source.roots[*place]))
            .map(|(column, _)| column)
            .collect()
    }

    /// Where the chunks of these columns start.
    fn chunks(&self, index: usize, columns: &ProjectionMask) -> Arc<[u64]> {
        let group = self.source.metadata.metadata().row_group(index);
        let chunks = group.columns().iter().enumerate();
        let mut starts: Vec<u64> = chunks
            .filter(|(leaf, _)| columns.leaf_included(*leaf))
            .map(|(_, column)| column.byte_range().0)
            .collect();
        starts.sort_unstable();
        starts.into()
    }

    /// Where rows are skipped first, a dictionary is read after the header of
    /// the page behind it. Its own header then needs no large window: the next
    /// header replaces that one, unless both lie in it.
    fn late_dictionaries(&self, index: usize) -> Arc<[u64]> {
        let group = self.source.metadata.metadata().row_group(index);
        let starts = group.columns().iter().filter_map(|column| {
            let start = u64::try_from(column.dictionary_page_offset()?).ok()?;
            let data = u64::try_from(column.data_page_offset()).ok()?;
            let late = self.source.ranged.outgrows_window(start, data);
            late.then_some(start)
        });
        let mut starts: Vec<u64> = starts.collect();
        starts.sort_unstable();
        starts.into()
    }

    /// Reads the filter's columns for as long as looking on pays, or to the
    /// end of the group.
    fn look(
        &mut self,
        ranged: &RangedReader,
        asked: &mut Decoder,
        left: u64,
        started: bool,
    ) -> Result<Looked, StorageError> {
        let places: Vec<usize> = (0..self.source.asked.len()).collect();
        let mut held = VecDeque::new();
        let mut size = 0;
        let mut matches = Matches::default();
        let mut seen = 0;
        // Whether all of the group was looked at.
        let complete = loop {
            let next = ranged.finish_read(asked.next().transpose(), "Parquet filter columns")?;
            let Some(batch) = next else {
                if seen != left {
                    return Err(uneven());
                }
                break true;
            };
            let mask = self.source.filter.keeps(&batch, &places);
            size += batch.get_array_memory_size();
            seen += batch.num_rows() as u64;
            held.push_back(batch);
            let Some(mask) = mask else {
                break false;
            };
            matches.add(BooleanArray::new(mask, None));
            let pays = if started {
                looking_on_pays(seen, matches.runs)
            } else {
                selection_pays(left, matches.runs, matches.rows)
            };
            if !pays || size > max_held() {
                break false;
            }
            self.grow_windows();
        };
        Ok(Looked {
            held,
            matches,
            complete,
        })
    }

    /// Decides how to read what is left of a group. `others` stands where the
    /// part begins, if it was opened.
    fn look_ahead(
        &mut self,
        part: Part,
        mut asked: Decoder,
        others: Option<Decoder>,
    ) -> Result<Group, StorageError> {
        let ranged = self.source.ranged.clone();
        if part.done != 0 {
            self.grow_windows();
        }
        let left = part.count.saturating_sub(part.done);
        let at = part.first + part.done;
        let started = others.is_some();
        let Looked {
            mut held,
            matches,
            complete,
        } = self.look(&ranged, &mut asked, left, started)?;
        let join = self.join();
        if complete && matches.rows == 0 {
            self.skip(left);
            return Ok(Group::Whole {
                rows: Box::new(std::iter::once(Ok(RecordBatch::new_empty(
                    self.schema.clone(),
                )))),
                at,
            });
        }
        if !complete || started {
            if complete {
                // Nothing behind the last match is wanted.
                let wanted = matches
                    .masks
                    .iter()
                    .rposition(|mask| mask.true_count() != 0);
                let behind = held.split_off(wanted.map_or(0, |last| last + 1));
                self.skip(behind.iter().map(|batch| batch.num_rows() as u64).sum());
            }
            let mut others = match others {
                Some(others) => others,
                None => self.decoder(part.index, &self.others, None)?,
            };
            let mut growth = self.source.growth.take();
            let rows = std::iter::from_fn(move || {
                let mut next = || -> Result<Option<RecordBatch>, StorageError> {
                    let first = if let Some(batch) = held.pop_front() {
                        Some(batch)
                    } else if complete {
                        return Ok(None);
                    } else {
                        // The second batch of the group is wanted.
                        if let Some(budget) = growth.take() {
                            ranged.promote_window_growth(budget);
                        }
                        ranged.finish_read(asked.next().transpose(), "Parquet filter columns")?
                    };
                    let second =
                        ranged.finish_read(others.next().transpose(), "Parquet columns")?;
                    join.pair(first, second)
                };
                next().transpose()
            });
            return Ok(Group::Whole {
                rows: Box::new(rows),
                at,
            });
        }
        drop((asked, others));
        self.skip(left - matches.rows);
        let decode = |error: arrow::error::ArrowError| StorageError::Decode(error.to_string());
        let found = held
            .drain(..)
            .zip(&matches.masks)
            .filter(|(_, mask)| mask.true_count() != 0)
            .map(|(batch, mask)| filter_record_batch(&batch, mask).map_err(decode))
            .collect::<Result<Vec<_>, _>>()?;
        let found = concat_batches(&found[0].schema(), &found).map_err(decode)?;
        let selection = RowSelection::from_filters(&matches.masks);
        let mut others = self.decoder(part.index, &self.others, Some(selection))?;
        let mut taken = 0;
        let rows = std::iter::from_fn(move || {
            let mut next = || -> Result<Option<RecordBatch>, StorageError> {
                match ranged.finish_read(others.next().transpose(), "Parquet columns")? {
                    Some(second) if second.num_rows() <= found.num_rows() - taken => {
                        let first = found.slice(taken, second.num_rows());
                        taken += second.num_rows();
                        join.batch(&first, &second).map(Some)
                    }
                    None if taken == found.num_rows() => Ok(None),
                    _ => Err(uneven()),
                }
            };
            next().transpose()
        });
        Ok(Group::Selected {
            rows: Box::new(rows),
            places: SelectedRows::from_runs(matches.runs(at).into_iter()),
        })
    }
}

#[cfg(test)]
#[path = "filter_first_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "filter_first_cost_tests.rs"]
mod cost_tests;
