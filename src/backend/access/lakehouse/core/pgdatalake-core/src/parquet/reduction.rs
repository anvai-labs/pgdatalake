//! Leave out rows that an aggregate asking only whether a key has more than
//! one distinct value does not need, before they are converted
//! (specs/lakehouse/modules/06o-grouped-controls.md, "Host contract").
//!
//! The host proves the shape of the aggregate and that nothing above the scan
//! looks at the other rows. Each batch stands alone: its first row of a key and
//! the first row with another value stay, so the host still sees two different
//! values of every key that has them in any batches. A batch that cannot be
//! reduced safely or cheaply passes whole.

use super::{ParquetRows, StorageError};
use crate::memory::read::ReadBudget;
use crate::shadow::membership::{adaptive, Column};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

/// Why a batch passed whole.
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PgDatalakeReductionDecline {
    /// No batch was declined.
    #[default]
    None,
    /// A column is not a signed 32-bit or 64-bit integer in this file.
    ColumnType,
    NullKey,
    NullValue,
    /// Too few rows to be worth it.
    FewRows,
    /// A condition or a delete left gaps.
    Gaps,
    NoMemory,
    /// Keys without order, or no row to leave out.
    NoSaving,
}

/// What reduction did with the batches of one open file.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PgDatalakeReduction {
    /// Visible rows before reduction, and those handed over.
    pub live: u64,
    pub emitted: u64,
    pub batches_reduced: u64,
    pub batches_declined: u64,
    /// The largest scratch reservation of one batch.
    pub peak_scratch_bytes: u64,
    pub first_decline: PgDatalakeReductionDecline,
}

pub(super) struct Reduction {
    /// Columns of the decoded batch.
    key: usize,
    value: usize,
    counts: PgDatalakeReduction,
}

impl PgDatalakeReduction {
    /// Add what reduction did with one more file.
    pub(crate) fn add(&mut self, file: Self) {
        self.live += file.live;
        self.emitted += file.emitted;
        self.batches_reduced += file.batches_reduced;
        self.batches_declined += file.batches_declined;
        self.peak_scratch_bytes = self.peak_scratch_bytes.max(file.peak_scratch_bytes);
        if self.first_decline == PgDatalakeReductionDecline::None {
            self.first_decline = file.first_decline;
        }
    }
}

impl ParquetRows {
    /// Reduce the batches of this file. `key` and `value` name the columns of
    /// the projection, which must hold just these two. False leaves an ordinary
    /// scan, also once a batch was read.
    #[must_use = "a declined file is an ordinary scan"]
    pub fn reduce_membership(&mut self, key: &str, value: &str) -> bool {
        let (&[a, b], Some([x, y])) = (
            &self.column_indices[..self.projection_len],
            self.column_names.get(..self.projection_len),
        ) else {
            return false;
        };
        let columns = if x == key && y == value {
            (a, b)
        } else if y == key && x == value {
            (b, a)
        } else {
            return false;
        };
        if a == b || x == y {
            return false;
        }
        if self.current.is_some() || self.read_rows {
            return false;
        }
        self.reduction = Some(Reduction {
            key: columns.0,
            value: columns.1,
            counts: PgDatalakeReduction::default(),
        });
        true
    }

    /// What reduction did with this file so far.
    #[must_use]
    pub fn reduction(&self) -> PgDatalakeReduction {
        self.reduction
            .as_ref()
            .map_or_else(PgDatalakeReduction::default, |reduction| reduction.counts)
    }

    /// Shorten the visible rows of `current`. The list keeps its allocation.
    pub(super) fn reduce_live(&mut self, live: &mut Vec<u32>) -> Result<(), StorageError> {
        let Some(reduction) = &mut self.reduction else {
            return Ok(());
        };
        if live.is_empty() {
            return Ok(());
        }
        let counts = &mut reduction.counts;
        counts.live += live.len() as u64;
        let batch = self.current.as_ref().expect("just advanced");
        let scratch = |bytes| ReadBudget::reserve(bytes).ok();
        match reduce(batch, reduction.key, reduction.value, live, counts, scratch)? {
            PgDatalakeReductionDecline::None => counts.batches_reduced += 1,
            reason => {
                counts.batches_declined += 1;
                if counts.first_decline == PgDatalakeReductionDecline::None {
                    counts.first_decline = reason;
                }
            }
        }
        counts.emitted += live.len() as u64;
        Ok(())
    }
}

fn reduce(
    batch: &RecordBatch,
    key: usize,
    value: usize,
    live: &mut Vec<u32>,
    counts: &mut PgDatalakeReduction,
    scratch: impl FnOnce(u64) -> Option<Arc<ReadBudget>>,
) -> Result<PgDatalakeReductionDecline, StorageError> {
    use PgDatalakeReductionDecline as Decline;

    let (keys, values) = (batch.column(key), batch.column(value));
    if Column::new(keys.as_ref()).is_none() || Column::new(values.as_ref()).is_none() {
        return Ok(Decline::ColumnType);
    }
    // GROUP BY puts NULL keys in one group, which the kernel would skip.
    if keys.null_count() != 0 {
        return Ok(Decline::NullKey);
    }
    if values.null_count() != 0 {
        return Ok(Decline::NullValue);
    }
    if live.len() < adaptive::PROBE {
        return Ok(Decline::FewRows);
    }
    if (live[live.len() - 1] - live[0]) as usize != live.len() - 1 {
        return Ok(Decline::Gaps);
    }
    // All of the kernel's scratch, so that it cannot run out halfway.
    let bytes = adaptive::scratch_bytes(live.len());
    let Some(budget) = scratch(bytes) else {
        return Ok(Decline::NoMemory);
    };
    counts.peak_scratch_bytes = counts.peak_scratch_bytes.max(bytes);
    // A batch is bounded, and the host polls between batches.
    let selection =
        adaptive::reduce_checked::<false>(batch, key, value, Some(live), &budget, || Ok(()))?;
    let Some(selection) = selection else {
        return Ok(Decline::NoSaving);
    };
    live.clear();
    live.extend_from_slice(selection.indices());
    Ok(Decline::None)
}

#[cfg(test)]
mod tests;
