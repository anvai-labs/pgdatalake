//! Read-only observations over an already authorized Arrow scan. Keep one
//! partial and one open tile. No batches or projected values are retained.

pub(crate) mod membership;
pub mod overlap;

use anvai_io_contracts::scan_evidence::{
    Coverage, EvidenceScope, Measure, Origin, ScanEvidenceV1, ScanFacts,
};
use anvai_io_plan::{tile_from, ReadTileLimits};
use arrow::array::{Array, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;

pub(crate) enum Column<'a> {
    Small(&'a Int32Array),
    Large(&'a Int64Array),
}

impl<'a> Column<'a> {
    pub(crate) fn new(array: &'a dyn Array) -> Option<Self> {
        let a = array.as_any();
        a.downcast_ref()
            .map(Self::Small)
            .or_else(|| a.downcast_ref().map(Self::Large))
    }

    fn get(&self, i: usize) -> Option<i64> {
        match self {
            Self::Small(a) => a.is_valid(i).then(|| i64::from(a.value(i))),
            Self::Large(a) => a.is_valid(i).then(|| a.value(i)),
        }
    }

    fn width(&self) -> u64 {
        match self {
            Self::Small(_) => 4,
            Self::Large(_) => 8,
        }
    }
}

/// Projected ordinals of one nullable value and one strict equality filter.
/// The host verifies the expression and type semantics.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct ShadowSelection {
    pub value: u32,
    pub selector: u32,
    pub literal: i64,
}

/// Initialize with zeroes. The sum is defined only when nonnull > 0.
/// Payloads exclude validity, offsets and allocation overhead.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct ReaderObservation {
    pub live: u64,
    pub survivors: u64,
    pub nonnull: u64,
    pub sum: i64,
    pub batches: u64,
    pub input_payload_bytes: u64,
    pub retained_bytes: u64,
    pub tiles: u64,
    pub peak_task_bytes: u64,
    task: u64,
    task_bytes: u64,
    tile_bytes: u64,
    tile_files: u64,
}

impl ReaderObservation {
    /// Append a batch to an immutable observation. Use exactly the same
    /// projection and filter across the scan. Discard the observation on
    /// failure (unsupported type, inconsistent selection, gap or overflow).
    /// Positions must be increasing, after deletes and reader filtering.
    #[must_use]
    pub fn append(
        self,
        task: u64,
        batch: &RecordBatch,
        projection: &[usize],
        live: &[u32],
        selection: ShadowSelection,
    ) -> Option<Self> {
        if projection.len() != 2
            || projection[0] == projection[1]
            || selection.value == selection.selector
            || live.is_empty()
            || (self.batches != 0 && self.task_bytes == 0)
        {
            return None;
        }
        let column = |ordinal: u32| {
            let index = *projection.get(ordinal as usize)?;
            Column::new(batch.columns().get(index)?.as_ref())
        };
        let value = column(selection.value)?;
        let filter = column(selection.selector)?;
        let mut next = self;
        let mut previous = None;
        for &index in live {
            let i = index as usize;
            if i >= batch.num_rows() || previous.is_some_and(|p| i <= p) {
                return None;
            }
            previous = Some(i);
            if filter.get(i) == Some(selection.literal) {
                next.survivors = next.survivors.checked_add(1)?;
                if let Some(v) = value.get(i) {
                    next.nonnull = next.nonnull.checked_add(1)?;
                    next.sum = next.sum.checked_add(v)?;
                }
            }
        }
        let rows = live.len() as u64;
        let input = rows.checked_mul(value.width() + filter.width())?;
        let output = (next.survivors - self.survivors).checked_mul(value.width())?;
        next.input_payload_bytes = self.input_payload_bytes.checked_add(input)?;
        next.retained_bytes = self.retained_bytes.checked_add(output)?;
        next.live = self.live.checked_add(rows)?;
        next.batches = self.batches.checked_add(1)?;
        if task != self.task {
            if task != self.task.checked_add(1)? || self.batches == 0 {
                return None;
            }
            next.close_task(ReadTileLimits::default())?;
            next.task = task;
        }
        next.task_bytes = next.task_bytes.checked_add(input)?.checked_add(output)?;
        Some(next)
    }

    // Greedy packing of observed input + selected value payload. A skewed
    // task stays indivisible even if it alone exceeds the target.
    fn close_task(&mut self, limits: ReadTileLimits) -> Option<()> {
        let weights = [self.tile_bytes, self.task_bytes];
        if self.tile_files == 0
            || self.tile_files >= limits.max_files.get() as u64
            || tile_from(&weights, 0, limits, |n| Some(*n))?.tasks.len() == 1
        {
            self.tiles = self.tiles.checked_add(1)?;
            self.tile_bytes = 0;
            self.tile_files = 0;
        }
        self.tile_files += 1;
        self.tile_bytes = self.tile_bytes.checked_add(self.task_bytes)?;
        self.peak_task_bytes = self.peak_task_bytes.max(self.task_bytes);
        self.task_bytes = 0;
        Some(())
    }

    /// At authorized EOF, a host that certifies the entire admitted
    /// projection, predicate, visibility and once-only delivery may export
    /// the selected row count. Leave physical bytes and I/O unknown.
    #[must_use]
    pub fn finish_evidence(self, tasks: u64, scope: EvidenceScope) -> Option<ScanEvidenceV1> {
        if scope.input.field_ids.len() != 2 || scope.predicate.is_none() {
            return None;
        }
        let completed = self.finish(tasks)?;
        ScanEvidenceV1::new(
            scope,
            Coverage::Complete,
            ScanFacts {
                rows: Measure::Exact(completed.survivors, Origin::Observation),
                ..ScanFacts::default()
            },
        )
    }

    /// Call once at EOF with the admitted task count. An unseen file has
    /// unknown geometry, including when reader pruning removed all rows.
    #[must_use]
    pub fn finish(mut self, tasks: u64) -> Option<Self> {
        if self.task.checked_add(1)? != tasks || self.task_bytes == 0 {
            return None;
        }
        self.close_task(ReadTileLimits::default())?;
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn partial_uses_live_positions_and_projected_ordinals() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "filter",
                Arc::new(Int32Array::from(vec![
                    Some(2),
                    None,
                    Some(2),
                    Some(2),
                    Some(1),
                ])) as arrow::array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int64Array::from(vec![
                    Some(7),
                    Some(8),
                    None,
                    Some(99),
                    Some(10),
                ])),
            ),
        ])
        .unwrap();
        let selection = ShadowSelection {
            value: 0,
            selector: 1,
            literal: 2,
        };
        let add = |state: ReaderObservation, task, live: &[u32]| {
            state.append(task, &batch, &[1, 0], live, selection)
        };
        let empty = ReaderObservation::default();
        let a = add(empty, 0, &[0, 1, 2, 4]).unwrap();
        assert_eq!((a.live, a.survivors, a.nonnull, a.sum), (4, 2, 1, 7));
        assert_eq!((a.input_payload_bytes, a.retained_bytes), (48, 16));
        let b = add(a, 0, &[2]).unwrap();
        let c = add(b, 1, &[0]).unwrap().finish(2).unwrap();
        assert_eq!((c.tiles, c.peak_task_bytes, c.sum), (1, 84, 14));
        assert!(a.finish(2).is_none());
        assert!(c.finish(2).is_none());
        assert!(add(c, 1, &[0]).is_none());
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/run-input-v1.json")).unwrap();
        let mut input: anvai_io_contracts::run_input::RunInput =
            serde_json::from_value(fixture["inputs"]["orders"].clone()).unwrap();
        input.field_ids = vec![7, 9];
        let mut scope = EvidenceScope {
            input,
            predicate: Some([1; 32]),
            inventory: [2; 32],
            visibility: [3; 32],
            conditions: [4; 32],
        };
        let record = a.finish_evidence(1, scope.clone()).unwrap();
        let facts = record.complete(1, &scope).unwrap();
        assert_eq!(facts.rows, Measure::Exact(2, Origin::Observation));
        assert_eq!(facts.projected_bytes, Measure::Absent);
        assert_eq!(facts.first.requests, Measure::Absent);
        scope.visibility[0] = 9;
        assert!(record.complete(1, &scope).is_none());
        scope.predicate = None;
        assert!(a.finish_evidence(1, scope).is_none());
        assert!(add(a, 2, &[0]).is_none());
        for bad in [&[1, 1][..], &[2, 0], &[5], &[]] {
            assert!(add(empty, 0, bad).is_none());
        }
        let null = add(empty, 0, &[2]).unwrap();
        assert_eq!((null.survivors, null.nonnull), (1, 0));
        assert!(add(
            ReaderObservation {
                sum: i64::MAX,
                ..empty
            },
            0,
            &[0]
        )
        .is_none());
    }

    #[test]
    fn survivor_weight_and_skew_change_boundaries() {
        let limits = ReadTileLimits {
            max_files: 2.try_into().unwrap(),
            target_file_bytes: 10,
        };
        let mut scan = ReaderObservation::default();
        for (weight, tiles) in [(4, 1), (6, 1), (1, 2), (11, 3), (1, 4), (1, 4), (1, 5)] {
            scan.task_bytes = weight;
            scan.close_task(limits).unwrap();
            assert_eq!(scan.tiles, tiles);
        }
        assert_eq!(scan.peak_task_bytes, 11);
    }
}
