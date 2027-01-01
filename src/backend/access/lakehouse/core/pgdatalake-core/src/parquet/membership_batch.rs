use super::{BatchSource, BatchView, LiveIndices, ParquetRows, ReadBudget, StorageError};
use crate::memory::read::BufferPermit;
use crate::shadow::membership::adaptive::reduce_checked;
use std::sync::Arc;

impl ParquetRows {
    /// A proven two-column membership producer only. The host must have
    /// resolved any visibility conditions outside the Reader first.
    /// Keep the index permit until the view and its borrowed positions die.
    pub(crate) fn next_membership_batch(
        &mut self,
        key: usize,
        value: usize,
        budget: &Arc<ReadBudget>,
        mut poll: impl FnMut() -> Result<(), StorageError>,
    ) -> Result<Option<(BatchView, BufferPermit)>, StorageError> {
        if let BatchSource::Failed(error) = &self.batches {
            return Err(error.clone());
        }
        poll().map_err(|error| self.stop_after_error(error))?;
        // The internal read set can include fields used only for deletes.
        // Only the two projected ordinals are host-visible.
        let (key, value) = match (self.column_indices.get(..self.projection_len), key, value) {
            (Some([a, b]), 0, 1) if a != b => (*a, *b),
            (Some([a, b]), 1, 0) if a != b => (*b, *a),
            _ => {
                return Err(self.stop_after_error(StorageError::Config(
                    "expected two distinct membership projection columns".into(),
                )))
            }
        };
        // The physical row count bounds the allocation before visibility.
        // A shorter live list never gives this capacity back to the reducer.
        let reserve = |count: usize| {
            count
                .checked_mul(size_of::<u32>())
                .and_then(|n| u64::try_from(n).ok())
                .and_then(|bytes| budget.claim_local(bytes))
                .ok_or_else(|| {
                    StorageError::MemoryBudgetExhausted(
                        "membership live index exceeds local credit".into(),
                    )
                })
        };
        let Some(LiveIndices { mut rows, credit }) = self.next_live_indices(reserve)? else {
            return Ok(None);
        };
        // The shared kernel checks both Arrow widths before any fallback.
        // Keep physical positions so file offsets and hidden deletes stay valid.
        if let Some(selection) = reduce_checked::<true>(
            self.current.as_ref().expect("just advanced"),
            key,
            value,
            Some(&rows),
            budget,
            &mut poll,
        )
        .map_err(|error| self.stop_after_error(error))?
        {
            // The selection is a subset. Reuse the original allocation and
            // release the funded scratch before building the typed view.
            rows.clear();
            rows.extend_from_slice(selection.indices());
        }
        poll().map_err(|error| self.stop_after_error(error))?;
        Ok(Some((self.current_view(rows)?, credit)))
    }
}

use super::{CellValue, EqDeleteMatch, RowDeletes, ScanPredicate, StorageIo};
use crate::storage::{parse_location, test_allow_local_stores};
use arrow::array::{ArrayRef, BooleanArray, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

fn fixture() -> (tempfile::TempDir, ParquetRows) {
    test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let location = parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    let key = Int32Array::from_iter_values((0..259).map(|i| i / 128));
    let ticket = Int64Array::from_iter_values(0..259);
    let value = Int64Array::from_iter_values((0..259).map(|i| match i {
        0 => -1,
        7 => 7 + (1_i64 << 32),
        _ => 7,
    }));
    let batch = RecordBatch::try_from_iter([
        ("zone", Arc::new(key) as ArrayRef),
        ("ticket", Arc::new(ticket) as ArrayRef),
        ("route", Arc::new(value) as ArrayRef),
    ])
    .unwrap();
    let file = std::fs::File::create(dir.path().join("runs.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let mut deletes = RowDeletes::default();
    deletes.positions.insert(1);
    deletes.equality.push(EqDeleteMatch {
        columns: vec!["ticket".into()],
        values: vec![CellValue::Int64(2)],
        sequence_number: 2,
    });
    let filter = ScanPredicate::Ge {
        field: "route".into(),
        value: 0.into(),
    };
    let rows = ParquetRows::open_with_deletes(
        &io,
        "runs.parquet",
        &["route", "zone"],
        deletes,
        Some(&filter),
    )
    .unwrap();
    (dir, rows)
}

#[test]
fn membership_uses_live_physical_positions_and_projected_ordinals() {
    let (_dir, mut rows) = fixture();
    let budget = ReadBudget::for_test(259 * 4 + 1024);
    let (batch, index_credit) = rows
        .next_membership_batch(1, 0, &budget, || Ok(()))
        .unwrap()
        .unwrap();
    assert_eq!((batch.start_abs, batch.rows), (0, 259));
    assert_eq!(batch.live_idx, [3, 7, 128, 256]);
    assert_eq!(batch.cols.len(), 2);
    assert_eq!(batch.cols[0].i64s()[7], 7 + (1_i64 << 32));
    assert_eq!(batch.cols[1].i32s()[128], 1);
    assert_eq!(budget.free(), 1024);
    drop(batch);
    drop(index_credit);
    assert_eq!(budget.free(), 259 * 4 + 1024);
    assert!(rows
        .next_membership_batch(1, 0, &budget, || Ok(()))
        .unwrap()
        .is_none());
}

#[test]
fn membership_refusal_keeps_all_and_only_visible_rows() {
    let (_dir, mut rows) = fixture();
    let budget = ReadBudget::for_test(259 * 4 + 1023);
    let (batch, index_credit) = rows
        .next_membership_batch(1, 0, &budget, || Ok(()))
        .unwrap()
        .unwrap();
    assert!(batch.live_idx.iter().copied().eq(3..259));
    assert_eq!(budget.free(), 1023);
    drop(batch);
    drop(index_credit);
    assert_eq!(budget.free(), 259 * 4 + 1023);
}

#[test]
fn membership_cancellation_releases_credit_and_stops_the_cursor() {
    let (_dir, mut rows) = fixture();
    let budget = ReadBudget::for_test(259 * 4 + 1024);
    let result = rows.next_membership_batch(1, 0, &budget, || {
        if budget.free() == 0 {
            return Err(StorageError::ReadInterrupted);
        }
        Ok(())
    });
    assert!(matches!(result, Err(StorageError::ReadInterrupted)));
    assert_eq!(budget.free(), 259 * 4 + 1024);
    assert!(matches!(
        rows.next_batch(),
        Err(StorageError::ReadInterrupted)
    ));
}

#[test]
fn membership_invalid_ordinals_and_unsupported_columns_stop_before_fallback() {
    let budget = ReadBudget::for_test(0);
    for (k, v) in [(0, 0), (1, 2), (usize::MAX, 0)] {
        let (_dir, mut rows) = fixture();
        assert!(matches!(
            rows.next_membership_batch(k, v, &budget, || Ok(())),
            Err(StorageError::Config(_))
        ));
        assert!(matches!(rows.next_batch(), Err(StorageError::Config(_))));
    }
    // One physical position, no remaining credit for optional selection.
    let budget = ReadBudget::for_test(4);
    let batch = RecordBatch::try_from_iter([
        ("zone", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        (
            "route",
            Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
        ),
    ])
    .unwrap();
    for projection in [vec![0], vec![0, 0], vec![0, 1], vec![0, 1, 2]] {
        let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch.clone())));
        rows.column_names = vec!["zone".into(), "route".into()];
        rows.projection_len = projection.len();
        rows.column_indices = projection;
        assert!(matches!(
            rows.next_membership_batch(0, 1, &budget, || Ok(())),
            Err(StorageError::Config(_))
        ));
        assert!(matches!(rows.next_batch(), Err(StorageError::Config(_))));
        assert_eq!(budget.free(), 4);
    }
}

#[test]
fn membership_needs_index_credit_before_visibility_or_selection() {
    let (_dir, mut rows) = fixture();
    let budget = ReadBudget::for_test(259 * 4 - 1);
    assert!(matches!(
        rows.next_membership_batch(1, 0, &budget, || Ok(())),
        Err(StorageError::MemoryBudgetExhausted(_))
    ));
    assert!(matches!(
        rows.next_batch(),
        Err(StorageError::MemoryBudgetExhausted(_))
    ));
    assert_eq!(budget.free(), 259 * 4 - 1);
}
