//! Conversion coverage for Arrow masks. Never infer anything about
//! unread decimal values from the bounds or a previous batch.
use super::{IcebergType, ScopedFieldMode, ScopedFields};
use arrow::array::Decimal128Array;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use parquet::schema::types::SchemaDescriptor;
use std::num::NonZeroUsize;

/// The number of distinct decimal fields required by this file binding.
/// Carries no validation result between batches.
#[derive(Clone, Copy, Debug)]
pub(super) struct DecimalCoverage(NonZeroUsize);

impl DecimalCoverage {
    /// Called after file binding has checked field IDs and Arrow types,
    /// including precision and scale. Legacy name matching cannot establish
    /// identity. The batch must contain this many distinct decimal arrays.
    pub(super) fn bind(scope: ScopedFields<'_>, file: &SchemaDescriptor) -> Option<Self> {
        if !matches!(
            scope.mode,
            ScopedFieldMode::StableFullSchema | ScopedFieldMode::Evolved
        ) || !scope.absent.is_empty()
            || file.root_schema().get_fields().iter().any(|field| {
                let info = field.get_basic_info();
                !info.has_id() || info.id() <= 0
            })
        {
            return None;
        }
        let count = scope
            .fields
            .values()
            .filter(|(_, ty)| matches!(ty, IcebergType::Decimal { .. }))
            .count();
        NonZeroUsize::new(count).map(Self)
    }

    /// The file binding admits only exact types and unique field IDs.
    /// Projection decodes each root once, even on repeated output slots.
    /// On incomplete coverage or overflow, preserve host conversion order.
    pub(super) fn permits_mask(self, batch: &RecordBatch) -> bool {
        let mut checked = 0;
        for column in batch.columns() {
            if let DataType::Decimal128(precision, _) = column.data_type() {
                let Some(values) = column.as_any().downcast_ref::<Decimal128Array>() else {
                    return false;
                };
                if values.validate_decimal_precision(*precision).is_err() {
                    return false;
                }
                checked += 1;
            }
        }
        checked == self.0.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array};
    use std::sync::Arc;

    #[test]
    fn decimal_mask_proof_is_local_to_the_exact_batch() {
        let coverage = DecimalCoverage(NonZeroUsize::new(2).unwrap());
        let decimal = |value| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![Some(10000), value, Some(-9999)])
                    .with_precision_and_scale(4, 2)
                    .unwrap()
                    .slice(1, 2),
            )
        };
        let batch = |a, b| {
            RecordBatch::try_from_iter([
                ("b", decimal(b)),
                ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
                ("a", decimal(a)),
            ])
            .unwrap()
        };
        let valid = batch(None, Some(9999));
        for bad in [10000, -10000, i128::MAX, i128::MIN] {
            assert!(coverage.permits_mask(&valid));
            for invalid in [batch(Some(bad), None), batch(None, Some(bad))] {
                assert!(!coverage.permits_mask(&invalid));
            }
        }
        assert!(!coverage.permits_mask(&valid.project(&[1, 2]).unwrap()));
    }
}
