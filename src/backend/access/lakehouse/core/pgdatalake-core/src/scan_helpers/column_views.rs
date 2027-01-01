//! The converted columns that travel with a helper's batch.
use crate::parquet::{BatchColumnView, BatchSpan, ColumnData};

/// The columns of one batch as PostgreSQL reads them. A helper converts them to
/// check the live rows, so the caller need not do it again. The C interface
/// states why it may move between threads.
pub(crate) struct ColumnViews(Vec<BatchColumnView>);

impl ColumnViews {
    /// `cols` must be the conversion of the arrays that travel with it.
    pub(crate) fn new(cols: Vec<BatchColumnView>) -> Self {
        Self(cols)
    }

    pub(crate) fn into_inner(self) -> Vec<BatchColumnView> {
        self.0
    }

    /// What it holds beyond the arrays, whose buffers `shared` recognizes.
    pub(crate) fn charge(&self, shared: impl Fn(*const u8) -> bool) -> Option<usize> {
        let mut bytes = self
            .0
            .capacity()
            .checked_mul(size_of::<BatchColumnView>())?;
        for col in &self.0 {
            let own = |buffer: &arrow::buffer::Buffer| {
                if shared(buffer.data_ptr().as_ptr()) {
                    0
                } else {
                    buffer.capacity()
                }
            };
            let spans =
                |spans: &Vec<BatchSpan>| spans.capacity().checked_mul(size_of::<BatchSpan>());
            let data = match &col.data {
                ColumnData::Bool(values) => values.capacity(),
                ColumnData::Int64(values)
                | ColumnData::TimestampUs(values)
                | ColumnData::Date32(values)
                | ColumnData::Decimal64 {
                    unscaled: values, ..
                } => own(values.inner()),
                ColumnData::Float64(values) => own(values.inner()),
                ColumnData::Int32(values) | ColumnData::Date32Days(values) => own(values.inner()),
                ColumnData::Float32(values) => own(values.inner()),
                ColumnData::Bytes16(values) => own(values),
                ColumnData::Text(held) | ColumnData::Bytes(held) => spans(held)?,
                ColumnData::Rendered { spans: held, text } => {
                    let mut own = spans(held)?
                        .checked_add(text.capacity().checked_mul(size_of::<String>())?)?;
                    for text in text {
                        own = own.checked_add(text.capacity())?;
                    }
                    own
                }
            };
            bytes = bytes.checked_add(col.nulls.capacity())?.checked_add(data)?;
        }
        Some(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::column_budget;
    use arrow::array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
        FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array, StringArray,
        Time64MicrosecondArray, TimestampMicrosecondArray,
    };
    use arrow::datatypes::DataType;
    use std::sync::Arc;

    const ROWS: usize = 100;

    /// What one column of `array` is charged beyond its slot in the vector:
    /// first when `shared` knows the buffers of the array, then when it
    /// knows none. Beside its array a column stays within what
    /// `column_budget::required` reserves for it, slot included, where that
    /// has a bound.
    fn charged(array: &ArrayRef) -> (usize, usize) {
        let live: Vec<u32> = (0..u32::try_from(array.len()).unwrap()).collect();
        let cols = crate::parquet::ParquetRows::array_columns(
            std::slice::from_ref(array),
            0..1,
            &["c".into()],
            &live,
        )
        .unwrap();
        let views = ColumnViews::new(cols);
        assert_eq!(views.0.capacity(), 1);
        let slot = size_of::<BatchColumnView>();
        let data = array.to_data();
        let of_array = |buffer: *const u8| {
            data.buffers()
                .iter()
                .any(|held| held.data_ptr().as_ptr().cast_const() == buffer)
        };
        let beside_array = views.charge(of_array).unwrap();
        match column_budget::required(std::slice::from_ref(array), 0..1) {
            Some(reserved) => assert!(
                beside_array <= reserved,
                "{}: holds {beside_array}, reserved {reserved}",
                array.data_type()
            ),
            None => assert!(matches!(array.data_type(), DataType::Time64(_))),
        }
        (beside_array - slot, views.charge(|_| false).unwrap() - slot)
    }

    fn decimal(values: Vec<Option<i128>>) -> ArrayRef {
        let values = Decimal128Array::from(values);
        Arc::new(values.with_precision_and_scale(38, 2).unwrap())
    }

    fn uuids(rows: usize) -> ArrayRef {
        let values = vec![Some([7; 16]); rows].into_iter();
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 16).unwrap())
    }

    /// Every kind pays a byte a row for its NULL flags. Beyond that it pays
    /// for the buffers of its own and for nothing it shares with the array.
    #[test]
    fn each_kind_is_charged_for_exactly_its_own_buffers() {
        let span = size_of::<BatchSpan>();
        let text = size_of::<String>();
        let ints: Vec<i64> = (0..i64::try_from(ROWS).unwrap()).collect();
        let narrow: Vec<i32> = (0..i32::try_from(ROWS).unwrap()).collect();
        // A NULL row of a decimal that renders owns no text.
        let mut beyond = vec![Some(10_i128.pow(30)); ROWS];
        beyond[ROWS / 2] = None;
        // (array, bytes a row beyond the flag, bytes a row of those that it
        // shares with the array, bytes of rendered text in all)
        let cases: [(&str, ArrayRef, usize, usize, usize); 15] = [
            (
                "bool",
                Arc::new(BooleanArray::from(vec![true; ROWS])),
                1,
                0,
                0,
            ),
            ("int64", Arc::new(Int64Array::from(ints.clone())), 8, 8, 0),
            ("date64", Arc::new(Date64Array::from(ints.clone())), 8, 8, 0),
            ("int32", Arc::new(Int32Array::from(narrow.clone())), 4, 4, 0),
            (
                "float64",
                Arc::new(Float64Array::from(vec![1.5; ROWS])),
                8,
                8,
                0,
            ),
            (
                "float32",
                Arc::new(Float32Array::from(vec![1.5; ROWS])),
                4,
                4,
                0,
            ),
            (
                "timestamp",
                Arc::new(TimestampMicrosecondArray::from(ints.clone())),
                8,
                0,
                0,
            ),
            ("date32", Arc::new(Date32Array::from(narrow)), 4, 4, 0),
            ("uuid", uuids(ROWS), 16, 16, 0),
            (
                "decimal in 64 bits",
                decimal(vec![Some(12_345); ROWS]),
                8,
                0,
                0,
            ),
            (
                "text",
                Arc::new(StringArray::from(vec!["text"; ROWS])),
                span,
                0,
                0,
            ),
            (
                "bytes",
                Arc::new(BinaryArray::from(vec![&b"\0raw"[..]; ROWS])),
                span,
                0,
                0,
            ),
            (
                "decimal beyond 64 bits",
                decimal(beyond),
                span + text,
                0,
                RENDERED_DECIMAL * (ROWS - 1),
            ),
            (
                "rendered time",
                Arc::new(Time64MicrosecondArray::from(ints)),
                span + text,
                0,
                RENDERED_TIME * ROWS,
            ),
            (
                "a slice of int64",
                Arc::new(Int64Array::from(vec![7; ROWS + 28]).slice(3, ROWS)),
                0,
                0,
                0,
            ),
        ];
        for (name, array, own, shared, rendered) in cases {
            assert_eq!(array.len(), ROWS, "{name}");
            let (beside_array, alone) = charged(&array);
            let whole = if name == "a slice of int64" {
                // The view holds the whole allocation alive, not its slice.
                (ROWS + 28) * 8
            } else {
                ROWS * own
            };
            assert_eq!(alone, ROWS + whole + rendered, "{name}");
            let kept = if name == "a slice of int64" {
                whole
            } else {
                ROWS * shared
            };
            assert_eq!(beside_array, alone - kept, "{name}");
        }
    }

    /// The capacity the renderer gave one text of the test above: 32 bytes
    /// for the 32 characters of the decimal, 16 for the 15 of the time.
    const RENDERED_DECIMAL: usize = 32;
    const RENDERED_TIME: usize = 16;

    /// A column without a row holds no buffer, so it costs its slot alone, in
    /// the charge and in the reservation.
    #[test]
    fn an_empty_column_costs_the_size_of_a_view() {
        // The size reaches PostgreSQL. A change of it moves `Lakehouse Helper
        // Queue Peak Bytes` in EXPLAIN (ANALYZE) by the difference for each
        // projected column of a queued batch, and the room under the byte
        // limit of the queue with it. State that in the change that does it.
        #[cfg(target_pointer_width = "64")]
        assert_eq!(size_of::<BatchColumnView>(), 72);
        let empty: [ArrayRef; 10] = [
            Arc::new(BooleanArray::from(Vec::<bool>::new())),
            Arc::new(Int64Array::from(Vec::<i64>::new())),
            Arc::new(Float64Array::from(Vec::<f64>::new())),
            Arc::new(TimestampMicrosecondArray::from(Vec::<i64>::new())),
            Arc::new(StringArray::from(Vec::<&str>::new())),
            Arc::new(BinaryArray::from(Vec::<&[u8]>::new())),
            Arc::new(Date32Array::from(Vec::<i32>::new())),
            Arc::new(Decimal128Array::from(Vec::<i128>::new())),
            uuids(0),
            // Rendered: the one kind here without a bound to reserve.
            Arc::new(Time64MicrosecondArray::from(Vec::<i64>::new())),
        ];
        for n in 0..=empty.len() {
            let slots = n * size_of::<BatchColumnView>();
            let cols = crate::parquet::ParquetRows::array_columns(&empty, 0..n, &[], &[]).unwrap();
            assert_eq!(ColumnViews::new(cols).charge(|_| false), Some(slots), "{n}");
            let reserved = column_budget::required(&empty, 0..n);
            assert_eq!(reserved, (n < empty.len()).then_some(slots), "{n}");
        }
    }

    #[test]
    fn a_vector_with_room_is_charged_for_every_slot() {
        let views = ColumnViews::new(Vec::with_capacity(5));
        assert_eq!(
            views.charge(|_| true),
            Some(5 * size_of::<BatchColumnView>())
        );
    }
}
