use super::{BatchColumnView, ParquetRows, RecordBatch, StorageError};
use crate::memory::{front, read::ReadBudget};
use arrow::array::{ArrayRef, Int32Array, UInt32Array};
use std::sync::Arc;

/// What a scan helper passes in: one index slot per row from its own credit.
fn index_credit(rows: usize) -> Result<Option<front::ExecutionPermit>, StorageError> {
    if !front::enabled() {
        return Ok(None);
    }
    front::ExecutionPermit::take((rows * size_of::<u32>()) as u64).map(Some)
}

fn duplicate() -> ParquetRows {
    let batch = RecordBatch::try_from_iter([
        (
            "private",
            Arc::new(UInt32Array::from(vec![7, 9])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int32Array::from(vec![Some(4), None])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
    rows.column_names = vec!["id".into(), "id".into()];
    rows.column_indices = vec![1, 1, 0];
    rows.projection_len = 2;
    rows
}

#[test]
fn release_batch_without_invalidating_held_projection() {
    let ids = Arc::new(Int32Array::from(vec![11]));
    let key = Arc::new(UInt32Array::from(vec![7]));
    let projected = Arc::downgrade(&ids);
    let during_wait = Arc::downgrade(&key);
    let private = Arc::downgrade(&key);
    let batch =
        RecordBatch::try_from_iter([("s", ids as ArrayRef), ("key", key as ArrayRef)]).unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)).chain(
        std::iter::from_fn(move || {
            assert!(
                private.upgrade().is_none(),
                "private column still owned at decoder entry"
            );
            None
        }),
    ));
    rows.column_indices.push(1);
    let held = rows.next_batch_parts(index_credit).unwrap().unwrap();
    assert!(
        during_wait.upgrade().is_none(),
        "private array retained after projection"
    );
    assert!(rows.next_batch_parts(index_credit).unwrap().is_none());
    drop(rows);
    assert_eq!(held.data.num_columns(), 1);
    assert_eq!(projected.upgrade().unwrap().value(0), 11);
    drop(held);
    assert!(projected.upgrade().is_none());
}

#[test]
fn helper_identity_moves_the_batch_and_keeps_text_and_positions() {
    use arrow::array::StringArray;
    let batch = |values: Vec<&str>| {
        RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(values)) as ArrayRef)])
            .unwrap()
    };
    let first = batch(vec!["deleted", "été"]);
    let schema = first.schema();
    let columns = first.columns().as_ptr();
    let second = batch(vec!["next", "deleted"]);
    let mut rows = ParquetRows::from_test_batches([Ok(first), Ok(second)].into_iter());
    rows.deletes.positions.extend([0, 3]);
    let held = rows.next_batch_parts(index_credit).unwrap().unwrap();
    let next = rows.next_batch_parts(index_credit).unwrap().unwrap();
    assert!(rows.next_batch_parts(index_credit).unwrap().is_none());
    drop(rows);

    assert_eq!((held.start_abs, held.live_idx), (0, vec![1]));
    assert_eq!((next.start_abs, next.live_idx), (2, vec![0]));
    let text = held
        .data
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(1);
    let span = held.cols.as_ref().unwrap()[0].spans()[1];
    assert_eq!(text, "été");
    assert_eq!((span.ptr, span.len), (text.as_ptr(), text.len() as u64));
    assert!(
        Arc::ptr_eq(&schema, &held.data.schema()),
        "identity rebuilt the schema"
    );
    assert_eq!(
        columns,
        held.data.columns().as_ptr(),
        "identity rebuilt the column vector"
    );
}

#[test]
fn helper_identity_preserves_zero_column_rows() {
    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatchOptions;

    let schema = Arc::new(Schema::empty());
    let batch = RecordBatch::try_new_with_options(
        schema.clone(),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(2)),
    )
    .unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
    rows.column_names.clear();
    rows.column_indices.clear();
    rows.projection_len = 0;
    rows.deletes.positions.insert(1);
    let parts = rows.next_batch_parts(index_credit).unwrap().unwrap();
    assert_eq!(parts.live_idx, [0]);
    assert_eq!((parts.data.num_rows(), parts.data.num_columns()), (2, 0));
    assert!(
        Arc::ptr_eq(&schema, &parts.data.schema()),
        "empty identity rebuilt the schema"
    );
}

#[test]
fn helper_identity_keeps_the_augmented_schema_private() {
    let mut rows = numeric_defaults(false);
    rows.column_indices.truncate(1);
    rows.column_names.truncate(1);
    rows.projection_len = 1;
    let schema = rows.null_schema.as_ref().unwrap();
    let augmented = Arc::downgrade(schema);
    let field = Arc::downgrade(&schema.fields()[0]);
    let held = rows.next_batch_parts(index_credit).unwrap().unwrap();
    drop(rows);
    assert!(augmented.upgrade().is_none());
    assert!(Arc::ptr_eq(
        &field.upgrade().unwrap(),
        &held.data.schema().fields()[0]
    ));
    assert_eq!(
        super::cell_from_arrow(held.data.column(0), 1),
        Ok(super::CellValue::Int64(-7))
    );
}

#[test]
fn the_callers_reservation_covers_every_row_and_travels_with_the_index() {
    let mut rows = duplicate();
    rows.deletes.positions.insert(0);
    // Asked for the physical rows, not only for the one that is left.
    let parts = rows
        .next_batch_parts(|n| Ok(("credit", n)))
        .unwrap()
        .unwrap();
    assert_eq!(parts.index_credit, ("credit", 2));
    assert_eq!((parts.start_abs, parts.live_idx), (0, vec![1]));

    // A refusal is the caller's own error, and the cursor does not go on.
    let mut refused = duplicate();
    let steps: [fn(usize) -> Result<(), StorageError>; 2] = [
        |_| Err(StorageError::MemoryBudgetExhausted("no slots".into())),
        |_| Ok(()),
    ];
    for reserve in steps {
        assert!(matches!(
            refused.next_batch_parts(reserve),
            Err(StorageError::MemoryBudgetExhausted(message)) if message == "no slots"
        ));
    }
}

#[test]
fn helper_views_need_credit_for_each_occurrence_before_conversion() {
    // The live index, then two slots and the NULL flags of two rows for each. The
    // values are the array's own.
    let bytes = 8 + 2 * (size_of::<BatchColumnView>() + 2);
    for exact in [false, true] {
        std::thread::spawn(move || {
            let available = bytes as u64 - u64::from(!exact);
            let credit = ReadBudget::for_test(available);
            front::install_helper(Some(credit.clone()));
            let mut rows = duplicate();
            let result = rows.next_batch_parts(index_credit);
            if exact {
                let out = result.unwrap().unwrap();
                assert_eq!(out.data.num_columns(), 2);
                assert_eq!(out.live_idx, [0, 1]);
            } else {
                assert!(
                    matches!(result, Err(StorageError::MemoryBudgetExhausted(_))),
                    "worker returned a batch without funding both column views"
                );
                assert!(matches!(
                    rows.next_batch_parts(index_credit),
                    Err(StorageError::MemoryBudgetExhausted(_))
                ));
            }
            assert_eq!(credit.free(), available);
        })
        .join()
        .unwrap();
    }
}

#[test]
fn helper_views_check_physical_text_before_conversion_and_refund_on_error() {
    use super::BatchSpan;
    use arrow::array::StringArray;
    let batch = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringArray::from(vec!["é", "a\0b"])) as ArrayRef,
    )])
    .unwrap();
    let bytes = 8 + size_of::<BatchColumnView>() + 2 * (1 + size_of::<BatchSpan>());
    std::thread::spawn(move || {
        let credit = ReadBudget::for_test(bytes as u64);
        front::install_helper(Some(credit.clone()));
        let cursor = || {
            let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch.clone())));
            rows.deletes.positions.insert(1);
            rows
        };

        // Even a deleted row must be accounted for if the view is built.
        let competing = front::ExecutionPermit::take(1).unwrap();
        let mut short = cursor();
        assert!(matches!(
            short.next_batch_parts(index_credit),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        drop(competing);
        assert_eq!(credit.free(), bytes as u64);
        assert!(matches!(
            short.next_batch_parts(index_credit),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));

        // The bad text sits in the deleted row, which nobody reads.
        let view = cursor().next_batch().unwrap().unwrap();
        assert_eq!(view.live_idx, [0]);
        assert!(cursor().next_batch_parts(index_credit).unwrap().is_some());

        // In a live row it is an error, the same for both readers.
        let cursor = || {
            let mut rows = cursor();
            rows.deletes.positions.clear();
            rows
        };
        let serial = cursor().next_batch().unwrap_err();
        let mut funded = cursor();
        let Err(StorageError::Decode(message)) = funded.next_batch_parts(index_credit) else {
            panic!("expected the same conversion failure as serial");
        };
        assert!(message.contains("interior NUL"));
        assert!(matches!(serial, StorageError::Decode(text) if text == message));
        assert_eq!(credit.free(), bytes as u64);

        // A completely deleted batch never starts conversion.
        let all = front::ExecutionPermit::take(bytes as u64 - 8).unwrap();
        let mut deleted = cursor();
        deleted.deletes.positions.extend([0, 1]);
        assert!(deleted.next_batch_parts(index_credit).unwrap().is_none());
        drop(all);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_views_skip_private_keys_and_filter_with_no_extra_credit() {
    use crate::scan::ScanPredicate;
    std::thread::spawn(|| {
        let bytes = 8 + 2 * (size_of::<BatchColumnView>() + 2);
        let credit = ReadBudget::for_test(bytes as u64);
        front::install_helper(Some(credit.clone()));
        let mut rows = duplicate();
        rows.row_filter = Some(super::RowFilter::compile(
            &ScanPredicate::Eq { field: "id".into(), value: 9.into() },
            &["id", "id"],
        ));
        let out = rows.next_batch_parts(index_credit).unwrap().unwrap();
        // 4 fails the predicate. The null is left for the SQL recheck.
        assert_eq!(out.live_idx, [1]);
        assert_eq!(credit.free(), bytes as u64 - 8);
        drop(out);
        assert_eq!(credit.free(), bytes as u64);

        let _held = front::ExecutionPermit::take(bytes as u64 - 8).unwrap();
        let mut count = duplicate();
        count.projection_len = 0;
        let batch = count.next_batch_parts(index_credit).unwrap().unwrap();
        assert_eq!(batch.data.num_columns(), 0);
        assert_eq!(batch.live_idx, [0, 1]);
        assert_eq!(credit.free(), 0);
        drop(batch);
        let mut unknown = duplicate();
        unknown.column_indices[0] = 0;
        assert!(matches!(unknown.next_batch_parts(index_credit), Err(StorageError::MemoryBudgetExhausted(message)) if message.contains("unknown")));
    }).join().unwrap();
}

#[test]
fn helper_live_index_requires_credit_before_zero_column_output() {
    for bytes in [7, 8] {
        std::thread::spawn(move || {
            let credit = ReadBudget::for_test(bytes);
            front::install_helper(Some(credit.clone()));
            let mut rows = duplicate();
            rows.projection_len = 0;
            rows.deletes.positions.insert(0);
            let result = rows.next_batch_parts(index_credit);
            if bytes < 8 {
                assert!(
                    matches!(result, Err(StorageError::MemoryBudgetExhausted(_))),
                    "worker allocated a two-row live index with only seven bytes"
                );
            } else {
                let pending = result.unwrap().unwrap();
                assert_eq!(pending.live_idx, [1]);
                assert_eq!(credit.free(), 0);
                drop(pending);
                assert_eq!(credit.free(), bytes);
            }
        })
        .join()
        .unwrap();
    }
}

fn numeric_defaults(private_key: bool) -> ParquetRows {
    projected_default(
        super::Absence::Default(
            arrow::datatypes::DataType::Int64,
            super::CellValue::Int64(-7),
        ),
        private_key,
    )
}

fn projected_default(default: super::Absence, private_key: bool) -> ParquetRows {
    use super::{Absence, CellValue, EqDeleteMatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatchOptions;

    // Isolate augmentation from file and decoder budgets. The projection
    // repeats a single missing name and the optional delete key stays private.
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(2)),
    )
    .unwrap();
    let mut rows = ParquetRows::from_test_batches(std::iter::once(Ok(batch)));
    rows.column_names = vec!["x".into(), "x".into()];
    rows.column_indices = vec![0, 0];
    rows.projection_len = 2;
    let mut fields = vec![Field::new("x", default.data_type().clone(), true)];
    rows.absent_as = vec![default];
    if private_key {
        fields.push(Field::new("key", DataType::Int32, true));
        rows.absent_as
            .push(Absence::Default(DataType::Int32, CellValue::Int64(8)));
        rows.deletes.equality.push(EqDeleteMatch {
            columns: vec!["key".into()],
            values: vec![CellValue::Int64(8)],
            sequence_number: 1,
        });
        rows.eq_col_indices.push(super::equality::Layout {
            end: 1,
            indices: Box::new([1]),
        });
    }
    rows.null_columns = fields.len();
    rows.null_schema = Some(Arc::new(Schema::new(fields)));
    rows
}

#[test]
fn helper_numeric_default_follows_the_last_duplicate_slice() {
    std::thread::spawn(|| {
        let credit = ReadBudget::for_test(16);
        front::install_helper(Some(credit.clone()));
        let held = front::ExecutionPermit::take(1).unwrap();
        let mut short = numeric_defaults(false);
        assert!(
            matches!(
                short.next_batch(),
                Err(StorageError::MemoryBudgetExhausted(_))
            ),
            "two Int64 defaults cannot fit in 15 bytes"
        );
        drop(held);
        assert_eq!(credit.free(), 16);
        assert!(matches!(
            short.next_batch(),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));

        let mut rows = numeric_defaults(false);
        let view = rows.next_batch().unwrap().unwrap();
        assert_eq!(credit.free(), 0);
        assert_eq!(view.cols[0].i64s().as_ptr(), view.cols[1].i64s().as_ptr());
        let crate::parquet::ColumnData::Int64(shared) = &view.cols[1].data else {
            panic!("64-bit integers");
        };
        let tail = shared.slice(1, 1);
        drop(view);
        assert!(rows.next_batch().unwrap().is_none());
        drop(rows);
        assert_eq!(tail.as_ref(), &[-7]);
        assert_eq!(credit.free(), 0);
        drop(tail);
        assert_eq!(credit.free(), 16);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_numeric_default_funds_private_delete_keys_and_refunds_partial_batches() {
    std::thread::spawn(|| {
        let credit = ReadBudget::for_test(24);
        front::install_helper(Some(credit.clone()));
        let held = front::ExecutionPermit::take(1).unwrap();
        assert!(
            matches!(
                numeric_defaults(true).next_batch(),
                Err(StorageError::MemoryBudgetExhausted(_))
            ),
            "the private Int32 column needs another 8 bytes before deletes"
        );
        assert_eq!(credit.free(), 23);
        drop(held);
        assert!(numeric_defaults(true).next_batch().unwrap().is_none());
        assert_eq!(credit.free(), 24);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_numeric_default_funds_float_widths_and_checks_layout() {
    use super::{Absence, CellValue};
    use arrow::datatypes::DataType;

    std::thread::spawn(|| {
        let credit = ReadBudget::for_test(16);
        front::install_helper(Some(credit.clone()));
        for (ty, bytes) in [(DataType::Float32, 8), (DataType::Float64, 16)] {
            let default = Absence::Default(ty, CellValue::Float64(0.25));
            assert!(matches!(
                default.column(usize::MAX),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
            assert!(default.column(0).unwrap().is_empty());
            let array = default.column(2).unwrap();
            assert_eq!(credit.free(), 16 - bytes);
            assert_eq!(
                super::cell_from_arrow(&array, 1),
                Ok(CellValue::Float64(0.25))
            );
            assert!(array.nulls().is_none());
            drop(array);
            assert_eq!(credit.free(), 16);
        }
    })
    .join()
    .unwrap();
}

#[test]
fn helper_numeric_default_outlives_the_worker() {
    // Simultaneously fund one default, the live index, two temporary
    // view descriptors and two null flags per view.
    let total = (16 + 8 + 2 * (size_of::<BatchColumnView>() + 2)) as u64;
    let credit = ReadBudget::for_test(total);
    let local = credit.clone();
    let slice = std::thread::spawn(move || {
        front::install_helper(Some(local.clone()));
        let batch = numeric_defaults(false)
            .next_batch_parts(index_credit)
            .unwrap()
            .unwrap();
        assert_eq!(local.free(), total - 24);
        assert!(Arc::ptr_eq(batch.data.column(0), batch.data.column(1)));
        batch.data.column(1).slice(1, 1)
    })
    .join()
    .unwrap();
    assert_eq!(credit.free(), total - 16);
    assert_eq!(
        super::cell_from_arrow(&slice, 0),
        Ok(super::CellValue::Int64(-7))
    );
    drop(slice);
    assert_eq!(credit.free(), total);
}

#[test]
fn helper_literal_boolean_bitmap_counts_partial_bytes() {
    use super::{Absence, CellValue};
    use arrow::array::BooleanArray;
    use arrow::datatypes::DataType;

    std::thread::spawn(|| {
        let credit = ReadBudget::for_test(2);
        front::install_helper(Some(credit.clone()));
        for value in [true, false] {
            let default = Absence::Default(DataType::Boolean, CellValue::Bool(value));
            let held = front::ExecutionPermit::take(1).unwrap();
            assert!(
                matches!(
                    default.column(9),
                    Err(StorageError::MemoryBudgetExhausted(_))
                ),
                "nine Boolean values need two bytes"
            );
            drop(held);
            for (rows, bytes) in [(0, 0), (1, 1), (8, 1), (9, 2), (16, 2)] {
                let array = default.column(rows).unwrap();
                assert_eq!(credit.free(), 2 - bytes);
                assert!(array.nulls().is_none());
                let flags = array.as_any().downcast_ref::<BooleanArray>().unwrap();
                assert_eq!(flags.len(), rows);
                assert!(flags.iter().all(|b| b == Some(value)));
                assert_eq!(flags.values().values().len() as u64, bytes);
                if rows == 9 {
                    assert_eq!(
                        flags.values().values(),
                        if value { &[255, 1] } else { &[0, 0] }
                    );
                }
            }
            assert_eq!(credit.free(), 2);
        }
    })
    .join()
    .unwrap();
}

#[test]
fn helper_literal_utf8_funds_offsets_and_values_through_either_last_buffer() {
    use super::{Absence, CellValue};
    use arrow::array::StringArray;
    use arrow::datatypes::DataType;

    std::thread::spawn(|| {
        let credit = ReadBudget::for_test(22);
        front::install_helper(Some(credit.clone()));
        let text = Absence::Default(DataType::Utf8, CellValue::Str("été".into()));
        let held = front::ExecutionPermit::take(1).unwrap();
        assert!(
            matches!(text.column(2), Err(StorageError::MemoryBudgetExhausted(_))),
            "three offsets and ten UTF-8 bytes cannot fit in 21 bytes"
        );
        drop(held);
        for last in 0..2 {
            let array = text.column(2).unwrap();
            assert!(array.nulls().is_none());
            let strings = array.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(strings.value_offsets(), &[0, 5, 10]);
            assert_eq!(strings.value_data(), "étéété".as_bytes());
            let buffer = array.to_data().buffers()[last].clone();
            drop(array);
            assert_eq!(credit.free(), 0);
            drop(buffer);
            assert_eq!(credit.free(), 22);
        }

        assert!(matches!(
            text.column(i32::MAX as usize),
            Err(StorageError::Decode(_))
        ));
        let empty = Absence::Default(DataType::Utf8, CellValue::Str(String::new()));
        for rows in [usize::MAX, isize::MAX as usize / 4] {
            assert!(matches!(
                empty.column(rows),
                Err(StorageError::MemoryBudgetExhausted(_))
            ));
        }
        for rows in [0, 2] {
            let array = empty.column(rows).unwrap();
            assert_eq!(credit.free(), 22 - (rows as u64 + 1) * 4);
            let strings = array.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(strings.value_offsets(), vec![0; rows + 1]);
            assert_eq!(strings.value_data(), b"");
        }
        assert_eq!(credit.free(), 22);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_literal_duplicates_hold_one_default_through_a_worker_slice() {
    use super::{Absence, BatchSpan, CellValue};
    use arrow::datatypes::DataType;
    for (ty, value, storage, per_value) in [
        (DataType::Boolean, CellValue::Bool(true), 1, 1),
        (
            DataType::Utf8,
            CellValue::Str("été".into()),
            22,
            size_of::<String>() + size_of::<BatchSpan>() + 5,
        ),
    ] {
        // Both views need their own flags and conversions. The underlying
        // two-row array and the live index are each funded just once.
        let total = storage + 8 + 2 * (size_of::<BatchColumnView>() + 2 + 2 * per_value) as u64;
        let credit = ReadBudget::for_test(total);
        let local = credit.clone();
        let default = Absence::Default(ty, value.clone());
        let slice = std::thread::spawn(move || {
            front::install_helper(Some(local.clone()));
            let batch = projected_default(default, false)
                .next_batch_parts(index_credit)
                .unwrap()
                .unwrap();
            assert_eq!(local.free(), total - storage - 8);
            assert!(Arc::ptr_eq(batch.data.column(0), batch.data.column(1)));
            batch.data.column(1).slice(1, 1)
        })
        .join()
        .unwrap();
        assert_eq!(credit.free(), total - storage);
        assert_eq!(super::cell_from_arrow(&slice, 0), Ok(value));
        drop(slice);
        assert_eq!(credit.free(), total);
    }
}

#[test]
fn helper_typed_null_charges_every_arrow_buffer() {
    use super::Absence;
    use arrow::datatypes::{DataType, TimeUnit};

    // Compare against the ordinary builder, including empty offset arrays.
    for (ty, rows, required) in [
        (DataType::Int32, 2, 9),
        (DataType::Int64, 2, 17),
        (DataType::Float32, 2, 9),
        (DataType::Float64, 2, 17),
        (DataType::Date32, 2, 9),
        (DataType::Time32(TimeUnit::Second), 2, 9),
        (DataType::Time64(TimeUnit::Microsecond), 2, 17),
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            2,
            17,
        ),
        (DataType::Decimal128(30, 2), 2, 33),
        (DataType::FixedSizeBinary(16), 2, 33),
        (DataType::Boolean, 9, 4),
        (DataType::Utf8, 2, 13),
        (DataType::LargeUtf8, 2, 25),
        (DataType::Binary, 2, 13),
        (DataType::LargeBinary, 2, 25),
        (DataType::BinaryView, 2, 33),
        (DataType::Utf8View, 2, 33),
        (DataType::Int64, 0, 0),
        (DataType::Boolean, 0, 0),
        (DataType::Utf8, 0, 4),
        (DataType::LargeBinary, 0, 8),
    ] {
        let field = Absence::Null(ty.clone());
        let expected = field.column(rows).unwrap().to_data();
        std::thread::spawn(move || {
            let credit = ReadBudget::for_test(required);
            front::install_helper(Some(credit.clone()));
            if required != 0 {
                let held = front::ExecutionPermit::take(1).unwrap();
                assert!(
                    matches!(
                        field.column(rows),
                        Err(StorageError::MemoryBudgetExhausted(_))
                    ),
                    "{ty} needs all {required} bytes, including validity and offsets"
                );
                drop(held);
            }
            for retain_validity in [true, false] {
                let array = field.column(rows).unwrap();
                assert_eq!(credit.free(), 0);
                assert_eq!(array.null_count(), rows);
                let data = array.to_data();
                assert_eq!(data.data_type(), &ty);
                assert_eq!(data.buffers(), expected.buffers());
                let last = if retain_validity && rows != 0 {
                    data.nulls().unwrap().buffer().clone()
                } else {
                    data.buffers()[0].clone()
                };
                drop(data);
                drop(array);
                assert_eq!(credit.free(), 0);
                drop(last);
                assert_eq!(credit.free(), required);
            }
        })
        .join()
        .unwrap();
    }
}

#[test]
fn helper_typed_null_survives_duplicate_projection_and_worker_exit() {
    use super::Absence;
    use arrow::datatypes::DataType;

    // Two Int64 rows, one validity byte, an index and two temporary views.
    let total = 17 + 8 + 2 * (size_of::<BatchColumnView>() + 2) as u64;
    let credit = ReadBudget::for_test(total);
    let local = credit.clone();
    let slice = std::thread::spawn(move || {
        front::install_helper(Some(local.clone()));
        let batch = projected_default(Absence::Null(DataType::Int64), false)
            .next_batch_parts(index_credit)
            .unwrap()
            .unwrap();
        assert_eq!(local.free(), total - 25);
        assert!(Arc::ptr_eq(batch.data.column(0), batch.data.column(1)));
        batch.data.column(1).slice(1, 1)
    })
    .join()
    .unwrap();
    assert_eq!(credit.free(), total - 17);
    assert!(slice.is_null(0));
    drop(slice);
    assert_eq!(credit.free(), total);
}

#[test]
fn helper_typed_null_rejects_unrepresentable_layouts_before_allocation() {
    use super::Absence;
    use arrow::datatypes::{DataType, Field};

    let nested = Absence::Null(DataType::List(Arc::new(Field::new(
        "item",
        DataType::Int64,
        true,
    ))));
    assert_eq!(nested.column(2).unwrap().null_count(), 2);
    std::thread::spawn(move || {
        let credit = ReadBudget::for_test(64);
        front::install_helper(Some(credit.clone()));
        let invalid = DataType::Time64(arrow::datatypes::TimeUnit::Second);
        assert!(matches!(
            Absence::Null(invalid).column(1),
            Err(StorageError::Decode(_))
        ));
        assert_eq!(Absence::Null(DataType::Null).column(2).unwrap().len(), 2);
        for (field, rows) in [
            (Absence::Null(DataType::Binary), usize::MAX),
            (Absence::Null(DataType::LargeUtf8), usize::MAX / 8),
            (Absence::Null(DataType::Int64), usize::MAX / 8),
            (Absence::Null(DataType::Decimal128(20, 2)), usize::MAX / 8),
            (Absence::Null(DataType::FixedSizeBinary(-1)), 1),
            (nested, 2),
        ] {
            assert!(matches!(
                field.column(rows),
                Err(StorageError::MemoryBudgetExhausted(reason)) if reason == "invalid helper null layout"
            ));
        }
        assert_eq!(credit.free(), 64);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_typed_null_funds_private_equality_keys_before_deletes() {
    use super::{Absence, CellValue};
    use arrow::datatypes::DataType;
    std::thread::spawn(|| {
        let open = || {
            let mut rows = projected_default(Absence::Null(DataType::Int64), true);
            rows.absent_as[1] = Absence::Null(DataType::Int32);
            rows.deletes.equality[0].values[0] = CellValue::Null;
            rows
        };
        let credit = ReadBudget::for_test(17 + 9);
        front::install_helper(Some(credit.clone()));
        let held = front::ExecutionPermit::take(1).unwrap();
        let mut short = open();
        assert!(matches!(
            short.next_batch(),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        drop(held);
        assert_eq!(credit.free(), 26);
        assert!(matches!(
            short.next_batch(),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        assert!(open().next_batch().unwrap().is_none());
        assert_eq!(credit.free(), 26);
    })
    .join()
    .unwrap();
}
