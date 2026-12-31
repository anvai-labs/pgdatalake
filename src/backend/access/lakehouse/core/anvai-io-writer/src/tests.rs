use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::{datatypes::DataType, record_batch::RecordBatch};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::collections::BTreeMap;
use std::io::Seek;
use std::sync::Arc;

fn source(n: usize) -> RecordBatch {
    let fields = [("id", DataType::Int64), ("label", DataType::Utf8)]
        .into_iter()
        .enumerate()
        .map(|(i, (name, ty))| {
            Field::new(name, ty, i == 1).with_metadata(std::collections::HashMap::from([(
                "PARQUET:field_id".to_owned(),
                (i + 7).to_string(),
            )]))
        })
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(Int64Array::from_iter_values(0..i64::try_from(n).unwrap())),
            Arc::new(StringArray::from_iter(
                (0..n).map(|i| (i % 3 != 0).then(|| format!("{i:04}"))),
            )),
        ],
    )
    .unwrap()
}

#[test]
fn filtered_stream_keeps_groups_across_input_boundaries() {
    let input = source(24);
    let mask = arrow::array::BooleanArray::from_iter((0..24).map(|n| Some(n >= 6)));
    let batch = arrow::compute::filter_record_batch(&input, &mask).unwrap();
    let policy = WritePolicy::resolve(r#"{"parquet_row_group_rows":5}"#, &BTreeMap::new()).unwrap();
    let mut output = vec![];
    let rows = emit_batches(
        batch.schema(),
        policy.clone(),
        (0..18).step_by(3).map(|start| Ok(batch.slice(start, 3))),
        |f| {
            output.push(f);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(rows, 18);
    assert_eq!(output.len(), 1);
    let mut file = output.pop().unwrap();
    assert_eq!(file.spool.stream_position().unwrap(), 0);
    assert_eq!(file.stats.lower_bounds[&7], 6i64.to_le_bytes());
    assert_eq!(file.stats.upper_bounds[&7], 23i64.to_le_bytes());
    assert_eq!(file.stats.null_value_counts[&8], 6);
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
    assert_eq!(
        reader
            .metadata()
            .row_groups()
            .iter()
            .map(parquet::file::metadata::RowGroupMetaData::num_rows)
            .collect::<Vec<_>>(),
        [5, 5, 5, 3]
    );
    let actual = reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(actual.columns(), batch.columns());
}

#[test]
fn spool_limit_is_checked_before_growth() {
    use std::io::Write;
    let mut spool = Spool {
        file: tempfile::tempfile().unwrap(),
        remaining: 4,
    };
    spool.write_all(b"data").unwrap();
    assert!(spool.write_all(b"x").is_err());
    assert_eq!(spool.file.metadata().unwrap().len(), 4);
}

#[test]
fn empty_input_and_drift_cannot_produce_a_tail() {
    let batch = source(4);
    let policy = WritePolicy::resolve("{}", &BTreeMap::new()).unwrap();
    let empty = batch.slice(0, 0);
    assert_eq!(
        emit_batches(
            batch.schema(),
            policy.clone(),
            [Ok(empty.clone())],
            |_| panic!()
        )
        .unwrap(),
        0
    );
    let drift = empty.project(&[1, 0]).unwrap();
    assert!(emit_batches(
        batch.schema(),
        policy.clone(),
        [Ok(batch.clone()), Ok(drift)],
        |_| panic!()
    )
    .is_err());
    assert!(emit_batches(
        batch.schema(),
        policy.clone(),
        [Ok(batch.clone()), Err("cancelled".into())],
        |_| panic!()
    )
    .is_err());
    let invalid = batch.project(&[0, 0]).unwrap();
    assert!(GroupWriter::new(invalid.schema(), policy.clone()).is_err());
    let missing = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    assert!(GroupWriter::new(Arc::new(missing), policy.clone()).is_err());
}

#[test]
fn rollover_delivers_before_eof_and_receiver_failure_stops_input() {
    let batch = source(500);
    let mut policy =
        WritePolicy::resolve(r#"{"parquet_row_group_rows":8}"#, &BTreeMap::new()).unwrap();
    policy.set_target(1);
    let mut pulls = 0;
    let mut files = 0;
    let input = (0..100).map(|_| {
        pulls += 1;
        Ok(batch.clone())
    });
    let err = emit_batches(batch.schema(), policy.clone(), input, |_| {
        files += 1;
        if files == 2 {
            Err("upload failed".into())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert_eq!(err, "upload failed");
    assert_eq!((pulls, files), (1, 2));
}

#[test]
fn presized_groups_must_still_obey_the_byte_limit() {
    let policy =
        WritePolicy::resolve(r#"{"parquet_row_group_size":1024}"#, &BTreeMap::new()).unwrap();
    let batch = source(100);
    let mut writer = GroupWriter::new(batch.schema(), policy.clone()).unwrap();
    writer.push_group(&batch.slice(0, 1)).unwrap();
    assert!(writer.push_group(&batch).is_err());
    assert!(writer.finish().is_err());
}

#[test]
fn legacy_metrics_reject_reused_ids_even_across_types() {
    let batch = source(4);
    let fields = batch
        .schema()
        .fields()
        .iter()
        .map(|f| {
            f.as_ref()
                .clone()
                .with_metadata(std::collections::HashMap::from([(
                    "PARQUET:field_id".to_owned(),
                    "7".to_owned(),
                )]))
        })
        .collect::<Vec<_>>();
    let dup =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec()).unwrap();
    assert!(GroupWriter::new(
        dup.schema(),
        WritePolicy::resolve("{}", &BTreeMap::new()).unwrap()
    )
    .is_err());
    assert!(ColumnStats::from_batch(&dup).is_err());
}

#[test]
fn transport_batches_must_not_change_page_geometry() {
    let n = 65_000;
    let schema = source(1).schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..i64::try_from(n).unwrap())),
            Arc::new(StringArray::from_iter(
                (0..n).map(|i| (i % 7 != 0).then(|| format!("{i:0130}"))),
            )),
        ],
    )
    .unwrap();
    let policy = WritePolicy::resolve("{}", &BTreeMap::new()).unwrap();
    let mut writer = GroupWriter::new(schema.clone(), policy.clone()).unwrap();
    assert!(writer.push_group(&batch).unwrap().is_none());
    let expected = writer.finish().unwrap().unwrap();
    for step in [1517, 10_000, n] {
        let input = (0..n)
            .step_by(step)
            .map(|i| Ok(batch.slice(i, (n - i).min(step))));
        let mut sizes = Vec::new();
        emit_batches(schema.clone(), policy.clone(), input, |file| {
            sizes.push(file.bytes);
            Ok(())
        })
        .unwrap();
        assert_eq!(sizes, [expected.bytes]);
    }
}

fn single_column(array: impl arrow::array::Array + 'static) -> RecordBatch {
    let field = Field::new("v", array.data_type().clone(), true).with_metadata(
        std::collections::HashMap::from([("PARQUET:field_id".to_string(), "1".to_string())]),
    );
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(array)]).unwrap()
}

#[test]
fn reject_decimal_overflow_before_parquet_can_narrow_it() {
    use arrow::array::Decimal128Array;
    let policy = WritePolicy::resolve("{}", &BTreeMap::new()).unwrap();
    let decimal = |v| {
        single_column(
            Decimal128Array::from(vec![None, Some(v)])
                .with_precision_and_scale(6, 0)
                .unwrap(),
        )
    };
    let batch = decimal(4_294_967_297_i128);
    let mut writer = GroupWriter::new(batch.schema(), policy.clone()).unwrap();
    assert!(writer.push_group(&batch).is_err());
    assert!(emit_batches(batch.schema(), policy.clone(), [Ok(batch)], |_| panic!()).is_err());
    let valid = decimal(-999_999);
    assert_eq!(
        emit_batches(valid.schema(), policy.clone(), [Ok(valid)], |_| Ok(())).unwrap(),
        2
    );
}

#[test]
fn charge_bytes_hidden_by_null_validity_before_group_assembly() {
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    let array = StringArray::new(
        OffsetBuffer::new(vec![0, 1500, 1501].into()),
        vec![b'x'; 1501].into(),
        Some(NullBuffer::from(vec![false, true])),
    );
    let batch = single_column(array);
    let policy =
        WritePolicy::resolve(r#"{"parquet_row_group_size":1024}"#, &BTreeMap::new()).unwrap();
    let mut writer = GroupWriter::new(batch.schema(), policy.clone()).unwrap();
    assert!(writer.push_group(&batch).is_err());
    emit_batches(batch.schema(), policy.clone(), [Ok(batch)], |file| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 2);
        Ok(())
    })
    .unwrap();
}

#[test]
fn direct_parquet_does_not_invent_or_relax_iceberg_ids() {
    let tagged = source(11);
    let fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ];
    let bare = Arc::new(Schema::new(fields.clone()));
    let batch = RecordBatch::try_new(bare.clone(), tagged.columns().to_vec()).unwrap();
    let policy = WritePolicy::resolve(r#"{"parquet_row_group_rows":5}"#, &BTreeMap::new()).unwrap();
    assert!(emit_batches(bare.clone(), policy.clone(), [], |_| panic!()).is_err());
    let mixed = Arc::new(Schema::new(vec![
        fields[0].clone(),
        tagged.schema().field(1).clone(),
    ]));
    assert!(emit_parquet(mixed, policy.clone(), [], |_| panic!()).is_err());
    for (input, ids) in [(batch, false), (tagged, true)] {
        let mut output = Vec::new();
        let rows = emit_parquet(
            input.schema(),
            policy.clone(),
            [Ok(input.slice(0, 3)), Ok(input.slice(3, 8))],
            |file| {
                output.push(file);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!((rows, output.len()), (11, 1));
        let mut file = output.pop().unwrap();
        assert_eq!(file.spool.stream_position().unwrap(), 0);
        assert_eq!(file.rows, 11);
        assert_eq!(file.bytes as u64, file.spool.metadata().unwrap().len());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 3);
        for (idx, field) in reader
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .enumerate()
        {
            assert_eq!(field.get_basic_info().has_id(), ids);
            if ids {
                assert_eq!(field.get_basic_info().id(), 7 + i32::try_from(idx).unwrap());
            }
        }
        let actual = reader.build().unwrap().next().unwrap().unwrap();
        assert_eq!(actual.columns(), input.columns());
    }
}

#[test]
fn standalone_set_requires_complete_distinct_acknowledgements() {
    let b = source(8);
    let mut policy = WritePolicy::resolve("{}", &BTreeMap::new()).unwrap();
    policy.group_rows = 4;
    policy.target_bytes = 1;
    let limits = DirectLimits {
        max_files: 2,
        max_file_bytes: 1 << 20,
    };
    let mut stored = Vec::new();
    let inventory = emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.clone())],
        limits,
        |i, len, src| {
            let mut buf = Vec::new();
            src.read_to_end(&mut buf).unwrap();
            assert_eq!(buf.len() as u64, len);
            stored.push(buf);
            Ok(format!("object-{i}"))
        },
    )
    .unwrap();
    assert_eq!(inventory.parts().len(), 2);
    for (i, p) in inventory.parts().iter().enumerate() {
        assert_eq!(p.rows, 4);
        assert_eq!(p.object, format!("object-{i}"));
        assert_eq!(
            p.pin.sha256.as_slice(),
            ring::digest::digest(&ring::digest::SHA256, &stored[i]).as_ref()
        );
    }
    // One part isolates a short read from duplicate identity rejection.
    let error = emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.slice(0, 4))],
        limits,
        |_, _, src| {
            src.read_exact(&mut [0]).unwrap();
            Ok("short".into())
        },
    )
    .unwrap_err();
    assert_eq!(error, "incomplete direct upload");
    let mut calls = 0;
    let mut sink = |_: usize, _: u64, r: &mut dyn std::io::Read| {
        calls += 1;
        std::io::copy(r, &mut std::io::sink()).unwrap();
        Ok("same".into())
    };
    assert!(emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.clone())],
        limits,
        &mut sink
    )
    .is_err());
    assert!(emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.slice(0, 4)), Err("late".into())],
        limits,
        &mut sink
    )
    .is_err());
    assert!(emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.clone())],
        DirectLimits {
            max_files: 1,
            ..limits
        },
        &mut sink
    )
    .is_err());
    assert!(emit_parquet_set(
        b.schema(),
        policy.clone(),
        [Ok(b.clone())],
        DirectLimits {
            max_file_bytes: 1,
            ..limits
        },
        &mut sink
    )
    .is_err());
    assert!(
        emit_parquet_set(b.schema(), policy.clone(), [], limits, &mut sink)
            .unwrap()
            .parts()
            .is_empty()
    );
    assert_eq!(calls, 4);
}
