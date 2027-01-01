use super::*;
use crate::storage::ReadCancellation;
use arrow::array::{Array, Int64Array, StringArray};

fn sample() -> (Vec<u8>, DirectFilePin) {
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..2100)) as ArrayRef,
        ),
        (
            "label",
            Arc::new(StringArray::from_iter(
                (0..2100).map(|i| (i % 2 == 0).then(|| i.to_string())),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let pin = DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    (bytes, pin)
}

#[test]
fn direct_parquet_checks_pin_and_projection_before_delivery() {
    let (bytes, pin) = sample();
    let open = |b, p, columns: &[&str]| {
        DirectParquet::open(
            b,
            p,
            columns,
            DecodeBatchRows::default(),
            ReadCancellation::default(),
        )
    };
    let mut changed = bytes.clone();
    changed[5] ^= 1;
    assert!(matches!(
        open(changed, pin, &[]),
        Err(StorageError::Precondition(_))
    ));
    assert!(matches!(
        open(
            bytes.clone(),
            DirectFilePin {
                length: pin.length + 1,
                ..pin
            },
            &[]
        ),
        Err(StorageError::Precondition(_))
    ));
    for cols in [vec!["bad"], vec!["id", "id"]] {
        assert!(open(bytes.clone(), pin, &cols).is_err());
    }
    let mut reader = open(bytes, pin, &["label", "id"]).unwrap();
    assert_eq!(reader.schema().field(0).name(), "label");
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1024);
    assert!(batch.column(0).is_null(1));
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(1),
        1
    );
    assert_eq!(reader.map(|b| b.unwrap().num_rows()).sum::<usize>(), 1076);
}

#[test]
fn direct_parquet_cancellation_is_terminal() {
    let (bytes, pin) = sample();
    let token = ReadCancellation::default();
    let mut reader = DirectParquet::open(
        bytes.clone(),
        pin,
        &["id"],
        DecodeBatchRows::new(2048).unwrap(),
        token.clone(),
    )
    .unwrap();
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 2048);
    token.cancel();
    assert!(matches!(
        reader.next(),
        Some(Err(StorageError::ReadInterrupted))
    ));
    assert!(reader.next().is_none());
    assert!(matches!(
        DirectParquet::open(bytes, pin, &[], DecodeBatchRows::default(), token),
        Err(StorageError::ReadInterrupted)
    ));
}

#[test]
fn direct_parquet_does_not_inherit_a_table_delete_mask() {
    let (bytes, pin) = sample();
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.parquet"), &bytes).unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    let mut deletes = RowDeletes::default();
    deletes.positions.insert(0);
    let mut table =
        ParquetRows::open_with_deletes(&io, "data.parquet", &["id"], deletes, None).unwrap();
    assert!(table.advance().unwrap());
    assert!(matches!(table.value(0), CellValue::Int64(1)));
    let mut direct = DirectParquet::open(
        bytes,
        pin,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    )
    .unwrap();
    let raw = direct.next().unwrap().unwrap();
    assert_eq!(raw.num_columns(), 2);
    assert_eq!(
        raw.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
}

// A legal offset in a different file can also point to real local bytes.
// Treating it as local would silently duplicate the first physical group.
fn external_group() -> (Vec<u8>, DirectFilePin) {
    use parquet::file::metadata::{FileMetaData, ParquetMetaDataWriter};
    let (mut bytes, _) = sample();
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&bytes)).unwrap();
    let local = builder.metadata().row_group(0).clone();
    let mut external = local.clone();
    for col in external.columns_mut() {
        *col = col
            .clone()
            .into_builder()
            .set_file_path("other.parquet".into())
            .build()
            .unwrap();
    }
    let file = FileMetaData::new(
        1,
        2 * local.num_rows(),
        None,
        None,
        local.schema_descr_ptr(),
        None,
    );
    let metadata = ParquetMetaData::new(file, vec![local, external]);
    // Keep the data pages and replace the footer.
    let end = bytes.len() - 8;
    let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap());
    bytes.truncate(end - len as usize);
    ParquetMetaDataWriter::new(&mut bytes, &metadata)
        .finish()
        .unwrap();
    let pin = DirectFilePin {
        length: bytes.len() as u64,
        sha256: crate::catalog::digest::sha256(&bytes),
    };
    (bytes, pin)
}

#[test]
fn direct_parquet_rejects_external_offsets_before_delivery() {
    let (bytes, pin) = external_group();
    let direct = DirectParquet::open(
        bytes,
        pin,
        &["id"],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    );
    assert!(
        matches!(direct,Err(StorageError::Decode(message)) if message.contains("external column"))
    );
}

#[test]
fn table_file_rejects_external_offsets_on_ranged_and_eager_reads() {
    let (bytes, _) = external_group();
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.parquet"), bytes).unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    for result in [
        ParquetRows::open(&io, "data.parquet", &["id"]),
        ParquetRows::open_all(&io, "data.parquet"),
    ] {
        assert!(
            matches!(result,Err(StorageError::Decode(message)) if message.contains("external column"))
        );
    }
}

fn part(name: &str, pin: DirectFilePin) -> DirectPart {
    DirectPart {
        object: name.into(),
        pin,
        rows: 2100,
    }
}

#[test]
fn direct_set_holds_membership_and_rechecks_each_open() {
    let (bytes, pin) = sample();
    let schema = DirectParquet::open(
        bytes.clone(),
        pin,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    )
    .unwrap()
    .schema()
    .clone();
    let schema = Arc::new(
        schema
            .as_ref()
            .clone()
            .with_metadata(std::collections::HashMap::from([(
                "source".into(),
                "table".into(),
            )])),
    );
    let limits = DirectLimits {
        max_files: 2,
        max_file_bytes: pin.length,
    };
    let generation = |a, b| DirectInventory::new(vec![part(a, pin), part(b, pin)], limits).unwrap();
    let mut published = Arc::new(generation("b", "a"));
    let held = published.clone();
    let mut calls = Vec::new();
    let mut scan = DirectSetReader::open(
        &held,
        &schema,
        &["label", "id"],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |p| {
            calls.push(p.object.clone());
            Ok(bytes.clone())
        },
    )
    .unwrap();
    published = Arc::new(generation("c", "d"));
    let projected = scan.schema().clone();
    assert_eq!(projected.metadata()["source"], "table");
    let first = scan.next().unwrap().unwrap();
    assert_eq!(first.schema(), projected);
    assert_eq!(first.schema().field(0).name(), "label");
    assert_eq!(
        first.num_rows()
            + scan
                .map(|b| {
                    let b = b.unwrap();
                    assert_eq!(b.schema(), projected);
                    b.num_rows()
                })
                .sum::<usize>(),
        4200
    );
    assert_eq!(calls, ["b", "a"]);
    let mut calls = 0;
    let mut scan = DirectSetReader::open(
        &published,
        &schema,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |p| {
            calls += 1;
            let mut data = bytes.clone();
            assert_eq!(p.object, "c");
            data[5] ^= 1;
            Ok(data)
        },
    )
    .unwrap();
    assert!(matches!(
        scan.next(),
        Some(Err(StorageError::Precondition(_)))
    ));
    assert!(scan.next().is_none());
    assert_eq!(calls, 1);
}

#[test]
fn direct_set_checks_unprojected_schema_footer_and_grant() {
    let (bytes, pin) = sample();
    let schema = DirectParquet::open(
        bytes.clone(),
        pin,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
    )
    .unwrap()
    .schema()
    .clone();
    let limits = DirectLimits {
        max_files: 2,
        max_file_bytes: pin.length,
    };
    let mut bad = part("a", pin);
    bad.rows += 1;
    for (expected, member) in [
        (Arc::new(schema.project(&[0]).unwrap()), part("a", pin)),
        (schema.clone(), bad),
    ] {
        let inv = DirectInventory::new(vec![member], limits).unwrap();
        let mut scan = DirectSetReader::open(
            &inv,
            &expected,
            &["id"],
            DecodeBatchRows::default(),
            ReadCancellation::default(),
            |_| Ok(bytes.clone()),
        )
        .unwrap();
        assert!(matches!(
            scan.next(),
            Some(Err(StorageError::Precondition(_)))
        ));
        assert!(scan.next().is_none());
    }
    let inv = DirectInventory::new(vec![part("ok", pin), part("denied", pin)], limits).unwrap();
    let mut scan = DirectSetReader::open(
        &inv,
        &schema,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |p| {
            if p.object == "denied" {
                return Err(StorageError::ReadDenied("revoked".into()));
            }
            Ok(bytes.clone())
        },
    )
    .unwrap();
    let mut seen = 0;
    loop {
        match scan.next().expect("expected revocation") {
            Ok(b) => seen += b.num_rows(),
            Err(StorageError::ReadDenied(_)) => break,
            Err(e) => panic!("unexpected error {e}"),
        }
    }
    assert_eq!(seen, 2100);
    assert!(scan.next().is_none());
    let cancel = ReadCancellation::default();
    let mut scan = DirectSetReader::open(
        &inv,
        &schema,
        &[],
        DecodeBatchRows::default(),
        cancel.clone(),
        |_| panic!("load after cancel"),
    )
    .unwrap();
    cancel.cancel();
    assert!(scan.next().unwrap().is_err());
    assert!(scan.next().is_none());
    let empty = DirectInventory::new(vec![], limits).unwrap();
    let mut scan = DirectSetReader::open(
        &empty,
        &schema,
        &["label"],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |_| panic!("empty load"),
    )
    .unwrap();
    assert_eq!(scan.schema().field(0).name(), "label");
    assert!(scan.next().is_none());
    assert!(DirectSetReader::open(
        &empty,
        &schema,
        &["unknown"],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |_| panic!()
    )
    .is_err());
}

#[cfg(feature = "host-integration")]
#[test]
fn export_visible_batches_excludes_position_deletes() {
    use anvai_io_writer::{emit_parquet_set, WritePolicy};
    let (bytes, _) = sample();
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("data.parquet"), bytes).unwrap();
    let location =
        crate::storage::parse_location(&format!("file://{}", dir.path().display())).unwrap();
    let io = StorageIo::open(&location, None).unwrap();
    let mut deletes = RowDeletes::default();
    deletes.positions.extend([0, 1024, 2099]);
    let mut table =
        ParquetRows::open_with_deletes(&io, "data.parquet", &["id"], deletes, None).unwrap();
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
    ]));
    let visible = std::iter::from_fn(|| {
        table
            .next_visible_batch(&schema)
            .transpose()
            .map(|r| r.map_err(|e| e.to_string()))
    });
    let mut stored = Vec::new();
    let set = emit_parquet_set(
        schema.clone(),
        WritePolicy::resolve("{}", &std::collections::BTreeMap::new()).unwrap(),
        visible,
        DirectLimits {
            max_files: 1,
            max_file_bytes: 1 << 20,
        },
        |_, _, source| {
            source.read_to_end(&mut stored).unwrap();
            Ok("output".into())
        },
    )
    .unwrap();
    assert_eq!(set.rows(), 2097);
    let direct = DirectSetReader::open(
        &set,
        &schema,
        &[],
        DecodeBatchRows::default(),
        ReadCancellation::default(),
        |_| Ok(std::mem::take(&mut stored)),
    )
    .unwrap();
    let mut ids = Vec::new();
    for result in direct {
        let batch = result.unwrap();
        ids.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    assert_eq!(ids, (1..2099i64).filter(|i| *i != 1024).collect::<Vec<_>>());
}

#[test]
fn projection_targets_match_resident_and_ranged_pulls() {
    crate::storage::test_allow_local_stores();
    let (bytes, pin) = sample();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("matched.parquet");
    std::fs::write(&file, &bytes).unwrap();
    let (mut io, key) = crate::scan::open_for(&format!("file://{}", file.display()), None).unwrap();
    let requested = DecodeBatchRows::new(2048).unwrap();
    io.decode_batch_rows = requested;
    for (names, expected) in [
        (vec!["id"], vec![2048, 52]),
        (vec!["id", "label"], vec![1024, 1024, 52]),
    ] {
        let mut resident = DirectParquet::open(
            bytes.clone(),
            pin,
            &names,
            requested,
            ReadCancellation::default(),
        )
        .unwrap();
        let mut ranged = ParquetRows::open(&io, &key, &names).unwrap();
        let mut row = 0;
        for count in expected {
            let batch = resident.next().unwrap().unwrap();
            let view = ranged.next_batch().unwrap().unwrap();
            assert_eq!((batch.num_rows(), view.rows), (count, count));
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..count {
                assert_eq!(ids.value(i), row);
                assert_eq!(view.cols[0].i64s()[i], row);
                if names.len() == 2 {
                    let absent = row % 2 != 0;
                    assert_eq!(batch.column(1).is_null(i), absent);
                    assert_eq!(view.cols[1].nulls[i], u8::from(absent));
                }
                row += 1;
            }
        }
        assert_eq!(row, 2100);
        assert!(resident.next().is_none());
        assert!(ranged.next_batch().unwrap().is_none());
    }
}
