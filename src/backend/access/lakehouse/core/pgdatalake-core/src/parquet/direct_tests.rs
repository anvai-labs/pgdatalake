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
    assert!(table.next().unwrap());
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
