//! Exercise the descriptor boundary directly. Ordinary budgeted opens
//! use the generic Arrow builder and skip descriptor lookup.
use super::{Server, Table, MIB};
use crate::cache::{descriptors::Lookup, BlockCache, MetadataMode};
use crate::memory::front;
use crate::read_profile;
use crate::storage::StorageIo;
use arrow::array::{ArrayRef, Int32Array};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::ArrowWriter;
use parquet::file::{
    metadata::{FooterTail, ParquetMetaDataReader},
    FOOTER_SIZE,
};
use std::sync::Arc;

#[test]
fn parquet_footer_refusal_preserves_the_parse_and_live_pins() {
    let ids = Arc::new(Int32Array::from(vec![Some(7), None, Some(7)])) as ArrayRef;
    let expected = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), expected.schema(), None).unwrap();
    writer.write(&expected).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let tail = file.len() - FOOTER_SIZE;
    let header = FooterTail::try_from(&file[tail..]).unwrap();
    let bytes = file.slice(tail - header.metadata_length()..);
    let len = file.len() as u64;
    let io = StorageIo::test_handle(Box::new(object_store::memory::InMemory::new()), "local");
    let cache = BlockCache::new(MIB);
    cache.set_metadata_mode(MetadataMode::Footer);
    let lookup = |key| cache.lookup_footer(&io, key, len, &bytes);
    let publish = |key| {
        let Lookup::Load(miss) = lookup(key) else {
            panic!("expected a miss for {key}");
        };
        let mut reader = ParquetMetaDataReader::new();
        reader.try_parse_sized(&bytes, len).unwrap();
        let parsed = Arc::new(reader.finish().unwrap());
        let pin = cache.publish_footer(&io, miss, &bytes, parsed.clone());
        (parsed, pin)
    };

    let table = Table::new();
    let server = Server::start(1, 2 * MIB, MIB, table.bytes(), &table);
    super::super::set_owner(Some(&server.path));
    front::set_enabled(true);
    read_profile::set_enabled(true);
    let first = publish("a").1.unwrap();
    let cost = cache.metadata_stats().charged;
    assert!(cost > 0);
    assert_eq!(server.memory()["retention_bytes"], cost);

    // Consume the owner's remaining retention credit. The block cache
    // keeps its full capacity, and execution still has its own MiB.
    let front::Credit::Granted(pressure) = front::acquire(MIB - cost) else {
        panic!("expected the rest of the retention budget");
    };
    let (parsed, refused) = publish("b");
    assert!(refused.is_none(), "owner must refuse the second footer");
    let work = read_profile::metadata_work();
    assert_eq!(
        (work.admissions, work.evictions, work.input_copy_bytes),
        (1, 0, bytes.len() as u64)
    );
    let memory = server.memory();
    assert_eq!(memory["refused"], 1);
    assert_eq!(memory["records"], 2);
    assert_eq!(memory["retention_bytes"], MIB);
    assert!(matches!(lookup("b"), Lookup::Load(_)));
    let Lookup::Hit(reader) = lookup("a") else {
        panic!("lost the first footer");
    };
    assert!(Arc::ptr_eq(&first, &reader));

    let execution = front::ExecutionPermit::take(MIB).unwrap();
    assert_eq!(server.memory()["execution_bytes"], MIB);
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let metadata = ArrowReaderMetadata::try_new(parsed, options).unwrap();
    let mut rows = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
        .build()
        .unwrap();
    assert_eq!(rows.next().unwrap().unwrap(), expected);
    assert!(rows.next().is_none());
    drop(rows);
    drop(execution);

    // Retiring the directory keeps both the charge and its receipt
    // until the last reader drops. Leave the competing grant in place.
    cache.set_metadata_mode(MetadataMode::Full);
    drop(first);
    front::flush_all();
    assert_eq!(cache.metadata_stats().entries, 0);
    assert_eq!(cache.metadata_stats().pinned, cost);
    assert_eq!(server.memory()["retention_bytes"], MIB);
    drop(reader);
    front::flush_all();
    assert_eq!(cache.metadata_stats().charged, 0);
    assert_eq!(server.memory()["retention_bytes"], MIB - cost);

    drop(publish("b").1.expect("last pin freed enough credit"));
    assert!(matches!(lookup("b"), Lookup::Hit(_)));
    assert_eq!(server.memory()["retention_bytes"], MIB);
    cache.set_metadata_mode(MetadataMode::Off);
    front::release(pressure);
    front::flush_all();
    assert_eq!(cache.metadata_stats().charged, 0);
    assert_eq!(server.memory()["records"], 0);
    assert!(!front::has_pending_releases());
    read_profile::set_enabled(false);
    front::set_enabled(false);
    super::super::set_owner(None);
}
