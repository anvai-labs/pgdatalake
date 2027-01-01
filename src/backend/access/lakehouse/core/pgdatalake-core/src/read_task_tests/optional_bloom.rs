use super::*;
use crate::published_reader::{IntegerComparison, IntegerCondition, IntegerPredicate, IntegerSet};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::{BloomFilterPosition, WriterProperties};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Absent,
    Packed,
    Scattered,
    Broken,
    Denied,
}

/// Four row groups of one `prefix` column, the third holding the one 777,
/// with the Bloom filters the layout asks for.
fn bloom_file(layout: Layout) -> Vec<u8> {
    let field = Field::new("prefix", DataType::Int64, true).with_metadata(
        std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), "17".to_owned())]),
    );
    let schema = Arc::new(ArrowSchema::new(vec![field]));
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_bloom_filter_max_ndv(128)
        .set_bloom_filter_fpp(0.00001)
        .set_bloom_filter_enabled(layout != Layout::Absent)
        .set_bloom_filter_position(if layout == Layout::Scattered {
            BloomFilterPosition::AfterRowGroup
        } else {
            BloomFilterPosition::End
        })
        .set_created_by(crate::parquet::TRUSTED_WRITER.to_owned())
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
    for group in 0..4 {
        let values: Vec<i64> = (0..2048)
            .map(|n| {
                if group == 2 && n == 3 {
                    777
                } else {
                    (n % 64) * 20
                }
            })
            .collect();
        writer
            .write(
                &RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))])
                    .unwrap(),
            )
            .unwrap();
        writer.flush().unwrap();
    }
    writer.into_inner().unwrap()
}

/// The requests and bytes of the file, the row groups read and the filters read.
fn probe(layout: Layout, test: IntegerCondition) -> (usize, usize, u64, usize) {
    let mut objects = fixture_objects(Some(7));
    let mut data = bloom_file(layout);
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&data)).unwrap();
    let offset = builder
        .metadata()
        .row_group(0)
        .column(0)
        .bloom_filter_offset()
        .map(|n| usize::try_from(n).unwrap());
    assert_eq!(offset.is_some(), layout != Layout::Absent);
    let expect_hit = matches!(test, IntegerCondition::In(_));
    if layout == Layout::Broken {
        for group in builder.metadata().row_groups() {
            let offset = usize::try_from(group.column(0).bloom_filter_offset().unwrap()).unwrap();
            data[offset] = 0; // unreadable optional header
        }
    }
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    entries[1].data_file.record_count = 8192;
    entries[1].data_file.file_size_in_bytes = i64::try_from(data.len()).unwrap();
    let manifest = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].added_rows_count = Some(8195);
    list[0].manifest_length = i64::try_from(manifest.len()).unwrap();
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects.insert("data.avro", manifest);
    objects.insert(LATER, data);
    let response = if layout == Layout::Denied {
        ProviderResponse::DenyOffset(LATER, offset.unwrap())
    } else {
        ProviderResponse::Available
    };
    let fixture = SignedFixture::new(objects, response);
    let mut stream = fixture
        .published_table()
        .prepare_pruned(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
            &[IntegerPredicate { field_id: 17, test }],
        )
        .unwrap()
        .open_all(ReadCancellation::default())
        .unwrap();
    let mut rows = Vec::new();
    loop {
        match stream.next_batch() {
            Ok(Some(batch)) => rows.extend(long_column(batch.record_batch(), 0).iter().flatten()),
            Ok(None) => break,
            Err(err) => {
                assert_eq!(layout, Layout::Denied, "{err:?}");
                assert!(stream.next_batch().is_err());
                return (0, 0, 0, 0);
            }
        }
    }
    assert_ne!(layout, Layout::Denied);
    let requests = object_requests(&fixture, 0, LATER);
    let bytes: usize = requests
        .iter()
        .filter_map(|r| r.range)
        .map(|(start, end)| end - start + 1)
        .sum();
    let probes = requests
        .iter()
        .filter(|r| r.range.is_some_and(|(start, _)| Some(start) == offset))
        .count();
    let matches = rows.iter().filter(|&&v| v == 777).count();
    if expect_hit {
        assert_eq!((matches, rows.len()), (1, 1));
    }
    let groups = stream.row_group_stats();
    let kept = groups.considered - groups.pruned;
    println!(
        "{layout:?} requests={} bytes={bytes} probes={probes} groups={kept} matches={matches}",
        requests.len()
    );
    (requests.len(), bytes, kept, probes)
}

#[test]
fn optional_bloom_uses_one_packed_read_and_falls_back_for_uncertain_evidence() {
    let sparse = IntegerCondition::In(IntegerSet::try_from(vec![777, 778]).unwrap());
    let ordinary = probe(Layout::Absent, sparse.clone());
    let packed = probe(Layout::Packed, sparse.clone());
    assert_eq!((ordinary.2, ordinary.3), (4, 0));
    assert_eq!((packed.2, packed.3), (1, 1));
    assert!(packed.0 < ordinary.0 && packed.1 < ordinary.1);
    let scattered = probe(Layout::Scattered, sparse.clone());
    assert_eq!((scattered.2, scattered.3), (4, 0));
    let broken = probe(Layout::Broken, sparse.clone());
    assert_eq!((broken.2, broken.3), (4, 1));
    assert_eq!(probe(Layout::Denied, sparse), (0, 0, 0, 0));
    let absent = probe(
        Layout::Packed,
        IntegerCondition::Compare(IntegerComparison::Eq, 778),
    );
    assert_eq!((absent.2, absent.3), (0, 1));
    let common = probe(
        Layout::Packed,
        IntegerCondition::Compare(IntegerComparison::Eq, 20),
    );
    assert_eq!((common.2, common.3), (4, 1));
    let broad = probe(Layout::Packed, IntegerCondition::Between(0, 1500));
    assert_eq!(broad.3, 0);
}
