//! Output of the legacy timestamp decoder under a helper's local credit.
use super::{Column, Int96, Int96Type, ParquetMetaData, Scratch, StorageError};
use crate::memory::{front, read::ReadBudget};
use arrow::array::{Array, TimestampMicrosecondArray};
use bytes::Bytes;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::sync::Arc;

const DAY: u64 = 86_400_000_000_000;
const ROWS: usize = 9;

fn chunk(last_nanos: u64) -> (Arc<Bytes>, ParquetMetaData) {
    let schema = parse_message_type("message events { OPTIONAL INT96 ts; }").unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut field = group.next_column().unwrap().unwrap();
    let values = [(2_440_587, DAY - 1_001), (2_440_588, last_nanos)].map(|(day, nanos)| {
        let mut time = Int96::new();
        time.set_data(nanos as u32, (nanos >> 32) as u32, day);
        time
    });
    field
        .typed::<Int96Type>()
        .write_batch(&values, Some(&[1, 0, 0, 0, 0, 0, 0, 0, 1]), None)
        .unwrap();
    field.close().unwrap();
    group.close().unwrap();
    let metadata = writer.finish().unwrap();
    drop(writer);
    (Arc::new(Bytes::from(bytes)), metadata)
}

fn column() -> Column {
    Column {
        leaf: 0,
        position: 0,
        group: 0,
        remaining: 0,
        reader: None,
    }
}

#[test]
fn helper_int96_credit_follows_both_output_buffers() {
    std::thread::spawn(|| {
        // Isolate output credit from the decoder's separately funded scratch.
        let mut scratch = Scratch::new(ROWS).unwrap();
        let (source, metadata) = chunk(1_001);
        let (invalid, bad) = chunk(DAY);
        let bytes = (ROWS * size_of::<i64>() + ROWS.div_ceil(8)) as u64;
        let credit = ReadBudget::for_test(bytes);
        front::install_helper(Some(credit.clone()));

        let mut first = column();
        let held = front::ExecutionPermit::take(1).unwrap();
        assert!(
            matches!(
                first.next(&source, &metadata, None, ROWS, &mut scratch),
                Err(StorageError::MemoryBudgetExhausted(_))
            ),
            "decoded INT96 output one byte short"
        );
        assert_eq!(first.group, 0);
        assert_eq!(credit.free(), bytes - 1);
        drop(held);

        for (mut decoder, keep_validity) in [(first, true), (column(), false)] {
            let array = decoder
                .next(&source, &metadata, None, ROWS, &mut scratch)
                .unwrap();
            let times = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            assert_eq!(
                times.iter().collect::<Vec<_>>(),
                [Some(-1), None, None, None, None, None, None, None, Some(1)]
            );
            let last = if keep_validity {
                times.nulls().unwrap().buffer().slice_with_length(1, 1)
            } else {
                times
                    .values()
                    .inner()
                    .slice_with_length((ROWS - 1) * size_of::<i64>(), size_of::<i64>())
            };
            drop(array);
            drop(decoder);
            assert_eq!(credit.free(), 0);
            std::thread::spawn(move || drop(last)).join().unwrap();
            assert_eq!(credit.free(), bytes);
        }

        assert!(
            matches!(column().next(&invalid, &bad, None, ROWS, &mut scratch),
            Err(StorageError::Decode(message)) if message.contains("time of day outside day"))
        );
        assert_eq!(credit.free(), bytes);
    })
    .join()
    .unwrap();
}

#[test]
fn helper_int96_short_batches_check_capacity_before_advancing() {
    std::thread::spawn(|| {
        let mut scratch = Scratch::new(ROWS).unwrap();
        let (source, metadata) = chunk(1_001);
        let credit = ReadBudget::for_test(74);
        front::install_helper(Some(credit.clone()));
        let mut decoder = column();
        let mut read = |count| decoder.next(&source, &metadata, None, count, &mut scratch);
        assert!(matches!(
            read(usize::MAX),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        assert_eq!(credit.free(), 74);

        let first = read(1).unwrap();
        assert!(first.nulls().is_none());
        assert_eq!(credit.free(), 65);
        let missing = read(7).unwrap();
        assert_eq!(missing.null_count(), 7);
        assert_eq!(credit.free(), 8);
        // Nine bytes for one row, even when its bitmap can be dropped.
        assert!(matches!(
            read(1),
            Err(StorageError::MemoryBudgetExhausted(_))
        ));
        drop(first);
        let last = read(1).unwrap();
        assert!(last.nulls().is_none());
        assert_eq!(
            last.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(credit.free(), 8);
        drop((missing, last));
        assert_eq!(credit.free(), 74);
    })
    .join()
    .unwrap();
}
