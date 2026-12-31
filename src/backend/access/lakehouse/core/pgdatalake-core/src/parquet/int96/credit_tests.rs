//! Output of the legacy timestamp decoder under a helper's local credit.
use super::{Column, Int96, Int96Type, ParquetMetaData, Scratch, StorageError};
use crate::memory::{front, read::ReadBudget};
use crate::parquet::{column_budget, file_batches, file_reader, ParquetRows, PhysicalProjection};
use arrow::array::{Array, ArrayRef, TimestampMicrosecondArray};
use arrow::datatypes::FieldRef;
use bytes::Bytes;
use parquet::data_type::Int32Type;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::ops::Range;
use std::sync::{Arc, Mutex};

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
        time.set_data((nanos & 0xffff_ffff) as u32, (nanos >> 32) as u32, day);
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

fn events() -> (Bytes, ParquetMetaData) {
    let schema = parse_message_type(
        "message events { REQUIRED INT32 id; OPTIONAL INT96 start; OPTIONAL INT96 end; }",
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Arc::default()).unwrap();
    // The first batch crosses the group boundary and leaves a three-row tail.
    for keys in [1..=5, 6..=12] {
        let ids: Vec<i32> = keys.collect();
        let mut group = writer.next_row_group().unwrap();
        let mut key = group.next_column().unwrap().unwrap();
        key.typed::<Int32Type>()
            .write_batch(&ids, None, None)
            .unwrap();
        key.close().unwrap();
        for missing in [0, 1] {
            let mut field = group.next_column().unwrap().unwrap();
            let mut values = Vec::new();
            let mut levels = Vec::new();
            for &id in &ids {
                let defined = id % 3 != missing;
                levels.push(i16::from(defined));
                if defined {
                    let mut time = Int96::new();
                    time.set_data(
                        u32::try_from(100 * missing + id).unwrap() * 1000,
                        0,
                        2_440_588,
                    );
                    values.push(time);
                }
            }
            field
                .typed::<Int96Type>()
                .write_batch(&values, Some(&levels), None)
                .unwrap();
            field.close().unwrap();
        }
        group.close().unwrap();
    }
    let metadata = writer.finish().unwrap();
    drop(writer);
    (bytes.into(), metadata)
}

#[derive(Clone)]
struct TracedBytes {
    bytes: Bytes,
    reads: Arc<Mutex<Vec<Range<u64>>>>,
}

impl Length for TracedBytes {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}

struct TracedRead {
    inner: <Bytes as ChunkReader>::T,
    offset: u64,
    reads: Arc<Mutex<Vec<Range<u64>>>>,
}

impl std::io::Read for TracedRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        let start = self.offset;
        self.offset += n as u64;
        self.reads.lock().unwrap().push(start..self.offset);
        Ok(n)
    }
}

impl ChunkReader for TracedBytes {
    type T = TracedRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        // Even opening a reader without consuming bytes is visible on a retry.
        self.reads.lock().unwrap().push(start..start);
        Ok(TracedRead {
            inner: self.bytes.get_read(start)?,
            offset: start,
            reads: self.reads.clone(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.reads
            .lock()
            .unwrap()
            .push(start..start + length as u64);
        self.bytes.get_bytes(start, length)
    }
}

fn touches(reads: &[Range<u64>], start: u64, len: u64) -> bool {
    reads
        .iter()
        .any(|r| !r.is_empty() && r.start < start + len && start < r.end)
}

#[test]
fn trace_detects_a_read_spanning_a_column_boundary() {
    use std::io::Read;
    for stream in [false, true] {
        let source = TracedBytes {
            bytes: Bytes::from_static(b"0123456789"),
            reads: Arc::default(),
        };
        if stream {
            let mut reader = source.get_read(1).unwrap();
            reader.read_exact(&mut [0; 2]).unwrap();
            assert!(!touches(&source.reads.lock().unwrap(), 4, 3));
            reader.read_exact(&mut [0; 3]).unwrap();
        } else {
            source.get_bytes(1, 5).unwrap();
        }
        let reads = source.reads.lock().unwrap();
        assert!(touches(&reads, 4, 3));
        assert!(!touches(&reads, 6, 1));
    }
}

/// The two batches of `events`, read without a helper's credit.
fn two_expected_batches(
    bytes: &Bytes,
    physical: &PhysicalProjection,
) -> Vec<arrow::record_batch::RecordBatch> {
    let builder = file_reader(bytes.clone()).unwrap().with_batch_size(ROWS);
    let expected = file_batches(bytes.clone(), builder, physical, None)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(expected.len(), 2);
    assert_eq!((expected[0].num_rows(), expected[1].num_rows()), (ROWS, 3));
    expected
}

/// The refusal came at the second INT96 leaf, so no read touched it.
fn the_refused_leaf_was_not_read(metadata: &ParquetMetaData, reads: &[Range<u64>]) {
    for group in metadata.row_groups() {
        for leaf in 0..3 {
            let (start, len) = group.column(leaf).byte_range();
            assert_eq!(
                touches(reads, start, len),
                leaf != 2,
                "leaf {leaf} at {start}+{len}, reads {reads:?}"
            );
        }
    }
}

#[test]
fn helper_int96_second_output_refusal_stops_cursor() {
    std::thread::spawn(|| {
        use front::ExecutionPermit;

        let (bytes, metadata) = events();
        let physical = PhysicalProjection::new(vec![0, 1, 2]);
        let expected = two_expected_batches(&bytes, &physical);

        // int96::open retains two decoders, a leaf mask and projected array
        // and field slots. Both decoders share the largest input scratch.
        let projection = (2 * size_of::<Column>()
            + 3
            + 3 * (size_of::<ArrayRef>() + size_of::<FieldRef>())) as u64;
        let scratch = (ROWS * (size_of::<Int96>() + size_of::<i16>())) as u64;
        let outputs = 2 * 74;
        let indices = (ROWS * size_of::<u32>()) as u64;
        let views = column_budget::required(expected[0].columns(), 0..3).unwrap() as u64;
        let total = projection + scratch + outputs + indices + views;
        let credit = ReadBudget::for_test(total);
        front::install_helper(Some(credit.clone()));

        let source = TracedBytes {
            bytes,
            reads: Arc::default(),
        };
        let open = || {
            source.reads.lock().unwrap().clear();
            let builder = file_reader(source.clone()).unwrap().with_batch_size(ROWS);
            let count = super::count(&builder, &physical);
            assert_eq!(count, 2);
            let batches = super::open(builder, source.clone(), &physical, count, None).unwrap();
            assert_eq!(credit.free(), total - projection);
            let budget = credit.clone();
            let mut rows = ParquetRows::from_test_batches(batches.inspect(move |result| {
                if result.is_err() {
                    // Check the first output's refund before the cursor drops
                    // the projection and scratch on this error.
                    assert_eq!(budget.free(), outputs - 1);
                }
            }));
            rows.column_names = vec!["id".into(), "start".into(), "end".into()];
            rows.column_indices = vec![0, 1, 2];
            rows.projection_len = 3;
            rows
        };

        let mut failed = open();
        // Leave 74 bytes for the first output and 73 for the second.
        let held = ExecutionPermit::take(indices + views + 1).unwrap();
        let no_index =
            |_| -> Result<(), StorageError> { panic!("reserved indices after INT96 refusal") };
        let Err(StorageError::MemoryBudgetExhausted(message)) = failed.next_batch_parts(no_index)
        else {
            panic!("expected second INT96 output refusal");
        };
        assert_eq!(message, "74 bytes for a Parquet buffer");
        let reads = source.reads.lock().unwrap().clone();
        the_refused_leaf_was_not_read(&metadata, &reads);
        assert_eq!(credit.free(), total - indices - views - 1);
        drop(held);
        assert_eq!(credit.free(), total);
        assert!(matches!(failed.next_batch_parts(no_index),
            Err(StorageError::MemoryBudgetExhausted(m)) if m == message));
        assert!(matches!(failed.next_batch(),
            Err(StorageError::MemoryBudgetExhausted(m)) if m == message));
        assert!(failed.observed_projection().is_none());
        assert_eq!(*source.reads.lock().unwrap(), reads);
        drop(failed);

        // Release the separate conversion and index allowance only once
        // both outputs have been funded with exactly 148 bytes.
        let mut rows = open();
        let allowance = std::cell::Cell::new(Some(ExecutionPermit::take(indices + views).unwrap()));
        for (start, batch) in [0, ROWS].into_iter().zip(expected) {
            let parts = rows
                .next_batch_parts(|n| {
                    if let Some(held) = allowance.take() {
                        assert_eq!(credit.free(), 0);
                        drop(held);
                    }
                    ExecutionPermit::take((n * size_of::<u32>()) as u64)
                })
                .unwrap()
                .unwrap();
            assert_eq!(parts.start_abs, start as u64);
            assert_eq!(
                parts.live_idx,
                (0..u32::try_from(batch.num_rows()).unwrap()).collect::<Vec<_>>()
            );
            assert_eq!(parts.data, batch);

            // Keep one buffer slice per column after the index drops. The
            // short tail pays for three values and one bitmap byte apiece.
            let output = if start == 0 { 74 } else { 25 };
            let available = total - projection - scratch;
            let index = (batch.num_rows() * size_of::<u32>()) as u64;
            assert_eq!(credit.free(), available - 2 * output - index);
            let validity = parts.data.column(1).nulls().unwrap().buffer().slice(0);
            let values = parts.data.column(2).to_data().buffers()[0].slice(0);
            drop(parts);
            assert_eq!(credit.free(), available - 2 * output);
            drop(validity);
            assert_eq!(credit.free(), available - output);
            drop(values);
            assert_eq!(credit.free(), available);
        }
        assert!(rows.next_batch_parts(no_index).unwrap().is_none());
        assert_eq!(credit.free(), total);
    })
    .join()
    .unwrap();
}
