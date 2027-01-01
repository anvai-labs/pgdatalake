//! A file that is fetched whole is still decoded one batch at a time.

use super::{BatchReader, ParquetRows, StorageError};
use crate::storage::ReadCancellation;
use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use std::cell::{Cell, RefCell};
use std::sync::{Arc, Weak};

type Column = Weak<dyn arrow::array::Array>;

thread_local! {
    /// The first column of each batch decoded on this thread.
    static DECODED: RefCell<Vec<Column>> = const { RefCell::new(Vec::new()) };
    static INTERRUPTED: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn counted(batches: BatchReader) -> BatchReader {
    Box::new(batches.inspect(|batch| {
        if let Some(column) = batch
            .as_ref()
            .ok()
            .and_then(|batch| batch.columns().first())
        {
            DECODED.with_borrow_mut(|decoded| decoded.push(Arc::downgrade(column)));
        }
    }))
}

/// The batches decoded so far, and how many of them are still held.
fn decoded() -> (usize, usize) {
    DECODED.with_borrow(|all| {
        let held = all.iter().filter(|column| column.strong_count() != 0);
        (all.len(), held.count())
    })
}

#[cfg(feature = "host-integration")]
extern "C" fn interrupted() -> bool {
    INTERRUPTED.get()
}

/// How a caller can interrupt the read.
#[derive(Clone, Copy, Debug)]
enum By {
    Nothing,
    Token,
    #[cfg(feature = "host-integration")]
    Probe,
}

const ALL: &[By] = &[
    By::Nothing,
    By::Token,
    #[cfg(feature = "host-integration")]
    By::Probe,
];

/// A file of five batches, opened whole.
fn open(by: By, token: &ReadCancellation) -> ParquetRows {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rows.parquet");
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..5000));
    let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let (io, key) = crate::scan::open_for(&format!("file://{}", path.display()), None).unwrap();
    let io = match by {
        By::Nothing => io,
        By::Token => io.with_cancellation(token.clone()),
        #[cfg(feature = "host-integration")]
        By::Probe => io.with_read_interrupt(Some(interrupted)),
    };
    DECODED.take();
    INTERRUPTED.set(false);
    ParquetRows::open_all(&io, &key).unwrap()
}

#[test]
fn a_file_fetched_whole_is_decoded_as_it_is_read() {
    for &by in ALL {
        let mut rows = open(by, &ReadCancellation::default());
        assert_eq!(decoded(), (0, 0), "{by:?}");
        for batch in 1..=5 {
            assert!(rows.next_decoded().unwrap().is_some());
            assert_eq!(decoded(), (batch, 1), "{by:?}");
        }
        assert!(rows.next_decoded().unwrap().is_none());
        assert_eq!(decoded(), (5, 0), "{by:?}");
    }
}

#[test]
fn an_interrupt_ends_the_read_at_the_next_batch() {
    for &by in &ALL[1..] {
        let token = ReadCancellation::default();
        let mut rows = open(by, &token);
        assert_eq!(rows.next_decoded().unwrap(), Some(1024));
        token.cancel();
        INTERRUPTED.set(true);
        for _ in 0..2 {
            let stopped = rows.next_decoded();
            assert!(matches!(stopped, Err(StorageError::ReadInterrupted)));
        }
        assert_eq!(decoded(), (1, 0), "{by:?}");
    }
}
