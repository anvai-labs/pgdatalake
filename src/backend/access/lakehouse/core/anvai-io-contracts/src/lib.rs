//! What the Lake I/O crates and their hosts agree on: the Iceberg table
//! model and the errors. It performs no I/O and depends on no host, Arrow
//! or runtime (specs/lakehouse/modules/06h-lake-io-frame.md, Group 3).
#![forbid(unsafe_code)]

mod error;
pub mod metadata;

pub use error::StorageError;
