//! What the Lake I/O crates and their hosts agree on: the Iceberg table
//! model, the predicates, the read modes, the run records, the scan unit,
//! the support record and the errors. It performs no I/O and depends on no host, Arrow or runtime
//! (specs/lakehouse/modules/06h-lake-io-frame.md, Group 3).
#![forbid(unsafe_code)]

mod error;
pub mod metadata;
pub mod predicate;
pub mod read_policy;
pub mod run_input;
pub mod scan_evidence;
pub mod scan_unit;
pub mod support;

pub use error::StorageError;
