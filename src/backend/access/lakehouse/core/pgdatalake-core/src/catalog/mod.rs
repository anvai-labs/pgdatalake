//! Catalog clients (specs/lakehouse/03-catalog.md).
//!
//! `rest` is the primary catalog type (tier 1); Glue/Nessie/Hadoop follow.

#[cfg(feature = "host-integration")]
pub mod commit;
pub mod credential;
pub(crate) mod digest;
pub mod oauth;
#[cfg(feature = "host-integration")]
pub mod publication;
pub mod rest;
pub mod run_input;
#[cfg(feature = "host-integration")]
pub mod segment_note;
pub mod sigv4;
pub mod types;

pub use anvai_io_contracts::metadata;
