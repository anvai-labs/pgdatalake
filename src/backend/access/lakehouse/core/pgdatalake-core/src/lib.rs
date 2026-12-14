//! pgdatalake-core — the Rust core of the PostgreSQL × Apache Iceberg fork.
//!
//! Design: specs/lakehouse/01-architecture.md (decision D2). The crate exposes a
//! C ABI (see `ffi`, declared in the cbindgen-generated `pg_datalake_core.h`)
//! and is statically linked into the `lakehouse` and `lakehouse_fdw` modules.
//!
//! M0 scope: build skeleton + version ABI only; catalog clients, metadata
//! model, file IO and Parquet land from M1 on (specs/lakehouse/12-roadmap.md).

// `deny` (not `forbid`) so that the single FFI boundary module may re-enable
// unsafe (it needs the unsafe `#[no_mangle]` attribute) per RULES §4.
#![deny(unsafe_code)]
#![warn(clippy::all)]

pub mod cache;
pub use reuse::inventory::{InventoryCache, InventoryStats};
pub use reuse::ranges::{ReaderCache, ValidationProbe};
pub mod catalog;
pub mod ffi;
pub mod join_estimate;
pub mod managed_delete;
pub mod managed_visibility;
pub mod manifest;
pub mod parquet;
mod physical_type;
pub mod publication_credentials;
pub mod publication_transport;
pub mod publication_worker;
pub mod published_reader;
pub mod puffin;
mod read_binding;
pub mod read_estimate;
mod read_parallel;
pub mod read_pricing;
mod read_profile;
#[cfg(test)]
mod read_task_tests;
mod read_tile;
mod retained_batch;
mod reuse;
mod row_file;
pub mod scan;
pub mod session;
pub mod snapshot_write;
pub mod stat_bounds;
pub(crate) mod stats_head;
pub mod storage;
pub mod writer;
