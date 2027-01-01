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
#![cfg_attr(not(feature = "host-integration"), doc = include_str!("../reader-profile.md"))]
#![deny(unsafe_code)]
#![warn(clippy::all)]

pub mod cache;
/// Tracked memory counters per component (memory plan M0).
pub mod memory;
pub use reuse::inventory::{InventoryCache, InventoryPolicy, InventoryStats};
pub use reuse::ranges::{
    RangeWaitMeter, RangeWaitStats, ReaderCache, ValidationAgeShadow, ValidationAgeStats,
    ValidationGrant, ValidationMaxAge, ValidationProbe,
    PG_DATALAKE_VALIDATION_MAX_AGE_DEFAULT_SECONDS,
};
pub mod catalog;
#[cfg(feature = "host-integration")]
mod catalog_batch;
pub mod ffi;
mod float_conv;
pub mod join_estimate;
pub mod late_coverage;
mod lock;
#[cfg(feature = "host-integration")]
pub mod managed_delete;
#[cfg(feature = "host-integration")]
pub mod managed_visibility;
pub mod manifest;
mod num;
pub mod parquet;
mod physical_type;
#[cfg(feature = "host-integration")]
mod publication_claim;
#[cfg(feature = "host-integration")]
pub mod publication_credentials;
#[cfg(feature = "host-integration")]
pub mod publication_transport;
#[cfg(feature = "host-integration")]
pub mod publication_worker;
pub mod published_reader;
pub mod puffin;
mod range_admission;
mod read_binding;
mod read_controls;
pub mod read_estimate;
mod read_parallel;
mod read_policy;
#[cfg(test)]
mod read_policy_tests;
pub mod read_pricing;
mod read_profile;
mod read_root;
#[cfg(all(test, feature = "host-integration"))]
mod read_task_tests;
mod read_tile;
mod retained_batch;
#[cfg(feature = "host-integration")]
pub mod retention;
mod reuse;
mod row_file;
pub mod scan;
#[cfg(feature = "host-integration")]
mod scan_helpers;
pub mod scan_work;
#[cfg(feature = "host-integration")]
pub mod session;
pub mod shadow;
#[cfg(feature = "host-integration")]
pub mod snapshot_write;
pub mod staged;
pub mod stat_bounds;
pub(crate) mod stats_head;
pub mod storage;
mod support;
pub use support::support_record;
#[cfg(feature = "host-integration")]
mod table_reader;
#[cfg(all(test, feature = "host-integration"))]
mod test_fault;
#[cfg(test)]
mod test_poison;
mod visit_order;
#[cfg(feature = "host-integration")]
pub mod writer;
