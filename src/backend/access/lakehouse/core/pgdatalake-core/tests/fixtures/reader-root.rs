//! Compile probe in a disposable checkout only. Keep this list small.
//! Excluding the integration modules makes reverse imports a build error.
#![deny(unsafe_code)]

pub mod cache;
pub use reuse::inventory::{InventoryCache, InventoryStats};
pub use reuse::ranges::{ReaderCache, ValidationProbe};
pub mod catalog;
pub mod manifest;
pub mod parquet;
mod physical_type;
pub mod published_reader;
pub mod puffin;
mod read_binding;
mod read_parallel;
pub mod read_pricing;
mod read_profile;
mod read_tile;
mod retained_batch;
mod reuse;
mod row_file;
pub mod scan;
pub mod stat_bounds;
pub mod storage;
