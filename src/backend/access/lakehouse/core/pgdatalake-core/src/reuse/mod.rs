//! Reader request reuse (specs/lakehouse/23-reader-reuse.md).
//!
//! Iceberg writes a data file, a manifest, a manifest list and each table
//! metadata version under a name it never uses again; only the catalog
//! pointer moves. That is what makes reuse safe to reason about, and what
//! the reuse slices build on. Each slice lands behind a GUC that defaults to
//! today's behavior, and each file here arrives with the slice that needs it.

pub(crate) mod authority;
#[cfg(feature = "host-integration")]
pub(crate) mod config_cache;
#[cfg(feature = "host-integration")]
pub(crate) mod data_age;
pub(crate) mod identity;
pub(crate) mod inventory;
pub(crate) mod metadata_age;
pub(crate) mod meter;
#[cfg(feature = "host-integration")]
pub(crate) mod scope;
pub(crate) mod store;
#[cfg(all(test, feature = "host-integration"))]
mod store_tests;
#[cfg(feature = "host-integration")]
pub(crate) mod table_answers;
#[cfg(all(test, feature = "host-integration"))]
pub(crate) mod test_origin;
#[cfg(all(test, feature = "host-integration"))]
mod tests;
pub(crate) mod validate;
#[cfg(all(test, feature = "host-integration"))]
mod validate_tests;

pub(crate) mod ranges;

/// Preserve manifest order and keep futures owned by the interruptible
/// caller, including when the provider completes out of order.
fn ordered_checks<F: std::future::Future>(
    checks: impl Iterator<Item = F>,
    width: usize,
) -> impl futures_util::Stream<Item = F::Output> {
    use futures_util::StreamExt;
    futures_util::stream::iter(checks).buffered(width)
}

/// Maximum outstanding conditional checks within one manifest walk.
pub const PG_DATALAKE_MANIFEST_VALIDATION_MAX: usize = 8;
