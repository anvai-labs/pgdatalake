//! Reader request reuse (specs/lakehouse/23-reader-reuse.md).
//!
//! Iceberg writes a data file, a manifest, a manifest list and each table
//! metadata version under a name it never uses again; only the catalog
//! pointer moves. That is what makes reuse safe to reason about, and what
//! the reuse slices build on. Each slice lands behind a GUC that defaults to
//! today's behavior, and each file here arrives with the slice that needs it.

pub(crate) mod authority;
pub(crate) mod inventory;
pub(crate) mod meter;
pub(crate) mod scope;
pub(crate) mod store;
#[cfg(test)]
mod store_tests;
#[cfg(test)]
pub(crate) mod test_origin;
#[cfg(test)]
mod tests;
pub(crate) mod validate;
#[cfg(test)]
mod validate_tests;

pub(crate) mod ranges;
