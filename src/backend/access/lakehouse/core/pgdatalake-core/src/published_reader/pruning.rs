//! Coverage hints from a trusted host. These never supply a row-level filter.
pub(crate) use anvai_io_contracts::predicate::{bind, IntegerBuildDomain};
pub use anvai_io_contracts::predicate::{
    IntegerComparison, IntegerCondition, IntegerPredicate, IntegerSet,
};

// The C header needs the literal here: cbindgen reads this crate alone.
/// Limit before deduplication for one literal or serialized list.
pub const PG_DATALAKE_INTEGER_SET_MAX: usize = 64;
const _: () =
    assert!(PG_DATALAKE_INTEGER_SET_MAX == anvai_io_contracts::predicate::INTEGER_SET_MAX);

/// Maximum non-NULL observations retained per serial join key column.
pub const PG_DATALAKE_JOIN_BUILD_MAX: usize = 256;
const _: () = assert!(PG_DATALAKE_JOIN_BUILD_MAX == anvai_io_contracts::predicate::JOIN_BUILD_MAX);

#[derive(Clone, Copy)]
pub(crate) enum Coverage<'a> {
    Join(i64, &'a IntegerBuildDomain),
    Filter(&'a [IntegerPredicate]),
}
