//! Coverage hints from a trusted host. A stream also leaves out single rows by
//! them, since its host rechecks every row it gets.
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

/// Maximum aligned observations in a single two-column build.
pub const PG_DATALAKE_JOIN_PAIR_MAX: usize = 1000;
const _: () = assert!(PG_DATALAKE_JOIN_PAIR_MAX == anvai_io_contracts::predicate::JOIN_PAIR_MAX);

#[derive(Clone, Copy)]
pub(crate) enum Coverage<'a> {
    Join(i64, &'a IntegerBuildDomain),
    Filter(&'a [IntegerPredicate]),
}
