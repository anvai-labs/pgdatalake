//! Tests for the statement scope (specs/lakehouse/23-reader-reuse.md §4).
//!
//! The request ledger (§2) is the exact oracle for catalog requests; the
//! origin's own record is the oracle for object requests.

use crate::catalog::metadata::SnapshotSelector;
use crate::reuse::meter::RequestCounters;
use crate::reuse::scope::{self, ReuseScope};
use crate::reuse::test_origin::{counted, table_objects, Origin, METADATA, METADATA_V2, WALK};

fn catalog(config: u64, load_table: u64) -> RequestCounters {
    RequestCounters {
        config,
        load_table,
        ..RequestCounters::default()
    }
}

/// The control: with reuse off, two scans of one table are two walks.
#[test]
fn without_a_scope_every_scan_walks_the_table_again() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Off);
    let mark = origin.mark();
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));
    assert_eq!(origin.since(mark).len(), 2 * WALK);
}

/// R2: scans of one table inside one statement share one observation.
#[test]
fn statement_scope_shares_one_catalog_observation_across_scans_of_one_table() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let mark = origin.mark();
    let first = origin.scan("", "secret-a", None);
    let second = origin.scan("", "secret-a", None);
    scope::leave(1);

    assert_eq!((first.0, first.1), (42, 1));
    assert_eq!((second.0, second.1), (42, 1));
    assert_eq!(first.2, catalog(1, 1));
    assert_eq!(
        second.2,
        catalog(0, 0),
        "the second scan stays off the catalog"
    );
    assert_eq!(
        origin.since(mark).len(),
        WALK,
        "each object is fetched once"
    );
}

/// Every selector of a table is resolved from the same observation.
#[test]
fn one_observation_serves_every_selector_of_the_table() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let mark = origin.mark();
    let current = origin.scan("", "secret-a", None);
    let older = origin.scan("", "secret-a", Some(&SnapshotSelector::Id { value: 41 }));
    scope::leave(1);

    assert_eq!((current.0, current.1), (42, 1));
    assert_eq!((older.0, older.1), (41, 0), "the older snapshot is empty");
    assert_eq!(older.2, catalog(0, 0));
    let requests = origin.since(mark);
    // the walk, then the older snapshot's own (empty) manifest list
    assert_eq!(requests.len(), WALK + 1);
    assert_eq!(counted(&requests, "/v1/config"), 1);
}

/// An inner statement (SPI inside a function) has a scope of its own and
/// does not see the outer statement's observation; the outer statement
/// still has its own when the inner one ends.
#[test]
fn scopes_nest_and_restore_the_outer_statement() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));

    scope::enter(2);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(1, 1),
        "the inner statement walks the catalog itself"
    );
    scope::leave(2);

    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "the outer statement keeps its observation"
    );
    scope::leave(1);
}

/// A scope ends with its statement: a commit by another engine between two
/// statements is visible to the second one.
#[test]
fn scope_exit_discards_the_memo_so_the_next_statement_observes_again() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).0, 42);
    scope::leave(1);

    // Another engine commits: the catalog's pointer names a new metadata
    // version whose current snapshot is 43.
    *origin.pointer.lock().unwrap() = METADATA_V2.to_string();

    scope::enter(2);
    assert_eq!(origin.scan("", "secret-a", None).0, 43);
    scope::leave(2);
}

/// An observation is bound to the credentials that obtained it: a scan
/// under other storage keys or another catalog token loads the table
/// itself.
#[test]
fn observations_never_cross_credentials() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(origin.scan("token-a", "secret-a", None).2, catalog(1, 1));
    assert_eq!(
        origin.scan("token-a", "secret-b", None).2,
        catalog(0, 1),
        "other storage keys do not reuse the observation"
    );
    assert_eq!(
        origin.scan("token-b", "secret-a", None).2,
        catalog(1, 1),
        "another catalog token shares nothing"
    );
    assert_eq!(
        origin.scan("token-a", "secret-a", None).2,
        catalog(0, 0),
        "the first credentials still hit"
    );
    scope::leave(1);
}
