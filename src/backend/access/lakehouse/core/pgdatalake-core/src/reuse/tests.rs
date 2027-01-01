//! Tests for the statement scope (specs/lakehouse/23-reader-reuse.md §4).
//!
//! The request ledger (§2) is the exact oracle for catalog requests; the
//! origin's own record is the oracle for object requests.

use std::collections::BTreeMap;

use crate::catalog::metadata::SnapshotSelector;
use crate::reuse::meter::RequestCounters;
use crate::reuse::scope::{self, ReuseScope};
use crate::reuse::test_origin::{
    counted, object_path, table_objects, Origin, DEFAULT_ROUTE, METADATA, METADATA_V2, WALK,
};
use crate::storage::S3Options;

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

/// Sharing is for speed. Whether a statement shares or not, it reads one
/// snapshot of a table, though another engine commits between its scans. One
/// that does not share keeps the catalog's answer alone: it reads the metadata
/// and the manifests again, through handles of its own.
#[test]
fn a_statement_reads_one_snapshot_of_a_table_whether_it_shares_or_not() {
    for (mode, objects) in [(ReuseScope::Statement, 0), (ReuseScope::Off, WALK - 2)] {
        let origin = Origin::start(table_objects(), METADATA);
        let scan = |secret| origin.scan("", secret, None);
        scope::set_mode(mode);
        scope::enter(1);
        assert_eq!(scan("secret-a"), (42, 1, catalog(1, 1)));
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let mark = origin.mark();
        assert_eq!(scan("secret-a"), (42, 1, catalog(0, 0)), "{mode:?}");
        assert_eq!(origin.since(mark).len(), objects, "{mode:?}");
        let pinned = origin.scan("", "secret-a", Some(&SnapshotSelector::Id { value: 41 }));
        assert_eq!((pinned.0, pinned.2), (41, catalog(0, 0)), "{mode:?}");
        // Another principal takes nothing from the first.
        assert_eq!(scan("secret-b").0, 43, "{mode:?}");

        // A statement inside this one, as a function runs it, asks for itself.
        // So does a scan between two fetches of a cursor.
        scope::enter(2);
        assert_eq!(scan("secret-a").0, 43, "{mode:?}");
        scope::leave(2);
        assert_eq!(scan("secret-a").0, 42, "{mode:?}");
        scope::set_running(1, false);
        assert_eq!(scan("secret-a").0, 43, "{mode:?}");
        scope::set_running(1, true);
        assert_eq!(scan("secret-a").0, 42, "{mode:?}");
        scope::leave(1);

        scope::enter(3);
        assert_eq!(scan("secret-a").0, 43, "the next statement asks: {mode:?}");
        scope::leave(3);
    }
}

/// A command that a function runs, such as COPY, is no part of the statement
/// that called the function: each one asks, and leaves nothing behind.
#[test]
fn a_command_inside_a_statement_takes_nothing_from_it() {
    for mode in [ReuseScope::Statement, ReuseScope::Off] {
        let origin = Origin::start(table_objects(), METADATA);
        let scan = || {
            let _scope = scope::implicit();
            origin.scan("", "secret-a", None).0
        };
        let command = |run: &dyn Fn() -> i64| {
            scope::set_command(true);
            let read = run();
            scope::set_command(false);
            read
        };
        scope::set_mode(mode);
        scope::enter(1);
        let commands = (command(&scan), {
            origin.point(DEFAULT_ROUTE, METADATA_V2);
            command(&scan)
        });
        origin.point(DEFAULT_ROUTE, METADATA);
        let first = scan();
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let inside = command(&|| scope::as_statement(2, scan));
        let second = scan();
        // Its statement waits for the command, and no cursor is open.
        let paused = command(&|| i64::try_from(scope::paused()).unwrap());
        // The transaction ends inside a command.
        command(&|| {
            scope::clear();
            0
        });
        let after = (scan(), scope::paused());
        // Nothing of the dead statement runs: a scope of its own holds.
        let own = {
            let _scope = scope::implicit();
            let read = scan();
            origin.point(DEFAULT_ROUTE, METADATA);
            (read, scan())
        };
        assert_eq!(commands, (42, 43), "{mode:?}");
        assert_eq!((first, inside, second), (42, 43, 42), "{mode:?}");
        assert_eq!((paused, after, own), (0, (43, 0), (43, 43)), "{mode:?}");
    }
}

/// A planning cycle in a command that a function runs: its walks share the
/// configuration, and it takes over no answer, as inside any statement.
#[test]
fn planning_in_a_command_inside_a_statement_shares_the_configuration_alone() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    scope::set_command(true);
    scope::enter_plan();
    let first = origin.scan("", "secret-a", None).2;
    let second = origin.scan("", "secret-a", None).2;
    let batch = scope::batch_open();
    scope::leave_plan();
    scope::set_command(false);
    scope::leave(1);
    assert_eq!((first, second), (catalog(1, 1), catalog(0, 1)));
    assert!(!batch);
}

/// A statement that does not share keeps no metadata: once the object is gone,
/// its next scan fails and does not read another snapshot instead.
#[test]
fn a_statement_fails_when_the_metadata_it_read_is_gone() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Off);
    scope::enter(1);
    let first = origin.scan("", "secret-a", None).0;
    origin.remove(&object_path(METADATA));
    origin.point(DEFAULT_ROUTE, METADATA_V2);
    let second = origin.scan_named("", "secret-a", "events");
    scope::leave(1);
    assert_eq!(first, 42);
    assert!(second.is_none(), "{second:?}");
}

/// A reload replaces the observation of a full statement too.
#[test]
fn a_full_statement_replaces_an_observation_it_keeps() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let client = |n| origin.client_in("smoke", "fixture", "", &format!("secret-{n}"));
    let mut last = None;
    for n in 0..scope::CAPACITY {
        last = client(n).observe(&["analytics"], "events").ok();
    }
    let key = client(0).observation_key(&["analytics"], "events").unwrap();
    let renewed = last.unwrap();
    scope::remember_observation(key, METADATA, std::sync::Arc::clone(&renewed));
    let kept = scope::observation(&key);
    scope::leave(1);
    assert!(std::sync::Arc::ptr_eq(&kept.unwrap(), &renewed));
}

/// A statement that is full still reads one snapshot of each table.
#[test]
fn a_statement_past_its_capacity_reads_one_snapshot_of_a_table() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    for n in 0..scope::CAPACITY {
        let observed = origin
            .client_in("smoke", "fixture", "", &format!("secret-{n}"))
            .observe(&["analytics"], "events");
        assert!(observed.is_ok());
    }
    let first = origin.scan("", "secret-a", None).0;
    origin.point(DEFAULT_ROUTE, METADATA_V2);
    let second = origin.scan("", "secret-a", None).0;
    scope::leave(1);
    assert_eq!((first, second), (42, 42));
}

/// An answer that failed, or whose metadata cannot be read, is not kept.
#[test]
fn a_statement_that_does_not_share_keeps_no_failed_answer() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Off);
    let try_scan = || origin.scan_named("", "secret-a", "events");
    scope::enter(1);
    origin.refuse(DEFAULT_ROUTE);
    assert!(try_scan().is_none());
    origin.admit(DEFAULT_ROUTE);
    let metadata = origin.object(&object_path(METADATA)).unwrap();
    origin.remove(&object_path(METADATA));
    assert!(try_scan().is_none());
    origin.replace(&object_path(METADATA), metadata);
    origin.point(DEFAULT_ROUTE, METADATA_V2);
    assert_eq!(try_scan().unwrap().0, 43);
    scope::leave(1);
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

/// A cursor keeps its scope from DECLARE to CLOSE, but between its fetches
/// nothing that runs is the cursor's. A scan opened then, ANALYZE or a
/// planner estimate, observes the table itself: it must not answer from what
/// the cursor saw, least of all after another engine committed. What it
/// observes stays out of the cursor's scope.
#[test]
fn a_paused_statement_shares_nothing_with_what_runs_meanwhile() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).0, 42);
    scope::set_running(1, false);

    let mark = origin.mark();
    let same = {
        let _outside = scope::implicit();
        origin.scan("", "secret-a", None)
    };
    assert_eq!(same.2, catalog(1, 1), "it walks the catalog itself");
    assert_eq!(
        origin.since(mark).len(),
        WALK,
        "and reads every object itself, none through the cursor's handle"
    );

    // Another engine commits: the catalog's pointer names a new metadata
    // version whose current snapshot is 43.
    origin.point(DEFAULT_ROUTE, METADATA_V2);

    let after = {
        let _outside = scope::implicit();
        origin.scan("", "secret-a", None)
    };
    assert_eq!(after.0, 43, "the scan sees the commit the cursor did not");
    assert_eq!(after.2, catalog(1, 1), "it walks the catalog itself");

    scope::set_running(1, true);
    let fetched = origin.scan("", "secret-a", None);
    scope::leave(1);

    assert_eq!(fetched.0, 42, "the cursor stays on its own observation");
    assert_eq!(fetched.2, catalog(0, 0));
}

/// A cursor may be fetched for the first time from inside a later statement
/// (a function that runs FETCH). Its scope then sits below that statement's,
/// but the cursor is what runs now: its scan opens in the cursor's scope and
/// takes nothing from the statement around it, nor leaves anything there.
#[test]
fn a_cursor_fetched_from_inside_a_later_statement_opens_in_its_own_scope() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter(1);
    scope::set_running(1, false);
    scope::enter(2);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));

    scope::set_running(1, true);
    let fetched = origin.scan("", "secret-a", None);
    assert_eq!(
        fetched.2,
        catalog(1, 1),
        "the cursor's open is the cursor's own"
    );
    scope::set_running(1, false);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "the statement around it keeps its observation"
    );
    scope::leave(2);

    assert_eq!(scope::paused(), 1);
    scope::set_running(1, true);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "and the cursor keeps its own"
    );
    scope::leave(1);
    assert_eq!(scope::paused(), 0);
}

/// A cursor declared inside a running statement sits above that statement's
/// scope without running. What the statement opens afterwards is still its
/// own, and nothing of it lands in the cursor's scope.
#[test]
fn a_paused_scope_on_top_gives_nothing_to_the_statement_below_it() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));

    scope::enter(2);
    scope::set_running(2, false);
    let mark = origin.mark();
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "the statement below still shares with itself"
    );
    assert_eq!(
        origin.since(mark).len(),
        0,
        "served from the statement's own observation"
    );

    scope::set_running(2, true);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(1, 1),
        "the cursor's first open walks: nothing reached its scope"
    );
    scope::set_running(2, false);
    scope::leave(2);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(0, 0));
    scope::leave(1);
}

/// A statement that started with the setting off takes nothing from another,
/// not even what a statement around it observed: it joins the nearest running scope,
/// which is its own, and never reaches below it.
#[test]
fn a_statement_started_with_sharing_off_reaches_no_scope_below_it() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));

    scope::set_mode(ReuseScope::Off);
    scope::enter(2);
    let mark = origin.mark();
    let nested = origin.scan("", "secret-a", None);
    scope::leave(2);
    assert_eq!(nested.0, 42);
    assert_eq!(nested.2, catalog(1, 1), "the nested statement walks itself");
    assert_eq!(
        origin.since(mark).len(),
        WALK,
        "through handles of its own, not the outer statement's"
    );

    scope::set_mode(ReuseScope::Statement);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "the outer statement keeps its observation"
    );
    scope::leave(1);
}

/// Each scope ends with its own statement: closing one cursor leaves the
/// scopes of cursors opened above it and below it, with what they observed.
#[test]
fn leaving_one_scope_leaves_exactly_that_scope() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    scope::enter(2);
    scope::enter(3);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));

    scope::leave(1);
    scope::leave(2);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(0, 0),
        "the innermost statement keeps its observation"
    );
    scope::leave(3);
    scope::enter(4);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(1, 1),
        "and it ends with its own statement"
    );
    scope::leave(4);
}

/// The route of a second table at the same single-warehouse origin.
const OTHER_ROUTE: &str = "/v1/namespaces/analytics/tables/other";

/// One planning cycle over two tables: the second walk takes the config the
/// first one fetched, and loads its table itself.
#[test]
fn a_planning_scope_shares_the_catalog_config_across_its_table_walks() {
    let routes = BTreeMap::from([
        (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        (OTHER_ROUTE.to_string(), METADATA.to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, BTreeMap::new());
    scope::set_mode(ReuseScope::Statement);

    let mark = origin.mark();
    scope::enter_plan();
    let first = origin
        .scan_named("", "secret-a", "events")
        .expect("the first walk");
    let second = origin
        .scan_named("", "secret-a", "other")
        .expect("the second walk");
    scope::leave_plan();

    assert_eq!((first.0, first.2), (42, catalog(1, 1)));
    assert_eq!(
        second.2,
        catalog(0, 1),
        "the second table is loaded under the config the first walk fetched"
    );
    assert_eq!(counted(&origin.since(mark), "/v1/config"), 1);
}

/// The planning scope ends with the cycle: the statement that follows
/// learns the config itself, and no table observation crossed to it.
#[test]
fn a_planning_scope_leaves_nothing_to_the_statement_that_follows() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));
    scope::leave_plan();

    scope::enter(1);
    assert_eq!(
        origin.scan("", "secret-a", None).2,
        catalog(1, 1),
        "the statement neither finds a config nor an observation from planning"
    );
    scope::leave(1);
}

/// With sharing off, a planning cycle shares nothing either.
#[test]
fn a_planning_scope_shares_nothing_when_the_setting_is_off() {
    let routes = BTreeMap::from([
        (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        (OTHER_ROUTE.to_string(), METADATA.to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, BTreeMap::new());
    scope::set_mode(ReuseScope::Off);

    scope::enter_plan();
    assert_eq!(
        origin.scan_named("", "secret-a", "events").unwrap().2,
        catalog(1, 1)
    );
    assert_eq!(
        origin.scan_named("", "secret-a", "other").unwrap().2,
        catalog(1, 1)
    );
    scope::leave_plan();
}

/// Planning inside a running statement (a cursor's fetch that plans): the
/// walks take the statement's config; the statement keeps its own afterwards.
#[test]
fn a_planning_scope_inside_a_running_statement_takes_the_statement_s_config() {
    let routes = BTreeMap::from([
        (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        (OTHER_ROUTE.to_string(), METADATA.to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, BTreeMap::new());
    scope::set_mode(ReuseScope::Statement);

    scope::enter(1);
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(1, 1));
    scope::enter_plan();
    assert_eq!(
        origin.scan_named("", "secret-a", "other").unwrap().2,
        catalog(0, 1)
    );
    scope::leave_plan();
    assert_eq!(origin.scan("", "secret-a", None).2, catalog(0, 0));
    scope::leave(1);
}

/// Planning cycles nest as the host counts them: an inner cycle shares the
/// outer one's scope, takes what the outer cycle learned and leaves what it
/// learns for the outer cycle's later walks. Nothing survives the outermost.
#[test]
fn nested_planning_cycles_share_the_outer_scope() {
    let routes = BTreeMap::from([
        (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        (OTHER_ROUTE.to_string(), METADATA.to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, BTreeMap::new());

    let mark = origin.mark();
    scope::enter_plan();
    let outer_first = origin
        .scan_named("", "secret-a", "events")
        .expect("the outer cycle's first walk");
    scope::enter_plan();
    let inner = origin
        .scan_named("", "secret-a", "other")
        .expect("the inner cycle's walk");
    scope::leave_plan();
    scope::leave_plan();
    scope::enter_plan();
    scope::enter_plan();
    let inner_first = origin
        .scan_named("", "secret-a", "events")
        .expect("a walk of a cycle nested before any other");
    scope::leave_plan();
    let outer_after = origin
        .scan_named("", "secret-a", "other")
        .expect("the outer cycle's walk after the inner cycle ended");
    scope::leave_plan();
    let later = origin.scan("", "secret-a", None);

    assert_eq!(
        (outer_first.0, outer_first.2),
        (42, catalog(1, 1)),
        "the outer cycle's first walk fetches the configuration"
    );
    assert_eq!(
        inner.2,
        catalog(0, 1),
        "an inner cycle takes the configuration the outer cycle fetched"
    );
    assert_eq!(
        inner_first.2,
        catalog(1, 1),
        "the next outermost cycle fetches for itself"
    );
    assert_eq!(
        outer_after.2,
        catalog(0, 1),
        "the outer cycle's walks take what its inner cycle fetched"
    );
    assert_eq!(
        later.2,
        catalog(1, 1),
        "nothing of a cycle reaches the walk after the outermost ended"
    );
    assert_eq!(counted(&origin.since(mark), "/v1/config"), 3);
}

/// A statement executed while a planner evaluates a function: its executor
/// never takes the planning scope's config, and neither does one that
/// started with sharing off.
#[test]
fn an_executor_inside_a_planning_cycle_does_not_find_its_scope() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    let planned = origin.scan("", "secret-a", None).2;
    scope::enter(7);
    let executed = origin.scan("", "secret-a", None).2;
    scope::leave(7);
    scope::set_mode(ReuseScope::Off);
    scope::enter(8);
    let unshared = origin.scan("", "secret-a", None).2;
    scope::leave(8);
    scope::set_mode(ReuseScope::Statement);
    scope::leave_plan();

    assert_eq!(planned, catalog(1, 1));
    assert_eq!(executed, catalog(1, 1), "the executor asks for itself");
    assert_eq!(
        unshared,
        catalog(1, 1),
        "a statement that shares nothing asks too"
    );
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
    origin.point(DEFAULT_ROUTE, METADATA_V2);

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

/// Two warehouses behind one catalog endpoint and token: the config
/// response, and with it the table route, is the warehouse's. Nothing is
/// shared across warehouses.
#[test]
fn a_statement_touching_two_warehouses_keeps_them_apart() {
    let routes = BTreeMap::from([
        (
            "/v1/alpha/namespaces/analytics/tables/events".to_string(),
            METADATA.to_string(),
        ),
        (
            "/v1/beta/namespaces/analytics/tables/events".to_string(),
            METADATA_V2.to_string(),
        ),
    ]);
    let prefixes = BTreeMap::from([
        ("alpha".to_string(), "alpha".to_string()),
        ("beta".to_string(), "beta".to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, prefixes);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    let alpha = origin.scan_in("alpha", "fixture", "", "secret-a", None);
    let beta = origin.scan_in("beta", "fixture", "", "secret-a", None);
    scope::leave(1);

    assert_eq!((alpha.0, alpha.1), (42, 1));
    assert_eq!(
        (beta.0, beta.1),
        (43, 0),
        "the second warehouse must not be answered from the first"
    );
    assert_eq!(alpha.2, catalog(1, 1));
    assert_eq!(beta.2, catalog(1, 1), "each warehouse is asked");
}

/// The handle a statement shares is keyed by the bucket and the whole
/// connection identity. Each part alone makes another handle.
#[test]
fn the_handle_key_changes_with_every_part_of_the_connection() {
    let base = S3Options {
        endpoint: Some("http://origin-a".into()),
        region: Some("us-east-1".into()),
        access_key_id: Some("key-a".into()),
        secret_access_key: Some("secret-a".into()),
        path_style: true,
    };
    let key = scope::handle_key("bucket", &base);
    assert_ne!(key, scope::handle_key("another-bucket", &base));
    for other in [
        S3Options {
            endpoint: Some("http://origin-b".into()),
            ..base.clone()
        },
        S3Options {
            region: Some("eu-west-1".into()),
            ..base.clone()
        },
        S3Options {
            access_key_id: Some("key-b".into()),
            ..base.clone()
        },
        S3Options {
            secret_access_key: Some("secret-b".into()),
            ..base.clone()
        },
        S3Options {
            path_style: false,
            ..base.clone()
        },
    ] {
        assert_ne!(key, scope::handle_key("bucket", &other), "{other:?}");
    }
}

#[test]
fn handle_identity_preserves_optional_fields_and_component_boundaries() {
    let key = |region: Option<&str>, access: &str| {
        scope::handle_key(
            "bucket",
            &S3Options {
                region: region.map(str::to_owned),
                access_key_id: Some(access.to_owned()),
                ..S3Options::default()
            },
        )
    };
    assert_ne!(key(None, "access"), key(Some(""), "access"));
    assert_ne!(key(Some("a\0b"), "c"), key(Some("a"), "b\0c"));
}

#[test]
fn statement_handle_keeps_hits_and_declines_new_keys_at_capacity() {
    use std::cell::Cell;

    let options = S3Options {
        endpoint: Some("http://127.0.0.1:9".into()),
        region: Some("us-east-1".into()),
        access_key_id: Some("test".into()),
        secret_access_key: Some("test".into()),
        path_style: true,
    };
    let (sample, _) = crate::scan::open_for("s3://bucket/file", Some(&options)).unwrap();
    let opens = Cell::new(0);
    let acquire = |index: i64| {
        let key =
            scope::bound_handle_key(uuid::Uuid::nil(), index, "s3://bucket", "bucket", &options);
        scope::statement_handle(key, || {
            opens.set(opens.get() + 1);
            Ok(sample.clone())
        })
        .unwrap()
    };
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    for i in 1..=256 {
        assert!(acquire(i).is_some());
    }
    assert_eq!(opens.get(), 256);
    assert!(acquire(257).is_some());
    assert!(acquire(257).is_some());
    assert!(acquire(1).is_some());
    assert_eq!(opens.get(), 258);
    scope::leave(1);
    assert!(acquire(1).is_none());
}

/// A scan under other storage keys reads through a handle of its own: the
/// provider decides for those keys, not for the first scan's.
#[test]
fn other_storage_keys_never_read_through_the_statement_handle() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    assert_eq!(
        origin.scan_in("smoke", "key-a", "", "secret-a", None).2,
        catalog(1, 1)
    );
    let mark = origin.mark();
    let second = origin.scan_in("smoke", "key-b", "", "secret-b", None);
    scope::leave(1);

    assert_eq!(second.2, catalog(0, 1));
    let object_reads: Vec<_> = origin
        .since(mark)
        .into_iter()
        .filter(|served| !served.path.starts_with("/v1/"))
        .collect();
    assert_eq!(object_reads.len(), WALK - 2, "its metadata and manifests");
    for served in &object_reads {
        assert_eq!(served.access_key, "key-b", "read of {}", served.path);
    }
}

/// With reuse off nothing is shared, the handle inside one scan included:
/// every remote object opens a handle of its own, as before.
#[test]
fn with_reuse_off_every_remote_object_opens_its_own_handle() {
    let origin = Origin::start(table_objects(), METADATA);

    scope::set_mode(ReuseScope::Off);
    scope::enter(1);
    let before = crate::storage::test_remote_opens();
    origin.scan("", "secret-a", None);
    let opened = crate::storage::test_remote_opens() - before;
    scope::leave(1);
    assert_eq!(opened, 3, "metadata, manifest list and manifest");

    scope::set_mode(ReuseScope::Statement);
    scope::enter(2);
    let before = crate::storage::test_remote_opens();
    origin.scan("", "secret-a", None);
    let first = crate::storage::test_remote_opens() - before;
    origin.scan("", "secret-a", None);
    let again = crate::storage::test_remote_opens() - before;
    scope::leave(2);
    assert_eq!(first, 1, "one handle for the statement");
    assert_eq!(again, 1, "and none for its second scan");
}

/// The core's initial mode is the GUC's default, `statement` (2026-12-06,
/// spec 23 §9). PostgreSQL replaces it at once, since the server runs a
/// setting's assign hook with its boot value when the variable is defined;
/// the crate without a host keeps it. On a thread of its own, where no test
/// called `set_mode`, a statement shares.
#[test]
fn a_thread_that_never_ran_set_shares() {
    let second = std::thread::spawn(|| {
        let origin = Origin::start(table_objects(), METADATA);
        scope::enter(1);
        origin.scan("", "secret-a", None);
        let second = origin.scan("", "secret-a", None);
        scope::leave(1);
        second.2
    })
    .join()
    .unwrap();
    assert_eq!(
        second,
        catalog(0, 0),
        "the initial mode must be the GUC's default"
    );
}

/// The planner's load-table answer reaches the statement that runs the
/// plan (spec 23 §4): the executor's first scan of the table reads the
/// metadata at the pointer the planning walk was answered, and asks the
/// catalog nothing; its second scan takes the observation.
#[test]
fn a_planning_load_serves_the_statement_that_adopts_it() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    let planned = origin.stats_named("", "secret-a", "events");
    scope::leave_plan();
    scope::enter(1);
    scope::adopt_plan_loads();
    let first = origin.scan("", "secret-a", None);
    let second = origin.scan("", "secret-a", None);
    scope::leave(1);

    assert_eq!(planned, Some(catalog(1, 1)));
    assert_eq!(
        (first.0, first.2),
        (42, catalog(0, 0)),
        "no request: the plan's load"
    );
    assert_eq!(second.2, catalog(0, 0));
}

/// What a planning cycle loaded serves one statement at most: dropped, or
/// adopted by the statement before, it serves no later one; nor one after
/// another planning cycle, which hands over its own loads.
#[test]
fn a_planning_load_serves_one_statement_at_most() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);
    let walk = |origin: &Origin| {
        scope::enter_plan();
        origin
            .stats_named("", "secret-a", "events")
            .expect("planned");
        scope::leave_plan();
    };

    walk(&origin);
    scope::drop_plan_loads();
    scope::enter(1);
    scope::adopt_plan_loads();
    let dropped = origin.scan("", "secret-a", None).2;
    scope::leave(1);

    walk(&origin);
    scope::enter(2);
    scope::adopt_plan_loads();
    let adopted = origin.scan("", "secret-a", None).2;
    scope::leave(2);
    scope::enter(3);
    scope::adopt_plan_loads();
    let later = origin.scan("", "secret-a", None).2;
    scope::leave(3);

    walk(&origin);
    scope::enter_plan();
    scope::leave_plan();
    scope::enter(4);
    scope::adopt_plan_loads();
    let replanned = origin.scan("", "secret-a", None).2;
    scope::leave(4);

    assert_eq!(dropped, catalog(1, 1), "dropped");
    assert_eq!(adopted, catalog(0, 0), "adopted");
    assert_eq!(later, catalog(1, 1), "the next statement loads itself");
    assert_eq!(replanned, catalog(1, 1), "another cycle hands over its own");
}

/// A load belongs to one catalog, token, storage credentials and table:
/// another token or another table never finds it.
#[test]
fn a_planning_load_serves_only_its_own_key() {
    let routes = BTreeMap::from([
        (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        (OTHER_ROUTE.to_string(), METADATA.to_string()),
    ]);
    let origin = Origin::with_warehouses(table_objects(), routes, BTreeMap::new());
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    origin
        .stats_named("token-a", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    scope::enter(1);
    scope::adopt_plan_loads();
    let other_token = origin
        .scan_named("token-b", "secret-a", "events")
        .expect("b")
        .2;
    let other_secret = origin
        .scan_named("token-a", "secret-b", "events")
        .expect("s")
        .2;
    let other_table = origin
        .scan_named("token-a", "secret-a", "other")
        .expect("o")
        .2;
    let own = origin
        .scan_named("token-a", "secret-a", "events")
        .expect("own")
        .2;
    scope::leave(1);

    assert_eq!(other_token, catalog(1, 1));
    assert_eq!(other_secret.load_table, 1);
    assert_eq!(other_table.load_table, 1);
    assert_eq!(own.load_table, 0, "the plan's load serves its own key");
}

/// With `lakehouse.reuse_scope = off` a planning cycle shares nothing, so
/// it hands nothing over; nor does a statement that does not share take
/// what a sharing cycle loaded.
#[test]
fn a_planning_load_is_not_handed_over_without_sharing() {
    let origin = Origin::start(table_objects(), METADATA);

    scope::set_mode(ReuseScope::Off);
    scope::enter_plan();
    origin
        .stats_named("", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    scope::set_mode(ReuseScope::Statement);
    scope::enter(1);
    scope::adopt_plan_loads();
    let unshared_plan = origin.scan("", "secret-a", None).2;
    scope::leave(1);

    scope::enter_plan();
    origin
        .stats_named("", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    scope::set_mode(ReuseScope::Off);
    scope::enter(2);
    scope::adopt_plan_loads();
    let unshared_statement = origin.scan("", "secret-a", None).2;
    scope::leave(2);
    scope::set_mode(ReuseScope::Statement);

    assert_eq!(unshared_plan, catalog(1, 1));
    assert_eq!(unshared_statement, catalog(1, 1));
}

/// A planning cycle run by an executor (a function planned while a
/// statement runs) hands nothing over: only a cycle with no statement
/// running plans the statement that starts next.
#[test]
fn a_planning_cycle_inside_a_statement_hands_nothing_over() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter(1);
    scope::enter_plan();
    origin
        .stats_named("", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    scope::leave(1);
    scope::enter(2);
    scope::adopt_plan_loads();
    let next = origin.scan("", "secret-a", None).2;
    scope::leave(2);

    assert_eq!(next, catalog(1, 1));
}

/// A new planning cycle ends what the last one left pending at once: a
/// statement a planner runs while it evaluates a function, inside that new
/// cycle, takes nothing an earlier plan loaded.
#[test]
fn a_new_planning_cycle_ends_what_the_last_one_left() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    origin
        .stats_named("", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    scope::enter_plan();
    scope::enter(1);
    scope::adopt_plan_loads();
    let inside = origin.scan("", "secret-a", None).2;
    scope::leave(1);
    scope::leave_plan();

    assert_eq!(inside, catalog(1, 1));
}

/// A handed-over pointer whose metadata cannot be read is not the end:
/// the scan asks the catalog afresh, as it did before the handover, and
/// reads the table where the catalog points now.
#[test]
fn a_planning_load_that_fails_to_read_falls_back_to_a_fresh_load() {
    let origin = Origin::start(table_objects(), METADATA);
    scope::set_mode(ReuseScope::Statement);

    scope::enter_plan();
    origin
        .stats_named("", "secret-a", "events")
        .expect("planned");
    scope::leave_plan();
    // another engine commits and expires the planned metadata meanwhile
    origin.point(DEFAULT_ROUTE, METADATA_V2);
    origin.remove(&object_path(METADATA));
    scope::enter(1);
    scope::adopt_plan_loads();
    let read = origin.scan("", "secret-a", None);
    scope::leave(1);

    assert_eq!(read.0, 43, "the table where the catalog points now");
    assert_eq!(
        read.2.load_table, 1,
        "one fresh load after the plan's pointer failed"
    );
}
