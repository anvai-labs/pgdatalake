//! What one backend remembers of each catalog's configuration response
//! (specs/lakehouse/23-reader-reuse.md §4): the answer to `GET /v1/config`
//! for one catalog endpoint, warehouse and bearer token, kept from one
//! statement to the next.
//!
//! A statement's first scan loads its table afresh, or takes the answer its
//! own planning cycle received (spec 23 §4; a scan that opens at its first
//! fetch takes it later), and reads the metadata and manifests itself;
//! across statements only the warehouse's configuration is kept. It is not
//! kept when it carries storage keys: a catalog that vends credentials ends
//! their life on its own schedule, and the client cannot see it. A kept
//! configuration is used for [`MAX_AGE`] at most. A table the
//! catalog refuses or no longer knows under it drops it, and the walk asks
//! again at once (`table_reader.rs`, `load`): a catalog that moved its route is
//! followed within the statement. Nothing here is keyed by less than the
//! client's own [`statement key`](crate::table_reader::TableReader): another
//! token, another warehouse or another endpoint never finds it.
//!
//! The memory belongs to the thread that asks the catalog, which under
//! PostgreSQL is the backend's: a parallel worker starts with none, and a
//! reader that asks from several threads keeps one memory per thread.

use crate::cache::recency::RecencyMap;
use std::cell::{Cell, RefCell};
#[cfg(test)]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::catalog::types::CatalogConfig;

type Configurations = RecencyMap<[u8; 32], (Instant, Arc<CatalogConfig>)>;

thread_local! {
    /// Off until the host that defines the setting runs its assign hook
    /// with the boot value, as a host does before the first statement; the
    /// crate's own tests start from it.
    static POLICY: Cell<Policy> = const { Cell::new(Policy { enabled: false, age: MAX_AGE }) };
    /// What was learned, by statement key, and when.
    static KEPT: RefCell<Configurations> = RefCell::default();
}

/// How long a kept configuration is used. A catalog's storage settings
/// (`s3.endpoint`, `s3.region`, path style) change rarely and nothing in a
/// load-table answer says they did; this bounds how long a backend reads
/// with the old ones.
pub(crate) const MAX_AGE: Duration = Duration::from_secs(600);

/// The most catalog configurations per thread. Evict expired entries first.
const CAPACITY: usize = 256;

/// Keys whose presence in a configuration response means the catalog sends
/// storage credentials with it.
const CREDENTIAL_KEYS: [&str; 3] = [
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

/// Preserve both PostgreSQL settings across SET LOCAL and RESET.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Policy {
    enabled: bool,
    age: Duration,
}

fn apply(policy: Policy) {
    if POLICY.replace(policy) != policy {
        KEPT.with(|kept| kept.borrow_mut().clear());
        // A table answer carries storage options merged from the response.
        crate::reuse::table_answers::clear_all();
    }
}

pub(crate) fn set_enabled(enabled: bool) {
    apply(Policy {
        enabled,
        ..POLICY.get()
    });
}

pub(crate) fn set_max_age(age: Duration) {
    apply(Policy {
        age: age.min(MAX_AGE),
        ..POLICY.get()
    });
}

/// One effective lifetime for retained configurations and table answers.
pub(crate) fn max_age() -> Duration {
    let policy = POLICY.get();
    if policy.enabled {
        policy.age
    } else {
        Duration::ZERO
    }
}

/// Whether a configuration response may be kept: nothing in it is a
/// credential.
pub(crate) fn cacheable(config: &CatalogConfig) -> bool {
    CREDENTIAL_KEYS
        .iter()
        .all(|key| config.value(key).is_none())
}

/// The table-route prefix the configuration kept for the catalog `key`
/// names: the override, else the default, as the response itself names it.
/// A client made without asking takes its route from here.
pub(crate) fn prefix(key: &[u8; 32]) -> Option<String> {
    config(key)?.value("prefix").cloned()
}

/// The configuration learned for the catalog `key`, when configurations are
/// kept.
pub(crate) fn config(key: &[u8; 32]) -> Option<Arc<CatalogConfig>> {
    let age = max_age();
    if age.is_zero() {
        return None;
    }
    KEPT.with(|kept| {
        let mut kept = kept.borrow_mut();
        match kept.access(key) {
            Some((at, config)) if at.elapsed() < age => Some(config.clone()),
            Some(_) => {
                kept.remove(key);
                None
            }
            None => None,
        }
    })
}

/// When the configuration kept for the catalog `key` was learned, while it
/// may be used.
pub(crate) fn kept_at(key: &[u8; 32]) -> Option<Instant> {
    let age = max_age();
    if age.is_zero() {
        return None;
    }
    KEPT.with(|kept| {
        kept.borrow_mut()
            .get_mut(key)
            .map(|(at, _)| *at)
            .filter(|at| at.elapsed() < age)
    })
}

/// Keep the configuration learned for the catalog `key`, when it may be kept.
pub(crate) fn remember(key: [u8; 32], config: Arc<CatalogConfig>) {
    let age = max_age();
    if age.is_zero() || !cacheable(&config) {
        return;
    }
    KEPT.with(|kept| {
        let mut kept = kept.borrow_mut();
        kept.make_room(&key, CAPACITY, |(at, _)| at.elapsed() < age);
        kept.insert(key.into(), (Instant::now(), config));
    });
}

/// Drop what was learned for the catalog `key`: the catalog refused a table.
pub(crate) fn forget(key: &[u8; 32]) {
    KEPT.with(|kept| {
        kept.borrow_mut().remove(key);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reuse::meter::RequestCounters;
    use crate::reuse::scope::{self, ReuseScope};
    use crate::reuse::test_origin::{
        counted, table_objects, Answer, Origin, DEFAULT_KEY, DEFAULT_ROUTE, DEFAULT_WAREHOUSE,
        METADATA,
    };
    use crate::storage::StorageError;

    fn catalog(config: u64, load_table: u64) -> RequestCounters {
        RequestCounters {
            config,
            load_table,
            ..RequestCounters::default()
        }
    }

    /// One backend, two statements, one catalog: its config is learned once.
    /// The table itself is still loaded afresh by every statement.
    #[test]
    fn two_statements_in_one_backend_fetch_the_catalog_config_once() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        let mark = origin.mark();
        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);

        scope::enter(2);
        let second = origin.scan("", "secret-a", None).2;
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        assert_eq!(
            second,
            catalog(0, 1),
            "the second statement takes the config the first one learned, and loads the table itself"
        );
        assert_eq!(counted(&origin.since(mark), "/v1/config"), 1);
    }

    #[test]
    fn one_config_allocation_serves_batch_and_later_eligible_statements() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);
        let client = || origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        let mark = origin.mark();
        scope::enter_plan();
        let (first, asked) = client().lent_config().unwrap();
        assert!(asked);
        let reader = client();
        let lookup = reader.pending_lookup([7; 32]).unwrap();
        let answer = reader.catalog().load_table(&["analytics"], "events");
        lookup.keep(answer);
        let batch = scope::take_batched_load(&[7; 32]).unwrap();
        scope::leave_plan();
        assert!(batch.answer.is_ok());
        assert!(!batch.fresh_config);
        assert!(Arc::ptr_eq(&first, &batch.config));

        scope::enter(92);
        let (later, asked) = client().lent_config().unwrap();
        scope::leave(92);
        assert!(!asked);
        assert!(Arc::ptr_eq(&first, &later));
        assert_eq!(counted(&origin.since(mark), "/v1/config"), 1);

        set_max_age(Duration::ZERO);
        scope::enter(93);
        let (fresh, asked) = client().lent_config().unwrap();
        let (lent, again) = client().lent_config().unwrap();
        scope::leave(93);
        assert!(asked && !again);
        assert!(!Arc::ptr_eq(&first, &fresh));
        assert!(Arc::ptr_eq(&fresh, &lent));
        assert_eq!(counted(&origin.since(mark), "/v1/config"), 2);
        set_max_age(MAX_AGE);
    }

    #[test]
    fn a_credential_in_either_map_excludes_the_whole_configuration() {
        for key in CREDENTIAL_KEYS {
            let mut cfg: CatalogConfig = serde_json::from_str("{}").unwrap();
            assert!(cacheable(&cfg));
            cfg.defaults.insert(key.into(), "fixture".into());
            assert!(!cacheable(&cfg));
            cfg.overrides.insert(key.into(), String::new());
            assert!(!cacheable(&cfg));
            cfg.defaults.clear();
            assert!(!cacheable(&cfg));
        }
    }

    #[test]
    fn effective_config_lifetime_respects_both_controls_in_either_order() {
        set_enabled(false);
        set_max_age(Duration::from_secs(45));
        assert_eq!(max_age(), Duration::ZERO);
        set_enabled(true);
        assert_eq!(max_age(), Duration::from_secs(45));
        set_max_age(Duration::ZERO);
        set_enabled(false);
        set_enabled(true);
        assert_eq!(max_age(), Duration::ZERO);
        set_max_age(Duration::MAX);
        assert_eq!(max_age(), MAX_AGE);
    }

    /// The control: with the cache off, every statement asks the catalog.
    #[test]
    fn with_the_cache_off_every_statement_fetches_the_config() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(false);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        scope::enter(2);
        let second = origin.scan("", "secret-a", None).2;
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        assert_eq!(second, catalog(1, 1));
    }

    /// A catalog that vends storage keys with its config: their life is the
    /// server's to end, and no client can tell when, so nothing is kept.
    #[test]
    fn a_config_that_carries_storage_keys_is_never_cached() {
        let origin = Origin::start(table_objects(), METADATA);
        origin.vend(DEFAULT_WAREHOUSE);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        scope::enter(2);
        let second = origin.scan("", "secret-a", None).2;
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        assert_eq!(second, catalog(1, 1));
    }

    /// A table the catalog refuses or no longer knows: whatever the backend
    /// learned about that catalog is dropped, and the next statement asks.
    #[test]
    fn a_failed_table_load_forgets_the_config() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);

        origin.drop_route(DEFAULT_ROUTE);
        scope::enter(2);
        let failed = origin.scan_named("", "secret-a", "events");
        scope::leave(2);

        origin.point(DEFAULT_ROUTE, METADATA);
        scope::enter(3);
        let third = origin.scan("", "secret-a", None).2;
        scope::leave(3);

        assert_eq!(first, catalog(1, 1));
        assert!(failed.is_none(), "the catalog no longer knows the table");
        assert_eq!(
            third,
            catalog(1, 1),
            "the config is asked for again after the failed load"
        );
    }

    /// A grant the catalog revokes: the refused load drops what was learned,
    /// and the statement after it asks again.
    #[test]
    fn a_refused_table_load_forgets_the_config() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);

        origin.refuse(DEFAULT_ROUTE);
        scope::enter(2);
        let refused = origin.scan_named("", "secret-a", "events");
        scope::leave(2);
        origin.admit(DEFAULT_ROUTE);

        scope::enter(3);
        let third = origin.scan("", "secret-a", None).2;
        scope::leave(3);

        assert_eq!(first, catalog(1, 1));
        assert!(refused.is_none(), "the catalog refuses the table");
        assert_eq!(
            third,
            catalog(1, 1),
            "the config is asked for again after the refusal"
        );
    }

    /// Only a route the catalog does not know is asked about again: a
    /// refusal (403) or a catalog in trouble (503) under a kept config costs
    /// the one load-table request it always cost, and no second walk.
    #[test]
    fn only_a_missing_route_is_asked_about_again() {
        for status in [403, 503] {
            let origin = Origin::start(table_objects(), METADATA);
            scope::set_mode(ReuseScope::Statement);
            set_enabled(true);

            scope::enter(1);
            let first = origin.scan("", "secret-a", None).2;
            scope::leave(1);
            origin.fail(DEFAULT_ROUTE, status);
            let mark = origin.mark();
            scope::enter(2);
            let failed = origin.scan_named("", "secret-a", "events");
            scope::leave(2);
            let served = origin.since(mark);
            let configs = served
                .iter()
                .filter(|s| s.path.starts_with("/v1/config"))
                .count();
            let loads = served.iter().filter(|s| s.path == DEFAULT_ROUTE).count();

            assert_eq!(first, catalog(1, 1));
            assert!(failed.is_none(), "{status} fails the walk");
            assert_eq!((configs, loads), (0, 1), "{status} is not retried");
        }
    }

    /// A table the catalog does not know, under a config the walk asked for
    /// itself, fails at once: asking again would bring the same answer.
    /// Setting off or on, nothing kept, the walk costs what it always did.
    #[test]
    fn a_missing_table_under_a_fresh_config_is_not_retried() {
        for on in [false, true] {
            let origin = Origin::start(table_objects(), METADATA);
            scope::set_mode(ReuseScope::Statement);
            set_enabled(!on);
            set_enabled(on);
            origin.drop_route(DEFAULT_ROUTE);
            let mark = origin.mark();
            scope::enter(1);
            let failed = origin.scan_named("", "secret-a", "events");
            scope::leave(1);
            let served = origin.since(mark);
            let configs = served
                .iter()
                .filter(|s| s.path.starts_with("/v1/config"))
                .count();
            let loads = served.iter().filter(|s| s.path == DEFAULT_ROUTE).count();

            assert!(failed.is_none(), "the table is gone (setting {on})");
            assert_eq!((configs, loads), (1, 1), "no retry (setting {on})");
        }
    }

    // TableReader::load wraps the REST error in StorageError::Config.
    // Compare the complete missing-table answer, including its route.
    fn reports_missing_table(error: &StorageError, endpoint: &str) -> bool {
        let expected = crate::catalog::rest::RestError::NotFound(format!(
            "GET {endpoint}{DEFAULT_ROUTE} -> {}",
            reqwest::StatusCode::NOT_FOUND
        ))
        .to_string();
        matches!(error, StorageError::Config(message) if message == &expected)
    }

    #[test]
    fn status_digits_in_the_authority_do_not_change_the_load_error() {
        // Replay the port collision without reserving a particular listener.
        let endpoint = "http://127.0.0.1:41503";
        let load = StorageError::Config(format!(
            "REST catalog object not found: GET {endpoint}{DEFAULT_ROUTE} -> 404 Not Found"
        ));
        assert!(reports_missing_table(&load, endpoint), "{load}");

        let endpoint = "http://127.0.0.1:41404";
        let config = StorageError::Config(format!(
            "REST catalog HTTP error: GET {endpoint}/v1/config?warehouse=*** -> 503 Service Unavailable"
        ));
        assert!(!reports_missing_table(&config, endpoint), "{config}");
    }

    /// A missing route whose second config request fails reports the
    /// catalog's first answer, the missing table, not the config failure.
    #[test]
    fn a_failed_second_config_request_keeps_the_load_error() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        origin.drop_route(DEFAULT_ROUTE);
        origin.script("/v1/config", Answer::Status(503));
        let mark = origin.mark();
        scope::enter(2);
        let error = origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
            .scan_table(&["analytics"], "events", None, None)
            .map(|_| ())
            .expect_err("the table is gone");
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        let served = origin.since(mark);
        let responses: Vec<_> = served
            .iter()
            .map(|r| (r.method.as_str(), r.path.as_str(), r.status))
            .collect();
        assert_eq!(
            responses,
            [("GET", DEFAULT_ROUTE, 404), ("GET", "/v1/config", 503)]
        );
        assert!(reports_missing_table(&error, &origin.endpoint), "{error}");
    }

    /// The config belongs to one catalog and bearer token: another token
    /// learns its own.
    #[test]
    fn another_token_learns_its_own_config() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let learned = origin.scan("token-a", "secret-a", None).2;
        scope::leave(1);
        scope::enter(2);
        let other = origin.scan("token-b", "secret-a", None).2;
        let again = origin.scan("token-a", "secret-a", None).2;
        scope::leave(2);

        assert_eq!(learned, catalog(1, 1));
        assert_eq!(other, catalog(1, 1));
        assert_eq!(again, catalog(0, 1));
    }

    /// A kept configuration names the table route as well: a client made for
    /// the next statement loads through the catalog's prefix without asking.
    #[test]
    fn a_kept_config_names_the_table_route_of_the_next_statement() {
        let routes = BTreeMap::from([(
            "/v1/site/namespaces/analytics/tables/events".to_string(),
            METADATA.to_string(),
        )]);
        let prefixes = BTreeMap::from([(DEFAULT_WAREHOUSE.to_string(), "site".to_string())]);
        let origin = Origin::with_warehouses(table_objects(), routes, prefixes);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None);
        scope::leave(1);
        scope::enter(2);
        let second = origin.scan("", "secret-a", None);
        scope::leave(2);

        assert_eq!(
            (first.0, first.2),
            (42, catalog(1, 1)),
            "the first statement asks, and loads through the prefix"
        );
        assert_eq!(
            (second.0, second.2),
            (42, catalog(0, 1)),
            "the next statement finds the table through the kept config's route"
        );
    }

    /// Off, the catalog is asked afresh. What was kept before may be old by
    /// the time the setting is on again, so on again begins with nothing.
    #[test]
    fn turning_the_setting_on_again_begins_with_nothing_kept() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        set_enabled(false);
        scope::enter(2);
        let between = origin.scan("", "secret-a", None).2;
        scope::leave(2);
        set_enabled(true);
        scope::enter(3);
        let after = origin.scan("", "secret-a", None).2;
        scope::leave(3);
        scope::enter(4);
        let next = origin.scan("", "secret-a", None).2;
        scope::leave(4);

        assert_eq!(first, catalog(1, 1));
        assert_eq!(between, catalog(1, 1));
        assert_eq!(
            after,
            catalog(1, 1),
            "nothing kept before the setting was off is taken after it is on again"
        );
        assert_eq!(next, catalog(0, 1));
    }

    /// The catalog moves its route (a warehouse recreated under a new id):
    /// the kept config names the old prefix, the load finds nothing there,
    /// and the walk asks again and loads at the new one, in the same
    /// statement. The old code asked on every statement and never failed.
    #[test]
    fn a_moved_route_is_followed_within_the_statement() {
        let old = "/v1/p1/namespaces/analytics/tables/events".to_string();
        let new = "/v1/p2/namespaces/analytics/tables/events".to_string();
        let routes = BTreeMap::from([(old.clone(), METADATA.to_string())]);
        let prefixes = BTreeMap::from([(DEFAULT_WAREHOUSE.to_string(), "p1".to_string())]);
        let origin = Origin::with_warehouses(table_objects(), routes, prefixes);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None);
        scope::leave(1);
        origin.set_prefix(DEFAULT_WAREHOUSE, Some("p2"));
        origin.drop_route(&old);
        origin.point(&new, METADATA);
        scope::enter(2);
        let moved = origin.scan_named("", "secret-a", "events");
        scope::leave(2);
        scope::enter(3);
        let after = origin.scan("", "secret-a", None);
        scope::leave(3);

        assert_eq!((first.0, first.2), (42, catalog(1, 1)));
        let moved = moved.expect("the statement follows the moved route");
        assert_eq!(
            (moved.0, moved.2),
            (42, catalog(1, 2)),
            "one load at the old route, then the config and a load at the new one"
        );
        assert_eq!(
            (after.0, after.2),
            (42, catalog(0, 1)),
            "the new config is kept"
        );
    }

    /// Off, nothing kept routes a walk: a prefix learned before the setting
    /// was turned off is not used after the catalog stopped naming one.
    #[test]
    fn with_the_setting_off_no_kept_route_is_used() {
        let routes = BTreeMap::from([
            (
                "/v1/p1/namespaces/analytics/tables/events".to_string(),
                METADATA.to_string(),
            ),
            (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        ]);
        let prefixes = BTreeMap::from([(DEFAULT_WAREHOUSE.to_string(), "p1".to_string())]);
        let origin = Origin::with_warehouses(table_objects(), routes, prefixes);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        set_enabled(false);
        origin.set_prefix(DEFAULT_WAREHOUSE, None);
        origin.drop_route("/v1/p1/namespaces/analytics/tables/events");
        scope::enter(2);
        let off = origin.scan_named("", "secret-a", "events");
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        let off = off.expect("the walk routes by the config it asked for");
        assert_eq!(off.2, catalog(1, 1));
    }

    /// The catalog stops naming a route prefix: the walk that found the
    /// kept one stale asks again, and the fresh response, which names none,
    /// routes the load. A prefix is never left over from an older response.
    #[test]
    fn a_route_the_catalog_stops_naming_is_dropped() {
        let old = "/v1/p1/namespaces/analytics/tables/events";
        let routes = BTreeMap::from([
            (old.to_string(), METADATA.to_string()),
            (DEFAULT_ROUTE.to_string(), METADATA.to_string()),
        ]);
        let prefixes = BTreeMap::from([(DEFAULT_WAREHOUSE.to_string(), "p1".to_string())]);
        let origin = Origin::with_warehouses(table_objects(), routes, prefixes);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        origin.set_prefix(DEFAULT_WAREHOUSE, None);
        origin.drop_route(old);
        scope::enter(2);
        let unprefixed = origin.scan_named("", "secret-a", "events");
        scope::leave(2);

        assert_eq!(first, catalog(1, 1));
        let unprefixed = unprefixed.expect("the fresh response's route is used");
        assert_eq!(unprefixed.2, catalog(1, 2));
    }

    #[test]
    fn config_ttl_changes_fence_old_answers_and_respect_the_switch() {
        use crate::ffi::pg_datalake_core_catalog_config_ttl_set as ttl;
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);
        let scan = |n| {
            scope::enter(n);
            let counters = origin.scan("", "secret-a", None).2;
            scope::leave(n);
            counters
        };
        assert_eq!(scan(1), catalog(1, 1));
        assert_eq!(scan(2), catalog(0, 1));
        ttl(10_000);
        assert_eq!(scan(3), catalog(1, 1));
        ttl(10_000);
        assert_eq!(scan(4), catalog(0, 1));
        ttl(0);
        assert_eq!(scan(5), catalog(1, 1));
        assert_eq!(scan(6), catalog(1, 1));
        ttl(600_000);
        assert_eq!(scan(7), catalog(1, 1));
        set_enabled(false);
        ttl(30_000);
        assert_eq!(scan(8), catalog(1, 1));
        assert_eq!(scan(9), catalog(1, 1));
        set_max_age(MAX_AGE);
    }

    /// A kept config is used for `MAX_AGE` at most: past it the next
    /// statement asks again.
    #[test]
    fn a_kept_config_expires() {
        let origin = Origin::start(table_objects(), METADATA);
        scope::set_mode(ReuseScope::Statement);
        set_enabled(true);
        set_max_age(Duration::from_secs(30));

        scope::enter(1);
        let first = origin.scan("", "secret-a", None).2;
        scope::leave(1);
        KEPT.with(|kept| {
            let mut entries = kept.borrow_mut();
            assert_eq!(entries.len(), 1);
            for (born, _) in entries.values_mut() {
                *born -= Duration::from_secs(31);
            }
        });
        scope::enter(2);
        let second = origin.scan("", "secret-a", None).2;
        scope::leave(2);
        set_max_age(MAX_AGE);

        assert_eq!(first, catalog(1, 1));
        assert_eq!(
            second,
            catalog(1, 1),
            "an expired config is asked for again"
        );
        assert_eq!(MAX_AGE, std::time::Duration::from_secs(600));
    }
}
