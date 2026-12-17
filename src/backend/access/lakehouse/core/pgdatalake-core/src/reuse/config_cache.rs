//! What one backend remembers of each catalog's configuration response
//! (specs/lakehouse/23-reader-reuse.md §4): the answer to `GET /v1/config`
//! for one catalog endpoint, warehouse and bearer token, kept from one
//! statement to the next.
//!
//! A statement's first scan always loads its table afresh, and reads the
//! metadata and manifests itself; only the warehouse's configuration is
//! kept. It is not kept when it carries storage keys: a catalog that vends
//! credentials ends their life on its own schedule, and the client cannot
//! see it. A table the catalog then refuses or no longer knows drops what was
//! learned about that catalog. Nothing here is keyed by less than the
//! client's own [`statement key`](crate::session::CatalogClient): another
//! token, another warehouse or another endpoint never finds it.
//!
//! The memory belongs to the thread that asks the catalog, which under
//! PostgreSQL is the backend's: a parallel worker starts with none, and a
//! reader that asks from several threads keeps one memory per thread.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use crate::catalog::types::CatalogConfig;

thread_local! {
    /// Off until the host that defines the setting runs its assign hook
    /// with the boot value, as a host does before the first statement; the
    /// crate's own tests start from it.
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    /// What was learned, by statement key.
    static KEPT: RefCell<BTreeMap<[u8; 32], CatalogConfig>> =
        const { RefCell::new(BTreeMap::new()) };
}

/// The most catalogs one thread keeps a configuration for. Past it, all are
/// dropped together before the new one is kept: a backend that reaches it
/// has changed catalogs more often than any plan does.
const CAPACITY: usize = 256;

/// Keys whose presence in a configuration response means the catalog sends
/// storage credentials with it.
const CREDENTIAL_KEYS: [&str; 3] = [
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

/// Whether a backend keeps configuration responses (the host's setting).
/// Turning it on begins with nothing kept: what was learned before it was
/// off may be old by now, and nothing fetched while it was off replaced it.
pub(crate) fn set_enabled(on: bool) {
    let was = ENABLED.with(|cell| cell.replace(on));
    if on && !was {
        KEPT.with(|kept| kept.borrow_mut().clear());
    }
}

pub(crate) fn enabled() -> bool {
    ENABLED.with(Cell::get)
}

/// Whether a configuration response may be kept: nothing in it is a
/// credential.
pub(crate) fn cacheable(config: &CatalogConfig) -> bool {
    let credential = |key: &String| CREDENTIAL_KEYS.contains(&key.as_str());
    !config.defaults.keys().any(credential) && !config.overrides.keys().any(credential)
}

/// The table-route prefix the configuration learned for the catalog `key`
/// names: the override, else the default, as the response itself names it.
/// A client made without asking takes its route from here.
pub(crate) fn prefix(key: &[u8; 32]) -> Option<String> {
    let config = KEPT.with(|kept| kept.borrow().get(key).cloned())?;
    config
        .overrides
        .get("prefix")
        .or_else(|| config.defaults.get("prefix"))
        .cloned()
}

/// The configuration learned for the catalog `key`, when configurations are
/// kept.
pub(crate) fn config(key: &[u8; 32]) -> Option<CatalogConfig> {
    if !enabled() {
        return None;
    }
    KEPT.with(|kept| kept.borrow().get(key).cloned())
}

/// Keep the configuration learned for the catalog `key`, when it may be kept.
pub(crate) fn remember(key: [u8; 32], config: CatalogConfig) {
    if !enabled() || !cacheable(&config) {
        return;
    }
    KEPT.with(|kept| {
        let mut kept = kept.borrow_mut();
        if kept.len() >= CAPACITY && !kept.contains_key(&key) {
            kept.clear();
        }
        kept.insert(key, config);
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
        counted, table_objects, Origin, DEFAULT_ROUTE, DEFAULT_WAREHOUSE, METADATA,
    };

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
}
