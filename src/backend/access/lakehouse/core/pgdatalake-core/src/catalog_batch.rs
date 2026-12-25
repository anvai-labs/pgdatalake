//! One query level's table lookups made together
//! (specs/lakehouse/23-reader-reuse.md §4, "Concurrent table lookups"): the
//! load-table requests its statistics walks would make one after another, in
//! flight at once.
//!
//! The host names a level's tables where its walks begin. Each
//! lookup is the one the cycle's statistics walk would make: the same client,
//! catalog route, bearer token, configuration and storage options, and one
//! counted request per completed exchange. Only the waiting overlaps. The
//! answers stay in the planning cycle's scope; each walk takes its table's
//! answer once and asks the catalog for nothing more. A refusal or a 404 is
//! kept too, and the walk treats it as its own request's answer, as it would
//! have under the same configuration: a refusal is final, a 404 is final for
//! the lookup that asked for the configuration itself and is followed as a
//! moved route by the others. A walk that finds the configuration renewed
//! since (another walk followed a moved route) loads afresh under the new
//! one. A table whose lookup was cancelled or never sent is looked up by its
//! walk as before. When the configuration cannot be had, no batch is sent:
//! the walks ask as before, after the one configuration request the batch
//! made.
//!
//! The requests run on a current-thread runtime on the calling thread, which
//! under PostgreSQL is the backend's: the request ledger's capture and the
//! read profile stay on that thread, and every request has ended, answered or
//! dropped, before control returns to the host. The host's interrupt probe
//! drops the whole wave.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};

use crate::storage::{wait_for_read, ReadInterrupt, S3ClientOptions, StorageError};
use crate::table_reader::{PendingLookup, TableReader};

/// The most lookups one batch has in flight: `lakehouse.catalog_concurrency`'s
/// ceiling.
pub(crate) const MAX_CONCURRENCY: usize = 32;

/// One table to look up, with the breadth of a statistics walk's arguments.
pub(crate) struct Lookup {
    pub(crate) endpoint: String,
    pub(crate) warehouse: String,
    pub(crate) token: String,
    pub(crate) s3: S3ClientOptions,
    pub(crate) namespace: Vec<String>,
    pub(crate) table: String,
}

/// What one batch did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    /// Lookups sent.
    pub(crate) asked: usize,
    /// Lookups the catalog answered (refusals are kept for their walks too).
    pub(crate) answered: usize,
    /// The batch's wall time, configuration included.
    pub(crate) wall: Duration,
}

/// A lookup that will be sent: its client, and what it is asked under.
struct Ready {
    client: TableReader,
    pending: PendingLookup,
    namespace: Vec<String>,
    table: String,
}

/// Whether a batch would be sent now: a sharing planning cycle is open and
/// no statement is running. The host asks before naming its tables.
pub(crate) fn open() -> bool {
    TableReader::batch_open()
}

/// Look up `lookups` together, at most `concurrency` at a time, and keep each
/// answer for the walk of the current planning cycle that reaches its table.
///
/// Nothing is sent outside a sharing planning cycle, for fewer than two
/// tables, or at a concurrency of one: the walks then ask one after another,
/// as they always did. A table the cycle already holds an answer for, a
/// repeated table, a client that shares nothing (a token provider) and a
/// lookup whose client or configuration cannot be had are left to their walk.
///
/// The error is the host's interruption, after every request has ended; no
/// answer of an interrupted batch is kept.
pub(crate) fn load_all(
    lookups: &[Lookup],
    concurrency: usize,
    interrupt: Option<&ReadInterrupt>,
) -> Result<Report, StorageError> {
    let started = Instant::now();
    let concurrency = concurrency.clamp(1, MAX_CONCURRENCY);
    if concurrency < 2 || !open() {
        return Ok(Report::default());
    }
    let ready = prepare(lookups);
    if ready.len() < 2 {
        return Ok(Report {
            wall: started.elapsed(),
            ..Report::default()
        });
    }
    let _profile = crate::read_profile::Timer::new(|p| &mut p.catalog_ns);
    // no client: each walk asks for itself
    let Ok(http) = crate::catalog::rest::RestCatalog::batch_client() else {
        return Ok(Report::default());
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| StorageError::Config(format!("start catalog batch runtime: {e}")))?;
    let wave = stream::iter(ready.iter().map(|item| {
        let http = &http;
        async move {
            let namespace: Vec<&str> = item.namespace.iter().map(String::as_str).collect();
            let answer = item
                .client
                .catalog()
                .load_table_async(http, &namespace, &item.table)
                .await;
            (item, answer)
        }
    }))
    .buffer_unordered(concurrency)
    .collect::<Vec<_>>();
    let answers = runtime.block_on(wait_for_read(interrupt, wave))?;
    let mut answered = 0;
    for (item, answer) in answers {
        answered += usize::from(answer.is_ok());
        item.pending.keep(answer);
    }
    Ok(Report {
        asked: ready.len(),
        answered,
        wall: started.elapsed(),
    })
}

/// The lookups worth sending, each with its client. Which ones is decided
/// first, without a request: fewer than two leave every table to its walk.
/// Their clients are then made one after another so the first one through a
/// catalog fetches its configuration and lends it, with its route prefix, to
/// the next: the order the walks would follow.
fn prepare(lookups: &[Lookup]) -> Vec<Ready> {
    let mut seen = BTreeSet::new();
    let mut chosen = Vec::with_capacity(lookups.len());
    for lookup in lookups {
        let Ok(client) = TableReader::new(
            &lookup.endpoint,
            &lookup.warehouse,
            &lookup.token,
            &lookup.s3,
        ) else {
            continue;
        };
        let namespace: Vec<&str> = lookup.namespace.iter().map(String::as_str).collect();
        let Some(key) = client.batch_key(&namespace, &lookup.table) else {
            continue;
        };
        if !seen.insert(key) {
            continue;
        }
        chosen.push((lookup, key));
    }
    if chosen.len() < 2 {
        return Vec::new();
    }
    let mut ready = Vec::with_capacity(chosen.len());
    for (lookup, key) in chosen {
        let Ok(client) = TableReader::new(
            &lookup.endpoint,
            &lookup.warehouse,
            &lookup.token,
            &lookup.s3,
        ) else {
            continue;
        };
        // A configuration that cannot be had would be asked for again by
        // every walk: send no batch, so the walks pay what they paid before.
        let Ok(pending) = client.pending_lookup(key) else {
            return Vec::new();
        };
        ready.push(Ready {
            client,
            pending,
            namespace: lookup.namespace.clone(),
            table: lookup.table.clone(),
        });
    }
    ready
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::{load_all, Lookup, Report};
    use crate::reuse::meter::{begin_capture, end_capture, RequestCounters};
    use crate::reuse::scope::{self, ReuseScope};
    use crate::reuse::test_origin::{
        table_objects, Answer, Origin, DEFAULT_KEY, DEFAULT_WAREHOUSE, METADATA,
    };
    use crate::storage::{ReadCancellation, ReadInterrupt, S3ClientOptions};

    const TABLES: [&str; 3] = ["a", "b", "c"];

    fn route(table: &str) -> String {
        format!("/v1/namespaces/analytics/tables/{table}")
    }

    fn origin() -> Origin {
        Origin::with_warehouses(
            table_objects(),
            TABLES
                .iter()
                .map(|table| (route(table), METADATA.to_string()))
                .collect(),
            BTreeMap::new(),
        )
    }

    /// The lookup a statistics walk through `Origin::client_in` would make.
    fn lookup(origin: &Origin, table: &str) -> Lookup {
        Lookup {
            endpoint: origin.endpoint.clone(),
            warehouse: DEFAULT_WAREHOUSE.into(),
            token: String::new(),
            s3: S3ClientOptions {
                endpoint: Some(origin.endpoint.clone()),
                region: Some("us-east-1".into()),
                access_key_id: Some(DEFAULT_KEY.into()),
                secret_access_key: Some("secret-a".into()),
                path_style: true,
            },
            namespace: vec!["analytics".into()],
            table: table.into(),
        }
    }

    fn lookups(origin: &Origin) -> Vec<Lookup> {
        TABLES.iter().map(|table| lookup(origin, table)).collect()
    }

    fn catalog(config: u64, load_table: u64) -> RequestCounters {
        RequestCounters {
            config,
            load_table,
            list_tables: 0,
        }
    }

    /// The batch and the walks of one planning cycle, each with the catalog
    /// requests it made.
    fn plan(origin: &Origin, width: usize) -> (Report, RequestCounters, Vec<RequestCounters>) {
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(false);
        scope::enter_plan();
        begin_capture();
        let report = load_all(&lookups(origin), width, None).unwrap();
        let batch = end_capture();
        let walks = TABLES
            .iter()
            .map(|table| origin.stats_named("", "secret-a", table).unwrap())
            .collect();
        scope::leave_plan();
        scope::drop_plan_loads();
        (report, batch, walks)
    }

    /// The batch asks for every table once and the walks then ask for
    /// nothing: the statement's requests are the serial walks' own, sent
    /// together.
    #[test]
    fn a_batch_makes_the_walks_requests_and_the_walks_make_none() {
        let serial = plan(&origin(), 1);
        assert_eq!(serial.0, Report::default());
        assert_eq!(serial.1, catalog(0, 0));
        assert_eq!(serial.2, [catalog(1, 1), catalog(0, 1), catalog(0, 1)]);

        let (report, batch, walks) = plan(&origin(), 8);
        assert_eq!((report.asked, report.answered), (3, 3));
        assert_eq!(batch, catalog(1, 3));
        assert_eq!(walks, [catalog(0, 0); 3]);
    }

    /// A batch leaves out the tables somebody holds an answer for: an
    /// earlier batch or a walk of the cycle, or the backend.
    #[test]
    fn a_batch_asks_for_no_table_that_is_answered_already() {
        use crate::reuse::table_answers;
        let origin = origin();
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(true);
        table_answers::clear();
        table_answers::set_max_age(table_answers::DEFAULT_AGE);
        let batch = || {
            begin_capture();
            let report = load_all(&lookups(&origin), 8, None).unwrap();
            (report.asked, end_capture())
        };
        scope::enter_plan();
        assert_eq!(batch(), (3, catalog(1, 3)));
        assert_eq!(batch(), (0, catalog(0, 0)), "an earlier batch");
        for table in TABLES {
            origin.stats_named("", "secret-a", table).unwrap();
        }
        table_answers::clear();
        assert_eq!(batch(), (0, catalog(0, 0)), "the cycle's walks");
        scope::leave_plan();
        scope::drop_plan_loads();

        scope::enter_plan();
        for table in TABLES {
            origin.stats_named("", "secret-a", table).unwrap();
        }
        scope::leave_plan();
        scope::drop_plan_loads();
        scope::enter_plan();
        let kept = batch();
        scope::leave_plan();
        scope::drop_plan_loads();
        table_answers::set_max_age(Duration::ZERO);
        table_answers::clear();
        assert_eq!(kept, (0, catalog(0, 0)), "the backend");
    }

    /// A commit sent while a batch is out ends its answers: they are kept
    /// under the count read before the batch was sent.
    #[test]
    fn a_commit_during_the_batch_ends_its_answers() {
        use crate::reuse::table_answers;
        let origin = origin();
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(true);
        table_answers::clear();
        table_answers::set_max_age(table_answers::DEFAULT_AGE);
        let kept = |held: bool| {
            let (send, holds) = mpsc::channel();
            let epoch = table_answers::shared_epoch();
            let committer = held.then(|| {
                origin.script(
                    &route(TABLES[0]),
                    Answer::HoldFor(Duration::from_secs(10), send),
                );
                std::thread::spawn(move || {
                    let release = holds.recv().unwrap();
                    epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    release.send(()).unwrap();
                })
            });
            scope::enter_plan();
            assert_eq!(
                load_all(&lookups(&origin), 8, None).unwrap().answered,
                3,
                "held {held}"
            );
            if let Some(committer) = committer {
                committer.join().unwrap();
            }
            for table in TABLES {
                origin.stats_named("", "secret-a", table).unwrap();
            }
            scope::leave_plan();
            scope::drop_plan_loads();
            let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
            TABLES.map(|table| {
                let key = client.observation_key(&["analytics"], table).unwrap();
                scope::as_statement(9, || table_answers::holds(&key))
            })
        };
        let during = kept(true);
        let after = kept(false);
        table_answers::set_max_age(Duration::ZERO);
        table_answers::clear();
        crate::reuse::config_cache::set_enabled(false);
        assert_eq!(during, [false; 3]);
        assert_eq!(after, [true; 3]);
    }

    /// Every lookup is in flight before the first is answered.
    #[test]
    fn the_lookups_are_in_flight_together() {
        let origin = origin();
        let (held, holds) = mpsc::channel();
        for table in TABLES {
            origin.script(&route(table), Answer::Hold(held.clone()));
        }
        drop(held);
        // Release nothing until all three are held, or until it is clear
        // they never will be; then release whatever arrives.
        let releaser = std::thread::spawn(move || {
            let mut releases = Vec::new();
            while releases.len() < TABLES.len() {
                match holds.recv_timeout(Duration::from_secs(3)) {
                    Ok(release) => releases.push(release),
                    Err(_) => break,
                }
            }
            let together = releases.len();
            for release in releases.drain(..) {
                let _ = release.send(());
            }
            while let Ok(release) = holds.recv_timeout(Duration::from_secs(15)) {
                let _ = release.send(());
            }
            together
        });
        let (report, _, walks) = plan(&origin, 8);
        drop(origin);
        assert_eq!((report.asked, report.answered), (3, 3));
        assert_eq!(walks, [catalog(0, 0); 3]);
        assert_eq!(releaser.join().unwrap(), TABLES.len());
    }

    /// Catalog requests the origin served since `mark`: (config, load-table).
    fn catalog_since(origin: &Origin, mark: usize) -> (usize, usize) {
        let served = origin.since(mark);
        let config = served.iter().filter(|r| r.path == "/v1/config").count();
        let loads = served
            .iter()
            .filter(|r| r.path.starts_with("/v1/") && r.path.contains("/namespaces/"))
            .count();
        (config, loads)
    }

    /// One planning cycle over `tables` at `width`, its walks run in order:
    /// whether each walk succeeded, and the catalog requests of the cycle.
    fn cycle(
        origin: &Origin,
        tables: &[&str],
        width: usize,
        keep_config: bool,
    ) -> (Vec<bool>, (usize, usize)) {
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(keep_config);
        scope::enter_plan();
        let mark = origin.mark();
        let lookups: Vec<Lookup> = tables.iter().map(|table| lookup(origin, table)).collect();
        let _ = load_all(&lookups, width, None);
        let walked = tables
            .iter()
            .map(|table| origin.stats_named("", "secret-a", table).is_some())
            .collect();
        let requests = catalog_since(origin, mark);
        scope::leave_plan();
        scope::drop_plan_loads();
        crate::reuse::config_cache::set_enabled(false);
        (walked, requests)
    }

    /// A table the catalog refuses in the batch is not asked for again: its
    /// walk fails with the batch's answer, as it would have with its own, and
    /// the other tables' answers serve their walks.
    #[test]
    fn a_refused_lookup_is_the_walks_answer() {
        let refused = || {
            let origin = origin();
            origin.fail(&route("b"), 503);
            origin
        };
        let serial = cycle(&refused(), &TABLES, 1, false);
        let batched = cycle(&refused(), &TABLES, 8, false);
        assert_eq!(serial, (vec![true, false, true], (1, 3)));
        assert_eq!(batched, serial);
    }

    /// A table the catalog does not know costs what it cost the walks, first
    /// or not: the 404 is final for the lookup that asked for the
    /// configuration itself and followed as a moved route by the others,
    /// under a fresh configuration and under one the backend kept.
    #[test]
    fn a_missing_table_costs_what_it_cost_the_walks() {
        for missing_table in ["a", "b"] {
            for keep in [false, true] {
                let run = |width| {
                    let origin = Origin::with_warehouses(
                        table_objects(),
                        TABLES
                            .iter()
                            .filter(|table| **table != missing_table)
                            .map(|table| (route(table), METADATA.to_string()))
                            .collect(),
                        BTreeMap::new(),
                    );
                    if keep {
                        // the backend already holds the configuration
                        crate::reuse::config_cache::set_enabled(true);
                        scope::enter_plan();
                        let _ = origin.stats_named("", "secret-a", "c");
                        scope::leave_plan();
                        scope::drop_plan_loads();
                    }
                    cycle(&origin, &TABLES, width, keep)
                };
                let serial = run(1);
                let batched = run(8);
                let note = format!("missing {missing_table}, keep {keep}");
                assert_eq!(
                    serial.0,
                    TABLES.map(|table| table != missing_table),
                    "{note}"
                );
                assert_eq!(batched, serial, "{note}");
            }
        }
    }

    /// A route the catalog moved since the backend kept its configuration:
    /// every walk still succeeds. The first walk follows the moved route as
    /// before; each further table of the catalog costs the batch's load at
    /// the old route on top of the walks' own requests.
    #[test]
    fn a_moved_route_costs_one_more_load_per_further_table() {
        let old = |table: &str| format!("/v1/p1/namespaces/analytics/tables/{table}");
        let new = |table: &str| format!("/v1/p2/namespaces/analytics/tables/{table}");
        let run = |width| {
            let origin = Origin::with_warehouses(
                table_objects(),
                TABLES
                    .iter()
                    .map(|table| (old(table), METADATA.to_string()))
                    .collect(),
                BTreeMap::from([(DEFAULT_WAREHOUSE.to_string(), "p1".to_string())]),
            );
            // the backend keeps the configuration naming p1
            crate::reuse::config_cache::set_enabled(true);
            scope::enter_plan();
            assert!(origin.stats_named("", "secret-a", "c").is_some());
            scope::leave_plan();
            scope::drop_plan_loads();
            origin.set_prefix(DEFAULT_WAREHOUSE, Some("p2"));
            for table in TABLES {
                origin.drop_route(&old(table));
                origin.point(&new(table), METADATA);
            }
            cycle(&origin, &TABLES, width, true)
        };
        let serial = run(1);
        let batched = run(8);
        assert_eq!(serial, (vec![true; 3], (1, 4)));
        assert_eq!(batched, (vec![true; 3], (1, 4 + TABLES.len() - 1)));
    }

    /// When the configuration cannot be had, no batch is sent: the walks ask
    /// as before, after the batch's one configuration request.
    #[test]
    fn a_failing_configuration_sends_no_batch() {
        let origin = origin();
        for _ in 0..=TABLES.len() {
            origin.script("/v1/config", Answer::Status(503));
        }
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(false);
        scope::enter_plan();
        let mark = origin.mark();
        let report = load_all(&lookups(&origin), 8, None).unwrap();
        let batch = catalog_since(&origin, mark);
        let walked: Vec<bool> = TABLES
            .iter()
            .map(|table| origin.stats_named("", "secret-a", table).is_some())
            .collect();
        let all = catalog_since(&origin, mark);
        scope::leave_plan();
        scope::drop_plan_loads();
        assert_eq!((report.asked, report.answered), (0, 0));
        assert_eq!(batch, (1, 0));
        assert_eq!(walked, [false; 3]);
        assert_eq!(all, (1 + TABLES.len(), 0));
    }

    /// Outside a planning cycle, at a width of one, or for one table,
    /// nothing is sent and every walk asks for itself.
    #[test]
    fn no_batch_outside_a_cycle_at_width_one_or_for_one_table() {
        let origin = origin();
        scope::set_mode(ReuseScope::Statement);
        let mark = origin.mark();
        assert_eq!(
            load_all(&lookups(&origin), 8, None).unwrap(),
            Report::default()
        );
        scope::enter_plan();
        assert_eq!(
            load_all(&lookups(&origin), 1, None).unwrap(),
            Report::default()
        );
        assert_eq!(load_all(&lookups(&origin)[..1], 8, None).unwrap().asked, 0);
        scope::leave_plan();
        scope::drop_plan_loads();
        assert_eq!(origin.since(mark), []);
    }

    /// With `lakehouse.reuse_scope = off` the planning cycle shares nothing,
    /// so a batch would serve no walk: nothing is sent.
    #[test]
    fn no_batch_when_the_cycle_does_not_share() {
        let origin = origin();
        scope::set_mode(ReuseScope::Off);
        scope::enter_plan();
        let mark = origin.mark();
        let report = load_all(&lookups(&origin), 8, None).unwrap();
        scope::leave_plan();
        scope::drop_plan_loads();
        scope::set_mode(ReuseScope::Statement);
        assert_eq!(report, Report::default());
        assert_eq!(origin.since(mark), []);
    }

    /// A batch the host interrupts keeps no answer, and its walks ask the
    /// catalog themselves.
    #[test]
    fn an_interrupted_batch_keeps_nothing() {
        let origin = origin();
        let (held, holds) = mpsc::channel();
        for table in TABLES {
            origin.script(&route(table), Answer::Hold(held.clone()));
        }
        let token = ReadCancellation::default();
        let cancel = token.clone();
        let releaser = std::thread::spawn(move || {
            let mut releases = Vec::new();
            while releases.len() < TABLES.len() {
                match holds.recv_timeout(Duration::from_secs(3)) {
                    Ok(release) => releases.push(release),
                    Err(_) => break,
                }
            }
            cancel.cancel();
            std::thread::sleep(Duration::from_millis(200));
            for release in releases {
                let _ = release.send(());
            }
        });
        scope::set_mode(ReuseScope::Statement);
        crate::reuse::config_cache::set_enabled(false);
        scope::enter_plan();
        let interrupted = load_all(&lookups(&origin), 8, Some(&ReadInterrupt::Token(token)));
        releaser.join().unwrap();
        let walks: Vec<_> = TABLES
            .iter()
            .map(|table| origin.stats_named("", "secret-a", table).unwrap())
            .collect();
        scope::leave_plan();
        scope::drop_plan_loads();
        assert!(matches!(
            interrupted,
            Err(crate::storage::StorageError::ReadInterrupted)
        ));
        assert_eq!(walks, [catalog(0, 1); 3]);
    }
}
