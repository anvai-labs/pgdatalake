//! How long a check of a stored metadata object counts
//! (specs/lakehouse/23-reader-reuse.md §6, "Checks that count for a while").
//!
//! The validator asks the provider before it serves a stored object. Within
//! `lakehouse.validation_max_age` of the last request that showed the stored
//! bytes current, it need not: a [`Proof`] says when that request was about
//! to be sent, and [`counts`] is the one place that decides.
//!
//! It covers manifests, and a `metadata.json` whose name holds a UUID: names
//! no writer uses twice (`validate::names_one_content`). The manifest list is
//! asked about by every handle: its answer shows that the snapshot was not
//! expired and that the credentials still read the table
//! (`validate::read_list`). Data files are checked as before. The rules are
//! those of
//! `reuse::table_answers`: only a statement a kept answer may serve, only
//! under the epoch the proof was taken in, and only where the host registered
//! one. A proof is never renewed by a read it saved.

#[cfg(feature = "host-integration")]
use std::cell::Cell;
#[cfg(feature = "host-integration")]
use std::time::{Duration, Instant};

/// When a request that shows an object current was about to be sent.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Proof {
    #[cfg(feature = "host-integration")]
    at: Instant,
    #[cfg(feature = "host-integration")]
    epoch: u64,
    /// See [`end_all`].
    #[cfg(feature = "host-integration")]
    round: u64,
}

#[cfg(feature = "host-integration")]
thread_local! {
    /// Zero until the host sets it: a reader without a host always asks.
    static AGE: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    static ROUND: Cell<u64> = const { Cell::new(0) };
}

/// Note a proof before its request is sent: a commit made while the request
/// is out then ends it.
pub(crate) fn asking() -> Proof {
    Proof {
        #[cfg(feature = "host-integration")]
        at: Instant::now(),
        #[cfg(feature = "host-integration")]
        epoch: super::table_answers::epoch(),
        #[cfg(feature = "host-integration")]
        round: ROUND.with(Cell::get),
    }
}

/// Whether `proof` still stands for a request to the provider now.
#[cfg(feature = "host-integration")]
pub(crate) fn counts(proof: Proof) -> bool {
    proof.round == ROUND.with(Cell::get)
        && proof.at.elapsed() < AGE.with(Cell::get)
        && super::table_answers::instance_open()
        && super::scope::sharing_now()
        && !super::scope::must_ask()
        && proof.epoch == super::table_answers::epoch()
}

#[cfg(not(feature = "host-integration"))]
pub(crate) fn counts(_proof: Proof) -> bool {
    false
}

/// No proof taken so far counts any more: a statement failed, or a kept
/// answer turned out not to serve. A later handle asks. The one that read by
/// a check that no longer counts keeps those bytes, which are what the name
/// stands for ([`super::validate`]).
#[cfg(feature = "host-integration")]
pub(crate) fn end_all() {
    ROUND.with(|round| round.set(round.get().wrapping_add(1)));
}

/// How long a proof counts, at most the ceiling of kept table answers (which
/// is how long a commit of unknown outcome is waited for). Any change ends
/// the proofs taken before it.
#[cfg(feature = "host-integration")]
pub(crate) fn set_max_age(age: Duration) {
    let age = age.min(super::table_answers::MAX_AGE);
    if AGE.with(|cell| cell.replace(age)) != age {
        end_all();
    }
}

#[cfg(all(test, feature = "host-integration"))]
mod tests {
    use super::*;
    use crate::reuse::scope::{self, ReuseScope};
    use crate::reuse::store::{self, Counters, ModeOverride, ReuseMetadata};
    use crate::reuse::table_answers;
    use crate::reuse::test_origin::{
        object_path, table_objects, table_objects_with, Answer, Origin, DEFAULT_KEY, DEFAULT_ROUTE,
        DEFAULT_WAREHOUSE, LIST, MANIFEST, METADATA, METADATA_V2,
    };

    /// `METADATA` and `METADATA_V2` under names no writer uses twice.
    const UNIQUE: &str =
        "s3://fixture/table/metadata/00000-0d7d1f6e-5e0c-4c0e-9f43-2a4d3c1b0a99.metadata.json";
    const UNIQUE_V2: &str =
        "s3://fixture/table/metadata/00001-7b1e2c3d-4f5a-4b6c-8d7e-9f0a1b2c3d4e.metadata.json";

    /// The fixture's table with `manifests` manifests, at [`UNIQUE`].
    fn started(manifests: usize) -> Origin {
        let mut objects = table_objects_with(manifests);
        for (from, to) in [(METADATA, UNIQUE), (METADATA_V2, UNIQUE_V2)] {
            let bytes = objects[&object_path(from)].clone();
            objects.insert(object_path(to), bytes);
        }
        Origin::start(objects, UNIQUE)
    }

    const AGE_ON: Duration = Duration::from_secs(300);

    /// A backend that asks the catalog in every statement and keeps checks
    /// of metadata for `age`.
    struct Backend<'a> {
        origin: &'a Origin,
        statement: u64,
        _mode: ModeOverride,
    }

    impl<'a> Backend<'a> {
        fn new(origin: &'a Origin, mode: ReuseMetadata, age: Duration) -> Self {
            scope::set_mode(ReuseScope::Statement);
            table_answers::clear();
            table_answers::set_max_age(Duration::ZERO);
            set_max_age(age);
            Self {
                origin,
                statement: 0,
                _mode: store::test_mode(mode),
            }
        }

        /// One statement: its snapshot or error, and what the validator did.
        fn run(&mut self, writes: bool, secret: &str) -> (Result<i64, String>, Counters) {
            self.statement += 1;
            store::begin_capture();
            scope::enter_as(self.statement, writes);
            let result = self
                .origin
                .try_scan_in(DEFAULT_KEY, secret)
                .map(|(snapshot, _)| snapshot)
                .map_err(|error| error.to_string());
            scope::leave(self.statement);
            (result, store::end_capture())
        }

        /// (probes, skipped) of a plain read that succeeds.
        fn read(&mut self) -> (u64, u64) {
            let (result, did) = self.run(false, "secret-a");
            assert!(result.is_ok(), "{result:?}");
            (did.validate_gets, did.validations_skipped)
        }
    }

    const MODES: [ReuseMetadata; 3] = [
        ReuseMetadata::Validate,
        ReuseMetadata::Auto,
        ReuseMetadata::AutoPrefix,
    ];

    #[test]
    fn a_check_counts_for_the_age_and_a_read_it_saved_does_not_renew_it() {
        for mode in MODES {
            let origin = started(1);
            let mut backend = Backend::new(&origin, mode, AGE_ON);
            assert_eq!(backend.read(), (0, 0), "{mode:?}: the cold read");
            std::thread::sleep(Duration::from_millis(200));
            let saved = Instant::now();
            assert_eq!(backend.read(), (1, 2), "{mode:?}");
            // shorter than since the fetch, longer than since the read it
            // saved; set here without ending the checks, as a clock would
            AGE.with(|age| age.set(saved.elapsed() + Duration::from_millis(100)));
            assert_eq!(backend.read(), (3, 0), "{mode:?}: past the age");
            set_max_age(AGE_ON);
            assert_eq!(backend.read(), (3, 0), "{mode:?}: a new age starts anew");
            assert_eq!(
                backend.read(),
                (1, 2),
                "{mode:?}: a check counts as a fetch does"
            );
        }
    }

    #[test]
    fn age_zero_asks_every_time() {
        for mode in MODES {
            let origin = started(1);
            let mut backend = Backend::new(&origin, mode, Duration::ZERO);
            assert_eq!(backend.read(), (0, 0));
            assert_eq!(backend.read(), (3, 0), "{mode:?}");
        }
    }

    #[test]
    fn a_commit_of_this_instance_ends_every_check() {
        let origin = started(1);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        assert_eq!(backend.read(), (1, 2));
        table_answers::moved();
        assert_eq!(backend.read(), (3, 0));
        assert_eq!(backend.read(), (1, 2));
        // one of unknown outcome holds them off altogether
        table_answers::unsettled();
        assert_eq!(backend.read(), (3, 0));
        assert_eq!(backend.read(), (3, 0));
        table_answers::clear();
    }

    #[test]
    fn only_a_statement_that_may_use_kept_answers_skips_the_check() {
        let origin = started(1);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        let (result, did) = backend.run(true, "secret-a");
        assert!(result.is_ok());
        assert_eq!(
            (did.validate_gets, did.validations_skipped),
            (3, 0),
            "a write"
        );
        scope::set_asking(true);
        assert_eq!(
            backend.read(),
            (3, 0),
            "beside the transaction's own writes"
        );
        scope::set_asking(false);
        assert_eq!(backend.read(), (1, 2));
        scope::set_mode(ReuseScope::Off);
        assert_eq!(backend.read(), (3, 0), "a statement that shares nothing");
        scope::set_mode(ReuseScope::Statement);
    }

    /// What a stored object lacks may be why a statement failed or a kept
    /// answer did not serve: the next read asks.
    #[test]
    fn a_failed_statement_or_a_dropped_answer_ends_every_check() {
        let origin = started(1);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        let failed: fn() = table_answers::clear_all;
        let dropped: fn() = || table_answers::forget(&[0; 32]);
        for end in [failed, dropped] {
            assert_eq!(backend.read(), (1, 2));
            end();
            assert_eq!(backend.read(), (3, 0));
        }
    }

    /// A table dropped and created again under a reused metadata name: the
    /// name is asked about, so the new table is read at once.
    #[test]
    fn a_reused_metadata_name_is_always_asked_about() {
        for mode in MODES {
            let origin = Origin::start(table_objects(), METADATA);
            let mut backend = Backend::new(&origin, mode, AGE_ON);
            backend.read();
            assert_eq!(backend.read(), (2, 1), "{mode:?}: the manifest alone");
            let other = origin.object(&object_path(METADATA_V2)).unwrap();
            origin.replace(&object_path(METADATA), other);
            let (result, _) = backend.run(false, "secret-a");
            assert_eq!(result, Ok(43), "{mode:?}");
        }
    }

    #[test]
    fn a_uuid_in_the_last_part_makes_a_name_unique() {
        use crate::reuse::validate::names_one_content;
        for name in [
            "table/metadata/00000-0d7d1f6e-5e0c-4c0e-9f43-2a4d3c1b0a99.metadata.json",
            "0d7d1f6e-5e0c-4c0e-9f43-2a4d3c1b0a99.gz.metadata.json",
            "m/00001-0D7D1F6E-5E0C-4C0E-9F43-2A4D3C1B0A99",
        ] {
            assert!(names_one_content(name), "{name}");
        }
        for name in [
            "",
            "metadata.json",
            "table/metadata/v3.metadata.json",
            "table/metadata/00000-x.metadata.json",
            // the table's directory is reused with its name
            "0d7d1f6e-5e0c-4c0e-9f43-2a4d3c1b0a99/metadata/v3.metadata.json",
            "00000-0d7d1f6e-5e0c-4c0e-9f43-2a4d3c1b0a9.metadata.json",
            "00000-0d7d1f6e_5e0c_4c0e_9f43_2a4d3c1b0a99.metadata.json",
        ] {
            assert!(!names_one_content(name), "{name}");
        }
    }

    /// The setting's range is wider than what is used: a commit of unknown
    /// outcome is waited for no longer than the ceiling.
    #[test]
    fn the_age_used_is_at_most_the_ceiling() {
        set_max_age(Duration::from_hours(24));
        assert_eq!(AGE.with(Cell::get), table_answers::MAX_AGE);
        set_max_age(Duration::ZERO);
    }

    #[test]
    fn a_check_serves_no_other_credentials() {
        let origin = started(1);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        let (result, did) = backend.run(false, "secret-b");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(did.validations_skipped, 0);
    }

    /// The list is asked about by every handle, so a revoked grant and an
    /// expired snapshot are seen by the next statement.
    #[test]
    fn a_revoked_grant_or_an_expired_list_is_seen_by_the_next_statement() {
        for mode in MODES {
            let origin = started(1);
            let mut backend = Backend::new(&origin, mode, AGE_ON);
            backend.read();
            assert_eq!(backend.read(), (1, 2), "{mode:?}");
            origin.revoke(true);
            let (result, did) = backend.run(false, "secret-a");
            assert!(result.is_err(), "{mode:?}: {result:?}");
            assert_eq!(did.auth_failures, 1, "{mode:?}");
            origin.revoke(false);
            assert_eq!(backend.read(), (0, 2), "{mode:?}: the list is fetched");
            origin.remove(&object_path(LIST));
            let (result, _) = backend.run(false, "secret-a");
            assert!(result.is_err(), "{mode:?}: {result:?}");
        }
    }

    /// A commit sent while a check or a fetch is out ends it: its age and its
    /// epoch are those of the moment before it was sent.
    #[test]
    fn a_commit_during_a_check_ends_it() {
        extern "C" fn go_on() -> bool {
            false
        }
        let commit_during = |origin: &Origin| {
            let (held, holds) = std::sync::mpsc::channel();
            origin.script(
                &object_path(MANIFEST),
                Answer::HoldFor(Duration::from_secs(10), held),
            );
            let epoch = table_answers::shared_epoch();
            std::thread::spawn(move || {
                let release = holds
                    .recv_timeout(Duration::from_secs(30))
                    .expect("a request for the manifest");
                epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                release.send(()).unwrap();
            })
        };
        for mode in MODES {
            let origin = started(1);
            let mut backend = Backend::new(&origin, mode, AGE_ON);
            let commit = commit_during(&origin);
            assert_eq!(backend.read(), (0, 0), "{mode:?}: the fetch");
            commit.join().unwrap();
            let commit = commit_during(&origin);
            assert_eq!(backend.read(), (3, 0), "{mode:?}: the fetch ended");
            commit.join().unwrap();
            assert_eq!(backend.read(), (3, 0), "{mode:?}: the check ended");
            assert_eq!(backend.read(), (1, 2), "{mode:?}");
        }
        // the concurrent walk
        let origin = started(2);
        let mut backend = Backend::new(&origin, ReuseMetadata::AutoPrefix, AGE_ON);
        backend.read();
        end_all();
        crate::ffi::pg_datalake_core_manifest_validation_set_width(4);
        let commit = commit_during(&origin);
        scope::as_statement(100, || {
            origin
                .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                .observe(&["analytics"], "events")
                .unwrap()
                .plan_interruptible(None, None, Some(go_on))
                .unwrap();
        });
        commit.join().unwrap();
        crate::ffi::pg_datalake_core_manifest_validation_set_width(1);
        assert_eq!(backend.read(), (4, 0), "the concurrent checks ended");
    }

    /// A table replaced between its planning and its run: the check planning
    /// made serves the old `metadata.json`, and the list that is gone sends
    /// the statement to the catalog, as the missing metadata did.
    #[test]
    fn a_table_replaced_after_planning_is_loaded_again() {
        for age in [AGE_ON, Duration::ZERO] {
            for answers in [AGE_ON, Duration::ZERO] {
                let origin = started(1);
                let mut backend = Backend::new(&origin, ReuseMetadata::Auto, age);
                table_answers::set_max_age(answers);
                scope::enter_plan_as(false);
                origin.stats_named("", "secret-a", "events").unwrap();
                scope::leave_plan();
                origin.point(DEFAULT_ROUTE, UNIQUE_V2);
                origin.remove(&object_path(UNIQUE));
                origin.remove(&object_path(LIST));
                scope::enter(500);
                scope::adopt_plan_loads();
                crate::reuse::meter::begin_capture();
                let read = origin.try_scan_in(DEFAULT_KEY, "secret-a");
                let loads = crate::reuse::meter::end_capture().load_table;
                scope::leave(500);
                assert_eq!(read.map(|(at, _)| at).unwrap(), 43, "{age:?} {answers:?}");
                assert_eq!(loads, 1, "{age:?} {answers:?}");
                assert_eq!(backend.run(false, "secret-a").0, Ok(43));
                table_answers::set_max_age(Duration::ZERO);
            }
        }
    }

    /// A backend whose planning cycle loaded the table, which another engine
    /// then moved on, in statement `n`: `scans` and the loads they made.
    fn planned_then_moved<T>(
        answers: Duration,
        n: u64,
        scans: impl FnOnce(&Origin) -> T,
    ) -> (T, u64) {
        let origin = started(1);
        let _backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        table_answers::set_max_age(answers);
        scope::enter_plan_as(false);
        origin.stats_named("", "secret-a", "events").unwrap();
        scope::leave_plan();
        origin.point(DEFAULT_ROUTE, UNIQUE_V2);
        scope::enter(n);
        scope::adopt_plan_loads();
        crate::reuse::meter::begin_capture();
        let did = scans(&origin);
        let loads = crate::reuse::meter::end_capture().load_table;
        scope::leave(n);
        table_answers::set_max_age(Duration::ZERO);
        (did, loads)
    }

    /// The first scan read the planned pointer. A second one that needs what
    /// only the new metadata has (a tag set since) fails: one statement never
    /// reads two snapshots of a table.
    #[test]
    fn a_second_scan_at_a_planned_pointer_does_not_move() {
        use crate::storage::StorageError;
        for answers in [AGE_ON, Duration::ZERO] {
            let ((first, second), loads) = planned_then_moved(answers, 501, |origin| {
                let client = origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
                let scan = |tagged: bool| {
                    client
                        .observe_and_plan(&["analytics"], "events", false, &[], |read| {
                            let plan = read.plan(None, None)?;
                            if tagged && plan.snapshot_id != 43 {
                                return Err(StorageError::NotFound("the tag".into()));
                            }
                            Ok(plan.snapshot_id)
                        })
                        .map(|(_, snapshot)| snapshot)
                };
                (scan(false), scan(true))
            });
            assert_eq!(first.unwrap(), 42, "{answers:?}");
            assert!(second.is_err(), "{answers:?}: {second:?}");
            assert_eq!(loads, 0, "{answers:?}");
        }
    }

    /// A read the host cancelled says nothing about the planned pointer.
    #[test]
    fn a_cancelled_read_at_a_planned_pointer_is_not_loaded_again() {
        use crate::storage::StorageError;
        let (read, loads) = planned_then_moved(Duration::ZERO, 502, |origin| {
            origin
                .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                .observe_and_plan(&["analytics"], "events", false, &[], |_| {
                    Err::<(), _>(StorageError::ReadInterrupted)
                })
                .map(|_| ())
        });
        assert!(matches!(read, Err(StorageError::ReadInterrupted)));
        assert_eq!(loads, 0);
    }

    /// The catalog's answer still decides which metadata is read.
    #[test]
    fn a_moved_pointer_is_followed_at_once() {
        let origin = started(1);
        // a new pointer to metadata that carries the manifests forward
        let same = origin.object(&object_path(UNIQUE)).unwrap();
        origin.replace(&object_path(UNIQUE_V2), same);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        let mark = origin.mark();
        origin.point(DEFAULT_ROUTE, UNIQUE_V2);
        assert_eq!(
            backend.read(),
            (1, 1),
            "the manifests it carries are not asked for"
        );
        assert!(origin
            .since(mark)
            .iter()
            .any(|served| served.is_whole_get() && served.path == object_path(UNIQUE_V2)));
    }

    /// The concurrent walk decides as the sequential one does.
    #[test]
    fn the_concurrent_manifest_walk_skips_what_still_counts() {
        extern "C" fn go_on() -> bool {
            false
        }
        let origin = started(5);
        let mut backend = Backend::new(&origin, ReuseMetadata::AutoPrefix, AGE_ON);
        backend.read();
        crate::ffi::pg_datalake_core_manifest_validation_set_width(4);
        let walk = |id| {
            store::begin_capture();
            let files = scope::as_statement(id, || {
                origin
                    .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                    .observe(&["analytics"], "events")
                    .unwrap()
                    .plan_interruptible(None, None, Some(go_on))
                    .unwrap()
                    .tasks
                    .len()
            });
            let did = store::end_capture();
            (files, did.validate_gets, did.validations_skipped)
        };
        assert_eq!(walk(100), (5, 1, 6));
        end_all();
        assert_eq!(walk(101), (5, 7, 0));
        assert_eq!(walk(102), (5, 1, 6), "the concurrent checks count too");
        crate::ffi::pg_datalake_core_manifest_validation_set_width(1);
    }
}
