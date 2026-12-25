//! How long a check of a stored metadata object counts
//! (specs/lakehouse/23-reader-reuse.md §6, "Checks that count for a while").
//!
//! The validator asks the provider before it serves a stored object. Within
//! `lakehouse.validation_max_age` of the last request that showed the stored
//! bytes current, it need not: a [`Proof`] says when that request was about
//! to be sent, and [`counts`] is the one place that decides.
//!
//! It covers `metadata.json` and manifests. The manifest list is asked about
//! by every handle: its answer shows that the snapshot was not expired and
//! that the credentials still read the table (`validate::read_list`), so what
//! is served beside it fails no read that asking would have saved. Data files
//! are checked as before. The rules are those of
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
/// answer turned out not to serve. The next read asks, so it cannot fail for
/// what a stored object lacks.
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
            let origin = Origin::start(table_objects(), METADATA);
            let mut backend = Backend::new(&origin, mode, Duration::from_secs(2));
            assert_eq!(backend.read(), (0, 0), "{mode:?}: the cold read");
            let filled = Instant::now();
            while filled.elapsed() < Duration::from_millis(1200) {
                let read = backend.read();
                if filled.elapsed() < Duration::from_millis(1200) {
                    assert_eq!(read, (1, 2), "{mode:?}");
                }
                std::thread::sleep(Duration::from_millis(200));
            }
            std::thread::sleep(Duration::from_millis(2100).saturating_sub(filled.elapsed()));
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
            let origin = Origin::start(table_objects(), METADATA);
            let mut backend = Backend::new(&origin, mode, Duration::ZERO);
            assert_eq!(backend.read(), (0, 0));
            assert_eq!(backend.read(), (3, 0), "{mode:?}");
        }
    }

    #[test]
    fn a_commit_of_this_instance_ends_every_check() {
        let origin = Origin::start(table_objects(), METADATA);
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
        let origin = Origin::start(table_objects(), METADATA);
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
        let origin = Origin::start(table_objects(), METADATA);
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
        let origin = Origin::start(table_objects(), METADATA);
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
            let origin = Origin::start(table_objects(), METADATA);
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
                let release = holds.recv().unwrap();
                epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                release.send(()).unwrap();
            })
        };
        for mode in MODES {
            let origin = Origin::start(table_objects(), METADATA);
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
        let origin = Origin::start(table_objects_with(2), METADATA);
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

    /// The catalog's answer still decides which metadata is read.
    #[test]
    fn a_moved_pointer_is_followed_at_once() {
        let mut objects = table_objects();
        let v2 = String::from_utf8(objects[&object_path(METADATA)].clone()).unwrap();
        objects.insert(object_path(METADATA_V2), v2.into_bytes());
        let origin = Origin::start(objects, METADATA);
        let mut backend = Backend::new(&origin, ReuseMetadata::Auto, AGE_ON);
        backend.read();
        let mark = origin.mark();
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        assert_eq!(
            backend.read(),
            (1, 1),
            "the manifests it carries are not asked for"
        );
        assert!(origin
            .since(mark)
            .iter()
            .any(|served| served.is_whole_get() && served.path == object_path(METADATA_V2)));
    }

    /// The concurrent walk decides as the sequential one does.
    #[test]
    fn the_concurrent_manifest_walk_skips_what_still_counts() {
        extern "C" fn go_on() -> bool {
            false
        }
        let origin = Origin::start(table_objects_with(5), METADATA);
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
