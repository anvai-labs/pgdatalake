//! The manifest lists of a statement's tables, checked together (spec 23
//! §4, "The manifest lists of one statement").
//!
//! Every scan asks the provider about its table's manifest list, whatever
//! other checks count ([`super::read_list`]). A statement that runs the plan
//! its own planning made knows those lists before its first scan opens: this
//! sends their checks at the same time and notes each list that is still the
//! stored one, and its scan then sends no check of its own. The note stands
//! for a moment only ([`scope::CONFIRMED_FOR`]): a scan that opens later asks,
//! as it did before.
//!
//! Only a check the scan would make itself is sent, and nothing here fails a
//! statement: a list that is not stored, has changed or cannot be checked is
//! left to its scan, which reads it and reports what is wrong.
use std::collections::BTreeSet;
use std::time::Instant;

use super::accepted;
use crate::cache;
use crate::reuse::{
    metadata_age, ordered_checks, scope,
    store::{self, Event, Held},
};
use crate::storage::{ReadInterruptProbe, StorageError};
use crate::ValidationProbe;
use futures_util::StreamExt;

/// Check the lists of the plan the running statement adopted, at most
/// `width` at a time, and say how many were sent. Fewer than two are left to
/// their scans, and so is everything when no scan would look here: a
/// statement that shares nothing, the block cache off, or a metadata mode
/// that is not automatic.
///
/// The error is the host's interruption, after every request has ended.
pub(crate) fn check_together(
    width: usize,
    interrupt: Option<ReadInterruptProbe>,
) -> Result<usize, StorageError> {
    if width < 2 || !store::automatic() || !cache::enabled() {
        return Ok(0);
    }
    let _profile = crate::read_profile::Timer::new(|p| &mut p.manifest_plan_ns);
    let mut seen = BTreeSet::new();
    let mut ready = Vec::new();
    for (uri, s3) in scope::adopted_lists() {
        let Ok((io, key, _)) = scope::storage_handle(&uri, &s3) else {
            continue;
        };
        let Some(authority) = io.reuse_authority().cloned() else {
            continue;
        };
        if !seen.insert((io.scope_id.clone(), key.clone())) {
            continue;
        }
        let Held::Stored { bytes, e_tag, .. } = store::global().held(&authority, &key) else {
            continue;
        };
        if bytes.is_empty() || !store::s3_validator(&e_tag) {
            continue;
        }
        ready.push((io, authority, key, bytes, e_tag));
    }
    if ready.len() < 2 {
        return Ok(0);
    }
    let sent = ready.len();
    let prefix = store::prefix_enabled();
    let checks = ready.iter().map(|(io, _, key, bytes, e_tag)| async move {
        let len = ValidationProbe::from_prefix(prefix).bytes(bytes.len() as u64);
        store::record(Event::Probe);
        let at = Instant::now();
        let proof = metadata_age::asking();
        let reply = if prefix {
            io.validate_prefix(key, len, e_tag).await
        } else {
            io.get_range_with_meta_async(key, 0, len).await
        };
        (len, at, proof, reply)
    });
    // any of the handles can wait: the host's probe is the statement's
    let driver = ready[0].0.clone().with_read_interrupt(interrupt);
    let replies =
        driver.read(async { Ok(ordered_checks(checks, width).collect::<Vec<_>>().await) })?;
    for ((io, authority, key, bytes, e_tag), (len, at, proof, reply)) in ready.iter().zip(replies) {
        if let Ok(true) = accepted(authority, key, bytes, e_tag, len, proof, reply) {
            scope::confirm_list(&io.scope_id, key, e_tag, at);
        }
    }
    Ok(sent)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use super::check_together;
    use crate::reuse::scope::{self, ReuseScope};
    use crate::reuse::store::{self, ReuseMetadata};
    use crate::reuse::table_answers;
    use crate::reuse::test_origin::{
        object_path, table_objects, Answer, Origin, DEFAULT_KEY, DEFAULT_WAREHOUSE, LIST, METADATA,
    };

    const TABLES: [&str; 3] = ["a", "b", "c"];

    /// Three tables, each with a manifest list and a pointer of its own that
    /// no other test shares.
    struct Tables {
        origin: Origin,
        lists: Vec<String>,
        run: u64,
        _mode: store::ModeOverride,
        /// `start` writes the process-wide statistics memo.
        _serial: std::sync::MutexGuard<'static, ()>,
    }

    impl Tables {
        fn new() -> Self {
            static RUNS: AtomicU64 = AtomicU64::new(0);
            let serial = crate::stats_head::test_serial();
            // another test may have left it a capacity of its own
            crate::stats_head::set_capacity(crate::stats_head::DEFAULT_CAPACITY);
            let run = RUNS.fetch_add(1, Ordering::Relaxed);
            let mut objects = table_objects();
            let mut routes = BTreeMap::new();
            let mut lists = Vec::new();
            for table in TABLES {
                let list = LIST.replace("mn-list", &format!("mn-list-{run}-{table}"));
                let pointer = METADATA.replace("00000-", &format!("00000-lists-{run}-{table}-"));
                assert!(list != LIST && pointer != METADATA);
                let bytes = objects[&object_path(LIST)].clone();
                objects.insert(object_path(&list), bytes);
                let metadata = String::from_utf8(objects[&object_path(METADATA)].clone()).unwrap();
                assert!(metadata.contains(LIST));
                objects.insert(
                    object_path(&pointer),
                    metadata.replace(LIST, &list).into_bytes(),
                );
                routes.insert(format!("/v1/namespaces/analytics/tables/{table}"), pointer);
                lists.push(object_path(&list));
            }
            scope::set_mode(ReuseScope::Statement);
            Self {
                origin: Origin::with_warehouses(objects, routes, BTreeMap::new()),
                lists,
                run,
                _mode: store::test_mode(ReuseMetadata::Auto),
                _serial: serial,
            }
        }

        /// Plan over the three tables and start the plan's statement.
        fn start(&self, statement: u64) {
            self.start_as(statement, false);
        }

        /// [`Self::start`], for a statement that `writes` or not.
        fn start_as(&self, statement: u64, writes: bool) {
            scope::enter_plan();
            for (n, table) in (1u8..).zip(TABLES) {
                let mut key = [n; 32];
                key[..8].copy_from_slice(&self.run.to_be_bytes());
                self.origin
                    .host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                    .stats_head(&["analytics"], table, None, key)
                    .unwrap();
            }
            scope::leave_plan();
            scope::enter_as(statement, writes);
            scope::adopt_plan_loads();
        }

        /// Scan the three tables; whether each could be planned.
        fn scan(&self) -> [bool; 3] {
            TABLES.map(|table| {
                self.origin
                    .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a")
                    .scan_table(&["analytics"], table, None, None)
                    .is_ok()
            })
        }

        /// Requests for each table's list since `mark`.
        fn asked(&self, mark: usize) -> Vec<usize> {
            let served = self.origin.since(mark);
            self.lists
                .iter()
                .map(|list| served.iter().filter(|r| &r.path == list).count())
                .collect()
        }
    }

    /// A test that fails leaves no scope to the thread's end, where dropping
    /// one aborts the whole suite.
    impl Drop for Tables {
        fn drop(&mut self) {
            table_answers::set_max_age(Duration::ZERO);
            scope::clear();
        }
    }

    /// The checks are the scans' own: one a list, made before the first scan,
    /// and none after. The second plan is made from remembered statistics,
    /// which name the lists as well.
    #[test]
    fn the_lists_of_a_plan_are_checked_once_before_its_scans() {
        let tables = Tables::new();
        for statement in [1, 2] {
            tables.start(statement);
            let mark = tables.origin.mark();
            assert_eq!(check_together(8, None).unwrap(), 3);
            assert_eq!(tables.asked(mark), [1, 1, 1]);
            assert!(tables
                .origin
                .since(mark)
                .iter()
                .all(|r| r.byte_range == Some((0, Some(0)))));
            assert_eq!(tables.scan(), [true; 3]);
            assert_eq!(tables.asked(mark), [1, 1, 1], "statement {statement}");
            scope::leave(statement);
        }
    }

    /// All are in flight before the first is answered.
    #[test]
    fn the_checks_are_in_flight_together() {
        let tables = Tables::new();
        tables.start(1);
        let (held, holds) = mpsc::channel();
        for list in &tables.lists {
            tables.origin.script(list, Answer::Hold(held.clone()));
        }
        drop(held);
        let releaser = std::thread::spawn(move || {
            let mut releases = Vec::new();
            while releases.len() < TABLES.len() {
                match holds.recv_timeout(Duration::from_secs(5)) {
                    Ok(release) => releases.push(release),
                    Err(_) => break,
                }
            }
            let together = releases.len();
            for release in releases {
                let _ = release.send(());
            }
            while let Ok(release) = holds.recv_timeout(Duration::from_secs(5)) {
                let _ = release.send(());
            }
            together
        });
        assert_eq!(check_together(8, None).unwrap(), 3);
        assert_eq!(tables.scan(), [true; 3]);
        scope::leave(1);
        drop(tables);
        assert_eq!(releaser.join().unwrap(), TABLES.len());
    }

    /// A list that is gone or refused is left to its scan, which asks itself
    /// and fails; the other tables are read as usual.
    #[test]
    fn a_list_that_cannot_be_checked_is_its_scans_to_report() {
        let tables = Tables::new();
        tables.start(1);
        tables.origin.remove(&tables.lists[1]);
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 3);
        assert_eq!(tables.scan(), [true, false, true]);
        let asked = tables.asked(mark);
        assert_eq!((asked[0], asked[2]), (1, 1));
        assert!(asked[1] > 1, "the scan asked for itself: {asked:?}");
        scope::leave(1);
    }

    /// A list the provider no longer confirms is not served: its scan
    /// fetches the object.
    #[test]
    fn a_changed_list_is_fetched_by_its_scan() {
        let tables = Tables::new();
        tables.start(1);
        tables
            .origin
            .script(&tables.lists[1], Answer::Tag(Some("\"another\"")));
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 3);
        assert_eq!(tables.asked(mark), [1, 1, 1]);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [1, 2, 1]);
        assert!(tables
            .origin
            .since(mark)
            .iter()
            .any(|r| r.path == tables.lists[1] && r.is_whole_get()));
        scope::leave(1);
    }

    /// A failure that says nothing of the object keeps the stored bytes, and
    /// is no confirmation: the scan asks.
    #[test]
    fn a_failed_check_confirms_nothing() {
        let tables = Tables::new();
        tables.start(1);
        tables.origin.script(&tables.lists[1], Answer::Status(400));
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 3);
        assert_eq!(tables.asked(mark), [1, 1, 1]);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [1, 2, 1]);
        scope::leave(1);
    }

    /// A statement run inside this one may store other bytes under the key
    /// after the check, which said nothing of those.
    #[test]
    fn an_early_check_is_of_the_bytes_it_compared() {
        // one the store keeps: shaped as S3's are
        const TAG: &str = "\"00112233445566778899aabbccddeeff\"";
        let tables = Tables::new();
        tables.start(1);
        assert_eq!(check_together(8, None).unwrap(), 3);
        for _ in ["the check", "the fetch"] {
            tables
                .origin
                .script(&tables.lists[1], Answer::Tag(Some(TAG)));
        }
        scope::enter(2);
        assert_eq!(tables.scan(), [true; 3]);
        scope::leave(2);
        let mark = tables.origin.mark();
        assert_eq!(tables.scan(), [true; 3]);
        let asked = tables.asked(mark);
        assert_eq!((asked[0], asked[2]), (0, 0));
        assert!(asked[1] > 0, "the scan asked about the new bytes");
        scope::leave(1);
    }

    /// Two tables may be at one pointer: their list is one object, and asked
    /// about once.
    #[test]
    fn a_list_two_tables_share_is_checked_once() {
        let tables = Tables::new();
        let pointer = METADATA.replace("00000-", &format!("00000-lists-{}-a-", tables.run));
        tables
            .origin
            .point("/v1/namespaces/analytics/tables/c", &pointer);
        tables.start(1);
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 2);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [1, 1, 0]);
        scope::leave(1);
    }

    /// A statement that must ask the catalog may find another list there: it
    /// checks none a kept answer named. One that may use the answers does.
    #[test]
    fn a_statement_that_must_ask_checks_no_list_of_a_kept_answer() {
        let tables = Tables::new();
        crate::reuse::config_cache::set_enabled(true);
        table_answers::set_max_age(table_answers::DEFAULT_AGE);
        tables.start(1);
        scope::leave(1);
        for (statement, writes, sent) in [(2, true, 0), (3, false, 3)] {
            tables.start_as(statement, writes);
            assert_eq!(scope::adopted_lists().len(), sent, "writes: {writes}");
            assert_eq!(check_together(8, None).unwrap(), sent, "writes: {writes}");
            scope::leave(statement);
        }
        // adopted while the answers served, and refused from when they do not
        tables.start(4);
        assert_eq!(scope::adopted_lists().len(), 3);
        scope::set_asking(true);
        let refused = (scope::adopted_lists().len(), check_together(8, None));
        scope::set_asking(false);
        assert!(matches!(refused, (0, Ok(0))), "{refused:?}");
        scope::leave(4);
    }

    /// A scan that opens later than a moment after the statement started
    /// asks for itself. That is how a portal finds that another engine
    /// expired the snapshot since, and loads the table again.
    #[test]
    fn an_early_check_does_not_stand_for_a_late_scan() {
        let tables = Tables::new();
        tables.start(1);
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 3);
        scope::age_confirmed_lists(scope::CONFIRMED_FOR);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [2, 2, 2]);
        scope::leave(1);
    }

    /// Another handle's check says nothing of what this one may read, and a
    /// statement's check nothing to the next.
    #[test]
    fn an_early_check_is_its_statements_and_its_handles() {
        let tables = Tables::new();
        tables.start(1);
        assert_eq!(check_together(8, None).unwrap(), 3);
        let mark = tables.origin.mark();
        tables
            .origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-b")
            .scan_table(&["analytics"], "a", None, None)
            .unwrap();
        assert_eq!(tables.asked(mark), [1, 0, 0], "other credentials");
        scope::enter(2);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [2, 1, 1], "another statement");
        scope::leave(2);
        assert_eq!(tables.scan(), [true; 3]);
        assert_eq!(tables.asked(mark), [2, 1, 1], "the statement's own scans");
        scope::leave(1);
    }

    /// One list is the scan's to check.
    #[test]
    fn a_lone_list_is_left_to_its_scan() {
        let tables = Tables::new();
        let pointer = METADATA.replace("00000-", &format!("00000-lists-{}-a-", tables.run));
        for table in ["b", "c"] {
            tables.origin.point(
                &format!("/v1/namespaces/analytics/tables/{table}"),
                &pointer,
            );
        }
        tables.start(1);
        assert_eq!(scope::adopted_lists().len(), 3);
        let mark = tables.origin.mark();
        assert_eq!(check_together(8, None).unwrap(), 0);
        assert_eq!(tables.asked(mark), [0, 0, 0]);
        scope::leave(1);
    }

    /// A cycle that plans two snapshots of one table names both lists,
    /// whichever walk came last.
    #[test]
    fn both_lists_of_a_table_read_at_two_snapshots_are_noted() {
        let tables = Tables::new();
        scope::enter_plan();
        let reader = tables
            .origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        let pointer = METADATA.replace("00000-", &format!("00000-lists-{}-a-", tables.run));
        for list in ["s3://fixture/one.avro", "s3://fixture/two.avro"] {
            reader
                .plan_statistics(&["analytics"], "a", None, |_, _| None::<()>)
                .unwrap();
            reader.note_list(&["analytics"], "a", &pointer, list);
        }
        scope::leave_plan();
        scope::enter(1);
        scope::adopt_plan_loads();
        let lists: Vec<String> = scope::adopted_lists().into_iter().map(|l| l.0).collect();
        assert_eq!(lists, ["s3://fixture/one.avro", "s3://fixture/two.avro"]);
        scope::leave(1);
    }

    /// A list goes with the pointer it was planned at, not with the table.
    #[test]
    fn a_list_of_another_pointer_is_not_noted() {
        let tables = Tables::new();
        scope::enter_plan();
        let reader = tables
            .origin
            .client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret-a");
        reader
            .plan_statistics(&["analytics"], "a", None, |_, _| None::<()>)
            .unwrap();
        let pointer = METADATA.replace("00000-", &format!("00000-lists-{}-a-", tables.run));
        reader.note_list(&["analytics"], "a", METADATA, "s3://fixture/elsewhere.avro");
        reader.note_list(&["analytics"], "a", &pointer, LIST);
        scope::leave_plan();
        scope::enter(1);
        scope::adopt_plan_loads();
        let lists: Vec<String> = scope::adopted_lists().into_iter().map(|l| l.0).collect();
        assert_eq!(lists, [LIST]);
        scope::leave(1);
    }

    /// Nothing is sent where no scan would find the result, or where there
    /// is nothing to send together.
    #[test]
    fn nothing_is_sent_that_a_scan_would_not_use() {
        let tables = Tables::new();
        let quiet = |note: &str| {
            let mark = tables.origin.mark();
            assert_eq!(check_together(8, None).unwrap(), 0, "{note}");
            assert_eq!(tables.asked(mark), [0, 0, 0], "{note}");
        };
        quiet("no statement");
        tables.start(1);
        assert_eq!(check_together(1, None).unwrap(), 0, "a width of one");
        {
            let _mode = store::test_mode(ReuseMetadata::Off);
            quiet("metadata reuse off");
        }
        scope::leave(1);
        // a statement that runs another plan adopted nothing
        scope::enter(2);
        quiet("no plan adopted");
        scope::leave(2);
    }

    extern "C" fn interrupted() -> bool {
        true
    }

    /// The host's interruption ends the wait, and is told.
    #[test]
    fn an_interruption_is_reported() {
        let tables = Tables::new();
        tables.start(1);
        assert!(matches!(
            check_together(8, Some(interrupted)),
            Err(crate::storage::StorageError::ReadInterrupted)
        ));
        scope::leave(1);
    }
}
