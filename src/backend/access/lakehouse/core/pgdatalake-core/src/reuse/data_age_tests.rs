use super::*;
use crate::reuse::ranges::instance::instance_tests::{Server, Table};
use crate::reuse::ranges::{self, Client, Host};
use crate::reuse::test_origin::{self, Origin, DATA, METADATA};
use crate::reuse::{scope, store, table_answers};
use crate::storage::{Location, S3Options, StorageError, StorageIo};

const KEY: &str = "table/data/a1.parquet";
const TAG: &str = "\"12345678901234567890123456789012\"";
const AGE_ON: Duration = Duration::from_secs(300);

fn check(at: u64) -> Check {
    Check { at, writes: 7 }
}

#[test]
fn a_check_counts_below_the_age_after_the_last_failure_and_under_its_epoch() {
    let rule = DataAge {
        age: 100,
        writes: 7,
        not_before: 1000,
    };
    assert!(rule.counts(check(1001), 1001));
    assert!(rule.counts(check(1001), 1100));
    assert!(!rule.counts(check(1001), 1101), "at the age");
    assert!(!rule.counts(check(1001), 1000), "from the future");
    assert!(!rule.counts(check(1000), 1050), "as old as the failure");
    assert!(!rule.counts(
        Check {
            at: 1050,
            writes: 8
        },
        1060
    ));
    let fresh = DataAge {
        not_before: 0,
        ..rule
    };
    assert!(!fresh.counts(check(0), 50), "zero is no check");
}

#[test]
fn the_record_keeps_the_latest_check_of_exactly_one_file() {
    let mut checks = Checks::default();
    checks.note([1; 32], 64, TAG, check(20));
    checks.note([1; 32], 64, TAG, check(10));
    assert_eq!(checks.of(&[1; 32], 64, TAG), Some(check(20)));
    assert_eq!(checks.of(&[1; 32], 65, TAG), None);
    assert_eq!(checks.of(&[1; 32], 64, "\"other\""), None);
    assert_eq!(checks.of(&[2; 32], 64, TAG), None);
}

#[test]
fn a_doubt_forgets_every_check_and_those_sent_before_it() {
    let mut checks = Checks::default();
    let before = check(now());
    checks.note([1; 32], 64, TAG, before);
    checks.doubt();
    assert_eq!(checks.of(&[1; 32], 64, TAG), None);
    checks.note([1; 32], 64, TAG, before);
    assert_eq!(checks.of(&[1; 32], 64, TAG), None, "told late");
    checks.note([1; 32], 64, TAG, check(checks.doubted));
    assert_eq!(checks.of(&[1; 32], 64, TAG), None, "as old as the doubt");
    let after = check(now() + 1);
    checks.note([1; 32], 64, TAG, after);
    assert_eq!(checks.of(&[1; 32], 64, TAG), Some(after));
}

#[test]
fn pressure_evicts_one_check_without_renewing_hits() {
    let mut checks = Checks::default();
    let id = |n: usize| {
        let mut id = [0; 32];
        let bytes = n.to_be_bytes();
        id[..bytes.len()].copy_from_slice(&bytes);
        id
    };
    for n in 0..CHECKS_MAX {
        checks.note(id(n), 64, TAG, check(1));
    }
    checks.note(id(0), 64, TAG, check(2));
    assert_eq!(checks.files.len(), CHECKS_MAX, "a known file adds none");
    assert_eq!(checks.of(&id(1), 64, TAG), Some(check(1)));
    checks.note(id(1), 64, TAG, check(1)); // duplicate report
    checks.note(id(CHECKS_MAX), 64, TAG, check(3));
    assert_eq!(checks.files.len(), CHECKS_MAX);
    assert_eq!(checks.of(&id(0), 64, TAG), Some(check(2)));
    assert_eq!(checks.of(&id(1), 64, TAG), None);
    assert_eq!(checks.of(&id(2), 64, TAG), Some(check(1)));
    assert_eq!(checks.of(&id(CHECKS_MAX), 64, TAG), Some(check(3)));
    checks.doubt();
    assert_eq!(checks.files.len(), 0);
}

/// The instance: one origin and one cache owner. A backend's settings are
/// this thread's.
struct Instance {
    origin: Origin,
    owner: Server,
}

impl Instance {
    fn new(age: Duration) -> Self {
        ranges::set_capacity(0);
        ranges::set_capacity(64 * 1024);
        scope::set_mode(scope::ReuseScope::Statement);
        table_answers::clear();
        NOT_BEFORE.set(0);
        set_max_age(age);
        Self {
            origin: Origin::start(test_origin::table_objects(), METADATA),
            owner: Server::start(1, 0, 0, None, &Table::new()),
        }
    }

    /// The file through a new handle, as a scan prepared under `rule` opens it.
    fn open_as(&self, secret: &str, snapshot: i64, rule: Option<DataAge>) -> StorageIo {
        let s3 = S3Options {
            endpoint: Some(self.origin.endpoint.clone()),
            region: Some("us-east-1".into()),
            access_key_id: Some("reader".into()),
            secret_access_key: Some(secret.into()),
            path_style: true,
        };
        let place = Location::S3 {
            bucket: "fixture".into(),
            key: KEY.into(),
        };
        let mut io = StorageIo::open(&place, Some(&s3))
            .unwrap()
            .with_declared_len(self.origin.object(DATA).unwrap().len() as u64);
        let table = (uuid::Uuid::from_u128(1), snapshot, 1);
        let client: Client = self.owner.client();
        ranges::bind(
            &mut io,
            &s3,
            KEY,
            table,
            Some(client),
            Host::current(),
            rule,
        )
        .unwrap();
        io
    }

    /// The rule a statement's scan gets.
    fn prepare(writes: bool) -> Option<DataAge> {
        scope::enter_as(77, writes);
        let rule = permit();
        scope::leave(77);
        rule
    }

    /// One statement reading `[start, start + 16)`: its bytes, the requests
    /// it sent and the checks it saved.
    fn read_at(&self, start: u64, writes: bool) -> (Result<Vec<u8>, StorageError>, usize, u64) {
        let io = self.open_as("fixture", 42, Self::prepare(writes));
        let mark = self.origin.mark();
        store::begin_capture();
        let bytes = io.get_range(KEY, start, 16);
        let saved = store::end_capture().data_checks_skipped;
        (bytes, self.origin.since(mark).len(), saved)
    }

    /// (requests, checks saved) of a plain read of the cached range.
    fn read(&self) -> (usize, u64) {
        let (bytes, sent, saved) = self.read_at(0, false);
        assert_eq!(bytes.unwrap(), self.origin.object(DATA).unwrap()[..16]);
        (sent, saved)
    }
}

const ASKED: (usize, u64) = (1, 0);
const SAVED: (usize, u64) = (0, 1);

#[test]
fn another_handle_takes_the_check_and_does_not_renew_it() {
    let instance = Instance::new(AGE_ON);
    assert_eq!(instance.read(), ASKED, "the cold read");
    let first = Instance::prepare(false).unwrap();
    std::thread::sleep(Duration::from_millis(60));
    let saved = now();
    assert_eq!(instance.read(), SAVED);
    // An age shorter than since the check, longer than since the saved read.
    set_max_age(Duration::from_nanos(now() - saved) + Duration::from_millis(30));
    assert_eq!(instance.read(), ASKED, "the saved read renewed the check");
    set_max_age(AGE_ON);
    assert_eq!(instance.read(), SAVED, "a check counts as a fetch does");
    assert_eq!(first, Instance::prepare(false).unwrap());
}

#[test]
fn a_range_the_cache_lacks_is_a_conditional_request() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    let mark = instance.origin.mark();
    let (bytes, sent, saved) = instance.read_at(32, false);
    assert_eq!(
        bytes.unwrap(),
        instance.origin.object(DATA).unwrap()[32..48]
    );
    assert_eq!((sent, saved), (1, 1));
    let request = &instance.origin.since(mark)[0];
    assert_eq!(request.byte_range, Some((32, Some(47))));
    assert!(request.if_match.is_some());
}

#[test]
fn zero_asks_every_time_and_tells_the_owner_nothing() {
    let instance = Instance::new(Duration::ZERO);
    assert_eq!(Instance::prepare(false), None);
    for _ in 0..3 {
        assert_eq!(instance.read(), ASKED);
    }
    // Were a check recorded, this would save one.
    set_max_age(AGE_ON);
    assert_eq!(instance.read(), ASKED);
    assert_eq!(instance.read(), SAVED);
    set_max_age(Duration::ZERO);
    assert_eq!(instance.read(), ASKED);
}

#[test]
fn a_commit_and_a_failure_end_every_check() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    let ends: [fn(); 4] = [
        table_answers::moved,
        end_all,
        // A kept answer that did not serve, though the statement may succeed.
        || table_answers::forget(&[0; 32]),
        super::super::metadata_age::end_all,
    ];
    for end in ends {
        assert_eq!(instance.read(), SAVED);
        end();
        assert_eq!(instance.read(), ASKED);
    }
    // A check under a rule older than the commit is of the older epoch.
    let older = Instance::prepare(false);
    instance.owner.client().doubt();
    table_answers::moved();
    assert!(instance
        .open_as("fixture", 42, older)
        .get_range(KEY, 0, 16)
        .is_ok());
    assert_eq!(instance.read(), ASKED);
    assert_eq!(instance.read(), SAVED);
    table_answers::unsettled();
    assert!(!Instance::prepare(false).unwrap().takes());
    assert_eq!(instance.read(), ASKED);
    assert_eq!(instance.read(), ASKED);
    table_answers::clear();
}

/// The instance's epoch while a commit's outcome is unknown is each
/// process's own count: two may be equal and mean nothing.
#[test]
fn an_unsettled_epoch_is_never_compared() {
    assert!(settled(0) && settled(UNSETTLED - 1));
    assert!(!settled(UNSETTLED) && !settled(UNSETTLED | 5));
    let instance = Instance::new(AGE_ON);
    let epoch = table_answers::shared_epoch();
    let before = epoch.swap(UNSETTLED | 5, std::sync::atomic::Ordering::SeqCst);
    let asked = [instance.read(), instance.read(), instance.read()];
    epoch.store(before, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(asked, [ASKED; 3]);
}

/// Settings a session applies as it starts must not hide what the other
/// processes checked before.
#[test]
fn a_changed_metadata_setting_ends_no_check_of_a_data_file() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    super::super::metadata_age::set_max_age(Duration::from_secs(17));
    table_answers::clear_all();
    assert_eq!(instance.read(), SAVED);
    super::super::metadata_age::set_max_age(Duration::ZERO);
}

#[test]
fn the_age_is_at_most_that_of_a_kept_answer() {
    let _instance = Instance::new(table_answers::MAX_AGE * 2);
    let most = u64::try_from(table_answers::MAX_AGE.as_nanos()).unwrap();
    assert_eq!(Instance::prepare(false).unwrap().age, most);
}

#[test]
fn only_a_plain_read_in_a_sharing_statement_takes_a_check() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    let (bytes, sent, saved) = instance.read_at(0, true);
    assert!(bytes.is_ok());
    assert_eq!((sent, saved), ASKED, "a write");
    assert!(!permit().unwrap().takes(), "no statement");
    scope::set_mode(scope::ReuseScope::Off);
    assert!(!Instance::prepare(false).unwrap().takes());
    scope::set_mode(scope::ReuseScope::Statement);
    assert_eq!(instance.read(), SAVED);
}

#[test]
fn a_check_serves_its_own_credentials_and_snapshot_only() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    for (secret, snapshot) in [("other", 42), ("fixture", 43)] {
        let io = instance.open_as(secret, snapshot, Instance::prepare(false));
        let mark = instance.origin.mark();
        io.get_range(KEY, 0, 16).unwrap();
        assert_eq!(instance.origin.since(mark).len(), 1, "{secret} {snapshot}");
    }
}

/// A process that sees a refusal tells the instance; one that asks finds the
/// refusal itself.
#[test]
fn a_refused_file_ends_every_check() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    instance.origin.revoke(true);
    assert_eq!(instance.read(), SAVED, "what the age allows");
    let (refused, _, saved) = instance.read_at(32, false);
    assert!(
        matches!(refused, Err(StorageError::ReadDenied(_))),
        "{refused:?}"
    );
    assert_eq!(saved, 1);
    let (refused, sent, saved) = instance.read_at(0, false);
    assert!(
        matches!(refused, Err(StorageError::ReadDenied(_))),
        "{refused:?}"
    );
    assert!(sent >= 1);
    assert_eq!(saved, 0);
    instance.origin.revoke(false);
    assert_eq!(instance.read(), ASKED);
    assert_eq!(instance.read(), SAVED);
}

/// A statement that must ask, and what no statement runs (ANALYZE), record
/// nothing and still tell of a refusal.
#[test]
fn a_refusal_met_by_a_scan_that_asks_ends_every_check() {
    let instance = Instance::new(AGE_ON);
    for in_a_statement in [true, false] {
        instance.read();
        assert_eq!(instance.read(), SAVED);
        instance.origin.revoke(true);
        let rule = if in_a_statement {
            Instance::prepare(true)
        } else {
            permit()
        };
        let refused = instance.open_as("fixture", 42, rule).get_range(KEY, 0, 16);
        assert!(refused.is_err());
        instance.origin.revoke(false);
        assert_eq!(instance.read(), ASKED);
    }
    let instance = Instance::new(AGE_ON);
    assert!(instance.read_at(0, true).0.is_ok());
    assert_eq!(instance.read(), ASKED, "a write's check was recorded");
}

#[test]
fn a_refusal_at_zero_or_a_cancelled_read_ends_no_check() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    set_max_age(Duration::ZERO);
    instance.origin.revoke(true);
    assert!(instance.read_at(0, false).0.is_err());
    instance.origin.revoke(false);
    set_max_age(AGE_ON);
    assert_eq!(instance.read(), SAVED, "zero sends the owner nothing");

    let token = crate::storage::ReadCancellation::for_helpers(1).unwrap();
    let io = instance.open_as("fixture", 42, Instance::prepare(false));
    let stopped = io.clone().with_cancellation(token.clone());
    token.cancel();
    // As a scan helper reads: its request meets the cancellation in the lease.
    let cancelled = io.read(async { stopped.get_range_async(KEY, 32, 16).await });
    assert!(
        matches!(cancelled, Err(StorageError::ReadInterrupted)),
        "{cancelled:?}"
    );
    assert_eq!(instance.read(), SAVED);
}

/// The provider answered, another process met a refusal, and only then did
/// the first tell the owner: of a cold first read, then of a check.
#[test]
fn a_check_answered_before_a_refusal_and_told_after_it_does_not_count() {
    let instance = Instance::new(AGE_ON);
    for case in ["cold", "cached"] {
        let client = instance.owner.client();
        client.doubt();
        let (entered, held) = std::sync::mpsc::channel();
        instance
            .origin
            .script(DATA, test_origin::Answer::Hold(entered));
        let other = std::thread::spawn(move || {
            let release = held.recv_timeout(Duration::from_secs(5)).unwrap();
            client.doubt();
            release.send(()).unwrap();
        });
        assert_eq!(instance.read(), ASKED, "{case}");
        other.join().unwrap();
        assert_eq!(instance.read(), ASKED, "{case}");
        assert_eq!(instance.read(), SAVED, "{case}");
    }
}

#[test]
fn a_changed_file_is_refused_when_it_is_asked_about() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    let mut other = instance.origin.object(DATA).unwrap();
    other[0] ^= 1;
    instance.origin.replace(DATA, other);
    let (changed, _, saved) = instance.read_at(32, false);
    assert!(changed.is_err(), "bytes of two versions");
    assert_eq!(saved, 1);
    let (changed, _, saved) = instance.read_at(0, false);
    assert!(changed.is_err());
    assert_eq!(saved, 0, "the change ended the check");
}

#[test]
fn a_new_owner_knows_no_check() {
    let mut instance = Instance::new(AGE_ON);
    instance.read();
    assert_eq!(instance.read(), SAVED);
    instance.owner = Server::start(2, 0, 0, None, &Table::new());
    assert_eq!(instance.read(), ASKED);
    assert_eq!(instance.read(), SAVED);
}

#[test]
fn the_validation_study_asks_about_every_file() {
    let instance = Instance::new(AGE_ON);
    instance.read();
    ranges::set_shadow(Some(ranges::ValidationAgeShadow::default()));
    let studied = instance.read();
    ranges::set_shadow(None);
    assert_eq!(studied, ASKED);
    assert_eq!(instance.read(), SAVED);
}
