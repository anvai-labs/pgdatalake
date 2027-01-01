//! Late conditions of a recorded run: the same rows as the same run without
//! them, and a completed observation that shows what they left out.
use super::*;
use crate::catalog::run_input::{RunRecord, RunRequest};
use crate::published_reader::local_run::{LocalPublishedTable, LocalRunBinding};
use crate::published_reader::run::{
    LateConditionStats, RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunStream,
};
use crate::published_reader::{
    IntegerComparison, IntegerCondition, IntegerPredicate, VisibleReadError,
};

type Pairs = Vec<(Option<i64>, i64)>;

struct Recorded {
    dir: tempfile::TempDir,
    digest: String,
    request: RunRequest,
    record: RunRecord,
}

fn publish_run(files: &[Rows], shape: Shape, deleted: &[i64]) -> Recorded {
    record_run(publish(files, shape, deleted), shape, &[KEY, ROW, NOTE])
}

fn record_run(
    (dir, digest): (tempfile::TempDir, String),
    shape: Shape,
    fields: &[i64],
) -> Recorded {
    let selection = json!({"kind": "exact"});
    let mut input = json!({"resolved_by": "static_metadata", "authority": "trial",
        "profile": "local", "binding_id": "events", "generation": 1, "table_uuid": TABLE,
        "ref": "main", "field_ids": fields, "snapshot_id": PIN.to_string(),
        "metadata_identity": {"kind": "sha256", "value": digest}});
    let wire = json!({"version": 1, "selection": selection, "inputs": {"events": input}});
    let request = RunRequest::decode(&serde_json::to_vec(&wire).unwrap()).unwrap();
    input["schema_id"] = json!(shape.schemas.last().unwrap());
    let wire = json!({"version": 1, "installation": "trial", "run_id": "read",
        "intent_sha256": request.intent_sha256(), "selection": selection,
        "inputs": {"events": input}});
    let record = RunRecord::decode(&serde_json::to_vec(&wire).unwrap()).unwrap();
    Recorded {
        dir,
        digest,
        request,
        record,
    }
}

const GRANTED: RunAccess = RunAccess::Direct { generation: 1 };

impl Recorded {
    /// The record is the same for each attempt.
    fn open<'a>(
        &self,
        cancellation: &ReadCancellation,
        authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
    ) -> RunStream<'a> {
        self.open_with(cancellation, Vec::new(), authorize)
    }

    fn open_with<'a>(
        &self,
        cancellation: &ReadCancellation,
        hints: Vec<IntegerPredicate>,
        authorize: impl FnMut() -> Result<RunAccess, VisibleReadError> + 'a,
    ) -> RunStream<'a> {
        LocalRunBinding::open_with_table(
            &RunEnrollment {
                installation: "trial",
                authority: "trial",
                profile: "local",
                binding_id: "events",
                generation: 1,
                reference: "main",
                table_uuid: TABLE,
            },
            RecordedRun {
                request: &self.request,
                record: &self.record,
                run_id: "read",
                alias: "events",
            },
            &format!("{ROOT}/metadata.json"),
            &self.digest,
            RunReadLimits {
                max_outstanding_batches: 1,
                max_retained_bytes: 1 << 20,
                cancellation: cancellation.clone(),
            }
            .with_integer_pruning(hints),
            authorize,
            || LocalPublishedTable::new(std::fs::File::open(self.dir.path()).unwrap(), ROOT.into()),
        )
        .unwrap()
    }

    fn plain(&self) -> Pairs {
        let mut stream = self.open(&ReadCancellation::default(), || Ok(GRANTED));
        let rows = std::iter::from_fn(|| next(&mut stream)).flatten().collect();
        assert_eq!(stream.completed_observation().unwrap().late, None);
        rows
    }
}

fn next(stream: &mut RunStream<'_>) -> Option<Pairs> {
    let batch = stream.next_batch().unwrap()?;
    let keys = batch.record_batch().column(0).as_primitive::<Int64Type>();
    let rows = batch.record_batch().column(1).as_primitive::<Int64Type>();
    Some(keys.iter().zip(rows.iter().map(Option::unwrap)).collect())
}

/// What the host of a test asks for. It always applies all of it itself.
#[derive(Clone, Debug, Default)]
struct Wanted {
    range: Option<(i64, i64)>,
    keys: Option<Vec<i64>>,
    top: Option<(usize, KeyOrder)>,
}

impl Wanted {
    fn keeps(&self, key: Option<i64>) -> bool {
        let passes = |test: &dyn Fn(i64) -> bool| key.is_some_and(test);
        (self
            .range
            .is_none_or(|(lo, hi)| passes(&|k| (lo..=hi).contains(&k))))
            && (self.keys.as_ref()).is_none_or(|keys| passes(&|k| keys.contains(&k)))
    }

    /// The result by the host's own filter and sort.
    fn result(&self, mut rows: Pairs) -> Pairs {
        rows.retain(|&(key, _)| self.keeps(key));
        match self.top {
            Some((bound, order)) => {
                sort(&mut rows, order);
                rows.truncate(bound);
            }
            None => rows.sort_by_key(|&(_, row)| row),
        }
        rows
    }

    fn tell(&self, stream: &mut RunStream<'_>) {
        if let Some((lo, hi)) = self.range {
            assert!(stream.narrow_to_range(KEY, lo, hi));
        }
        if let Some(keys) = &self.keys {
            assert!(stream.narrow_to_keys(KEY, keys));
        }
        if let Some((bound, order)) = self.top {
            assert!(stream.start_top(KEY, bound, order));
        }
    }
}

#[test]
fn a_recorded_run_gives_the_same_result_with_and_without_late_conditions() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: i64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        i64::try_from(state % u64::try_from(below).unwrap()).unwrap()
    };
    let mut left_out = [LateConditionStats::default(); 7];
    for _ in 0..20 {
        // Few distinct keys, so that many tie, and NULLs.
        let files: [Rows; 4] = std::array::from_fn(|_| {
            let low = random(30);
            (0..8)
                .map(|_| (random(6) > 0).then(|| low + random(5)))
                .collect()
        });
        let deleted: Vec<_> = (0..32).filter(|_| random(4) == 0).collect();
        let run = publish_run(&files, PLAIN, &deleted);
        let plain = run.plain();
        assert_eq!(plain.len(), 32 - deleted.len());
        let lo = random(20);
        let range = Some((lo, lo + random(8)));
        let keys = Some((0..3).map(|_| random(34)).collect::<Vec<_>>());
        let bound = usize::try_from(1 + random(7)).unwrap();
        let top = |descending, nulls_first| {
            let order = KeyOrder {
                descending,
                nulls_first,
            };
            Some((bound, order))
        };
        let cases = [
            (range, None, None),
            (None, keys.clone(), None),
            (None, None, top(false, false)),
            (None, None, top(false, true)),
            (None, None, top(true, false)),
            (None, None, top(true, true)),
            (range, keys, top(true, false)),
        ];
        for (sum, (range, keys, top)) in left_out.iter_mut().zip(cases) {
            let wanted = Wanted { range, keys, top };
            let mut stream = run.open(&ReadCancellation::default(), || Ok(GRANTED));
            wanted.tell(&mut stream);
            let mut kept = Vec::new();
            while let Some(mut rows) = next(&mut stream) {
                rows.retain(|&(key, _)| wanted.keeps(key));
                if top.is_some() {
                    let keys: Vec<_> = rows.iter().filter_map(|&(key, _)| key).collect();
                    assert!(stream.offer_top(&keys, rows.len() - keys.len()));
                }
                kept.extend(rows);
            }
            let case = format!("{wanted:?} without {deleted:?} of {files:?}");
            assert_eq!(wanted.result(kept), wanted.result(plain.clone()), "{case}");
            let late = stream.completed_observation().unwrap().late.expect(&case);
            sum.files_skipped += late.files_skipped;
            sum.rows_skipped += late.rows_skipped;
        }
    }
    for (case, late) in left_out.iter().enumerate() {
        assert!(late.files_skipped > 10, "{case}: {left_out:?}");
        // Only a cutoff leaves out single rows. In the last case it seldom
        // has enough rows.
        let cutoff = late.rows_skipped > 10;
        assert!(case == 6 || cutoff == (case >= 2), "{case}: {left_out:?}");
    }
}

#[test]
fn only_an_accepted_condition_shows_in_the_observation() {
    let run = publish_run(&stairs(), PLAIN, &[]);
    let mut stream = run.open(&ReadCancellation::default(), || Ok(GRANTED));
    for refused in [
        stream.narrow_to_range(KEY, 2, 1),
        stream.narrow_to_range(NOTE, 0, 1),
        stream.narrow_to_keys(KEY, &[]),
        stream.narrow_to_keys(999, &[1]),
        stream.start_top(KEY, 0, RISING),
        stream.start_top(KEY, TOP_KEYS_MAX + 1, RISING),
        stream.start_top(NOTE, 1, RISING),
        stream.offer_top(&[1], 0),
    ] {
        assert!(!refused);
    }
    assert_eq!(next(&mut stream).unwrap().len(), 3);
    assert!(!stream.start_top(KEY, 1, RISING), "a file is open");
    while next(&mut stream).is_some() {}
    assert_eq!(stream.completed_observation().unwrap().late, None);

    // Accepted ones show, also when they leave out nothing.
    for (range, files_skipped) in [((0, 32), 0), ((10, 12), 3), ((50, 60), 4)] {
        let mut stream = run.open(&ReadCancellation::default(), || Ok(GRANTED));
        assert!(stream.narrow_to_range(KEY, range.0, range.1));
        assert!(stream.completed_observation().is_none());
        while next(&mut stream).is_some() {}
        let observed = stream.completed_observation().unwrap();
        let late = LateConditionStats {
            files_skipped,
            rows_skipped: 0,
        };
        assert_eq!(observed.late, Some(late));
        // A file left out was never opened.
        assert_eq!(observed.scan.groups.considered, 4 - files_skipped);
        // An ended run takes nothing, and its observation stays.
        assert!(!stream.narrow_to_range(KEY, 0, 1));
        assert!(!stream.start_top(KEY, 1, RISING));
        assert!(!stream.offer_top(&[1], 0));
        assert_eq!(stream.completed_observation(), Some(observed));
    }
    // A condition told after the offer is refused: the run has to be repeated.
    let mut stream = run.open(&ReadCancellation::default(), || Ok(GRANTED));
    assert!(stream.start_top(KEY, 2, RISING));
    assert_eq!(next(&mut stream).unwrap().len(), 3);
    assert!(stream.offer_top(&[0, 1], 0));
    assert!(!stream.narrow_to_keys(KEY, &[2]));
    assert!(!stream.narrow_to_range(KEY, 2, 3));
}

/// Were the first offer forgotten, the range would be taken, and the best row
/// in it could be one that the cutoff had left out.
#[test]
fn a_refused_date_offer_does_not_reopen_the_conditions() {
    let shape = Shape {
        key_type: "date",
        ..PLAIN
    };
    let run = publish_run(&stairs(), shape, &[]);
    let mut stream = run.open(&ReadCancellation::default(), || Ok(GRANTED));
    assert!(stream.start_top(KEY, 12, RISING));
    let batch = stream.next_batch().unwrap().unwrap();
    let days = batch.record_batch().column(0).as_primitive::<Date32Type>();
    let days: Vec<_> = days.iter().flatten().map(i64::from).collect();
    assert!(stream.offer_top(&days, 0));
    drop(batch);
    assert!(stream.next_batch().unwrap().is_some());
    assert!(!stream.offer_top(&[1 << 40], 0));
    assert!(!stream.narrow_to_range(ROW, 1, 2));
    assert!(stream.next_batch().unwrap().is_some());
    assert!(!stream.narrow_to_range(ROW, 1, 2));
    assert!(!stream.narrow_to_keys(ROW, &[1]));
}

#[test]
fn each_pull_checks_grant_and_cancellation_as_before() {
    let run = publish_run(&stairs(), PLAIN, &[]);
    let checks = std::cell::Cell::new(0);
    let allowed = std::cell::Cell::new(true);
    let grant = || {
        checks.set(checks.get() + 1);
        if allowed.get() {
            Ok(GRANTED)
        } else {
            Err(VisibleReadError::PermissionDenied("revoked".into()))
        }
    };
    let cost = |narrow: bool| {
        checks.set(0);
        let mut stream = run.open(&ReadCancellation::default(), grant);
        let opened = checks.replace(0);
        if narrow {
            assert!(stream.narrow_to_keys(KEY, &[0, 31]));
            assert!(stream.start_top(KEY, 12, RISING));
            assert_eq!(checks.get(), 0);
        }
        let mut pulls = 1;
        while next(&mut stream).is_some() {
            pulls += 1;
        }
        assert_eq!(checks.get(), 2 * pulls);
        (opened, pulls)
    };
    let (opened, pulls) = cost(false);
    assert_eq!(pulls, 5);
    // Two files are left out, and nothing else changes.
    assert_eq!(cost(true), (opened, 3));

    for cancel in [false, true] {
        let token = ReadCancellation::default();
        let mut stream = run.open(&token, grant);
        assert!(stream.start_top(KEY, 2, RISING));
        assert_eq!(next(&mut stream).unwrap().len(), 3);
        assert!(stream.offer_top(&[0, 1], 0));
        if cancel {
            token.cancel();
        } else {
            allowed.set(false);
        }
        // Every other file is beyond the cutoff. The refusal still comes first.
        let refused = stream.next_batch().unwrap_err();
        assert_eq!(
            matches!(refused, VisibleReadError::PermissionDenied(_)),
            !cancel
        );
        assert_eq!(stream.completed_observation(), None);
        assert!(!stream.offer_top(&[2], 0));
        allowed.set(true);
        assert!(stream.next_batch().is_err());
    }
}

/// A long stretch without a row to give stays under the grant.
#[test]
fn a_pull_asks_for_the_grant_after_each_file_without_a_row() {
    let absent = Shape {
        bounds: false,
        ..PLAIN
    };
    // Each file holds keys on both sides of the wanted one, so its rows are
    // left out one by one. In the second table its one row group is.
    let mixed = [0, 1, 2, 200].map(|n| vec![Some(n), Some(300)]);
    for (files, key) in [(mixed, 200), (stairs(), 31)] {
        let run = publish_run(&files, absent, &[]);
        let wanted = || {
            vec![IntegerPredicate {
                field_id: KEY,
                test: IntegerCondition::Compare(IntegerComparison::Eq, key),
            }]
        };
        let asked = std::cell::Cell::new(0);
        let limit = std::cell::Cell::new(usize::MAX);
        let grant = || {
            asked.set(asked.get() + 1);
            if asked.get() <= limit.get() {
                Ok(GRANTED)
            } else {
                Err(VisibleReadError::PermissionDenied("revoked".into()))
            }
        };
        let token = ReadCancellation::default();
        let mut stream = run.open_with(&token, wanted(), grant);
        asked.set(0);
        assert_eq!(next(&mut stream).unwrap().len(), 1);
        // Before and after the pull, and once for each of three files.
        assert_eq!(asked.get(), 5);

        // The grant ends during the pull. The next file is not there to open.
        let mut stream = run.open_with(&token, wanted(), grant);
        asked.set(0);
        limit.set(2);
        std::fs::remove_file(run.dir.path().join("2.parquet")).unwrap();
        for _ in 0..2 {
            let refused = stream.next_batch().unwrap_err();
            assert!(
                matches!(refused, VisibleReadError::PermissionDenied(_)),
                "{refused:?}"
            );
        }
        assert_eq!(asked.get(), 3);
        assert!(stream.completed_observation().is_none());
    }
}

/// The price of that in a table of many small files: at most one more callback
/// for each file that is opened. The requests of such files are counted in
/// `read_task_tests/row_hints.rs`.
#[test]
fn many_small_files_ask_at_most_once_each() {
    const FILES: usize = 300;
    let table = |keys: [i64; 2], bounds| {
        let mut files = vec![keys.map(Some).to_vec(); FILES];
        files[FILES - 1] = vec![Some(200), Some(300)];
        publish_run(&files, Shape { bounds, ..PLAIN }, &[])
    };
    let asked = |run: &Recorded, hints: Vec<IntegerPredicate>| {
        let asked = std::cell::Cell::new(0);
        let grant = || {
            asked.set(asked.get() + 1);
            Ok(GRANTED)
        };
        let mut stream = run.open_with(&ReadCancellation::default(), hints, grant);
        asked.set(0);
        let rows = std::iter::from_fn(|| next(&mut stream)).flatten().count();
        (rows, asked.get())
    };
    let wanted = || {
        vec![IntegerPredicate {
            field_id: KEY,
            test: IntegerCondition::Compare(IntegerComparison::Eq, 200),
        }]
    };
    // Around each pull: one that gives the row, and one that finds the end.
    let pulls = 2 * 2;
    // The rows are left out one by one.
    let around = table([1, 300], false);
    assert_eq!(asked(&around, wanted()), (1, FILES - 1 + pulls));
    // Without a condition each file gives a batch.
    assert_eq!(asked(&around, Vec::new()), (2 * FILES, 2 * (FILES + 1)));
    // Each file rules out its row group.
    let beside = table([1, 2], false);
    assert_eq!(asked(&beside, wanted()), (1, FILES - 1 + pulls));
    // The manifest rules out the files, and none is opened.
    assert_eq!(asked(&table([1, 2], true), wanted()), (1, pulls));
}

/// Runs of five rows with one key, whose values are 5, 5, 6, 7 and 7.
fn pairs_run() -> Recorded {
    let keys = [0, 50].map(|low| (0..500).map(|i| Some(low + i / 5)).collect::<Rows>());
    let value = |i: i64| Some([5, 5, 6, 7, 7][usize::try_from(i % 5).unwrap()]);
    let values = [0; 2].map(|_| (0..500).map(value).collect::<Rows>());
    // The first run of the first file, so that no gap comes up.
    let places: Vec<_> = (0..5).map(|i| (0, i)).collect();
    let table = publish_holding(&keys, &values, PLAIN, &[], &places);
    record_run(table, PLAIN, &[KEY, ROW])
}

fn keys_above(rows: &Pairs, low: i64) -> usize {
    let mut seen = std::collections::BTreeMap::<_, std::collections::BTreeSet<_>>::new();
    for &(key, value) in rows.iter().filter(|(_, value)| *value > low) {
        seen.entry(key).or_default().insert(value);
    }
    seen.values().filter(|values| values.len() > 1).count()
}

#[test]
fn a_recorded_run_reduces_on_request_and_says_so() {
    let run = pairs_run();
    let open = || run.open(&ReadCancellation::default(), || Ok(GRANTED));
    let rest = |stream: &mut RunStream<'_>| -> Pairs {
        std::iter::from_fn(|| next(stream)).flatten().collect()
    };
    let mut stream = open();
    let all = rest(&mut stream);
    assert_eq!((all.len(), keys_above(&all, 0)), (995, 149));
    assert_eq!(stream.completed_observation().unwrap().membership, None);
    assert!(!stream.reduce_membership(KEY, ROW), "the run has ended");

    let mut stream = open();
    assert!(stream.reduce_membership(KEY, ROW));
    assert!(!stream.reduce_membership(KEY, KEY));
    let kept = rest(&mut stream);
    assert_eq!(keys_above(&kept, 0), 149);
    let observed = stream.completed_observation().unwrap();
    let counts = observed.membership.unwrap().counts.unwrap();
    assert_eq!((counts.live, counts.batches_reduced), (995, 2));
    assert_eq!(counts.emitted, kept.len() as u64);
    assert!(kept.len() < 500, "{counts:?}");
    assert_eq!(observed.late, None);
    let wire = serde_json::to_value(observed).unwrap();
    assert_eq!(wire["membership"]["live"], 995);
    assert_eq!(wire["membership"]["first_decline"], "none");
    assert_eq!(wire["membership"]["refused"], serde_json::Value::Null);

    // A filter on the value before the first pull leaves an ordinary read, and
    // the observation says why.
    for first in [false, true] {
        let mut stream = open();
        assert!(!first || stream.reduce_membership(KEY, ROW));
        assert!(stream.narrow_to_range(ROW, 6, 9));
        assert!(first || !stream.reduce_membership(KEY, ROW));
        assert!(stream.failure().is_none());
        assert_eq!(keys_above(&rest(&mut stream), 5), 149);
        let wire = serde_json::to_value(stream.completed_observation()).unwrap();
        assert_eq!(wire["membership"], json!({"refused": "filter"}));
    }

    // After it, the run fails, and a grant that is gone by then comes first.
    let allowed = std::cell::Cell::new(true);
    let grant = || {
        let revoked = || VisibleReadError::PermissionDenied("revoked".into());
        allowed.get().then_some(GRANTED).ok_or_else(revoked)
    };
    let mut stream = run.open(&ReadCancellation::default(), grant);
    assert!(stream.reduce_membership(KEY, ROW));
    assert!(next(&mut stream).is_some());
    assert!(!stream.narrow_to_range(ROW, 6, 9));
    allowed.set(false);
    for _ in 0..2 {
        let refused = stream.next_batch().unwrap_err();
        let denied = |e: &VisibleReadError| matches!(e, VisibleReadError::PermissionDenied(_));
        assert!(denied(&refused) && denied(stream.failure().unwrap()));
    }

    // It can say why before the next pull.
    let mut stream = open();
    assert!(stream.reduce_membership(KEY, ROW));
    assert!(next(&mut stream).is_some());
    assert!(!stream.reduce_membership(KEY, ROW));
    assert!(stream.narrow_to_keys(KEY, &[1, 60]));
    assert!(stream.failure().is_none());
    assert!(!stream.narrow_to_range(ROW, 6, 9));
    let why = stream.failure().unwrap().to_string();
    assert!(why.contains("another field than the key"), "{why}");
    for _ in 0..2 {
        assert_eq!(stream.next_batch().unwrap_err().to_string(), why);
        assert_eq!(stream.failure().unwrap().to_string(), why);
    }
    assert_eq!(stream.completed_observation(), None);
}
