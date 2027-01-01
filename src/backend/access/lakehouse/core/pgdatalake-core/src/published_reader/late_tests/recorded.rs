//! Late conditions of a recorded run: the same rows as the same run without
//! them, and a completed observation that shows what they left out.
use super::*;
use crate::catalog::run_input::{RunRecord, RunRequest};
use crate::published_reader::local_run::{LocalPublishedTable, LocalRunBinding};
use crate::published_reader::run::{
    LateConditionStats, RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunStream,
};
use crate::published_reader::VisibleReadError;

type Pairs = Vec<(Option<i64>, i64)>;

struct Recorded {
    dir: tempfile::TempDir,
    digest: String,
    request: RunRequest,
    record: RunRecord,
}

fn publish_run(files: &[Rows; 4], shape: Shape, deleted: &[i64]) -> Recorded {
    let (dir, digest) = publish(files, shape, deleted);
    let selection = json!({"kind": "exact"});
    let mut input = json!({"resolved_by": "static_metadata", "authority": "trial",
        "profile": "local", "binding_id": "events", "generation": 1, "table_uuid": TABLE,
        "ref": "main", "field_ids": [KEY, ROW, NOTE], "snapshot_id": PIN.to_string(),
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
            },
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
