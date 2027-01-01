//! Exercise the helper on the same signed Iceberg fixture as the SQL reader.
use super::*;
use crate::scan_helpers::{FileBatch, HelperPlan, UnitError};
use std::sync::atomic::{AtomicUsize, Ordering};

fn unit(
    fixture: &SignedFixture,
    columns: &[&str],
    options: ReadTaskOptions<'_>,
    token: ReadCancellation,
) -> HelperPlan {
    HelperPlan::new(
        &fixture.plan(None).prepare_managed().unwrap(),
        columns.iter().map(|name| (*name).to_owned()).collect(),
        options,
        token,
    )
    .unwrap()
}

// Return the owned buffers only after both the cursor and helper have gone.
fn collect(plan: HelperPlan, file: u64) -> Vec<FileBatch> {
    std::thread::spawn(move || {
        let mut batches = Vec::new();
        plan.run_file(file, |batch| {
            batches.push(batch);
            Ok(())
        })
        .unwrap();
        batches
    })
    .join()
    .unwrap()
}

#[test]
fn only_admission_may_call_the_host_probe() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn probe() -> bool {
        CALLS.fetch_add(1, Ordering::Relaxed);
        false
    }
    let fixture = SignedFixture::ordinary();
    let read = fixture
        .plan_with_interrupt(None, Some(probe))
        .prepare_managed()
        .unwrap();
    let options = ReadTaskOptions {
        interrupt: Some(probe),
        ..Default::default()
    };
    let plan = HelperPlan::new(
        &read,
        vec!["score".into()],
        options,
        ReadCancellation::default(),
    )
    .unwrap();
    assert!(CALLS.swap(0, Ordering::Relaxed) > 0);
    let batches = collect(plan, 0);
    assert_eq!(CALLS.load(Ordering::Relaxed), 0);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].live_idx, [1, 2]);
    assert!(fixture.requests().iter().all(|r| r.name != LATER));
}

#[test]
fn one_file_preserves_serial_positions_filters_and_projected_values() {
    let fixture = SignedFixture::ordinary();
    for file in 0..=1 {
        let projection = ["label", "score", "score"];
        let predicate = Arc::new(ScanPredicate::Eq {
            field: "score".into(),
            value: json!(20),
        });
        let options = ReadTaskOptions {
            join_predicate: Some(&predicate),
            preferences: crate::read_policy::ReadPreferences {
                window_growth: Some(ReadWindowGrowth::Budgeted),
                ..Default::default()
            },
            ..Default::default()
        };
        let read = fixture.plan(None).prepare_managed().unwrap();
        let mut serial = read.open_task(file, &projection, options).unwrap();
        let reference = serial.next_batch().unwrap().unwrap();
        assert_eq!(reference.live_idx, [1, 2]);
        let batches = collect(
            unit(&fixture, &projection, options, ReadCancellation::default()),
            file,
        );
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        assert_eq!(b.file, file);
        assert_eq!(b.start_abs, reference.start_abs);
        assert_eq!(b.live_idx, reference.live_idx);
        assert_eq!(b.data.num_rows(), reference.rows);
        assert_eq!(b.data.num_columns(), 3);
        let labels = b
            .data
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            labels.iter().skip(1).collect::<Vec<_>>(),
            [None, Some("keep")]
        );
        for &row in &reference.live_idx {
            let i = row as usize;
            let col = &reference.cols[0];
            assert_eq!(
                labels.iter().nth(i).unwrap(),
                (col.nulls[i] == 0).then(|| crate::ffi::text_at(col, i))
            );
        }
        for c in [1, 2] {
            let scores = b
                .data
                .column(c)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let col = &reference.cols[c];
            for &row in &reference.live_idx {
                let i = row as usize;
                assert_eq!(
                    scores.iter().nth(i).unwrap(),
                    (col.nulls[i] == 0).then(|| col.i64s()[i])
                );
            }
            let values: Vec<_> = scores.iter().skip(1).collect();
            assert_eq!(values, [Some(20), (file == 0).then_some(20)]);
        }
        assert!(serial.next_batch().unwrap().is_none());
    }
    let batches = collect(
        unit(
            &fixture,
            &[],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        ),
        0,
    );
    assert_eq!(batches[0].data.num_columns(), 0);
    assert_eq!(batches[0].data.num_rows(), 3);
    assert_eq!(batches[0].live_idx, [1, 2]);
}

fn wide_file() -> SignedFixture {
    use arrow::array::BinaryArray;
    let count = 2_051;
    let first = parquet(vec![
        (
            "old_label",
            Some(11),
            Arc::new(StringArray::from(vec!["keep"; count])),
        ),
        (
            "old_score",
            Some(7),
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(count).unwrap(),
            )),
        ),
        (
            "old_prefix",
            Some(17),
            Arc::new(BinaryArray::from_iter_values(
                (0..count).map(usize::to_le_bytes),
            )),
        ),
    ]);
    let mut objects = with_label_delete(first, Vec::new(), "long", "binary");
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    entries[0].data_file.record_count = i64::try_from(count).unwrap();
    let bytes = build_manifest_bytes_entries(&entries[..1]).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    list[0].added_files_count = Some(1);
    list[0].added_rows_count = Some(i64::try_from(count).unwrap());
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    SignedFixture::new(objects, ProviderResponse::Available)
}

#[test]
fn owned_batches_keep_binary_bytes_and_absolute_offsets_after_join() {
    use arrow::array::BinaryArray;
    let fixture = wide_file();
    let batches = collect(
        unit(
            &fixture,
            &["prefix"],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        ),
        0,
    );
    assert_eq!(batches.len(), 3);
    let mut next = 0_usize;
    for b in batches {
        assert_eq!(b.start_abs, next as u64);
        assert_eq!(b.data.num_columns(), 1);
        let values = b
            .data
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for index in b.live_idx {
            assert_eq!(b.start_abs + u64::from(index), next as u64);
            assert_eq!(values.value(index as usize), next.to_le_bytes());
            next += 1;
        }
    }
    assert_eq!(next, 2_051);
}

#[test]
fn a_cancel_after_first_delivery_stops_even_buffered_batches() {
    let fixture = wide_file();
    let token = ReadCancellation::default();
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        token.clone(),
    );
    let (send, recv) = mpsc::sync_channel(0);
    let (resume, wait) = mpsc::channel();
    let task = std::thread::spawn(move || {
        plan.run_file(0, |batch| {
            send.send(batch.start_abs).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
    });
    assert_eq!(recv.recv_timeout(Duration::from_secs(5)).unwrap(), 0);
    token.cancel();
    resume.send(()).unwrap();
    drop(recv);
    assert!(matches!(task.join().unwrap(), Err(UnitError::Cancelled)));
}

#[test]
fn cancelling_a_held_file_read_precedes_the_origin_response() {
    let token = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::Held {
            object: FIRST,
            cancellation: token.clone(),
            release: Some(held),
        },
    );
    let plan = unit(&fixture, &["score"], ReadTaskOptions::default(), token);
    let result = std::thread::spawn(move || plan.run_file(0, |_| panic!("unexpected delivery")))
        .join()
        .unwrap();
    release.send(()).unwrap();
    assert!(matches!(result, Err(UnitError::Cancelled)), "{result:?}");
}

#[test]
fn a_panic_is_a_typed_failure_and_a_bad_index_never_opens_data() {
    let fixture = SignedFixture::ordinary();
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    );
    let before = fixture.requests();
    let task = std::thread::spawn(move || {
        let bad = plan.run_file(2, |_| panic!("out-of-range delivery"));
        (bad, plan)
    });
    let (bad, plan) = task.join().unwrap();
    assert!(matches!(
        bad,
        Err(UnitError::Task(TaskOpenError::IndexOutOfRange(2)))
    ));
    assert_eq!(fixture.requests(), before);
    let result = std::thread::spawn(move || plan.run_file(0, |_| panic!("injected sink panic")))
        .join()
        .unwrap();
    assert!(matches!(result, Err(UnitError::Panicked)));
}

#[test]
fn positions_survive_both_delete_kinds_and_empty_filters_emit_nothing() {
    let mut objects = fixture_objects(Some(7));
    add_position_delete(&mut objects, 1);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let batches = collect(
        unit(
            &fixture,
            &["score"],
            ReadTaskOptions::default(),
            ReadCancellation::default(),
        ),
        0,
    );
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].start_abs, 0);
    assert_eq!(batches[0].live_idx, [2]);
    let predicate = Arc::new(ScanPredicate::Eq {
        field: "score".into(),
        value: json!(99),
    });
    let filtered = unit(
        &fixture,
        &["score"],
        ReadTaskOptions {
            join_predicate: Some(&predicate),
            ..Default::default()
        },
        ReadCancellation::default(),
    );
    assert!(collect(filtered, 0).is_empty());
}

#[test]
fn cancellation_before_dispatch_opens_nothing() {
    let fixture = SignedFixture::ordinary();
    let token = ReadCancellation::default();
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        token.clone(),
    );
    let before = fixture.requests();
    token.cancel();
    let result = std::thread::spawn(move || plan.run_file(0, |_| panic!("cancelled delivery")))
        .join()
        .unwrap();
    assert!(matches!(result, Err(UnitError::Cancelled)));
    assert_eq!(fixture.requests(), before);
}

#[test]
fn admission_declines_recorded_reads_budgeted_hosts_and_conflicting_tokens() {
    let fixture = SignedFixture::ordinary();
    let read = || fixture.plan(None).prepare_managed().unwrap();
    let admit =
        |read, options| HelperPlan::new(&read, Vec::new(), options, ReadCancellation::default());
    let mut recorded = read();
    recorded
        .set_recorded_cache(crate::reuse::ranges::RecordedData {
            owner: crate::ReaderCache::new(0, 0),
            domain: [0; 32],
            validators: None,
        })
        .unwrap();
    assert!(admit(recorded, ReadTaskOptions::default()).is_none());
    let other = ReadCancellation::default();
    assert!(admit(
        read(),
        ReadTaskOptions {
            cancellation: Some(&other),
            ..Default::default()
        }
    )
    .is_none());
    let budgeted = read();
    crate::memory::front::set_enabled(true);
    let result = admit(budgeted, ReadTaskOptions::default());
    crate::memory::front::set_enabled(false);
    assert!(result.is_none());
}

#[test]
fn a_denied_range_is_a_task_error_and_never_advances_to_the_next_file() {
    let fixture = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::DenyRange(FIRST));
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    );
    let result = std::thread::spawn(move || plan.run_file(0, |_| panic!("denied delivery")))
        .join()
        .unwrap();
    assert!(
        matches!(result, Err(UnitError::Task(TaskOpenError::Storage(_)))),
        "{result:?}"
    );
    let requests = fixture.requests();
    assert!(requests
        .iter()
        .any(|r| r.name == FIRST && r.method == Method::Get));
    assert!(requests.iter().all(|r| r.name != LATER));
}

#[test]
fn a_sink_can_stop_after_one_batch() {
    let fixture = wide_file();
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    );
    let result = std::thread::spawn(move || {
        plan.run_file(0, |batch| {
            assert_eq!(batch.start_abs, 0);
            Err(UnitError::Cancelled)
        })
    })
    .join()
    .unwrap();
    assert!(matches!(result, Err(UnitError::Cancelled)));
}

#[test]
fn uncached_replay_and_worker_import_cannot_enter_the_helper() {
    use crate::catalog::publication::{hex_digest, sha256};
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let binding = ReadBinding::new(
        UUID,
        ROOT.into(),
        "site".into(),
        "us-east-1".into(),
        &fixture.endpoint,
        "fixture".into(),
    )
    .unwrap();
    let recorded = || {
        binding
            .observe(&["ns"], "events", fixture.client(), None)
            .unwrap()
            .plan_recorded(PIN, 0, Some(&witness), None)
            .unwrap()
    };
    let direct = fixture.plan(None).prepare_managed().unwrap();
    let worker = PreparedReadPlan::from_export(direct.to_export()).unwrap();
    for (source, read) in [
        ("recorded", recorded().prepare().unwrap()),
        ("managed replay", recorded().prepare_managed().unwrap()),
        ("worker", worker),
        ("generic preparation", fixture.plan(None).prepare().unwrap()),
    ] {
        assert!(
            HelperPlan::new(
                &read,
                vec!["score".into()],
                ReadTaskOptions::default(),
                ReadCancellation::default()
            )
            .is_none(),
            "admitted {source}"
        );
    }
    assert!(fixture
        .requests()
        .iter()
        .all(|r| !matches!(r.name, FIRST | LATER)));
}

#[test]
fn pool_delivers_every_signed_file_once_and_can_stop_after_one_batch() {
    use crate::scan_helpers::{Limits, ScanPool};
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    let plan = unit(
        &fixture,
        &["score", "score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    );
    let limits = Limits {
        workers: 2,
        batches: 2,
        bytes: BYTE_BUDGET,
        caller_bytes: 0,
        execution_bytes: 0,
    };
    let mut pool = ScanPool::start(plan, limits).unwrap();
    let mut files = Vec::new();
    while let Some(b) = pool.next().unwrap() {
        assert_eq!(b.start_abs, 0);
        assert_eq!(&b.columns[0], &b.columns[1]);
        if b.file == 0 {
            assert_eq!(b.live_idx, [1, 2]);
        } else {
            assert_eq!(b.live_idx, [0, 1, 2]);
        }
        files.push(b.file);
    }
    files.sort_unstable();
    assert_eq!(files, [0, 1, 2, 3]);

    let wide = wide_file();
    let token = ReadCancellation::default();
    let plan = unit(
        &wide,
        &["prefix"],
        ReadTaskOptions::default(),
        token.clone(),
    );
    let mut pool = ScanPool::start(plan, limits).unwrap();
    let first = pool.next().unwrap().unwrap();
    pool.stop();
    assert!(token.is_cancelled());
    assert!(pool.next().unwrap().is_none());
    assert_eq!(
        first.columns[0]
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .unwrap()
            .value(17),
        17_usize.to_le_bytes()
    );
}

#[test]
fn pool_cancels_a_held_get_before_the_response() {
    use crate::scan_helpers::{Limits, ScanPool};
    let token = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::Held {
            object: FIRST,
            cancellation: token.clone(),
            release: Some(held),
        },
    );
    let plan = unit(&fixture, &["score"], ReadTaskOptions::default(), token);
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 2,
            batches: 2,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    let result = pool.next();
    release.send(()).unwrap();
    assert!(matches!(result, Err(UnitError::Cancelled)));
}

pub(crate) fn ffi_fixture(
    wide: bool,
    held: Option<(ReadCancellation, mpsc::Receiver<()>)>,
) -> (PreparedReadPlan, impl Fn() -> usize) {
    let fixture = if let Some((cancellation, release)) = held {
        SignedFixture::new(
            embedded_cache::portable::portable_table().0,
            ProviderResponse::Held {
                object: FIRST,
                cancellation,
                release: Some(release),
            },
        )
    } else if wide {
        wide_file()
    } else {
        SignedFixture::ordinary()
    };
    (fixture.plan(None).prepare_managed().unwrap(), move || {
        fixture.requests().len()
    })
}

/// The ordinary files behind a store that refuses ranges of one of them
/// (`denied`) or has no such object (`!denied`).
pub(crate) fn ffi_fixture_without(object: &'static str, denied: bool) -> PreparedReadPlan {
    let response = if denied {
        ProviderResponse::DenyRange(object)
    } else {
        ProviderResponse::Absent(object)
    };
    let fixture = SignedFixture::new(fixture_objects(Some(7)), response);
    let plan = fixture.plan(None).prepare_managed().unwrap();
    // The origin outlives the test: its thread ends with the process.
    std::mem::forget(fixture);
    plan
}

pub(crate) const FFI_FIRST: &str = FIRST;
pub(crate) const FFI_LATER: &str = LATER;

#[test]
fn opens_follow_demand_and_partial_grants_without_reusing_a_permit() {
    use crate::scan_helpers::{Limits, Pull, ScanPool};
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::for_helpers(1).unwrap(),
    );
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 3,
            batches: 3,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    let observe = || {
        fixture
            .requests()
            .into_iter()
            .filter(|r| matches!(r.name, FIRST | LATER | LOOKAHEAD | LAST))
            .map(|r| r.name)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let pull = |pool: &mut ScanPool| pool.next_interruptible(|| false).unwrap();
    assert!(matches!(pull(&mut pool), Pull::Open(1)));
    assert!(observe().is_empty());
    pool.open(1, || false).unwrap();
    assert_eq!(observe(), [FIRST].into());
    assert!(matches!(pull(&mut pool), Pull::Batch(b) if b.file == 0));
    // The first worker may still be at the end of its file.
    let Pull::Open(ask) = pull(&mut pool) else {
        panic!("the idle workers asked for no file")
    };
    assert!((2..=3).contains(&ask), "asked for {ask}");
    assert!(matches!(pull(&mut pool), Pull::Open(again) if again == ask));
    assert_eq!(observe(), [FIRST].into());
    pool.open(1, || false).unwrap();
    assert_eq!(observe(), [FIRST, LATER].into());
    let mut files = Vec::new();
    loop {
        match pull(&mut pool) {
            Pull::Open(ask) => pool.open(ask, || false).unwrap(),
            Pull::Batch(b) => files.push(b.file),
            Pull::End => break,
        }
    }
    files.sort_unstable();
    assert_eq!(files, [1, 2, 3]);
    assert_eq!(observe(), [FIRST, LATER, LOOKAHEAD, LAST].into());
}

#[test]
fn a_held_open_keeps_its_grant_until_the_caller_cancels_and_joins() {
    use crate::scan_helpers::{Limits, Pull, ScanPool};
    let started = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        lookahead_objects(),
        ProviderResponse::Held {
            object: LOOKAHEAD,
            cancellation: started.clone(),
            release: Some(held),
        },
    );
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    );
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 2,
            batches: 2,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    assert_eq!(pool.next().unwrap().unwrap().file, 0);
    // The held file is the third. A worker may ask for the second alone.
    let mut polls = 0;
    let result = loop {
        if let Pull::Open(ask) = pool.next_interruptible(|| false).unwrap() {
            let result = pool.open(ask, || {
                polls += 1;
                started.is_cancelled()
            });
            if result.is_err() {
                break result;
            }
        }
    };
    release.send(()).unwrap();
    assert!(started.is_cancelled() && polls >= 2);
    assert!(matches!(result, Err(UnitError::Cancelled)));
    assert!(pool.next().unwrap().is_none());
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RefundVector {
    version: u8,
    projection: [String; 1],
    workers: usize,
    open_grant: u32,
    range_slots: usize,
    range_bytes: usize,
    first_live_idx: [u32; 2],
    first_scores: [i64; 2],
    retry_file_rows: [(u64, usize); 4],
}

impl RefundVector {
    fn matches_scores(&self, scores: &Int64Array) -> bool {
        use arrow::array::Array as _;

        self.first_live_idx
            .into_iter()
            .zip(self.first_scores)
            .all(|(row, expected)| {
                let index = usize::try_from(row).unwrap();
                scores.is_valid(index) && scores.value(index) == expected
            })
    }
}

#[test]
fn refund_scores_reject_nulls_with_the_expected_backing_values() {
    let case = refund_vector();
    assert_eq!(case.first_live_idx, [1, 2]);
    let [a, b] = case.first_scores;
    // All three arrays have identical physical values. Only row zero is deleted.
    for (valid, matches) in [
        ([false, true, true], true),
        ([true, false, true], false),
        ([true, true, false], false),
    ] {
        let scores = Int64Array::new(vec![0, a, b].into(), Some(valid.to_vec().into()));
        assert_eq!(case.matches_scores(&scores), matches, "{valid:?}");
    }
}

fn refund_vector() -> RefundVector {
    let json = include_str!("../../tests/fixtures/reader-f6-refund-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let case: RefundVector = serde_json::from_str(json).unwrap();
    assert_eq!(case.version, 1);
    assert_eq!(case.projection, ["score"]);
    assert_eq!((case.workers, case.open_grant), (4, 1));
    assert_eq!((case.range_slots, case.range_bytes), (1, BYTE_BUDGET));
    case
}

/// Reads a pool to its end, opening whatever it asks for, and returns each
/// batch's file and live row count in file order.
fn drained_files(retry: &mut crate::scan_helpers::ScanPool) -> Vec<(u64, usize)> {
    use crate::scan_helpers::Pull;

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let expired = || std::time::Instant::now() > deadline;
    let mut files = Vec::new();
    loop {
        match retry.next_interruptible(expired).unwrap() {
            Pull::Open(ask) => retry.open(ask, expired).unwrap(),
            Pull::Batch(batch) => files.push((batch.file, batch.live_idx.len())),
            Pull::End => break,
        }
    }
    files.sort_unstable();
    files
}

fn refund_pool(
    case: &RefundVector,
    fixture: &SignedFixture,
    owner: &crate::published_reader::RangeAdmission,
) -> crate::scan_helpers::ScanPool {
    use crate::scan_helpers::{Limits, ScanPool};

    let token = ReadCancellation::for_helpers(case.range_slots)
        .unwrap()
        .with_range_admission(owner);
    ScanPool::start(
        unit(
            fixture,
            &case.projection.each_ref().map(String::as_str),
            ReadTaskOptions::default(),
            token,
        ),
        Limits {
            workers: case.workers,
            batches: case.workers,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap()
}

fn request_partial_grant(
    case: &RefundVector,
    fixture: &SignedFixture,
    owner: &crate::published_reader::RangeAdmission,
) -> (
    crate::scan_helpers::ScanPool,
    crate::scan_helpers::OutputBatch,
) {
    use crate::scan_helpers::Pull;

    let mut pool = refund_pool(case, fixture, owner);
    let first = pool.next().unwrap().unwrap();
    assert_eq!(first.file, 0);
    // Even if the first worker is still busy, three workers are idle.
    assert!(matches!(
        pool.next_interruptible(|| false),
        Ok(Pull::Open(3))
    ));
    (pool, first)
}

fn assert_refunded(
    case: &RefundVector,
    fixture: &SignedFixture,
    owner: &crate::published_reader::RangeAdmission,
    pool: &mut crate::scan_helpers::ScanPool,
    before: usize,
    admitted: u64,
) {
    use crate::scan_helpers::Pull;
    use futures_util::FutureExt;

    let stopped = owner.stats();
    assert_eq!(stopped.admitted, admitted + 1);
    assert_eq!((stopped.active_requests, stopped.active_bytes), (0, 0));
    assert!(pool.pruning_stats().is_none());
    let requests = fixture.requests();
    assert!(requests[..before]
        .iter()
        .all(|request| !matches!(request.name, LATER | LOOKAHEAD | LAST)));
    assert!(requests[before..]
        .iter()
        .all(|request| request.name == LATER));
    assert!(!pool.accepts(1));
    assert!(matches!(
        pool.open(1, || false),
        Err(UnitError::InvalidGrant)
    ));
    assert!(matches!(pool.next_interruptible(|| false), Ok(Pull::End)));
    assert!(pool.next().unwrap().is_none());
    assert_eq!(owner.stats(), stopped);
    assert_eq!(fixture.requests(), requests);

    // Zero counters alone cannot prove the semaphores returned their permits.
    let full = owner
        .acquire(owner.max_bytes())
        .now_or_never()
        .expect("range slot or bytes still held after terminal open")
        .unwrap();
    assert!(owner.acquire(0).now_or_never().is_none());
    let recovered = owner.stats();
    assert_eq!(recovered.admitted, stopped.admitted + 1);
    assert_eq!(
        (recovered.active_requests, recovered.active_bytes),
        (1, case.range_bytes)
    );
    drop(full);
}

fn assert_refund_retry(
    case: &RefundVector,
    fixture: &SignedFixture,
    owner: &crate::published_reader::RangeAdmission,
    pool: crate::scan_helpers::ScanPool,
) {
    // A fresh attempt reuses the same capacity while the old pool still exists.
    let admitted = owner.stats().admitted;
    let mut retry = refund_pool(case, fixture, owner);
    for file in [LOOKAHEAD, LAST] {
        assert_eq!(object_requests(fixture, 0, file), []);
    }
    assert_eq!(drained_files(&mut retry), case.retry_file_rows);
    let after = owner.stats();
    assert!(after.admitted > admitted);
    assert_eq!((after.active_requests, after.active_bytes), (0, 0));
    drop(pool);
}

fn assert_retained_scores(case: &RefundVector, first: &crate::scan_helpers::OutputBatch) {
    assert_eq!(first.live_idx, case.first_live_idx);
    let scores = first.columns[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(scores.len(), 3);
    assert!(case.matches_scores(scores));
}

#[test]
fn cancelling_a_partial_grant_returns_the_held_range_and_retires_pending_opens() {
    use crate::published_reader::RangeAdmission;

    let case = refund_vector();
    let started = ReadCancellation::default();
    let (release, held) = mpsc::channel();
    let fixture = SignedFixture::new(
        lookahead_objects(),
        ProviderResponse::Held {
            object: LATER,
            cancellation: started.clone(),
            release: Some(held),
        },
    );
    let owner = RangeAdmission::new(case.range_slots, case.range_bytes).unwrap();
    let (mut pool, first) = request_partial_grant(&case, &fixture, &owner);
    let before = fixture.requests().len();
    let admitted = owner.stats().admitted;
    let mut refused = false;
    let result = pool.open_with(
        case.open_grant,
        || {
            if !started.is_cancelled() {
                return false;
            }
            let live = owner.stats();
            assert_eq!(live.active_requests, 1);
            let requests = object_requests(&fixture, before, LATER);
            let (start, end) = requests.last().unwrap().range.unwrap();
            assert_eq!(live.active_bytes, end - start + 1);
            true
        },
        |want, opening| {
            assert_eq!((want, opening), (2, 1));
            refused = true;
            0
        },
    );
    assert!(refused);
    assert!(matches!(result, Err(UnitError::Cancelled)));
    assert!(pool.failed_file().is_none());
    assert_refunded(&case, &fixture, &owner, &mut pool, before, admitted);
    release.send(()).unwrap();
    assert_refund_retry(&case, &fixture, &owner, pool);
    assert_retained_scores(&case, &first);
}

fn assert_denied_open(
    case: &RefundVector,
    fixture: &SignedFixture,
    owner: &crate::published_reader::RangeAdmission,
    pool: &mut crate::scan_helpers::ScanPool,
) {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FailedOpen {
        version: u8,
        setup: String,
        deny_range: String,
        range_gets: usize,
        error: String,
        failed_file: u64,
        opened: bool,
    }

    let json = include_str!("../../tests/fixtures/reader-f6-failed-open-v1.json");
    assert!(json.trim_start().starts_with('{'));
    let failure: FailedOpen = serde_json::from_str(json).unwrap();
    assert_eq!(failure.version, 1);
    assert_eq!(failure.setup, "reader-f6-refund-v1.json");
    assert_eq!(failure.deny_range, LATER);
    assert_eq!(failure.range_gets, 1);
    assert_eq!(failure.error, "ReadDenied");
    assert_eq!((failure.failed_file, failure.opened), (1, false));

    let before = fixture.requests().len();
    let admitted = owner.stats().admitted;
    let result = pool.open(case.open_grant, || false);
    assert!(
        matches!(
            result,
            Err(UnitError::Task(TaskOpenError::Storage(
                StorageError::ReadDenied(_)
            )))
        ),
        "expected ReadDenied during open, got {result:?}"
    );
    let failed = pool.failed_file().unwrap();
    assert_eq!(
        (failed.file, failed.opened),
        (failure.failed_file, failure.opened)
    );
    let denied = object_requests(fixture, 0, LATER);
    assert_eq!(denied.len(), failure.range_gets);
    assert_eq!(denied[0].method, Method::Get);
    assert!(denied[0].range.is_some());
    assert_refunded(case, fixture, owner, pool, before, admitted);
}

#[test]
fn a_denied_partial_grant_returns_ranges_and_retires_pending_opens() {
    use crate::published_reader::RangeAdmission;

    let case = refund_vector();
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::DenyRange(LATER));
    let owner = RangeAdmission::new(case.range_slots, case.range_bytes).unwrap();
    let (mut pool, first) = request_partial_grant(&case, &fixture, &owner);
    assert_denied_open(&case, &fixture, &owner, &mut pool);
    let available = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    assert_refund_retry(&case, &available, &owner, pool);
    assert_retained_scores(&case, &first);
}

#[test]
fn a_denied_first_open_after_pruning_reports_the_physical_file() {
    use crate::published_reader::RangeAdmission;
    use crate::scan_helpers::Pull;

    let case = refund_vector();
    let mut objects = lookahead_objects();
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    let first = &mut entries[0].data_file;
    first.lower_bounds.insert(17, 10_i64.to_le_bytes().to_vec());
    first.upper_bounds.insert(17, 12_i64.to_le_bytes().to_vec());
    replace_data_manifest(&mut objects, &entries);
    let fixture = SignedFixture::new(objects.clone(), ProviderResponse::DenyRange(LATER));
    let owner = RangeAdmission::new(case.range_slots, case.range_bytes).unwrap();
    let mut pool = refund_pool(&case, &fixture, &owner);
    let before = fixture.requests();
    let idle = owner.stats();
    pool.narrow(Some(&Arc::new(ScanPredicate::Eq {
        field: "prefix".into(),
        value: json!(21),
    })));

    // Until a row is delivered, only one file may open. Invalid grants
    // must leave the same request pending without touching storage.
    for invalid in [0, 2] {
        assert!(matches!(
            pool.next_interruptible(|| false),
            Ok(Pull::Open(1))
        ));
        assert!(matches!(
            pool.open(invalid, || false),
            Err(UnitError::InvalidGrant)
        ));
    }
    assert!(matches!(
        pool.next_interruptible(|| false),
        Ok(Pull::Open(1))
    ));
    assert_eq!(fixture.requests(), before);
    assert_eq!(owner.stats(), idle);
    let stats = pool.pruning_stats().unwrap();
    assert_eq!((stats.files_skipped, stats.files_opened), (1, 0));

    // The first authorized open still belongs to physical file 1.
    assert_denied_open(&case, &fixture, &owner, &mut pool);
    assert_eq!(object_requests(&fixture, 0, FIRST), []);
    assert_eq!(pool.work().batches, vec![0; case.workers]);
    let available = SignedFixture::new(objects, ProviderResponse::Available);
    assert_refund_retry(&case, &available, &owner, pool);
}

#[test]
fn a_filtered_file_does_not_enable_speculative_opens() {
    use crate::scan_helpers::{Limits, Pull, ScanPool};
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    let predicate = Arc::new(ScanPredicate::Eq {
        field: "score".into(),
        value: json!(9999),
    });
    let plan = unit(
        &fixture,
        &["score"],
        ReadTaskOptions {
            join_predicate: Some(&predicate),
            ..Default::default()
        },
        ReadCancellation::for_helpers(1).unwrap(),
    );
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 3,
            batches: 3,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    for _ in 0..4 {
        assert!(matches!(
            pool.next_interruptible(|| false),
            Ok(Pull::Open(1))
        ));
        pool.open(1, || false).unwrap();
    }
    assert!(matches!(pool.next_interruptible(|| false), Ok(Pull::End)));
}

#[test]
fn helper_snapshots_keep_both_delete_kinds_after_session_exit_and_cancel_independently() {
    let mut objects = fixture_objects(Some(7));
    add_position_delete(&mut objects, 1);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let read = fixture.plan(None).prepare_managed().unwrap();
    let cancelled = ReadCancellation::default();
    let options = ReadTaskOptions::default();
    let first = HelperPlan::new(&read, vec!["score".into()], options, cancelled.clone()).unwrap();
    let second = HelperPlan::new(
        &read,
        vec!["score".into()],
        options,
        ReadCancellation::default(),
    )
    .unwrap();
    cancelled.cancel();
    let mut serial = read.open_task(0, &["score"], options).unwrap();
    let reference = serial.next_batch().unwrap().unwrap();
    assert_eq!(reference.live_idx, [2]);
    drop(serial);
    drop(read);
    assert!(matches!(
        first.run_file(0, |_| panic!("cancelled scan emitted rows")),
        Err(UnitError::Cancelled)
    ));
    drop(first);
    let batches = collect(second, 0);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].live_idx, reference.live_idx);
    assert_eq!(batches[0].start_abs, reference.start_abs);
}

#[test]
fn helper_projection_keeps_the_original_name_storage_through_join() {
    use crate::scan_helpers::{Limits, ScanPool};
    let (read, _server) = ffi_fixture(false, None);
    let names: Vec<String> = serde_json::from_str(r#"["label","score","score"]"#).unwrap();
    let vector = names.as_ptr();
    let strings = names.iter().map(|name| name.as_ptr()).collect::<Vec<_>>();
    let plan = HelperPlan::new(
        &read,
        names,
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    )
    .unwrap();
    drop(read);
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 2,
            batches: 2,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    assert_eq!(
        pool.projection().as_ptr(),
        vector,
        "copied projection vector"
    );
    for file in 0..2 {
        let batch = pool.next().unwrap().unwrap();
        assert_eq!(batch.file, file);
        assert_eq!(batch.columns.len(), 3);
    }
    assert!(pool.next().unwrap().is_none());
    assert_eq!(pool.projection().as_ptr(), vector);
    assert_eq!(pool.projection(), ["label", "score", "score"]);
    assert!(pool
        .projection()
        .iter()
        .map(|name| name.as_ptr())
        .eq(strings));
}

/// The inventory mixes files with prefix 20..22 (excluded)
/// and 10..12 (kept). One kept file has no metrics. Refuse range reads on
/// the first excluded file so a late decision cannot silently pass.
pub(crate) fn join_gap_fixture() -> (PreparedReadPlan, impl Fn() -> Vec<&'static str>) {
    gaps(false)
}

pub(crate) fn leading_gap_fixture() -> (PreparedReadPlan, impl Fn() -> Vec<&'static str>) {
    gaps(true)
}

fn gaps(skip_first: bool) -> (PreparedReadPlan, impl Fn() -> Vec<&'static str>) {
    let mut objects = fixture_objects(Some(7));
    add_position_delete(&mut objects, 1);
    let source = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    let mut entries = Vec::new();
    for (index, name) in [
        LATER,
        if skip_first { "skip1.parquet" } else { FIRST },
        "skip2.parquet",
        "skip3.parquet",
        "keep4.parquet",
        "keep5.parquet",
        "keep6.parquet",
        "skip7.parquet",
        "keep8.parquet",
        "skip9.parquet",
    ]
    .into_iter()
    .enumerate()
    {
        let skip = name == LATER || name.starts_with("skip");
        let mut entry = source[usize::from(skip)].clone();
        let file = &mut entry.data_file;
        file.file_path = format!("{ROOT}/{name}");
        if index != 5 {
            let lo: i64 = if skip { 20 } else { 10 };
            file.lower_bounds.insert(17, lo.to_le_bytes().to_vec());
            file.upper_bounds
                .insert(17, (lo + 2).to_le_bytes().to_vec());
        }
        objects.insert(name, objects[if skip { LATER } else { FIRST }].clone());
        entries.push(entry);
    }
    replace_data_manifest(&mut objects, &entries);
    let fixture = SignedFixture::new(objects, ProviderResponse::DenyRange(LATER));
    let read = fixture.plan(None).prepare_managed().unwrap();
    let before = fixture.requests().len();
    (read, move || {
        fixture
            .requests()
            .into_iter()
            .skip(before)
            .map(|r| r.name)
            .collect()
    })
}

fn replace_data_manifest(objects: &mut BTreeMap<&'static str, Vec<u8>>, entries: &[ManifestEntry]) {
    let bytes = build_manifest_bytes_entries(entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    list[0].manifest_length = i64::try_from(bytes.len()).unwrap();
    list[0].added_files_count = Some(entries.len().try_into().unwrap());
    list[0].added_rows_count = Some(3 * i64::try_from(entries.len()).unwrap());
    objects.insert("data.avro", bytes);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
}

#[test]
fn join_skip_polls_long_gaps_and_joins_without_an_open() {
    use crate::scan_helpers::{Limits, Pull, ScanPool};
    let mut objects = fixture_objects(Some(7));
    let mut entry = crate::manifest::parse_manifest(&objects["data.avro"])
        .unwrap()
        .remove(0);
    entry
        .data_file
        .lower_bounds
        .insert(17, 10_i64.to_le_bytes().to_vec());
    entry
        .data_file
        .upper_bounds
        .insert(17, 12_i64.to_le_bytes().to_vec());
    let entries = (0..257)
        .map(|n| {
            let mut file = entry.clone();
            file.data_file.file_path = format!("{ROOT}/excluded{n}.parquet");
            file
        })
        .collect::<Vec<_>>();
    replace_data_manifest(&mut objects, &entries);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    let read = fixture.plan(None).prepare_managed().unwrap();
    let before = fixture.requests();
    let hint = Arc::new(ScanPredicate::Eq {
        field: "prefix".into(),
        value: json!(100),
    });
    // Poll before scanning, after each 128-task window, including the short
    // tail, and before waiting for a batch.
    for cancel_at in [None, Some(2), Some(4)] {
        let plan = HelperPlan::new(
            &read,
            vec![],
            ReadTaskOptions {
                join_predicate: Some(&hint),
                ..Default::default()
            },
            ReadCancellation::default(),
        )
        .unwrap();
        let mut pool = ScanPool::start(
            plan,
            Limits {
                workers: 3,
                batches: 3,
                bytes: BYTE_BUDGET,
                caller_bytes: 0,
                execution_bytes: 0,
            },
        )
        .unwrap();
        let mut polls = 0;
        let result = pool.next_interruptible(|| {
            polls += 1;
            cancel_at == Some(polls)
        });
        if cancel_at.is_some() {
            assert!(matches!(result, Err(UnitError::Cancelled)));
        } else {
            assert!(
                matches!(result, Ok(Pull::End)),
                "requested an excluded file"
            );
            assert_eq!(polls, 5);
        }
        assert!(!pool.accepts(1));
        assert!(matches!(pool.next_interruptible(|| false), Ok(Pull::End)));
    }
    assert_eq!(fixture.requests(), before);
}

/// A hash join can take one probe row before it builds the side that bounds
/// the rest, so the bound arrives between two pulls.
#[test]
fn a_bound_after_the_first_row_skips_the_files_not_opened_yet() {
    use crate::scan_helpers::{Limits, ScanPool};
    let (read, requests) = join_gap_fixture();
    let equals = |value: i64| {
        Arc::new(ScanPredicate::Eq {
            field: "prefix".into(),
            value: json!(value),
        })
    };
    let plan = HelperPlan::new(
        &read,
        vec!["prefix".into()],
        ReadTaskOptions {
            join_predicate: Some(&equals(12)),
            ..Default::default()
        },
        ReadCancellation::default(),
    )
    .unwrap();
    let mut pool = ScanPool::start(
        plan,
        Limits {
            workers: 3,
            batches: 3,
            bytes: BYTE_BUDGET,
            caller_bytes: 0,
            execution_bytes: 0,
        },
    )
    .unwrap();
    assert_eq!(pool.next().unwrap().unwrap().file, 1);
    // Only file 5 can hold this value: its manifest entry has no bounds.
    pool.narrow(Some(&equals(100)));
    while let Some(batch) = pool.next().unwrap() {
        assert_eq!(batch.file, 5);
    }
    let read = requests();
    assert!(read.contains(&"keep5.parquet"), "{read:?}");
    for skipped in ["keep4.parquet", "keep6.parquet", "keep8.parquet"] {
        assert!(!read.contains(&skipped), "{read:?}");
    }
    assert_eq!(pool.pruning_stats().unwrap().files_skipped, 8);
}

#[test]
fn join_skip_keeps_physical_ordinals_at_every_width() {
    use crate::scan_helpers::{Limits, ScanPool};
    let (read, requests) = join_gap_fixture();
    let hint = Arc::new(ScanPredicate::Eq {
        field: "prefix".into(),
        value: json!(12),
    });
    for workers in [1, 3, 4, 10] {
        let plan = HelperPlan::new(
            &read,
            vec!["prefix".into()],
            ReadTaskOptions {
                join_predicate: Some(&hint),
                ..Default::default()
            },
            ReadCancellation::default(),
        )
        .unwrap();
        let mut pool = ScanPool::start(
            plan,
            Limits {
                workers,
                batches: workers,
                bytes: BYTE_BUDGET,
                caller_bytes: 0,
                execution_bytes: 0,
            },
        )
        .unwrap();
        let mut files = Vec::new();
        while let Some(batch) = pool.next().unwrap() {
            files.push(batch.file);
        }
        files.sort_unstable();
        assert_eq!(files, [1, 4, 5, 6, 8], "workers={workers}");
    }
    assert!(requests()
        .iter()
        .all(|name| *name != LATER && !name.starts_with("skip")));
}

/// One group with an equality delete on the label "erase". Only prefix
/// has file bounds. A score hint can exclude the same rows only at open.
pub(crate) fn pruning_fixture(label: &'static str) -> (PreparedReadPlan, impl Fn() -> usize) {
    let mut objects = fixture_objects(Some(7));
    let first = parquet(vec![
        (
            "prefix",
            Some(17),
            Arc::new(Int64Array::from(vec![10, 11, 12])),
        ),
        (
            "score",
            Some(7),
            Arc::new(Int64Array::from(vec![20, 21, 22])),
        ),
        (
            "label",
            Some(11),
            Arc::new(StringArray::from(vec![label; 3])),
        ),
    ]);
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    let file = &mut entries[0].data_file;
    file.file_size_in_bytes = i64::try_from(first.len()).unwrap();
    file.lower_bounds.insert(17, 10_i64.to_le_bytes().to_vec());
    file.upper_bounds.insert(17, 12_i64.to_le_bytes().to_vec());
    objects.insert(FIRST, first);
    replace_data_manifest(&mut objects, &entries[..1]);
    let fixture = SignedFixture::new(objects, ProviderResponse::Available);
    (fixture.plan(None).prepare_managed().unwrap(), move || {
        fixture.requests().len()
    })
}

#[test]
fn helper_pruning_distinguishes_three_empty_scans() {
    use crate::scan_helpers::{Limits, ScanPool};
    let (read, requests) = pruning_fixture("erase");
    for (field, expected) in [
        (Some("prefix"), (1, 0, 0, 0)),
        (Some("score"), (0, 1, 1, 1)),
        (None, (0, 1, 1, 0)),
    ] {
        let hint = field.map(|field| {
            Arc::new(ScanPredicate::Eq {
                field: field.into(),
                value: json!(100),
            })
        });
        let options = ReadTaskOptions {
            join_predicate: hint.as_ref(),
            ..Default::default()
        };
        let serial = if read.join_keeps_task(0, hint.as_deref()) {
            let mut rows = read.open_task(0, &["score"], options).unwrap();
            assert!(rows.next_batch().unwrap().is_none());
            (
                0,
                1,
                rows.row_groups_total as u64,
                rows.row_groups_pruned as u64,
            )
        } else {
            (1, 0, 0, 0)
        };
        assert_eq!(serial, expected);
        let plan = HelperPlan::new(
            &read,
            vec!["score".into()],
            options,
            ReadCancellation::default(),
        )
        .unwrap();
        let mut pool = ScanPool::start(
            plan,
            Limits {
                workers: 2,
                batches: 2,
                bytes: BYTE_BUDGET,
                caller_bytes: 0,
                execution_bytes: 0,
            },
        )
        .unwrap();
        let before = requests();
        for _ in 0..2 {
            assert!(pool.next().unwrap().is_none());
            let stats = pool.pruning_stats().unwrap();
            assert_eq!(
                (
                    stats.files_skipped,
                    stats.files_opened,
                    stats.groups.considered,
                    stats.groups.pruned
                ),
                serial,
                "missing evidence at empty EOF for {field:?}"
            );
        }
        if field == Some("prefix") {
            assert_eq!(requests(), before, "excluded file requested");
        }
    }
}

#[test]
fn helper_range_grants_survive_cancellation_of_a_sibling_pool() {
    use crate::published_reader::RangeAdmission;
    use crate::scan_helpers::{Limits, ScanPool};

    let limits = Limits {
        workers: 2,
        batches: 2,
        bytes: BYTE_BUDGET,
        caller_bytes: 0,
        execution_bytes: 0,
    };
    let owner = RangeAdmission::new(1, BYTE_BUDGET).unwrap();
    let token = |parent: &RangeAdmission| {
        ReadCancellation::for_helpers(1)
            .unwrap()
            .with_range_admission(parent)
    };
    let start = |fixture: &SignedFixture, cancel| {
        ScanPool::start(
            unit(fixture, &["score"], ReadTaskOptions::default(), cancel),
            limits,
        )
        .unwrap()
    };
    // A partial range budget cannot fund the first mandatory read.
    let fixture = SignedFixture::ordinary();
    let tiny = RangeAdmission::new(1, 1).unwrap();
    let mut refused = start(&fixture, token(&tiny));
    let before = fixture.requests().len();
    assert!(matches!(refused.next(), Err(UnitError::Task(_))));
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(tiny.stats().admitted, 0);
    drop(refused);

    // Use separate cancellation flags but the same request slot and range
    // owner. The first pool stops with a reply still held by the provider.
    let peer = token(&owner);
    let mut sibling = start(&fixture, peer.clone());
    let cancel = token(&owner);
    let (release, held) = mpsc::channel();
    let slow = SignedFixture::new(
        fixture_objects(Some(7)),
        ProviderResponse::Held {
            object: FIRST,
            cancellation: cancel.clone(),
            release: Some(held),
        },
    );
    let mut pool = start(&slow, cancel);
    let result = pool.next();
    release.send(()).unwrap();
    assert!(matches!(result, Err(UnitError::Cancelled)));
    let stopped = owner.stats();
    assert!(stopped.admitted > 0);
    assert_eq!((stopped.active_requests, stopped.active_bytes), (0, 0));
    assert!(!peer.is_cancelled());

    let before = fixture.requests().len();
    let mut visible = 0;
    while let Some(batch) = sibling.next().unwrap() {
        visible += batch.live_idx.len();
    }
    assert_eq!(visible, 5);
    let after = owner.stats();
    let reads = fixture.requests()[before..]
        .iter()
        .filter(|r| r.range.is_some())
        .count();
    assert!(reads > 0);
    assert_eq!(after.admitted - stopped.admitted, reads as u64);
    assert_eq!((after.active_requests, after.active_bytes), (0, 0));
    assert_eq!(after.peak_requests, 1);
    assert!(after.peak_bytes > 0 && after.peak_bytes <= BYTE_BUDGET);
}

/// Four files, for scripted reads under a real plan.
pub(crate) fn four_file_plan() -> HelperPlan {
    let fixture = SignedFixture::new(lookahead_objects(), ProviderResponse::Available);
    unit(
        &fixture,
        &["score"],
        ReadTaskOptions::default(),
        ReadCancellation::default(),
    )
}
