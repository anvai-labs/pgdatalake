//! Two-group conformance driver. Only the first delivery and cancellation
//! are synchronized with the local Python origin. No production API changes.
#![forbid(unsafe_code)]

use arrow::array::Int64Array;
use pgdatalake_core::{
    catalog::run_input::{RunRecord, RunRequest},
    published_reader::{
        run::{RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunStream},
        s3_run::S3PublishedTable,
        ReadCancellation, ReadWindowGrowth, ReaderAdmission, S3RequestMeter, StorageCredentials,
        VisibleReadError,
    },
    storage::StorageError,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    cell::Cell,
    io::{self, Write},
};

#[derive(Deserialize)]
struct Input {
    request: String,
    record: String,
    table_uuid: uuid::Uuid,
    root: String,
    port: u16,
    pointer: String,
}

fn command() -> String {
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    line
}

fn status(stream: &mut RunStream<'_>) -> &'static str {
    match stream.next_batch() {
        Err(VisibleReadError::Storage(StorageError::Decode(_))) => "error",
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted)) => "cancelled",
        Err(error) => panic!("unexpected failure: {error}"),
        Ok(None) => "eof",
        Ok(Some(_)) => panic!("delivery after terminal"),
    }
}

fn requests(meter: &S3RequestMeter) -> u64 {
    let m = meter.snapshot();
    [m.whole_get, m.range_get, m.head, m.list, m.other]
        .iter()
        .map(|r| r.attempts())
        .sum()
}

fn deliver(
    stream: &mut RunStream<'_>,
    owner: &ReaderAdmission,
) -> Result<(), Box<dyn std::error::Error>> {
    let first = stream.next_batch()?.expect("expected data group");
    assert_eq!(owner.retained_batches(), 1);
    let scores = first
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    println!(
        "{}",
        serde_json::to_string(&scores.iter().collect::<Vec<_>>())?
    );
    io::stdout().flush()?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Input = serde_json::from_str(&command())?;
    let request = RunRequest::decode(input.request.as_bytes())?;
    let record = RunRecord::decode(input.record.as_bytes())?;
    let meter = S3RequestMeter::default();
    let table = S3PublishedTable::new(
        input.root,
        &format!("http://127.0.0.1:{}", input.port),
        "us-west-2".into(),
    )?
    .with_request_meter(meter.clone());
    let owner = ReaderAdmission::new(1, 1, 1 << 20);
    let cancel = ReadCancellation::default();
    let grants = Cell::new(0_u64);
    let mut stream = table.open(
        &RunEnrollment {
            installation: "trial",
            authority: "glue-sales",
            profile: "emulator-glue-s3",
            binding_id: "stream",
            generation: 1,
            reference: "main",
            table_uuid: input.table_uuid,
        },
        RecordedRun {
            request: &request,
            record: &record,
            run_id: "stream",
            alias: "stream",
        },
        StorageCredentials {
            access_key_id: "fixture".into(),
            secret_access_key: "fixture".into(),
        },
        RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: 1 << 20,
            cancellation: cancel.clone(),
        }
        .with_integer_pruning(vec![])
        .with_read_window_growth(ReadWindowGrowth::Off)
        .with_admission(&owner),
        || {
            grants.set(grants.get() + 1);
            Ok(RunAccess::Direct { generation: 1 })
        },
        || Ok(input.pointer),
    )?;
    deliver(&mut stream, &owner)?;
    assert!(stream.completed_observation().is_none());
    let mode = command();
    let mut listener = None;
    match mode.trim() {
        "retry" => deliver(&mut stream, &owner)?,
        "error" => (),
        "cancelled" => {
            // Only the parent observing the outstanding range sends cancel.
            listener = Some(std::thread::spawn(move || {
                assert_eq!(command().trim(), "cancel");
                cancel.cancel();
            }));
        }
        _ => panic!("unknown fixture command"),
    }
    let terminal = status(&mut stream);
    if let Some(thread) = listener {
        thread.join().unwrap();
    }
    assert_eq!(stream.completed_observation().is_some(), terminal == "eof");
    assert_eq!(
        (
            owner.active_streams(),
            owner.retained_batches(),
            owner.retained_bytes()
        ),
        (0, 0, 0)
    );
    let before = (grants.get(), requests(&meter));
    assert!(before.0 > 0 && before.1 > 0);
    let repeated = status(&mut stream);
    assert_eq!(terminal, repeated);
    // Every underlying pull must first pass RunStream's grant check.
    // A zero grant delta therefore bounds new source pulls at zero.
    let pull_upper_bound = grants.get() - before.0;
    assert_eq!(pull_upper_bound, 0);
    assert_eq!(before.1, requests(&meter));
    assert_eq!(stream.completed_observation().is_some(), terminal == "eof");
    println!(
        "{}",
        json!({
            "terminal_status": terminal,
            "post_terminal_pull_status": repeated,
            "complete": stream.completed_observation().is_some(),
            "requests_started_after_terminal": requests(&meter) - before.1,
            "pulls_started_after_terminal": pull_upper_bound,
            "grant_checks_after_terminal": grants.get() - before.0,
        })
    );
    Ok(())
}
