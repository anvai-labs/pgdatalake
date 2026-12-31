#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use pgdatalake_core::{
    catalog::run_input::{MetadataIdentity, RunRecord, RunRequest},
    published_reader::{
        local_run::{LocalPublishedTable, LocalRunBinding},
        run::{RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions},
        CreditClass, ReadCancellation, ReaderAdmission, VisibleReadError,
    },
    storage::StorageError,
};

fn orders(record: &RunRecord) -> (RunEnrollment<'_>, &str) {
    let input = &record.inputs()["orders"];
    let Some(MetadataIdentity::Sha256(hash)) = &input.metadata_identity else {
        panic!("expected a static assignment");
    };
    let enrollment = RunEnrollment {
        installation: "tenant-a",
        authority: &input.authority,
        profile: &input.profile,
        binding_id: &input.binding_id,
        generation: input.generation,
        reference: &input.reference,
        table_uuid: input.table_uuid,
    };
    (enrollment, hash)
}

#[test]
fn local_directory_acquisition_follows_assignment_and_grant() {
    let request = RunRequest::decode(include_bytes!("fixtures/run-request-v1.json")).unwrap();
    let record = RunRecord::decode(include_bytes!("fixtures/run-input-v1.json")).unwrap();
    let (enrollment, hash) = orders(&record);
    for (alias, generation) in [("unknown", 7), ("orders", 8)] {
        let assignment = RecordedRun {
            request: &request,
            record: &record,
            run_id: "nightly-17",
            alias,
        };
        let result = LocalRunBinding::open_with_table(
            &enrollment,
            assignment,
            "file:///orders/metadata/v1.json",
            hash,
            RunReadLimits {
                max_outstanding_batches: 1,
                max_retained_bytes: 4096,
                cancellation: ReadCancellation::default(),
            },
            || {
                assert_eq!(alias, "orders", "grant requested before assignment check");
                Ok(RunAccess::Direct { generation })
            },
            || panic!("host directory requested before authorization"),
        );
        assert!(matches!(result, Err(VisibleReadError::BindingChanged(_))));
    }
}

fn open_orders(
    owner: &ReaderAdmission,
    token: &ReadCancellation,
    mut authorize: impl FnMut(i64) -> Result<RunAccess, VisibleReadError>,
    acquire: impl FnOnce() -> Result<LocalPublishedTable, VisibleReadError>,
) -> VisibleReadError {
    let request = RunRequest::decode(include_bytes!("fixtures/run-request-v1.json")).unwrap();
    let record = RunRecord::decode(include_bytes!("fixtures/run-input-v1.json")).unwrap();
    let (enrollment, hash) = orders(&record);
    let options = RunReadOptions::from(RunReadLimits {
        max_outstanding_batches: 1,
        max_retained_bytes: 4096,
        cancellation: token.clone(),
    })
    .with_admission(owner);
    LocalRunBinding::open_with_table(
        &enrollment,
        RecordedRun {
            request: &request,
            record: &record,
            run_id: "nightly-17",
            alias: "orders",
        },
        "file:///orders/metadata/v1.json",
        hash,
        options,
        || authorize(enrollment.generation),
        acquire,
    )
    .err()
    .expect("the directory callback never returns a handle")
}

#[test]
fn full_local_stream_checks_grants_before_refusing_another_directory() {
    let owner = ReaderAdmission::new(1, 2, 4096);
    let other = owner.reserve(CreditClass::Output, 11).unwrap();
    let check_balance = |streams| {
        assert_eq!(owner.active_streams(), streams);
        assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 11));
    };
    let direct = |generation| Ok(RunAccess::Direct { generation });
    let no_directory = || panic!("inner open acquired a directory");
    let acquire = || {
        check_balance(1);
        let denied = open_orders(
            &owner,
            &ReadCancellation::default(),
            |_| Err(VisibleReadError::PermissionDenied("revoked".into())),
            no_directory,
        );
        assert!(matches!(denied, VisibleReadError::PermissionDenied(msg) if msg == "revoked"));
        check_balance(1);
        for cancel in [true, false] {
            let token = ReadCancellation::default();
            let mut grants = 0;
            let error = open_orders(
                &owner,
                &token,
                |generation| {
                    grants += 1;
                    check_balance(1);
                    if cancel {
                        token.cancel();
                    }
                    direct(generation)
                },
                no_directory,
            );
            assert_eq!(grants, 1);
            match (cancel, error) {
                (true, VisibleReadError::Storage(StorageError::ReadInterrupted)) => {}
                (false, VisibleReadError::Unavailable(msg)) if msg.contains("stream limit") => {}
                (_, other) => {
                    panic!("unexpected inner error with cancellation={cancel}: {other:?}")
                }
            }
            check_balance(1);
        }
        Err(VisibleReadError::Unavailable(
            "outer directory failed".into(),
        ))
    };
    // A fresh open must be able to acquire the slot after the first returns.
    for _ in 0..2 {
        let error = open_orders(&owner, &ReadCancellation::default(), direct, acquire);
        assert!(
            matches!(error, VisibleReadError::Unavailable(msg) if msg == "outer directory failed")
        );
        check_balance(0);
    }
    drop(other);
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
}

#[test]
fn cancellation_during_directory_acquisition_returns_only_the_stream_slot() {
    let owner = ReaderAdmission::new(1, 2, 4096);
    let other = owner.reserve(CreditClass::Output, 11).unwrap();
    for cancel in [true, false] {
        let token = ReadCancellation::default();
        let error = open_orders(
            &owner,
            &token,
            |generation| Ok(RunAccess::Direct { generation }),
            || {
                assert_eq!(owner.active_streams(), 1);
                if cancel {
                    token.cancel();
                }
                Err(VisibleReadError::Unavailable("directory failed".into()))
            },
        );
        assert_eq!(owner.active_streams(), 0);
        assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 11));
        match (cancel, error) {
            (true, VisibleReadError::Storage(StorageError::ReadInterrupted)) => {}
            (false, VisibleReadError::Unavailable(message)) if message == "directory failed" => {}
            (_, other) => {
                panic!("unexpected directory error with cancellation={cancel}: {other:?}")
            }
        }
    }
    drop(other);
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
}

#[test]
fn nested_local_open_refuses_before_grant_and_directory_acquisition() {
    let owner = ReaderAdmission::new(1, 2, 4096);
    let other = owner.reserve(CreditClass::Output, 11).unwrap();
    let calls = std::cell::RefCell::new(Vec::new());
    let check_balance = |streams| {
        assert_eq!(owner.active_streams(), streams);
        assert_eq!((owner.retained_batches(), owner.retained_bytes()), (1, 11));
    };
    let open = || {
        open_orders(
            &owner,
            &ReadCancellation::default(),
            |generation| {
                calls.borrow_mut().push("grant");
                check_balance(0);
                Ok(RunAccess::Direct { generation })
            },
            || {
                calls.borrow_mut().push("directory");
                check_balance(1);
                Err(VisibleReadError::Unavailable("directory failed".into()))
            },
        )
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let error = {
        let _entered = runtime.enter();
        open()
    };
    assert!(calls.borrow().is_empty());
    assert!(matches!(
        error,
        VisibleReadError::Unsupported(message) if message.contains("entered Tokio runtime")
    ));
    check_balance(0);

    let error = open();
    assert_eq!(calls.borrow().as_slice(), ["grant", "directory"]);
    assert!(matches!(
        error,
        VisibleReadError::Unavailable(message) if message == "directory failed"
    ));
    check_balance(0);
    drop(other);
    assert_eq!((owner.retained_batches(), owner.retained_bytes()), (0, 0));
}
