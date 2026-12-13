#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use pgdatalake_core::{
    catalog::run_input::{MetadataIdentity, RunRecord, RunRequest},
    published_reader::{
        local_run::LocalRunBinding,
        run::{RecordedRun, RunAccess, RunEnrollment, RunReadLimits},
        ReadCancellation, VisibleReadError,
    },
};

#[test]
fn local_directory_acquisition_follows_assignment_and_grant() {
    let request = RunRequest::decode(include_bytes!(
        "../../../../../../../specs/lakehouse/modules/fixtures/run-request-v1.json"
    ))
    .unwrap();
    let record = RunRecord::decode(include_bytes!(
        "../../../../../../../specs/lakehouse/modules/fixtures/run-input-v1.json"
    ))
    .unwrap();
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
