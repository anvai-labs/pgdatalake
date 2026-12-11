use pgdatalake_core::catalog::run_input::{RunInputError, RunRecord, RunRequest, SnapshotPin};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const REQUEST: &str =
    include_str!("../../../../../../../specs/lakehouse/modules/fixtures/run-request-v1.json");
const RECORD: &str =
    include_str!("../../../../../../../specs/lakehouse/modules/fixtures/run-input-v1.json");
const CASES: &str =
    include_str!("../../../../../../../specs/lakehouse/modules/fixtures/run-wire-cases-v1.json");

#[test]
fn both_languages_replay_the_same_wire_inputs() {
    let cases: Vec<Value> = serde_json::from_str(CASES).unwrap();
    for c in cases {
        for (name, base) in [("request", REQUEST), ("record", RECORD)] {
            if c["target"] != "both" && c["target"] != name {
                continue;
            }
            let from = c["before"].as_str().unwrap();
            assert_eq!(base.matches(from).count(), 1, "stale fixture: {c}");
            let raw = base.replace(from, c["after"].as_str().unwrap());
            let accepted = if name == "request" {
                RunRequest::decode(raw.as_bytes()).is_ok()
            } else {
                RunRecord::decode(raw.as_bytes()).is_ok()
            };
            assert_eq!(accepted, c["accept"].as_bool().unwrap(), "{name}: {c}");
        }
    }
}

#[test]
fn original_request_and_host_key_bind_the_record() {
    let request = RunRequest::decode(REQUEST.as_bytes()).unwrap();
    let record = RunRecord::decode(RECORD.as_bytes()).unwrap();
    record
        .verify_assignment(&request, "tenant-a", "nightly-17")
        .unwrap();
    let selected = &record.inputs()["orders"];
    assert_eq!(selected.snapshot_id, SnapshotPin::Id(9_007_199_254_740_993));
    assert_eq!(selected.field_ids, [7]);
    assert_eq!(
        serde_json::to_value(&record).unwrap(),
        serde_json::from_str::<Value>(RECORD).unwrap()
    );
    assert_eq!(
        record.verify_assignment(&request, "tenant-b", "nightly-17"),
        Err(RunInputError::RunKeyMismatch)
    );
    assert_eq!(
        record.verify_assignment(&request, "tenant-a", "another"),
        Err(RunInputError::RunKeyMismatch)
    );
    let reencoded = RunRequest::decode(REQUEST.trim_end().as_bytes()).unwrap();
    assert_eq!(
        record.verify_assignment(&reencoded, "tenant-a", "nightly-17"),
        Err(RunInputError::IntentMismatch)
    );

    for (key, value) in [
        ("field_ids", json!([8])),
        ("snapshot_id", json!(null)),
        ("ref", json!("audit")),
        (
            "metadata_identity",
            json!({"kind":"sha256","value":"b".repeat(64)}),
        ),
    ] {
        let mut other: Value = serde_json::from_str(RECORD).unwrap();
        other["inputs"]["orders"][key] = value;
        let other = RunRecord::decode(&serde_json::to_vec(&other).unwrap()).unwrap();
        assert_eq!(
            other.verify_assignment(&request, "tenant-a", "nightly-17"),
            Err(RunInputError::SelectionMismatch),
            "{key}"
        );
    }
}

#[test]
fn current_and_named_release_selection_bind_every_alias() {
    use pgdatalake_core::catalog::run_input::{MetadataIdentity, ReleaseManifest, ReleaseMember};

    for selector in [
        json!({"kind":"current"}),
        json!({"kind":"release","publisher":"reports","name":"daily"}),
        json!({"kind":"release","publisher":"reports","name":"daily","revision":"r7"}),
    ] {
        let mut assigned: Value = serde_json::from_str(REQUEST).unwrap();
        let mut chosen: Value = serde_json::from_str(RECORD).unwrap();
        assigned["selection"] = selector.clone();
        chosen["selection"] = selector.clone();
        assigned["inputs"]["orders"]["resolved_by"] = json!("catalog");
        for field in ["snapshot_id", "metadata_identity"] {
            assigned["inputs"]["orders"]
                .as_object_mut()
                .unwrap()
                .remove(field);
        }
        chosen["inputs"]["orders"]["resolved_by"] = json!("catalog");
        chosen["inputs"]["orders"]["metadata_identity"] =
            json!({"kind":"provider_revision","value":"snapshot-eternal-7"});
        assigned["inputs"]["returns"] = assigned["inputs"]["orders"].clone();
        chosen["inputs"]["returns"] = chosen["inputs"]["orders"].clone();
        chosen["inputs"]["returns"]["snapshot_id"] = json!(null);
        let request = RunRequest::decode(&serde_json::to_vec(&assigned).unwrap()).unwrap();
        chosen["intent_sha256"] = json!(request.intent_sha256());
        if selector["kind"] == "release" {
            chosen["selection"]["revision"] = json!("r7");
        }
        let record = RunRecord::decode(&serde_json::to_vec(&chosen).unwrap()).unwrap();
        record
            .verify_assignment(&request, "tenant-a", "nightly-17")
            .unwrap();
        let mut manifest = ReleaseManifest {
            publisher: "reports".into(),
            name: "daily".into(),
            revision: "r7".into(),
            members: BTreeMap::new(),
        };
        for (alias, pin) in [("orders", Some(9_007_199_254_740_993)), ("returns", None)] {
            manifest.members.insert(
                alias.into(),
                ReleaseMember {
                    authority: "warehouse-a".into(),
                    table_uuid: "ea230505-d856-4ebe-9f70-09f007f68e4c".parse().unwrap(),
                    reference: "main".into(),
                    snapshot_id: pin,
                    schema_id: 2,
                    metadata_identity: MetadataIdentity::ProviderRevision(
                        "snapshot-eternal-7".into(),
                    ),
                },
            );
        }
        if selector["kind"] == "release" {
            record.verify_release(&manifest).unwrap();
            chosen["selection"]["revision"] = json!("r8");
            let moved = RunRecord::decode(&serde_json::to_vec(&chosen).unwrap()).unwrap();
            assert_eq!(
                moved
                    .verify_assignment(&request, "tenant-a", "nightly-17")
                    .is_ok(),
                selector.get("revision").is_none()
            );
            assert_eq!(
                moved.verify_release(&manifest),
                Err(RunInputError::ReleaseMismatch)
            );
            manifest.members.get_mut("returns").unwrap().snapshot_id = Some(1);
            assert_eq!(
                record.verify_release(&manifest),
                Err(RunInputError::ReleaseMismatch)
            );
            manifest.members.remove("returns");
            assert_eq!(
                record.verify_release(&manifest),
                Err(RunInputError::ReleaseMismatch)
            );
        } else {
            assert_eq!(
                record.verify_release(&manifest),
                Err(RunInputError::ReleaseMismatch)
            );
        }
        chosen["inputs"].as_object_mut().unwrap().remove("returns");
        let partial = RunRecord::decode(&serde_json::to_vec(&chosen).unwrap()).unwrap();
        assert_eq!(
            partial.verify_assignment(&request, "tenant-a", "nightly-17"),
            Err(RunInputError::SelectionMismatch)
        );
    }
}
