//! How a record is checked against the original request and a signed release.
use pgdatalake_core::catalog::run_input::{ReleasePin, RunInputError, RunRecord, RunRequest};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{json, Value};

const REQUEST: &str = include_str!("fixtures/run-request-v1.json");
const RECORD: &str = include_str!("fixtures/run-input-v1.json");

fn sha256(body: &[u8]) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, body);
    digest.as_ref().try_into().unwrap()
}

fn hex(body: &[u8]) -> String {
    use std::fmt::Write;
    sha256(body).iter().fold(String::new(), |mut text, byte| {
        write!(text, "{byte:02x}").unwrap();
        text
    })
}

/// A request and record that agree, before `change` touches the record.
fn assign(change: impl Fn(&mut Value)) -> Result<(), RunInputError> {
    let request = RunRequest::decode(REQUEST.as_bytes()).unwrap();
    let mut record: Value = serde_json::from_str(RECORD).unwrap();
    change(&mut record);
    RunRecord::decode(record.to_string().as_bytes())
        .unwrap()
        .verify_assignment(&request, "tenant-a", "nightly-17")
}

#[test]
fn the_request_digest_covers_its_exact_bytes() {
    for raw in [REQUEST.to_owned(), format!("{REQUEST} ")] {
        let request = RunRequest::decode(raw.as_bytes()).unwrap();
        assert_eq!(request.intent_sha256(), hex(raw.as_bytes()));
    }
}

#[test]
fn every_requested_fact_binds_the_record() {
    let mismatch = Err(RunInputError::SelectionMismatch);
    assign(|_| ()).unwrap();
    // The request leaves the schema to the resolver.
    assign(|r| r["inputs"]["orders"]["schema_id"] = json!(3)).unwrap();
    for (member, value) in [
        ("resolved_by", json!("catalog")),
        ("authority", json!("warehouse-b")),
        ("profile", json!("local-v2")),
        ("binding_id", json!("orders-b")),
        ("generation", json!(8)),
        ("table_uuid", json!("ea230505-d856-4ebe-9f70-09f007f68e4d")),
        ("ref", json!("audit")),
        ("field_ids", json!([7, 7])),
        ("snapshot_id", json!("9007199254740992")),
        (
            "metadata_identity",
            json!({"kind":"sha256","value":"b".repeat(64)}),
        ),
    ] {
        let said = assign(|r| r["inputs"]["orders"][member] = value.clone());
        assert_eq!(said, mismatch, "{member}");
    }
    let extra = assign(|r| r["inputs"]["returns"] = r["inputs"]["orders"].clone());
    assert_eq!(extra, mismatch);
    let renamed = assign(|r| {
        let orders = r["inputs"]["orders"].take();
        r["inputs"] = json!({ "returns": orders });
    });
    assert_eq!(renamed, mismatch);
    let selector = json!({"kind":"release","publisher":"p","name":"n","revision":"r"});
    assert_eq!(assign(|r| r["selection"] = selector.clone()), mismatch);
}

#[test]
fn the_run_key_is_checked_before_the_digest_and_the_inputs() {
    let changed = |r: &mut Value| {
        r["intent_sha256"] = json!("b".repeat(64));
        r["inputs"]["orders"]["ref"] = json!("audit");
    };
    assert_eq!(assign(changed), Err(RunInputError::IntentMismatch));
    for key in ["installation", "run_id"] {
        let said = assign(|r| {
            changed(r);
            r[key] = json!("other");
        });
        assert_eq!(said, Err(RunInputError::RunKeyMismatch), "{key}");
    }
}

struct Signed {
    manifest: String,
    record: String,
}

impl Signed {
    fn example() -> (Value, Self) {
        let example: Value =
            serde_json::from_str(include_str!("fixtures/signed-release-v1.json")).unwrap();
        let text = |key: &str| example[key].as_str().unwrap().to_owned();
        let signed = Self {
            manifest: text("manifest"),
            record: text("record"),
        };
        (example, signed)
    }

    /// Sign the manifest as given, so that only its content can be refused.
    fn check(&self, example: &Value) -> Result<(), RunInputError> {
        let key = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let manifest = self.manifest.as_bytes();
        let message = [b"anvai-lake-io/release/v1\0", manifest].concat();
        ReleasePin {
            publisher: "reports",
            name: "daily",
            revision: "r7",
            public_key: key.public_key().as_ref().try_into().unwrap(),
            manifest_sha256: sha256(manifest),
        }
        .verify(
            "tenant-a",
            "nightly-17",
            example["request"].as_str().unwrap().as_bytes(),
            self.record.as_bytes(),
            manifest,
            key.sign(&message).as_ref(),
        )
    }
}

fn manifest_error(change: impl Fn(&mut Value)) -> Result<(), RunInputError> {
    let (example, mut signed) = Signed::example();
    let mut manifest: Value = serde_json::from_str(&signed.manifest).unwrap();
    change(&mut manifest);
    signed.manifest = manifest.to_string();
    signed.check(&example)
}

#[test]
fn a_signed_manifest_is_still_checked() {
    let invalid = Err(RunInputError::InvalidWire);
    manifest_error(|_| ()).unwrap();
    assert_eq!(
        manifest_error(|m| m["version"] = json!(2)),
        Err(RunInputError::UnsupportedVersion)
    );
    assert_eq!(manifest_error(|m| m["kind"] = json!("other")), invalid);
    assert_eq!(manifest_error(|m| m["members"] = json!({})), invalid);
    assert_eq!(
        manifest_error(|m| m["members"][" "] = m["members"]["orders"].clone()),
        invalid
    );
    for (member, value) in [
        ("authority", json!("")),
        ("ref", json!(" ")),
        ("schema_id", json!(-1)),
        ("table_uuid", json!("EA230505-D856-4EBE-9F70-09F007F68E4C")),
        ("snapshot_id", json!(7)),
        ("metadata_identity", json!({"kind":"sha256","value":"b"})),
        ("extra", json!(0)),
    ] {
        // An unrequested member is checked as well.
        let said = manifest_error(|m| {
            m["members"]["spare"] = m["members"]["orders"].clone();
            m["members"]["spare"][member] = value.clone();
        });
        assert_eq!(said, invalid, "{member}");
    }
    let empty = manifest_error(|m| {
        m["members"]["spare"] = m["members"]["orders"].clone();
        m["members"]["spare"]["snapshot_id"] = json!(null);
        m["members"]["spare"]["metadata_identity"] =
            json!({"kind":"manifest_list_sha256","value":"b".repeat(64)});
    });
    assert_eq!(empty, invalid);
}

#[test]
fn a_release_binds_every_member_fact() {
    let mismatch = Err(RunInputError::ReleaseMismatch);
    for key in ["publisher", "name", "revision"] {
        assert_eq!(manifest_error(|m| m[key] = json!("x")), mismatch, "{key}");
    }
    for (member, value) in [
        ("authority", json!("warehouse-b")),
        ("table_uuid", json!("00000000-0000-0000-0000-000000000000")),
        ("ref", json!("audit")),
        ("schema_id", json!(9)),
        ("snapshot_id", json!("1")),
        (
            "metadata_identity",
            json!({"kind":"provider_revision","value":"other"}),
        ),
    ] {
        let said = manifest_error(|m| m["members"]["orders"][member] = value.clone());
        assert_eq!(said, mismatch, "{member}");
    }
}

/// The record is judged before the manifest's own values, its shape after.
#[test]
fn a_bad_record_is_reported_before_a_bad_manifest_value() {
    let (example, mut signed) = Signed::example();
    signed.record = signed.record.replace("nightly-17", "another");
    signed.manifest = signed.manifest.replace(r#""version":1"#, r#""version":2"#);
    assert_eq!(signed.check(&example), Err(RunInputError::RunKeyMismatch));
    signed.manifest.push('x');
    assert_eq!(signed.check(&example), Err(RunInputError::InvalidWire));
}
