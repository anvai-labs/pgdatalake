//! Public API, independent Python signature and validly signed negative controls.
use pgdatalake_core::catalog::run_input::{ReleasePin, RunInputError};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{json, Value};

const DOMAIN: &[u8] = b"anvai-lake-io/release/v1\0";

fn example() -> Value {
    serde_json::from_str(include_str!("fixtures/signed-release-v1.json")).unwrap()
}

fn bytes<const N: usize>(hex: &Value) -> [u8; N] {
    let s = hex.as_str().unwrap();
    assert_eq!(s.len(), N * 2);
    std::array::from_fn(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap())
}

fn pin(v: &Value) -> ReleasePin<'static> {
    ReleasePin {
        publisher: "reports",
        name: "daily",
        revision: "r7",
        public_key: bytes(&v["public_key"]),
        manifest_sha256: bytes(&v["manifest_sha256"]),
    }
}

fn field<'a>(v: &'a Value, key: &str) -> &'a [u8] {
    v[key].as_str().unwrap().as_bytes()
}

fn check(
    v: &Value,
    pin: &ReleasePin<'_>,
    manifest: &[u8],
    signature: &[u8],
) -> Result<(), RunInputError> {
    pin.verify(
        "tenant-a",
        "nightly-17",
        field(v, "request"),
        field(v, "record"),
        manifest,
        signature,
    )
}

#[test]
fn pinned_two_table_group_and_exact_intent() {
    let v = example();
    let pin = pin(&v);
    let manifest = field(&v, "manifest");
    let signature = bytes::<64>(&v["signature"]);
    pin.check_request(field(&v, "request")).unwrap();
    check(&v, &pin, manifest, &signature).unwrap();
    for other in [
        ReleasePin {
            publisher: "another",
            ..pin
        },
        ReleasePin {
            name: "other",
            ..pin
        },
        ReleasePin {
            revision: "r6",
            ..pin
        },
    ] {
        assert!(other.check_request(field(&v, "request")).is_err());
        assert!(check(&v, &other, manifest, &signature).is_err());
    }
    let mut request: Value = serde_json::from_slice(field(&v, "request")).unwrap();
    request["selection"]
        .as_object_mut()
        .unwrap()
        .remove("revision");
    assert!(pin
        .check_request(&serde_json::to_vec(&request).unwrap())
        .is_err());
    let mut changed = v.clone();
    changed["request"] = json!(format!("{} ", v["request"].as_str().unwrap()));
    assert_eq!(
        check(&changed, &pin, manifest, &signature),
        Err(RunInputError::IntentMismatch)
    );
    changed = v.clone();
    changed["record"] = json!(v["record"]
        .as_str()
        .unwrap()
        .replace("9007199254740995", "9007199254740993"));
    assert_eq!(
        check(&changed, &pin, manifest, &signature),
        Err(RunInputError::ReleaseMismatch)
    );
    assert!(check(&v, &pin, manifest, &signature[..63]).is_err());
    for field in ["request", "record"] {
        let mut padded = v.clone();
        let original = v[field].as_str().unwrap();
        padded[field] = json!(original.to_owned() + &" ".repeat((1 << 20) + 1 - original.len()));
        assert_eq!(
            check(&padded, &pin, manifest, &signature),
            Err(RunInputError::InvalidWire)
        );
    }
}

fn digest(body: &[u8]) -> [u8; 32] {
    ring::digest::digest(&ring::digest::SHA256, body)
        .as_ref()
        .try_into()
        .unwrap()
}

#[test]
fn signed_wire_policy_and_independent_pin() {
    let v = example();
    let body = v["manifest"].as_str().unwrap();
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let signer = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let pin = ReleasePin {
        public_key: signer.public_key().as_ref().try_into().unwrap(),
        ..pin(&v)
    };
    let sign = |s: &[u8]| signer.sign(&[DOMAIN, s].concat());
    let check_signed = |candidate: &str| {
        let data = candidate.as_bytes();
        let approved = ReleasePin {
            manifest_sha256: digest(data),
            ..pin
        };
        check(&v, &approved, data, sign(data).as_ref())
    };
    let other = format!("{body} ");
    check_signed(&other).unwrap();
    assert!(check(&v, &pin, other.as_bytes(), sign(other.as_bytes()).as_ref()).is_err());
    assert!(check(
        &v,
        &pin,
        body.as_bytes(),
        signer.sign(body.as_bytes()).as_ref()
    )
    .is_err());
    assert!(check(&v, &pin, body.as_bytes(), &bytes::<64>(&v["signature"])).is_err());
    for (from, to) in [
        (r#""version":1"#, r#""version":2"#),
        (r#""kind":"release""#, r#""kind":"other""#),
        (r#""version":1"#, r#""version":1,"version":1"#),
        (r#""version":1"#, r#""version":1,"extra":0"#),
        (r#""schema_id":2"#, r#""schema_id":2,"schema_id":2"#),
        ("9007199254740995", "9007199254740994"),
        ("returns", "missing"),
        ("r7", "r6"),
    ] {
        let altered = body.replace(from, to);
        assert_ne!(body, altered);
        assert!(check_signed(&altered).is_err(), "{from}");
    }
    let mut extra: Value = serde_json::from_str(body).unwrap();
    extra["members"]["unrequested"] = extra["members"]["orders"].clone();
    check_signed(&extra.to_string()).unwrap();
    let duplicated = extra
        .to_string()
        .replace(r#""unrequested":"#, r#""ord\u0065rs":"#);
    assert!(check_signed(&duplicated).is_err());
    for bad_pin in [json!("01"), json!(1), json!(null)] {
        extra["members"]["unrequested"]["snapshot_id"] = bad_pin;
        assert!(check_signed(&extra.to_string()).is_err());
    }
    let spare = &mut extra["members"]["unrequested"];
    spare["metadata_identity"] = json!({"kind":"provider_revision","value":"empty-v1"});
    check_signed(&extra.to_string()).unwrap();
    extra["members"]["unrequested"]
        .as_object_mut()
        .unwrap()
        .remove("snapshot_id");
    assert!(check_signed(&extra.to_string()).is_err());
    let at_limit = body.to_owned() + &" ".repeat((1 << 20) - body.len());
    check_signed(&at_limit).unwrap();
    assert!(check_signed(&format!("{at_limit} ")).is_err());
}
