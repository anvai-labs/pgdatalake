//! Reader-only persistence contract. The host pins the digest separately.
use pgdatalake_core::published_reader::run::{S3DataValidatorLimits, S3DataValidators};
use ring::digest::{digest, SHA256};
use std::{fs, process::Command};

const LIMITS: S3DataValidatorLimits = S3DataValidatorLimits {
    max_files: 2,
    max_string_bytes: 201,
};

fn evidence() -> S3DataValidators {
    S3DataValidators {
        installation: "site".into(),
        authority: "catalog".into(),
        profile: "direct".into(),
        binding_id: "orders".into(),
        generation: 2,
        storage_endpoint: "https://store".into(),
        signing_region: "région".into(),
        table_uuid: uuid::Uuid::from_bytes(std::array::from_fn(|i| u8::try_from(i).unwrap())),
        snapshot_id: 9,
        schema_id: 0,
        manifest_list_sha256: "a".repeat(64),
        files: ["b", "a"]
            .map(|v| {
                (
                    format!("s3://bucket/{v}").into_boxed_str().into_string(),
                    format!("\"{}\"", v.repeat(32))
                        .into_boxed_str()
                        .into_string(),
                )
            })
            .into(),
    }
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes).as_ref().try_into().unwrap()
}

#[test]
fn restart_with_independent_pin() {
    const PATH: &str = "ANVAI_TEST_SIDECAR";
    // Python struct.pack('>q16sqiQ', ...) and hashlib.sha256, independent of this writer.
    let pin = [
        0xef, 0xc5, 0x70, 0x01, 0x95, 0xa4, 0x74, 0x69, 0x4d, 0x4d, 0x12, 0xbe, 0xa9, 0x7c, 0x6d,
        0xdb, 0xc7, 0x6b, 0x39, 0xf2, 0x82, 0xb3, 0x54, 0xa9, 0xc7, 0xe4, 0xd6, 0x46, 0xe1, 0x98,
        0x56, 0xd0,
    ];
    if let Some(path) = std::env::var_os(PATH) {
        let bytes = fs::read(path).unwrap();
        let recovered = S3DataValidators::recover_sidecar(&bytes, pin, LIMITS).unwrap();
        assert_eq!(recovered.encode_sidecar(LIMITS).unwrap(), (bytes, pin));
        let mut changed = evidence();
        changed.generation += 1;
        let (foreign, _) = changed.encode_sidecar(LIMITS).unwrap();
        assert!(S3DataValidators::recover_sidecar(&foreign, pin, LIMITS).is_err());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("proof");
    let (bytes, actual) = evidence().encode_sidecar(LIMITS).unwrap();
    assert_eq!(actual, pin);
    assert_eq!(bytes.len(), LIMITS.max_sidecar_bytes());
    fs::write(&path, bytes).unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "restart_with_independent_pin"])
        .env(PATH, path)
        .output()
        .unwrap();
    assert!(child.status.success(), "{child:?}");
    assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
}

#[test]
fn budgets_apply_independently_of_framing() {
    let mut e = evidence();
    let (bytes, pin) = e.encode_sidecar(LIMITS).unwrap();
    let oversized = [&bytes[..], &[0]].concat();
    assert!(matches!(
        S3DataValidators::recover_sidecar(&oversized, pin, LIMITS),
        Err(pgdatalake_core::published_reader::VisibleReadError::Unsupported(_))
    ));
    for limits in [
        S3DataValidatorLimits {
            max_files: 1,
            max_string_bytes: 512,
        },
        S3DataValidatorLimits {
            max_files: 3,
            max_string_bytes: 200,
        },
    ] {
        assert!(limits.max_sidecar_bytes() >= bytes.len());
        assert!(e.encode_sidecar(limits).is_err());
        assert!(S3DataValidators::recover_sidecar(&bytes, pin, limits).is_err());
    }
    let unlimited = S3DataValidatorLimits {
        max_files: usize::MAX,
        max_string_bytes: usize::MAX,
    };
    assert_eq!(unlimited.max_sidecar_bytes(), usize::MAX);
    assert!(S3DataValidators::recover_sidecar(&bytes, pin, unlimited).is_ok());
    e.files.clear();
    let empty = S3DataValidatorLimits {
        max_files: 0,
        ..LIMITS
    };
    let (bytes, pin) = e.encode_sidecar(empty).unwrap();
    assert!(S3DataValidators::recover_sidecar(&bytes, pin, empty)
        .unwrap()
        .files
        .is_empty());
}

#[test]
fn even_pinned_bytes_must_be_canonical() {
    let (bytes, _) = evidence().encode_sidecar(LIMITS).unwrap();
    let reject = |input: &[u8]| {
        let limits = S3DataValidatorLimits {
            max_files: 3,
            max_string_bytes: 512,
        };
        assert!(S3DataValidators::recover_sidecar(input, hash(input), limits).is_err());
    };
    for end in 0..bytes.len() {
        reject(&bytes[..end]);
    }
    reject(&[&bytes[..], &[0]].concat());
    // v1 has a 36-byte prefix, the count at 235, and two 63-byte entries here.
    for (offset, value) in [
        (34, b'2'),
        (44, 0xff),
        (36, 0xff),
        (235, 0xff),
        (263, b'b'),
        (263, b'c'),
    ] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        reject(&bad);
    }
}
