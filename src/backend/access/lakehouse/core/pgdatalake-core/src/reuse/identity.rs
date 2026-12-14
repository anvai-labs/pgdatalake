//! Cache identities independent of executor and owner lifetime.
use crate::storage::S3Options;
use uuid::Uuid;
/// A digest of the parts that must agree before two scans may share. The
/// parts can hold secrets; only the digest is kept.
pub(crate) fn fingerprint(parts: &[&str]) -> [u8; 32] {
    let mut material = String::new();
    for part in parts {
        material.push_str(part);
        material.push('\0');
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, material.as_bytes());
    let mut key = [0u8; 32];
    key.copy_from_slice(digest.as_ref());
    key
}

/// What a statement's storage handle is keyed by: the bucket and the whole
/// connection identity, credentials included (as a digest).
pub(crate) fn handle_key(bucket: &str, s3: &S3Options) -> [u8; 32] {
    use ring::digest::{Context, SHA256};
    let mut hash = Context::new(&SHA256);
    hash.update(b"connection");
    for field in [
        Some(bucket),
        s3.endpoint.as_deref(),
        s3.region.as_deref(),
        s3.access_key_id.as_deref(),
        s3.secret_access_key.as_deref(),
    ] {
        hash.update(&[u8::from(field.is_some())]);
        if let Some(value) = field {
            hash.update(&value.len().to_be_bytes());
            hash.update(value.as_bytes());
        }
    }
    hash.update(&[u8::from(s3.path_style)]);
    let mut key = [0; 32];
    key.copy_from_slice(hash.finish().as_ref());
    key
}

/// Fixed-width fields precede the final variable-length root. A bound
/// handle never shares the ordinary bucket handle's identity.
pub(crate) fn bound_handle_key(
    table_uuid: Uuid,
    snapshot_id: i64,
    root: &str,
    bucket: &str,
    s3: &S3Options,
) -> [u8; 32] {
    use ring::digest::{Context, SHA256};
    let mut hash = Context::new(&SHA256);
    hash.update(b"bound");
    hash.update(&handle_key(bucket, s3));
    hash.update(table_uuid.as_bytes());
    hash.update(&snapshot_id.to_be_bytes());
    hash.update(root.as_bytes());
    let mut key = [0; 32];
    key.copy_from_slice(hash.finish().as_ref());
    key
}
