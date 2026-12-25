//! Canonical digest operations for assignment, publication and replay.

/// Snapshot summary keys of a replacement commit. The planner checks the
/// manifest list it reads against them.
#[cfg(feature = "host-integration")]
pub(crate) const REWRITE_KEY: &str = "pgdatalake.rewrite-id";
#[cfg(feature = "host-integration")]
pub(crate) const REWRITE_LIST: &str = "pgdatalake.rewrite-manifest-list-sha256";

pub(crate) fn hex_digest(digest: [u8; 32]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 15)]));
    }
    encoded
}

pub(crate) fn sha256(bytes: &[u8]) -> [u8; 32] {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut result = [0; 32];
    result.copy_from_slice(digest.as_ref());
    result
}
