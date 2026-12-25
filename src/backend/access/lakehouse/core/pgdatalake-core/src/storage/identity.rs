//! Who a storage handle speaks for, as digests. They depend on no executor
//! or cache owner, so storage and every module above it can name them.
use std::sync::Arc;

use uuid::Uuid;

use super::S3Options;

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

/// The principal a cache entry belongs to: the storage connection identity as a
/// digest, and the bucket. The digest covers the endpoint, the region, the
/// access key and the secret; the parts can hold secrets and are not kept.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Authority {
    pub(crate) fingerprint: [u8; 32],
    pub(crate) bucket: Arc<str>,
}

impl Authority {
    pub(crate) fn s3(bucket: &str, s3: &S3Options) -> Self {
        Self {
            fingerprint: fingerprint(&[
                s3.endpoint.as_deref().unwrap_or(""),
                s3.region.as_deref().unwrap_or(""),
                s3.access_key_id.as_deref().unwrap_or(""),
                s3.secret_access_key.as_deref().unwrap_or(""),
            ]),
            bucket: Arc::from(bucket),
        }
    }
}

#[cfg(test)]
mod tests {
    //! The expected digests were computed outside this crate from the byte
    //! layouts above. They are cache keys: a layout must not change by
    //! accident.
    use super::*;

    fn s3(
        endpoint: Option<&str>,
        region: Option<&str>,
        access_key: Option<&str>,
        secret: Option<&str>,
        path_style: bool,
    ) -> S3Options {
        S3Options {
            endpoint: endpoint.map(str::to_owned),
            region: region.map(str::to_owned),
            access_key_id: access_key.map(str::to_owned),
            secret_access_key: secret.map(str::to_owned),
            path_style,
        }
    }

    fn hex(digest: [u8; 32]) -> String {
        use std::fmt::Write;
        digest.iter().fold(String::new(), |mut text, byte| {
            write!(text, "{byte:02x}").unwrap();
            text
        })
    }

    #[test]
    fn fingerprints_end_every_part_and_keep_empty_ones() {
        let cases: &[(&[&str], &str)] = &[
            (
                &[],
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                &[""],
                "6e340b9cffb37a989ca544e6bb780a2c78901d3fb33738768511a30617afa01d",
            ),
            (
                &["", ""],
                "96a296d224f285c67bee93c30f8a309157f0daa35dc5b87e410b78630a09cfc7",
            ),
            (
                &["ab", "c"],
                "629c2f14f654f026086f2aefe1855533d0897f49df86a19073be17b237361b09",
            ),
            (
                &["a", "bc"],
                "aa795aa4bbb6117911ef062e271bcb05ccfd58ea439da7d46a44e3a3fcefa790",
            ),
            (
                &["a", "b", "c"],
                "13e228567e8249fce53337f25d7970de3bd68ab2653424c7b8f9fd05e33caedf",
            ),
            (
                &["", "ab"],
                "781c03372d8c1c9771f16bcad539bdd70db54c6054ac03a0234f97f93fd438f7",
            ),
            (
                &["ab", ""],
                "de82794c205e7b988ea053270405e257f8b49c52f854c6b960beef3709bcaaf2",
            ),
        ];
        for (parts, expected) in cases {
            assert_eq!(hex(fingerprint(parts)), *expected, "{parts:?}");
        }
    }

    #[test]
    fn handle_keys_mark_absent_fields_and_delimit_lengths() {
        for (bucket, options, expected) in [
            (
                "bucket",
                s3(
                    Some("http://origin-a"),
                    Some("us-east-1"),
                    Some("key-a"),
                    Some("secret-a"),
                    true,
                ),
                "cd85279347c54caf6e117063c26e513249ad79eacbd4db74cc8a9e8ac05b4360",
            ),
            (
                "bucket",
                s3(
                    Some("http://origin-a"),
                    Some("us-east-1"),
                    Some("key-a"),
                    Some("secret-a"),
                    false,
                ),
                "145ee399b5f585a9354fdeda4a41e0c62f5bbd26fef0ccdaa2460988f7a7417e",
            ),
            (
                "bucket",
                s3(None, None, None, None, false),
                "8de7d89b266fddf3f3249b9e472c7067056bca96455c3dfda42214c5aecc5a33",
            ),
            (
                "bucket",
                s3(Some(""), Some(""), Some(""), Some(""), false),
                "76d8aac9dcb4e693807acd6a6248cf0668835402c91c0dad0aacd57e9ad8fa62",
            ),
            (
                "bucket",
                s3(Some("ab"), Some("c"), None, None, false),
                "ea49e882ce708928d48bc3dfd93a92f3d7709b0d8d7749823bded9a58022cdab",
            ),
            (
                "bucket",
                s3(Some("a"), Some("bc"), None, None, false),
                "4e112cbefbc422cccb94b3425a918c3a0d14a5fb15a666015b1847afbc704e4a",
            ),
            (
                "bucket",
                s3(None, Some("ab"), Some("c"), None, false),
                "82ff6d3aa1725cae1dd5ee421526454086c413cba272beac924cb8204bc00b82",
            ),
            (
                "bucketab",
                s3(None, Some("c"), None, None, false),
                "b0e7ad95d538abdca04c623d27138ee1c3a153ea9501a228f134b83ea0e5b221",
            ),
        ] {
            assert_eq!(
                hex(handle_key(bucket, &options)),
                expected,
                "{bucket} {options:?}"
            );
        }
    }

    #[test]
    fn bound_handle_keys_cover_the_pin_the_root_and_the_connection() {
        for (table, snapshot, root, bucket, options, expected) in [
            (
                "00112233-4455-6677-8899-aabbccddeeff",
                42,
                "s3://bucket/t",
                "bucket",
                s3(
                    Some("http://origin-a"),
                    Some("us-east-1"),
                    Some("key-a"),
                    Some("secret-a"),
                    true,
                ),
                "aa57d6352192368b4cd0fb82e4689afc2e169c69b692fb3505fa13d0d92d7a04",
            ),
            (
                "00112233-4455-6677-8899-aabbccddeeff",
                -1,
                "",
                "bucket",
                s3(
                    Some("http://origin-a"),
                    Some("us-east-1"),
                    Some("key-a"),
                    Some("secret-a"),
                    true,
                ),
                "301e7b46f2895b03c2ef3bbb094096e4dcb60ff5cfe6ef81bd130bad2f2b7a39",
            ),
            (
                "00112233-4455-6677-8899-aabbccddeeff",
                42,
                "s3://bucket/t",
                "bucket",
                s3(None, None, None, None, false),
                "1d00f44cf94043ac7d9522acaf96289ffb5df18dfa4bf963a4170413a18b8fd8",
            ),
            (
                "00000000-0000-0000-0000-000000000000",
                0,
                "",
                "bucket",
                s3(Some(""), Some(""), Some(""), Some(""), false),
                "58ffc4fe081a781f707d260f2b506fa0a831a7bc4e7e2d4bb9d1da83549d5a1f",
            ),
        ] {
            let key = bound_handle_key(table.parse().unwrap(), snapshot, root, bucket, &options);
            assert_eq!(hex(key), expected, "{table} {snapshot} {root} {options:?}");
        }
    }

    /// An absent field and an empty one are one principal here, and the
    /// addressing style is not part of it. The bucket stays beside the digest.
    #[test]
    fn authorities_digest_the_connection_and_name_the_bucket() {
        for (bucket, options, expected) in [
            (
                "bucket",
                s3(
                    Some("http://origin-a"),
                    Some("us-east-1"),
                    Some("key-a"),
                    Some("secret-a"),
                    true,
                ),
                "9a51c1b007afa75281b620715203fa9b3eef6b43b720793b3b94cc048004df82",
            ),
            (
                "bucket",
                s3(None, None, None, None, false),
                "df3f619804a92fdb4057192dc43dd748ea778adc52bc498ce80524c014b81119",
            ),
            (
                "bucket",
                s3(Some(""), Some(""), Some(""), Some(""), false),
                "df3f619804a92fdb4057192dc43dd748ea778adc52bc498ce80524c014b81119",
            ),
            (
                "bucket",
                s3(Some("ab"), Some("c"), None, None, false),
                "db90dfa6bea68cd49d766f5d7ab1769eb6b0b9d4b221f5c517da47fee8db7574",
            ),
            (
                "bucket",
                s3(Some("a"), Some("bc"), None, None, false),
                "accff1e3e3b74522fb364ea1b163f384b372928611b4f129d21fe660fa9ba591",
            ),
        ] {
            for path_style in [false, true] {
                let options = S3Options {
                    path_style,
                    ..options.clone()
                };
                let authority = Authority::s3(bucket, &options);
                assert_eq!(hex(authority.fingerprint), expected, "{options:?}");
                assert_eq!(&*authority.bucket, bucket);
            }
        }
    }
}
