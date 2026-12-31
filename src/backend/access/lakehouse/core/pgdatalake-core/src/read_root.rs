//! The approved table root and the ways to open an object under it.
//!
//! This layer sits on storage alone. Planning, bindings, the reuse authority
//! and publication checks all open objects through it, so it names none of
//! them.
#[cfg(target_os = "linux")]
use std::sync::Arc;
use std::{fmt, time::Duration};

use crate::storage::{
    parse_location, Location, ReadInterrupt, S3Options, S3RequestMeter, StorageError, StorageIo,
};

pub(crate) const SCOPED_METADATA_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const SCOPED_METADATA_DEADLINE: Duration = Duration::from_secs(4);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
#[cfg_attr(
    not(feature = "host-integration"),
    expect(
        clippy::enum_variant_names,
        reason = "Keep C status names identical in both builds. Only the host exports this enum."
    )
)]
pub enum PgDatalakeReadStatus {
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(
            dead_code,
            reason = "Reserve the C success discriminant. Only host calls construct it."
        )
    )]
    ReadOk,
    ReadDenied,
    ReadChangedBinding,
    ReadPinUnavailable,
    ReadUnsupported,
    ReadUnavailable,
    // Append new outcomes so the existing C status discriminants stay stable.
    ReadCatalogNotFound,
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(dead_code, reason = "Only the host's observation path constructs it.")
    )]
    ReadObservationFailed,
    ReadObjectAbsent,
    #[cfg_attr(
        not(feature = "host-integration"),
        expect(
            dead_code,
            reason = "Reserved for a provider 412; the storage layer does not separate one yet."
        )
    )]
    ReadObjectVersionMismatch,
}

#[derive(Debug)]
pub(crate) struct ReadError(pub PgDatalakeReadStatus, pub String);

impl ReadError {
    pub(crate) fn unsupported(message: impl Into<String>) -> Self {
        Self(PgDatalakeReadStatus::ReadUnsupported, message.into())
    }
}

/// What a storage failure says about the object it was read from.
pub(crate) fn storage_status(error: &StorageError) -> PgDatalakeReadStatus {
    match error {
        StorageError::ReadDenied(_) => PgDatalakeReadStatus::ReadDenied,
        StorageError::NotFound(_) => PgDatalakeReadStatus::ReadObjectAbsent,
        // `Precondition` also carries local integrity and transport
        // failures, so it cannot mean a refused version proof here; it
        // stays an unknown object state until the storage layer separates
        // a provider 412 from the rest.
        _ => PgDatalakeReadStatus::ReadUnavailable,
    }
}

impl From<StorageError> for ReadError {
    fn from(error: StorageError) -> Self {
        Self(storage_status(&error), error.to_string())
    }
}

#[derive(Debug)]
pub(crate) enum TaskOpenError {
    IndexOutOfRange(u64),
    Storage(StorageError),
}

impl fmt::Display for TaskOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IndexOutOfRange(index) => write!(f, "task {index} out of range"),
            Self::Storage(error) => error.fmt(f),
        }
    }
}

impl TaskOpenError {
    /// The read status of a task that did not open.
    #[cfg_attr(not(feature = "host-integration"), allow(dead_code))]
    pub(crate) fn status(&self) -> PgDatalakeReadStatus {
        match self {
            Self::IndexOutOfRange(_) => PgDatalakeReadStatus::ReadUnavailable,
            Self::Storage(error) => storage_status(error),
        }
    }
}

impl From<StorageError> for TaskOpenError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

pub(crate) fn valid_component(component: &str) -> bool {
    canonical_component(component, false)
}

fn canonical_component(component: &str, allow_equals: bool) -> bool {
    !matches!(component, "" | "." | "..")
        && component.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'.' | b'-' | b'_')
                || (allow_equals && byte == b'=')
        })
}

pub(crate) fn valid_path(path: &str) -> bool {
    path.split('/').all(valid_component)
}

#[derive(Clone)]
enum ReadBackend {
    S3 {
        bucket: String,
        prefix: String,
    },
    #[cfg(target_os = "linux")]
    Directory(Arc<std::fs::File>),
}

/// The transport is selected by the host. Catalog and plan-import paths can
/// construct only the S3 variant. A local root requires an open directory.
#[derive(Clone)]
pub(crate) struct ScopedReadRoot {
    /// The binding layer attaches the admission here and later removes it.
    pub(crate) interrupt: Option<ReadInterrupt>,
    request_meter: Option<S3RequestMeter>,
    uri: String,
    backend: ReadBackend,
}

impl ScopedReadRoot {
    pub(crate) fn with_request_meter(mut self, meter: S3RequestMeter) -> Self {
        self.request_meter = Some(meter);
        self
    }

    #[cfg(feature = "host-integration")]
    pub(crate) fn is_metered(&self) -> bool {
        self.request_meter.is_some()
    }

    /// The bucket of an S3 root, or `None` for a directory.
    #[cfg_attr(
        not(target_os = "linux"),
        expect(
            clippy::unnecessary_wraps,
            reason = "Keep one signature across targets. Only Linux has directory roots."
        )
    )]
    pub(crate) fn bucket(&self) -> Option<&str> {
        match &self.backend {
            ReadBackend::S3 { bucket, .. } => Some(bucket),
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(_) => None,
        }
    }

    /// Canonical table URI under which Iceberg objects were published.
    pub(crate) fn uri(&self) -> &str {
        &self.uri
    }

    pub(crate) fn parse_s3(uri: String) -> Result<Self, ReadError> {
        let Some((bucket, prefix)) = uri.strip_prefix("s3://").and_then(|s| s.split_once('/'))
        else {
            return Err(ReadError::unsupported(
                "expected a canonical s3:// table root",
            ));
        };
        let valid_bucket = (3..=63).contains(&bucket.len())
            && bucket.as_bytes()[0].is_ascii_alphanumeric()
            && bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
            && !bucket.contains("..")
            && bucket.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            });
        if !valid_bucket || !valid_path(prefix) {
            return Err(ReadError::unsupported(
                "expected a canonical s3:// table root",
            ));
        }
        Ok(Self {
            interrupt: None,
            request_meter: None,
            backend: ReadBackend::S3 {
                bucket: bucket.to_owned(),
                prefix: format!("{prefix}/"),
            },
            uri,
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn local(uri: String, directory: std::fs::File) -> Result<Self, ReadError> {
        if !uri.strip_prefix("file:///").is_some_and(valid_path)
            || !directory.metadata().is_ok_and(|m| m.is_dir())
        {
            return Err(ReadError::unsupported(
                "expected a canonical file URI and an enrolled directory handle",
            ));
        }
        Ok(Self {
            uri,
            backend: ReadBackend::Directory(Arc::new(directory)),
            interrupt: None,
            request_meter: None,
        })
    }

    fn relative_path<'a>(&self, uri: &'a str) -> Result<&'a str, StorageError> {
        uri.strip_prefix(&self.uri)
            .and_then(|tail| tail.strip_prefix('/'))
            // Equality signs are literal S3 key bytes. Iceberg partition
            // values come from manifests and are never parsed from this key.
            .filter(|tail| tail.split('/').all(|part| canonical_component(part, true)))
            .ok_or_else(|| {
                StorageError::ReadDenied("object is outside the approved table root".into())
            })
    }

    pub(crate) fn check_object(&self, uri: &str) -> Result<(), StorageError> {
        self.relative_path(uri).map(|_| ())
    }

    /// Open `uri` through a handle of its own.
    pub(crate) fn open(
        &self,
        uri: &str,
        s3: &S3Options,
    ) -> Result<(StorageIo, String), StorageError> {
        self.open_through(uri, s3, None)
    }

    pub(crate) fn object_location(&self, uri: &str) -> Result<Location, StorageError> {
        match &self.backend {
            ReadBackend::S3 { bucket, prefix } => Ok(Location::S3 {
                bucket: bucket.clone(),
                key: format!("{}{}", prefix, self.relative_path(uri)?),
            }),
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(_) => Err(StorageError::Config(
                "S3 transport requires an enrolled S3 root".into(),
            )),
        }
    }

    /// One handle for reading the objects under this root (spec 23 §4): a
    /// scan that shares opens it once, and every object it opens is then read
    /// through a clone. It carries the root's request meter and no interrupt;
    /// each open attaches its own.
    pub(crate) fn open_handle(&self, uri: &str, s3: &S3Options) -> Result<StorageIo, StorageError> {
        let location = self.object_location(uri)?;
        if matches!(&self.interrupt, Some(ReadInterrupt::Token(token)) if token.io_runtime.is_some())
        {
            return StorageIo::open_host_s3(&location, s3, self.request_meter.as_ref());
        }
        match &self.request_meter {
            Some(meter) => StorageIo::open_bound_s3_metered(&location, s3, meter),
            None => StorageIo::open_bound_s3(&location, s3),
        }
    }

    /// `open`, reading through a clone of `shared` when the scan has one
    /// handle (spec 23 §4) instead of a handle of its own. Everything else
    /// is per open: the root-scoping check, the admission check, and the
    /// interrupt attached to the returned clone.
    pub(crate) fn open_through(
        &self,
        uri: &str,
        s3: &S3Options,
        shared: Option<&StorageIo>,
    ) -> Result<(StorageIo, String), StorageError> {
        let relative = self.relative_path(uri)?;
        if let Some(interrupt) = &self.interrupt {
            interrupt.check()?;
        }
        let (io, key) = match &self.backend {
            ReadBackend::S3 { prefix, .. } => {
                let io = match shared {
                    Some(handle) => handle.clone(),
                    None => self.open_handle(uri, s3)?,
                };
                (io, format!("{prefix}{relative}"))
            }
            #[cfg(target_os = "linux")]
            ReadBackend::Directory(directory) => {
                crate::storage::local_file::open(directory, relative)?
            }
        };
        let io = match &self.interrupt {
            Some(ReadInterrupt::Token(token)) => io.with_cancellation(token.clone()),
            #[cfg(feature = "host-integration")]
            Some(ReadInterrupt::Probe(probe)) => io.with_read_interrupt(Some(*probe)),
            None => io,
        };
        Ok((io, key))
    }
}

/// Both routes come from local operator configuration. Restrict cleartext
/// to the same-machine fixture profile. Storage endpoints are origins.
pub(crate) fn checked_endpoint(value: &str, storage: bool) -> Result<String, ReadError> {
    let value = value.trim_end_matches('/');
    let parse_error = || ReadError::unsupported("invalid endpoint for the bound read profile");
    let url = reqwest::Url::parse(value).map_err(|_| parse_error())?;
    let loopback = match url.host_str() {
        Some(host) => host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        None => false,
    };
    if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (storage && url.path() != "/")
    {
        return Err(parse_error());
    }
    Ok(value.to_owned())
}

/// Open a store for an absolute file location and return (io, key). For
/// file:// FILE locations the local store must be rooted at the parent
/// directory with the file name as the key; S3 locations carry the full
/// bucket-relative key already.
/// Open an object-store location; exposed for examples/diagnostics.
///
/// # Errors
///
/// Returns `StorageError::Config` when `path_uri` is not a location this crate
/// reads (see [`parse_location`]), when it is an `http` location, when a local
/// path has no file name or no parent directory, or when the store cannot be
/// opened (see [`StorageIo::open`]).
pub fn open_for(
    path_uri: &str,
    s3: Option<&S3Options>,
) -> Result<(StorageIo, String), StorageError> {
    open_for_location(&parse_location(path_uri)?, s3, StorageIo::open)
}

fn open_for_location(
    loc: &Location,
    s3: Option<&S3Options>,
    open_s3: fn(&Location, Option<&S3Options>) -> Result<StorageIo, StorageError>,
) -> Result<(StorageIo, String), StorageError> {
    match loc {
        Location::S3 { key, .. } => Ok((open_s3(loc, s3)?, key.clone())),
        Location::Local { root } => {
            let p = std::path::Path::new(root);
            let name = p
                .file_name()
                .ok_or_else(|| {
                    StorageError::Config(format!("local path has no file name: {root}"))
                })?
                .to_string_lossy()
                .into_owned();
            let dir = p
                .parent()
                .ok_or_else(|| StorageError::Config(format!("local path has no parent: {root}")))?
                .to_string_lossy()
                .into_owned();
            let io = StorageIo::open(&Location::Local { root: dir }, None)?;
            Ok((io, name))
        }
        Location::Http { .. } => Err(StorageError::Config(
            "http file locations are not supported yet".into(),
        )),
    }
}

/// 13-review #6: catalog- and manifest-supplied paths must stay inside
/// the table's own location root. Segment-aware: the last component of
/// the root is never treated as a bare prefix (`s3://b/a` does NOT
/// admit `s3://b/ab`). A violation is a loud decode error — never a
/// best-effort read from an unscoped location.
pub(crate) fn ensure_within_table_root(
    path_uri: &str,
    table_location: &str,
) -> Result<(), StorageError> {
    let scoped = |p: &str| -> Result<(String, String, String), StorageError> {
        match parse_location(p)? {
            Location::S3 { bucket, key } => Ok(("s3".into(), bucket, key)),
            Location::Local { root } => Ok(("file".into(), String::new(), root.clone())),
            Location::Http { url } => Ok(("http".into(), String::new(), url)),
        }
    };
    let (ps, pb, pk) = scoped(path_uri)?;
    let (rs, rb, rk) = scoped(table_location)?;
    let in_root =
        ps == rs && pb == rb && (pk == rk || pk.strip_prefix(&format!("{rk}/")).is_some());
    if !in_root {
        return Err(StorageError::Decode(format!(
            "path {path_uri} is outside the table location {table_location}"
        )));
    }
    Ok(())
}

pub(crate) fn open_read_object(
    uri: &str,
    s3: Option<&S3Options>,
    root: Option<&ScopedReadRoot>,
) -> Result<(StorageIo, String), StorageError> {
    open_read_object_through(uri, s3, root, None)
}

/// `open_read_object`, reading a bound object through a clone of `shared`, the
/// scan's one handle (spec 23 §4), when the scan has one. An unbound object
/// has no scan handle and opens as before.
pub(crate) fn open_read_object_through(
    uri: &str,
    s3: Option<&S3Options>,
    root: Option<&ScopedReadRoot>,
    shared: Option<&StorageIo>,
) -> Result<(StorageIo, String), StorageError> {
    match root {
        Some(root) => root.open_through(
            uri,
            s3.ok_or_else(|| StorageError::Config("bound scan has no S3 options".into()))?,
            shared,
        ),
        None => open_for_location(&parse_location(uri)?, s3, StorageIo::open),
    }
}

pub(crate) fn check_read_object(
    uri: &str,
    metadata_root: &str,
    bound_root: Option<&ScopedReadRoot>,
) -> Result<(), StorageError> {
    match bound_root {
        Some(root) => root.check_object(uri),
        None => ensure_within_table_root(uri, metadata_root),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_are_https_or_loopback_and_carry_no_credentials_or_query() {
        for (value, storage, kept) in [
            ("https://s3.example", true, "https://s3.example"),
            ("https://s3.example:9000//", true, "https://s3.example:9000"),
            ("http://127.0.0.1:9000/", true, "http://127.0.0.1:9000"),
            ("http://[::1]:9000", true, "http://[::1]:9000"),
            (
                "https://catalog.example/v1/",
                false,
                "https://catalog.example/v1",
            ),
        ] {
            assert_eq!(checked_endpoint(value, storage).unwrap(), kept);
        }
        for (value, storage) in [
            ("", false),
            ("s3.example", false),
            ("ftp://127.0.0.1", false),
            ("http://s3.example", false),
            ("http://localhost:9000", false),
            ("http://192.0.2.1", false),
            ("https://user@s3.example", false),
            ("https://:secret@s3.example", false),
            ("https://s3.example?x=1", false),
            ("https://s3.example#x", false),
            ("https://s3.example/bucket", true),
        ] {
            let error = checked_endpoint(value, storage).unwrap_err();
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported, "{value}");
            assert_eq!(error.1, "invalid endpoint for the bound read profile");
        }
    }

    #[test]
    fn s3_roots_name_a_valid_bucket_and_a_canonical_prefix() {
        for (uri, bucket) in [("s3://abc/t", "abc"), ("s3://a.b-9/ns/t", "a.b-9")] {
            let root = ScopedReadRoot::parse_s3(uri.into()).unwrap();
            assert_eq!(root.uri(), uri);
            assert_eq!(root.bucket(), Some(bucket));
        }
        let long = format!("s3://{}/t", "a".repeat(64));
        for uri in [
            "file:///abc/t",
            "s3://abc",
            "s3://abc/",
            "s3://abc/t/",
            "s3://abc/../t",
            "s3://ab/t",
            "s3://-bc/t",
            "s3://ab-/t",
            "s3://a..b/t",
            "s3://aBc/t",
            "s3://a_c/t",
            &long,
        ] {
            let Err(error) = ScopedReadRoot::parse_s3(uri.into()) else {
                panic!("accepted {uri}");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported);
            assert_eq!(error.1, "expected a canonical s3:// table root");
        }
    }

    #[test]
    fn unscoped_opens_refuse_http_and_split_a_local_file_from_its_directory() {
        let config = |uri: &str| match open_for(uri, None) {
            Err(StorageError::Config(detail)) => detail,
            Err(other) => panic!("{uri}: {other:?}"),
            Ok(_) => panic!("opened {uri}"),
        };
        assert_eq!(
            config("https://example.invalid/part.parquet"),
            "http file locations are not supported yet"
        );
        assert_eq!(config("file:///"), "local path has no file name: ");

        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part"), b"rows").unwrap();
        let (io, key) = open_for(&format!("file://{}/part", dir.path().display()), None).unwrap();
        assert_eq!(key, "part");
        assert_eq!(io.get_range(&key, 0, 4).unwrap(), b"rows");
    }

    #[test]
    fn a_table_root_admits_itself_and_its_descendants_only() {
        const TABLE: &str = "s3://b/a";
        for inside in ["s3://b/a", "s3://b/a/data/part"] {
            ensure_within_table_root(inside, TABLE).unwrap();
        }
        for outside in ["s3://b/ab", "s3://b", "s3://c/a/part", "file:///a/part"] {
            assert!(
                ensure_within_table_root(outside, TABLE).is_err(),
                "{outside}"
            );
        }
        // Only the bound root refuses a non-canonical descendant.
        let uri = "s3://bucket/t/data//part";
        check_read_object(uri, "s3://bucket/t", None).unwrap();
        let root = ScopedReadRoot::parse_s3("s3://bucket/t".into()).unwrap();
        assert!(matches!(
            check_read_object(uri, "s3://bucket/t", Some(&root)),
            Err(StorageError::ReadDenied(_))
        ));
    }

    #[test]
    fn a_bound_open_needs_its_connection_and_never_falls_back_to_the_unscoped_path() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/t".into()).unwrap();
        assert!(matches!(
            open_read_object("s3://bucket/t/part", None, Some(&root)),
            Err(StorageError::Config(detail)) if detail == "bound scan has no S3 options"
        ));
        crate::storage::test_allow_local_stores();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("part"), b"rows").unwrap();
        let uri = format!("file://{}/part", dir.path().display());
        assert!(open_read_object(&uri, None, None).is_ok());
        assert!(matches!(
            open_read_object(&uri, Some(&S3Options::default()), Some(&root)),
            Err(StorageError::ReadDenied(_))
        ));
    }

    #[test]
    fn a_task_error_names_the_index_or_the_storage_failure() {
        assert_eq!(
            TaskOpenError::IndexOutOfRange(3).to_string(),
            "task 3 out of range"
        );
        let storage = || StorageError::NotFound("gone".into());
        assert_eq!(
            TaskOpenError::from(storage()).to_string(),
            storage().to_string()
        );
    }

    #[test]
    fn a_task_that_did_not_open_says_what_its_file_is() {
        for (error, status) in [
            (
                TaskOpenError::Storage(StorageError::NotFound("gone".into())),
                PgDatalakeReadStatus::ReadObjectAbsent,
            ),
            (
                TaskOpenError::Storage(StorageError::ReadDenied("no".into())),
                PgDatalakeReadStatus::ReadDenied,
            ),
            (
                TaskOpenError::Storage(StorageError::Precondition("changed".into())),
                PgDatalakeReadStatus::ReadUnavailable,
            ),
            (
                TaskOpenError::Storage(StorageError::Decode("bad".into())),
                PgDatalakeReadStatus::ReadUnavailable,
            ),
            (
                TaskOpenError::IndexOutOfRange(3),
                PgDatalakeReadStatus::ReadUnavailable,
            ),
        ] {
            assert_eq!(error.status(), status, "{error}");
        }
    }

    #[test]
    fn storage_outcomes_distinguish_absent_and_version_mismatch() {
        let absent: ReadError = StorageError::NotFound("gone".into()).into();
        assert_eq!(absent.0, PgDatalakeReadStatus::ReadObjectAbsent);
        // A precondition failure is not yet a version mismatch: the storage
        // layer uses the same variant for local integrity and transport.
        let precondition: ReadError = StorageError::Precondition("412".into()).into();
        assert_eq!(precondition.0, PgDatalakeReadStatus::ReadUnavailable);
        let denied: ReadError = StorageError::ReadDenied("403".into()).into();
        assert_eq!(denied.0, PgDatalakeReadStatus::ReadDenied);
        let unknown: ReadError = StorageError::Http("503".into()).into();
        assert_eq!(unknown.0, PgDatalakeReadStatus::ReadUnavailable);
    }

    #[test]
    fn bound_storage_paths_have_one_canonical_identity() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/catalog/orders".to_owned()).unwrap();
        assert_eq!(
            root.relative_path("s3://bucket/catalog/orders/metadata/abc.avro")
                .unwrap(),
            "metadata/abc.avro"
        );
        for uri in [
            "s3://other/catalog/orders/metadata/abc.avro",
            "s3://bucket/catalog/orders-old/abc.avro",
            "s3://bucket/catalog/orders",
            "s3://bucket/catalog/orders/../abc.avro",
            "s3://bucket/catalog/orders//abc.avro",
            "s3://bucket/catalog/orders/metadata%2fabc.avro",
            "s3://bucket/catalog/orders/metadata/abc.avro?x=1",
        ] {
            assert!(matches!(
                root.check_object(uri),
                Err(StorageError::ReadDenied(_))
            ));
        }
    }

    #[test]
    fn scoped_reads_preserve_literal_partition_directories() {
        let root = ScopedReadRoot::parse_s3("s3://bucket/warehouse/events".into()).unwrap();
        for relative in [
            "data/grp=20/file.parquet",
            "data/year=2026/month=12/file.parquet",
            "data/label=/file.parquet",
            "data/label=a=b/file=1.parquet",
        ] {
            let uri = format!("{}/{relative}", root.uri());
            let Location::S3 { bucket, key, .. } = root.object_location(&uri).unwrap() else {
                panic!("expected an S3 object");
            };
            assert_eq!(bucket, "bucket");
            assert_eq!(key, format!("warehouse/events/{relative}"));
        }
        assert!(!valid_path("warehouse/grp=20"));
        assert!(ScopedReadRoot::parse_s3("s3://bucket/warehouse/grp=20".into()).is_err());
        for relative in [
            "data/grp=20/",
            "data/grp=20//file.parquet",
            "data/grp=2%30/file.parquet",
        ] {
            assert!(matches!(
                root.check_object(&format!("{}/{relative}", root.uri())),
                Err(StorageError::ReadDenied(_))
            ));
        }
    }

    /// Spec 23 §4, seam: a scan's one handle serves every in-root object
    /// through clones that share its storage scope and carry no interrupt of
    /// their own, while each open is still checked against the root and the
    /// root's interrupt before it reads.
    #[cfg(feature = "host-integration")]
    #[test]
    fn a_scans_one_handle_serves_each_object_through_a_clone() {
        use crate::storage::ReadCancellation;

        extern "C" fn quiet() -> bool {
            false
        }

        const ROOT: &str = "s3://warehouse/ns/events";
        let s3 = S3Options {
            endpoint: Some("http://127.0.0.1:9".into()),
            region: Some("us-east-1".into()),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        };
        let list = format!("{ROOT}/metadata/list.avro");
        let manifest = format!("{ROOT}/metadata/manifest.avro");

        let before = crate::storage::test_remote_opens();
        let mut root = ScopedReadRoot::parse_s3(ROOT.into()).unwrap();
        let handle = root.open_handle(&list, &s3).unwrap();
        assert!(handle.read_interrupt().is_none());
        let (list_io, list_key) = root.open_through(&list, &s3, Some(&handle)).unwrap();
        let (manifest_io, manifest_key) = root.open_through(&manifest, &s3, Some(&handle)).unwrap();
        assert_eq!(
            (list_key.as_str(), manifest_key.as_str()),
            (
                "ns/events/metadata/list.avro",
                "ns/events/metadata/manifest.avro"
            )
        );
        assert_eq!(list_io.scope_id, handle.scope_id);
        assert_eq!(manifest_io.scope_id, handle.scope_id);
        assert!(list_io.read_interrupt().is_none());
        assert!(manifest_io.read_interrupt().is_none());
        assert_eq!(
            crate::storage::test_remote_opens() - before,
            1,
            "the scan's handle, and none per object"
        );

        // Each open attaches its own token to its own clone; the scan's
        // handle and the next open never see it.
        let token = ReadCancellation::default();
        let held = handle.clone().with_cancellation(token.clone());
        token.cancel();
        assert!(matches!(
            held.read_interrupt(),
            Some(ReadInterrupt::Token(_))
        ));
        let (sibling, _) = root.open_through(&list, &s3, Some(&handle)).unwrap();
        assert!(sibling.read_interrupt().is_none());

        // Per open: the root-scoping check, then the root's interrupt. A
        // refused open reads nothing through the scan's handle.
        assert!(matches!(
            root.open_through("s3://warehouse/ns/other/file.parquet", &s3, Some(&handle)),
            Err(StorageError::ReadDenied(_))
        ));
        root.interrupt = Some(ReadInterrupt::Token(token));
        assert!(matches!(
            root.open_through(&list, &s3, Some(&handle)),
            Err(StorageError::ReadInterrupted)
        ));
        // An admitted open attaches the root's interrupt to its own clone:
        // the clone observes the admission, the scan's handle observes it not.
        let admission = ReadCancellation::default();
        root.interrupt = Some(ReadInterrupt::Token(admission.clone()));
        let admitted = root.open_through(&manifest, &s3, Some(&handle)).unwrap().0;
        admission.cancel();
        assert!(matches!(
            admitted.read_interrupt().unwrap().check(),
            Err(StorageError::ReadInterrupted)
        ));
        // A host probe travels the same way.
        root.interrupt = Some(ReadInterrupt::Probe(quiet));
        let probed = root.open_through(&manifest, &s3, Some(&handle)).unwrap().0;
        assert!(matches!(
            probed.read_interrupt(),
            Some(ReadInterrupt::Probe(_))
        ));
        assert!(handle.read_interrupt().is_none());
        assert_eq!(crate::storage::test_remote_opens() - before, 1);

        // Without the scan's handle, every object opens one of its own.
        root.interrupt = None;
        let (one, _) = root.open_through(&list, &s3, None).unwrap();
        let (two, _) = root.open_through(&manifest, &s3, None).unwrap();
        assert_ne!(one.scope_id, two.scope_id);
        assert_ne!(one.scope_id, handle.scope_id);
        assert_eq!(crate::storage::test_remote_opens() - before, 3);
    }
}

#[cfg(all(test, target_os = "linux"))]
mod local_attach_tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn a_directory_grant_needs_a_canonical_file_uri_and_a_directory() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("part"), b"rows").unwrap();
        let open = |name: &str| fs::File::open(temp.path().join(name)).unwrap();
        let uri = "file:///warehouse/orders";
        let root = ScopedReadRoot::local(uri.into(), open("")).unwrap();
        assert_eq!(root.bucket(), None);
        for (uri, name) in [
            (uri, "part"),
            ("s3://warehouse/orders", ""),
            ("file://warehouse/orders", ""),
            ("file:///warehouse/../orders", ""),
            ("file:///warehouse/orders/", ""),
        ] {
            let Err(error) = ScopedReadRoot::local(uri.into(), open(name)) else {
                panic!("accepted {uri} on {name:?}");
            };
            assert_eq!(error.0, PgDatalakeReadStatus::ReadUnsupported);
        }
    }

    #[test]
    fn directory_grant_pins_root_and_regular_files_across_path_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let enrolled = temp.path().join("orders");
        fs::create_dir(&enrolled).unwrap();
        fs::write(enrolled.join("part"), b"original").unwrap();
        let uri = "file:///warehouse/orders";
        let root = ScopedReadRoot::local(uri.into(), fs::File::open(&enrolled).unwrap()).unwrap();
        fs::rename(&enrolled, temp.path().join("retained")).unwrap();
        fs::create_dir(&enrolled).unwrap();
        fs::write(enrolled.join("part"), b"replacement").unwrap();
        let opts = S3Options::default();
        let (io, key) = root.open(&format!("{uri}/part"), &opts).unwrap();
        let retained = temp.path().join("retained/part");
        fs::remove_file(&retained).unwrap();
        symlink(enrolled.join("part"), &retained).unwrap();
        assert_eq!(io.get_range(&key, 0, 8).unwrap(), b"original");
        symlink(&enrolled, temp.path().join("retained/link")).unwrap();
        for object in [
            format!("{uri}/part"),
            format!("{uri}/link/part"),
            format!("{uri}/../orders/part"),
            format!("{uri}-other/part"),
            "s3://warehouse/orders/part".into(),
        ] {
            assert!(
                matches!(root.open(&object, &opts), Err(StorageError::ReadDenied(_))),
                "{object}"
            );
        }
    }
}
