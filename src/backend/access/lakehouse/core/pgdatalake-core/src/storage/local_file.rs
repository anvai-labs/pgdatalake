//! A read-only regular file opened beneath the host's directory capability.
use super::{StorageError, StorageIo};
use futures_util::{stream, stream::BoxStream, StreamExt};
use object_store::{
    path::Path, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use rustix::fs::{openat2, Mode, OFlags, ResolveFlags};
use std::{fmt, fs::File, os::fd::AsRawFd, path::PathBuf};

pub(crate) fn open(
    directory: &File,
    relative: &str,
) -> std::result::Result<(StorageIo, String), StorageError> {
    let fd = openat2(
        directory,
        relative,
        OFlags::PATH | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
    )
    .map_err(|error| match error {
        rustix::io::Errno::NOENT => StorageError::NotFound("local object is absent".into()),
        rustix::io::Errno::NOSYS => {
            StorageError::Config("local attachment requires Linux openat2".into())
        }
        _ => StorageError::ReadDenied("cannot open object beneath enrolled directory".into()),
    })?;
    let file = File::from(fd);
    let stat = file
        .metadata()
        .map_err(|e| StorageError::Http(e.to_string()))?;
    if !stat.is_file() {
        return Err(StorageError::ReadDenied(
            "local object must be a regular file".into(),
        ));
    }
    let meta = ObjectMeta {
        location: Path::from(relative),
        size: stat.len(),
        last_modified: stat
            .modified()
            .map_err(|e| StorageError::Http(e.to_string()))?
            .into(),
        e_tag: None,
        version: None,
    };
    let store = PinnedFile { file, meta };
    let scope = super::new_cache_scope("local-open")?;
    Ok((
        // A pinned local file keeps the old behaviour: no guard, so its
        // entries stay for eviction (the purge is for remote handles).
        StorageIo::from_store(Box::new(store), &scope, None, None),
        relative.into(),
    ))
}

#[derive(Debug)]
struct PinnedFile {
    file: File,
    meta: ObjectMeta,
}

impl fmt::Display for PinnedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("enrolled local file")
    }
}

fn unsupported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "enrolled file supports only reads".into(),
    }
}

fn io_error(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> object_store::Error {
    object_store::Error::Generic {
        store: "enrolled file",
        source: error.into(),
    }
}

#[async_trait::async_trait]
impl ObjectStore for PinnedFile {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if location != &self.meta.location || options.version.is_some() {
            return Err(unsupported());
        }
        options.check_preconditions(&self.meta)?;
        let range = match options.range {
            Some(r) => r.as_range(self.meta.size).map_err(io_error)?,
            None => 0..self.meta.size,
        };
        // The O_PATH descriptor pins the checked regular inode. Opening this
        // process-owned procfs reference gives each concurrent range its own
        // file offset. No original pathname is reopened.
        let path = PathBuf::from(format!("/proc/self/fd/{}", self.file.as_raw_fd()));
        let file = File::open(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::PermissionDenied {
                object_store::Error::PermissionDenied {
                    path: location.to_string(),
                    source: Box::new(e),
                }
            } else {
                io_error(e)
            }
        })?;
        Ok(GetResult {
            payload: GetResultPayload::File(file, path),
            range,
            meta: self.meta.clone(),
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::new(),
        })
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(unsupported())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(unsupported()) }).boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Err(unsupported()) }).boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(unsupported())
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported())
    }
}
