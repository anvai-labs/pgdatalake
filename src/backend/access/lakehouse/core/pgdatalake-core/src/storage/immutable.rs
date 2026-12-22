//! Create a data object from a closed encoder's private spool. This operation
//! never updates a catalog or takes ownership of objects after a failed PUT.
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use object_store::{
    aws::{AwsAuthorizer, AwsCredentialProvider},
    client::{HttpRequest, HttpRequestBody},
    local::LocalFileSystem,
    path::Path,
};
use reqwest_s3::header::{HeaderValue, CONTENT_LENGTH, ETAG, IF_NONE_MATCH};
use reqwest_s3::{Body, Client, Method, StatusCode, Url};
use ring::digest::{Context, Digest, SHA256};

use super::{StorageError, StorageIo};

const CHUNK_BYTES: u64 = 64 * 1024;
const PUT_DEADLINE: Duration = Duration::from_secs(300);

pub(super) enum FileSink {
    Local(LocalFileSystem),
    S3(S3Sink),
}

pub(super) struct S3Sink {
    credentials: AwsCredentialProvider,
    bucket_endpoint: String,
    region: String,
}

impl FileSink {
    // Same path-style addressing and defaults as AmazonS3Builder at open.
    pub(super) fn s3(
        credentials: AwsCredentialProvider,
        bucket: &str,
        opts: &super::S3Options,
    ) -> Self {
        let region = opts.region.as_deref().unwrap_or("us-east-1");
        let endpoint = opts
            .endpoint
            .clone()
            .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        Self::S3(S3Sink {
            credentials,
            bucket_endpoint: format!("{}/{bucket}", endpoint.trim_end_matches('/')),
            region: region.to_owned(),
        })
    }
}

impl StorageIo {
    /// The caller supplies an exclusively owned, complete regular file. The
    /// file position on entry is immaterial. Consume the handle on every exit.
    pub(crate) fn put_file_new(&self, key: &str, file: File) -> Result<(), StorageError> {
        self.put_file_new_digest(key, file).map(|_| ())
    }

    /// Return the digest of the exclusively owned upload on acknowledgment.
    pub(crate) fn put_file_new_digest(
        &self,
        key: &str,
        file: File,
    ) -> Result<[u8; 32], StorageError> {
        let path = Self::full_path(key);
        let chunks = FileChunks::new(file).map_err(|e| spool_error(&e))?;
        let digest = match self.file_sink.as_deref() {
            Some(FileSink::Local(local)) => put_local(local, &path, chunks, self.read_interrupt()),
            Some(FileSink::S3(store)) => {
                let mut chunks = chunks;
                let digest = chunks.digest(self.read_interrupt())?;
                self.read(put_s3(store, &path, chunks, digest))?;
                Ok(digest)
            }
            None => Err(StorageError::Config(
                "this storage handle cannot create files from a spool".into(),
            )),
        }?;
        let mut bytes = [0; 32];
        bytes.copy_from_slice(digest.as_ref());
        Ok(bytes)
    }
}

/// A request body is polled on demand. A short read must fail the request,
/// even if another handle truncated the file after metadata was sampled.
pub(super) struct FileChunks {
    file: File,
    remaining: u64,
}

impl FileChunks {
    // SigV4 binds the payload digest without retaining the payload itself.
    fn digest(&mut self, interrupt: Option<&super::ReadInterrupt>) -> Result<Digest, StorageError> {
        let mut hash = Context::new(&SHA256);
        let length = self.remaining;
        for chunk in &mut *self {
            if let Some(probe) = interrupt {
                probe.check()?;
            }
            hash.update(&chunk.map_err(|e| spool_error(&e))?);
        }
        self.file.rewind().map_err(|e| spool_error(&e))?;
        self.remaining = length;
        Ok(hash.finish())
    }

    pub(super) fn new(mut file: File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::other("expected a regular file"));
        }
        file.rewind()?;
        Ok(Self {
            file,
            remaining: metadata.len(),
        })
    }
}

impl Iterator for FileChunks {
    type Item = io::Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let length = self.remaining.min(CHUNK_BYTES);
        let mut chunk = vec![0; length as usize];
        if let Err(error) = self.file.read_exact(&mut chunk) {
            self.remaining = 0;
            return Some(Err(error));
        }
        self.remaining -= length;
        Some(Ok(chunk))
    }
}

fn spool_error(error: &io::Error) -> StorageError {
    StorageError::Http(format!("data file I/O failed: {error}"))
}

fn collision() -> StorageError {
    StorageError::Conflict("immutable object key already exists".into())
}

fn put_local(
    local: &LocalFileSystem,
    path: &Path,
    chunks: FileChunks,
    interrupt: Option<&super::ReadInterrupt>,
) -> Result<Digest, StorageError> {
    let mut digest = Context::new(&SHA256);
    let destination = local
        .path_to_filesystem(path)
        .map_err(super::provider_error)?;
    let parent = destination
        .parent()
        .ok_or_else(|| StorageError::Config("missing parent directory".into()))?;
    std::fs::create_dir_all(parent).map_err(|e| spool_error(&e))?;
    // The spool can be on a different filesystem. Install a fully written
    // sibling without replacing a name that won a concurrent create.
    let mut staged = tempfile::NamedTempFile::new_in(parent).map_err(|e| spool_error(&e))?;
    for chunk in chunks {
        if let Some(probe) = interrupt {
            probe.check()?;
        }
        let chunk = chunk.map_err(|e| spool_error(&e))?;
        digest.update(&chunk);
        staged.write_all(&chunk).map_err(|e| spool_error(&e))?;
    }
    if let Some(probe) = interrupt {
        probe.check()?;
    }
    staged.persist_noclobber(destination).map_err(|error| {
        if error.error.kind() == io::ErrorKind::AlreadyExists {
            collision()
        } else {
            spool_error(&error.error)
        }
    })?;
    Ok(digest.finish())
}

async fn put_s3(
    store: &S3Sink,
    path: &Path,
    chunks: FileChunks,
    digest: Digest,
) -> Result<(), StorageError> {
    // Preserve slash separators and escape every other reserved byte just as
    // the object_store S3 client does when it reads the same key.
    let encoded = urlencoding::encode(path.as_ref()).replace("%2F", "/");
    let invalid =
        || StorageError::Config("invalid immutable upload endpoint or signing scope".into());
    let url = Url::parse(&format!("{}/{encoded}", store.bucket_endpoint)).map_err(|_| invalid())?;
    if !(url.scheme() == "https"
        || (url.scheme() == "http" && super::s3_allow_http(Some(&store.bucket_endpoint))))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    let credentials = store
        .credentials
        .get_credential()
        .await
        .map_err(|_| invalid())?;
    // The authorizer assumes a well-formed credential scope in HTTP headers.
    if HeaderValue::from_str(&credentials.key_id).is_err()
        || HeaderValue::from_str(&store.region).is_err()
    {
        return Err(invalid());
    }
    let mut request = HttpRequest::new(HttpRequestBody::empty());
    *request.method_mut() = Method::PUT;
    *request.uri_mut() = url.as_str().parse().map_err(|_| invalid())?;
    request
        .headers_mut()
        .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
    AwsAuthorizer::new(&credentials, "s3", &store.region)
        .try_authorize(&mut request, Some(digest.as_ref()))
        .map_err(|_| StorageError::Http("could not sign immutable upload".into()))?;
    let client = Client::builder()
        .redirect(reqwest_s3::redirect::Policy::none())
        .no_proxy()
        .retry(reqwest_s3::retry::never())
        .timeout(PUT_DEADLINE)
        .build()
        .map_err(|_| StorageError::Config("could not open immutable upload client".into()))?;
    let length = chunks.remaining;
    // A peer can respond before it has consumed the request. In particular,
    // never accept an early success if the spool was not completely read.
    let complete = Arc::new(AtomicBool::new(length == 0));
    let sent = Arc::clone(&complete);
    let mut remaining = length;
    let body = Body::wrap_stream(futures_util::stream::iter(chunks.inspect(move |chunk| {
        if let Ok(bytes) = chunk {
            remaining -= bytes.len() as u64;
            if remaining == 0 {
                sent.store(true, Ordering::Release);
            }
        }
    })));
    // Provider response bodies and request URLs stay out of diagnostics.
    let response = client
        .put(url)
        .headers(request.into_parts().0.headers)
        .header(CONTENT_LENGTH, length)
        .body(body)
        .send()
        .await
        .map_err(|_| StorageError::Http("immutable data file PUT failed".into()))?;
    match response.status() {
        StatusCode::OK
            if complete.load(Ordering::Acquire)
                && response
                    .headers()
                    .get(ETAG)
                    .is_some_and(|etag| !etag.is_empty()) =>
        {
            Ok(())
        }
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED => {
            Err(collision())
        }
        status => Err(StorageError::Http(format!(
            "unconfirmed immutable data file PUT (HTTP {})",
            status.as_u16()
        ))),
    }
}
