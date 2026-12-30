//! Host-only creation and exact reconciliation. No implicit retries.
use super::{
    sha256, wire, DirectFilePin, DirectLimits, Generation, RecordBatch, SchemaRef, StorageError,
    StorageIo, MAX_MANIFEST,
};
use anvai_io_writer::{emit_parquet_spools, WritePolicy};
use std::io::Write;

/// Creates a generation. A trait and not a method of [`Generation`], because
/// embedded readers open generations without a writer (06h).
pub trait StageGeneration {
    /// Use a fresh generation and an authorized create-only destination.
    /// All parts remain provisional until commit. On failure abandon them.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Config` when the schema has a type or field
    /// metadata the manifest cannot carry, or when the writer refuses the
    /// schema, a batch or the limits. Returns the storage error unchanged when
    /// a part cannot be created, an object already at its key included.
    fn stage<'a>(
        &self,
        io: &'a StorageIo,
        schema: SchemaRef,
        policy: WritePolicy,
        input: impl IntoIterator<Item = Result<RecordBatch, String>>,
        limits: DirectLimits,
    ) -> Result<Prepared<'a>, StorageError>;
}

impl StageGeneration for Generation {
    fn stage<'a>(
        &self,
        io: &'a StorageIo,
        schema: SchemaRef,
        policy: WritePolicy,
        input: impl IntoIterator<Item = Result<RecordBatch, String>>,
        limits: DirectLimits,
    ) -> Result<Prepared<'a>, StorageError> {
        let mut manifest = wire::Manifest::new(self, &schema)?;
        // Even the shortest v1 digest array takes 65 JSON bytes. Bound
        // provisional inventory growth even with a very loose host limit.
        let limits = DirectLimits {
            max_files: limits.max_files.min(MAX_MANIFEST / 65),
            ..limits
        };
        let mut failure = None;
        let inventory = emit_parquet_spools(schema, policy, input, limits, |i, file| {
            let key = self.key(i);
            let digest = io.put_file_new_digest(&key, file.spool).map_err(|e| {
                failure = Some(e);
                "direct upload failed".to_owned()
            })?;
            Ok((key, digest))
        })
        .map_err(|message| failure.unwrap_or(StorageError::Config(message)))?;
        let bytes = manifest.finish(&inventory)?;
        Ok(Prepared {
            io,
            key: self.manifest_key(),
            bytes,
        })
    }
}

/// Journal the destination and pin before committing. If the process is
/// lost, reopen that same generation and pin to establish success.
pub struct Prepared<'a> {
    io: &'a StorageIo,
    key: String,
    bytes: Vec<u8>,
}
impl Prepared<'_> {
    #[must_use]
    pub fn pin(&self) -> DirectFilePin {
        DirectFilePin {
            length: self.bytes.len() as u64,
            sha256: sha256(&self.bytes),
        }
    }

    /// Only a confirmed create or exact replay is success. After an unknown
    /// outcome retain this attempt. Do not restart under a new identity.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Http` when the local spool file cannot be
    /// written. When the create fails, returns `StorageError::Conflict` if
    /// another manifest is at the key and `StorageError::CommitStateUnknown` if
    /// the key cannot be read back.
    pub fn commit(&self) -> Result<(), StorageError> {
        let mut file = tempfile::tempfile().map_err(|e| StorageError::Http(e.to_string()))?;
        file.write_all(&self.bytes)
            .map_err(|e| StorageError::Http(e.to_string()))?;
        if self.io.put_file_new(&self.key, file).is_ok() {
            return Ok(());
        }
        match self.io.get_bytes_bounded(
            &self.key,
            MAX_MANIFEST as u64,
            std::time::Duration::from_secs(30),
        ) {
            Ok(bytes) if bytes == self.bytes => Ok(()),
            Ok(_) => Err(StorageError::Conflict(
                "different direct manifest already exists".into(),
            )),
            Err(_) => Err(StorageError::CommitStateUnknown(
                "unconfirmed direct manifest".into(),
            )),
        }
    }
}
