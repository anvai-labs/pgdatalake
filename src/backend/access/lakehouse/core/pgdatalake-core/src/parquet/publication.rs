//! Immutable standalone Parquet generations (06e). The host supplies a
//! trusted storage scope and generation. A pin proves content, never access.
use super::{
    DecodeBatchRows, DirectFilePin, DirectInventory, DirectLimits, DirectPart, DirectSetReader,
    RecordBatch, SchemaRef, StorageError,
};
use crate::catalog::digest::sha256;
use crate::storage::{BoundedReadErrors, ReadCancellation, StorageIo};
use uuid::Uuid;

#[cfg(feature = "host-integration")]
mod stage;
mod wire;
#[cfg(feature = "host-integration")]
pub use stage::{Prepared, StageGeneration};

const MAX_MANIFEST: usize = 4 << 20;

/// One immutable destination under a trusted host-selected store.
/// The prefix is a logical key, never an endpoint or a filesystem path.
pub struct Generation {
    prefix: String,
    id: Uuid,
}

impl Generation {
    pub fn new(prefix: &str, id: Uuid) -> Result<Self, StorageError> {
        if id.is_nil()
            || prefix.len() > 900
            || prefix.split('/').any(|piece| {
                piece.is_empty()
                    || !piece
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
        {
            return Err(StorageError::Config("invalid direct generation".into()));
        }
        Ok(Self {
            prefix: prefix.into(),
            id,
        })
    }

    #[must_use]
    pub fn manifest_key(&self) -> String {
        format!("{}/{}/manifest.json", self.prefix, self.id)
    }

    fn key(&self, index: usize) -> String {
        format!("{}/{}/part-{index:05}.parquet", self.prefix, self.id)
    }

    /// Authorize the generation and obtain its exact pin independently
    /// before opening. Never treat a listed or unpinned manifest as trusted.
    pub fn open<'a>(
        &self,
        io: &'a StorageIo,
        pin: DirectFilePin,
        limits: DirectLimits,
    ) -> Result<Dataset<'a>, StorageError> {
        if !(1..=MAX_MANIFEST as u64).contains(&pin.length) {
            return Err(StorageError::Config(
                "invalid direct manifest length".into(),
            ));
        }
        let bytes = io.get_bytes_bounded_with_errors(
            &self.manifest_key(),
            pin.length,
            std::time::Duration::from_secs(30),
            BoundedReadErrors::Provider,
        )?;
        if bytes.len() as u64 != pin.length || sha256(&bytes) != pin.sha256 {
            return Err(StorageError::Precondition("direct manifest changed".into()));
        }
        let (schema, inventory) = wire::decode(self, &bytes, limits)?;
        Ok(Dataset {
            io,
            schema,
            inventory,
        })
    }
}

/// An authenticated inventory attached to its original storage scope.
pub struct Dataset<'a> {
    io: &'a StorageIo,
    schema: SchemaRef,
    inventory: DirectInventory,
}

impl Dataset<'_> {
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[must_use]
    pub fn inventory(&self) -> &DirectInventory {
        &self.inventory
    }

    /// Recheck the current grant before every object, including a reopen.
    /// The host budgets one whole file plus retained output and decode state.
    pub fn scan<'a>(
        &'a self,
        projection: &'a [&'a str],
        rows: DecodeBatchRows,
        stop: ReadCancellation,
        mut authorize: impl FnMut(&DirectPart) -> Result<(), StorageError> + 'a,
    ) -> Result<impl Iterator<Item = Result<RecordBatch, StorageError>> + 'a, StorageError> {
        let token = stop.clone();
        DirectSetReader::open(
            &self.inventory,
            &self.schema,
            projection,
            rows,
            stop,
            move |part| {
                authorize(part)?;
                self.io
                    .get_parquet_bytes_exact(&part.object, part.pin.length, Some(&token))
            },
        )
    }
}
