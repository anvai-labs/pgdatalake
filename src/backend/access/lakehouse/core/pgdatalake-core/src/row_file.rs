//! Physical decoders for Iceberg row files. Manifests and Puffin vectors
//! have different roles and are admitted by the snapshot planner.

use crate::parquet::{ParquetRows, ScopedFields};
use crate::storage::{StorageError, StorageIo};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowFileReader {
    Parquet,
}

impl RowFileReader {
    /// Only the manifest declaration selects a reader. Avoid copying arbitrary
    /// manifest text into errors returned to SQL or an embedded host.
    pub(crate) fn resolve(declared: &str) -> Result<Self, String> {
        if declared.eq_ignore_ascii_case("parquet") {
            return Ok(Self::Parquet);
        }
        let label = ["AVRO", "ORC", "PUFFIN"]
            .into_iter()
            .find(|name| declared.eq_ignore_ascii_case(name))
            .unwrap_or("unrecognized declaration");
        Err(format!("unsupported Iceberg row file format ({label})"))
    }

    pub(crate) fn open_delete_rows(
        self,
        io: &StorageIo,
        key: &str,
        fields: Option<ScopedFields<'_>>,
    ) -> Result<ParquetRows, StorageError> {
        match self {
            Self::Parquet => ParquetRows::open_eager_with_field_ids(io, key, fields),
        }
    }
}
