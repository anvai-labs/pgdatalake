//! Physical decoders for Iceberg row files. Manifests and Puffin vectors
//! have different roles and are admitted by the snapshot planner.

use crate::manifest::DataContent;
use crate::parquet::{ParquetRows, ScopedFields};
use crate::storage::{StorageError, StorageIo};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowFileReader {
    Parquet,
}

impl RowFileReader {
    /// Only the manifest declaration selects a reader. Avoid copying arbitrary
    /// manifest text into errors returned to SQL or an embedded host.
    pub(crate) fn resolve(declared: &str, role: DataContent) -> Result<Self, String> {
        // Add a codec only for the roles whose field and ordinal contracts
        // its decoder can deliver. Reading data does not qualify deletes.
        match role {
            DataContent::Data | DataContent::PositionDeletes | DataContent::EqualityDeletes
                if declared.eq_ignore_ascii_case("parquet") =>
            {
                return Ok(Self::Parquet)
            }
            _ => (),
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
        any_type: bool,
    ) -> Result<ParquetRows, StorageError> {
        match self {
            Self::Parquet => ParquetRows::open_eager_with_field_ids(io, key, fields, any_type),
        }
    }

    /// Open a position-delete file, whose column `path` the format defines as
    /// a string. That holds also where the file does not mark it as one.
    pub(crate) fn open_position_deletes(
        self,
        io: &StorageIo,
        key: &str,
        fields: Option<ScopedFields<'_>>,
        path: &str,
    ) -> Result<ParquetRows, StorageError> {
        match self {
            Self::Parquet => ParquetRows::open_eager_with_text(io, key, fields, path),
        }
    }
}
