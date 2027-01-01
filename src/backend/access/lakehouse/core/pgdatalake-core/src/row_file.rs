//! Physical decoders for Iceberg row files. Manifests and Puffin vectors
//! have different roles and are admitted by the snapshot planner.

use crate::manifest::DataContent;
use crate::parquet::{DeleteText, ParquetRows, ScopedFields};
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

    /// Open a delete file. Its columns `text` are strings, also where the file
    /// does not say so.
    pub(crate) fn open_delete_rows(
        self,
        io: &StorageIo,
        key: &str,
        fields: Option<ScopedFields<'_>>,
        text: DeleteText<'_>,
    ) -> Result<ParquetRows, StorageError> {
        match self {
            Self::Parquet => ParquetRows::open_deletes(io, key, fields, text),
        }
    }
}
