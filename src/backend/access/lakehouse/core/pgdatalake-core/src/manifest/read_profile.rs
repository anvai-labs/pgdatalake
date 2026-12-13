//! Snapshot-level policy for the Avro metadata tree. File headers identify
//! individual writers, including manifests carried forward across upgrades.

use super::{
    parse_manifest_impl, parse_manifest_list_impl, FormatVersion, ManifestEntry, ManifestListEntry,
    ManifestScope, PartitionSpec, StorageError,
};

pub(crate) struct ManifestReadProfile {
    table_version: FormatVersion,
    scoped: bool,
    replacement: bool,
}

impl ManifestReadProfile {
    pub(crate) fn new(table_version: FormatVersion, scoped: bool) -> Self {
        Self {
            table_version,
            scoped,
            replacement: false,
        }
    }

    pub(crate) fn replacement(table_version: FormatVersion) -> Self {
        Self {
            table_version,
            scoped: false,
            replacement: true,
        }
    }

    pub(crate) fn list(&self, bytes: &[u8]) -> Result<Vec<ManifestListEntry>, StorageError> {
        parse_manifest_list_impl(
            bytes,
            Some(self.table_version),
            self.scoped && self.table_version == FormatVersion::V3,
            self.replacement,
        )
    }

    pub(crate) fn entries(
        &self,
        bytes: &[u8],
        list_entry: &ManifestListEntry,
        partition_spec: &PartitionSpec,
    ) -> Result<(Vec<ManifestEntry>, bool), StorageError> {
        let scope = self.scoped.then_some(ManifestScope {
            list_entry,
            partition_spec,
        });
        let (entries, bound_by_id) = parse_manifest_impl(
            bytes,
            Some(self.table_version),
            scope,
            Some(list_entry.added_snapshot_id),
            self.replacement.then_some(list_entry),
        )?;
        // Legacy scans consume partition names directly.
        Ok((entries, !self.scoped || bound_by_id))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AvroManifestVersion {
    Unspecified,
    V1,
    V2,
    V3,
}

impl AvroManifestVersion {
    pub(super) fn read(
        header: Option<&[u8]>,
        table: Option<FormatVersion>,
    ) -> Result<Self, StorageError> {
        match header {
            None => Ok(Self::Unspecified),
            Some(b"1") => Ok(Self::V1),
            Some(b"2") => Ok(Self::V2),
            Some(b"3") if table != Some(FormatVersion::V2) => Ok(Self::V3),
            _ => Err(StorageError::Decode(
                "unsupported Iceberg manifest format-version for this reader".into(),
            )),
        }
    }
}
