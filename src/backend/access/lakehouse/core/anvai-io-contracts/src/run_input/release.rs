//! The manifest of one publisher revision, before and after its checks.
use super::{
    canonical_uuid, decode, named_objects, nonblank, valid_witness, MetadataIdentity,
    RunInputError, SnapshotPin,
};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Facts supplied by an independently authenticated publisher revision.
pub struct ReleaseManifest {
    pub publisher: String,
    pub name: String,
    pub revision: String,
    pub members: BTreeMap<String, ReleaseMember>,
}

pub struct ReleaseMember {
    pub authority: String,
    pub table_uuid: Uuid,
    pub reference: String,
    pub snapshot_id: Option<i64>,
    pub schema_id: i32,
    pub metadata_identity: MetadataIdentity,
}

/// The manifest as published. `decode` checks its shape and `validate` its
/// values, so a host can judge the record in between.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseWire {
    version: u32,
    kind: String,
    publisher: String,
    name: String,
    revision: String,
    #[serde(deserialize_with = "named_objects")]
    members: BTreeMap<String, Member>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Member {
    authority: String,
    #[serde(deserialize_with = "canonical_uuid")]
    table_uuid: Uuid,
    #[serde(rename = "ref")]
    reference: String,
    // Require the property even for the explicit null (empty snapshot) case.
    #[serde(deserialize_with = "snapshot")]
    snapshot_id: SnapshotPin,
    schema_id: i32,
    metadata_identity: MetadataIdentity,
}

fn snapshot<'de, D: Deserializer<'de>>(de: D) -> Result<SnapshotPin, D::Error> {
    SnapshotPin::deserialize(de)
}

impl ReleaseWire {
    pub fn decode(raw: &[u8]) -> Result<Self, RunInputError> {
        decode(raw)
    }

    pub fn validate(self) -> Result<ReleaseManifest, RunInputError> {
        if self.version != 1 {
            return Err(RunInputError::UnsupportedVersion);
        }
        if self.kind != "release" || self.members.is_empty() {
            return Err(RunInputError::InvalidWire);
        }
        let mut members = BTreeMap::new();
        for (alias, item) in self.members {
            if !nonblank(&alias)
                || !nonblank(&item.authority)
                || !nonblank(&item.reference)
                || item.schema_id < 0
                || !valid_witness(item.snapshot_id, Some(&item.metadata_identity))
            {
                return Err(RunInputError::InvalidWire);
            }
            let snapshot_id = match item.snapshot_id {
                SnapshotPin::Empty => None,
                SnapshotPin::Id(id) => Some(id),
                SnapshotPin::Unspecified => return Err(RunInputError::InvalidWire),
            };
            members.insert(
                alias,
                ReleaseMember {
                    authority: item.authority,
                    table_uuid: item.table_uuid,
                    reference: item.reference,
                    snapshot_id,
                    schema_id: item.schema_id,
                    metadata_identity: item.metadata_identity,
                },
            );
        }
        Ok(ReleaseManifest {
            publisher: self.publisher,
            name: self.name,
            revision: self.revision,
            members,
        })
    }
}
