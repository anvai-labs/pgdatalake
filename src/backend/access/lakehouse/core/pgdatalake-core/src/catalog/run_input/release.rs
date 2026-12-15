//! Offline admission of one independently pinned publisher revision.
use super::{
    canonical_uuid, decode, named_objects, nonblank, sha256, valid_witness, MetadataIdentity,
    ReleaseManifest, ReleaseMember, RunInputError, RunRecord, RunRequest, Selection, SnapshotPin,
};
use ring::signature::{UnparsedPublicKey, ED25519};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;
use uuid::Uuid;

const DOMAIN: &[u8] = b"anvai-lake-io/release/v1\0";
const MAX_BYTES: usize = 1 << 20;

/// Enroll a validated public key and approved digest independently of the
/// untrusted publisher response. The operator owns freshness and revocation.
#[derive(Clone, Copy)]
pub struct ReleasePin<'a> {
    pub publisher: &'a str,
    pub name: &'a str,
    pub revision: &'a str,
    pub public_key: [u8; 32],
    pub manifest_sha256: [u8; 32],
}

impl ReleasePin<'_> {
    /// Check the original intent before host resolution. No mutable latest.
    pub fn check_request(&self, request: &[u8]) -> Result<(), RunInputError> {
        self.request(request).map(drop)
    }

    fn request(&self, raw: &[u8]) -> Result<RunRequest, RunInputError> {
        bounded(raw)?;
        let request = RunRequest::decode(raw)?;
        match request.selection() {
            Selection::Release {
                publisher,
                name,
                revision: Some(revision),
            } if publisher == self.publisher && name == self.name && revision == self.revision => {
                Ok(request)
            }
            _ => Err(RunInputError::ReleaseMismatch),
        }
    }

    /// Verify the entire candidate before committing it or using a restored
    /// assignment. Supply the trusted host key and exact original request.
    /// This grants no access and does not authenticate object validators.
    pub fn verify(
        &self,
        installation: &str,
        run_id: &str,
        request: &[u8],
        record: &[u8],
        manifest: &[u8],
        signature: &[u8],
    ) -> Result<(), RunInputError> {
        bounded(record)?;
        bounded(manifest)?;
        let request = self.request(request)?;
        if signature.len() != 64 || sha256(manifest) != self.manifest_sha256 {
            return Err(RunInputError::ReleaseMismatch);
        }
        let message = [DOMAIN, manifest].concat();
        UnparsedPublicKey::new(&ED25519, self.public_key)
            .verify(&message, signature)
            .map_err(|_| RunInputError::ReleaseMismatch)?;
        let wire: Manifest = decode(manifest)?;
        let record = RunRecord::decode(record)?;
        record.verify_assignment(&request, installation, run_id)?;
        record.verify_release(&wire.validate()?)
    }
}

fn bounded(raw: &[u8]) -> Result<(), RunInputError> {
    if raw.len() > MAX_BYTES {
        return Err(RunInputError::InvalidWire);
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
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

impl Manifest {
    fn validate(self) -> Result<ReleaseManifest, RunInputError> {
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
