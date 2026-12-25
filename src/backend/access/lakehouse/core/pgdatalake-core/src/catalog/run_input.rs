//! Module 01d wire identities for published reads. A host supplies the trusted
//! assignment and obtains a new grant before opening any selected input. The
//! records and their rules live in the contracts crate; digests and signatures
//! are computed here.

mod release;
pub use anvai_io_contracts::run_input::{
    MetadataIdentity, ReleaseManifest, ReleaseMember, ResolutionSource, RunInput, RunInputError,
    Selection, SnapshotPin,
};
pub use release::ReleasePin;

use super::digest::{hex_digest, sha256};
use anvai_io_contracts::run_input::{RecordWire, RequestWire};
use serde::Serialize;
use std::collections::BTreeMap;

/// Original host assignment with a digest over its exact input bytes.
#[derive(Debug)]
pub struct RunRequest {
    wire: RequestWire,
    digest: String,
}

impl RunRequest {
    pub fn decode(raw: &[u8]) -> Result<Self, RunInputError> {
        Ok(Self {
            wire: RequestWire::decode(raw)?,
            digest: hex_digest(sha256(raw)),
        })
    }
    #[must_use]
    pub fn intent_sha256(&self) -> &str {
        &self.digest
    }
    #[must_use]
    pub fn selection(&self) -> &Selection {
        self.wire.selection()
    }
    #[must_use]
    pub fn inputs(&self) -> &BTreeMap<String, RunInput> {
        self.wire.inputs()
    }
}

/// Serializable resolved identities. Independent grant, publication and release
/// membership checks belong to the enrolled authority before use.
#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct RunRecord(RecordWire);

impl RunRecord {
    /// Check every requested alias against one immutable publisher revision.
    /// The caller authenticates the manifest and grants access separately.
    pub fn verify_release(&self, manifest: &ReleaseManifest) -> Result<(), RunInputError> {
        self.0.verify_release(manifest)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, RunInputError> {
        RecordWire::decode(raw).map(Self)
    }
    #[must_use]
    pub fn inputs(&self) -> &BTreeMap<String, RunInput> {
        self.0.inputs()
    }
    #[must_use]
    pub fn selection(&self) -> &Selection {
        self.0.selection()
    }

    /// Compare a candidate or recovered record with independent supervisor inputs.
    pub fn verify_assignment(
        &self,
        request: &RunRequest,
        installation: &str,
        run_id: &str,
    ) -> Result<(), RunInputError> {
        self.0
            .verify_assignment(&request.wire, &request.digest, installation, run_id)
    }
}
