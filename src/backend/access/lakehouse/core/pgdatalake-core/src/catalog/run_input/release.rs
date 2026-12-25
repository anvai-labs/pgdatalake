//! Offline admission of one independently pinned publisher revision.
use super::{sha256, RunInputError, RunRecord, RunRequest, Selection};
use anvai_io_contracts::run_input::ReleaseWire;
use ring::signature::{UnparsedPublicKey, ED25519};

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
        let wire = ReleaseWire::decode(manifest)?;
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
