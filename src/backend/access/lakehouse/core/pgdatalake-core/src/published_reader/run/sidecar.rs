//! Canonical v1 persistence of a recorded S3 map. No I/O or authority here.
use super::{S3DataValidatorLimits, S3DataValidators, VisibleReadError};
use crate::catalog::digest::sha256;
use std::collections::BTreeMap;

const PREFIX: &[u8] = b"anvai-lake-io/s3-data-validators/v1\0";
// Seven text lengths, generation, UUID, snapshot, schema and file count.
const FIXED: usize = PREFIX.len() + 7 * 8 + 8 + 16 + 8 + 4 + 8;

impl S3DataValidatorLimits {
    /// Maximum v1 wire length, saturating at `usize::MAX`. Bound acquisition
    /// separately and reject longer sources, including a valid prefix with
    /// a suffix. Never preallocate this policy ceiling unconditionally.
    #[must_use]
    pub fn max_sidecar_bytes(self) -> usize {
        FIXED
            .saturating_add(self.max_files.saturating_mul(16))
            .saturating_add(self.max_string_bytes)
    }
}

fn invalid() -> VisibleReadError {
    VisibleReadError::BindingChanged("invalid or changed S3 validator sidecar".into())
}

fn allocation_failed() -> VisibleReadError {
    VisibleReadError::Unavailable("cannot allocate S3 validator evidence".into())
}

impl S3DataValidators {
    /// Encode an already trusted publication. Commit the returned SHA-256
    /// independently with the winning assignment and its enrollment after
    /// persisting the bytes. This codec does not attest the publisher.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when the validators exceed
    /// `limits`, and `VisibleReadError::Unavailable` when the buffer cannot be
    /// allocated.
    pub fn encode_sidecar(
        &self,
        limits: S3DataValidatorLimits,
    ) -> Result<(Vec<u8>, [u8; 32]), VisibleReadError> {
        limits.check_map(self)?;
        let size = S3DataValidatorLimits {
            max_files: self.files.len(),
            max_string_bytes: self.strings().map(String::len).sum(),
        }
        .max_sidecar_bytes();
        let mut out = Vec::new();
        out.try_reserve_exact(size)
            .map_err(|_| allocation_failed())?;
        out.extend_from_slice(PREFIX);
        for text in self.identity() {
            write_text(&mut out, text);
        }
        out.extend_from_slice(&self.generation.to_be_bytes());
        out.extend_from_slice(self.table_uuid.as_bytes());
        out.extend_from_slice(&self.snapshot_id.to_be_bytes());
        out.extend_from_slice(&self.schema_id.to_be_bytes());
        out.extend_from_slice(&(self.files.len() as u64).to_be_bytes());
        for (uri, tag) in &self.files {
            write_text(&mut out, uri);
            write_text(&mut out, tag);
        }
        let digest = sha256(&out);
        Ok((out, digest))
    }

    /// Check a bounded v1 sidecar against the independently authenticated
    /// winning digest. Always require evidence again at open, where grant,
    /// publication, tag and inventory checks belong. Never downgrade on error.
    ///
    /// # Errors
    ///
    /// Returns `VisibleReadError::Unsupported` when `bytes` or the file count
    /// exceed `limits`. Returns `VisibleReadError::BindingChanged` when the
    /// SHA-256 of `bytes` is not `trusted_sha256`, or when they are not a v1
    /// sidecar: a wrong prefix, a truncated or oversized field, file URIs that
    /// do not strictly ascend, or trailing bytes.
    pub fn recover_sidecar(
        bytes: &[u8],
        trusted_sha256: [u8; 32],
        limits: S3DataValidatorLimits,
    ) -> Result<Self, VisibleReadError> {
        if bytes.len() > limits.max_sidecar_bytes() {
            return Err(VisibleReadError::Unsupported(
                "S3 validator sidecar exceeds limits".into(),
            ));
        }
        if sha256(bytes) != trusted_sha256 {
            return Err(invalid());
        }
        let mut input = Decoder {
            rest: bytes.strip_prefix(PREFIX).ok_or_else(invalid)?,
            remaining: limits.max_string_bytes,
        };
        let mut proof = Self {
            installation: input.text()?,
            authority: input.text()?,
            profile: input.text()?,
            binding_id: input.text()?,
            storage_endpoint: input.text()?,
            signing_region: input.text()?,
            manifest_list_sha256: input.text()?,
            generation: i64::from_be_bytes(input.fixed()?),
            table_uuid: uuid::Uuid::from_bytes(input.fixed()?),
            snapshot_id: i64::from_be_bytes(input.fixed()?),
            schema_id: i32::from_be_bytes(input.fixed()?),
            files: BTreeMap::new(),
        };
        let count = input.length()?;
        limits.check_files(count)?;
        for _ in 0..count {
            let uri = input.text()?;
            if proof
                .files
                .last_key_value()
                .is_some_and(|(last, _)| last >= &uri)
            {
                return Err(invalid());
            }
            proof.files.insert(uri, input.text()?);
        }
        if !input.rest.is_empty() {
            return Err(invalid());
        }
        Ok(proof)
    }
}

fn write_text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u64).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

struct Decoder<'a> {
    rest: &'a [u8],
    remaining: usize,
}

impl Decoder<'_> {
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], VisibleReadError> {
        let (field, rest) = self.rest.split_first_chunk().ok_or_else(invalid)?;
        self.rest = rest;
        Ok(*field)
    }

    fn length(&mut self) -> Result<usize, VisibleReadError> {
        usize::try_from(u64::from_be_bytes(self.fixed()?)).map_err(|_| invalid())
    }

    fn text(&mut self) -> Result<String, VisibleReadError> {
        let len = self.length()?;
        let (bytes, rest) = self.rest.split_at_checked(len).ok_or_else(invalid)?;
        if len > self.remaining {
            return Err(super::string_limit());
        }
        let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
        let mut owned = String::new();
        owned
            .try_reserve_exact(len)
            .map_err(|_| allocation_failed())?;
        self.remaining = self
            .remaining
            .checked_sub(owned.capacity())
            .ok_or_else(super::string_limit)?;
        owned.push_str(text);
        self.rest = rest;
        Ok(owned)
    }
}
