//! Python binding for the shared offline publisher verifier.
use pgdatalake_core::catalog::run_input::ReleasePin as Pin;
use pyo3::{exceptions::PyValueError, prelude::*};

/// Trusted publisher scope, independently approved revision and digest.
/// Use raw bytes for the Ed25519 public key and SHA-256 manifest digest.
#[pyclass(frozen, module = "pgdatalake_embedded")]
pub(super) struct ReleasePin {
    publisher: String,
    name: String,
    revision: String,
    public_key: [u8; 32],
    manifest_sha256: [u8; 32],
}

impl ReleasePin {
    fn pin(&self) -> Pin<'_> {
        Pin {
            publisher: &self.publisher,
            name: &self.name,
            revision: &self.revision,
            public_key: self.public_key,
            manifest_sha256: self.manifest_sha256,
        }
    }
}

#[pymethods]
impl ReleasePin {
    #[new]
    fn new(
        publisher: String,
        name: String,
        revision: String,
        public_key: &[u8],
        manifest_sha256: &[u8],
    ) -> PyResult<Self> {
        Ok(Self {
            publisher,
            name,
            revision,
            public_key: public_key
                .try_into()
                .map_err(|_| PyValueError::new_err("expected a 32-byte publisher key"))?,
            manifest_sha256: manifest_sha256
                .try_into()
                .map_err(|_| PyValueError::new_err("expected a 32-byte manifest digest"))?,
        })
    }

    /// Check the original request bytes before contacting a resolver.
    fn check_request(&self, request: &[u8]) -> PyResult<()> {
        self.pin()
            .check_request(request)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Raise `ValueError` on an invalid assignment or proof. No I/O or grant.
    fn verify(
        &self,
        installation: &str,
        run_id: &str,
        request: &[u8],
        record: &[u8],
        manifest: &[u8],
        signature: &[u8],
    ) -> PyResult<()> {
        self.pin()
            .verify(installation, run_id, request, record, manifest, signature)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }
}
