//! The host maps some of these texts to an SQL state, so they are contract.
use anvai_io_contracts::StorageError;

#[test]
fn every_error_keeps_its_text() {
    let m = || "what".to_owned();
    for (error, text) in [
        (StorageError::NotFound(m()), "object not found: what"),
        (StorageError::ReadDenied(m()), "storage read denied: what"),
        (StorageError::Http(m()), "storage IO error: what"),
        (StorageError::Decode(m()), "storage decode error: what"),
        (StorageError::Config(m()), "storage config error: what"),
        (StorageError::ReadInterrupted, "storage read interrupted"),
        (StorageError::Conflict(m()), "storage conflict: what"),
        (
            StorageError::CommitStateUnknown(m()),
            "catalog commit outcome unknown: what",
        ),
        (
            StorageError::CertifiedTarget(m()),
            "the table carries certified publications: what",
        ),
        (
            StorageError::UnsupportedTable(m()),
            "unsupported table: what",
        ),
        (
            StorageError::Precondition(m()),
            "storage precondition failed: what",
        ),
        (
            StorageError::MemoryBudgetExhausted(m()),
            "lakehouse memory budget exhausted: what",
        ),
    ] {
        assert_eq!(error.to_string(), text);
        assert!(std::error::Error::source(&error).is_none());
    }
}
