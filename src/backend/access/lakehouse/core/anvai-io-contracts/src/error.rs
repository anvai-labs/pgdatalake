/// Errors surfaced to the C glue; `NotFound` is distinct (doc 03 §5).
#[derive(Clone, Debug)]
pub enum StorageError {
    NotFound(String),
    ReadDenied(String),
    Http(String),
    Decode(String),
    Config(String),
    ReadInterrupted,
    /// REST catalog 409 CommitFailedException-equivalent: a concurrent
    /// writer won, or the object already exists. Distinct so callers react
    /// by TYPE, never by searching error strings for "409" (13-review #6).
    Conflict(String),
    CommitStateUnknown(String),
    /// Spec 15 §4.3.2: the table carries certified publications (a snapshot
    /// stamped by the bound transport on `main`); a legacy publish here would
    /// stop every certified read of the table at the last certified pin
    /// below it. A permanent refusal, never a transport failure.
    CertifiedTarget(String),
    /// The writer does not support what the table is: its format version or its
    /// partitioning. The table is sound and other engines may write it; a
    /// permanent refusal, never a transport failure or a wrong definition.
    /// So is a data file that a copy would change. The host maps a failed open
    /// to SQLSTATE 0A000 by the prefix `unsupported table: `, which must stay.
    UnsupportedTable(String),
    /// The provider refused a conditional read (HTTP 412): the object is not
    /// the one `If-Match` named. Distinct for the same reason as `Conflict`.
    Precondition(String),
    /// The tracked memory budget (memory plan M1) could not fund even the
    /// minimum validated read window. The host maps it to SQLSTATE 53400 by
    /// its message prefix, which must stay `lakehouse memory budget exhausted`.
    MemoryBudgetExhausted(String),
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::NotFound(m) => write!(f, "object not found: {m}"),
            StorageError::ReadDenied(m) => write!(f, "storage read denied: {m}"),
            StorageError::Http(m) => write!(f, "storage IO error: {m}"),
            StorageError::Decode(m) => write!(f, "storage decode error: {m}"),
            StorageError::Config(m) => write!(f, "storage config error: {m}"),
            StorageError::ReadInterrupted => write!(f, "storage read interrupted"),
            StorageError::MemoryBudgetExhausted(what) => {
                write!(f, "lakehouse memory budget exhausted: {what}")
            }
            StorageError::Conflict(m) => write!(f, "storage conflict: {m}"),
            StorageError::CommitStateUnknown(m) => write!(f, "catalog commit outcome unknown: {m}"),
            StorageError::CertifiedTarget(m) => {
                write!(f, "the table carries certified publications: {m}")
            }
            StorageError::UnsupportedTable(m) => write!(f, "unsupported table: {m}"),
            StorageError::Precondition(m) => write!(f, "storage precondition failed: {m}"),
        }
    }
}

impl std::error::Error for StorageError {}
