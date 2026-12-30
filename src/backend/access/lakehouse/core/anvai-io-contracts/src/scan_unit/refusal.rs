//! Why a unit was refused. A code is part of the contract, so it never changes.
use std::fmt;

/// Every refusal of the F2 checks. Hosts and executors raise the ones that
/// need a key, a clock, a live grant or a schema. `denied`, `changed_binding`,
/// `pin_mismatch`, `unavailable` and `unsupported_contract` mean what they mean
/// for scoped reads (specs/lakehouse/modules/06b-scoped-read-handoff.md).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScanUnitRefusal {
    /// The host did not accept the tag, or its size is out of bounds.
    InvalidTag,
    /// The record is malformed or breaks one of its rules.
    InvalidUnit,
    UnsupportedContract,
    /// The unit was minted for another enrollment.
    WrongAudience,
    /// Raised by the Authority port: a newer attempt exists.
    StaleEpoch,
    /// Raised by the Authority port, on the host's clock.
    Expired,
    /// Raised by the Authority port: the grant is revoked or missing.
    Denied,
    /// The grant generation or the table behind the binding has changed.
    ChangedBinding,
    /// Raised by the Authority port when it cannot answer.
    Unavailable,
    EvidenceMismatch,
    /// Raised by the executor: a field ID or the evidence does not bind to
    /// the pinned schema.
    ProjectionMismatch,
    /// Snapshot, schema or metadata witness differ.
    PinMismatch,
    /// A size, offset or length is negative, or a list count does not
    /// fit a signed 64-bit integer or match the entries supplied.
    InvalidInventory,
    InventoryMismatch,
    MisalignedInterval,
    MixedUnits,
    DuplicatePartition,
    CoverageOverlap,
    CoverageGap,
}

impl ScanUnitRefusal {
    fn describe(self) -> (&'static str, &'static str) {
        match self {
            Self::InvalidTag => ("invalid_tag", "scan unit tag not accepted"),
            Self::InvalidUnit => ("invalid_unit", "invalid scan unit"),
            Self::UnsupportedContract => ("unsupported_contract", "unsupported scan unit version"),
            Self::WrongAudience => ("wrong_audience", "scan unit is for another enrollment"),
            Self::StaleEpoch => ("stale_epoch", "scan unit is from an earlier attempt"),
            Self::Expired => ("expired", "scan unit has expired"),
            Self::Denied => ("denied", "no live grant for the scan unit"),
            Self::ChangedBinding => ("changed_binding", "scan unit binding has changed"),
            Self::Unavailable => ("unavailable", "scan unit authority did not answer"),
            Self::EvidenceMismatch => (
                "evidence_mismatch",
                "predicate evidence differs from the scan unit",
            ),
            Self::ProjectionMismatch => (
                "projection_mismatch",
                "projection or evidence does not bind to the pinned schema",
            ),
            Self::PinMismatch => ("pin_mismatch", "scan unit pin differs from the inventory"),
            Self::InvalidInventory => ("invalid_inventory", "invalid scan inventory"),
            Self::InventoryMismatch => (
                "inventory_mismatch",
                "scan inventory differs from the scan unit",
            ),
            Self::MisalignedInterval => (
                "misaligned_interval",
                "scan unit interval is not on tile boundaries",
            ),
            Self::MixedUnits => ("mixed_units", "scan units describe different scans"),
            Self::DuplicatePartition => ("duplicate_partition", "scan units repeat a partition ID"),
            Self::CoverageOverlap => ("coverage_overlap", "scan units overlap"),
            Self::CoverageGap => ("coverage_gap", "scan units leave a gap"),
        }
    }

    /// The stable name, for logs, metrics and other languages.
    #[must_use]
    pub fn code(self) -> &'static str {
        self.describe().0
    }
}

/// Name the check and never a value.
impl fmt::Display for ScanUnitRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.describe().1)
    }
}

impl std::error::Error for ScanUnitRefusal {}
