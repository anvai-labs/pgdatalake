//! Read-only scan evidence for a trusted host. No wire parser or authority.
//!
//! Hosts construct records from admitted inputs. Matching identity is a
//! necessary check only. The caller must independently verify visibility,
//! eligibility, currency and whether past work applies to a future scan.

use crate::run_input::RunInput;

/// Equality includes ordered field IDs, table, pin, schema and witness.
/// The host must supply stable identities from the same domain on both
/// sides of a comparison. Never substitute a placeholder for missing scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EvidenceScope {
    pub input: RunInput,
    /// Digest of predicate evidence including bindings, or no restriction.
    pub predicate: Option<[u8; 32]>,
    /// Digest covering the admitted data and delete inventory.
    pub inventory: [u8; 32],
    /// Host identity for authorization and the complete visibility context.
    pub visibility: [u8; 32],
    /// Host identity for demand, route, policy, validation and cache state.
    pub conditions: [u8; 32],
}

/// Extent of evidence relative to the admitted input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Coverage {
    Partial,
    Complete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Origin {
    Manifest,
    Observation,
}

/// Inclusive bounds. Exact describes the stated scope only.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Measure {
    #[default]
    Absent,
    Exact(u64, Origin),
    Lower(u64, Origin),
    Upper(u64, Origin),
}

/// Evidence for one physical pass, independent of any executor loop count.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Pass {
    pub requests: Measure,
    pub fetched_bytes: Measure,
    pub decoded_rows: Measure,
}

/// Facts on the published input. Never includes an unreported host overlay.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ScanFacts {
    /// Visible rows after applicable deletes and predicates.
    pub rows: Measure,
    /// Data files in scope.
    pub files: Measure,
    /// Physical bytes of projected columns, independent of range requests.
    pub projected_bytes: Measure,
    pub first: Pass,
    pub repeat: Pass,
    /// Whether this reader offers point lookup. None means unknown.
    pub lookup: Option<bool>,
    /// Whether this reader can rewind. None means unknown.
    pub rewindable: Option<bool>,
}

impl ScanFacts {
    /// The host supplies verified counts over the same data files.
    /// Filtering and deletes can only reduce the published row count.
    #[must_use]
    pub fn from_inventory(physical_rows: u64, data_files: u64) -> Self {
        Self {
            rows: Measure::Upper(physical_rows, Origin::Manifest),
            files: Measure::Exact(data_files, Origin::Manifest),
            ..Self::default()
        }
    }
}

/// Version negotiation for this Rust record only. Independent of read settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Capability {
    pub version: u32,
}

impl Capability {
    #[must_use]
    pub fn supports(self, revision: u32) -> bool {
        revision == self.version
    }
}

/// Immutable once assembled. No validation of the host's measurements.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanEvidenceV1 {
    scope: EvidenceScope,
    coverage: Coverage,
    facts: ScanFacts,
}

impl ScanEvidenceV1 {
    #[must_use]
    pub const fn capabilities() -> Capability {
        Capability { version: 1 }
    }

    /// Require a resolved run input, including a schema and metadata witness.
    #[must_use]
    pub fn new(scope: EvidenceScope, coverage: Coverage, facts: ScanFacts) -> Option<Self> {
        scope.input.resolved().then_some(Self {
            scope,
            coverage,
            facts,
        })
    }

    #[must_use]
    pub fn scope(&self) -> &EvidenceScope {
        &self.scope
    }

    #[must_use]
    pub fn coverage(&self) -> Coverage {
        self.coverage
    }

    /// Diagnostic access, including partial observations.
    #[must_use]
    pub fn observed(&self) -> &ScanFacts {
        &self.facts
    }

    /// A full-scope match does not promote individual bounds to exact values.
    #[must_use]
    pub fn complete(&self, revision: u32, expected: &EvidenceScope) -> Option<&ScanFacts> {
        (Self::capabilities().supports(revision)
            && self.coverage == Coverage::Complete
            && &self.scope == expected)
            .then_some(&self.facts)
    }
}
