//! Certify append ancestry from one scoped Iceberg metadata observation.

use std::collections::HashMap;

use crate::catalog::metadata::{FormatVersion, TableMetadata};
use crate::catalog::publication::scoped_manifest_location;
use uuid::Uuid;

use super::{
    select_compatible_pin, ManagedPinCandidate, ManagedReadCut, ManagedReadError, ManagedReadScope,
    PinMembership, VisibleSegment,
};

pub(super) const MAX_MANAGED_SNAPSHOTS: usize = 4096;
pub(super) const MAX_MANAGED_ANCESTRY_PINS: usize = 512;

/// The caller gets the route identity from the independently approved
/// enrollment used to load this metadata. Catalog-supplied config and
/// snapshot summaries cannot supply authority or local incarnation.
#[derive(Debug, Clone, Copy)]
pub struct ManagedCatalogObservation<'a> {
    pub authority_id: Uuid,
    pub incarnation_id: Uuid,
    pub ref_name: &'a str,
    pub metadata: &'a TableMetadata,
}

/// The current branch head and its retained parents, through the enrolled pin.
/// This validates metadata ancestry. Ledger membership and payload lifetimes
/// require independent evidence before a scan can produce rows.
#[derive(Debug)]
pub struct ManagedAncestry<'a> {
    pub(super) scope: &'a ManagedReadScope,
    pub(super) metadata: &'a TableMetadata,
    pins: Vec<i64>,
}

impl<'a> ManagedAncestry<'a> {
    /// Certify append ancestry for v2, or just the enrolled main head for v3.
    /// The positive anchor is an operator-enrolled, retained snapshot.
    ///
    /// Callers must bound the catalog response before decoding it and
    /// protect the retained pins for the duration of a subsequent scan.
    ///
    /// # Errors
    ///
    /// Returns `ManagedReadError::ScopeMismatch` when the observation is of
    /// another authority, incarnation, ref, table or storage root than `scope`.
    /// Returns `ManagedReadError::InvalidProof` when `scope` is not a valid
    /// `main` scope, when `anchor` is not positive, when `main` is not a branch
    /// at the current snapshot (for v3, at `anchor`), or when a snapshot on the
    /// way has a bad or repeated ID, a sequence number that does not fall, a
    /// manifest list outside the storage root, or an operation other than
    /// append above the anchor. Returns `ManagedReadError::AncestryUnavailable`
    /// when `main` or a snapshot of the chain is absent or the chain ends
    /// before `anchor`, and `ManagedReadError::AncestryLimitExceeded` when the
    /// metadata holds more snapshots, or the chain more pins, than the managed
    /// limits.
    pub fn certify(
        scope: &'a ManagedReadScope,
        anchor: i64,
        observation: ManagedCatalogObservation<'a>,
    ) -> Result<Self, ManagedReadError> {
        let metadata = observation.metadata;
        if !scope.is_valid() || scope.ref_name != "main" || anchor <= 0 {
            return Err(ManagedReadError::InvalidProof);
        }
        if observation.authority_id != scope.authority_id
            || observation.incarnation_id != scope.incarnation_id
            || observation.ref_name != scope.ref_name
            || metadata.table_uuid != scope.table_uuid
            || metadata.location.trim_end_matches('/') != scope.storage_root.trim_end_matches('/')
        {
            return Err(ManagedReadError::ScopeMismatch);
        }
        let main = metadata
            .refs
            .get(&scope.ref_name)
            .ok_or(ManagedReadError::AncestryUnavailable)?;
        let head_in_profile = match metadata.format_version {
            FormatVersion::V2 => true,
            FormatVersion::V3 => main.snapshot_id == anchor,
        };
        if main.kind != "branch"
            || main.snapshot_id <= 0
            || metadata.current_snapshot_id != Some(main.snapshot_id)
            || !head_in_profile
        {
            return Err(ManagedReadError::InvalidProof);
        }

        if metadata.snapshots.len() > MAX_MANAGED_SNAPSHOTS {
            return Err(ManagedReadError::AncestryLimitExceeded);
        }
        let mut by_id = HashMap::with_capacity(metadata.snapshots.len());
        for snapshot in &metadata.snapshots {
            if snapshot.snapshot_id <= 0 || by_id.insert(snapshot.snapshot_id, snapshot).is_some() {
                return Err(ManagedReadError::InvalidProof);
            }
        }

        let mut pins = Vec::new();
        let mut pin = main.snapshot_id;
        let mut child_sequence = None;
        loop {
            if pins.len() == MAX_MANAGED_ANCESTRY_PINS {
                return Err(ManagedReadError::AncestryLimitExceeded);
            }
            let snapshot = by_id
                .get(&pin)
                .ok_or(ManagedReadError::AncestryUnavailable)?;
            let sequence = snapshot
                .sequence_number
                .filter(|&sequence| sequence >= 0)
                .ok_or(ManagedReadError::InvalidProof)?;
            if child_sequence.is_some_and(|child| sequence >= child)
                || snapshot
                    .parent_snapshot_id
                    .is_some_and(|id| id <= 0 || id == pin)
                || !scoped_manifest_location(&scope.storage_root, &snapshot.manifest_list)
                || (pin != anchor
                    && snapshot.summary.get("operation").map(String::as_str) != Some("append"))
            {
                return Err(ManagedReadError::InvalidProof);
            }

            pins.push(pin);
            if pin == anchor {
                return Ok(Self {
                    scope,
                    metadata,
                    pins,
                });
            }
            pin = snapshot
                .parent_snapshot_id
                .ok_or(ManagedReadError::AncestryUnavailable)?;
            child_sequence = Some(sequence);
        }
    }

    /// Exact pins in parent-link order, newest first.
    #[must_use]
    pub fn pins(&self) -> &[i64] {
        &self.pins
    }

    /// Apply independently qualified membership to an ordered subset of the
    /// certified chain. Unlisted pins carry no usable membership evidence.
    ///
    /// # Errors
    ///
    /// Returns `ManagedReadError::NoCompatiblePin` when a v3 table has a
    /// visible local segment or a candidate other than the anchor with empty
    /// complete membership, or when no candidate is compatible with `visible`.
    /// Returns `ManagedReadError::ScopeMismatch` when a candidate is of another
    /// scope, and `ManagedReadError::InvalidProof` when the candidates are not
    /// an ordered subset of the certified pins or the segments or memberships
    /// are malformed.
    pub fn select(
        &self,
        candidates: &[ManagedPinCandidate<'_>],
        visible: &[VisibleSegment],
    ) -> Result<ManagedReadCut, ManagedReadError> {
        // The v3 anchor predates managed capture. Only its base rows have a
        // proof, and a visible local segment cannot be silently dropped.
        if self.metadata.format_version == FormatVersion::V3
            && (!visible.is_empty()
                || !matches!(
                    candidates,
                    [ManagedPinCandidate {
                        membership: PinMembership::Complete([]),
                        ..
                    }]
                ))
        {
            return Err(ManagedReadError::NoCompatiblePin);
        }
        let mut pins = self.pins.iter();
        for candidate in candidates {
            if candidate.scope != self.scope {
                return Err(ManagedReadError::ScopeMismatch);
            }
            if !pins.any(|&pin| pin == candidate.pin) {
                return Err(ManagedReadError::InvalidProof);
            }
        }
        select_compatible_pin(self.scope, candidates, visible)
    }
}
