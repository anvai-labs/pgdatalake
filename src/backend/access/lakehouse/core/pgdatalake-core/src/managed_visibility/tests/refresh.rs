//! Shadow maintenance of unfiltered two-integer-key summaries on managed
//! append cuts. No payloads, persistent state, planner hooks or admission.

use std::collections::BTreeMap;

use super::refresh_work::{assess, Alternative, Assessment, Prior};
use anvai_io_contracts::{
    run_input::SnapshotPin,
    scan_evidence::{EvidenceScope, ScanEvidenceV1},
};

use super::{
    IcebergType, ManagedAncestry, ManagedPinCandidate, ManagedReadScope, PinMembership,
    SealedPendingMember, VisibleSegment,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnWrites {
    Unknown,
    None,
    Present,
}

/// Statement inputs. The host must hold the cut, verify the published
/// data and delete inventory, and independently authorize this use.
/// Supply no verified scope when that proof is absent. Visibility in
/// the published scope covers the base. The ledger covers the overlay.
#[derive(Clone, Copy)]
pub struct Inputs<'a> {
    pub candidates: &'a [ManagedPinCandidate<'a>],
    pub visible: &'a [VisibleSegment],
    pub published: &'a ScanEvidenceV1,
    pub verified: Option<&'a EvidenceScope>,
    /// Exactly the selected overlay, sealed under the statement snapshot.
    pub overlay: &'a [SealedPendingMember],
    pub own_writes: OwnWrites,
}

/// Identity only. This does not establish that any summary was built.
#[derive(Debug)]
pub struct Identity {
    lineage: ManagedReadScope,
    published: EvidenceScope,
    pins: Vec<i64>,
    claims: BTreeMap<i64, Vec<i64>>,
    overlay: BTreeMap<i64, (i32, [u8; 32])>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum Decision {
    Abstain,
    Reuse,
    Partial { remove: Vec<i64>, load: Vec<i64> },
    Rebuild,
}

impl Identity {
    fn reconcile(&self, old: &Self, visible: &[VisibleSegment]) -> Option<()> {
        // Use only comparable append histories with the same enrolled anchor.
        // A later statement may observe an older catalog snapshot.
        let chain = if self.pins.ends_with(&old.pins) {
            &self.pins
        } else if old.pins.ends_with(&self.pins) {
            &old.pins
        } else {
            return None;
        };
        if old
            .overlay
            .iter()
            .any(|(id, seal)| self.overlay.get(id).is_some_and(|new| new != seal))
        {
            return None;
        }
        let mut combined = Vec::new();
        for &pin in chain {
            let members = match (self.claims.get(&pin), old.claims.get(&pin)) {
                (Some(a), Some(b)) if a != b => return None,
                (Some(ids), _) | (_, Some(ids)) => ids,
                (None, None) => continue,
            };
            combined.push(ManagedPinCandidate {
                scope: &self.lineage,
                pin,
                membership: PinMembership::Complete(members),
            });
        }
        // Reuse the selector's monotonicity check across both observations.
        // Never use an old claim to select the current statement's cut.
        super::select_compatible_pin(&self.lineage, &combined, visible).ok()?;
        Some(())
    }
}

impl ManagedAncestry<'_> {
    /// Re-select at each use. Pass a previous identity only for a complete,
    /// retained, decomposable summary with verified per-segment contributions.
    /// Profiles include the cost of proving that eligibility. None means
    /// insufficient or contradictory evidence, even for a rebuild comparison.
    #[must_use]
    pub(super) fn shadow_refresh(
        &self,
        input: Inputs<'_>,
        previous: Option<&Identity>,
        costs: &Assessment,
    ) -> Option<(Identity, Decision)> {
        let current = self.refresh_identity(input)?;
        let lineage = previous.filter(|old| old.lineage == current.lineage);
        if let Some(old) = lineage {
            current.reconcile(old, input.visible)?;
        }
        let prior = lineage.filter(|old| old.published == current.published);
        let eligibility = if let Some(old) = prior {
            if old.overlay == current.overlay {
                Prior::Identical
            } else {
                Prior::Changed
            }
        } else {
            Prior::Unavailable
        };
        let decision = match assess(eligibility, costs) {
            Alternative::Abstain => Decision::Abstain,
            Alternative::Reuse => Decision::Reuse,
            Alternative::Rebuild => Decision::Rebuild,
            Alternative::Partial => {
                let old = prior?;
                Decision::Partial {
                    remove: old
                        .overlay
                        .keys()
                        .filter(|id| !current.overlay.contains_key(id))
                        .copied()
                        .collect(),
                    load: current
                        .overlay
                        .keys()
                        .filter(|id| !old.overlay.contains_key(id))
                        .copied()
                        .collect(),
                }
            }
        };
        Some((current, decision))
    }

    fn refresh_identity(&self, input: Inputs<'_>) -> Option<Identity> {
        let published = input.verified?;
        input.published.complete(1, published)?;
        let base = &published.input;
        let [first, second] = base.field_ids.as_slice() else {
            return None;
        };
        if input.own_writes != OwnWrites::None
            || published.predicate.is_some()
            || base.table_uuid != self.scope.table_uuid
            || base.reference != self.scope.ref_name
            || first == second
            || input.visible.len() > 16_384
            || input.overlay.len() > input.visible.len()
        {
            return None;
        }
        // Bound the total even when many ancestors repeat the same IDs.
        let mut remaining = 16_384_usize;
        for candidate in input.candidates {
            if let PinMembership::Complete(ids) = candidate.membership {
                remaining = remaining.checked_sub(ids.len())?;
            }
        }
        let cut = self.select(input.candidates, input.visible).ok()?;
        if base.snapshot_id != SnapshotPin::Id(cut.pin)
            || cut.overlay_segment_ids.len() != input.overlay.len()
        {
            return None;
        }
        let mut current = self
            .metadata
            .schemas
            .iter()
            .filter(|s| s.schema_id == self.metadata.current_schema_id);
        let schema = current.next()?;
        if current.next().is_some()
            || schema.schema_id != i64::from(base.schema_id?)
            || self
                .metadata
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == cut.pin)?
                .schema_id
                != Some(schema.schema_id)
        {
            return None;
        }
        for id in [first, second] {
            let mut fields = schema.fields.iter().filter(|f| f.id == i64::from(*id));
            if !matches!(fields.next()?.r#type, IcebergType::Int | IcebergType::Long)
                || fields.next().is_some()
            {
                return None;
            }
        }
        let mut overlay = BTreeMap::new();
        for member in input.overlay {
            let seal = (member.row_count, member.payload_digest);
            if member.row_count <= 0 || overlay.insert(member.segment_id, seal).is_some() {
                return None;
            }
        }
        if !overlay.keys().eq(&cut.overlay_segment_ids) {
            return None;
        }
        // select() verified the chain, uniqueness and membership proofs.
        // A skipped pin can still contradict an earlier observation.
        let mut claims = BTreeMap::new();
        for candidate in input.candidates {
            if let PinMembership::Complete(ids) = candidate.membership {
                let mut sorted = ids.to_vec();
                sorted.sort_unstable();
                claims.insert(candidate.pin, sorted);
            }
        }
        Some(Identity {
            pins: self.pins().to_vec(),
            claims,
            lineage: self.scope.clone(),
            published: published.clone(),
            overlay,
        })
    }
}
