//! Select the published snapshot and local overlay for one managed append read.

use std::collections::{BTreeMap, BTreeSet};

use anvai_io_contracts::predicate::{
    bind, IntegerCondition, IntegerPredicate, IntegerSet, ScanPredicate,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::catalog::metadata::{FormatVersion, IcebergType, Schema, TableMetadata};

mod ancestry;
pub(crate) mod pending;

pub use ancestry::{ManagedAncestry, ManagedCatalogObservation};
pub use pending::{PendingHeadAttempt, SealedPendingMember};

/// Partition layouts qualified for reading an exact v3 anchor with empty membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ManagedV3PartitionLayout {
    SingleUnpartitioned,
    IdentityHistory,
}

impl ManagedV3PartitionLayout {
    /// Classify the partition declarations after the host has certified a stable schema.
    /// This grants no visibility. Manifest decoding checks each selected file's partition tuple.
    #[must_use]
    pub(crate) fn for_enrollment(metadata: &TableMetadata, enrolled: i32) -> Option<Self> {
        if metadata.format_version != FormatVersion::V3
            || enrolled < 0
            || metadata.default_partition_spec_id != Some(enrolled)
        {
            return None;
        }
        if matches!(metadata.partition_specs.as_slice(), [spec] if spec.spec_id == enrolled && spec.fields.is_empty())
        {
            return Some(Self::SingleUnpartitioned);
        }
        let schema = metadata.current_schema()?;
        let fields: BTreeSet<_> = schema.fields.iter().map(|field| field.id).collect();
        let mut specs = BTreeSet::new();
        let mut sources_by_field = BTreeMap::new();
        for spec in &metadata.partition_specs {
            if spec.spec_id < 0 || !specs.insert(spec.spec_id) {
                return None;
            }
            let mut names = BTreeSet::new();
            let mut sources = BTreeSet::new();
            for field in &spec.fields {
                if field.transform != "identity"
                    || !fields.contains(&field.source_id)
                    || field.field_id <= 0
                    || field.name.is_empty()
                    || !names.insert(&field.name)
                    || !sources.insert(field.source_id)
                    || sources_by_field
                        .insert(field.field_id, field.source_id)
                        .is_some_and(|source| source != field.source_id)
                {
                    return None;
                }
            }
        }
        specs.contains(&enrolled).then_some(Self::IdentityHistory)
    }
}

/// Bind a host's integer range hint to the certified schema. A missing field,
/// type mismatch or unknown encoding falls back to the full published scan.
/// Only file and row-group coverage may change. The host evaluates the SQL qual.
pub(crate) fn bind_integer_pruning(schema: &Schema, hint: &str) -> Option<ScanPredicate> {
    let json: serde_json::Value = serde_json::from_str(hint).ok()?;
    let clauses = json.get("and")?.as_array()?;
    if clauses.is_empty() || clauses.len() > 64 {
        return None;
    }
    let fields: BTreeMap<_, _> = schema.fields.iter().map(|f| (f.name.as_str(), f)).collect();
    let mut predicates = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let field = fields.get(clause.get("field")?.as_str()?)?;
        if clause.get("and").is_some()
            || !clause.get("op")?.is_string()
            || !matches!(
                (clause.get("type")?.as_str()?, &field.r#type),
                ("int", IcebergType::Int) | ("long", IcebergType::Long)
            )
        {
            return None;
        }
        let test = match clause.get("op")?.as_str()? {
            "in" => IntegerCondition::In(IntegerSet::from_json(clause.get("value")?)?),
            _ => IntegerCondition::Compare(
                serde_json::from_value(clause.get("op")?.clone()).ok()?,
                clause.get("value")?.as_i64()?,
            ),
        };
        predicates.push(IntegerPredicate {
            field_id: field.id,
            test,
        });
    }
    bind(schema, &predicates)
}

/// The enrolled remote ref and local capture lineage. A lineage spans
/// capture binding generations while its incarnation and remote scope agree.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ManagedReadScope {
    pub authority_id: Uuid,
    pub table_uuid: Uuid,
    pub incarnation_id: Uuid,
    pub ref_name: String,
    pub storage_root: String,
}

impl ManagedReadScope {
    fn is_valid(&self) -> bool {
        !self.authority_id.is_nil()
            && !self.table_uuid.is_nil()
            && !self.incarnation_id.is_nil()
            && !self.ref_name.is_empty()
            && !self.storage_root.is_empty()
    }
}

/// Catalog and ledger evidence for one candidate on the certified ancestry.
/// A complete set includes members from all retained capture generations,
/// including PostgreSQL transactions invisible to the reader.
#[derive(Debug, Clone, Copy)]
pub enum PinMembership<'a> {
    Complete(&'a [i64]),
    Unknown,
    Expired,
}

#[derive(Debug, Clone, Copy)]
pub struct ManagedPinCandidate<'a> {
    pub scope: &'a ManagedReadScope,
    pub pin: i64,
    pub membership: PinMembership<'a>,
}

/// A segment visible to the statement's PostgreSQL snapshot. Keep visible
/// IDs even when their payload was reclaimed, so an older pin cannot omit them.
#[derive(Debug, Clone, Copy)]
pub struct VisibleSegment {
    pub segment_id: i64,
    pub payload_retained: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ManagedReadCut {
    pub pin: i64,
    pub overlay_segment_ids: Vec<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ManagedReadError {
    ScopeMismatch,
    InvalidProof,
    AncestryUnavailable,
    AncestryLimitExceeded,
    NoCompatiblePin,
}

#[cfg(test)]
thread_local! { static MEMBER_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Check exact segment identities and monotone append membership in a chain
/// already certified by `ManagedAncestry`. The caller holds the chosen pin
/// and local payloads through execution and accounts for own commands.
pub(crate) fn select_compatible_pin(
    scope: &ManagedReadScope,
    candidates: &[ManagedPinCandidate<'_>],
    visible: &[VisibleSegment],
) -> Result<ManagedReadCut, ManagedReadError> {
    if !scope.is_valid() {
        return Err(ManagedReadError::InvalidProof);
    }

    let mut visible_ids = BTreeSet::new();
    let mut missing_payloads = BTreeSet::new();
    for segment in visible {
        if segment.segment_id <= 0 || !visible_ids.insert(segment.segment_id) {
            return Err(ManagedReadError::InvalidProof);
        }
        if !segment.payload_retained {
            missing_payloads.insert(segment.segment_id);
        }
    }

    let mut seen_pins = BTreeSet::new();
    let mut previous: Option<&[i64]> = None;
    let mut included = BTreeSet::new();
    // A cut is usable when all its members are visible and it covers
    // every visible segment whose local payload has gone away.
    let mut invisible = 0;
    let mut uncovered = missing_payloads.len();
    let mut selected = None;
    for candidate in candidates {
        if candidate.scope != scope {
            return Err(ManagedReadError::ScopeMismatch);
        }
        if candidate.pin <= 0 || !seen_pins.insert(candidate.pin) {
            return Err(ManagedReadError::InvalidProof);
        }
        let PinMembership::Complete(members) = candidate.membership else {
            continue;
        };
        if let Some(newer) = previous.filter(|newer| {
            members.is_empty()
                || (newer.as_ptr() == members.as_ptr() && members.len() <= newer.len())
        }) {
            // Certified prefixes borrow the same immutable array. Every
            // retained ID was checked at the newer pin. Undo the suffix.
            for id in &newer[members.len()..] {
                #[cfg(test)]
                MEMBER_VISITS.update(|n| n + 1);
                included.remove(id);
                invisible -= usize::from(!visible_ids.contains(id));
                uncovered += usize::from(missing_payloads.contains(id));
            }
        } else {
            // Independent claims (including a proved pending head) may
            // reorder IDs. Validate each one even after selecting a cut.
            let mut current = BTreeSet::new();
            invisible = 0;
            uncovered = missing_payloads.len();
            for &id in members {
                #[cfg(test)]
                MEMBER_VISITS.update(|n| n + 1);
                if id <= 0 || !current.insert(id) || (previous.is_some() && !included.contains(&id))
                {
                    return Err(ManagedReadError::InvalidProof);
                }
                invisible += usize::from(!visible_ids.contains(&id));
                uncovered -= usize::from(missing_payloads.contains(&id));
            }
            included = current;
        }
        if selected.is_none() && invisible == 0 && uncovered == 0 {
            selected = Some(ManagedReadCut {
                pin: candidate.pin,
                overlay_segment_ids: visible_ids.difference(&included).copied().collect(),
            });
        }
        previous = Some(members);
    }

    selected.ok_or(ManagedReadError::NoCompatiblePin)
}

#[cfg(test)]
mod tests;
