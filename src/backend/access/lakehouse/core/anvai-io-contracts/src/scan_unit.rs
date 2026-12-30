//! `ScanUnit` v1: one partition of a scan, minted only by the host that
//! authorized the statement (specs/lakehouse/modules/06h-lake-io-frame.md,
//! `ScanUnit` v1). This crate has no clock, digest or key. The host computes
//! the tag and every digest, and its Authority port owns expiry and grants.
//!
//! An executor checks in this order, before it requests any object:
//! [`SealedScanUnit::open`], the host's Authority port for epoch, expiry and
//! grant, [`ScanUnit::check_evidence`], then the plan, and
//! [`ScanUnit::check_inventory`].

mod inventory;
mod refusal;
mod wire;

pub use inventory::{write_inventory, InventoryDelete, InventoryFile};
pub use refusal::ScanUnitRefusal;

use crate::run_input::{nonblank, MetadataIdentity, RunInput, SnapshotPin};
use std::collections::BTreeSet;
use uuid::Uuid;

/// The only version this crate mints and reads.
pub const SCAN_UNIT_VERSION: u32 = 1;
/// The bound of a signed release manifest, which is as open-ended.
pub const MAX_UNIT_BYTES: usize = 1 << 20;
/// Room for a key ID beside the largest signature in common use, ML-DSA-87
/// with 4627 bytes.
pub const MAX_TAG_BYTES: usize = 8192;

const LABEL: &[u8] = b"anvai-lake-io/scan-unit/v1\0";

/// What a unit says, before any rule was checked. A host fills this in to mint
/// one. It has no `Deserialize`, because received claims must not be readable
/// before their tag was judged.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScanUnitClaims {
    /// The enrollment that may execute the unit.
    pub audience: String,
    /// Statement or job ID.
    pub statement: String,
    /// Attempt of that statement.
    pub epoch: u64,
    /// Stable partition ID within the statement.
    pub partition: u64,
    /// The resolved input. Its field IDs are the projection in output order.
    pub input: RunInput,
    /// SHA-256 of the exact predicate evidence bytes, which travel beside the
    /// unit.
    pub predicate: Option<[u8; 32]>,
    /// SHA-256 of what [`write_inventory`] writes.
    pub inventory: [u8; 32],
    /// Number of data tasks in that inventory.
    pub tasks: u64,
    pub max_files: u64,
    pub target_file_bytes: u64,
    /// First task of the half-open interval.
    pub start: u64,
    /// The task after the last one.
    pub end: u64,
    /// Unix milliseconds on the host's clock. An executor never compares it.
    pub expires_at_ms: u64,
}

/// A unit that passed every rule of the record.
///
/// Only [`ScanUnit::new`] and [`SealedScanUnit::open`] build one:
///
/// ```compile_fail
/// let around_the_rules = anvai_io_contracts::scan_unit::ScanUnit;
/// ```
#[derive(Debug)]
pub struct ScanUnit(ScanUnitClaims);

/// The two values that travel, the JSON bytes and their tag. The claims stay
/// out of reach until [`SealedScanUnit::open`] has judged the tag.
pub struct SealedScanUnit {
    json: Vec<u8>,
    tag: Vec<u8>,
}

/// The inventory an executor trusts: one exported by the same host, or one it
/// derived from the unit's input and the checked evidence.
#[derive(Clone, Copy, Debug)]
pub struct TrustedInventory<'a> {
    pub table_uuid: Uuid,
    pub snapshot_id: i64,
    pub schema_id: i32,
    pub metadata_identity: &'a MetadataIdentity,
    /// SHA-256 of what [`write_inventory`] writes.
    pub sha256: [u8; 32],
    pub tasks: u64,
}

/// Minting and judging both build the message here, so they cannot differ.
fn message(json: &[u8]) -> Vec<u8> {
    [LABEL, json].concat()
}

impl SealedScanUnit {
    /// Take the two values as received. This checks their sizes only, so that
    /// a host never hashes an unbounded message.
    pub fn new(json: Vec<u8>, tag: Vec<u8>) -> Result<Self, ScanUnitRefusal> {
        if json.len() > MAX_UNIT_BYTES {
            return Err(ScanUnitRefusal::InvalidUnit);
        }
        if tag.is_empty() || tag.len() > MAX_TAG_BYTES {
            return Err(ScanUnitRefusal::InvalidTag);
        }
        Ok(Self { json, tag })
    }

    #[must_use]
    pub fn json(&self) -> &[u8] {
        &self.json
    }

    #[must_use]
    pub fn tag(&self) -> &[u8] {
        &self.tag
    }

    /// Steps 1 and 2. `accept` is the host's Authority port. It gets the
    /// message that the tag covers, and the tag, and compares in constant
    /// time. Nothing else is read before it agrees. `audience` is the
    /// enrollment of this executor.
    pub fn open(
        &self,
        audience: &str,
        accept: impl FnOnce(&[u8], &[u8]) -> Result<(), ScanUnitRefusal>,
    ) -> Result<ScanUnit, ScanUnitRefusal> {
        accept(&message(&self.json), &self.tag)?;
        let unit = ScanUnit::new(wire::decode(&self.json)?)?;
        if unit.0.audience != audience {
            return Err(ScanUnitRefusal::WrongAudience);
        }
        Ok(unit)
    }
}

impl ScanUnit {
    /// Check the claims of a new unit. Reading one applies the same rules.
    pub fn new(claims: ScanUnitClaims) -> Result<Self, ScanUnitRefusal> {
        let good = nonblank(&claims.audience)
            && nonblank(&claims.statement)
            && claims.max_files > 0
            && claims.start < claims.end
            && claims.end <= claims.tasks
            && claims.input.resolved()
            // An empty table has no task, so it has no unit.
            && matches!(claims.input.snapshot_id, SnapshotPin::Id(_));
        good.then_some(Self(claims))
            .ok_or(ScanUnitRefusal::InvalidUnit)
    }

    #[must_use]
    pub fn claims(&self) -> &ScanUnitClaims {
        &self.0
    }

    /// Write the unit and let the host tag it. `sign` gets the message that
    /// the tag must cover. Check the whole set with [`check_coverage`] first.
    pub fn seal(
        &self,
        sign: impl FnOnce(&[u8]) -> Result<Vec<u8>, ScanUnitRefusal>,
    ) -> Result<SealedScanUnit, ScanUnitRefusal> {
        let json = wire::encode(&self.0)?;
        let tag = sign(&message(&json))?;
        SealedScanUnit::new(json, tag)
    }

    /// Step 4. `received` is the SHA-256 of the evidence bytes that came with
    /// the unit, or `None` if none came.
    pub fn check_evidence(&self, received: Option<[u8; 32]>) -> Result<(), ScanUnitRefusal> {
        if self.0.predicate == received {
            Ok(())
        } else {
            Err(ScanUnitRefusal::EvidenceMismatch)
        }
    }

    /// Steps 5 and 6. Supply the planner's tile ends from task zero,
    /// including the effects of the byte target and unknown file sizes.
    /// Check progress and the file cap only through this unit's end.
    /// A valid prefix alone cannot establish how the tiles were planned.
    pub fn check_inventory(
        &self,
        trusted: &TrustedInventory<'_>,
        tile_ends: impl IntoIterator<Item = u64>,
    ) -> Result<(), ScanUnitRefusal> {
        let Self(claims) = self;
        let input = &claims.input;
        if input.table_uuid != trusted.table_uuid {
            return Err(ScanUnitRefusal::ChangedBinding);
        }
        if input.snapshot_id != SnapshotPin::Id(trusted.snapshot_id)
            || input.schema_id != Some(trusted.schema_id)
            || input.metadata_identity.as_ref() != Some(trusted.metadata_identity)
        {
            return Err(ScanUnitRefusal::PinMismatch);
        }
        if claims.inventory != trusted.sha256 || claims.tasks != trusted.tasks {
            return Err(ScanUnitRefusal::InventoryMismatch);
        }
        let mut previous = 0;
        for end in tile_ends {
            if end <= previous || end - previous > claims.max_files {
                break;
            }
            // Once a tile straddles the start, no later end can repair it.
            if previous < claims.start && claims.start < end {
                break;
            }
            if end == claims.end {
                return Ok(());
            }
            if end > claims.end {
                break;
            }
            previous = end;
        }
        Err(ScanUnitRefusal::MisalignedInterval)
    }
}

/// Before dispatch, the minting host proves that `units` cover each of the
/// `tasks` it planned exactly once, and that they describe one scan. Audience
/// and expiry may differ. An empty inventory has no units. This sees one scan:
/// a host whose statement has several keeps partition IDs distinct across them.
pub fn check_coverage(tasks: u64, units: &[ScanUnit]) -> Result<(), ScanUnitRefusal> {
    if let Some(ScanUnit(first)) = units.first() {
        if !units.iter().all(|ScanUnit(unit)| same_scan(first, unit)) {
            return Err(ScanUnitRefusal::MixedUnits);
        }
        if first.tasks != tasks {
            return Err(ScanUnitRefusal::InventoryMismatch);
        }
    }
    let mut partitions = BTreeSet::new();
    let mut intervals = Vec::with_capacity(units.len());
    for ScanUnit(unit) in units {
        if !partitions.insert(unit.partition) {
            return Err(ScanUnitRefusal::DuplicatePartition);
        }
        intervals.push((unit.start, unit.end));
    }
    intervals.sort_unstable();
    let mut covered = 0;
    for (start, end) in intervals {
        if start < covered {
            return Err(ScanUnitRefusal::CoverageOverlap);
        }
        if start > covered {
            return Err(ScanUnitRefusal::CoverageGap);
        }
        covered = end;
    }
    if covered < tasks {
        return Err(ScanUnitRefusal::CoverageGap);
    }
    Ok(())
}

fn same_scan(a: &ScanUnitClaims, b: &ScanUnitClaims) -> bool {
    a.statement == b.statement
        && a.epoch == b.epoch
        && a.input == b.input
        && a.predicate == b.predicate
        && a.inventory == b.inventory
        && a.tasks == b.tasks
        && a.max_files == b.max_files
        && a.target_file_bytes == b.target_file_bytes
}
