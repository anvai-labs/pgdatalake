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
    // Keep the label contiguous with the JSON for the host callback.
    message: Vec<u8>,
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

fn bounded_tag(tag: Vec<u8>) -> Result<Vec<u8>, ScanUnitRefusal> {
    if tag.is_empty() || tag.len() > MAX_TAG_BYTES {
        return Err(ScanUnitRefusal::InvalidTag);
    }
    // A short tag can arrive in a much larger host scratch buffer.
    if tag.capacity() > MAX_TAG_BYTES {
        return Ok(tag.as_slice().to_vec());
    }
    Ok(tag)
}

impl SealedScanUnit {
    /// Take the two values as received. This checks their sizes only, so that
    /// a host never hashes an unbounded message.
    ///
    /// # Errors
    ///
    /// Returns [`ScanUnitRefusal::InvalidUnit`] when `json` is longer than the
    /// unit limit, and [`ScanUnitRefusal::InvalidTag`] when `tag` is empty or
    /// longer than the tag limit.
    pub fn new(json: Vec<u8>, tag: Vec<u8>) -> Result<Self, ScanUnitRefusal> {
        if json.len() > MAX_UNIT_BYTES {
            return Err(ScanUnitRefusal::InvalidUnit);
        }
        let tag = bounded_tag(tag)?;
        // Reuse spare room for the prefix. If it cannot fit, copy once
        // into the final layout instead of reallocating and then shifting.
        let message = if (LABEL.len() + json.len()..=LABEL.len() + MAX_UNIT_BYTES)
            .contains(&json.capacity())
        {
            let mut message = json;
            message.splice(..0, LABEL.iter().copied());
            message
        } else {
            [LABEL, &json].concat()
        };
        Ok(Self { message, tag })
    }

    #[must_use]
    pub fn json(&self) -> &[u8] {
        &self.message[LABEL.len()..]
    }

    #[must_use]
    pub fn tag(&self) -> &[u8] {
        &self.tag
    }

    /// Steps 1 and 2. `accept` is the host's Authority port. It gets the
    /// message that the tag covers, and the tag, and compares in constant
    /// time. Nothing else is read before it agrees. `audience` is the
    /// enrollment of this executor.
    ///
    /// # Errors
    ///
    /// Returns the refusal of `accept` unchanged. After it agrees, returns
    /// [`ScanUnitRefusal::InvalidUnit`] when the record is malformed or breaks
    /// a rule of [`ScanUnit::new`], [`ScanUnitRefusal::UnsupportedContract`]
    /// when its version is not this one, and [`ScanUnitRefusal::WrongAudience`]
    /// when it was minted for another enrollment.
    pub fn open(
        &self,
        audience: &str,
        accept: impl FnOnce(&[u8], &[u8]) -> Result<(), ScanUnitRefusal>,
    ) -> Result<ScanUnit, ScanUnitRefusal> {
        accept(&self.message, &self.tag)?;
        let unit = ScanUnit::new(wire::decode(self.json())?)?;
        if unit.0.audience != audience {
            return Err(ScanUnitRefusal::WrongAudience);
        }
        Ok(unit)
    }
}

impl ScanUnit {
    /// Check the claims of a new unit. Reading one applies the same rules.
    ///
    /// # Errors
    ///
    /// Returns [`ScanUnitRefusal::InvalidUnit`] when the audience or statement
    /// is blank, when `max_files` is zero, when the interval is empty or ends
    /// past `tasks`, or when the input is not resolved to a snapshot ID.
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
    ///
    /// # Errors
    ///
    /// Returns [`ScanUnitRefusal::InvalidUnit`] when the unit cannot be written
    /// within the unit limit, the refusal of `sign` unchanged, and
    /// [`ScanUnitRefusal::InvalidTag`] when the tag it gives is empty or longer
    /// than the tag limit.
    pub fn seal(
        &self,
        sign: impl FnOnce(&[u8]) -> Result<Vec<u8>, ScanUnitRefusal>,
    ) -> Result<SealedScanUnit, ScanUnitRefusal> {
        let message = wire::encode_message(&self.0)?;
        let tag = bounded_tag(sign(&message)?)?;
        Ok(SealedScanUnit { message, tag })
    }

    /// Step 4. `received` is the SHA-256 of the evidence bytes that came with
    /// the unit, or `None` if none came.
    ///
    /// # Errors
    ///
    /// Returns [`ScanUnitRefusal::EvidenceMismatch`] when `received` differs
    /// from the digest in the unit, including when only one of the two is
    /// present.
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
    ///
    /// # Errors
    ///
    /// Returns [`ScanUnitRefusal::ChangedBinding`] when the table differs,
    /// [`ScanUnitRefusal::PinMismatch`] when the snapshot, schema or metadata
    /// identity differs, and [`ScanUnitRefusal::InventoryMismatch`] when the
    /// inventory digest or task count differs. Returns
    /// [`ScanUnitRefusal::MisalignedInterval`] when the tile ends do not rise
    /// in steps of at most `max_files`, when a tile straddles this unit's
    /// start, or when none ends exactly at this unit's end.
    pub fn check_inventory(
        &self,
        trusted: &TrustedInventory<'_>,
        tile_ends: impl IntoIterator<Item = u64>,
    ) -> Result<(), ScanUnitRefusal> {
        self.check_binding(trusted)?;
        self.check_tiles_from(0, &mut tile_ends.into_iter())
    }

    fn check_binding(&self, trusted: &TrustedInventory<'_>) -> Result<(), ScanUnitRefusal> {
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
        Ok(())
    }

    fn check_tiles_from(
        &self,
        mut previous: u64,
        tile_ends: &mut impl Iterator<Item = u64>,
    ) -> Result<(), ScanUnitRefusal> {
        let Self(claims) = self;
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
///
/// # Errors
///
/// Returns [`ScanUnitRefusal::MixedUnits`] when the units describe different
/// scans, [`ScanUnitRefusal::InventoryMismatch`] when their task count is not
/// `tasks`, [`ScanUnitRefusal::DuplicatePartition`] when two share a partition
/// ID, [`ScanUnitRefusal::CoverageOverlap`] when two intervals overlap, and
/// [`ScanUnitRefusal::CoverageGap`] when a task up to `tasks` is in none.
pub fn check_coverage(tasks: u64, units: &[ScanUnit]) -> Result<(), ScanUnitRefusal> {
    check_dispatch(tasks, units).map(drop)
}

/// Check a whole dispatch against the trusted inventory and the planner's
/// complete tile ends. Supply the same limits as the units, including the
/// byte target. This checks the cuts in one pass without reordering dispatch.
/// Like [`check_coverage`], it sees only one scan. No authority check is implied.
///
/// # Errors
///
/// Returns every refusal of [`check_coverage`] for `trusted.tasks`. Returns
/// [`ScanUnitRefusal::ChangedBinding`], [`ScanUnitRefusal::PinMismatch`] or
/// [`ScanUnitRefusal::InventoryMismatch`] when the units do not bind to
/// `trusted`, and [`ScanUnitRefusal::MisalignedInterval`] when a unit does not
/// end on a planned tile end, a tile is wider than `max_files`, or tile ends
/// are left over after the last unit.
pub fn check_tiled_coverage(
    trusted: &TrustedInventory<'_>,
    units: &[ScanUnit],
    tile_ends: impl IntoIterator<Item = u64>,
) -> Result<(), ScanUnitRefusal> {
    let ordered = check_dispatch(trusted.tasks, units)?;
    // All units have the same binding, digest, task count and limits.
    if let Some(first) = units.first() {
        first.check_binding(trusted)?;
    }
    let mut ends = tile_ends.into_iter();
    for unit in task_order(units, &ordered) {
        // Coverage makes this start zero or the preceding checked end.
        unit.check_tiles_from(unit.0.start, &mut ends)?;
    }
    if ends.next().is_some() {
        return Err(ScanUnitRefusal::MisalignedInterval);
    }
    Ok(())
}

// Empty scratch means the dispatch is already in task order.
fn task_order<'a>(
    units: &'a [ScanUnit],
    sorted: &'a [&'a ScanUnit],
) -> impl Iterator<Item = &'a ScanUnit> {
    let direct = if sorted.is_empty() { units } else { &[] };
    direct.iter().chain(sorted.iter().copied())
}

fn check_dispatch(tasks: u64, units: &[ScanUnit]) -> Result<Vec<&ScanUnit>, ScanUnitRefusal> {
    let mut direct = true;
    if let Some((ScanUnit(first), rest)) = units.split_first() {
        let mut previous = first;
        for ScanUnit(unit) in rest {
            if !same_scan(first, unit) {
                return Err(ScanUnitRefusal::MixedUnits);
            }
            // Strictly increasing partition IDs prove uniqueness even with gaps.
            direct &= previous.partition < unit.partition && previous.start < unit.start;
            previous = unit;
        }
        if first.tasks != tasks {
            return Err(ScanUnitRefusal::InventoryMismatch);
        }
    }
    let ordered = if direct {
        Vec::new()
    } else {
        // Reuse one vector of references for both sorts.
        let mut ordered: Vec<_> = units.iter().collect();
        ordered.sort_unstable_by_key(|unit| unit.0.partition);
        if ordered
            .windows(2)
            .any(|w| w[0].claims().partition == w[1].claims().partition)
        {
            return Err(ScanUnitRefusal::DuplicatePartition);
        }
        ordered.sort_unstable_by_key(|unit| (unit.0.start, unit.0.end));
        ordered
    };
    let mut covered = 0;
    for ScanUnit(unit) in task_order(units, &ordered) {
        if unit.start < covered {
            return Err(ScanUnitRefusal::CoverageOverlap);
        }
        if unit.start > covered {
            return Err(ScanUnitRefusal::CoverageGap);
        }
        covered = unit.end;
    }
    if covered < tasks {
        return Err(ScanUnitRefusal::CoverageGap);
    }
    Ok(ordered)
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

#[test]
fn small_tags_do_not_retain_oversized_backing() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures/scan-unit-v1.json")).unwrap();
    let json = fixture["unit"].as_str().unwrap().as_bytes();
    let unit = ScanUnit::new(wire::decode(json).unwrap()).unwrap();
    for capacity in [MAX_TAG_BYTES, MAX_TAG_BYTES + 1] {
        for mint in [false, true] {
            let mut tag = Vec::with_capacity(capacity);
            tag.extend_from_slice(&[0, 255]);
            let original = tag.as_ptr();
            let sealed = if mint {
                unit.seal(|_| Ok(tag)).unwrap()
            } else {
                SealedScanUnit::new(json.to_vec(), tag).unwrap()
            };
            assert!(sealed.tag.capacity() <= MAX_TAG_BYTES, "mint={mint}");
            if capacity == MAX_TAG_BYTES {
                assert_eq!(sealed.tag.as_ptr(), original);
            }
            sealed
                .open(&unit.claims().audience, |_, bytes| {
                    assert_eq!(bytes, [0, 255]);
                    Ok(())
                })
                .unwrap();
        }
    }
}

#[test]
fn ordered_dispatch_needs_no_sort_scratch() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures/scan-unit-v1.json")).unwrap();
    let claims = wire::decode(fixture["unit"].as_str().unwrap().as_bytes()).unwrap();
    let mut units: Vec<_> = [0, 7, u64::MAX]
        .into_iter()
        .zip(0..)
        .map(|(partition, start)| {
            ScanUnit::new(ScanUnitClaims {
                partition,
                start,
                end: start + 1,
                ..claims.clone()
            })
            .unwrap()
        })
        .collect();
    assert_eq!(check_dispatch(3, &units).unwrap().capacity(), 0);
    units.reverse();
    assert_eq!(check_dispatch(3, &units).unwrap().len(), 3);
}
