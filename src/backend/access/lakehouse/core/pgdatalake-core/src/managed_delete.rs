//! Prepare immutable bytes for a single captured file at the current Iceberg v3 main pin.
//! The caller supplies physical locators from a trusted capture, independently of SQL values.
//! This step only reads the catalog and immutable objects. A future publisher must reassert
//! table/ref and schema requirements in the actual commit and reconcile its outcome in WAL.

use crate::catalog::metadata::FormatVersion;
use crate::published_reader::{
    PublishedTable, ReadCancellation, StorageCredentials, VisibleReadError,
};
use crate::puffin::{encode_deletion_vector, EncodedDeletionVector, PuffinDvReader};
use crate::scan::{DeletionVectorDescriptor, ScanPlan};
use crate::storage::StorageError;
use roaring::RoaringTreemap;
use uuid::Uuid;

/// Physical positions captured together in one file at one exact parent.
pub struct CapturedFilePositions<'a> {
    pub table_uuid: Uuid,
    pub parent_snapshot_id: i64,
    pub data_file: &'a str,
    pub data_sequence_number: i64,
    pub positions: &'a [u64],
}

/// The old manifest entry to retire. Other blobs in the same Puffin object can remain live.
#[derive(Debug, PartialEq, Eq)]
pub struct DeletionVectorRef {
    pub puffin_file: String,
    pub content_offset: u64,
    pub content_size_in_bytes: u64,
}

/// Candidate bytes and manifest identities. No provider write or send capability is retained.
pub struct PreparedFileDeletion {
    pub table_uuid: Uuid,
    pub parent_snapshot_id: i64,
    pub schema_id: i64,
    pub data_file: String,
    pub data_sequence_number: i64,
    /// Current table default; a later catalog commit must assert it separately.
    pub default_spec_id: i32,
    /// The target file belongs to this spec, which may be older than the default.
    pub partition_spec_id: i32,
    pub superseded: Option<DeletionVectorRef>,
    pub vector: EncodedDeletionVector,
}

fn conflict(message: &str) -> VisibleReadError {
    StorageError::Conflict(message.into()).into()
}

/// Build one replacement vector for an unpartitioned file. This first profile requires
/// delete manifests containing only deletion vectors. Other delete encodings need their
/// own proof of row visibility and file retirement before a mutation can proceed.
///
/// # Errors
///
/// Returns `VisibleReadError::Unsupported` when `captured` holds no position or
/// more than 65536, when the table is not Iceberg v3, when the target file is
/// partitioned, or when the parent snapshot has delete files that are not
/// deletion vectors. Returns a `StorageError::Conflict` when the table or its
/// `main` head is no longer what `captured` recorded, when the current schema
/// is not the schema of the parent snapshot, when the default partition spec
/// is missing or undeclared, when the captured file is absent at the parent
/// with its data sequence or has a negative partition spec ID, when the file
/// already has a deletion vector with an older data sequence, or when a
/// captured position is out of bounds, repeated or already deleted. Returns
/// the error of the cancellation check, of the catalog observation and of each
/// storage read unchanged, and a `StorageError::Decode` for a record count or a
/// prior deletion vector that does not fit the data file.
pub fn prepare_file_deletion(
    enrollment: &PublishedTable,
    namespace: &[&str],
    table: &str,
    credentials: StorageCredentials,
    captured: &CapturedFilePositions<'_>,
    cancellation: &ReadCancellation,
) -> Result<PreparedFileDeletion, VisibleReadError> {
    // Bound newly captured positions per call; inherited positions stay compressed.
    const MAX_NEW_POSITIONS: usize = 65_536;
    cancellation.check()?;
    if !(1..=MAX_NEW_POSITIONS).contains(&captured.positions.len()) {
        return Err(VisibleReadError::Unsupported(
            "expected 1 to 65536 captured file positions".into(),
        ));
    }
    let observed = enrollment.observe(namespace, table, credentials, cancellation)?;
    let md = observed.metadata();
    if md.format_version != FormatVersion::V3 {
        return Err(VisibleReadError::Unsupported(
            "deletion-vector preparation requires Iceberg v3".into(),
        ));
    }
    if md.table_uuid != captured.table_uuid
        || md.current_snapshot_id != Some(captured.parent_snapshot_id)
        || md.refs.get("main").is_some_and(|reference| {
            reference.kind != "branch" || reference.snapshot_id != captured.parent_snapshot_id
        })
    {
        return Err(conflict("captured table or main snapshot changed"));
    }
    if md
        .snapshot(captured.parent_snapshot_id)
        .and_then(|snapshot| snapshot.schema_id)
        != Some(md.current_schema_id)
    {
        return Err(conflict(
            "current schema differs from the recorded parent schema",
        ));
    }
    // Read planning tolerates an implicit empty spec for older tables. A writer
    // result names actual spec IDs. Requiring a declared default also ensures
    // planning verifies every manifest spec against a nonempty inventory.
    if md
        .default_partition_spec_id
        .filter(|id| *id >= 0)
        .and_then(|id| md.partition_spec(id))
        .is_none()
    {
        return Err(conflict(
            "current default partition spec is missing or undeclared",
        ));
    }
    let parent = observed.plan_for_host(captured.parent_snapshot_id, cancellation)?;
    prepare_from_plan(parent.inventory(), captured, cancellation, |index| {
        parent.open_delete_vector(index)
    })
}

/// Refuses a parent in which another live entry claims bytes of the vector
/// being superseded.
fn reject_overlapping_vector(
    plan: &ScanPlan,
    captured: &CapturedFilePositions<'_>,
    puffin_file: &str,
    old: &DeletionVectorDescriptor,
) -> Result<(), VisibleReadError> {
    // One old selector retires one live entry. A second file must not claim
    // any of these bytes, even if that file's vector would never be read.
    // Range ends have already been overflow checked against the object size.
    for task in &plan.delete_tasks {
        let sibling = &task.entry.data_file;
        if sibling.file_path == puffin_file
            && sibling.referenced_data_file.as_deref() != Some(captured.data_file)
        {
            let other = DeletionVectorDescriptor::read(sibling)?;
            if old.offset < other.offset + other.length && other.offset < old.offset + old.length {
                return Err(StorageError::Decode(
                    "superseded deletion vector overlaps another live manifest entry".into(),
                )
                .into());
            }
        }
    }
    Ok(())
}

pub(crate) fn prepare_from_plan(
    plan: &ScanPlan,
    captured: &CapturedFilePositions<'_>,
    cancellation: &ReadCancellation,
    open_vector: impl Fn(usize) -> Result<PuffinDvReader, StorageError>,
) -> Result<PreparedFileDeletion, VisibleReadError> {
    cancellation.check()?;
    let target = plan
        .tasks
        .iter()
        .find(|task| task.entry.data_file.file_path == captured.data_file)
        .filter(|task| task.sequence_number == captured.data_sequence_number)
        .ok_or_else(|| conflict("captured data file or data sequence is absent at the parent"))?;
    if target.partition_spec_id < 0 {
        return Err(conflict("captured file has an invalid partition spec ID"));
    }
    if target.partitioned {
        return Err(VisibleReadError::Unsupported(
            "deletion-vector preparation currently requires an unpartitioned target".into(),
        ));
    }
    let row_count = u64::try_from(target.entry.data_file.record_count)
        .map_err(|_| StorageError::Decode("negative data file record count".into()))?;
    let mut added = RoaringTreemap::new();
    for &position in captured.positions {
        if position >= row_count || !added.insert(position) {
            return Err(conflict(
                "captured file position is out of bounds or repeated",
            ));
        }
    }
    let mut previous = None;
    for (index, task) in plan.delete_tasks.iter().enumerate() {
        let file = &task.entry.data_file;
        if !file.file_format.eq_ignore_ascii_case("puffin") {
            return Err(VisibleReadError::Unsupported(
                "parent contains non-vector delete files".into(),
            ));
        }
        if file.referenced_data_file.as_deref() == Some(captured.data_file) {
            // Scoped planning has already proven the target exists, has the same partition,
            // and has at most one live descriptor. Never silently retire an ambiguous DV.
            if task.sequence_number < target.sequence_number {
                return Err(conflict(
                    "target already has a deletion vector with an older data sequence",
                ));
            }
            previous = Some((
                index,
                &file.file_path,
                DeletionVectorDescriptor::read(file)?,
            ));
        }
    }
    let superseded = if let Some((index, puffin_file, old)) = previous {
        reject_overlapping_vector(plan, captured, puffin_file, &old)?;
        let reader = open_vector(index)?;
        let mut positions = reader.read_dv(old.target, old.offset, old.length, old.cardinality)?;
        if positions
            .max()
            .is_some_and(|position| position >= row_count)
        {
            return Err(StorageError::Decode(
                "prior deletion vector exceeds data file record count".into(),
            )
            .into());
        }
        if !added.is_disjoint(&positions) {
            return Err(conflict(
                "a captured position was already deleted at the parent",
            ));
        }
        positions |= added;
        added = positions;
        Some(DeletionVectorRef {
            puffin_file: puffin_file.clone(),
            content_offset: old.offset,
            content_size_in_bytes: old.length,
        })
    } else {
        None
    };
    cancellation.check()?;
    let vector = encode_deletion_vector(captured.data_file, row_count, &added)?;
    cancellation.check()?;
    Ok(PreparedFileDeletion {
        table_uuid: plan.table_uuid,
        parent_snapshot_id: plan.snapshot_id,
        schema_id: plan.schema_id,
        data_file: target.entry.data_file.file_path.clone(),
        data_sequence_number: target.sequence_number,
        default_spec_id: plan.default_spec_id,
        partition_spec_id: target.partition_spec_id,
        superseded,
        vector,
    })
}
