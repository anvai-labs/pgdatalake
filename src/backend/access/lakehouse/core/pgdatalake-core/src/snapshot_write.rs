//! Iceberg metadata WRITERS (M2 slice 27a): manifest avro, manifest-list
//! avro, and snapshot assembly — the bridge between slice 24 (parquet data
//! files) and slice 25 (commitTable client). Per doc 07 §2 step 1-2: flush
//! staged batches, build the snapshot (`AddSnapshot` + `SetSnapshotRef`
//! updates ride to the catalog; the client never rewrites metadata.json).
//! [`crate::manifest::encode`] holds the Avro encoding.

use std::collections::{BTreeMap, HashSet};

use uuid::Uuid;

mod merge;
mod overwrite;
use merge::MergePolicy;
pub(crate) use overwrite::{Overwrite, RequiredWindow};

use crate::catalog::metadata::Snapshot;
pub use crate::manifest::encode::{
    build_manifest_bytes, build_manifest_bytes_entries, build_manifest_list_bytes, DeletedDataFile,
    NewDataFile, MANIFEST_ENTRY_WRITE_SCHEMA_V2, MANIFEST_LIST_WRITE_SCHEMA_V2,
};
use crate::manifest::encode::{
    build_manifest_bytes_entries_with_header, build_manifest_bytes_with_header, ManifestHeader,
};
use crate::storage::{StorageError, StorageIo};

/// The initial walk can fill its byte budget before a later rewrite,
/// recount or merge. Check the declaration again at the point of use.
/// A valid Avro document can still be shorter than the listed object.
fn checked_manifest_body<'a>(
    bytes: &'a [u8],
    item: &crate::manifest::ManifestListEntry,
) -> Result<&'a [u8], StorageError> {
    if bytes.is_empty() || usize::try_from(item.manifest_length) != Ok(bytes.len()) {
        return Err(StorageError::Decode(format!(
            "manifest length mismatch: expected {} bytes, read {}",
            item.manifest_length,
            bytes.len()
        )));
    }
    Ok(bytes)
}

/// Manifest REWRITE for overwrite commits (M2 slice 28): flip every entry
/// whose path is in `deleted_paths` to DELETED (identity preserved) and
/// survivors to EXISTING. Returns the new manifest bytes plus
/// (`live_entries`, `deleted_entries`) counts. Entries whose content is not
/// DATA are never rewritten (delete files have no COW semantics).
///
/// # Errors
///
/// Returns the decoding error when `bytes` is not a manifest this reader
/// accepts, and `StorageError::Config` when the rewritten entries cannot be
/// encoded.
pub fn rewrite_manifest_with_deletes(
    bytes: &[u8],
    deleted_paths: &[String],
) -> Result<(Vec<u8>, usize, usize), StorageError> {
    let mut entries = crate::manifest::parse_manifest(bytes)?;
    let paths = deleted_paths.iter().map(String::as_str).collect();
    let deleted = mark_manifest_deletions(&mut entries, &paths, None);
    let bytes = build_manifest_bytes_entries(&entries)?;
    Ok((bytes, entries.len() - deleted, deleted))
}

/// Resolve inheritance before changing status and manifest sequence.
/// V1 lists omit the sequence. V1 manifests in a V2 list use zero.
/// Both carry zero for missing data and file sequences, even on EXISTING.
fn materialize_sequences(e: &mut crate::manifest::ManifestEntry, sequence: Option<i64>) {
    let sequence = sequence.unwrap_or(0);
    if e.status == crate::manifest::ManifestEntryStatus::Added {
        e.sequence_number.get_or_insert(sequence);
        // The adding manifest establishes file order. A legacy file
        // ordinal could otherwise hide a restored sibling on the next scan.
        e.file_sequence_number = Some(sequence);
    } else if sequence == 0 {
        e.sequence_number.get_or_insert(0);
        e.file_sequence_number.get_or_insert(0);
    }
}

/// Original v1 counts may be unknown. A v2 list must report exact counts
/// for an untouched manifest, including any tombstones it still carries.
fn manifest_counts(
    entries: &[crate::manifest::ManifestEntry],
) -> Result<[(i64, i64); 3], StorageError> {
    let mut counts = [(0_i64, 0_i64); 3];
    for entry in entries {
        let (files, rows) = &mut counts[entry.status as usize];
        *files += 1;
        *rows = rows
            .checked_add(entry.data_file.record_count)
            .filter(|_| entry.data_file.record_count >= 0 && *files <= i64::from(i32::MAX))
            .ok_or_else(|| StorageError::Config("invalid retained manifest counts".into()))?;
    }
    Ok(counts)
}

fn set_counts(
    mle: &mut crate::manifest::ManifestListEntry,
    [existing, added, deleted]: [(i64, i64); 3],
) {
    mle.existing_files_count = Some(existing.0);
    mle.existing_rows_count = Some(existing.1);
    mle.added_files_count = Some(added.0);
    mle.added_rows_count = Some(added.1);
    mle.deleted_files_count = Some(deleted.0);
    mle.deleted_rows_count = Some(deleted.1);
}

/// The value of an entry's field, with the union around it taken off.
fn avro_field<'a>(
    v: &'a apache_avro::types::Value,
    name: &str,
) -> Option<&'a apache_avro::types::Value> {
    use apache_avro::types::Value as V;
    fn plain(v: &V) -> &V {
        match v {
            V::Union(_, inner) => inner,
            other => other,
        }
    }
    match plain(v) {
        V::Record(fields) => fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| plain(v)),
        _ => None,
    }
}

/// The six list counts of a manifest, from its bytes alone: files and rows
/// by entry status (existing, added, deleted). It uses each entry's
/// `status` and `data_file.record_count` only, and applies none of the scan
/// readers' rules about partition specs, format versions or inherited
/// fields. The Avro library still decodes every field of an entry, so a
/// manifest it cannot open or decode is refused, and so is an entry that
/// `checked_entry` refuses.
fn count_manifest_bytes(bytes: &[u8]) -> Result<[(i64, i64); 3], StorageError> {
    use apache_avro::types::Value as V;
    let invalid = |what: &str| StorageError::Decode(format!("manifest entry: {what}"));
    let reader = apache_avro::Reader::new(bytes)
        .map_err(|e| StorageError::Decode(format!("manifest avro: {e}")))?;
    let marker = crate::manifest::misread_marker(reader.writer_schema())?;
    let mut counts = [(0_i64, 0_i64); 3];
    for value in reader {
        let value = crate::manifest::checked_entry(marker.as_deref(), value)?;
        let status = match avro_field(&value, "status") {
            Some(V::Int(s @ 0..=2)) => usize::try_from(*s).map_err(|_| invalid("status"))?,
            _ => return Err(invalid("status")),
        };
        let records =
            match avro_field(&value, "data_file").and_then(|d| avro_field(d, "record_count")) {
                Some(V::Long(n)) if *n >= 0 => *n,
                Some(V::Int(n)) if *n >= 0 => i64::from(*n),
                _ => return Err(invalid("record_count")),
            };
        let (files, rows) = &mut counts[status];
        *files += 1;
        *rows = rows
            .checked_add(records)
            .filter(|_| *files <= i64::from(i32::MAX))
            .ok_or_else(|| invalid("counts overflow"))?;
    }
    Ok(counts)
}

/// Old tombstones belong to their original snapshot. Only live entries can
/// become EXISTING or be newly deleted. The standalone transformer lacks
/// commit context, so only the snapshot writer stamps the deletion ID.
fn mark_manifest_deletions(
    entries: &mut Vec<crate::manifest::ManifestEntry>,
    deleted_paths: &HashSet<&str>,
    deletion_snapshot: Option<i64>,
) -> usize {
    use crate::manifest::{DataContent, ManifestEntryStatus as Status};
    entries.retain(|e| e.status != Status::Deleted);
    let mut deleted = 0;
    for e in entries {
        if e.data_file.content != DataContent::Data {
            continue;
        }
        if deleted_paths.contains(e.data_file.file_path.as_str()) {
            e.status = Status::Deleted;
            if let Some(id) = deletion_snapshot {
                e.snapshot_id = id;
            }
            deleted += 1;
        } else {
            e.status = Status::Existing;
        }
    }
    deleted
}

/// Identity/lineage parameters of the snapshot being assembled.
#[derive(Debug, Clone)]
pub struct SnapshotParams {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
    /// The base we planned against (doc 07 §2) — None for a first snapshot.
    pub parent_snapshot_id: Option<i64>,
    pub last_sequence_number: Option<i64>,
    pub schema_id: Option<i64>,
    pub partition_spec_id: i32,
    /// The base snapshot's LIVE manifests, parsed by the caller from its
    /// manifest-list. CRITICAL: an append must carry the base's live data
    /// AND delete manifests forward, or the child snapshot drops
    /// everything the base contained (13-implementation-review blocker
    /// #1). Empty = first snapshot.
    pub carried_manifests: Vec<crate::manifest::ManifestListEntry>,
    /// Files this snapshot removes (COW overwrite). Empty = plain append.
    /// Non-empty flips the summary operation to "overwrite".
    pub deleted_files: Vec<DeletedDataFile>,
}

/// Result of assembling a snapshot on the object store.
pub struct WrittenSnapshot {
    /// The `AddSnapshot` payload (`manifest_list` points at the written avro).
    pub snapshot: Snapshot,
    /// Object keys written (manifest + manifest-list) — surfaced so the
    /// caller can audit/clean on abort.
    pub written_keys: Vec<String>,
    /// Digest of the exact manifest list bytes for staged recovery.
    pub manifest_list_digest: [u8; 32],
}

/// Assemble and WRITE a snapshot for `new_files`: manifest avro +
/// manifest-list avro under `<location>/metadata/`, plus the Snapshot
/// struct for the `AddSnapshot` update. `parent_snapshot_id` is the base we
/// planned against (doc 07 §2); `sequence` = `base.last_sequence` + 1.
///
///
/// # Errors
///
/// Returns `StorageError::Config` when `new_files` and `params.deleted_files`
/// are both empty (a commit that only deletes is accepted), when the sequence
/// number overflows, when a deletion finds a carried manifest outside
/// `location`, when an append cannot find, read or count a carried manifest
/// that lacks its counts, when the snapshot totals cannot be computed, or when
/// a manifest or the manifest list cannot be encoded. Returns the storage
/// error unchanged when `location` does not parse, when a deletion cannot read
/// or decode a carried manifest, or when a new object cannot be written.
pub fn write_snapshot(
    io: &StorageIo,
    location: &str,
    new_files: &[NewDataFile],
    params: SnapshotParams,
) -> Result<WrittenSnapshot, StorageError> {
    write_snapshot_impl(io, location, new_files, params, None, None, None)
}

pub(crate) fn write_table_snapshot(
    io: &StorageIo,
    location: &str,
    new_files: &[NewDataFile],
    params: SnapshotParams,
    base: &crate::catalog::metadata::TableMetadata,
    limit: Option<u64>,
    overwrite: Option<Overwrite<'_>>,
) -> Result<WrittenSnapshot, StorageError> {
    let schema = base
        .current_schema()
        .ok_or_else(|| StorageError::Config("missing writer schema".into()))?;
    if params.schema_id != Some(schema.schema_id)
        || base
            .partition_spec(params.partition_spec_id)
            .is_some_and(|s| !s.fields.is_empty())
    {
        return Err(StorageError::Conflict(
            "writer schema or partition spec changed".into(),
        ));
    }
    let header = ManifestHeader {
        schema,
        spec_id: params.partition_spec_id,
    };
    let policy = MergePolicy::of(&base.properties);
    write_snapshot_impl(
        io,
        location,
        new_files,
        params,
        limit,
        Some((header, policy)),
        overwrite,
    )
}

/// Where the objects of one snapshot go: the store, the table location and
/// the key prefix under it, with the id and sequence that stamp them.
struct Placement<'a> {
    io: &'a StorageIo,
    loc: &'a str,
    key_prefix: &'a str,
    snapshot_id: i64,
    sequence: i64,
}

impl Placement<'_> {
    /// The store key of a path relative to the table location.
    fn keyed(&self, rel: String) -> String {
        if self.key_prefix.is_empty() {
            rel
        } else {
            format!("{}/{rel}", self.key_prefix)
        }
    }
}

/// What an overwrite deletes, and what its walk already knows of the
/// carried manifests.
struct Deletions<'a> {
    paths: &'a HashSet<&'a str>,
    unchanged: &'a [bool],
    bodies: &'a mut overwrite::Bodies,
    /// The manifests written again whose bodies wait to be stored: path
    /// and store key.
    held: Vec<(String, String)>,
}

/// The counts a snapshot summary reports beside its files.
struct Tally {
    carried: usize,
    total_files: i64,
    total_records: i64,
    rewritten: usize,
    replaced: usize,
}

/// The sequence of the snapshot after the table's last one.
fn next_sequence(last_sequence_number: Option<i64>) -> Result<i64, StorageError> {
    last_sequence_number
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| StorageError::Config("Iceberg snapshot sequence overflow".into()))
}

/// Shortens the carried list by one merged manifest when the table's own
/// schema and spec are known: a merge needs them for the manifest it
/// writes. The merged manifest is returned, not stored.
fn merge_carried(
    place: &Placement<'_>,
    carried: &mut Vec<crate::manifest::ManifestListEntry>,
    pending: usize,
    table: Option<(ManifestHeader<'_>, MergePolicy)>,
    bodies: &overwrite::Bodies,
) -> Result<Option<merge::Merged>, StorageError> {
    let Some((header, policy)) = table else {
        return Ok(None);
    };
    let target = merge::Target {
        bodies: Some(bodies),
        location: place.loc,
        key_prefix: place.key_prefix,
        snapshot_id: place.snapshot_id,
        sequence: place.sequence,
        header,
    };
    merge::shorten(
        place.io,
        carried,
        pending,
        policy,
        target,
        merge::commit_read_budget(),
    )
}

/// Stores the manifests written again that the merge step left in the
/// list. One that it merged is named by no list, and is not stored.
fn put_held(
    place: &Placement<'_>,
    held: Vec<(String, String)>,
    carried: &[crate::manifest::ManifestListEntry],
    bodies: &mut overwrite::Bodies,
) -> Result<(), StorageError> {
    if held.is_empty() {
        return Ok(());
    }
    let listed: HashSet<&str> = carried.iter().map(|m| m.manifest_path.as_str()).collect();
    for (path, key) in held {
        if !listed.contains(path.as_str()) {
            continue;
        }
        let bytes = bodies.take(&path).ok_or_else(|| {
            StorageError::Config(format!("the body of manifest {path} is not held"))
        })?;
        place.io.put_bytes_new(&key, bytes)?;
    }
    Ok(())
}

/// The manifest list, refused when it is longer than the caller allows.
fn bounded_list_bytes(
    list_entries: &[crate::manifest::ManifestListEntry],
    manifest_list_max_bytes: Option<u64>,
) -> Result<Vec<u8>, StorageError> {
    let list_bytes = build_manifest_list_bytes(list_entries)?;
    if manifest_list_max_bytes.is_some_and(|limit| list_bytes.len() as u64 > limit) {
        return Err(StorageError::Config(
            "prepared manifest list exceeds its byte limit".into(),
        ));
    }
    Ok(list_bytes)
}

/// The prefix that turns a path under `location` into a store key.
fn store_key_prefix(location: &str) -> Result<String, StorageError> {
    // StorageIo key semantics: S3 keys are relative to the BUCKET (the
    // location's path prefix must be re-appended), Local keys are
    // relative to the location root (no prefix).
    Ok(match crate::storage::parse_location(location)? {
        crate::storage::Location::S3 { key, .. } => key.trim_matches('/').to_string(),
        // Local roots carry the prefix; Http locations aren't writable here
        _ => String::new(),
    })
}

/// Rewrites every carried manifest that names a deleted file, flipping
/// that entry to DELETED and its survivors to EXISTING. The new body is
/// held for `put_held`, or stored at once when the commit cannot hold it.
/// Returns the list in its order and how many were rewritten.
fn rewrite_for_deletions(
    place: &Placement<'_>,
    carried: Vec<crate::manifest::ManifestListEntry>,
    deletions: &mut Deletions<'_>,
    header: Option<ManifestHeader<'_>>,
) -> Result<(Vec<crate::manifest::ManifestListEntry>, usize), StorageError> {
    use crate::catalog::metadata::{FormatVersion, PartitionSpec};
    use crate::manifest::ManifestReadProfile;
    let &Placement {
        io,
        loc,
        snapshot_id,
        ..
    } = place;
    let mut rewritten_manifests = 0usize;
    let loc_prefix = format!("{loc}/");
    let mut rewritten = Vec::with_capacity(carried.len());
    for (ordinal, mut mle) in carried.into_iter().enumerate() {
        let rel = mle.manifest_path.strip_prefix(&loc_prefix).ok_or_else(|| {
            StorageError::Config(format!(
                "overwrite commit: carried manifest {} is outside the table location",
                mle.manifest_path
            ))
        })?;
        if deletions.unchanged.get(ordinal) == Some(&true) {
            rewritten.push(mle);
            continue;
        }
        let fetched;
        let bytes = if let Some(bytes) = deletions.bodies.get(&mle.manifest_path) {
            bytes
        } else {
            fetched = io.get_bytes(&place.keyed(rel.to_string()))?;
            &fetched
        };
        let (mut entries, _) = ManifestReadProfile::new(FormatVersion::V2, true).entries(
            checked_manifest_body(bytes, &mle)?,
            &mle,
            &PartitionSpec {
                spec_id: mle.partition_spec_id,
                fields: Vec::new(),
            },
        )?;
        let [existing, added, deleted] = manifest_counts(&entries)?;
        for e in &mut entries {
            materialize_sequences(e, mle.sequence_number);
        }
        let deleted_count =
            mark_manifest_deletions(&mut entries, deletions.paths, Some(snapshot_id));
        if deleted_count == 0 {
            set_counts(&mut mle, [existing, added, deleted]);
            rewritten.push(mle);
            continue;
        }
        let again = put_rewritten(place, &entries, deleted_count, &mle, header, deletions)?;
        rewritten.push(again);
        rewritten_manifests += 1;
    }
    Ok((rewritten, rewritten_manifests))
}

/// Builds the rewritten form of the manifest behind `mle` and returns its
/// entry for the new list. A body the commit can hold is stored after the
/// merge step, if the list still names it then; another is stored here.
fn put_rewritten(
    place: &Placement<'_>,
    entries: &[crate::manifest::ManifestEntry],
    deleted_count: usize,
    mle: &crate::manifest::ManifestListEntry,
    header: Option<ManifestHeader<'_>>,
    deletions: &mut Deletions<'_>,
) -> Result<crate::manifest::ManifestListEntry, StorageError> {
    use crate::manifest::ManifestEntryStatus as Status;
    let &Placement {
        io,
        loc,
        snapshot_id,
        sequence,
        ..
    } = place;
    let new_bytes = build_manifest_bytes_entries_with_header(
        entries,
        header.map(|h| ManifestHeader {
            spec_id: mle.partition_spec_id,
            ..h
        }),
    )?;
    let live_count = entries.len() - deleted_count;
    let mut live_rows = 0;
    let mut deleted_rows = 0;
    let mut min_sequence = sequence;
    for e in entries {
        if e.status == Status::Deleted {
            deleted_rows += e.data_file.record_count;
        } else {
            live_rows += e.data_file.record_count;
            min_sequence = min_sequence.min(e.sequence_number.unwrap_or(0));
        }
    }
    let new_rel = format!("metadata/{}-rn0.avro", Uuid::new_v4());
    let new_path = format!("{loc}/{new_rel}");
    let new_length = crate::num::recorded(new_bytes.len(), "manifest length")?;
    let key = place.keyed(new_rel);
    match deletions
        .bodies
        .rewrote(&mle.manifest_path, &new_path, new_bytes)
    {
        None => deletions.held.push((new_path.clone(), key)),
        Some(bytes) => io.put_bytes_new(&key, bytes)?,
    }
    Ok(crate::manifest::ManifestListEntry {
        manifest_path: new_path,
        manifest_length: new_length,
        partition_spec_id: mle.partition_spec_id,
        content: Some(0),
        added_snapshot_id: snapshot_id,
        added_files_count: Some(0),
        existing_files_count: Some(crate::num::recorded(live_count, "live file count")?),
        deleted_files_count: Some(crate::num::recorded(deleted_count, "deleted file count")?),
        added_rows_count: Some(0),
        existing_rows_count: Some(live_rows),
        deleted_rows_count: Some(deleted_rows),
        sequence_number: Some(sequence),
        min_sequence_number: Some(min_sequence),
    })
}

/// Fills the counts an append needs of each carried manifest that lacks
/// them, by reading the manifest.
fn recount_carried(
    place: &Placement<'_>,
    carried: &mut [crate::manifest::ManifestListEntry],
) -> Result<(), StorageError> {
    let &Placement { io, loc, .. } = place;
    // The overwrite above counts every manifest it keeps. An append
    // must do it for the ones that need it.
    // A v2 manifest list requires the six counts. One carried from a
    // list that lacks them (v1, or a writer that omits them) is read
    // here: written as zeros they would say the manifest holds no
    // files, and a reader that trusts the list would skip it.
    let loc_prefix = format!("{loc}/");
    for mle in carried {
        let known = [
            mle.added_files_count,
            mle.existing_files_count,
            mle.deleted_files_count,
            mle.added_rows_count,
            mle.existing_rows_count,
            mle.deleted_rows_count,
        ];
        // Before the change that added this block (#618), this
        // writer stored zero for a count it did not know. A manifest
        // that holds entries cannot have three file counts of zero,
        // and files of one status without rows are more likely that
        // zero than the truth, so both are recounted as well. So is
        // a negative count.
        let files = [
            mle.added_files_count,
            mle.existing_files_count,
            mle.deleted_files_count,
        ];
        let rows = [
            mle.added_rows_count,
            mle.existing_rows_count,
            mle.deleted_rows_count,
        ];
        let rows_missing = files
            .iter()
            .zip(rows)
            .any(|(f, r)| f.is_some_and(|f| f > 0) && r == Some(0));
        let all_known = known.iter().all(|c| c.is_some_and(|c| c >= 0));
        if all_known && files != [Some(0); 3] && !rows_missing {
            continue;
        }
        let rel = mle.manifest_path.strip_prefix(&loc_prefix).ok_or_else(|| {
            StorageError::Config(format!(
                "append commit: carried manifest {} needs a recount and is outside the table location",
                mle.manifest_path
            ))
        })?;
        let counted = io
            .get_bytes(&place.keyed(rel.to_string()))
            .and_then(|bytes| count_manifest_bytes(checked_manifest_body(&bytes, mle)?))
            .map_err(|e| {
                StorageError::Config(format!(
                    "append commit: cannot count carried manifest {}: {e}",
                    mle.manifest_path
                ))
            })?;
        set_counts(mle, counted);
    }
    Ok(())
}

/// The manifest of the files this snapshot adds: its entry for the list,
/// and its key and bytes, not stored yet.
fn new_data_manifest(
    place: &Placement<'_>,
    new_files: &[NewDataFile],
    partition_spec_id: i32,
    header: Option<ManifestHeader<'_>>,
) -> Result<(crate::manifest::ManifestListEntry, (String, Vec<u8>)), StorageError> {
    let &Placement {
        loc,
        key_prefix,
        snapshot_id,
        sequence,
        ..
    } = place;
    let manifest_bytes =
        build_manifest_bytes_with_header(new_files, &[], snapshot_id, sequence, header)?;
    let manifest_key = place.keyed(format!(
        "metadata/{}-{}-m0.avro",
        snapshot_id,
        Uuid::new_v4()
    ));
    let manifest_path = format!(
        "{loc}/{}",
        manifest_key
            .strip_prefix(&format!("{key_prefix}/"))
            .unwrap_or(&manifest_key)
    );
    let list_entry = crate::manifest::ManifestListEntry {
        manifest_path,
        manifest_length: crate::num::recorded(manifest_bytes.len(), "manifest length")?,
        partition_spec_id,
        content: Some(0),
        added_snapshot_id: snapshot_id,
        added_files_count: Some(crate::num::recorded(new_files.len(), "added file count")?),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(new_files.iter().map(|f| f.record_count).sum()),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        sequence_number: Some(sequence),
        min_sequence_number: Some(sequence),
    };
    Ok((list_entry, (manifest_key, manifest_bytes)))
}

/// Totals of the table after this snapshot, from the data manifests' live
/// entries: files, then records.
fn table_totals(
    list_entries: &[crate::manifest::ManifestListEntry],
) -> Result<(i64, i64), StorageError> {
    let mut total_files = 0_i64;
    let mut total_records = 0_i64;
    for e in list_entries.iter().filter(|e| e.content.unwrap_or(0) == 0) {
        for (files, rows) in [
            (e.added_files_count, e.added_rows_count),
            (e.existing_files_count, e.existing_rows_count),
        ] {
            let (Some(files), Some(rows)) = (files, rows) else {
                return Err(StorageError::Config(format!(
                    "manifest {} has no counts for the snapshot totals",
                    e.manifest_path
                )));
            };
            total_files = total_files
                .checked_add(files)
                .ok_or_else(|| StorageError::Config("snapshot total-data-files overflow".into()))?;
            total_records = total_records
                .checked_add(rows)
                .ok_or_else(|| StorageError::Config("snapshot total-records overflow".into()))?;
        }
    }
    Ok((total_files, total_records))
}

/// Stores the merged manifest, then the new one, each as a new object, and
/// returns their keys in that order.
fn put_data_manifests(
    io: &StorageIo,
    merged: Option<merge::Merged>,
    new_manifest: Option<(String, Vec<u8>)>,
) -> Result<Vec<String>, StorageError> {
    let mut data_manifest_keys: Vec<String> = Vec::new();
    for (key, bytes) in merged
        .map(|m| (m.key, m.bytes))
        .into_iter()
        .chain(new_manifest)
    {
        io.put_bytes_new(&key, bytes)?;
        data_manifest_keys.push(key);
    }
    Ok(data_manifest_keys)
}

/// The snapshot summary: the spec's keys, and this writer's own.
fn snapshot_summary(
    new_files: &[NewDataFile],
    deleted_files: &[DeletedDataFile],
    tally: &Tally,
) -> BTreeMap<String, String> {
    let total_rows: i64 = new_files.iter().map(|f| f.record_count).sum();
    let total_bytes: i64 = new_files.iter().map(|f| f.file_size_in_bytes).sum();
    let deleted_rows: i64 = deleted_files.iter().map(|f| f.record_count).sum();
    let operation = if deleted_files.is_empty() {
        "append"
    } else {
        "overwrite"
    };
    let mut summary = BTreeMap::from([
        ("operation".to_string(), operation.to_string()),
        ("added-data-files".to_string(), new_files.len().to_string()),
        ("carried-manifests".to_string(), tally.carried.to_string()),
        ("added-records".to_string(), total_rows.to_string()),
        ("added-files-size".to_string(), total_bytes.to_string()),
        (
            "total-data-files".to_string(),
            tally.total_files.to_string(),
        ),
        ("total-records".to_string(), tally.total_records.to_string()),
    ]);
    if !deleted_files.is_empty() {
        summary.insert(
            "deleted-data-files".to_string(),
            deleted_files.len().to_string(),
        );
        summary.insert("deleted-records".to_string(), deleted_rows.to_string());
        summary.insert(
            "rewritten-manifests".to_string(),
            tally.rewritten.to_string(),
        );
    }
    if tally.replaced > 0 {
        summary.insert("manifests-replaced".to_string(), tally.replaced.to_string());
    }
    summary
}

fn write_snapshot_impl(
    io: &StorageIo,
    location: &str,
    new_files: &[NewDataFile],
    params: SnapshotParams,
    manifest_list_max_bytes: Option<u64>,
    table: Option<(ManifestHeader<'_>, MergePolicy)>,
    overwrite: Option<Overwrite<'_>>,
) -> Result<WrittenSnapshot, StorageError> {
    let header = table.map(|(header, _)| header);

    let SnapshotParams {
        snapshot_id,
        timestamp_ms,
        parent_snapshot_id,
        last_sequence_number,
        schema_id,
        partition_spec_id,
        carried_manifests,
        deleted_files,
    } = params;
    if new_files.is_empty() && deleted_files.is_empty() {
        return Err(StorageError::Config(
            "write path: no data files in snapshot (empty commits are a no-op)".into(),
        ));
    }
    let sequence = next_sequence(last_sequence_number)?;
    let loc = location.trim_end_matches('/').to_string();

    let key_prefix = store_key_prefix(location)?;
    let place = Placement {
        io,
        loc: &loc,
        key_prefix: &key_prefix,
        snapshot_id,
        sequence,
    };

    // M2 slice 28 interop: deletion carries via MANIFEST REWRITE, not a
    // separate DELETED-only manifest. Carried manifests touching a
    // deleted path are re-serialized with the entry flipped to DELETED
    // (identity preserved) and survivors to EXISTING — the Java/Trino
    // convention. pyiceberg 0.12 plans with discard_deleted semantics and
    // never applies cross-manifest deletions, so a DELETED entry in the
    // NEW manifest would resurrect the overwritten file for independent
    // readers (caught live in the slice-28 acceptance run).
    let Overwrite {
        deleted: del_paths,
        unchanged,
        list: mut carried,
        mut bodies,
    } = overwrite.unwrap_or_else(|| Overwrite {
        list: carried_manifests,
        ..Overwrite::new(&deleted_files)
    });
    let mut rewritten_manifests = 0usize;
    let mut deletions = Deletions {
        paths: &del_paths,
        unchanged: &unchanged,
        bodies: &mut bodies,
        held: Vec::new(),
    };
    if deleted_files.is_empty() {
        // An overwrite counts every manifest it keeps. An append must do
        // it for the ones that need it.
        recount_carried(&place, &mut carried)?;
    } else {
        (carried, rewritten_manifests) =
            rewrite_for_deletions(&place, carried, &mut deletions, header)?;
    }

    // Both branches above have settled the counts these two steps rest on.
    // A merge needs the table's own schema and spec for the new manifest.
    let pending = usize::from(!new_files.is_empty());
    let merged = merge_carried(&place, &mut carried, pending, table, deletions.bodies)?;
    let replaced_manifests = merged.as_ref().map_or(0, |m| m.replaced);
    put_held(&place, deletions.held, &carried, deletions.bodies)?;

    // manifest avro (the ADDED entries of this snapshot; deletions ride
    // in the rewritten carried manifests). A deletion-only commit (every
    // row of every touched file removed) writes no new manifest at all.
    let mut list_entries = carried;
    let carried_len = list_entries.len();
    let new_manifest = if new_files.is_empty() {
        None
    } else {
        let (list_entry, object) = new_data_manifest(&place, new_files, partition_spec_id, header)?;
        list_entries.push(list_entry);
        Some(object)
    };
    if list_entries.is_empty() {
        return Err(StorageError::Config(
            "write path: snapshot would reference no manifests (empty commit)".into(),
        ));
    }
    // Totals of the table after this snapshot, from the data manifests'
    // live entries. Every count is known here: new and rewritten entries
    // set theirs, and the carried ones were filled above.
    let (total_files, total_records) = table_totals(&list_entries)?;
    let list_bytes = bounded_list_bytes(&list_entries, manifest_list_max_bytes)?;
    let data_manifest_keys = put_data_manifests(io, merged, new_manifest)?;
    let list_rel = format!("metadata/snap-{}-0-{}.avro", snapshot_id, Uuid::new_v4());
    let list_key = place.keyed(list_rel.clone());
    let manifest_list_digest = crate::catalog::publication::sha256(&list_bytes);
    io.put_bytes_new(&list_key, list_bytes)?;

    // summary per the spec's snapshot summary keys (writers may add more);
    // any deletion flips the operation to overwrite (Iceberg convention:
    // a snapshot that removes data files is an overwrite, not an append)
    let tally = Tally {
        carried: carried_len,
        total_files,
        total_records,
        rewritten: rewritten_manifests,
        replaced: replaced_manifests,
    };
    let summary = snapshot_summary(new_files, &deleted_files, &tally);
    let snapshot = Snapshot {
        snapshot_id,
        sequence_number: Some(sequence),
        first_row_id: None,
        parent_snapshot_id,
        timestamp_ms,
        manifest_list: format!("{loc}/{list_rel}"),
        summary,
        schema_id,
    };
    let mut written_keys = data_manifest_keys;
    written_keys.push(list_key);
    Ok(WrittenSnapshot {
        snapshot,
        written_keys,
        manifest_list_digest,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::metadata::{
        FormatVersion, IcebergType, IcebergTypeMarker, Schema, SnapshotRef, TableMetadata,
    };
    use crate::manifest::DataContent;
    use crate::storage::parse_location;
    use std::collections::BTreeMap;

    fn base_metadata(location: &str) -> TableMetadata {
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: Uuid::nil(),
            location: location.to_string(),
            last_sequence_number: Some(3),
            schemas: vec![Schema {
                struct_type: IcebergTypeMarker::Struct,
                identifier_field_ids: Vec::new(),
                schema_id: 0,
                fields: vec![crate::catalog::metadata::Field {
                    id: 1,
                    name: "id".into(),
                    required: false,
                    r#type: IcebergType::Long,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                }],
            }],
            current_schema_id: 0,
            snapshots: vec![],
            current_snapshot_id: None,
            properties: BTreeMap::new(),
            partition_specs: vec![],
            default_partition_spec_id: Some(0),
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::new(),
        }
    }

    /// TDD anchor (M2 slice 27a): `BatchWriter` data files -> snapshot
    /// assembly (manifest + manifest-list avro on the store) -> merged
    /// metadata -> OUR OWN `plan_scan` reads the rows back. The full write
    /// pipeline proven without a catalog.
    #[test]
    fn write_snapshot_end_to_end_readback() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let loc = parse_location(&location).unwrap();
        let io = StorageIo::open(&loc, None).unwrap();

        let md = base_metadata(&location);

        // 1. data files (slice 24 writer)
        let mut w = crate::writer::BatchWriter::new(vec![crate::writer::WriteColumn {
            name: "id".into(),
            ty: IcebergType::Long,
            field_id: None,
        }])
        .unwrap();
        w.push(&[crate::parquet::CellValue::Int64(1)]).unwrap();
        w.push(&[crate::parquet::CellValue::Int64(2)]).unwrap();
        let wf = w.write_file(&io, "data", 0).unwrap();
        let new_files = vec![NewDataFile {
            file_path: format!("{location}/{}", wf.key),
            record_count: wf.record_count,
            file_size_in_bytes: wf.file_size_in_bytes,
            ..Default::default()
        }];

        // 2. snapshot assembly (this module)
        let snap_id = 900;
        let written = write_snapshot(
            &io,
            &location,
            &new_files,
            SnapshotParams {
                snapshot_id: snap_id,
                timestamp_ms: 1_700_000_000_000,
                parent_snapshot_id: None,
                last_sequence_number: md.last_sequence_number,
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: Vec::new(),
                deleted_files: Vec::new(),
            },
        )
        .expect("write_snapshot");
        assert_eq!(written.snapshot.snapshot_id, snap_id);
        assert_eq!(
            written.snapshot.parent_snapshot_id, None,
            "first snapshot has no parent"
        );
        assert_eq!(
            written
                .snapshot
                .summary
                .get("operation")
                .map(String::as_str),
            Some("append")
        );
        assert_eq!(written.snapshot.sequence_number, Some(4), "base seq + 1");
        assert_eq!(written.written_keys.len(), 2, "manifest + manifest-list");
        let persisted_list = io.get_bytes(written.written_keys.last().unwrap()).unwrap();
        assert_eq!(
            written.manifest_list_digest,
            crate::catalog::publication::sha256(&persisted_list)
        );

        // both avro files exist on the store
        for k in &written.written_keys {
            assert!(!io.get_bytes(k).unwrap().is_empty(), "{k} non-empty");
        }

        // 3. merge into metadata (what the commit update produces
        // remotely; locally we simulate the post-commit state)
        let mut md2 = md;
        md2.snapshots.push(written.snapshot.clone());
        md2.current_snapshot_id = Some(snap_id);
        md2.refs.insert(
            "main".to_string(),
            SnapshotRef {
                snapshot_id: snap_id,
                kind: "branch".into(),
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
            },
        );

        // 4. read back through OUR scan pipeline
        let plan = crate::scan::plan_scan(&md2, None, None, None).expect("plan_scan");
        assert_eq!(plan.snapshot_id, snap_id);
        assert_eq!(plan.data_files, 1);
        assert_eq!(plan.total_rows, 2);
        assert_eq!(plan.tasks.len(), 1);
        assert_eq!(
            plan.tasks[0].entry.data_file.file_path,
            new_files[0].file_path
        );

        let (rio, rkey) =
            crate::scan::open_for(&plan.tasks[0].entry.data_file.file_path, None).unwrap();
        let mut rows = crate::parquet::ParquetRows::open(&rio, &rkey, &["id"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), crate::parquet::CellValue::Int64(1));
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), crate::parquet::CellValue::Int64(2));
        assert!(!rows.advance().unwrap());
    }

    /// The written manifest parses back through OUR reader with the
    /// expected ADDED entry + metrics (embedded-schema round trip).
    #[test]
    fn written_manifest_parses_back() {
        let files = vec![NewDataFile {
            file_path: "file://w/t/data/5-0.parquet".into(),
            record_count: 7,
            file_size_in_bytes: 4096,
            column_sizes: BTreeMap::from([(1, 64)]),
            value_counts: BTreeMap::from([(1, 7)]),
            null_value_counts: BTreeMap::from([(1, 2)]),
            lower_bounds: BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())]),
            upper_bounds: BTreeMap::from([(1, 9i64.to_le_bytes().to_vec())]),
            sort_order_id: Some(4),
        }];
        let bytes = build_manifest_bytes(&files, &[], 42, 5).unwrap();

        let entries = crate::manifest::parse_manifest(&bytes).unwrap();
        assert_eq!(entries.len(), 1);
        let e = &entries[0];
        assert_eq!(e.status, crate::manifest::ManifestEntryStatus::Added);
        assert_eq!(e.snapshot_id, 42);
        assert_eq!(e.sequence_number, Some(5));
        assert_eq!(e.file_sequence_number, Some(5));
        assert_eq!(e.data_file.content, DataContent::Data);
        assert_eq!(e.data_file.file_path, files[0].file_path);
        assert_eq!(e.data_file.record_count, 7);
        assert_eq!(e.data_file.sort_order_id, Some(4));
        assert_eq!(e.data_file.column_sizes.get(&1), Some(&64));
        assert_eq!(e.data_file.value_counts.get(&1), Some(&7));
        assert_eq!(e.data_file.null_value_counts.get(&1), Some(&2));
        assert_eq!(
            e.data_file.lower_bounds.get(&1),
            Some(&1i64.to_le_bytes().to_vec())
        );
        assert_eq!(
            e.data_file.upper_bounds.get(&1),
            Some(&9i64.to_le_bytes().to_vec())
        );
    }

    /// The written manifest-list parses back through OUR reader.
    #[test]
    fn written_manifest_list_parses_back() {
        let manifest_bytes = build_manifest_bytes(
            &[NewDataFile {
                file_path: "file://w/t/data/1-0.parquet".into(),
                record_count: 3,
                file_size_in_bytes: 2048,
                ..Default::default()
            }],
            &[],
            42,
            5,
        )
        .unwrap();
        let bytes = build_manifest_list_bytes(&[crate::manifest::ManifestListEntry {
            manifest_path: "file://w/t/metadata/m0.avro".into(),
            manifest_length: i64::try_from(manifest_bytes.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 42,
            added_files_count: Some(1),
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: Some(3),
            existing_rows_count: None,
            deleted_rows_count: None,
            sequence_number: Some(5),
            min_sequence_number: Some(5),
        }])
        .unwrap();

        let list = crate::manifest::parse_manifest_list(&bytes).unwrap();
        assert_eq!(list.len(), 1);
        let e = &list[0];
        assert_eq!(e.manifest_path, "file://w/t/metadata/m0.avro");
        assert_eq!(
            e.manifest_length,
            i64::try_from(manifest_bytes.len()).unwrap()
        );
        assert_eq!(e.partition_spec_id, 0);
        assert_eq!(e.added_snapshot_id, 42);
    }
}

#[cfg(test)]
mod carry_tests {
    use super::*;
    use crate::catalog::metadata::{
        FormatVersion, IcebergType, IcebergTypeMarker, Schema, SnapshotRef, TableMetadata,
    };
    use crate::storage::parse_location;
    use std::collections::BTreeMap;

    fn one_col_metadata(location: &str) -> TableMetadata {
        TableMetadata {
            format_version: FormatVersion::V2,
            table_uuid: uuid::Uuid::nil(),
            location: location.to_string(),
            last_sequence_number: Some(0),
            schemas: vec![Schema {
                struct_type: IcebergTypeMarker::Struct,
                identifier_field_ids: Vec::new(),
                schema_id: 0,
                fields: vec![crate::catalog::metadata::Field {
                    id: 1,
                    name: "id".into(),
                    required: false,
                    r#type: IcebergType::Long,
                    doc: None,
                    initial_default: None,
                    write_default: None,
                }],
            }],
            current_schema_id: 0,
            snapshots: vec![],
            current_snapshot_id: None,
            properties: BTreeMap::new(),
            partition_specs: vec![],
            default_partition_spec_id: Some(0),
            sort_orders: vec![],
            default_sort_order_id: None,
            refs: BTreeMap::new(),
        }
    }

    /// A local store for one test, with its location.
    fn local_store() -> (tempfile::TempDir, String, StorageIo) {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let loc = parse_location(&location).unwrap();
        let io = StorageIo::open(&loc, None).unwrap();
        (dir, location, io)
    }

    /// Writes a data file of one `id` column holding `ids`, in a writer of
    /// its own, and returns its key and its description for a manifest.
    fn id_file(io: &StorageIo, location: &str, ids: &[i64], seq: usize) -> (String, NewDataFile) {
        let mut w = crate::writer::BatchWriter::new(vec![crate::writer::WriteColumn {
            name: "id".into(),
            ty: IcebergType::Long,
            field_id: Some(1),
        }])
        .unwrap();
        for &id in ids {
            w.push(&[crate::parquet::CellValue::Int64(id)]).unwrap();
        }
        let written = w.write_file(io, "data", seq).unwrap();
        let file = NewDataFile {
            file_path: format!("{location}/{}", written.key),
            record_count: written.record_count,
            file_size_in_bytes: written.file_size_in_bytes,
            ..Default::default()
        };
        (written.key, file)
    }

    /// The manifests a snapshot's list names.
    fn manifests_of(
        io: &StorageIo,
        location: &str,
        snapshot: &Snapshot,
    ) -> Vec<crate::manifest::ManifestListEntry> {
        let list_key = snapshot
            .manifest_list
            .trim_start_matches(&format!("{location}/"))
            .to_string();
        crate::manifest::parse_manifest_list(&io.get_bytes(&list_key).unwrap()).unwrap()
    }

    /// The one-column table after each snapshot was added in turn and
    /// `main` moved to it.
    fn metadata_with_history(location: &str, history: &[(i64, &Snapshot)]) -> TableMetadata {
        let mut md = one_col_metadata(location);
        for &(sid, wsnap) in history {
            md.snapshots.push(wsnap.clone());
            md.current_snapshot_id = Some(sid);
            md.refs.insert(
                "main".into(),
                SnapshotRef {
                    snapshot_id: sid,
                    kind: "branch".into(),
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                },
            );
        }
        md
    }

    /// ACCEPTANCE (13-implementation-review blocker #1): append A, then B
    /// (separate sessions/keys). The child snapshot B must CARRY A's
    /// manifest forward; A's data file must be intact and distinct from
    /// B's; a pinned read of A still yields A's row and the current read
    /// yields A+B. A manifest with a DELETE entry is carried with its
    /// content preserved.
    #[test]
    fn append_a_then_b_preserves_history() {
        let (_dir, location, io) = local_store();

        let (key_a, file_a) = id_file(&io, &location, &[1], 0);

        // snapshot A
        let written_a = write_snapshot(
            &io,
            &location,
            std::slice::from_ref(&file_a),
            SnapshotParams {
                snapshot_id: 100,
                timestamp_ms: 1,
                parent_snapshot_id: None,
                last_sequence_number: Some(0),
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: Vec::new(),
                deleted_files: Vec::new(),
            },
        )
        .unwrap();

        // append B in a FRESH session: the keys must differ from A's
        let (key_b, file_b) = id_file(&io, &location, &[2], 0);
        assert_ne!(key_a, key_b, "equal-size batches MUST NOT collide");

        // B carries A's live manifests forward (parsed from A's list)
        let carried = manifests_of(&io, &location, &written_a.snapshot);
        assert_eq!(carried.len(), 1);
        let written_b = write_snapshot(
            &io,
            &location,
            std::slice::from_ref(&file_b),
            SnapshotParams {
                snapshot_id: 101,
                timestamp_ms: 2,
                parent_snapshot_id: Some(100),
                last_sequence_number: Some(1),
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: carried,
                deleted_files: Vec::new(),
            },
        )
        .unwrap();

        // B's list = A's manifest + B's manifest; A's bytes intact
        let list_b = manifests_of(&io, &location, &written_b.snapshot);
        assert_eq!(list_b.len(), 2, "A carried + B new");
        let paths: Vec<String> = list_b.iter().map(|e| e.manifest_path.clone()).collect();
        assert!(
            paths.iter().any(|p| p.contains("/100-")),
            "A manifest carried; paths: {paths:?}"
        );
        assert!(
            paths.iter().any(|p| p.contains("/101-")),
            "B manifest present; paths: {paths:?}"
        );
        // A's data file bytes: still row 1 (not overwritten by B)
        let a_key = file_a.file_path.trim_start_matches(&format!("{location}/"));
        let mut rows = crate::parquet::ParquetRows::open(&io, a_key, &["id"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(
            rows.value(0),
            crate::parquet::CellValue::Int64(1),
            "A's file intact"
        );
        assert!(!rows.advance().unwrap());

        // pinned read of A vs current: plan_scan per snapshot
        let md = metadata_with_history(
            &location,
            &[(100, &written_a.snapshot), (101, &written_b.snapshot)],
        );
        let plan_cur = crate::scan::plan_scan(&md, None, None, None).unwrap();
        assert_eq!(plan_cur.data_files, 2, "current sees A+B");
        let plan_a = crate::scan::plan_scan(
            &md,
            Some(&crate::catalog::metadata::SnapshotSelector::Id { value: 100 }),
            None,
            None,
        )
        .unwrap();
        assert_eq!(plan_a.data_files, 1, "pinned A sees only A");
        let (io_a, key_a) =
            crate::scan::open_for(&plan_a.tasks[0].entry.data_file.file_path, None).unwrap();
        let mut rows = crate::parquet::ParquetRows::open(&io_a, &key_a, &["id"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), crate::parquet::CellValue::Int64(1));
        assert!(!rows.advance().unwrap());
        let _ = written_b.written_keys;
    }

    /// Manifest rewrite interop (M2 slice 28): carried manifests with
    /// overwritten files are REWRITTEN with the entries flipped to DELETED
    /// (the Java/Trino convention — pyiceberg 0.12 plans with
    /// `discard_deleted` semantics and never applies cross-manifest
    /// deletions, so a separate DELETED-only manifest would resurrect the
    /// file for independent readers). Per-entry identity (`snapshot_id`,
    /// sequence, `file_sequence_number`, metrics) is preserved; survivors
    /// flip to EXISTING.
    #[test]
    fn rewrite_manifest_flips_deleted_entries() {
        use crate::snapshot_write::rewrite_manifest_with_deletes;
        let f_x = NewDataFile {
            file_path: "file://w/t/data/x.parquet".into(),
            record_count: 4,
            file_size_in_bytes: 4096,
            ..Default::default()
        };
        let f_y = NewDataFile {
            file_path: "file://w/t/data/y.parquet".into(),
            record_count: 2,
            file_size_in_bytes: 2048,
            ..Default::default()
        };
        let bytes = build_manifest_bytes(&[f_x, f_y], &[], 42, 1).unwrap();

        let (rewritten, live, deleted) =
            rewrite_manifest_with_deletes(&bytes, &["file://w/t/data/x.parquet".to_string()])
                .unwrap();
        assert_eq!(live, 1);
        assert_eq!(deleted, 1);

        let entries = crate::manifest::parse_manifest(&rewritten).unwrap();
        assert_eq!(entries.len(), 2);
        let by_path = |p: &str| entries.iter().find(|e| e.data_file.file_path == p).unwrap();
        assert_eq!(
            by_path("file://w/t/data/x.parquet").status,
            crate::manifest::ManifestEntryStatus::Deleted,
            "overwritten file flips to DELETED"
        );
        assert_eq!(
            by_path("file://w/t/data/x.parquet").snapshot_id,
            42,
            "original add snapshot_id preserved"
        );
        assert_eq!(
            by_path("file://w/t/data/x.parquet").sequence_number,
            Some(1),
            "original sequence preserved"
        );
        assert_eq!(
            by_path("file://w/t/data/x.parquet").data_file.record_count,
            4,
            "identity fields ride with the DELETED entry"
        );
        assert_eq!(
            by_path("file://w/t/data/y.parquet").status,
            crate::manifest::ManifestEntryStatus::Existing,
            "survivor flips to EXISTING"
        );
        // A second rewrite must never promote the first deletion to a live file.
        let (second, live, deleted) =
            rewrite_manifest_with_deletes(&rewritten, &["file://w/t/data/y.parquet".into()])
                .unwrap();
        assert_eq!((live, deleted), (0, 1));
        let entries = crate::manifest::parse_manifest(&second).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].data_file.file_path, "file://w/t/data/y.parquet");
        assert_eq!(
            entries[0].status,
            crate::manifest::ManifestEntryStatus::Deleted
        );
    }

    #[test]
    fn upgraded_v1_entries_keep_zero_when_rewritten_into_v2() {
        use crate::manifest::ManifestEntryStatus::{Added, Existing};
        let file = NewDataFile {
            file_path: "file://w/t/data/v1.parquet".into(),
            record_count: 1,
            file_size_in_bytes: 1024,
            ..Default::default()
        };
        let bytes = build_manifest_bytes(&[file], &[], 42, 1).unwrap();
        let mut entries = crate::manifest::parse_manifest(&bytes).unwrap();
        let entry = &mut entries[0];
        for seq in [None, Some(0)] {
            for status in [Added, Existing] {
                entry.status = status;
                entry.sequence_number = None;
                entry.file_sequence_number = None;
                materialize_sequences(entry, seq);
                assert_eq!(entry.sequence_number, Some(0));
                assert_eq!(entry.file_sequence_number, Some(0));
            }
        }
    }

    /// A manifest list that lacks the counts (v1, or a writer that omits
    /// them) parses to None. Carrying such a manifest into a v2 list must
    /// write its real counts: zeros say the manifest holds no files, and
    /// a reader that trusts them skips it.
    #[test]
    fn append_fills_the_counts_a_carried_manifest_lacks() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let io = StorageIo::open(&parse_location(&location).unwrap(), None).unwrap();
        let file = |name: &str, rows: i64| NewDataFile {
            file_path: format!("{location}/data/{name}.parquet"),
            record_count: rows,
            file_size_in_bytes: 100,
            ..Default::default()
        };
        let params = |id: i64, carried: Vec<crate::manifest::ManifestListEntry>| SnapshotParams {
            snapshot_id: id,
            timestamp_ms: id,
            parent_snapshot_id: (id > 100).then_some(id - 1),
            last_sequence_number: Some(id - 100),
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: carried,
            deleted_files: Vec::new(),
        };
        let read_list = |written: &WrittenSnapshot| {
            let key = written
                .snapshot
                .manifest_list
                .trim_start_matches(&format!("{location}/"))
                .to_string();
            crate::manifest::parse_manifest_list(&io.get_bytes(&key).unwrap()).unwrap()
        };

        let a = write_snapshot(
            &io,
            &location,
            &[file("a1", 7), file("a2", 5)],
            params(100, Vec::new()),
        )
        .unwrap();
        let mut carried = read_list(&a);
        assert_eq!(carried.len(), 1);
        let known = carried[0].clone();
        assert_eq!(
            (known.added_files_count, known.added_rows_count),
            (Some(2), Some(12))
        );
        carried[0].added_files_count = None;
        carried[0].existing_files_count = None;
        carried[0].deleted_files_count = None;
        carried[0].added_rows_count = None;
        carried[0].existing_rows_count = None;
        carried[0].deleted_rows_count = None;

        let b = write_snapshot(&io, &location, &[file("b1", 3)], params(101, carried)).unwrap();
        let list = read_list(&b);
        assert_eq!(list.len(), 2);
        let again = list
            .iter()
            .find(|e| e.manifest_path == known.manifest_path)
            .unwrap();
        assert_eq!(again, &known, "the carried manifest keeps its real counts");
        assert_eq!(b.snapshot.summary["total-data-files"], "3");
        assert_eq!(b.snapshot.summary["total-records"], "15");
        assert_eq!(a.snapshot.summary["total-data-files"], "2");
        assert_eq!(a.snapshot.summary["total-records"], "12");

        // The zeros an earlier version of this writer stored are recounted.
        let mut zeroed = list;
        for e in &mut zeroed {
            e.added_files_count = Some(0);
            e.existing_files_count = Some(0);
            e.deleted_files_count = Some(0);
            e.added_rows_count = Some(0);
            e.existing_rows_count = Some(0);
            e.deleted_rows_count = Some(0);
        }
        let c = write_snapshot(&io, &location, &[file("c1", 1)], params(102, zeroed)).unwrap();
        let list = read_list(&c);
        assert_eq!(list.len(), 3);
        assert_eq!(
            list.iter()
                .find(|e| e.manifest_path == known.manifest_path)
                .unwrap(),
            &known
        );
        assert_eq!(c.snapshot.summary["total-data-files"], "4");
        assert_eq!(c.snapshot.summary["total-records"], "16");
    }

    #[test]
    fn retained_manifest_counts_include_old_tombstones_and_original_status() {
        use crate::manifest::ManifestEntryStatus::{Added, Deleted, Existing};
        let bytes = build_manifest_bytes(
            &[NewDataFile {
                file_path: "file://w/t/data/retained.parquet".into(),
                record_count: 7,
                file_size_in_bytes: 100,
                ..Default::default()
            }],
            &[],
            42,
            1,
        )
        .unwrap();
        let entries = crate::manifest::parse_manifest(&bytes).unwrap();
        let mixed = [Added, Added, Deleted, Existing].map(|status| {
            let mut e = entries[0].clone();
            e.status = status;
            e
        });
        assert_eq!(manifest_counts(&mixed).unwrap(), [(1, 7), (2, 14), (1, 7)]);
        let mut invalid = mixed;
        invalid[1].data_file.record_count = i64::MAX;
        assert!(manifest_counts(&invalid).is_err());
    }

    /// COW overwrite (M2 slice 28): snapshot B DELETES A's data file and
    /// ADDS a rewritten one. The written manifest carries a DELETED entry
    /// for A's file (path + counts preserved), the manifest-list entry
    /// reports the deletion counts, the summary says operation=overwrite,
    /// and `plan_scan` over the merged metadata sees ONLY the rewrite —
    /// read-your-writes through our own pipeline, A's rows gone.
    #[test]
    fn overwrite_snapshot_deletes_and_replaces() {
        let (_dir, location, io) = local_store();

        // A: one file, rows 1 and 2
        let (_, file_a) = id_file(&io, &location, &[1, 2], 0);
        let file_a_path = file_a.file_path.clone();
        let written_a = write_snapshot(
            &io,
            &location,
            std::slice::from_ref(&file_a),
            SnapshotParams {
                snapshot_id: 200,
                timestamp_ms: 1,
                parent_snapshot_id: None,
                last_sequence_number: Some(0),
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: Vec::new(),
                deleted_files: Vec::new(),
            },
        )
        .unwrap();

        // B: rewrite file (row 2 only) + DELETE A's file
        let (_, file_b) = id_file(&io, &location, &[2], 1);
        let file_b_path = file_b.file_path.clone();
        let deleted = vec![crate::snapshot_write::DeletedDataFile {
            file_path: file_a_path.clone(),
            record_count: file_a.record_count,
            file_size_in_bytes: file_a.file_size_in_bytes,
        }];
        let carried = manifests_of(&io, &location, &written_a.snapshot);
        let written_b = write_snapshot(
            &io,
            &location,
            std::slice::from_ref(&file_b),
            SnapshotParams {
                snapshot_id: 201,
                timestamp_ms: 2,
                parent_snapshot_id: Some(200),
                last_sequence_number: Some(1),
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: carried,
                deleted_files: deleted,
            },
        )
        .unwrap();

        // summary: overwrite operation + deletion counts
        assert_eq!(
            written_b
                .snapshot
                .summary
                .get("operation")
                .map(String::as_str),
            Some("overwrite")
        );
        assert_eq!(
            written_b
                .snapshot
                .summary
                .get("deleted-data-files")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            written_b
                .snapshot
                .summary
                .get("deleted-records")
                .map(String::as_str),
            Some("2")
        );

        // merged metadata: current view sees ONLY the rewrite
        let md = metadata_with_history(
            &location,
            &[(200, &written_a.snapshot), (201, &written_b.snapshot)],
        );
        let plan = crate::scan::plan_scan(&md, None, None, None).unwrap();
        assert_eq!(plan.data_files, 1, "A deleted, only B's rewrite lives");
        assert_eq!(plan.tasks[0].entry.data_file.file_path, file_b_path);
        assert_eq!(plan.total_rows, 1);

        // time travel to A still works (the DELETED entry lives in B's
        // manifest; A's snapshot manifest-list doesn't reference it)
        let plan_a = crate::scan::plan_scan(
            &md,
            Some(&crate::catalog::metadata::SnapshotSelector::Id { value: 200 }),
            None,
            None,
        )
        .unwrap();
        assert_eq!(plan_a.data_files, 1, "pinned A is untouched");
        assert_eq!(plan_a.tasks[0].entry.data_file.file_path, file_a_path);

        // read the rewrite back
        let b_key = file_b_path.trim_start_matches(&format!("{location}/"));
        let mut rows = crate::parquet::ParquetRows::open(&io, b_key, &["id"]).unwrap();
        assert!(rows.advance().unwrap());
        assert_eq!(rows.value(0), crate::parquet::CellValue::Int64(2));
        assert!(!rows.advance().unwrap());
    }
}

#[cfg(test)]
mod carried_count_tests {
    use super::*;
    use crate::manifest::ManifestListEntry;
    use apache_avro::types::Value as V;

    const PARTITIONED: &str = r#"{"type":"record","name":"manifest_entry","fields":[
        {"name":"status","type":"int","field-id":0},
        {"name":"snapshot_id","type":"long","field-id":1},
        {"name":"sequence_number","type":["null","long"],"field-id":3},
        {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
            {"name":"content","type":"int","field-id":134},
            {"name":"file_path","type":"string","field-id":100},
            {"name":"file_format","type":"string","field-id":101},
            {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[
                {"name":"d","type":"int","field-id":1000}]}},
            {"name":"record_count","type":"long","field-id":103},
            {"name":"file_size_in_bytes","type":"long","field-id":104}]}}]}"#;

    fn store() -> (tempfile::TempDir, String, StorageIo) {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let io =
            StorageIo::open(&crate::storage::parse_location(&location).unwrap(), None).unwrap();
        (dir, location, io)
    }
    fn file(location: &str, name: &str, rows: i64) -> NewDataFile {
        NewDataFile {
            file_path: format!("{location}/data/{name}.parquet"),
            record_count: rows,
            file_size_in_bytes: 100,
            ..Default::default()
        }
    }
    fn params(id: i64, carried: Vec<ManifestListEntry>) -> SnapshotParams {
        SnapshotParams {
            snapshot_id: id,
            timestamp_ms: id,
            parent_snapshot_id: (id > 100).then_some(id - 1),
            last_sequence_number: Some(id - 100),
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: carried,
            deleted_files: Vec::new(),
        }
    }

    /// A manifest of one added file, written under a spec with one
    /// identity field `d`.
    fn earlier_spec_manifest(location: &str) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(PARTITIONED).unwrap();
        let mut w = apache_avro::Writer::new(&schema, Vec::new());
        for (key, value) in [
            ("format-version", "2"),
            ("content", "data"),
            ("partition-spec-id", "1"),
            (
                "partition-spec",
                r#"[{"name":"d","transform":"identity","source-id":1,"field-id":1000}]"#,
            ),
        ] {
            w.add_user_metadata(key.to_string(), value).unwrap();
        }
        w.append(V::Record(vec![
            ("status".into(), V::Int(1)),
            ("snapshot_id".into(), V::Long(50)),
            ("sequence_number".into(), V::Union(1, Box::new(V::Long(1)))),
            (
                "data_file".into(),
                V::Record(vec![
                    ("content".into(), V::Int(0)),
                    (
                        "file_path".into(),
                        V::String(format!("{location}/data/p.parquet")),
                    ),
                    ("file_format".into(), V::String("PARQUET".into())),
                    ("partition".into(), V::Record(vec![("d".into(), V::Int(7))])),
                    ("record_count".into(), V::Long(10)),
                    ("file_size_in_bytes".into(), V::Long(100)),
                ]),
            ),
        ]))
        .unwrap();
        w.into_inner().unwrap()
    }

    /// The table's default spec is unpartitioned (id 0); one carried manifest
    /// was written under an earlier spec (id 1) with one identity field.
    #[test]
    fn an_append_counts_a_carried_manifest_of_an_earlier_partitioned_spec() {
        let (_dir, location, io) = store();
        let bytes = earlier_spec_manifest(&location);
        // The bytes are a readable manifest: the plain reader counts its entry.
        assert_eq!(crate::manifest::parse_manifest(&bytes).unwrap().len(), 1);
        io.put_bytes_new("metadata/earlier-spec.avro", bytes.clone())
            .unwrap();
        let entry = |count: Option<i64>, rows: Option<i64>| ManifestListEntry {
            manifest_path: format!("{location}/metadata/earlier-spec.avro"),
            manifest_length: i64::try_from(bytes.len()).unwrap(),
            partition_spec_id: 1,
            content: Some(0),
            added_snapshot_id: 50,
            added_files_count: count,
            existing_files_count: count.map(|_| 0),
            deleted_files_count: count.map(|_| 0),
            added_rows_count: rows,
            existing_rows_count: rows.map(|_| 0),
            deleted_rows_count: rows.map(|_| 0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        };
        // Counts known: carried as it is.
        let known = entry(Some(1), Some(10));
        write_snapshot(
            &io,
            &location,
            &[file(&location, "a", 3)],
            params(101, vec![known.clone()]),
        )
        .unwrap();
        // Counts unknown, or the zeros the earlier writer left: counted
        // from the manifest; the partition header is not compared.
        for carried in [entry(None, None), entry(Some(0), Some(0))] {
            let b = write_snapshot(
                &io,
                &location,
                &[file(&location, "b", 3)],
                params(102, vec![carried]),
            )
            .unwrap();
            let key = b
                .snapshot
                .manifest_list
                .trim_start_matches(&format!("{location}/"))
                .to_string();
            let list = crate::manifest::parse_manifest_list(&io.get_bytes(&key).unwrap()).unwrap();
            assert!(list.contains(&known), "{list:?}");
            assert_eq!(b.snapshot.summary["total-data-files"], "2");
            assert_eq!(b.snapshot.summary["total-records"], "13");
        }
        // One that cannot be read fails the append.
        let mut gone = entry(None, None);
        gone.manifest_path = format!("{location}/metadata/absent.avro");
        assert!(write_snapshot(
            &io,
            &location,
            &[file(&location, "c", 3)],
            params(103, vec![gone])
        )
        .is_err());
        let mut outside = entry(None, None);
        outside.manifest_path = "file:///elsewhere/m.avro".into();
        let error = write_snapshot(
            &io,
            &location,
            &[file(&location, "c", 3)],
            params(103, vec![outside]),
        )
        .err()
        .expect("refused")
        .to_string();
        assert!(
            error.contains("file:///elsewhere/m.avro")
                && error.contains("outside the table location"),
            "{error}"
        );
    }

    /// The entry schema of a v2 manifest of an unpartitioned table, with
    /// `snapshot_id` optional as the Iceberg spec has it for v2.
    const INHERITING: &str = r#"{"type":"record","name":"manifest_entry","fields":[
        {"name":"status","type":"int","field-id":0},
        {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
        {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
        {"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
        {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
            {"name":"content","type":"int","field-id":134},
            {"name":"file_path","type":"string","field-id":100},
            {"name":"file_format","type":"string","field-id":101},
            {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[]}},
            {"name":"record_count","type":"long","field-id":103},
            {"name":"file_size_in_bytes","type":"long","field-id":104}]}}]}"#;

    /// Two ADDED entries leave `snapshot_id` null: it is inherited from the
    /// list entry's `added_snapshot_id` (Iceberg spec, manifest entry
    /// field 1, "Inherited when null").
    #[test]
    fn an_append_counts_a_carried_manifest_that_inherits_its_snapshot_id() {
        let (_dir, location, io) = store();
        let schema = apache_avro::Schema::parse_str(INHERITING).unwrap();
        let mut w = apache_avro::Writer::new(&schema, Vec::new());
        for (key, value) in [
            ("format-version", "2"),
            ("content", "data"),
            ("partition-spec-id", "0"),
            ("partition-spec", "[]"),
        ] {
            w.add_user_metadata(key.to_string(), value).unwrap();
        }
        for (name, rows) in [("p", 10_i64), ("q", 5)] {
            w.append(V::Record(vec![
                ("status".into(), V::Int(1)),
                ("snapshot_id".into(), V::Union(0, Box::new(V::Null))),
                ("sequence_number".into(), V::Union(0, Box::new(V::Null))),
                (
                    "file_sequence_number".into(),
                    V::Union(0, Box::new(V::Null)),
                ),
                (
                    "data_file".into(),
                    V::Record(vec![
                        ("content".into(), V::Int(0)),
                        (
                            "file_path".into(),
                            V::String(format!("{location}/data/{name}.parquet")),
                        ),
                        ("file_format".into(), V::String("PARQUET".into())),
                        ("partition".into(), V::Record(vec![])),
                        ("record_count".into(), V::Long(rows)),
                        ("file_size_in_bytes".into(), V::Long(100)),
                    ]),
                ),
            ]))
            .unwrap();
        }
        let bytes = w.into_inner().unwrap();
        io.put_bytes_new("metadata/inherit.avro", bytes.clone())
            .unwrap();
        let entry = |count: Option<i64>, rows: Option<i64>| ManifestListEntry {
            manifest_path: format!("{location}/metadata/inherit.avro"),
            manifest_length: i64::try_from(bytes.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 50,
            added_files_count: count,
            existing_files_count: count.map(|_| 0),
            deleted_files_count: count.map(|_| 0),
            added_rows_count: rows,
            existing_rows_count: rows.map(|_| 0),
            deleted_rows_count: rows.map(|_| 0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        };
        let known = entry(Some(2), Some(15));
        for carried in [
            entry(None, None),
            entry(Some(0), Some(0)),
            entry(Some(-1), Some(15)),
        ] {
            let b = write_snapshot(
                &io,
                &location,
                &[file(&location, "b", 3)],
                params(102, vec![carried]),
            )
            .unwrap();
            let key = b
                .snapshot
                .manifest_list
                .trim_start_matches(&format!("{location}/"))
                .to_string();
            let list = crate::manifest::parse_manifest_list(&io.get_bytes(&key).unwrap()).unwrap();
            assert!(list.contains(&known), "{list:?}");
            assert_eq!(b.snapshot.summary["total-data-files"], "3");
            assert_eq!(b.snapshot.summary["total-records"], "18");
        }
    }

    /// A carried manifest with usable counts is not fetched: its object
    /// may be absent. One that needs a count and is not a manifest is
    /// refused by name.
    #[test]
    fn a_manifest_with_counts_is_not_read_and_a_bad_one_is_refused_by_name() {
        let (_dir, location, io) = store();
        let entry = |name: &str, count: Option<i64>| ManifestListEntry {
            manifest_path: format!("{location}/metadata/{name}.avro"),
            manifest_length: 5,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 50,
            added_files_count: count,
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(4),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        };
        let b = write_snapshot(
            &io,
            &location,
            &[file(&location, "b", 3)],
            params(102, vec![entry("absent", Some(2))]),
        )
        .unwrap();
        assert_eq!(b.snapshot.summary["total-data-files"], "3");
        io.put_bytes_new("metadata/junk.avro", b"junk!".to_vec())
            .unwrap();
        for name in ["junk", "absent"] {
            let error = write_snapshot(
                &io,
                &location,
                &[file(&location, "c", 3)],
                params(103, vec![entry(name, None)]),
            )
            .err()
            .expect("refused")
            .to_string();
            assert!(
                error.contains(&format!(
                    "cannot count carried manifest {location}/metadata/{name}.avro"
                )),
                "{error}"
            );
        }
    }

    /// A snapshot that cannot be written says why and stores nothing: no
    /// files, a sequence past the last one, a deletion with no manifest to
    /// carry it, and a carried manifest outside the table that an overwrite
    /// would rewrite or an append would recount.
    #[test]
    fn a_refused_snapshot_names_its_reason_and_stores_nothing() {
        let (dir, location, io) = store();
        let outside = |count: Option<i64>| ManifestListEntry {
            manifest_path: "file:///another/metadata/m.avro".into(),
            manifest_length: 5,
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 50,
            added_files_count: count,
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(4),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        };
        let deleting = |carried| SnapshotParams {
            deleted_files: vec![DeletedDataFile {
                file_path: format!("{location}/data/a.parquet"),
                record_count: 3,
                file_size_in_bytes: 100,
            }],
            ..params(102, carried)
        };
        let new = [file(&location, "b", 3)];
        let cases: [(&[NewDataFile], SnapshotParams, &str); 5] = [
            (
                &[],
                params(102, vec![]),
                "write path: no data files in snapshot (empty commits are a no-op)",
            ),
            (
                &new,
                SnapshotParams {
                    last_sequence_number: Some(i64::MAX),
                    ..params(102, vec![])
                },
                "Iceberg snapshot sequence overflow",
            ),
            (
                &[],
                deleting(vec![]),
                "write path: snapshot would reference no manifests (empty commit)",
            ),
            (
                &new,
                deleting(vec![outside(Some(2))]),
                "overwrite commit: carried manifest file:///another/metadata/m.avro is outside the table location",
            ),
            (
                &new,
                params(102, vec![outside(None)]),
                "append commit: carried manifest file:///another/metadata/m.avro needs a recount and is outside the table location",
            ),
        ];
        for (files, params, reason) in cases {
            match write_snapshot(&io, &location, files, params) {
                Err(StorageError::Config(message)) => assert_eq!(message, reason),
                Err(other) => panic!("expected {reason:?}, got {other:?}"),
                Ok(_) => panic!("expected {reason:?}, and a snapshot was written"),
            }
            assert!(!dir.path().join("metadata").exists(), "{reason}");
        }
    }

    /// A list with file counts and no row counts: the earlier writer stored
    /// the rows as zero beside the true file counts.
    #[test]
    fn zero_rows_beside_known_file_counts_are_recounted() {
        let (_dir, location, io) = store();
        let list = |written: &WrittenSnapshot| {
            let key = written
                .snapshot
                .manifest_list
                .trim_start_matches(&format!("{location}/"))
                .to_string();
            crate::manifest::parse_manifest_list(&io.get_bytes(&key).unwrap()).unwrap()
        };
        let a = write_snapshot(
            &io,
            &location,
            &[file(&location, "a1", 7), file(&location, "a2", 5)],
            params(100, Vec::new()),
        )
        .unwrap();
        let mut carried = list(&a);
        carried[0].added_rows_count = Some(0);
        // A list of format v1 has no content field: a data manifest.
        carried[0].content = None;
        let b = write_snapshot(
            &io,
            &location,
            &[file(&location, "b1", 3)],
            params(101, carried),
        )
        .unwrap();
        assert_eq!(list(&b)[0].added_rows_count, Some(12));
        assert_eq!(b.snapshot.summary["total-data-files"], "3");
        assert_eq!(b.snapshot.summary["total-records"], "15");
    }

    /// The totals count live entries of data manifests only: not the
    /// tombstones an overwrite leaves, and not delete manifests.
    #[test]
    fn totals_leave_out_tombstones_and_delete_manifests() {
        let (_dir, location, io) = store();
        let list = |written: &WrittenSnapshot| {
            let key = written
                .snapshot
                .manifest_list
                .trim_start_matches(&format!("{location}/"))
                .to_string();
            crate::manifest::parse_manifest_list(&io.get_bytes(&key).unwrap()).unwrap()
        };
        let a = write_snapshot(
            &io,
            &location,
            &[file(&location, "a1", 7), file(&location, "a2", 5)],
            params(100, Vec::new()),
        )
        .unwrap();
        let mut overwrite = params(101, list(&a));
        overwrite.deleted_files = vec![DeletedDataFile {
            file_path: format!("{location}/data/a1.parquet"),
            record_count: 7,
            file_size_in_bytes: 100,
        }];
        let b = write_snapshot(&io, &location, &[file(&location, "b1", 3)], overwrite).unwrap();
        assert_eq!(b.snapshot.summary["total-data-files"], "2");
        assert_eq!(b.snapshot.summary["total-records"], "8");
        // A delete manifest in the carried list adds nothing to them,
        // and an unknown deleted count is filled like the others.
        let mut carried = list(&b);
        let mut deletes = carried[0].clone();
        deletes.content = Some(1);
        carried.push(deletes);
        for e in &mut carried {
            e.deleted_files_count = None;
        }
        let c = write_snapshot(
            &io,
            &location,
            &[file(&location, "c1", 1)],
            params(102, carried),
        )
        .unwrap();
        assert_eq!(c.snapshot.summary["total-data-files"], "3");
        assert_eq!(c.snapshot.summary["total-records"], "9");
        let rewritten = list(&c)
            .into_iter()
            .find(|e| e.existing_files_count == Some(1) && e.content == Some(0))
            .unwrap();
        assert_eq!(
            (rewritten.deleted_files_count, rewritten.deleted_rows_count),
            (Some(1), Some(7))
        );
    }
}

#[cfg(test)]
mod uncountable_manifest_tests {
    use super::*;
    use crate::manifest::ManifestListEntry;
    use apache_avro::types::Value as V;

    /// The entry schema Iceberg Java writes for a spec with one identity
    /// field on a UUID column: `fixed[16]` with the `uuid` logical type
    /// (`TypeToSchema.UUID_SCHEMA`). FIELD stands for the partition field.
    const ENTRY: &str = r#"{"type":"record","name":"manifest_entry","fields":[
        {"name":"status","type":"int","field-id":0},
        {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
        {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
        {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
            {"name":"content","type":"int","field-id":134},
            {"name":"file_path","type":"string","field-id":100},
            {"name":"file_format","type":"string","field-id":101},
            {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[
                {"name":"u","type":FIELD,"field-id":1000}]}},
            {"name":"record_count","type":"long","field-id":103},
            {"name":"file_size_in_bytes","type":"long","field-id":104}]}}]}"#;
    const PLAIN: &str = r#"{"type":"fixed","name":"uuid_fixed","size":16}"#;
    const UUID: &str = r#"{"type":"fixed","name":"uuid_fixed","size":16,"logicalType":"uuid"}"#;

    /// Avro's long encoding, for the length prefix of the header's schema.
    fn long(n: usize) -> Vec<u8> {
        let mut z = (n as u64) << 1;
        let mut out = Vec::new();
        while z >= 0x80 {
            out.push((z & 0x7f) as u8 | 0x80);
            z >>= 7;
        }
        out.push(u8::try_from(z).unwrap());
        out
    }

    /// Each value is refused. The library fails on the first; the second
    /// it decodes with a record count of 15, and the value's type refuses it.
    #[test]
    fn a_carried_manifest_with_a_uuid_partition_field_is_not_counted() {
        uuid_case(7, 10);
        uuid_case(0x20, 1935);
    }

    /// A manifest with one entry whose partition value is a UUID that
    /// starts with `first`, under the header Iceberg Java writes for it.
    fn uuid_manifest(location: &str, first: u8, rows: i64) -> Vec<u8> {
        // Encode the entry with the fixed field undecorated, then put the
        // schema text another engine writes into the header: the entry
        // bytes are the same for both.
        let plain = apache_avro::Schema::parse_str(&ENTRY.replace("FIELD", PLAIN)).unwrap();
        let mut w = apache_avro::Writer::new(&plain, Vec::new());
        for (key, value) in [
            ("format-version", "2"),
            ("content", "data"),
            ("partition-spec-id", "1"),
            (
                "partition-spec",
                r#"[{"name":"u","transform":"identity","source-id":1,"field-id":1000}]"#,
            ),
        ] {
            w.add_user_metadata(key.to_string(), value).unwrap();
        }
        w.append(V::Record(vec![
            ("status".into(), V::Int(1)),
            ("snapshot_id".into(), V::Union(1, Box::new(V::Long(50)))),
            ("sequence_number".into(), V::Union(1, Box::new(V::Long(1)))),
            (
                "data_file".into(),
                V::Record(vec![
                    ("content".into(), V::Int(0)),
                    (
                        "file_path".into(),
                        V::String(format!("{location}/data/p.parquet")),
                    ),
                    ("file_format".into(), V::String("PARQUET".into())),
                    (
                        "partition".into(),
                        V::Record(vec![(
                            "u".into(),
                            V::Fixed(16, {
                                let mut u = vec![7; 16];
                                u[0] = first;
                                u
                            }),
                        )]),
                    ),
                    ("record_count".into(), V::Long(rows)),
                    ("file_size_in_bytes".into(), V::Long(100)),
                ]),
            ),
        ]))
        .unwrap();
        let bytes = w.into_inner().unwrap();
        let old = serde_json::to_string(&plain).unwrap();
        let new = ENTRY.replace("FIELD", UUID);
        let mut needle = long(old.len());
        needle.extend_from_slice(old.as_bytes());
        let at = bytes
            .windows(needle.len())
            .position(|window| window == needle.as_slice())
            .expect("the schema in the header");
        let mut manifest = bytes[..at].to_vec();
        manifest.extend(long(new.len()));
        manifest.extend_from_slice(new.as_bytes());
        manifest.extend_from_slice(&bytes[at + needle.len()..]);
        manifest
    }

    fn uuid_case(first: u8, rows: i64) {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let io =
            StorageIo::open(&crate::storage::parse_location(&location).unwrap(), None).unwrap();

        let manifest = uuid_manifest(&location, first, rows);

        io.put_bytes_new("metadata/uuid-spec.avro", manifest.clone())
            .unwrap();
        // A scan refuses the same bytes for the same reason.
        let scan = crate::manifest::parse_manifest(&manifest)
            .expect_err("a scan refuses it")
            .to_string();
        assert!(
            scan.contains("uuid") && scan.contains("which this build cannot decode"),
            "{scan}"
        );
        let entry = |count: Option<i64>| ManifestListEntry {
            manifest_path: format!("{location}/metadata/uuid-spec.avro"),
            manifest_length: i64::try_from(manifest.len()).unwrap(),
            partition_spec_id: 1,
            content: Some(0),
            added_snapshot_id: 50,
            added_files_count: count,
            existing_files_count: count.map(|_| 0),
            deleted_files_count: count.map(|_| 0),
            added_rows_count: Some(rows),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(1),
            min_sequence_number: Some(1),
        };
        let append = |carried: Vec<ManifestListEntry>| {
            write_snapshot(
                &io,
                &location,
                &[NewDataFile {
                    file_path: format!("{location}/data/b.parquet"),
                    record_count: 3,
                    file_size_in_bytes: 100,
                    ..Default::default()
                }],
                SnapshotParams {
                    snapshot_id: 102,
                    timestamp_ms: 102,
                    parent_snapshot_id: Some(101),
                    last_sequence_number: Some(2),
                    schema_id: Some(0),
                    partition_spec_id: 0,
                    carried_manifests: carried,
                    deleted_files: Vec::new(),
                },
            )
        };
        // Counts known: carried unread.
        append(vec![entry(Some(1))]).unwrap();
        // File counts unknown (a list in the naming of Iceberg Java before
        // 1.5.0): refused, where the writer before this count carried it.
        let error = append(vec![entry(None)])
            .err()
            .expect("refused")
            .to_string();
        assert!(
            error.contains("cannot count carried manifest")
                && error.contains("metadata/uuid-spec.avro: storage decode error: manifest entry")
                && error.contains("uuid")
                && error.contains("which this build cannot decode"),
            "{error}"
        );
    }
}

#[cfg(test)]
mod older_list_names_tests {
    use super::*;
    use crate::storage::parse_location;
    use apache_avro::types::Value as V;

    /// A v2 manifest list as Iceberg Java 1.2.1 names its fields: the three
    /// file counts are `added_data_files_count` and so on (field ids 504-506).
    const LEGACY_LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
        {"name":"manifest_path","type":"string","field-id":500},
        {"name":"manifest_length","type":"long","field-id":501},
        {"name":"partition_spec_id","type":"int","field-id":502},
        {"name":"content","type":"int","field-id":517},
        {"name":"sequence_number","type":"long","field-id":515},
        {"name":"min_sequence_number","type":"long","field-id":516},
        {"name":"added_snapshot_id","type":"long","field-id":503},
        {"name":"added_data_files_count","type":"int","field-id":504},
        {"name":"existing_data_files_count","type":"int","field-id":505},
        {"name":"deleted_data_files_count","type":"int","field-id":506},
        {"name":"added_rows_count","type":"long","field-id":512},
        {"name":"existing_rows_count","type":"long","field-id":513},
        {"name":"deleted_rows_count","type":"long","field-id":514}
    ]}"#;

    #[test]
    fn file_counts_under_their_older_names_are_read_and_the_manifest_is_not_fetched() {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let io = StorageIo::open(&parse_location(&location).unwrap(), None).unwrap();
        let file = |name: &str, rows: i64| NewDataFile {
            file_path: format!("{location}/data/{name}.parquet"),
            record_count: rows,
            file_size_in_bytes: 100,
            ..Default::default()
        };
        let manifest = build_manifest_bytes(&[file("a1", 7), file("a2", 5)], &[], 100, 1).unwrap();
        io.put_bytes_new("metadata/java.avro", manifest.clone())
            .unwrap();
        let schema = apache_avro::Schema::parse_str(LEGACY_LIST).unwrap();
        let mut w = apache_avro::Writer::new(&schema, Vec::new());
        w.add_user_metadata("format-version".to_string(), "2")
            .unwrap();
        w.append(V::Record(vec![
            (
                "manifest_path".into(),
                V::String(format!("{location}/metadata/java.avro")),
            ),
            (
                "manifest_length".into(),
                V::Long(i64::try_from(manifest.len()).unwrap()),
            ),
            ("partition_spec_id".into(), V::Int(0)),
            ("content".into(), V::Int(0)),
            ("sequence_number".into(), V::Long(1)),
            ("min_sequence_number".into(), V::Long(1)),
            ("added_snapshot_id".into(), V::Long(100)),
            ("added_data_files_count".into(), V::Int(2)),
            ("existing_data_files_count".into(), V::Int(0)),
            ("deleted_data_files_count".into(), V::Int(0)),
            ("added_rows_count".into(), V::Long(12)),
            ("existing_rows_count".into(), V::Long(0)),
            ("deleted_rows_count".into(), V::Long(0)),
        ]))
        .unwrap();
        let list = crate::manifest::parse_manifest_list(&w.into_inner().unwrap()).unwrap();
        assert_eq!(
            [
                list[0].added_files_count,
                list[0].existing_files_count,
                list[0].deleted_files_count
            ],
            [Some(2), Some(0), Some(0)],
            "the counts the list holds under their older names are read"
        );
        assert_eq!(list[0].added_rows_count, Some(12));
        let params = |id: i64, carried| SnapshotParams {
            snapshot_id: id,
            timestamp_ms: id,
            parent_snapshot_id: Some(id - 1),
            last_sequence_number: Some(id - 100),
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: carried,
            deleted_files: Vec::new(),
        };
        let b =
            write_snapshot(&io, &location, &[file("b1", 3)], params(101, list.clone())).unwrap();
        assert_eq!(b.snapshot.summary["total-data-files"], "3");
        assert_eq!(b.snapshot.summary["total-records"], "15");
        // Nothing needs a count, so the manifest is not fetched: the
        // append succeeds without its object.
        std::fs::remove_file(dir.path().join("metadata/java.avro")).unwrap();
        let c = write_snapshot(&io, &location, &[file("b2", 3)], params(101, list)).unwrap();
        assert_eq!(c.snapshot.summary["total-data-files"], "3");
    }
}
