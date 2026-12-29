//! Keeps the manifest count of a snapshot bounded: a commit leaves out the
//! carried manifests without a live file, and replaces many small ones by
//! one. The rules and the table properties are those of Iceberg's own writer
//! (`MergingSnapshotProducer`, `ManifestMergeManager`), with one difference:
//! a commit reads at most `BATCH_MAX` manifests for each of the two steps, so
//! that a table with a long backlog is caught up over several commits.
//!
//! Both steps lose the DELETED entries of earlier snapshots. That is right
//! for an entry that was marked where the file was listed. The first version
//! of this writer put it into another manifest instead, and the unbound
//! planner still hides the file by it (module 08, "Legacy heads and restored
//! files"). A manifest that holds such a tombstone stays as it is.
//!
//! The second step takes the manifests this commit wrote again too, as
//! Iceberg's writer does: what a snapshot deletes is then told by the
//! merged manifest, which keeps the deletions of that snapshot. Unlike
//! Iceberg's, it leaves one that the commit left without a live file as it
//! is, for the next commit to leave out, and only counts it.

use std::collections::{BTreeMap, BTreeSet};

use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{avro_field, materialize_sequences};
use crate::catalog::metadata::{FormatVersion, PartitionSpec};
use crate::manifest::encode::{build_manifest_bytes_entries_with_header, ManifestHeader};
use crate::manifest::{ManifestEntry, ManifestEntryStatus, ManifestListEntry, ManifestReadProfile};
use crate::reuse::PG_DATALAKE_MANIFEST_VALIDATION_MAX as READ_WIDTH;
use crate::storage::{StorageError, StorageIo};

/// The most manifests one commit reads to retire them, or to merge them.
const BATCH_MAX: usize = 256;

/// How long one attempt of a commit reads for the two steps together. What it
/// could not read in time is left to a later commit. Nothing interrupts a
/// statement while it commits, so this is short.
pub(super) const READ_BUDGET: Duration = Duration::from_secs(2);

/// The time a commit gives the two steps. The tests that commit take a long
/// one: a loaded machine must not decide what they merge.
pub(super) fn commit_read_budget() -> Duration {
    if cfg!(test) {
        Duration::from_secs(600)
    } else {
        READ_BUDGET
    }
}

/// When and into what size to merge, from the table's properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MergePolicy {
    enabled: bool,
    min_count: usize,
    target_bytes: u64,
}

impl MergePolicy {
    /// Iceberg's names and defaults, and its reading of a boolean: anything
    /// but `true` is false. A value that is not a number is the default: a
    /// wrong property must not stop the table's writes.
    pub(super) fn of(properties: &BTreeMap<String, String>) -> Self {
        let number = |name: &str, default: u64| {
            properties
                .get(name)
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(default)
        };
        Self {
            enabled: properties
                .get("commit.manifest-merge.enabled")
                .is_none_or(|v| v.eq_ignore_ascii_case("true")),
            min_count: usize::try_from(number("commit.manifest.min-count-to-merge", 100))
                .unwrap_or(usize::MAX)
                .max(2),
            target_bytes: number("commit.manifest.target-size-bytes", 8 * 1024 * 1024),
        }
    }

    /// The batch to merge, as positions in `sizes` (oldest first), or none.
    /// Bins are packed from the newest manifest back, so the one that is not
    /// full is the oldest. The newest bin is what each commit adds to: it
    /// waits for `min_count`, with `pending` manifests of this commit counted
    /// in. An older one waits for nothing. Of a longer bin the oldest
    /// `BATCH_MAX` go first.
    fn batch(&self, sizes: &[u64], pending: usize) -> Option<std::ops::Range<usize>> {
        if !self.enabled {
            return None;
        }
        let mut end = sizes.len();
        while end > 0 {
            let mut start = end - 1;
            let mut bytes = sizes[start];
            while start > 0 {
                let sum = bytes.saturating_add(sizes[start - 1]);
                if sum > self.target_bytes {
                    break;
                }
                bytes = sum;
                start -= 1;
            }
            let newest = end == sizes.len();
            let wanted = if newest {
                self.min_count.saturating_sub(pending).max(2)
            } else {
                2
            };
            if end - start >= wanted {
                return Some(start..end.min(start + BATCH_MAX));
            }
            end = start;
        }
        None
    }
}

/// What the snapshot under construction is.
#[derive(Clone, Copy)]
pub(super) struct Target<'a> {
    pub(super) bodies: Option<&'a super::overwrite::Bodies>,
    pub(super) location: &'a str,
    pub(super) key_prefix: &'a str,
    pub(super) snapshot_id: i64,
    pub(super) sequence: i64,
    pub(super) header: ManifestHeader<'a>,
}

impl Target<'_> {
    fn key(&self, path: &str) -> Option<String> {
        let rel = path.strip_prefix(self.location)?.strip_prefix('/')?;
        Some(if self.key_prefix.is_empty() {
            rel.to_string()
        } else {
            format!("{}/{rel}", self.key_prefix)
        })
    }

    /// Where a manifest is, and how long its list says it is.
    fn object(&self, manifest: &ManifestListEntry) -> Option<(String, u64)> {
        let length = u64::try_from(manifest.manifest_length).ok()?;
        Some((self.key(&manifest.manifest_path)?, length))
    }

    /// Preserve the caller's slot order, deadline and declared byte limit.
    /// An unanswered optional read leaves the original manifest in place.
    fn read<T>(
        &self,
        io: &StorageIo,
        carried: &[ManifestListEntry],
        indices: &[usize],
        end: Instant,
        decode: impl Fn(&[u8], &ManifestListEntry) -> T,
    ) -> Result<Vec<Option<T>>, StorageError> {
        let complete = |bytes: &[u8], item: &ManifestListEntry| {
            super::checked_manifest_body(bytes, item)
                .ok()
                .map(|body| decode(body, item))
        };
        let mut answers: Vec<_> = indices.iter().map(|_| None).collect();
        let mut slots = Vec::new();
        let mut objects = Vec::new();
        for (slot, &index) in indices.iter().enumerate() {
            if Instant::now() >= end {
                break;
            }
            let item = &carried[index];
            let Some(object) = self.object(item) else {
                continue;
            };
            if let Some(bytes) = self.bodies.and_then(|b| b.get(&item.manifest_path)) {
                answers[slot] = complete(bytes, item);
            } else {
                slots.push(slot);
                objects.push(object);
            }
        }
        if !objects.is_empty() {
            let left = end.saturating_duration_since(Instant::now());
            let fetched = io.read_many(&objects, READ_WIDTH, left, |n, bytes| {
                complete(&bytes, &carried[indices[slots[n]]])
            })?;
            for (slot, answer) in slots.into_iter().zip(fetched) {
                answers[slot] = answer.flatten();
            }
        }
        Ok(answers)
    }

    /// A manifest of data files of the current spec inside the table: one
    /// that an earlier snapshot wrote, or one that this commit wrote again
    /// and that still has a live file. One it left without a live file
    /// stays as it is and goes with the next commit, and its deletions with
    /// it: in a merged manifest they would stay for as long as that one.
    fn may_merge(&self, manifest: &ManifestListEntry) -> bool {
        manifest.content.unwrap_or(0) == 0
            && manifest.partition_spec_id == self.header.spec_id
            && !self.spent_here(manifest)
            && self.object(manifest).is_some()
    }

    /// A manifest this commit wrote again and left without a live file.
    fn spent_here(&self, manifest: &ManifestListEntry) -> bool {
        manifest.added_snapshot_id == self.snapshot_id
            && manifest.added_files_count == Some(0)
            && manifest.existing_files_count == Some(0)
    }
}

/// Whether a deletion is a tombstone of the first writer, for a file that
/// another manifest lists. It has the sequence of the commit that deleted the
/// file, which is the manifest's, and no file sequence. A deletion where the
/// file was listed keeps the file's sequence, which is an earlier one: a
/// snapshot does not delete what it adds. Iceberg's own writer left out the
/// file sequence too, before 1.1.0. Sequence zero is of format v1, and older
/// than any writer of ours.
fn is_tombstone(sequence: Option<i64>, file_sequence: Option<i64>, manifest: i64) -> bool {
    manifest != 0 && file_sequence.is_none() && sequence.is_none_or(|n| n >= manifest)
}

/// The entries of one manifest as the merged manifest records them. None if
/// the manifest has to stay.
///
/// A live file of an earlier snapshot is EXISTING with the sequence numbers
/// it had inherited. A file the snapshot that merges added stays ADDED, as
/// in Iceberg's writer: the manifest then still tells what the snapshot
/// added. A deletion of an earlier snapshot is left out, as Iceberg's writer
/// leaves it out. A deletion of the snapshot that merges stays as it is,
/// since it is the record of what the snapshot deleted. The merged manifest
/// has the sequence of the manifest the deletion was in, and a planner tells
/// what a deletion hides by that sequence, so it hides the same files there.
/// A file with a row count below zero is not valid, and its manifest stays.
/// So does one with a deletion of this snapshot that has no data sequence.
fn survivors(
    bytes: &[u8],
    manifest: &ManifestListEntry,
    snapshot_id: i64,
) -> Option<Vec<ManifestEntry>> {
    let spec = PartitionSpec {
        spec_id: manifest.partition_spec_id,
        fields: Vec::new(),
    };
    let (entries, _) = ManifestReadProfile::new(FormatVersion::V2, true)
        .entries(bytes, manifest, &spec)
        .ok()?;
    let own = manifest.sequence_number.unwrap_or(0);
    let mut out = Vec::with_capacity(entries.len());
    for mut entry in entries {
        // The list counts rows by status, and cannot count these.
        if entry.data_file.record_count < 0 {
            return None;
        }
        if entry.status == ManifestEntryStatus::Deleted {
            // A tombstone of the first writer hides a file that another
            // manifest may still list: its manifest stays as it is.
            if is_tombstone(entry.sequence_number, entry.file_sequence_number, own) {
                return None;
            }
            if entry.snapshot_id == snapshot_id {
                // A commit records a deletion with the file's data sequence.
                entry.sequence_number?;
                out.push(entry);
            }
            continue;
        }
        materialize_sequences(&mut entry, manifest.sequence_number);
        // Without one it would inherit another sequence from its new manifest.
        entry.sequence_number?;
        // Until #304 this writer stored the file's ordinal here. The planner
        // takes one later than the manifest for unknown. The manifest it
        // moves to is later, so there it would pass for a sequence, and a
        // file that a tombstone hides for one added again.
        entry.file_sequence_number = entry.file_sequence_number.filter(|n| *n <= own);
        // Adds of this snapshot are still adds. Every other live file is
        // existing in the merged manifest, as in Iceberg's writer.
        let added = entry.status == ManifestEntryStatus::Added && entry.snapshot_id == snapshot_id;
        entry.status = if added {
            ManifestEntryStatus::Added
        } else {
            ManifestEntryStatus::Existing
        };
        out.push(entry);
    }
    Some(out)
}

/// Whether a manifest holds nothing but deletions that a later snapshot need
/// not repeat. It decides for a manifest of any partition spec, and does not
/// trust the counts of the list.
fn is_spent(bytes: &[u8], manifest: &ManifestListEntry) -> Result<bool, StorageError> {
    use apache_avro::types::Value as V;
    let reader = apache_avro::Reader::new(bytes)
        .map_err(|e| StorageError::Decode(format!("manifest avro: {e}")))?;
    let marker = crate::manifest::misread_marker(reader.writer_schema())?;
    let own = manifest.sequence_number.unwrap_or(0);
    for value in reader {
        let value = crate::manifest::checked_entry(marker.as_deref(), value)?;
        let long = |name| match avro_field(&value, name) {
            Some(V::Long(n)) => Some(*n),
            Some(V::Int(n)) => Some(i64::from(*n)),
            _ => None,
        };
        if long("status") != Some(ManifestEntryStatus::Deleted as i64)
            || is_tombstone(long("sequence_number"), long("file_sequence_number"), own)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Both steps, which read for at most `budget` together.
pub(super) fn shorten(
    io: &StorageIo,
    carried: &mut Vec<ManifestListEntry>,
    pending: usize,
    policy: MergePolicy,
    target: Target<'_>,
    budget: Duration,
) -> Result<Option<Merged>, StorageError> {
    let end = Instant::now() + budget;
    retire_dead(io, carried, target, end)?;
    merge_one_batch(io, carried, pending, policy, target, end)
}

/// Leave out the carried manifests without a live file. One that this very
/// snapshot wrote stays: it records what the snapshot deleted. So does one
/// with a tombstone, or that cannot be read to tell. The counts of `carried`
/// must be known.
fn retire_dead(
    io: &StorageIo,
    carried: &mut Vec<ManifestListEntry>,
    target: Target<'_>,
    end: Instant,
) -> Result<(), StorageError> {
    let at: Vec<usize> = carried
        .iter()
        .enumerate()
        .filter(|(_, m)| {
            m.added_files_count == Some(0)
                && m.existing_files_count == Some(0)
                && m.added_snapshot_id != target.snapshot_id
        })
        .filter_map(|(i, m)| target.object(m).map(|_| i))
        .take(BATCH_MAX)
        .collect();
    let spent = target.read(io, carried, &at, end, |bytes, item| {
        is_spent(bytes, item).unwrap_or(false)
    })?;
    let spent: BTreeSet<usize> = at
        .into_iter()
        .zip(spent)
        .filter(|(_, spent)| *spent == Some(true))
        .map(|(i, _)| i)
        .collect();
    remove(carried, &spent);
    Ok(())
}

fn remove(carried: &mut Vec<ManifestListEntry>, positions: &BTreeSet<usize>) {
    let mut index = 0;
    carried.retain(|_| {
        index += 1;
        !positions.contains(&(index - 1))
    });
}

/// A manifest that is in the new list and has to be stored before it.
pub(super) struct Merged {
    pub(super) key: String,
    pub(super) bytes: Vec<u8>,
    /// How many manifests it replaced.
    pub(super) replaced: usize,
}

/// Replace one batch of `carried` by a manifest of its live files and of
/// the deletions of this snapshot, at the place of the oldest one. `pending`
/// is how many manifests the commit still adds to the list. Those it wrote
/// again and left without a live file are in the list too, and count with
/// them towards the merge count.
///
/// Merging changes no row, so a manifest that has to stay is no reason to
/// refuse a commit: the batch is chosen again without it. At `end`, or at the
/// read limit, what was read is merged, however few: a slow store must not
/// have each commit read the same manifests for nothing. An error of the
/// store is returned.
fn merge_one_batch(
    io: &StorageIo,
    carried: &mut Vec<ManifestListEntry>,
    pending: usize,
    policy: MergePolicy,
    target: Target<'_>,
    end: Instant,
) -> Result<Option<Merged>, StorageError> {
    let mut eligible: Vec<usize> = (0..carried.len())
        .filter(|&i| target.may_merge(&carried[i]))
        .collect();
    let pending = pending + carried.iter().filter(|m| target.spent_here(m)).count();
    let mut read: BTreeMap<usize, Vec<ManifestEntry>> = BTreeMap::new();
    let mut reads = 0;
    let mut batch = loop {
        let sizes: Vec<u64> = eligible
            .iter()
            .map(|&i| u64::try_from(carried[i].manifest_length).unwrap_or(u64::MAX))
            .collect();
        let Some(batch) = policy.batch(&sizes, pending) else {
            return Ok(None);
        };
        let batch: Vec<usize> = eligible[batch].to_vec();
        let missing: Vec<usize> = batch
            .iter()
            .copied()
            .filter(|i| !read.contains_key(i))
            .collect();
        if missing.is_empty() {
            break batch;
        }
        if reads + missing.len() > BATCH_MAX {
            // Enough was read for this commit.
            break batch;
        }
        reads += missing.len();
        let answers = target.read(io, carried, &missing, end, |bytes, item| {
            survivors(bytes, item, target.snapshot_id)
        })?;
        for (i, answer) in missing.into_iter().zip(answers) {
            if let Some(entries) = answer.flatten() {
                read.insert(i, entries);
            } else {
                eligible.retain(|&e| e != i);
            }
        }
        if Instant::now() >= end {
            break batch;
        }
    };
    batch.retain(|i| read.contains_key(i));
    if batch.len() < 2 {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for i in &batch {
        entries.extend(read.remove(i).unwrap_or_default());
    }
    let Ok(bytes) = build_manifest_bytes_entries_with_header(&entries, Some(target.header)) else {
        return Ok(None);
    };

    // Files and rows by status: EXISTING, ADDED, DELETED. The list must
    // report exact counts for the manifest it names. Rows it cannot count
    // are no reason to refuse the commit: nothing is merged.
    let mut counts = [(0_i64, 0_i64); 3];
    let mut min_sequence = target.sequence;
    for entry in &entries {
        let (files, rows) = &mut counts[entry.status as usize];
        *files += 1;
        let Some(sum) = rows.checked_add(entry.data_file.record_count) else {
            return Ok(None);
        };
        *rows = sum;
        if entry.status != ManifestEntryStatus::Deleted {
            min_sequence = min_sequence.min(entry.sequence_number.unwrap_or(0));
        }
    }
    let [existing, added, deleted] = counts;
    let path = format!("{}/metadata/{}-mm0.avro", target.location, Uuid::new_v4());
    let key = target
        .key(&path)
        .ok_or_else(|| StorageError::Config("merged manifest outside the table".into()))?;
    let entry = ManifestListEntry {
        manifest_path: path,
        manifest_length: crate::num::recorded(bytes.len(), "manifest length")?,
        partition_spec_id: target.header.spec_id,
        content: Some(0),
        added_snapshot_id: target.snapshot_id,
        added_files_count: Some(added.0),
        existing_files_count: Some(existing.0),
        deleted_files_count: Some(deleted.0),
        added_rows_count: Some(added.1),
        existing_rows_count: Some(existing.1),
        deleted_rows_count: Some(deleted.1),
        sequence_number: Some(target.sequence),
        min_sequence_number: Some(min_sequence),
    };
    let place = batch[0];
    let replaced = batch.len();
    remove(carried, &batch.into_iter().collect());
    carried.insert(place, entry);
    Ok(Some(Merged {
        key,
        bytes,
        replaced,
    }))
}

#[cfg(test)]
mod tests;
