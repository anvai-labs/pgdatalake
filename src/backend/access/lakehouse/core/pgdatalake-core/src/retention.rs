//! What a table still references, and what a listing holds beyond it
//! (specs/lakehouse/modules/retention.md, "Maintenance" step 2 and
//! "Publication and orphan removal").
//!
//! Read-only. Nothing here deletes, takes a key or commits. The answer is
//! complete or it is an error: an unreadable snapshot, manifest list or
//! manifest, a manifest that is not the length or does not hold the counts
//! its list declares, a path outside the table's location and a key whose
//! spelling could differ between a manifest and a listing each refuse the
//! whole table. Absence is never inferred from a failed read.
//!
//! A host capability: the Reader build does not carry it.

use std::collections::{BTreeMap, BTreeSet};

use anvai_io_contracts::metadata::{PartitionSpec, TableMetadata};

use crate::manifest::{ManifestEntryStatus, ManifestListEntry, ManifestReadProfile};
use crate::read_root::ensure_within_table_root;
use crate::storage::{
    expand_metadata_bounded, parse_location, ListedObject, Location, S3Options, StorageError,
    StorageIo,
};

/// Every object a table's metadata references, by canonical URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reachable {
    /// The table's location, as its metadata gives it.
    pub location: String,
    pub objects: BTreeSet<String>,
    pub snapshots: usize,
    pub manifest_lists: usize,
    pub manifests: usize,
}

/// One object under a table's location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableObject {
    pub uri: String,
    pub size: u64,
    pub last_modified_ms: i64,
}

/// What a walk may hold. Above either bound the table is refused, as a
/// listing over its limit is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalkLimits {
    /// The table metadata file, after decompression.
    pub metadata_bytes: usize,
    /// Distinct objects the table references.
    pub objects: usize,
}

fn refuse(what: impl Into<String>) -> StorageError {
    StorageError::Decode(what.into())
}

/// `location` in the one spelling, or a refusal if its own key is not plain.
fn canonical_location(location: &str) -> Result<String, StorageError> {
    let not_plain = || refuse(format!("{location} is not a plain table location"));
    match parse_location(location)? {
        Location::S3 { bucket, key } => {
            if key.is_empty() {
                return Err(refuse(format!("{location} is a whole bucket, not a table")));
            }
            if !StorageIo::key_is_plain(&key) {
                return Err(not_plain());
            }
            Ok(format!("s3://{bucket}/{key}"))
        }
        Location::Local { root } => match root.strip_prefix('/') {
            Some(relative) if !relative.is_empty() && StorageIo::key_is_plain(relative) => {
                Ok(format!("file://{root}"))
            }
            _ => Err(not_plain()),
        },
        Location::Http { .. } => Err(refuse(format!("{location} is not a table location"))),
    }
}

/// The one spelling this module compares objects by. `uri` must name an
/// object strictly under `location`, and its key must be one the provider
/// receives as written.
fn canonical(uri: &str, location: &str) -> Result<String, StorageError> {
    ensure_within_table_root(uri, location)?;
    let spelled_twice = || {
        refuse(format!(
            "{uri} has a key that a listing could spell differently"
        ))
    };
    // The location parser drops trailing delimiters; an object key that
    // ends in one is another object.
    if uri.ends_with('/') {
        return Err(spelled_twice());
    }
    let spelled = match parse_location(uri)? {
        Location::S3 { bucket, key } => {
            if key.is_empty() || !StorageIo::key_is_plain(&key) {
                return Err(spelled_twice());
            }
            format!("s3://{bucket}/{key}")
        }
        Location::Local { root } => match root.strip_prefix('/') {
            Some(relative) if !relative.is_empty() && StorageIo::key_is_plain(relative) => {
                format!("file://{root}")
            }
            _ => return Err(spelled_twice()),
        },
        Location::Http { .. } => return Err(refuse(format!("{uri} is not a table object"))),
    };
    if spelled == canonical_location(location)? {
        return Err(refuse(format!(
            "{uri} is the table location, not an object"
        )));
    }
    Ok(spelled)
}

/// The paths table metadata names outside its snapshots.
#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct NamedFiles {
    #[serde(default)]
    metadata_log: Vec<LoggedMetadata>,
    #[serde(default)]
    statistics: Vec<StatisticsFile>,
    #[serde(default)]
    partition_statistics: Vec<StatisticsFile>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct LoggedMetadata {
    metadata_file: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct StatisticsFile {
    statistics_path: String,
}

/// Per-walk observations, independent of what the first list claimed.
/// Repeated references must agree on the context used to decode the body.
struct ManifestFacts {
    bytes: usize,
    counts: [i64; 3],
    spec: i32,
    content: i32,
    sequence: Option<i64>,
    added_by: i64,
}

impl ManifestFacts {
    fn observe(
        entry: &ManifestListEntry,
        bytes: usize,
        statuses: impl Iterator<Item = ManifestEntryStatus>,
    ) -> Self {
        let mut counts = [0; 3];
        for status in statuses {
            counts[status as usize] += 1;
        }
        Self {
            bytes,
            counts,
            spec: entry.partition_spec_id,
            content: entry.content.unwrap_or(0),
            sequence: entry.sequence_number,
            added_by: entry.added_snapshot_id,
        }
    }

    /// An Avro body cut between blocks can still parse. Require the exact
    /// length and at least the declared count for each status. Older lists
    /// from before #618 recorded unknown counts as zero.
    fn check(
        &mut self,
        entry: &ManifestListEntry,
        strict_sequence: bool,
    ) -> Result<(), StorageError> {
        let differs = |what: &str| {
            refuse(format!(
                "manifest {} does not hold the {what} its manifest list declares",
                entry.manifest_path
            ))
        };
        if i64::try_from(self.bytes).ok() != Some(entry.manifest_length) {
            return Err(differs("length"));
        }
        if self.spec != entry.partition_spec_id
            || self.content != entry.content.unwrap_or(0)
            || (strict_sequence && self.sequence != entry.sequence_number)
            || self
                .sequence
                .zip(entry.sequence_number)
                .is_some_and(|(a, b)| a != b)
            || self.added_by != entry.added_snapshot_id
        {
            return Err(differs("decoding context"));
        }
        // Legacy lists may omit the sequence. Keep the first explicit
        // value so a missing declaration cannot hide a later contradiction.
        self.sequence = self.sequence.or(entry.sequence_number);
        for (declared, status, what) in [
            (
                entry.added_files_count,
                ManifestEntryStatus::Added,
                "added files",
            ),
            (
                entry.existing_files_count,
                ManifestEntryStatus::Existing,
                "existing files",
            ),
            (
                entry.deleted_files_count,
                ManifestEntryStatus::Deleted,
                "deleted files",
            ),
        ] {
            if declared.is_some_and(|count| self.counts[status as usize] < count) {
                return Err(differs(what));
            }
        }
        Ok(())
    }
}

/// Walk the metadata at `metadata_location`: the metadata file itself, the
/// earlier metadata files its log retains, its statistics files, and for
/// every snapshot its manifest list, every manifest that list names and
/// every file path those manifests carry, whatever the entry's status and
/// whatever the file's content (data, position or equality deletes, a
/// deletion vector's Puffin file).
///
/// An entry marked deleted still names its file here. That errs toward
/// keeping: removing what an expired snapshot alone referenced is the
/// expiry's decision, never an orphan pass's.
///
/// Manifests are read as a scan reads them, with the table's format version
/// and the list entry, so the two never disagree on what a manifest holds.
///
/// `fetch` returns the WHOLE object at a URI or fails; each manifest list
/// and each manifest is fetched once. A manifest is checked against the
/// length and counts its list declares. Nothing in table metadata declares
/// a manifest list's length, so the caller's `fetch` must itself refuse a
/// body shorter than the length the provider reported for the object.
///
/// # Errors
///
/// Returns `StorageError::Config` when the metadata exceeds
/// `limits.metadata_bytes` or names more than `limits.objects` objects, or when
/// the table's location or a path the metadata names is not a location
/// [`parse_location`] accepts. Returns `StorageError::Decode` when the metadata
/// does not decode, when a path it names parses and is not a plainly spelled
/// object under the table's location, when a manifest names a partition spec
/// the metadata lacks, or when a manifest list or a manifest does not decode,
/// or a manifest disagrees with the length and counts its list declares.
/// Returns the error of `fetch` unchanged.
pub fn reachable_objects(
    metadata_bytes: &[u8],
    metadata_location: &str,
    limits: WalkLimits,
    fetch: &mut dyn FnMut(&str) -> Result<Vec<u8>, StorageError>,
) -> Result<Reachable, StorageError> {
    let bytes = expand_metadata_bounded(metadata_bytes.to_vec(), limits.metadata_bytes)?;
    if bytes.len() > limits.metadata_bytes {
        return Err(StorageError::Config(format!(
            "table metadata exceeds its limit of {} bytes",
            limits.metadata_bytes
        )));
    }
    let decode = |e: serde_json::Error| StorageError::Decode(e.to_string());
    let metadata: TableMetadata = serde_json::from_slice(&bytes).map_err(decode)?;
    let named: NamedFiles = serde_json::from_slice(&bytes).map_err(decode)?;
    drop(bytes);
    let location = metadata.location.as_str();

    let mut objects = BTreeSet::new();
    let mut keep = |uri: &str| -> Result<String, StorageError> {
        let spelled = canonical(uri, location)?;
        objects.insert(spelled.clone());
        if objects.len() > limits.objects {
            return Err(StorageError::Config(format!(
                "the table references more than its limit of {} objects",
                limits.objects
            )));
        }
        Ok(spelled)
    };
    keep(metadata_location)?;
    for logged in &named.metadata_log {
        keep(&logged.metadata_file)?;
    }
    for file in named.statistics.iter().chain(&named.partition_statistics) {
        keep(&file.statistics_path)?;
    }

    // Older writers can omit the specs of an unpartitioned table.
    let implicit_spec = PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };
    let reader = ManifestReadProfile::new(metadata.format_version, false);
    let strict_sequence = metadata.format_version == crate::catalog::metadata::FormatVersion::V3;
    let mut manifest_lists = BTreeSet::new();
    let mut manifests = BTreeMap::<String, ManifestFacts>::new();
    for snapshot in &metadata.snapshots {
        if !manifest_lists.insert(keep(&snapshot.manifest_list)?) {
            continue;
        }
        for entry in reader.list(&fetch(&snapshot.manifest_list)?)? {
            let path = keep(&entry.manifest_path)?;
            if let Some(facts) = manifests.get_mut(&path) {
                facts.check(&entry, strict_sequence)?;
                continue;
            }
            let spec = match metadata.partition_spec(entry.partition_spec_id) {
                Some(spec) => spec,
                None if metadata.partition_specs.is_empty() && entry.partition_spec_id == 0 => {
                    &implicit_spec
                }
                None => {
                    return Err(refuse(format!(
                        "manifest {} references partition spec {} missing from table metadata",
                        entry.manifest_path, entry.partition_spec_id
                    )))
                }
            };
            let bytes = fetch(&entry.manifest_path)?;
            let (files, _) = reader.entries(&bytes, &entry, spec)?;
            let mut facts =
                ManifestFacts::observe(&entry, bytes.len(), files.iter().map(|file| file.status));
            facts.check(&entry, strict_sequence)?;
            manifests.insert(path, facts);
            for file in &files {
                keep(&file.data_file.file_path)?;
            }
        }
    }
    Ok(Reachable {
        location: metadata.location,
        objects,
        snapshots: metadata.snapshots.len(),
        manifest_lists: manifest_lists.len(),
        manifests: manifests.len(),
    })
}

/// Every object under `location`, through a handle this call opens for it,
/// so the listing cannot come from another bucket or directory. Refuses a
/// location that is a whole bucket or not plain, more than `limit` objects,
/// and any key a manifest could spell differently. `interrupt` ends the
/// listing between and during its requests.
///
/// # Errors
///
/// Returns `StorageError::Decode` when `location` is a whole bucket, is not
/// plain or is an HTTP location, and when a listed key is one a manifest could
/// spell differently. Returns `StorageError::Config` when the listing holds
/// more than `limit` objects. Returns the storage error unchanged when
/// `location` does not parse, the handle cannot be opened, or the listing fails
/// or is interrupted.
pub fn list_table_objects(
    location: &str,
    s3: Option<&S3Options>,
    limit: usize,
    interrupt: Option<crate::storage::ReadInterruptProbe>,
) -> Result<Vec<TableObject>, StorageError> {
    let io = StorageIo::open(&parse_location(location)?, s3)?.with_read_interrupt(interrupt);
    list_under(&io, location, limit)
}

/// `io` must be the handle opened for `location`.
fn list_under(
    io: &StorageIo,
    location: &str,
    limit: usize,
) -> Result<Vec<TableObject>, StorageError> {
    let root = canonical_location(location)?;
    let prefix = match parse_location(location)? {
        Location::S3 { key, .. } => key,
        // A local handle is rooted at the table's directory.
        Location::Local { .. } => String::new(),
        Location::Http { .. } => return Err(refuse(format!("{location} cannot be listed"))),
    };
    let base = root.strip_suffix(prefix.as_str()).unwrap_or(&root);
    let base = if prefix.is_empty() {
        format!("{root}/")
    } else {
        base.to_string()
    };
    let mut objects = Vec::new();
    for ListedObject {
        key,
        size,
        last_modified_ms,
    } in io.list_prefix(&prefix, limit)?
    {
        let uri = format!("{base}{key}");
        // The listing drops a key's trailing delimiter, so a directory
        // marker for the location itself arrives as the location.
        if uri == root {
            continue;
        }
        if canonical(&uri, location)? != uri {
            return Err(refuse(format!(
                "{uri} has a key that a manifest could spell differently"
            )));
        }
        objects.push(TableObject {
            uri,
            size,
            last_modified_ms,
        });
    }
    // A directory marker names no file of the table, and the same spelling
    // could be an object, so a key with keys under it is never reported.
    // The listing dropped the marker's delimiter, so a sibling such as
    // `data-old` can sort between `data` and `data/…`: look the first key
    // under it up instead of reading the next one.
    objects.sort_by(|a, b| a.uri.cmp(&b.uri));
    let has_keys_under: Vec<bool> = objects
        .iter()
        .map(|object| {
            let under = format!("{}/", object.uri);
            let first = objects.partition_point(|other| other.uri < under);
            objects
                .get(first)
                .is_some_and(|other| other.uri.starts_with(&under))
        })
        .collect();
    let mut has_keys_under = has_keys_under.into_iter();
    objects.retain(|_| !has_keys_under.next().unwrap_or(false));
    Ok(objects)
}

/// The listed objects that nothing in `reachable` names and that were last
/// modified strictly before `older_than_ms`. These are candidates to
/// report, not a deletion list:
///
/// - a writer that has uploaded and not yet committed owns objects that
///   look exactly like these, which is why removal waits for the module's
///   reservations and fences;
/// - the scope is the location the metadata declares. If another table's
///   location lies under it, that table's objects are candidates here;
///   nothing in this step proves ownership;
/// - an empty directory's marker is listed like an object.
///
/// `metadata/version-hint.text`, which a file-system catalog keeps beside
/// the metadata and no metadata references, is never a candidate.
///
/// # Errors
///
/// Returns `StorageError::Decode` when the location of `reachable` is a whole
/// bucket, is not plain or is an HTTP location (it is brought to its canonical
/// spelling, never compared with one), and when the URI of a listed object is
/// not in the canonical spelling or is not an object under that location.
/// Returns `StorageError::Config` when the location or such a URI is not a
/// location [`parse_location`] accepts.
pub fn orphan_candidates(
    reachable: &Reachable,
    listed: &[TableObject],
    older_than_ms: i64,
) -> Result<Vec<TableObject>, StorageError> {
    let version_hint = format!(
        "{}/metadata/version-hint.text",
        canonical_location(&reachable.location)?
    );
    let mut candidates = Vec::new();
    for object in listed {
        if canonical(&object.uri, &reachable.location)? != object.uri {
            return Err(refuse(format!("{} is not in canonical form", object.uri)));
        }
        if !reachable.objects.contains(&object.uri)
            && object.uri != version_hint
            && object.last_modified_ms < older_than_ms
        {
            candidates.push(object.clone());
        }
    }
    Ok(candidates)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::manifest::{DataContent, DataFile, ManifestEntry};
    use crate::snapshot_write::{build_manifest_bytes_entries, build_manifest_list_bytes};

    const ROOT: &str = "s3://b/w/t";
    const LIMITS: WalkLimits = WalkLimits {
        metadata_bytes: 1 << 20,
        objects: 1000,
    };

    fn uri(rest: &str) -> String {
        format!("{ROOT}/{rest}")
    }

    fn entry(status: ManifestEntryStatus, content: DataContent, path: &str) -> ManifestEntry {
        ManifestEntry {
            status,
            snapshot_id: 2,
            sequence_number: Some(2),
            file_sequence_number: Some(2),
            data_file: DataFile {
                content,
                file_path: path.into(),
                file_format: "PARQUET".into(),
                partition: None,
                record_count: 1,
                file_size_in_bytes: 10,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
                column_sizes: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
                nan_value_counts: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                key_metadata: None,
                split_offsets: None,
                equality_ids: (content == DataContent::EqualityDeletes).then(|| vec![1]),
                sort_order_id: None,
            },
        }
    }

    fn added(path: &str) -> ManifestEntry {
        entry(ManifestEntryStatus::Added, DataContent::Data, &uri(path))
    }

    /// A manifest and the list entry that declares it truthfully.
    fn manifest(
        path: &str,
        content: i32,
        entries: &[ManifestEntry],
    ) -> (ManifestListEntry, Vec<u8>) {
        let bytes = build_manifest_bytes_entries(entries).unwrap();
        let count = |status| {
            Some(i64::try_from(entries.iter().filter(|e| e.status == status).count()).unwrap())
        };
        let declared = ManifestListEntry {
            manifest_path: uri(path),
            manifest_length: i64::try_from(bytes.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(content),
            added_snapshot_id: 2,
            added_files_count: count(ManifestEntryStatus::Added),
            existing_files_count: count(ManifestEntryStatus::Existing),
            deleted_files_count: count(ManifestEntryStatus::Deleted),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            sequence_number: Some(2),
            min_sequence_number: Some(1),
        };
        (declared, bytes)
    }

    fn metadata(snapshots: &[(i64, &str)], extra: &serde_json::Value) -> Vec<u8> {
        let mut value = serde_json::json!({
            "format-version": 2, "table-uuid": uuid::Uuid::from_u128(1), "location": ROOT,
            "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "last-sequence-number": 2,
            "snapshots": snapshots.iter().map(|(id, list)| serde_json::json!({
                "snapshot-id": id, "timestamp-ms": 1, "manifest-list": list,
            })).collect::<Vec<_>>(),
        });
        value
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::to_vec(&value).unwrap()
    }

    type Declared = Vec<(ManifestListEntry, Vec<u8>)>;

    /// Two snapshots that share manifest m1. The second adds m2 (an added
    /// file, a carried one, and d.parquet which only a DELETED entry names)
    /// and the delete manifest m3 (a position delete and an equality delete).
    fn manifests() -> Declared {
        vec![
            manifest(
                "metadata/m1.avro",
                0,
                &[added("data/a.parquet"), added("data/b.parquet")],
            ),
            manifest(
                "metadata/m2.avro",
                0,
                &[
                    added("data/c.parquet"),
                    entry(
                        ManifestEntryStatus::Existing,
                        DataContent::Data,
                        &uri("data/e.parquet"),
                    ),
                    entry(
                        ManifestEntryStatus::Deleted,
                        DataContent::Data,
                        &uri("data/d.parquet"),
                    ),
                ],
            ),
            manifest(
                "metadata/m3.avro",
                1,
                &[
                    entry(
                        ManifestEntryStatus::Added,
                        DataContent::PositionDeletes,
                        &uri("data/p-deletes.parquet"),
                    ),
                    entry(
                        ManifestEntryStatus::Added,
                        DataContent::EqualityDeletes,
                        &uri("data/q-deletes.parquet"),
                    ),
                ],
            ),
        ]
    }

    fn assemble(declared: &Declared) -> (Vec<u8>, BTreeMap<String, Vec<u8>>) {
        let list = |of: &[usize]| {
            let entries: Vec<_> = of.iter().map(|at| declared[*at].0.clone()).collect();
            build_manifest_list_bytes(&entries).unwrap()
        };
        let mut objects = BTreeMap::from([
            (uri("metadata/snap-1.avro"), list(&[0])),
            (uri("metadata/snap-2.avro"), list(&[0, 1, 2])),
        ]);
        for (entry, bytes) in declared {
            objects.insert(entry.manifest_path.clone(), bytes.clone());
        }
        let metadata = metadata(
            &[
                (1, &uri("metadata/snap-1.avro")),
                (2, &uri("metadata/snap-2.avro")),
            ],
            &serde_json::json!({
                "metadata-log": [{"timestamp-ms": 1, "metadata-file": uri("metadata/v1.metadata.json")}],
                "statistics": [{"snapshot-id": 2, "statistics-path": uri("metadata/stats-2.puffin")}],
                "partition-statistics": [{"snapshot-id": 2, "statistics-path": uri("metadata/pstats-2.parquet")}],
            }),
        );
        (metadata, objects)
    }

    fn table() -> (Vec<u8>, BTreeMap<String, Vec<u8>>) {
        assemble(&manifests())
    }

    fn walk_within(
        metadata: &[u8],
        objects: &BTreeMap<String, Vec<u8>>,
        limits: WalkLimits,
    ) -> (Result<Reachable, StorageError>, Vec<String>) {
        let mut fetched = Vec::new();
        let result = reachable_objects(
            metadata,
            &uri("metadata/v2.metadata.json"),
            limits,
            &mut |uri| {
                fetched.push(uri.to_string());
                objects
                    .get(uri)
                    .cloned()
                    .ok_or_else(|| StorageError::NotFound(uri.into()))
            },
        );
        (result, fetched)
    }

    fn walk(
        metadata: &[u8],
        objects: &BTreeMap<String, Vec<u8>>,
    ) -> (Result<Reachable, StorageError>, Vec<String>) {
        walk_within(metadata, objects, LIMITS)
    }

    const EVERY_OBJECT: [&str; 16] = [
        "data/a.parquet",
        "data/b.parquet",
        "data/c.parquet",
        "data/d.parquet",
        "data/e.parquet",
        "data/p-deletes.parquet",
        "data/q-deletes.parquet",
        "metadata/m1.avro",
        "metadata/m2.avro",
        "metadata/m3.avro",
        "metadata/pstats-2.parquet",
        "metadata/snap-1.avro",
        "metadata/snap-2.avro",
        "metadata/stats-2.puffin",
        "metadata/v1.metadata.json",
        "metadata/v2.metadata.json",
    ];

    #[test]
    fn shared_manifest_checks_every_declaration() {
        for bad_first in [true, false] {
            for change in [
                "length", "added", "existing", "deleted", "spec", "content", "sequence", "snapshot",
            ] {
                let mut declared = manifests();
                let (metadata, mut objects) = assemble(&declared);
                let entry = &mut declared[0].0;
                match change {
                    "length" => entry.manifest_length += 1,
                    "added" => entry.added_files_count = Some(3),
                    "existing" => entry.existing_files_count = Some(1),
                    "deleted" => entry.deleted_files_count = Some(1),
                    "spec" => entry.partition_spec_id = 99,
                    "sequence" => entry.sequence_number = Some(3),
                    "snapshot" => entry.added_snapshot_id = 1,
                    _ => entry.content = Some(1),
                }
                let (_, mut changed) = assemble(&declared);
                let key = uri(if bad_first {
                    "metadata/snap-1.avro"
                } else {
                    "metadata/snap-2.avro"
                });
                objects.insert(key.clone(), changed.remove(&key).unwrap());
                let (answer, fetched) = walk(&metadata, &objects);
                assert!(answer.is_err(), "accepted {change}, bad_first={bad_first}");
                assert!(
                    fetched
                        .iter()
                        .filter(|k| **k == uri("metadata/m1.avro"))
                        .count()
                        <= 1
                );
            }
        }
    }

    #[test]
    fn shared_manifest_checks_actual_counts_instead_of_other_declarations() {
        let mut declared = manifests();
        let (metadata, mut objects) = assemble(&declared);
        declared[0].0.added_files_count = Some(0);
        let (_, mut changed) = assemble(&declared);
        let key = uri("metadata/snap-1.avro");
        objects.insert(key.clone(), changed.remove(&key).unwrap());
        let (answer, fetched) = walk(&metadata, &objects);
        assert_eq!(answer.unwrap().manifests, 3);
        assert_eq!(
            fetched
                .iter()
                .filter(|k| **k == uri("metadata/m1.avro"))
                .count(),
            1
        );
    }

    #[test]
    fn reaches_every_object_of_every_snapshot_and_fetches_each_once() {
        let (metadata, objects) = table();
        let (reachable, fetched) = walk(&metadata, &objects);
        let reachable = reachable.unwrap();
        // d.parquet is named by a DELETED entry alone, e.parquet by an
        // EXISTING one, and the two delete files by a delete manifest.
        let expected: BTreeSet<String> = EVERY_OBJECT.iter().map(|rest| uri(rest)).collect();
        assert_eq!(reachable.objects, expected);
        assert_eq!(
            (
                reachable.snapshots,
                reachable.manifest_lists,
                reachable.manifests
            ),
            (2, 2, 3)
        );
        // m1 is in both lists and is read once
        assert_eq!(fetched.len(), 5);
        assert_eq!(
            fetched
                .iter()
                .filter(|uri| uri.ends_with("m1.avro"))
                .count(),
            1
        );
    }

    #[test]
    fn a_deletion_vector_entry_names_its_puffin_file() {
        let mut declared = manifests();
        let mut vector = entry(
            ManifestEntryStatus::Added,
            DataContent::PositionDeletes,
            &uri("data/dv-1.puffin"),
        );
        vector.data_file.file_format = "PUFFIN".into();
        vector.data_file.referenced_data_file = Some(uri("data/a.parquet"));
        vector.data_file.content_offset = Some(4);
        vector.data_file.content_size_in_bytes = Some(6);
        declared[2] = manifest("metadata/m3.avro", 1, &[vector]);
        let (metadata, objects) = assemble(&declared);
        let reachable = walk(&metadata, &objects).0.unwrap();
        assert!(reachable.objects.contains(&uri("data/dv-1.puffin")));
    }

    #[test]
    fn gzip_metadata_walks_like_plain_metadata() {
        use std::io::Write;
        let (metadata, objects) = table();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&metadata).unwrap();
        let zipped = encoder.finish().unwrap();
        assert_eq!(
            walk(&zipped, &objects).0.unwrap(),
            walk(&metadata, &objects).0.unwrap()
        );
    }

    #[test]
    fn an_unreadable_manifest_or_list_refuses_the_table() {
        let (metadata, objects) = table();
        for missing in [
            "metadata/snap-2.avro",
            "metadata/m2.avro",
            "metadata/m3.avro",
        ] {
            let missing = uri(missing);
            let mut partial = objects.clone();
            partial.remove(&missing);
            assert!(
                matches!(walk(&metadata, &partial).0, Err(StorageError::NotFound(_))),
                "{missing}"
            );
            let mut corrupt = objects.clone();
            corrupt.insert(missing.clone(), b"not avro".to_vec());
            assert!(walk(&metadata, &corrupt).0.is_err(), "{missing}");
        }
    }

    /// A container cut after its header parses as a manifest without files.
    #[test]
    fn a_manifest_that_is_not_what_its_list_declares_refuses_the_table() {
        let (metadata, mut objects) = table();
        let header_only = build_manifest_bytes_entries(&[]).unwrap();
        objects.insert(uri("metadata/m2.avro"), header_only);
        let message = |result: Result<Reachable, StorageError>| match result {
            Err(StorageError::Decode(message)) => message,
            other => panic!("expected a refusal, got {other:?}"),
        };
        assert!(message(walk(&metadata, &objects).0).contains("length"));

        // the right length, and one entry fewer than declared for a status
        for (status, what) in [
            (ManifestEntryStatus::Added, "added files"),
            (ManifestEntryStatus::Existing, "existing files"),
            (ManifestEntryStatus::Deleted, "deleted files"),
        ] {
            let mut declared = manifests();
            let count = match status {
                ManifestEntryStatus::Added => &mut declared[1].0.added_files_count,
                ManifestEntryStatus::Existing => &mut declared[1].0.existing_files_count,
                ManifestEntryStatus::Deleted => &mut declared[1].0.deleted_files_count,
            };
            *count = Some(2);
            let (metadata, objects) = assemble(&declared);
            assert!(
                message(walk(&metadata, &objects).0).contains(what),
                "{what}"
            );
        }
    }

    /// A count this repository's writer made up as zero does not refuse the
    /// table. (The fixture's list writer stores an absent count as zero
    /// too, so all three reach the walk as zero.)
    #[test]
    fn counts_the_list_understates_are_accepted() {
        let mut declared = manifests();
        declared[1].0.added_files_count = Some(0);
        declared[1].0.existing_files_count = Some(0);
        declared[1].0.deleted_files_count = None;
        let (metadata, objects) = assemble(&declared);
        assert_eq!(
            walk(&metadata, &objects).0.unwrap().objects.len(),
            EVERY_OBJECT.len()
        );
    }

    /// A list that holds no counts, as one in the v1 layout does, is not
    /// checked against them.
    #[test]
    fn null_counts_in_the_list_are_not_checked() {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema, Writer};

        let declared = manifests();
        let (metadata, mut objects) = assemble(&declared);
        let schema = Schema::parse_str(crate::manifest::MANIFEST_LIST_SCHEMA_V2).unwrap();
        let mut record = Record::new(&schema).unwrap();
        record.put("manifest_path", declared[0].0.manifest_path.as_str());
        record.put("manifest_length", declared[0].0.manifest_length);
        record.put("partition_spec_id", declared[0].0.partition_spec_id);
        record.put("added_snapshot_id", declared[0].0.added_snapshot_id);
        for count in [
            "added_files_count",
            "existing_files_count",
            "deleted_files_count",
            "added_rows_count",
            "existing_rows_count",
            "deleted_rows_count",
        ] {
            record.put(count, None::<i64>);
        }
        record.put("partitions", None::<Value>);
        record.put("key_metadata", None::<Value>);
        let mut writer = Writer::new(&schema, Vec::new());
        writer.append(record).unwrap();
        let list = writer.into_inner().unwrap();
        let read = crate::manifest::parse_manifest_list(&list).unwrap();
        assert_eq!(
            (
                read[0].added_files_count,
                read[0].existing_files_count,
                read[0].deleted_files_count
            ),
            (None, None, None)
        );
        objects.insert(uri("metadata/snap-1.avro"), list);
        assert_eq!(
            walk(&metadata, &objects).0.unwrap().objects.len(),
            EVERY_OBJECT.len()
        );
    }

    /// Iceberg Java writes added entries without a snapshot id; the entry
    /// inherits it from the manifest list. The walk must read such a
    /// manifest as a scan does, with the list entry.
    #[test]
    fn an_entry_that_inherits_its_snapshot_id_is_walked() {
        use apache_avro::types::{Record, Value};
        use apache_avro::{Schema, Writer};

        let nullable = crate::manifest::MANIFEST_ENTRY_SCHEMA_V2.replace(
            r#"{"name": "snapshot_id", "type": "long", "default": -1}"#,
            r#"{"name": "snapshot_id", "type": ["null", "long"], "default": null}"#,
        );
        assert_ne!(nullable, crate::manifest::MANIFEST_ENTRY_SCHEMA_V2);
        let schema = Schema::parse_str(&nullable).unwrap();
        let null = || Value::Union(0, Box::new(Value::Null));
        let mut record = Record::new(&schema).unwrap();
        record.put("status", Value::Int(1));
        record.put("snapshot_id", null());
        record.put("sequence_number", null());
        record.put("file_sequence_number", null());
        let mut file = vec![
            ("content".to_string(), Value::Int(0)),
            (
                "file_path".to_string(),
                Value::String(uri("data/inherited.parquet")),
            ),
            ("file_format".to_string(), Value::String("parquet".into())),
            (
                "partition".to_string(),
                Value::Union(1, Box::new(Value::Record(vec![]))),
            ),
            ("record_count".to_string(), Value::Long(1)),
            ("file_size_in_bytes".to_string(), Value::Long(64)),
        ];
        for optional in [
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
        ] {
            file.push((optional.to_string(), null()));
        }
        record.put("data_file", Value::Record(file));
        let mut writer = Writer::new(&schema, Vec::new());
        writer.append(record).unwrap();
        let bytes = writer.into_inner().unwrap();
        // without the list entry there is nothing to inherit from
        assert!(crate::manifest::parse_manifest(&bytes).is_err());

        let mut declared = manifests();
        declared[1].1 = bytes;
        declared[1].0.manifest_length = i64::try_from(declared[1].1.len()).unwrap();
        declared[1].0.added_files_count = Some(1);
        declared[1].0.existing_files_count = Some(0);
        declared[1].0.deleted_files_count = Some(0);
        let (metadata, objects) = assemble(&declared);
        let reachable = walk(&metadata, &objects).0.unwrap();
        assert!(reachable.objects.contains(&uri("data/inherited.parquet")));
    }

    #[test]
    fn a_path_outside_the_location_refuses_the_table() {
        // a sibling table whose name extends this one's is outside it
        for outside in [
            "s3://b/w/t2/data/x.parquet",
            "s3://other/w/t/data/x.parquet",
            "s3://b/w/x.parquet",
        ] {
            let mut declared = manifests();
            declared[1] = manifest(
                "metadata/m2.avro",
                0,
                &[entry(
                    ManifestEntryStatus::Added,
                    DataContent::Data,
                    outside,
                )],
            );
            let (metadata, objects) = assemble(&declared);
            assert!(
                matches!(walk(&metadata, &objects).0, Err(StorageError::Decode(_))),
                "{outside}"
            );
        }
        let (_, objects) = table();
        let elsewhere = metadata(
            &[(1, "s3://b/w/elsewhere/snap-1.avro")],
            &serde_json::json!({}),
        );
        assert!(matches!(
            walk(&elsewhere, &objects).0,
            Err(StorageError::Decode(_))
        ));
        let log = metadata(
            &[],
            &serde_json::json!({"metadata-log": [{"metadata-file": "s3://b/w/t2/v1.metadata.json"}]}),
        );
        assert!(matches!(
            walk(&log, &objects).0,
            Err(StorageError::Decode(_))
        ));
    }

    #[test]
    fn a_key_with_two_spellings_and_malformed_lists_refuse_the_table() {
        for key in [
            "s3://b/w/t/data/a%20b.parquet",
            "s3://b/w/t/data//a.parquet",
            "s3://b/w/t//data/a.parquet",
            "s3://b/w/t/data/a.parquet/",
            "s3://b/w/t/data/a.parquet//",
            "s3://b/w/t",
            "s3://b/w/t/",
        ] {
            let mut declared = manifests();
            declared[1] = manifest(
                "metadata/m2.avro",
                0,
                &[entry(ManifestEntryStatus::Added, DataContent::Data, key)],
            );
            let (metadata, objects) = assemble(&declared);
            assert!(
                matches!(walk(&metadata, &objects).0, Err(StorageError::Decode(_))),
                "{key}"
            );
        }
        let (_, objects) = table();
        for extra in [
            serde_json::json!({"metadata-log": {"metadata-file": "s3://b/w/t/metadata/v1.metadata.json"}}),
            serde_json::json!({"metadata-log": [{"timestamp-ms": 1}]}),
            serde_json::json!({"statistics": [{"statistics-path": 7}]}),
            serde_json::json!({"partition-statistics": "none"}),
        ] {
            let malformed = metadata(&[], &extra);
            assert!(
                matches!(walk(&malformed, &objects).0, Err(StorageError::Decode(_))),
                "{extra}"
            );
        }
    }

    #[test]
    fn the_one_spelling_of_local_paths() {
        let root = "file:///srv/lake/t";
        assert_eq!(
            canonical("/srv/lake/t/data/a.parquet", root).unwrap(),
            "file:///srv/lake/t/data/a.parquet"
        );
        assert_eq!(
            canonical("file:///srv/lake/t/data/a.parquet", "/srv/lake/t").unwrap(),
            "file:///srv/lake/t/data/a.parquet"
        );
        for refused in [
            "file:///srv/lake/t/data/a%20b.parquet",
            "file:///srv/lake/t/data//a.parquet",
            "file:///srv/lake/t/data/a.parquet/",
            "file:///srv/lake/t",
            "file:///srv/lake/t2/a.parquet",
        ] {
            assert!(canonical(refused, root).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_walk_over_its_limits_refuses_the_table() {
        let (metadata, objects) = table();
        let within = |objects_limit, metadata_bytes| {
            walk_within(
                &metadata,
                &objects,
                WalkLimits {
                    metadata_bytes,
                    objects: objects_limit,
                },
            )
            .0
        };
        assert!(within(EVERY_OBJECT.len(), metadata.len()).is_ok());
        assert!(matches!(
            within(EVERY_OBJECT.len() - 1, metadata.len()),
            Err(StorageError::Config(_))
        ));
        assert!(within(EVERY_OBJECT.len(), metadata.len() - 1).is_err());
    }

    #[test]
    fn candidates_are_unreferenced_and_older_than_the_cutoff() {
        let (metadata, objects) = table();
        let reachable = walk(&metadata, &objects).0.unwrap();
        let object = |rest: &str, at: i64| TableObject {
            uri: uri(rest),
            size: 3,
            last_modified_ms: at,
        };
        let listed = [
            object("data/c.parquet", 10),         // referenced
            object("data/d.parquet", 10),         // only a DELETED entry names it
            object("data/p-deletes.parquet", 10), // a delete file
            object("data/left-behind.parquet", 10),
            object("data/just-uploaded.parquet", 100),
            object("metadata/v1.metadata.json", 10), // the metadata log retains it
            object("metadata/version-hint.text", 10), // a file-system catalog's pointer
            object("metadata/stray.avro", 99),
        ];
        let candidates = orphan_candidates(&reachable, &listed, 100).unwrap();
        assert_eq!(
            candidates
                .iter()
                .map(|o| o.uri.as_str())
                .collect::<Vec<_>>(),
            [
                "s3://b/w/t/data/left-behind.parquet",
                "s3://b/w/t/metadata/stray.avro"
            ]
        );
        // an object outside the table, or the location itself, is not a
        // candidate: it refuses the pass
        for outside in ["s3://b/w/t2/data/x.parquet", "s3://b/w/t"] {
            let listed = [TableObject {
                uri: outside.into(),
                size: 1,
                last_modified_ms: 1,
            }];
            assert!(
                orphan_candidates(&reachable, &listed, 100).is_err(),
                "{outside}"
            );
        }
    }

    fn seeded(keys: &[&str]) -> StorageIo {
        use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
        let store = std::sync::Arc::new(InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for key in keys {
            runtime
                .block_on(store.put(&Path::from(*key), vec![1u8; 5].into()))
                .unwrap();
        }
        let store: std::sync::Arc<dyn ObjectStore> = store;
        StorageIo::test_handle(Box::new(store), "retention")
    }

    #[test]
    fn lists_a_table_and_refuses_a_whole_bucket() {
        let io = seeded(&[
            "w/t/data/a.parquet",
            "w/t/metadata/m1.avro",
            "w/t2/data/x.parquet",
        ]);
        let listed = list_under(&io, "s3://b/w/t/", 10).unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|o| (o.uri.as_str(), o.size))
                .collect::<Vec<_>>(),
            [
                ("s3://b/w/t/data/a.parquet", 5),
                ("s3://b/w/t/metadata/m1.avro", 5)
            ]
        );
        assert!(matches!(
            list_under(&io, "s3://b/w/t", 1),
            Err(StorageError::Config(_))
        ));
        // on an empty store too: the refusal is of the location, not of a key
        for refused in ["s3://b/", "s3://b/w/t%20x", "s3://b/w//t"] {
            assert!(
                matches!(
                    list_under(&seeded(&[]), refused, 10),
                    Err(StorageError::Decode(_) | StorageError::Config(_))
                ),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_listing_never_reports_markers_or_keys_with_two_spellings() {
        // "w/t/data" beside "w/t/data/a.parquet" is a directory marker (the
        // listing drops its trailing delimiter); so is "w/t" itself
        let listed = |keys: &[&str]| -> Vec<String> {
            list_under(&seeded(keys), ROOT, 10)
                .unwrap()
                .into_iter()
                .map(|o| o.uri)
                .collect()
        };
        assert_eq!(
            listed(&["w/t", "w/t/data", "w/t/data/a.parquet", "w/t/datax"]),
            [uri("data/a.parquet"), uri("datax")]
        );
        // a sibling whose next byte sorts below the delimiter comes between
        // a marker and the keys under it
        assert_eq!(
            listed(&["w/t/data", "w/t/data-old/x.parquet", "w/t/data/a.parquet"]),
            [uri("data-old/x.parquet"), uri("data/a.parquet")]
        );
        assert_eq!(
            listed(&[
                "w/t/data/c=a",
                "w/t/data/c=a-1",
                "w/t/data/c=a-1/f.parquet",
                "w/t/data/c=a/f.parquet"
            ]),
            [uri("data/c=a-1/f.parquet"), uri("data/c=a/f.parquet")]
        );
        assert_eq!(
            listed(&[
                "w/t/metadata",
                "w/t/metadata.json",
                "w/t/metadata/v1.metadata.json"
            ]),
            [uri("metadata.json"), uri("metadata/v1.metadata.json")]
        );
        // the store keeps this key with its "%" escaped, which a manifest
        // would spell another way
        let io = seeded(&["w/t/data/a%20b.parquet"]);
        assert!(matches!(
            list_under(&io, ROOT, 10),
            Err(StorageError::Decode(_))
        ));
    }

    #[test]
    fn lists_through_a_handle_rooted_at_a_local_table() {
        let io = seeded(&["data/a.parquet", "metadata/m1.avro"]);
        let uris: Vec<_> = list_under(&io, "/srv/lake/t", 10)
            .unwrap()
            .into_iter()
            .map(|o| o.uri)
            .collect();
        assert_eq!(
            uris,
            [
                "file:///srv/lake/t/data/a.parquet",
                "file:///srv/lake/t/metadata/m1.avro"
            ]
        );
    }
}
