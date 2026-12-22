//! What a table still references, and what a listing holds beyond it
//! (specs/lakehouse/modules/retention.md, "Maintenance" step 2 and
//! "Publication and orphan removal").
//!
//! Read-only. Nothing here deletes, takes a key or commits. The answer is
//! complete or it is an error: an unreadable snapshot, manifest list or
//! manifest, a path outside the table's location and a key whose spelling
//! could differ between a manifest and a listing each refuse the whole
//! table. Absence is never inferred from a failed read.

use std::collections::BTreeSet;

use anvai_io_contracts::metadata::TableMetadata;

use crate::manifest::{parse_manifest, parse_manifest_list};
use crate::read_root::ensure_within_table_root;
use crate::storage::{
    maybe_gunzip_pub, parse_location, ListedObject, Location, StorageError, StorageIo,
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

fn refuse(what: impl Into<String>) -> StorageError {
    StorageError::Decode(what.into())
}

/// The one spelling this module compares objects by. `uri` must lie under
/// `location` and its key must be one the provider receives as written.
fn canonical(uri: &str, location: &str) -> Result<String, StorageError> {
    ensure_within_table_root(uri, location)?;
    let spelled_twice = || {
        refuse(format!(
            "{uri} has a key that a listing could spell differently"
        ))
    };
    match parse_location(uri)? {
        Location::S3 { bucket, key } => {
            if key.is_empty() || !StorageIo::key_is_plain(&key) {
                return Err(spelled_twice());
            }
            Ok(format!("s3://{bucket}/{key}"))
        }
        Location::Local { root } => match root.strip_prefix('/') {
            Some(relative) if !relative.is_empty() && StorageIo::key_is_plain(relative) => {
                Ok(format!("file://{root}"))
            }
            _ => Err(spelled_twice()),
        },
        Location::Http { .. } => Err(refuse(format!("{uri} is not a table object"))),
    }
}

/// The string at `field` of each element of the optional array `name`.
fn listed_paths<'a>(
    metadata: &'a serde_json::Value,
    name: &str,
    field: &str,
) -> Result<Vec<&'a str>, StorageError> {
    let Some(value) = metadata.get(name) else {
        return Ok(Vec::new());
    };
    let malformed = || refuse(format!("table metadata has a malformed {name}"));
    value
        .as_array()
        .ok_or_else(malformed)?
        .iter()
        .map(|entry| {
            entry
                .get(field)
                .and_then(|path| path.as_str())
                .ok_or_else(malformed)
        })
        .collect()
}

/// Walk the metadata at `metadata_location`: the metadata file itself, the
/// earlier metadata files its log retains, its statistics files, and for
/// every snapshot its manifest list, every manifest that list names and
/// every file path those manifests carry, whatever the entry's status.
///
/// An entry marked deleted still names its file here. That errs toward
/// keeping: removing what an expired snapshot alone referenced is the
/// expiry's decision (step 4), never an orphan pass's.
///
/// `fetch` returns the bytes at a URI or fails; each manifest list and each
/// manifest is fetched once.
pub fn reachable_objects(
    metadata_bytes: &[u8],
    metadata_location: &str,
    fetch: &mut dyn FnMut(&str) -> Result<Vec<u8>, StorageError>,
) -> Result<Reachable, StorageError> {
    let bytes = maybe_gunzip_pub(metadata_bytes.to_vec())?;
    let metadata: TableMetadata =
        serde_json::from_slice(&bytes).map_err(|e| StorageError::Decode(e.to_string()))?;
    let raw: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| StorageError::Decode(e.to_string()))?;
    let location = metadata.location.as_str();

    let mut objects = BTreeSet::new();
    objects.insert(canonical(metadata_location, location)?);
    for (name, field) in [
        ("metadata-log", "metadata-file"),
        ("statistics", "statistics-path"),
        ("partition-statistics", "statistics-path"),
    ] {
        for path in listed_paths(&raw, name, field)? {
            objects.insert(canonical(path, location)?);
        }
    }

    let mut manifest_lists = BTreeSet::new();
    let mut manifests = BTreeSet::new();
    for snapshot in &metadata.snapshots {
        let list = canonical(&snapshot.manifest_list, location)?;
        objects.insert(list.clone());
        if !manifest_lists.insert(list) {
            continue;
        }
        for entry in parse_manifest_list(&fetch(&snapshot.manifest_list)?)? {
            let manifest = canonical(&entry.manifest_path, location)?;
            objects.insert(manifest.clone());
            if !manifests.insert(manifest) {
                continue;
            }
            for file in parse_manifest(&fetch(&entry.manifest_path)?)? {
                objects.insert(canonical(&file.data_file.file_path, location)?);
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

/// Every object under `location`, through a handle opened for it. Refuses a
/// location that is a whole bucket, more than `limit` objects, and any key a
/// manifest could spell differently.
pub fn list_table_objects(
    io: &StorageIo,
    location: &str,
    limit: usize,
) -> Result<Vec<TableObject>, StorageError> {
    let (prefix, base) = match parse_location(location)? {
        Location::S3 { bucket, key } => {
            if key.is_empty() {
                return Err(refuse(format!("{location} is a whole bucket, not a table")));
            }
            (key, format!("s3://{bucket}/"))
        }
        // A local handle is rooted at the table's directory.
        Location::Local { root } => (String::new(), format!("file://{root}/")),
        Location::Http { .. } => return Err(refuse(format!("{location} cannot be listed"))),
    };
    io.list_prefix(&prefix, limit)?
        .into_iter()
        .map(
            |ListedObject {
                 key,
                 size,
                 last_modified_ms,
             }| {
                let uri = format!("{base}{key}");
                if canonical(&uri, location)? != uri {
                    return Err(refuse(format!(
                        "{uri} has a key that a manifest could spell differently"
                    )));
                }
                Ok(TableObject {
                    uri,
                    size,
                    last_modified_ms,
                })
            },
        )
        .collect()
}

/// The listed objects that nothing in `reachable` names and that were last
/// modified before `older_than_ms`. These are candidates to report, not a
/// deletion list: a writer that has uploaded and not yet committed owns
/// objects that look exactly like these, which is why removal waits for the
/// module's reservations and fences.
pub fn orphan_candidates(
    reachable: &Reachable,
    listed: &[TableObject],
    older_than_ms: i64,
) -> Result<Vec<TableObject>, StorageError> {
    let mut candidates = Vec::new();
    for object in listed {
        if canonical(&object.uri, &reachable.location)? != object.uri {
            return Err(refuse(format!("{} is not in canonical form", object.uri)));
        }
        if !reachable.objects.contains(&object.uri) && object.last_modified_ms < older_than_ms {
            candidates.push(object.clone());
        }
    }
    Ok(candidates)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::manifest::ManifestListEntry;
    use crate::snapshot_write::{
        build_manifest_bytes, build_manifest_list_bytes, DeletedDataFile, NewDataFile,
    };

    const ROOT: &str = "s3://b/w/t";

    fn data(path: &str) -> NewDataFile {
        NewDataFile {
            file_path: path.into(),
            record_count: 1,
            file_size_in_bytes: 10,
            ..Default::default()
        }
    }

    fn list_of(manifests: &[&str]) -> Vec<u8> {
        let entries: Vec<_> = manifests
            .iter()
            .map(|path| ManifestListEntry {
                manifest_path: (*path).into(),
                manifest_length: 1,
                partition_spec_id: 0,
                content: Some(0),
                added_snapshot_id: 1,
                added_files_count: Some(1),
                existing_files_count: None,
                deleted_files_count: None,
                added_rows_count: Some(1),
                existing_rows_count: None,
                deleted_rows_count: None,
                sequence_number: Some(1),
                min_sequence_number: Some(1),
            })
            .collect();
        build_manifest_list_bytes(&entries).unwrap()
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

    /// Two snapshots that share manifest m1; the second adds m2, whose
    /// manifest marks a.parquet deleted and adds c.parquet.
    fn table() -> (Vec<u8>, BTreeMap<String, Vec<u8>>) {
        let m1 = build_manifest_bytes(
            &[
                data("s3://b/w/t/data/a.parquet"),
                data("s3://b/w/t/data/b.parquet"),
            ],
            &[],
            1,
            1,
        )
        .unwrap();
        let m2 = build_manifest_bytes(
            &[data("s3://b/w/t/data/c.parquet")],
            &[DeletedDataFile {
                file_path: "s3://b/w/t/data/a.parquet".into(),
                record_count: 1,
                file_size_in_bytes: 10,
            }],
            2,
            2,
        )
        .unwrap();
        let objects = BTreeMap::from([
            (
                "s3://b/w/t/metadata/snap-1.avro".to_string(),
                list_of(&["s3://b/w/t/metadata/m1.avro"]),
            ),
            (
                "s3://b/w/t/metadata/snap-2.avro".to_string(),
                list_of(&["s3://b/w/t/metadata/m1.avro", "s3://b/w/t/metadata/m2.avro"]),
            ),
            ("s3://b/w/t/metadata/m1.avro".to_string(), m1),
            ("s3://b/w/t/metadata/m2.avro".to_string(), m2),
        ]);
        let metadata = metadata(
            &[
                (1, "s3://b/w/t/metadata/snap-1.avro"),
                (2, "s3://b/w/t/metadata/snap-2.avro"),
            ],
            &serde_json::json!({
                "metadata-log": [{"timestamp-ms": 1, "metadata-file": "s3://b/w/t/metadata/v1.metadata.json"}],
                "statistics": [{"snapshot-id": 2, "statistics-path": "s3://b/w/t/metadata/stats-2.puffin"}],
            }),
        );
        (metadata, objects)
    }

    fn walk(
        metadata: &[u8],
        objects: &BTreeMap<String, Vec<u8>>,
    ) -> (Result<Reachable, StorageError>, Vec<String>) {
        let mut fetched = Vec::new();
        let result = reachable_objects(
            metadata,
            "s3://b/w/t/metadata/v2.metadata.json",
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

    #[test]
    fn reaches_every_object_of_every_snapshot_and_fetches_each_once() {
        let (metadata, objects) = table();
        let (reachable, fetched) = walk(&metadata, &objects);
        let reachable = reachable.unwrap();
        let expected: BTreeSet<String> = [
            "data/a.parquet",
            "data/b.parquet",
            "data/c.parquet",
            "metadata/m1.avro",
            "metadata/m2.avro",
            "metadata/snap-1.avro",
            "metadata/snap-2.avro",
            "metadata/stats-2.puffin",
            "metadata/v1.metadata.json",
            "metadata/v2.metadata.json",
        ]
        .iter()
        .map(|rest| format!("{ROOT}/{rest}"))
        .collect();
        assert_eq!(reachable.objects, expected);
        assert_eq!(
            (
                reachable.snapshots,
                reachable.manifest_lists,
                reachable.manifests
            ),
            (2, 2, 2)
        );
        // m1 is in both lists and is read once
        assert_eq!(fetched.len(), 4);
        assert_eq!(
            fetched
                .iter()
                .filter(|uri| uri.ends_with("m1.avro"))
                .count(),
            1
        );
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
            "s3://b/w/t/metadata/snap-2.avro",
            "s3://b/w/t/metadata/m2.avro",
        ] {
            let mut partial = objects.clone();
            partial.remove(missing);
            assert!(
                matches!(walk(&metadata, &partial).0, Err(StorageError::NotFound(_))),
                "{missing}"
            );
            let mut corrupt = objects.clone();
            corrupt.insert(missing.into(), b"not avro".to_vec());
            assert!(walk(&metadata, &corrupt).0.is_err(), "{missing}");
        }
    }

    #[test]
    fn a_path_outside_the_location_refuses_the_table() {
        let (_, mut objects) = table();
        // a sibling table whose name extends this one's is outside it
        for outside in [
            "s3://b/w/t2/data/x.parquet",
            "s3://other/w/t/data/x.parquet",
            "s3://b/w/x.parquet",
        ] {
            objects.insert(
                "s3://b/w/t/metadata/m2.avro".into(),
                build_manifest_bytes(&[data(outside)], &[], 2, 2).unwrap(),
            );
            let (metadata, _) = table();
            assert!(
                matches!(walk(&metadata, &objects).0, Err(StorageError::Decode(_))),
                "{outside}"
            );
        }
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
        let (metadata_bytes, mut objects) = table();
        for key in [
            "s3://b/w/t/data/a%20b.parquet",
            "s3://b/w/t/data//a.parquet",
            "s3://b/w/t//data/a.parquet",
        ] {
            objects.insert(
                "s3://b/w/t/metadata/m2.avro".into(),
                build_manifest_bytes(&[data(key)], &[], 2, 2).unwrap(),
            );
            assert!(
                matches!(
                    walk(&metadata_bytes, &objects).0,
                    Err(StorageError::Decode(_))
                ),
                "{key}"
            );
        }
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
    fn candidates_are_unreferenced_and_older_than_the_cutoff() {
        let (metadata, objects) = table();
        let reachable = walk(&metadata, &objects).0.unwrap();
        let object = |rest: &str, at: i64| TableObject {
            uri: format!("{ROOT}/{rest}"),
            size: 3,
            last_modified_ms: at,
        };
        let listed = [
            object("data/a.parquet", 10), // referenced, though its entry is marked deleted
            object("data/c.parquet", 10), // referenced
            object("data/left-behind.parquet", 10),
            object("data/just-uploaded.parquet", 100),
            object("metadata/v1.metadata.json", 10), // the metadata log retains it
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
        // an object outside the table is not a candidate: it refuses the pass
        let outside = [TableObject {
            uri: "s3://b/w/t2/data/x.parquet".into(),
            size: 1,
            last_modified_ms: 1,
        }];
        assert!(orphan_candidates(&reachable, &outside, 100).is_err());
    }

    #[test]
    fn lists_a_table_and_refuses_a_whole_bucket() {
        use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
        let store = std::sync::Arc::new(InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for key in [
            "w/t/data/a.parquet",
            "w/t/metadata/m1.avro",
            "w/t2/data/x.parquet",
        ] {
            runtime
                .block_on(store.put(&Path::from(key), vec![1u8; 5].into()))
                .unwrap();
        }
        let store: std::sync::Arc<dyn ObjectStore> = store;
        let io = StorageIo::test_handle(Box::new(store), "retention");
        let listed = list_table_objects(&io, "s3://b/w/t/", 10).unwrap();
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
            list_table_objects(&io, "s3://b/", 10),
            Err(StorageError::Decode(_))
        ));
        assert!(matches!(
            list_table_objects(&io, "s3://b/w/t", 1),
            Err(StorageError::Config(_))
        ));
    }
}
