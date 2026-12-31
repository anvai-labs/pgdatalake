use super::*;
use crate::catalog::metadata::{Snapshot, TableMetadata};
use crate::manifest::encode::{build_manifest_bytes, build_manifest_bytes_entries};
use crate::manifest::ManifestEntryStatus as Status;
use crate::snapshot_write::{
    build_manifest_list_bytes, write_table_snapshot, DeletedDataFile, NewDataFile, SnapshotParams,
    WrittenSnapshot,
};

/// A table on local disk, written the way a commit writes it.
struct Table {
    dir: tempfile::TempDir,
    location: String,
    io: StorageIo,
    md: TableMetadata,
}

impl Table {
    fn new(properties: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        crate::storage::test_allow_local_stores();
        let location = format!("file://{}", dir.path().display());
        let io =
            StorageIo::open(&crate::storage::parse_location(&location).unwrap(), None).unwrap();
        let md = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-11ed-8122-d358e75d12eb",
            "location": location,
            "last-sequence-number": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"}]}],
            "current-schema-id": 0,
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "properties": properties.iter().copied().collect::<BTreeMap<_, _>>(),
            "snapshots": [],
        }))
        .unwrap();
        Self {
            dir,
            location,
            io,
            md,
        }
    }

    fn path(&self, name: &str) -> String {
        format!("{}/data/{name}.parquet", self.location)
    }

    fn key(&self, path: &str) -> String {
        path.strip_prefix(&format!("{}/", self.location))
            .unwrap()
            .to_string()
    }

    fn list(&self) -> Vec<ManifestListEntry> {
        self.md.current_snapshot().map_or_else(Vec::new, |s| {
            let bytes = self.io.get_bytes(&self.key(&s.manifest_list)).unwrap();
            crate::manifest::parse_manifest_list(&bytes).unwrap()
        })
    }

    fn entries(&self, manifest: &ManifestListEntry) -> Vec<ManifestEntry> {
        let bytes = self
            .io
            .get_bytes(&self.key(&manifest.manifest_path))
            .unwrap();
        crate::manifest::parse_manifest(&bytes).unwrap()
    }

    fn make_current(&mut self, snapshot: Snapshot) {
        self.md.last_sequence_number = snapshot.sequence_number;
        self.md.current_snapshot_id = Some(snapshot.snapshot_id);
        self.md.snapshots.push(snapshot);
    }

    fn try_commit(&self, added: &[&str], gone: &[&str]) -> Result<WrittenSnapshot, StorageError> {
        let next = self.md.last_sequence_number.unwrap_or(0) + 1;
        let files: Vec<NewDataFile> = added
            .iter()
            .map(|name| NewDataFile {
                file_path: self.path(name),
                record_count: 1,
                file_size_in_bytes: 100,
                ..Default::default()
            })
            .collect();
        let deleted_files = gone
            .iter()
            .map(|name| DeletedDataFile {
                file_path: self.path(name),
                record_count: 1,
                file_size_in_bytes: 100,
            })
            .collect();
        write_table_snapshot(
            &self.io,
            &self.location,
            &files,
            SnapshotParams {
                snapshot_id: 1000 + next,
                timestamp_ms: next,
                parent_snapshot_id: self.md.current_snapshot_id,
                last_sequence_number: self.md.last_sequence_number,
                schema_id: Some(0),
                partition_spec_id: 0,
                carried_manifests: self.list(),
                deleted_files,
            },
            &self.md,
            None,
            None,
        )
    }

    /// Commit and return the snapshot's summary.
    fn commit(&mut self, added: &[&str], gone: &[&str]) -> BTreeMap<String, String> {
        let written = self.try_commit(added, gone).unwrap();
        let summary = written.snapshot.summary.clone();
        self.make_current(written.snapshot);
        summary
    }

    /// The names of the files a scan reads, in order of name.
    fn scanned(&self) -> Vec<String> {
        let plan = crate::scan::plan_scan(&self.md, None, None, None).unwrap();
        let mut names: Vec<String> = plan
            .tasks
            .iter()
            .map(|t| {
                let path = &t.entry.data_file.file_path;
                path.rsplit('/')
                    .next()
                    .unwrap()
                    .trim_end_matches(".parquet")
                    .to_string()
            })
            .collect();
        names.sort();
        names
    }

    /// An entry as some writer stored it.
    fn entry(&self, name: &str, status: Status, sequence: i64, file: Option<i64>) -> ManifestEntry {
        let one = NewDataFile {
            file_path: self.path(name),
            record_count: 1,
            file_size_in_bytes: 100,
            ..Default::default()
        };
        let bytes = build_manifest_bytes(&[one], &[], 1000 + sequence, sequence).unwrap();
        let mut entry = crate::manifest::parse_manifest(&bytes).unwrap().remove(0);
        entry.status = status;
        entry.file_sequence_number = file;
        entry
    }

    /// Store a manifest as some writer did and describe it for a list.
    fn manifest(&self, entries: &[ManifestEntry], sequence: i64) -> ManifestListEntry {
        let bytes = build_manifest_bytes_entries(entries).unwrap();
        let name = format!("metadata/{}-other.avro", Uuid::new_v4());
        self.io.put_bytes_new(&name, bytes.clone()).unwrap();
        let count = |s: Status| {
            Some(i64::try_from(entries.iter().filter(|e| e.status == s).count()).unwrap())
        };
        ManifestListEntry {
            manifest_path: format!("{}/{name}", self.location),
            manifest_length: i64::try_from(bytes.len()).unwrap(),
            partition_spec_id: 0,
            content: Some(0),
            added_snapshot_id: 1000 + sequence,
            added_files_count: count(Status::Added),
            existing_files_count: count(Status::Existing),
            deleted_files_count: count(Status::Deleted),
            added_rows_count: count(Status::Added),
            existing_rows_count: count(Status::Existing),
            deleted_rows_count: count(Status::Deleted),
            sequence_number: Some(sequence),
            min_sequence_number: Some(1),
        }
    }

    /// Make a snapshot of these manifests the current one.
    fn install(&mut self, list: &[ManifestListEntry], sequence: i64) {
        let name = format!("metadata/{}-list.avro", Uuid::new_v4());
        self.io
            .put_bytes_new(&name, build_manifest_list_bytes(list).unwrap())
            .unwrap();
        let snapshot = serde_json::from_value(serde_json::json!({
            "snapshot-id": 1000 + sequence, "sequence-number": sequence,
            "timestamp-ms": sequence, "parent-snapshot-id": self.md.current_snapshot_id,
            "manifest-list": format!("{}/{name}", self.location),
            "summary": {"operation": "append"}, "schema-id": 0,
        }))
        .unwrap();
        self.make_current(snapshot);
    }

    fn objects(&self) -> usize {
        let dir = self.location.trim_start_matches("file://").to_string() + "/metadata";
        std::fs::read_dir(dir).unwrap().count()
    }

    /// The manifests in the store that this writer wrote again (`-rn0`) or
    /// merged (`-mm0`) and that the list of no snapshot names.
    fn unlisted(&self) -> Vec<String> {
        let listed: BTreeSet<String> = self
            .md
            .snapshots
            .iter()
            .flat_map(|s| {
                let bytes = self.io.get_bytes(&self.key(&s.manifest_list)).unwrap();
                crate::manifest::parse_manifest_list(&bytes).unwrap()
            })
            .map(|m| m.manifest_path.rsplit('/').next().unwrap().to_string())
            .collect();
        let dir = self.location.trim_start_matches("file://").to_string() + "/metadata";
        let mut out: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n.ends_with("-rn0.avro") || n.ends_with("-mm0.avro"))
            .filter(|n| !listed.contains(n))
            .collect();
        out.sort();
        out
    }

    /// The first version of the writer: a deletion in a manifest of its own.
    fn delete_as_the_first_writer_did(&mut self, name: &str) {
        let sequence = self.md.last_sequence_number.unwrap() + 1;
        let snapshot_id = 1000 + sequence;
        let gone = DeletedDataFile {
            file_path: self.path(name),
            record_count: 1,
            file_size_in_bytes: 100,
        };
        let bytes = build_manifest_bytes(&[], &[gone], snapshot_id, sequence).unwrap();
        let mut list = self.list();
        list.push(ManifestListEntry {
            manifest_path: format!("{}/metadata/tombstone.avro", self.location),
            manifest_length: i64::try_from(bytes.len()).unwrap(),
            added_snapshot_id: snapshot_id,
            added_files_count: Some(0),
            existing_files_count: Some(0),
            deleted_files_count: Some(1),
            added_rows_count: Some(0),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(1),
            sequence_number: Some(sequence),
            min_sequence_number: Some(sequence),
            ..list[0].clone()
        });
        self.io
            .put_bytes_new("metadata/tombstone.avro", bytes)
            .unwrap();
        self.io
            .put_bytes_new(
                "metadata/first-writer-list.avro",
                build_manifest_list_bytes(&list).unwrap(),
            )
            .unwrap();
        let mut snapshot = self.md.current_snapshot().unwrap().clone();
        snapshot.parent_snapshot_id = Some(snapshot.snapshot_id);
        snapshot.snapshot_id = snapshot_id;
        snapshot.sequence_number = Some(sequence);
        snapshot.manifest_list = format!("{}/metadata/first-writer-list.avro", self.location);
        self.make_current(snapshot);
    }
}

fn policy(properties: &[(&str, &str)]) -> MergePolicy {
    MergePolicy::of(
        &properties
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
    )
}

const COUNT: &str = "commit.manifest.min-count-to-merge";
const SIZE: &str = "commit.manifest.target-size-bytes";
const ENABLED: &str = "commit.manifest-merge.enabled";

#[test]
fn the_policy_is_icebergs_and_a_wrong_value_is_the_default() {
    let default = MergePolicy {
        enabled: true,
        min_count: 100,
        target_bytes: 8 << 20,
    };
    assert_eq!(policy(&[]), default);
    assert_eq!(
        policy(&[(COUNT, "many"), (SIZE, "-1"), (ENABLED, "TRUE")]),
        default
    );
    // Iceberg reads the switch so: anything but true is false.
    for word in ["off", "no", "0", "", "true "] {
        assert!(!policy(&[(ENABLED, word)]).enabled, "{word:?}");
    }
    assert_eq!(
        policy(&[(COUNT, "0"), (SIZE, "10"), (ENABLED, "False")]),
        MergePolicy {
            enabled: false,
            min_count: 2,
            target_bytes: 10,
        }
    );
}

#[test]
fn a_batch_is_the_newest_bin_at_the_count_or_an_older_one() {
    let three = policy(&[(COUNT, "3"), (SIZE, "10")]);
    // This commit's own manifest counts: two carried ones and it are three.
    assert_eq!(three.batch(&[1, 1], 1), Some(0..2));
    assert_eq!(three.batch(&[1, 1], 0), None);
    assert_eq!(three.batch(&[1], 9), None, "one manifest is no merge");
    assert_eq!(three.batch(&[], 1), None);
    // [4 5] [10] [9]: packed from the end, and only the oldest bin has two.
    assert_eq!(three.batch(&[4, 5, 10, 9], 1), Some(0..2));
    // A manifest at the target is alone in its bin.
    assert_eq!(three.batch(&[10, 10, 10], 1), None);
    assert_eq!(three.batch(&[u64::MAX, u64::MAX], 1), None);
    assert_eq!(policy(&[(ENABLED, "false")]).batch(&[1; 500], 1), None);
    // The table's own count is waited for, however large, and a backlog is
    // taken in parts, the oldest first.
    let many = policy(&[(COUNT, "1000")]);
    assert_eq!(many.batch(&[1; 998], 1), None);
    assert_eq!(many.batch(&[1; 999], 1), Some(0..BATCH_MAX));
}

/// Without the rule a table that is rewritten again and again keeps one
/// manifest for each commit it ever had.
#[test]
fn a_manifest_without_live_files_leaves_with_the_next_snapshot() {
    for (added, gone, files) in [
        (["c"], &[][..], vec!["a4", "b", "c"]),
        (["d"], &["a4"][..], vec!["b", "d"]),
    ] {
        let mut t = Table::new(&[]);
        for name in ["a0", "a1", "a2", "a3", "a4"] {
            t.commit(&[name], &[]);
        }
        assert_eq!(t.list().len(), 5);
        // The rewrite's own four manifests record what it deleted, beside
        // the untouched one and the new one.
        t.commit(&["b"], &["a0", "a1", "a2", "a3"]);
        assert_eq!(t.list().len(), 6);
        assert_eq!(t.scanned(), ["a4", "b"]);

        let summary = t.commit(&added, gone);
        assert_eq!(t.list().len(), 3, "{summary:?}");
        assert_eq!(summary["total-data-files"], files.len().to_string());
        assert_eq!(t.scanned(), files);
    }
}

#[test]
fn appends_keep_the_count_bounded_and_lose_nothing() {
    let mut t = Table::new(&[(COUNT, "5")]);
    let names: Vec<String> = (0..40).map(|n| format!("f{n:02}")).collect();
    let mut merges = 0;
    for name in &names {
        let summary = t.commit(&[name], &[]);
        merges += usize::from(summary.contains_key("manifests-replaced"));
        assert!(t.list().len() < 5, "{} manifests", t.list().len());
    }
    assert_eq!(merges, 12);
    assert_eq!(t.scanned(), names);

    // Each file keeps the sequence and the snapshot that added it, and the
    // list says what its manifests hold.
    let mut seen = 0;
    for manifest in t.list() {
        let entries = t.entries(&manifest);
        let live =
            |s: Status| i64::try_from(entries.iter().filter(|e| e.status == s).count()).unwrap();
        assert_eq!(manifest.added_files_count, Some(live(Status::Added)));
        assert_eq!(manifest.existing_files_count, Some(live(Status::Existing)));
        assert_eq!(manifest.deleted_files_count, Some(0));
        assert_eq!(
            manifest.min_sequence_number,
            entries.iter().map(|e| e.sequence_number.unwrap()).min()
        );
        for e in entries {
            let path = e.data_file.file_path;
            let n = i64::try_from(names.iter().position(|n| t.path(n) == path).unwrap()).unwrap();
            assert_eq!(e.sequence_number, Some(n + 1));
            assert_eq!(e.file_sequence_number, Some(n + 1));
            assert_eq!(e.snapshot_id, 1001 + n);
            seen += 1;
        }
    }
    assert_eq!(seen, 40);

    // The checks a compaction makes of the sequences hold too.
    #[cfg(feature = "host-integration")]
    {
        let plan = crate::scan::plan_snapshot(
            &t.md,
            t.md.current_snapshot().unwrap(),
            t.md.current_schema(),
            None,
            None,
            crate::scan::SnapshotScope::Replacement,
            &crate::reuse::authority::ReadAuthority::PerOpen,
        )
        .unwrap();
        assert_eq!(plan.tasks.len(), 40);
    }
}

#[test]
fn the_tables_property_turns_merging_off() {
    let mut t = Table::new(&[(COUNT, "2"), (ENABLED, "false")]);
    for n in 0..6 {
        t.commit(&[&format!("f{n}")], &[]);
    }
    assert_eq!(t.list().len(), 6);
}

/// What a snapshot deletes is told by its manifests, so a merge in the same
/// commit keeps the deletions of that snapshot: the manifest it wrote again
/// goes into the merged one with its deletion, counted as deleted there.
#[test]
fn a_merge_keeps_the_deletions_of_its_own_snapshot() {
    let mut t = Table::new(&[(COUNT, "4")]);
    // An earlier merge left "a" of sequence 1 and "a2" of 2 in one manifest.
    let both = [
        t.entry("a", Status::Existing, 1, Some(1)),
        t.entry("a2", Status::Existing, 2, Some(2)),
    ];
    let both = t.manifest(&both, 2);
    t.install(&[both], 2);
    for name in ["b", "c"] {
        t.commit(&[name], &[]);
    }
    let summary = t.commit(&["d"], &["a"]);
    assert_eq!(summary["manifests-replaced"], "3");
    let id = t.md.current_snapshot_id.unwrap();
    let list = t.list();
    assert_eq!(list.len(), 2);
    assert_eq!(
        (
            list[0].existing_files_count,
            list[0].deleted_files_count,
            list[0].added_files_count
        ),
        (Some(3), Some(1), Some(0))
    );
    assert_eq!(
        (list[0].existing_rows_count, list[0].deleted_rows_count),
        (Some(3), Some(1))
    );
    // The least sequence is of the live files: "a2" of 2, not "a" of 1.
    assert_eq!(list[0].min_sequence_number, Some(2));
    // The deletion is as the commit wrote it, with the file's own numbers.
    let deleted: Vec<_> = list
        .iter()
        .flat_map(|m| t.entries(m))
        .filter(|e| e.status == Status::Deleted)
        .map(|e| {
            (
                e.data_file.file_path,
                e.snapshot_id,
                e.sequence_number,
                e.file_sequence_number,
            )
        })
        .collect();
    assert_eq!(deleted, [(t.path("a"), id, Some(1), Some(1))]);
    assert_eq!(t.scanned(), ["a2", "b", "c", "d"]);
}

/// A manifest the commit wrote again and then merged is never stored: the
/// list does not name it, and no reader would ask for it. One that the
/// merge leaves in the list is stored, as before.
#[test]
fn a_manifest_the_merge_replaces_is_never_stored() {
    let mut t = Table::new(&[(COUNT, "4")]);
    t.commit(&["a", "a2"], &[]);
    for name in ["b", "c"] {
        t.commit(&[name], &[]);
    }
    let summary = t.commit(&["d"], &["a"]);
    assert_eq!(summary["rewritten-manifests"], "1");
    assert_eq!(summary["manifests-replaced"], "3");
    assert_eq!(t.unlisted(), Vec::<String>::new());
    assert_eq!(t.scanned(), ["a2", "b", "c", "d"]);
    // Below the merge count the manifest written again is in the list, and
    // in the store.
    let mut t = Table::new(&[]);
    t.commit(&["a", "a2"], &[]);
    for name in ["b", "c"] {
        t.commit(&[name], &[]);
    }
    let summary = t.commit(&["d"], &["a"]);
    assert_eq!(summary["rewritten-manifests"], "1");
    assert!(!summary.contains_key("manifests-replaced"), "{summary:?}");
    let list = t.list();
    let again: Vec<_> = list
        .iter()
        .filter(|m| m.manifest_path.ends_with("-rn0.avro"))
        .collect();
    assert_eq!(again.len(), 1);
    assert_eq!(t.entries(again[0]).len(), 2);
    assert_eq!(t.unlisted(), Vec::<String>::new());
    assert_eq!(t.scanned(), ["a2", "b", "c", "d"]);
}

/// A manifest the commit wrote again and left without a live file is not
/// merged. It stays as it is, with its deletion, and goes with the next
/// commit, as before: in a merged manifest the deletion would stay for as
/// long as that manifest does.
#[test]
fn a_manifest_written_again_without_a_live_file_waits_for_the_next_commit() {
    let mut t = Table::new(&[(COUNT, "3")]);
    for name in ["a", "b"] {
        t.commit(&[name], &[]);
    }
    // Two carried and one new would be merged, were "a" not left dead.
    let summary = t.commit(&["c"], &["a"]);
    assert!(!summary.contains_key("manifests-replaced"), "{summary:?}");
    let id = t.md.current_snapshot_id.unwrap();
    let list = t.list();
    assert_eq!(list.len(), 3);
    assert!(list[0].manifest_path.ends_with("-rn0.avro"));
    assert_eq!(
        (list[0].existing_files_count, list[0].deleted_files_count),
        (Some(0), Some(1))
    );
    let entries = t.entries(&list[0]);
    assert_eq!(
        (entries.len(), entries[0].status, entries[0].snapshot_id),
        (1, Status::Deleted, id)
    );
    assert_eq!(t.scanned(), ["b", "c"]);
    // The next commit leaves it out and merges the others.
    let summary = t.commit(&["d"], &[]);
    assert_eq!(summary["manifests-replaced"], "2");
    let list = t.list();
    assert_eq!(list.len(), 2);
    assert!(list
        .iter()
        .flat_map(|m| t.entries(m))
        .all(|e| e.status != Status::Deleted));
    assert_eq!(t.scanned(), ["b", "c", "d"]);
    assert_eq!(t.unlisted(), Vec::<String>::new());
}

/// A manifest left without a live file is not merged, and counts towards
/// the merge count all the same: one-file commits that each remove a file
/// alone in its manifest still merge the others.
#[test]
fn a_manifest_left_without_a_live_file_counts_towards_the_merge_count() {
    let mut t = Table::new(&[(COUNT, "4")]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    // Two that can merge, the dead one and the new one: four.
    let summary = t.commit(&["d"], &["a"]);
    assert_eq!(summary["manifests-replaced"], "2");
    assert_eq!(t.list().len(), 3);
    assert_eq!(t.scanned(), ["b", "c", "d"]);
    // It counts once: at a count of five those four do not merge.
    let mut t = Table::new(&[(COUNT, "5")]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    let summary = t.commit(&["d"], &["a"]);
    assert!(!summary.contains_key("manifests-replaced"), "{summary:?}");
    assert_eq!(t.list().len(), 4);
    // A run of such commits stays far below the count it would else sit at:
    // the first merges the eight others, and the list stays that short.
    let mut t = Table::new(&[(COUNT, "10")]);
    let name = |n: usize| format!("f{n:03}");
    for n in 0..9 {
        t.commit(&[&name(n)], &[]);
    }
    for n in 9..60 {
        t.commit(&[&name(n)], &[&name(n - 1)]);
        assert!(t.list().len() <= 4, "{n}: {}", t.list().len());
    }
    assert_eq!(t.scanned().len(), 9);
}

/// A body the commit holds is stored under the table's key prefix, like
/// one stored at once: an object store's keys start at the bucket.
#[test]
fn a_held_body_is_stored_under_the_key_prefix() {
    use crate::snapshot_write::overwrite::Bodies;
    use crate::snapshot_write::{put_held, put_rewritten, Deletions, Placement};
    let t = Table::new(&[]);
    let old = t.manifest(&[t.entry("gone", Status::Existing, 1, Some(1))], 1);
    let mut gone = t.entry("gone", Status::Deleted, 2, Some(1));
    gone.sequence_number = Some(1);
    let place = Placement {
        io: &t.io,
        loc: &t.location,
        key_prefix: "warehouse/t",
        snapshot_id: 7,
        sequence: 2,
    };
    let paths = std::collections::HashSet::new();
    let mut bodies = Bodies::default();
    let mut deletions = Deletions {
        paths: &paths,
        unchanged: &[],
        bodies: &mut bodies,
        held: Vec::new(),
    };
    let again = put_rewritten(&place, &[gone], 1, &old, None, &mut deletions).unwrap();
    let key = format!("warehouse/t/{}", t.key(&again.manifest_path));
    assert_eq!(deletions.held, [(again.manifest_path.clone(), key.clone())]);
    // Held, so not stored yet.
    assert!(t.io.get_bytes(&key).is_err());
    let held = std::mem::take(&mut deletions.held);
    put_held(&place, held, std::slice::from_ref(&again), deletions.bodies).unwrap();
    assert!(t.io.get_bytes(&key).is_ok());
    assert!(t.io.get_bytes(&t.key(&again.manifest_path)).is_err());
}

/// What counts towards the merge count beside the manifest a commit adds:
/// each manifest it left without a live file, with or without a new one,
/// and none that an earlier commit left so.
#[test]
fn what_counts_towards_the_merge_count() {
    let four = |t: &Table| -> Vec<ManifestListEntry> {
        ["a", "b", "c", "d"]
            .iter()
            .map(|name| t.manifest(&[t.entry(name, Status::Added, 1, Some(1))], 1))
            .collect()
    };
    // Two left dead count as two: with the two others and the new one, five.
    let mut t = Table::new(&[(COUNT, "5")]);
    let list = four(&t);
    t.install(&list, 1);
    let summary = t.commit(&["e"], &["a", "b"]);
    assert_eq!(summary["manifests-replaced"], "2");
    assert_eq!(t.scanned(), ["c", "d", "e"]);
    // One left dead counts in a commit that adds no manifest.
    let mut t = Table::new(&[(COUNT, "4")]);
    let list = four(&t);
    t.install(&list, 1);
    let summary = t.commit(&[], &["a"]);
    assert_eq!(summary["manifests-replaced"], "3");
    assert_eq!(t.scanned(), ["b", "c", "d"]);
    // One that an earlier commit left dead, and that stays for its
    // tombstone, does not count: two and the new one are three.
    let mut t = Table::new(&[(COUNT, "4")]);
    let tombstone = t.entry("hidden", Status::Deleted, 1, None);
    let list = [
        t.manifest(&[tombstone], 1),
        t.manifest(&[t.entry("x", Status::Added, 1, Some(1))], 1),
        t.manifest(&[t.entry("y", Status::Added, 1, Some(1))], 1),
    ];
    t.install(&list, 1);
    let summary = t.commit(&["z"], &[]);
    assert!(!summary.contains_key("manifests-replaced"), "{summary:?}");
    assert_eq!(t.list().len(), 4);
}

/// A manifest that an earlier commit left without a live file, and that
/// this one did not get to leave out, is merged like any other: only what
/// this commit itself left dead waits.
#[test]
fn a_dead_manifest_of_an_earlier_commit_is_merged_when_not_left_out() {
    let mut t = Table::new(&[(COUNT, "2")]);
    let mut list: Vec<ManifestListEntry> = (0..BATCH_MAX + 2)
        .map(|n| {
            let mut gone = t.entry(&format!("gone{n}"), Status::Deleted, 1, Some(1));
            gone.sequence_number = Some(1);
            t.manifest(&[gone], 1)
        })
        .collect();
    for name in ["x", "y"] {
        list.push(t.manifest(&[t.entry(name, Status::Existing, 1, Some(1))], 1));
    }
    t.install(&list, 1);
    t.commit(&["z"], &[]);
    let list = t.list();
    assert!(list
        .iter()
        .all(|m| m.existing_files_count != Some(0) || m.added_files_count != Some(0)));
    assert_eq!(list.len(), 2);
    assert_eq!(t.scanned(), ["x", "y", "z"]);
}

/// A manifest written again that the commit could not hold is stored at
/// once. If the merge takes it, it is read back, and it stays in the store,
/// named by no list. Here two manifests of five megabytes are written
/// again. The commit holds eight for them, counted as allocated, so it
/// cannot hold both.
#[test]
fn a_merged_body_the_commit_did_not_hold_is_read_back_and_left() {
    use std::fmt::Write;
    let mut t = Table::new(&[(COUNT, "2"), (SIZE, "67108864")]);
    let mut state = 88_172_645_463_325_252_u64;
    let mut long = |name: &str| {
        let mut out = String::from(name);
        while out.len() < 128 * 1024 {
            write!(out, "{:016x}", random(&mut state)).unwrap();
        }
        out
    };
    let mut names: Vec<Vec<String>> = Vec::new();
    let list: Vec<ManifestListEntry> = (0..2)
        .map(|n| {
            let mine: Vec<String> = (0..80).map(|k| long(&format!("m{n}k{k}_"))).collect();
            let entries: Vec<_> = mine
                .iter()
                .map(|name| t.entry(name, Status::Added, 1, Some(1)))
                .collect();
            names.push(mine);
            t.manifest(&entries, 1)
        })
        .collect();
    assert!(list.iter().all(|m| m.manifest_length > 9 * 1024 * 1024 / 2));
    t.install(&list, 1);
    let gone = [names[0][0].as_str(), names[1][0].as_str()];
    let summary = t.commit(&[], &gone);
    assert_eq!(summary["rewritten-manifests"], "2");
    assert_eq!(summary["manifests-replaced"], "2");
    assert_eq!(t.list().len(), 1);
    assert_eq!(t.scanned().len(), 158);
    let left = t.unlisted();
    assert!((1..=2).contains(&left.len()), "{left:?}");
    assert!(left.iter().all(|name| name.ends_with("-rn0.avro")));
}

/// A deletion of an earlier snapshot is not carried into a merged manifest:
/// the merged one would grow with every commit, and no reader needs it.
#[test]
fn an_older_deletion_is_not_carried_into_a_merged_manifest() {
    let mut t = Table::new(&[(COUNT, "4")]);
    t.commit(&["a1", "a2"], &[]);
    t.commit(&["b"], &[]);
    // The commit that deletes a1 writes its manifest again, with the
    // deletion; three manifests are one short of the count.
    t.commit(&["c"], &["a1"]);
    let id = t.md.current_snapshot_id.unwrap();
    let list = t.list();
    assert_eq!(list.len(), 3);
    assert_eq!(
        (list[0].existing_files_count, list[0].deleted_files_count),
        (Some(1), Some(1))
    );
    let deleted: Vec<_> = t
        .entries(&list[0])
        .iter()
        .filter(|e| e.status == Status::Deleted)
        .map(|e| (e.data_file.file_path.clone(), e.snapshot_id))
        .collect();
    assert_eq!(deleted, [(t.path("a1"), id)]);
    // The next commit merges that manifest with two others: the deletion of
    // the earlier snapshot is gone, the live files are all there.
    let summary = t.commit(&["d"], &[]);
    assert_eq!(summary["manifests-replaced"], "3");
    let list = t.list();
    assert_eq!(list.len(), 2);
    assert_eq!(
        (list[0].existing_files_count, list[0].deleted_files_count),
        (Some(3), Some(0))
    );
    assert_eq!(t.entries(&list[0]).len(), 3);
    assert_eq!(t.scanned(), ["a2", "b", "c", "d"]);
}

/// Iceberg's rule for a live entry of a merged manifest: one the merging
/// snapshot added stays ADDED, any other is EXISTING. A commit merges before
/// it writes the manifest of the files it adds, so no batch holds one of the
/// first kind today. The rule holds for a commit that does.
#[test]
fn a_file_the_merging_snapshot_added_stays_added() {
    let t = Table::new(&[]);
    // The snapshot 1008 merges a manifest it wrote itself, which also holds
    // a file that the snapshot 1006 added.
    let merging = 1008;
    let mine = t.entry("mine", Status::Added, 8, None);
    let theirs = t.entry("theirs", Status::Added, 6, None);
    let manifest = t.manifest(&[mine, theirs], 8);
    assert_eq!(manifest.added_snapshot_id, merging);
    let bytes = t.io.get_bytes(&t.key(&manifest.manifest_path)).unwrap();
    let out = survivors(&bytes, &manifest, merging).unwrap();
    let of = |name: &str| {
        out.iter()
            .find(|e| e.data_file.file_path == t.path(name))
            .unwrap()
    };
    assert_eq!(of("mine").status, Status::Added);
    assert_eq!(of("theirs").status, Status::Existing);
    // Each keeps the snapshot that added it and its own data sequence. The
    // file sequence of both is the one their manifest gave them.
    for (name, snapshot, sequence) in [("mine", 1008, 8), ("theirs", 1006, 6)] {
        let e = of(name);
        assert_eq!(
            (e.snapshot_id, e.sequence_number, e.file_sequence_number),
            (snapshot, Some(sequence), Some(8))
        );
    }
}

/// A commit holds at most so many bodies. A manifest written again whose
/// body it cannot hold is stored at once, as before, and is in the list.
#[test]
fn a_body_the_commit_cannot_hold_is_stored_at_once() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    let list: Vec<ManifestListEntry> = (0..300)
        .map(|n| {
            let entries: Vec<_> = ["gone", "kept"]
                .iter()
                .map(|k| t.entry(&format!("{k}{n}"), Status::Added, 1, Some(1)))
                .collect();
            t.manifest(&entries, 1)
        })
        .collect();
    t.install(&list, 1);
    let gone: Vec<String> = (0..300).map(|n| format!("gone{n}")).collect();
    let gone: Vec<&str> = gone.iter().map(String::as_str).collect();
    let summary = t.commit(&[], &gone);
    assert_eq!(summary["rewritten-manifests"], "300");
    let list = t.list();
    assert_eq!(list.len(), 300);
    assert!(list.iter().all(|m| t.entries(m).len() == 2));
    assert_eq!(t.scanned().len(), 300);
    assert_eq!(t.unlisted(), Vec::<String>::new());
}

/// A deletion of this snapshot whose file has no file sequence number is
/// merged like any other, and stays as the commit wrote it. It is no
/// tombstone of the first writer: its data sequence is older than its
/// manifest. A scan tells what a deletion hides by the manifest's sequence,
/// which the merge does not change: the file stays hidden, and a file of
/// that path that is added again is read, through later merges too.
#[test]
fn a_deletion_without_a_file_sequence_is_merged_as_it_is() {
    let mut t = Table::new(&[(COUNT, "2")]);
    // a writer before Iceberg 1.1.0 left the file sequence out of a file
    // it carried as existing
    let old = [
        t.entry("old", Status::Existing, 1, None),
        t.entry("stays", Status::Existing, 1, None),
    ];
    let old = t.manifest(&old, 2);
    let other = t.manifest(&[t.entry("other", Status::Existing, 1, None)], 2);
    t.install(&[old, other], 2);
    let summary = t.commit(&["new"], &["old"]);
    assert_eq!(summary["manifests-replaced"], "2");
    let id = t.md.current_snapshot_id.unwrap();
    let list = t.list();
    assert_eq!(list.len(), 2);
    let deleted: Vec<_> = list
        .iter()
        .flat_map(|m| t.entries(m))
        .filter(|e| e.status == Status::Deleted)
        .map(|e| {
            (
                e.data_file.file_path,
                e.snapshot_id,
                e.sequence_number,
                e.file_sequence_number,
            )
        })
        .collect();
    assert_eq!(deleted, [(t.path("old"), id, Some(1), None)]);
    assert_eq!(t.scanned(), ["new", "other", "stays"]);
    t.commit(&["old"], &[]);
    assert_eq!(t.scanned(), ["new", "old", "other", "stays"]);
    for n in 0..3 {
        let summary = t.commit(&[&format!("later{n}")], &[]);
        assert!(summary.contains_key("manifests-replaced"), "{summary:?}");
    }
    assert_eq!(
        t.scanned(),
        ["later0", "later1", "later2", "new", "old", "other", "stays"]
    );
}

/// What `survivors` lets into a merged manifest, case by case.
#[test]
fn what_a_merged_manifest_takes_of_an_entry() {
    let t = Table::new(&[]);
    let merging = 1008;
    let of = |entries: &[ManifestEntry]| {
        let manifest = t.manifest(entries, 8);
        let bytes = t.io.get_bytes(&t.key(&manifest.manifest_path)).unwrap();
        survivors(&bytes, &manifest, merging).map(|out| out.len())
    };
    // A file without rows is a file like any other.
    let mut empty = t.entry("empty", Status::Existing, 5, Some(5));
    empty.data_file.record_count = 0;
    assert_eq!(of(&[empty]), Some(1));
    // A row count below zero keeps the manifest out, on a deletion too.
    let mut gone = t.entry("gone", Status::Deleted, 8, Some(5));
    gone.sequence_number = Some(5);
    assert_eq!(of(&[gone.clone()]), Some(1));
    gone.data_file.record_count = -1;
    assert_eq!(of(&[gone.clone()]), None);
    // A deletion of this snapshot needs its data sequence: with a file
    // sequence number alone it is no tombstone, and stays out all the same.
    gone.data_file.record_count = 1;
    gone.sequence_number = None;
    assert_eq!(of(&[gone.clone()]), None);
    gone.file_sequence_number = None;
    assert_eq!(of(&[gone]), None);
    // One of an earlier snapshot is left out, whatever it lacks.
    let mut earlier = t.entry("earlier", Status::Deleted, 6, Some(5));
    earlier.sequence_number = Some(5);
    assert_eq!(of(&[earlier]), Some(0));
}

/// A file with a row count below zero is not valid, and the list of a
/// merged manifest could not count its rows. Its manifest stays as it is,
/// the others are merged, and the commit goes on.
#[test]
fn a_file_with_a_negative_row_count_keeps_its_manifest_out_of_the_merge() {
    let mut t = Table::new(&[(COUNT, "2")]);
    let mut bad = t.entry("bad", Status::Existing, 1, Some(1));
    bad.data_file.record_count = -1;
    let bad = t.manifest(&[bad], 2);
    let one = t.manifest(&[t.entry("one", Status::Existing, 1, Some(1))], 2);
    let two = t.manifest(&[t.entry("two", Status::Existing, 1, Some(1))], 2);
    t.install(&[bad.clone(), one, two], 2);
    let summary = t.commit(&["new"], &[]);
    assert_eq!(summary["manifests-replaced"], "2");
    let list = t.list();
    assert_eq!(list.len(), 3);
    assert_eq!(list[0].manifest_path, bad.manifest_path);
    assert_eq!(t.scanned(), ["bad", "new", "one", "two"]);
}

/// Rows that do not fit the list's count are no error of the merge step:
/// it merges nothing and leaves the list as it is.
#[test]
fn rows_too_many_to_count_are_not_merged() {
    let t = Table::new(&[]);
    let mut carried: Vec<ManifestListEntry> = ["one", "two"]
        .iter()
        .map(|name| {
            let mut huge = t.entry(name, Status::Existing, 1, Some(1));
            huge.data_file.record_count = i64::MAX;
            t.manifest(&[huge], 2)
        })
        .collect();
    let before = carried.clone();
    let schema = t.md.current_schema().unwrap().clone();
    let merged = merge_one_batch(
        &t.io,
        &mut carried,
        0,
        policy(&[(COUNT, "2")]),
        later(&t, &schema),
        soon(),
    )
    .unwrap();
    assert!(merged.is_none());
    assert_eq!(carried, before);
}

/// The list reports a merged manifest by what its entries say, the files
/// the merging snapshot added among them.
#[test]
fn the_list_counts_the_added_files_of_a_merged_manifest() {
    let t = Table::new(&[]);
    let mine = t.entry("mine", Status::Added, 8, None);
    let theirs = t.entry("theirs", Status::Added, 6, None);
    let own = t.manifest(&[mine, theirs], 8);
    let earlier = t.manifest(&[t.entry("earlier", Status::Existing, 5, Some(5))], 6);
    let schema = t.md.current_schema().unwrap().clone();
    let target = Target {
        snapshot_id: 1008,
        sequence: 8,
        ..later(&t, &schema)
    };
    let mut carried = vec![earlier, own];
    let merged = merge_one_batch(
        &t.io,
        &mut carried,
        0,
        policy(&[(COUNT, "2")]),
        target,
        soon(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(merged.replaced, 2);
    assert_eq!(carried.len(), 1);
    let m = &carried[0];
    assert_eq!(
        (m.added_files_count, m.added_rows_count),
        (Some(1), Some(1))
    );
    assert_eq!(
        (m.existing_files_count, m.existing_rows_count),
        (Some(2), Some(2))
    );
    assert_eq!(
        (m.deleted_files_count, m.deleted_rows_count),
        (Some(0), Some(0))
    );
    assert_eq!(m.min_sequence_number, Some(5));
}

/// The first writer's tombstone hides a file that another manifest still
/// lists. Leaving it out, or merging it, would bring the rows back.
#[test]
fn a_tombstone_that_hides_another_manifests_file_stays() {
    for count in ["100", "2"] {
        let mut t = Table::new(&[(COUNT, count)]);
        t.commit(&["a"], &[]);
        t.commit(&["b"], &[]);
        t.delete_as_the_first_writer_did("a");
        assert_eq!(t.scanned(), ["b"]);
        for name in ["c", "d", "e"] {
            t.commit(&[name], &[]);
        }
        assert_eq!(t.scanned(), ["b", "c", "d", "e"], "count {count}");
        assert!(t
            .list()
            .iter()
            .any(|m| m.manifest_path.ends_with("tombstone.avro")));
    }
}

/// Until #304 the writer stored a file's ordinal as its file sequence, and a
/// rewrite kept it. The planner ignores one later than the manifest. Copied
/// into a later manifest it would pass for a file added again.
#[test]
fn a_file_ordinal_does_not_bring_back_a_hidden_file() {
    let mut t = Table::new(&[(COUNT, "12")]);
    let names: Vec<String> = (0..8).map(|n| format!("p{n}")).collect();
    let mut entries: Vec<ManifestEntry> = (0..)
        .zip(&names)
        .map(|(ordinal, name)| t.entry(name, Status::Added, 1, Some(ordinal)))
        .collect();
    let first = t.manifest(&entries, 1);
    t.install(&[first], 1);
    t.delete_as_the_first_writer_did("p7");
    for entry in &mut entries {
        entry.status = Status::Existing;
    }
    entries[1].status = Status::Deleted;
    let list = [t.manifest(&entries, 1), t.list()[1].clone()];
    t.install(&list, 3);
    let visible = ["p0", "p2", "p3", "p4", "p5", "p6"];
    assert_eq!(t.scanned(), visible);

    let mut merges = 0;
    for n in 0..30 {
        let summary = t.commit(&[&format!("z{n}")], &[]);
        merges += usize::from(summary.contains_key("manifests-replaced"));
        assert_eq!(t.scanned()[..6], visible, "after append {n}");
        // An UPDATE or DELETE of such a table is still refused.
        let plan = crate::scan::plan_scan(&t.md, None, None, None).unwrap();
        assert!(plan.relies_on_legacy_mask);
    }
    assert!(merges > 1);
    assert!(!t
        .list()
        .iter()
        .any(|m| m.manifest_path == list[0].manifest_path));
}

/// Iceberg's own writer had no file sequence number before 1.1.0. Its
/// manifests are merged, and left out, like any other.
#[test]
fn manifests_without_file_sequences_are_merged_and_left_out() {
    let mut t = Table::new(&[(COUNT, "10")]);
    let list: Vec<ManifestListEntry> = (0..BATCH_MAX)
        .map(|n| {
            let mut entries = vec![t.entry(&format!("gone{n}"), Status::Deleted, 1, None)];
            if n % 2 == 0 {
                entries.push(t.entry(&format!("old{n}"), Status::Existing, 1, None));
            }
            t.manifest(&entries, 2)
        })
        .collect();
    t.install(&list, 2);
    let before = t.scanned();
    assert_eq!(before.len(), BATCH_MAX / 2);
    t.commit(&["n"], &[]);
    assert_eq!(t.list().len(), 2);
    assert_eq!(t.scanned().len(), before.len() + 1);
    let kept = t.entries(&t.list()[0]);
    assert!(kept.iter().all(|e| e.file_sequence_number.is_none()
        && e.sequence_number == Some(1)
        && e.snapshot_id == 1001));
}

/// Manifests that have to stay neither stop the others from being merged nor
/// make each commit write a large one again.
#[test]
fn manifests_that_stay_do_not_disturb_the_others() {
    let mut t = Table::new(&[(COUNT, "10")]);
    let mut list: Vec<ManifestListEntry> = (0..10)
        .map(|n| {
            let live = t.entry(&format!("old{n}"), Status::Added, 2, Some(2));
            let tombstone = t.entry(&format!("hidden{n}"), Status::Deleted, 2, None);
            t.manifest(&[live, tombstone], 2)
        })
        .collect();
    let many: Vec<ManifestEntry> = (0..200)
        .map(|n| t.entry(&format!("many{n}"), Status::Existing, 1, Some(1)))
        .collect();
    list.push(t.manifest(&many, 2));
    t.install(&list, 2);
    let mut merges = 0;
    for n in 0..40 {
        let summary = t.commit(&[&format!("n{n}")], &[]);
        merges += usize::from(summary.contains_key("manifests-replaced"));
        assert!(t.list().len() < 10 + 10);
    }
    // One for each nine or so new manifests, not one for each commit.
    assert_eq!(merges, 4);
    assert_eq!(t.scanned().len(), 250);

    // In a batch at the read limit, the rest of it is merged all the same.
    let mut t = Table::new(&[]);
    let mut list: Vec<ManifestListEntry> = (0..300)
        .map(|n| t.manifest(&[t.entry(&format!("f{n}"), Status::Added, 1, Some(1))], 1))
        .collect();
    let tombstone = t.entry("hidden", Status::Deleted, 1, None);
    list[3] = t.manifest(&[t.entry("f3", Status::Added, 1, Some(1)), tombstone], 1);
    t.install(&list, 1);
    let summary = t.commit(&["n"], &[]);
    assert_eq!(summary["manifests-replaced"], "255");
    assert_eq!(t.scanned().len(), 301);

    // One read beside so many that stay is not written again alone.
    let mut t = Table::new(&[(COUNT, "2")]);
    let list: Vec<ManifestListEntry> = (0..257)
        .map(|n| {
            let mut entries = vec![t.entry(&format!("f{n}"), Status::Added, 1, Some(1))];
            if n < BATCH_MAX - 1 {
                entries.push(t.entry(&format!("hidden{n}"), Status::Deleted, 1, None));
            }
            t.manifest(&entries, 1)
        })
        .collect();
    t.install(&list, 1);
    t.commit(&["n"], &[]);
    assert_eq!(t.list().len(), 258);
    assert_eq!(t.list()[..257], list);
}

/// A listed file without a data sequence number takes that of its manifest,
/// so moving it would change which deletions apply to it.
#[test]
fn a_file_without_a_data_sequence_stays_in_its_manifest() {
    let mut t = Table::new(&[(COUNT, "3")]);
    let mut entry = t.entry("a", Status::Existing, 1, Some(1));
    entry.sequence_number = None;
    let list = [t.manifest(&[entry], 2)];
    t.install(&list, 2);
    for name in ["b", "c", "d", "e"] {
        t.commit(&[name], &[]);
    }
    assert_eq!(t.list()[0], list[0]);
    assert_eq!(t.scanned(), ["a", "b", "c", "d", "e"]);
}

/// A merge is of data files of the table's spec, inside the table.
#[test]
fn other_kinds_of_manifests_are_not_merged() {
    let mut t = Table::new(&[(COUNT, "3")]);
    let one = |t: &Table, n: usize| {
        t.manifest(&[t.entry(&format!("f{n}"), Status::Added, 1, Some(1))], 1)
    };
    let mut list: Vec<ManifestListEntry> = (0..8).map(|n| one(&t, n)).collect();
    for m in &mut list[0..2] {
        m.content = Some(1);
    }
    for m in &mut list[2..4] {
        m.partition_spec_id = 7;
    }
    for m in &mut list[4..6] {
        m.manifest_path = m
            .manifest_path
            .replace("/metadata/", "-elsewhere/metadata/");
    }
    let policy = MergePolicy::of(&t.md.properties);
    let schema = t.md.current_schema().unwrap().clone();
    let target = Target {
        bodies: None,
        location: &t.location,
        key_prefix: "",
        snapshot_id: 1002,
        sequence: 2,
        header: ManifestHeader {
            schema: &schema,
            spec_id: 0,
        },
    };
    let mut carried = list.clone();
    let merged = merge_one_batch(&t.io, &mut carried, 1, policy, target, soon())
        .unwrap()
        .unwrap();
    assert_eq!(merged.replaced, 2);
    assert_eq!(carried[..6], list[..6]);
    let final_entry = &carried[6];
    assert_eq!(
        (
            carried.len(),
            final_entry.existing_files_count,
            final_entry.existing_rows_count
        ),
        (7, Some(2), Some(2))
    );
    assert_eq!(
        final_entry.manifest_length,
        i64::try_from(merged.bytes.len()).unwrap()
    );
    // Other engines need the table's schema and spec in it.
    let avro = apache_avro::Reader::new(&merged.bytes[..]).unwrap();
    assert_eq!(avro.user_metadata()["partition-spec-id"], b"0");
    assert!(avro.user_metadata().contains_key("schema"));

    // Both of a kind that is not merged, and one that is: nothing to do.
    t.io.put_bytes(&merged.key, merged.bytes).unwrap();
    let before = carried.clone();
    assert!(
        merge_one_batch(&t.io, &mut carried, 1, policy, target, soon())
            .unwrap()
            .is_none()
    );
    assert_eq!(carried, before);
    let _ = &mut t;
}

/// A dead manifest leaves whatever its spec or content, but only on its own
/// evidence, and an unreachable store is not taken for one that has to stay.
#[test]
fn a_dead_manifest_is_judged_by_what_it_holds() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    let live = t.entry("live", Status::Existing, 1, Some(1));
    let gone = |t: &Table| t.entry("gone", Status::Deleted, 1, Some(1));
    let mut wrong_counts = t.manifest(&[live, gone(&t)], 2);
    wrong_counts.existing_files_count = Some(0);
    let mut deletes = t.manifest(&[gone(&t)], 2);
    deletes.content = Some(1);
    let mut old_format = t.manifest(&[t.entry("gone", Status::Deleted, 0, None)], 0);
    old_format.sequence_number = Some(0);
    let list = [
        wrong_counts.clone(),
        deletes,
        old_format,
        t.manifest(&[gone(&t)], 2),
    ];
    t.install(&list, 2);
    assert_eq!(t.scanned(), ["live"]);
    t.commit(&["n"], &[]);
    assert_eq!(t.scanned(), ["live", "n"]);
    assert_eq!(t.list().len(), 2);
    assert_eq!(t.list()[0], wrong_counts);

    // At most so many are read for one commit.
    let mut t = Table::new(&[(ENABLED, "false")]);
    let list: Vec<ManifestListEntry> = (0..300)
        .map(|n| t.manifest(&[t.entry(&format!("g{n}"), Status::Deleted, 1, Some(1))], 2))
        .collect();
    t.install(&list, 2);
    t.commit(&["n"], &[]);
    assert_eq!(t.list().len(), 300 - BATCH_MAX + 1);

    let left = t.key(&t.list()[0].manifest_path);
    let dir = t.location.trim_start_matches("file://").to_string();
    std::fs::remove_file(format!("{dir}/{left}")).unwrap();
    assert!(t.try_commit(&["m"], &[]).is_err());
}

/// Nothing is stored before the new list is known to fit its limit.
#[test]
fn a_list_over_its_limit_leaves_no_object() {
    let mut t = Table::new(&[(COUNT, "4")]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    let before = t.objects();
    let written = write_table_snapshot(
        &t.io,
        &t.location,
        &[NewDataFile {
            file_path: t.path("d"),
            record_count: 1,
            file_size_in_bytes: 100,
            ..Default::default()
        }],
        SnapshotParams {
            snapshot_id: 77,
            timestamp_ms: 1,
            parent_snapshot_id: t.md.current_snapshot_id,
            last_sequence_number: t.md.last_sequence_number,
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: t.list(),
            deleted_files: Vec::new(),
        },
        &t.md,
        Some(10),
        None,
    );
    assert!(written.is_err());
    assert_eq!(t.objects(), before);
}

/// Sizes in a list are of compressed manifests when another engine wrote
/// them, so the merged one is compressed too.
#[test]
fn a_merged_manifest_is_no_larger_than_what_it_replaces() {
    let mut t = Table::new(&[(COUNT, "4")]);
    let list: Vec<ManifestListEntry> = (0..4)
        .map(|m| {
            let entries: Vec<ManifestEntry> = (0..500)
                .map(|n| {
                    let name = format!("part-{m}-{n}-{}", Uuid::new_v4());
                    t.entry(&name, Status::Existing, 1, Some(1))
                })
                .collect();
            t.manifest(&entries, 1)
        })
        .collect();
    let sum: i64 = list.iter().map(|m| m.manifest_length).sum();
    t.install(&list, 1);
    t.commit(&["n"], &[]);
    let merged = t.list()[0].manifest_length;
    assert!(merged <= sum);
    assert_eq!(t.scanned().len(), 2001);

    let codec = |t: &Table| {
        let key = t.key(&t.list()[0].manifest_path);
        let bytes = t.io.get_bytes(&key).unwrap();
        let avro = apache_avro::Reader::new(&bytes[..]).unwrap();
        // The library keeps the codec to itself, the file names it.
        assert_eq!(avro.user_metadata()["content"], b"data");
        bytes[..4096].windows(7).any(|w| w == b"deflate")
    };
    assert!(codec(&t));

    // Nor does a rewrite of one of its files make it larger.
    let one = t.entries(&t.list()[0])[0].data_file.file_path.clone();
    let one = one
        .rsplit('/')
        .next()
        .unwrap()
        .trim_end_matches(".parquet")
        .to_string();
    t.commit(&["m"], &[&one]);
    assert!(t.list()[0].manifest_length < merged + merged / 10);
    assert!(codec(&t));
    assert_eq!(t.scanned().len(), 2001);
}

fn soon() -> Instant {
    Instant::now() + READ_BUDGET
}

/// The manifests of `list` in a store that takes `wait` to answer.
fn slow_copy(t: &Table, list: &[ManifestListEntry], wait: Duration) -> StorageIo {
    use object_store::{memory::InMemory, throttle};
    let store = InMemory::new();
    for manifest in list {
        let key = t.key(&manifest.manifest_path);
        let bytes = t.io.get_bytes(&key).unwrap();
        t.io.read(async {
            let to = object_store::path::Path::from(key.as_str());
            object_store::ObjectStoreExt::put(&store, &to, bytes.into())
                .await
                .map_err(|e| StorageError::Http(e.to_string()))
        })
        .unwrap();
    }
    let config = throttle::ThrottleConfig {
        wait_get_per_call: wait,
        ..Default::default()
    };
    StorageIo::test_handle(
        Box::new(throttle::ThrottledStore::new(store, config)),
        "slow",
    )
}

/// The commit of a later snapshot.
fn later<'a>(t: &'a Table, schema: &'a crate::catalog::metadata::Schema) -> Target<'a> {
    Target {
        bodies: None,
        location: &t.location,
        key_prefix: "",
        snapshot_id: 9999,
        sequence: 999,
        header: ManifestHeader { schema, spec_id: 0 },
    }
}

/// On a slow store each commit merges what it can read in its time, so the
/// next ones have less to do.
#[test]
fn a_slow_store_does_not_stop_the_merges() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    for n in 0..120 {
        t.commit(&[&format!("f{n}")], &[]);
    }
    t.md.properties.clear();
    let slow = slow_copy(&t, &t.list(), Duration::from_millis(150));
    let schema = t.md.current_schema().unwrap().clone();
    let target = later(&t, &schema);
    let mut carried = t.list();
    let begin = Instant::now();
    // Time for one or two rounds of eight, of fifteen.
    let end = begin + Duration::from_millis(400);
    let merged = merge_one_batch(&slow, &mut carried, 1, policy(&[]), target, end)
        .unwrap()
        .unwrap();
    assert!((2..=24).contains(&merged.replaced), "{}", merged.replaced);
    assert_eq!(carried.len(), 120 - merged.replaced + 1);
    let live: i64 = carried
        .iter()
        .map(|m| m.added_files_count.unwrap() + m.existing_files_count.unwrap())
        .sum();
    assert_eq!(live, 120);

    // Out of time from the start: the commit goes on with the list it has.
    for manifest in &mut carried[2..4] {
        manifest.added_files_count = Some(0);
    }
    let before = carried.clone();
    let now = Instant::now();
    assert!(
        merge_one_batch(&slow, &mut carried, 99, policy(&[]), target, now)
            .unwrap()
            .is_none()
    );
    let begin = Instant::now();
    retire_dead(&slow, &mut carried, target, now).unwrap();
    assert!(begin.elapsed() < Duration::from_millis(100));
    assert_eq!(carried, before);
}

/// What the time of a commit does not suffice for waits for a later one.
#[test]
fn a_read_out_of_time_has_no_answer() {
    let mut t = Table::new(&[]);
    t.commit(&["a"], &[]);
    let list = t.list();
    let object = (
        t.key(&list[0].manifest_path),
        u64::try_from(list[0].manifest_length).unwrap(),
    );
    let read = |objects: &[(String, u64)], budget| {
        t.io.read_many(objects, 2, budget, |i, bytes| (i, bytes.len() as u64))
            .unwrap()
    };
    let short = (object.0.clone(), object.1 - 1);
    assert_eq!(
        read(&[object.clone(), short, object.clone()], READ_BUDGET),
        [Some((0, object.1)), None, Some((2, object.1))]
    );
    assert_eq!(read(&[object], Duration::ZERO), [None]);
}

/// Running out of time is no error, however little there was: with a timer of
/// whole milliseconds the limits of all reads can fall due at once.
#[test]
fn the_end_of_the_time_is_never_an_error() {
    let mut t = Table::new(&[]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    let list = t.list();
    let slow = slow_copy(&t, &list, Duration::from_millis(20));
    let objects: Vec<_> = list
        .iter()
        .map(|m| {
            (
                t.key(&m.manifest_path),
                u64::try_from(m.manifest_length).unwrap(),
            )
        })
        .collect();
    for n in 0..60 {
        let left = Duration::from_micros(n * 25);
        let answers = slow.read_many(&objects, 3, left, |_, _| ()).unwrap();
        assert_eq!(answers.len(), 3);
    }
}

/// The two steps have one time together: when the first uses it up, the
/// second reads nothing.
#[test]
fn both_steps_share_their_time() {
    let mut t = Table::new(&[]);
    let list: Vec<ManifestListEntry> = (0..32)
        .map(|n| {
            let e = t.entry(&format!("dead{n}"), Status::Deleted, 1, Some(1));
            t.manifest(&[e], 1)
        })
        .chain((0..4).map(|n| {
            let e = t.entry(&format!("f{n}"), Status::Added, 1, Some(1));
            t.manifest(&[e], 1)
        }))
        .collect();
    t.install(&list, 1);
    let schema = t.md.current_schema().unwrap().clone();
    // Four rounds of eight for the first step, and time for two. A test that
    // was stopped for a while may get a third.
    let slow = slow_copy(&t, &list, Duration::from_millis(200));
    let target = later(&t, &schema);
    let mut carried = list.clone();
    let budget = Duration::from_millis(500);
    let merged = shorten(
        &slow,
        &mut carried,
        1,
        policy(&[(COUNT, "2")]),
        target,
        budget,
    )
    .unwrap();
    assert!(merged.is_none());
    assert!((12..=36).contains(&carried.len()), "{}", carried.len());
    // With time for both, both are done.
    let mut carried = list.clone();
    let merged = shorten(
        &t.io,
        &mut carried,
        1,
        policy(&[(COUNT, "2")]),
        target,
        READ_BUDGET,
    )
    .unwrap();
    assert_eq!((merged.unwrap().replaced, carried.len()), (4, 1));
}

#[test]
fn a_backlog_is_merged_over_several_commits() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    for n in 0..300 {
        t.commit(&[&format!("f{n:03}")], &[]);
    }
    assert_eq!(t.list().len(), 300);
    t.md.properties.clear();
    let replaced = t.commit(&["g"], &[])["manifests-replaced"].clone();
    assert_eq!(replaced, BATCH_MAX.to_string());
    assert_eq!(t.list().len(), 300 - BATCH_MAX + 2);
    let summary = t.commit(&["h"], &[]);
    assert!(!summary.contains_key("manifests-replaced"));
    assert_eq!(t.scanned().len(), 302);
}

/// Merging changes no row: a manifest it cannot take stays, and the commit
/// goes on, here without a merge of the two others: they are fewer than the
/// count. A manifest that is not there is an error of the table.
#[test]
fn a_manifest_that_cannot_be_merged_stays_and_a_missing_one_is_an_error() {
    let mut t = Table::new(&[(COUNT, "4")]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    let broken = t.list()[1].manifest_path.clone();
    let key = t.key(&broken);
    let good = t.io.get_bytes(&key).unwrap();
    t.io.put_bytes(&key, b"not avro".to_vec()).unwrap();
    let written = t.try_commit(&["d"], &[]).unwrap();
    assert!(!written.snapshot.summary.contains_key("manifests-replaced"));
    let mut after = Table::new(&[]);
    after.location.clone_from(&t.location);
    after.io =
        StorageIo::open(&crate::storage::parse_location(&t.location).unwrap(), None).unwrap();
    after.md = t.md.clone();
    after.make_current(written.snapshot);
    assert!(after.list().iter().any(|m| m.manifest_path == broken));
    t.io.put_bytes(&key, good).unwrap();
    assert_eq!(after.scanned(), ["a", "b", "c", "d"]);

    let file = t.location.trim_start_matches("file://").to_string() + "/" + &key;
    std::fs::remove_file(file).unwrap();
    assert!(t.try_commit(&["e"], &[]).is_err());
}

/// The bytes of the manifest a commit adds, in `the_limit_holds_as_a_formula`.
#[derive(Clone, Copy)]
enum New {
    /// A few hundred, and one in so many commits half the target or more.
    Small(u64),
    /// From a quarter of the target to just under it, and one in so many
    /// commits half the target or more.
    Spread(u64),
    /// A third of the target, so that three never fit together.
    Third,
}

fn bytes_of(new: New, target: u64, next: &mut impl FnMut() -> u64) -> u64 {
    match new {
        New::Small(large) => {
            if large > 0 && next().is_multiple_of(large) {
                target / 2 + next() % (target / 2)
            } else {
                300 + next() % 2_000
            }
        }
        New::Spread(large) => {
            if large > 0 && next().is_multiple_of(large) {
                target / 2 + next() % (target / 2)
            } else {
                target / 4 + next() % (3 * target / 4)
            }
        }
        New::Third => target / 3 + next() % (target / 30),
    }
}

/// The most manifests of a snapshot with these bytes together, at the
/// defaults.
fn bound(bytes: u64) -> usize {
    99 + 2 * usize::try_from(bytes.div_ceil(8 * 1024 * 1024)).unwrap() - 1
}

/// What one commit does to lengths, as `the_limit_holds_as_a_formula`
/// documents it. `pending` is the bytes of the manifest the commit adds, if
/// it adds one. `write_again` and `leave_without` are asked of each manifest
/// by its place; only a manifest with a live file is written again, and
/// only one written again can lose its last live file. The order is the
/// writer's: it writes manifests again, leaves out those that an earlier
/// commit left without a live file, and merges one batch, in which a
/// manifest it wrote again is like any other while it has a live file. One
/// it left without stays, and goes with the next commit. Returns the count
/// of manifests and their bytes together after the commit.
fn commit(
    policy: &MergePolicy,
    next: &mut impl FnMut() -> u64,
    list: &mut Vec<(u64, bool, bool)>,
    pending: Option<u64>,
    write_again: impl Fn(usize) -> bool,
    leave_without: impl Fn(usize) -> bool,
) -> (usize, u64) {
    for manifest in list.iter_mut() {
        manifest.1 = false;
    }
    for (at, manifest) in list.iter_mut().enumerate() {
        manifest.1 = !manifest.2 && write_again(at);
        manifest.2 |= manifest.1 && leave_without(at);
    }
    let mut seen = 0;
    list.retain(|m| {
        !(m.2 && !m.1 && {
            seen += 1;
            seen <= BATCH_MAX
        })
    });
    let stays = |m: &(u64, bool, bool)| m.1 && m.2;
    // What stays is in the list, and counts like the manifest it adds.
    let pending_count = usize::from(pending.is_some()) + list.iter().filter(|m| stays(m)).count();
    let positions: Vec<usize> = (0..list.len()).filter(|&i| !stays(&list[i])).collect();
    let sizes: Vec<u64> = positions.iter().map(|&i| list[i].0).collect();
    if let Some(batch) = policy.batch(&sizes, pending_count) {
        let first = positions[batch.start];
        let total: u64 = batch.clone().map(|i| sizes[i]).sum();
        let live = batch.clone().any(|i| !list[positions[i]].2);
        let merged: BTreeSet<usize> = batch.map(|i| positions[i]).skip(1).collect();
        let mut out = Vec::with_capacity(list.len());
        for (i, manifest) in list.drain(..).enumerate() {
            if i == first {
                out.push((total / (1 + next() % 8), true, !live));
            } else if !merged.contains(&i) {
                out.push(manifest);
            }
        }
        *list = out;
    }
    if let Some(bytes) = pending {
        list.push((bytes, true, false));
    }
    (list.len(), list.iter().map(|m| m.0).sum())
}

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// The limit as a formula over what a reader sees in a snapshot: with N the
/// manifests of its list and S their bytes together, at the defaults
/// N is at most 99 + 2 * ceil(S / 8,388,608) - 1, and at most 99 while S
/// is at most 8,388,608 and nothing was left without a live file. Checked
/// on what a commit does to lengths alone, without files: the policy
/// chooses one batch, which becomes one manifest of at most the bytes of
/// its parts at the place of the oldest; what a commit wrote again is
/// merged like any other while it has a live file; and what a commit left
/// without a live file goes with the next one, at most `BATCH_MAX` a
/// commit. Not in it: the read limit
/// and the two seconds, and manifests that have to stay.
#[test]
fn the_limit_holds_as_a_formula() {
    let policy = MergePolicy::of(&BTreeMap::new());
    let target = 8 * 1024 * 1024u64;
    // A name; in one commit in so many some manifests are written again, or
    // left without a live file, up to so many at a time.
    let shapes: [(&str, New, u64, u64, u64); 11] = [
        ("appends", New::Small(0), 1, 0, 0),
        ("large manifests", New::Small(20), 1, 0, 0),
        ("written again", New::Small(0), 1, 3, 0),
        ("without live files", New::Small(0), 3, 0, 3),
        ("many of both", New::Small(20), 10, 40, 40),
        ("spread", New::Spread(0), 1, 0, 0),
        ("spread, rarely gone", New::Spread(0), 10, 0, 3),
        ("spread, rarely written again", New::Spread(0), 10, 3, 0),
        ("a third of the target", New::Third, 1, 0, 0),
        ("spread, rarely many of both", New::Spread(0), 50, 40, 40),
        (
            "spread and large, rarely many of both",
            New::Spread(3),
            50,
            40,
            40,
        ),
    ];
    let mut tightest = usize::MAX;
    for (name, new, often, again, gone) in shapes {
        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        let mut next = || random(&mut state);
        let (mut most, mut least_slack) = (0, usize::MAX);
        for _ in 0..400 {
            // Bytes, written by this commit, without a live file.
            let mut list: Vec<(u64, bool, bool)> = Vec::new();
            for _ in 0..500 {
                let (mut written, mut left) = (BTreeSet::new(), BTreeSet::new());
                for (set, count) in [(&mut written, again), (&mut left, gone)] {
                    for _ in 0..if next().is_multiple_of(often) {
                        next() % (count + 1)
                    } else {
                        0
                    } {
                        if list.is_empty() {
                            break;
                        }
                        set.insert(usize::try_from(next()).unwrap() % list.len());
                    }
                }
                // A manifest written again is often smaller afterwards.
                for &at in &written {
                    if next().is_multiple_of(2) {
                        list[at].0 = 100 + next() % 900;
                    }
                }
                let pending = (!next().is_multiple_of(3)).then(|| bytes_of(new, target, &mut next));
                let (count, bytes) = commit(
                    &policy,
                    &mut next,
                    &mut list,
                    pending,
                    |at| written.contains(&at),
                    |at| left.contains(&at),
                );
                assert!(
                    count <= bound(bytes),
                    "{name}: {count} manifests of {bytes} bytes"
                );
                // Nothing left without a live file, and all within one
                // target: a single bin, which waits for the count.
                if gone == 0 && bytes <= target {
                    assert!(count <= 99, "{name}: {count} manifests of {bytes} bytes");
                }
                most = most.max(count);
                least_slack = least_slack.min(bound(bytes) - count);
            }
        }
        // Each shape must grow enough to be worth modelling.
        assert!(most >= 15, "{name}: {most}");
        tightest = tightest.min(least_slack);
    }
    // Somewhere the formula is close to what happens.
    assert!(tightest <= 1, "{tightest}");
}

/// Commits that each write again every carried manifest, each keeping a
/// live file, and add one, are merged like any others: the count comes down
/// before it reaches the limit, whether every commit is such or every other
/// one. (Until 2026-12-30 a commit could not merge what it wrote itself,
/// and each such commit put one more manifest on the last count.)
#[test]
fn commits_that_write_again_every_manifest_are_merged_like_any_other() {
    let policy = MergePolicy::of(&BTreeMap::new());
    for every_other in [false, true] {
        let mut next = || 1_u64;
        let mut list = Vec::new();
        let (mut most, mut least_slack) = (0, usize::MAX);
        for step in 0..2_000 {
            let again = !every_other || step % 2 == 1;
            let (count, bytes) = commit(
                &policy,
                &mut next,
                &mut list,
                Some(1_000),
                |_| again,
                |_| false,
            );
            assert!(
                count <= bound(bytes),
                "every other {every_other}, step {step}: {count} of {bytes}"
            );
            most = most.max(count);
            least_slack = least_slack.min(bound(bytes) - count);
        }
        assert_eq!((most, least_slack), (99, 1), "every other {every_other}");
    }
    // The first such commit after a full bin merges it at once.
    let mut next = || 1_u64;
    let mut list = Vec::new();
    for _ in 0..99 {
        commit(
            &policy,
            &mut next,
            &mut list,
            Some(1_000),
            |_| false,
            |_| false,
        );
    }
    assert_eq!(
        commit(
            &policy,
            &mut next,
            &mut list,
            Some(1_000),
            |_| true,
            |_| false
        ),
        (2, 50_500)
    );
}

/// The same through the real writer, at a merge count of 10. Every one of
/// 110 commits writes again every carried manifest, each keeping a live
/// file, and adds one: the count stays within the limit of module 05d for
/// that merge count (9 where the defaults have 99), each commit's deletions
/// are told by its manifests, and no manifest is stored that no list names.
#[test]
fn a_commit_merges_the_manifests_it_wrote_again() {
    // So many files a manifest that one can go with each of the commits a
    // manifest is carried through before it is merged.
    const FILES: usize = 12;
    let mut t = Table::new(&[(COUNT, "10")]);
    let list: Vec<ManifestListEntry> = (0..9)
        .map(|n| {
            let entries: Vec<_> = (0..FILES)
                .map(|k| t.entry(&format!("m{n}_{k}"), Status::Added, 1, Some(1)))
                .collect();
            t.manifest(&entries, 1)
        })
        .collect();
    t.install(&list, 1);
    let mut live = 9 * FILES;
    let mut most = 0;
    let mut merges = 0;
    for step in 0..110 {
        // One file of every carried manifest goes, and each keeps a live
        // file; and a manifest of as many files comes.
        let carried = t.list().len();
        let gone: Vec<String> = t
            .list()
            .iter()
            .filter_map(|m| {
                let entries = t.entries(m);
                let live: Vec<&ManifestEntry> = entries
                    .iter()
                    .filter(|e| e.status != Status::Deleted)
                    .collect();
                live.first().filter(|_| live.len() > 1).map(|e| {
                    e.data_file
                        .file_path
                        .rsplit('/')
                        .next()
                        .unwrap()
                        .trim_end_matches(".parquet")
                        .to_string()
                })
            })
            .collect();
        let added: Vec<String> = (0..FILES).map(|k| format!("s{step}_{k}")).collect();
        let gone: Vec<&str> = gone.iter().map(String::as_str).collect();
        let added: Vec<&str> = added.iter().map(String::as_str).collect();
        assert_eq!(gone.len(), carried, "{step}");
        let summary = t.commit(&added, &gone);
        assert_eq!(summary["rewritten-manifests"], carried.to_string());
        merges += usize::from(summary.contains_key("manifests-replaced"));
        let list = t.list();
        let count = list.len();
        let bytes: u64 = list
            .iter()
            .map(|m| u64::try_from(m.manifest_length).unwrap())
            .sum();
        // All of them fit one bin, so the limit is one short of the count.
        assert!(
            bytes <= 8 * 1024 * 1024 && count <= 9,
            "{step}: {count} manifests of {bytes} bytes"
        );
        most = most.max(count);
        live += FILES;
        live -= gone.len();
        if step % 10 == 0 {
            let id = t.md.current_snapshot_id.unwrap();
            let deleted = list
                .iter()
                .flat_map(|m| t.entries(m))
                .filter(|e| e.status == Status::Deleted && e.snapshot_id == id)
                .count();
            assert_eq!(
                deleted,
                gone.len(),
                "{step}: {:?}",
                summary.get("manifests-replaced")
            );
            assert_eq!(t.scanned().len(), live, "{step}");
        }
    }
    // The count comes down before it reaches the limit: at most one short
    // of the merge count, as for appends.
    assert_eq!(most, 9);
    assert!(merges >= 12, "{merges}");
    assert_eq!(t.scanned().len(), live);
    assert_eq!(t.unlisted(), Vec::<String>::new());
    // A commit that deletes nothing adds one manifest and merges nothing
    let summary = t.commit(&["last"], &[]);
    assert!(!summary.contains_key("manifests-replaced"), "{summary:?}");
    let list = t.list();
    assert!(list.len() <= 9);
    assert_eq!(t.scanned().len(), live + 1);
}

/// The bodies a commit's walk read serve its merge: nothing is read twice.
/// The manifest the commit wrote again is served the same way, so the merge
/// takes it with the two untouched ones and keeps the commit's deletion.
#[test]
fn overwrite_merges_untouched_manifests_from_the_same_walk() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    t.commit(&["a", "a2"], &[]);
    for name in ["b", "c"] {
        t.commit(&[name], &[]);
    }
    t.md.properties.clear();
    t.md.properties.insert(COUNT.into(), "2".into());
    let deleted = vec![DeletedDataFile {
        file_path: t.path("a"),
        record_count: 1,
        file_size_in_bytes: 100,
    }];
    crate::storage::begin_origin_capture();
    let walk = crate::snapshot_write::Overwrite::plan(&t.md, &t.io, None, &deleted, false).unwrap();
    let operations = crate::storage::end_origin_capture();
    assert_eq!((operations.whole_gets, operations.stream_gets), (1, 3));
    // Only the middle object was written after this walk. Exercise a
    // mixed batch independently of the final merge's all-hit batch.
    let mut list = t.list();
    let extra = t.manifest(&[t.entry("extra", Status::Added, 1, Some(1))], 1);
    list.insert(1, extra);
    let schema = t.md.current_schema().unwrap();
    let mut target = later(&t, schema);
    target.bodies = Some(&walk.bodies);
    let answers = target
        .read(&t.io, &list, &[2, 1, 0], soon(), |bytes, _| {
            crate::manifest::parse_manifest(bytes).unwrap()[0]
                .data_file
                .file_path
                .clone()
        })
        .unwrap();
    assert_eq!(
        answers,
        [Some(t.path("b")), Some(t.path("extra")), Some(t.path("a"))]
    );
    // Make any accidental second read of the originals observable.
    for item in t.list() {
        let path = t.dir.path().join(t.key(&item.manifest_path));
        std::fs::rename(&path, path.with_extension("moved")).unwrap();
    }
    crate::storage::begin_origin_capture();
    let written = write_table_snapshot(
        &t.io,
        &t.location,
        &[],
        SnapshotParams {
            snapshot_id: 77,
            timestamp_ms: 1,
            parent_snapshot_id: t.md.current_snapshot_id,
            last_sequence_number: t.md.last_sequence_number,
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: Vec::new(),
            deleted_files: deleted.clone(),
        },
        &t.md,
        None,
        Some(walk),
    )
    .unwrap();
    // The originals were moved, so any read of one would have failed; the
    // one written again is not read back either.
    let operations = crate::storage::end_origin_capture();
    assert_eq!(
        (operations.whole_gets, operations.stream_gets),
        (0, 0),
        "{operations:?}"
    );
    assert_eq!(written.snapshot.summary["manifests-replaced"], "3");
    t.make_current(written.snapshot);
    let list = t.list();
    assert_eq!(list.len(), 1);
    assert_eq!(
        (list[0].existing_files_count, list[0].deleted_files_count),
        (Some(3), Some(1))
    );
    let gone: Vec<_> = t
        .entries(&list[0])
        .iter()
        .filter(|e| e.status == Status::Deleted)
        .map(|e| (e.data_file.file_path.clone(), e.snapshot_id))
        .collect();
    assert_eq!(gone, [(t.path("a"), 77)]);
    assert_eq!(t.scanned(), ["a2", "b", "c"]);
}

#[test]
fn overwrite_requires_complete_answers_even_for_untouched_files() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    for name in ["a", "b"] {
        t.commit(&[name], &[]);
    }
    let mut list = t.list();
    // The optional merge can skip an unanswered item. The liveness
    // walk must not interpret an oversized or short answer as an empty file.
    let deleted = [DeletedDataFile {
        file_path: t.path("a"),
        record_count: 1,
        file_size_in_bytes: 100,
    }];
    let size = list[1].manifest_length;
    for (seq, length) in [(3, size - 1), (4, size + 1)] {
        list[1].manifest_length = length;
        t.install(&list, seq);
        assert!(
            crate::snapshot_write::Overwrite::plan(&t.md, &t.io, None, &deleted, false).is_err()
        );
    }
}

/// An object too large to retain has to be read again for rewrite.
/// Even a decodable Avro body can be missing a live survivor.
#[test]
fn manifest_length_on_overwrite_reread() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    t.commit(&["gone", "survivor"], &[]);
    let deleted = vec![DeletedDataFile {
        file_path: t.path("gone"),
        record_count: 1,
        file_size_in_bytes: 100,
    }];
    let mut walk =
        crate::snapshot_write::Overwrite::plan(&t.md, &t.io, None, &deleted, false).unwrap();
    walk.bodies = crate::snapshot_write::overwrite::Bodies::default();
    let item = &walk.list[0];
    let shorter = build_manifest_bytes_entries(&t.entries(item)[..1]).unwrap();
    assert!(i64::try_from(shorter.len()).unwrap() < item.manifest_length);
    std::fs::write(t.dir.path().join(t.key(&item.manifest_path)), shorter).unwrap();
    let outcome = write_table_snapshot(
        &t.io,
        &t.location,
        &[],
        SnapshotParams {
            snapshot_id: 77,
            timestamp_ms: 1,
            parent_snapshot_id: t.md.current_snapshot_id,
            last_sequence_number: t.md.last_sequence_number,
            schema_id: Some(0),
            partition_spec_id: 0,
            carried_manifests: Vec::new(),
            deleted_files: deleted.clone(),
        },
        &t.md,
        None,
        Some(walk),
    );
    assert!(
        matches!(outcome, Err(StorageError::Decode(_))),
        "accepted a shorter rewrite input"
    );
}

#[test]
fn manifest_length_on_optional_merge_hits_and_misses() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    t.commit(&["a"], &[]);
    let mut list = t.list();
    let walk = crate::snapshot_write::Overwrite::plan(&t.md, &t.io, None, &[], false).unwrap();
    let mut target = later(&t, t.md.current_schema().unwrap());
    list[0].manifest_length += 1;
    for bodies in [None, Some(&walk.bodies)] {
        target.bodies = bodies;
        let answers = target
            .read(&t.io, &list, &[0], soon(), |_, _| true)
            .unwrap();
        assert_eq!(answers, [None]);
    }
}

#[test]
fn manifest_length_on_required_append_recount() {
    let mut t = Table::new(&[(ENABLED, "false")]);
    t.commit(&["a"], &[]);
    let mut list = t.list();
    list[0].manifest_length += 1;
    list[0].added_rows_count = None;
    t.install(&list, 2);
    assert!(
        t.try_commit(&["b"], &[]).is_err(),
        "accepted a short recount input"
    );
}
