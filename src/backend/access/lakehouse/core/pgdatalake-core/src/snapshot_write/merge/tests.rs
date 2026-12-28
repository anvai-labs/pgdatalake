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
    _dir: tempfile::TempDir,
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
            _dir: dir,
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
        let count = |s: Status| Some(entries.iter().filter(|e| e.status == s).count() as i64);
        ManifestListEntry {
            manifest_path: format!("{}/{name}", self.location),
            manifest_length: bytes.len() as i64,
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
            manifest_length: bytes.len() as i64,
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
        let live = |s: Status| entries.iter().filter(|e| e.status == s).count() as i64;
        assert_eq!(manifest.added_files_count, Some(live(Status::Added)));
        assert_eq!(manifest.existing_files_count, Some(live(Status::Existing)));
        assert_eq!(manifest.deleted_files_count, Some(0));
        assert_eq!(
            manifest.min_sequence_number,
            entries.iter().map(|e| e.sequence_number.unwrap()).min()
        );
        for e in entries {
            let path = e.data_file.file_path;
            let n = names.iter().position(|n| t.path(n) == path).unwrap() as i64;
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

/// What a snapshot deletes is told by its own manifests, so a merge in the
/// same commit leaves those alone.
#[test]
fn a_merge_keeps_the_deletions_of_its_own_snapshot() {
    let mut t = Table::new(&[(COUNT, "4")]);
    for name in ["a", "b", "c"] {
        t.commit(&[name], &[]);
    }
    let summary = t.commit(&["d"], &["a"]);
    assert_eq!(summary["manifests-replaced"], "2");
    let id = t.md.current_snapshot_id.unwrap();
    let deleted: Vec<_> = t
        .list()
        .iter()
        .flat_map(|m| t.entries(m))
        .filter(|e| e.status == Status::Deleted)
        .map(|e| (e.data_file.file_path, e.snapshot_id))
        .collect();
    assert_eq!(deleted, [(t.path("a"), id)]);
    assert_eq!(t.scanned(), ["b", "c", "d"]);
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
    let last = &carried[6];
    assert_eq!(
        (
            carried.len(),
            last.existing_files_count,
            last.existing_rows_count
        ),
        (7, Some(2), Some(2))
    );
    assert_eq!(last.manifest_length, merged.bytes.len() as i64);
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
        list[0].manifest_length as u64,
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
        .map(|m| (t.key(&m.manifest_path), m.manifest_length as u64))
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
