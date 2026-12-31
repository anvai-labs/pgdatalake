//! The per-backend memo of a table's planner statistics (module 06d):
//! what a `dynamic` plan pays for.
//!
//! A plan needs the catalog's configuration and the table's load-table
//! answer to know which snapshot it is planning: those two requests are the
//! floor of every plan. Everything else the statistics take — metadata,
//! the manifest list, the manifests — depends only on the
//! `metadata-location` that answer names. So the statistics composed for
//! one pointer are kept, keyed by the principal (catalog endpoint,
//! warehouse and token; storage credentials, as digests, never the values),
//! the table and the snapshot selector, and served again while the catalog
//! answers the same pointer. A commit moves the pointer, so a change is a
//! miss by construction.
//!
//! The pointer's path is the one name a writer may use again
//! (`storage.rs`, `fetch_metadata`): a table dropped and recreated where
//! metadata names are reused answers it for another table. So the entry
//! also remembers the table's UUID, and is served only to the table the
//! catalog's answer names, wherever the answer names it (it carries the
//! metadata; a catalog that does not leaves the pointer to decide).
//!
//! The memo is bounded, first in first out; a capacity of zero keeps
//! nothing, and every plan pays the full walk.
//!
//! What is served is what the scan session composes ([`crate::ffi::ScanSession`]):
//! per schema field, the manifest metrics of the snapshot's planned data
//! files ([`crate::stat_bounds`]).

#![cfg(feature = "host-integration")]

use std::collections::{HashMap, VecDeque};
use std::sync::{LazyLock, Mutex};

use anvai_io_contracts::scan_evidence::{Measure, Origin, ScanFacts};
use anvai_io_contracts::scan_unit::{write_inventory, InventoryDelete, InventoryFile};
use uuid::Uuid;

use crate::catalog::metadata::Schema;
use crate::reuse::scope;
use crate::scan::ScanPlan;
use crate::session::S3ClientOptions;
use crate::stat_bounds::compose_column_stat;

use crate::ffi::PgDatalakeColumnStats;

/// Tables whose statistics one backend keeps unless configured otherwise.
pub(crate) const DEFAULT_CAPACITY: usize = 64;

/// A table's planner statistics at one catalog pointer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableStats {
    /// The `metadata-location` the catalog answered when these were composed.
    pub metadata_location: String,
    /// The table the metadata at that pointer named. A table dropped and
    /// recreated is another table, whatever pointer it answers.
    pub table_uuid: Uuid,
    pub snapshot_id: i64,
    /// That snapshot's manifest list, for the statement that runs the plan.
    pub manifest_list: String,
    /// The data files' record count.
    pub rows: i64,
    /// Published inventory digest and manifest facts, independent of read conditions.
    pub scan: Option<([u8; 32], ScanFacts)>,
    /// In schema order: name, column statistics and published column bytes.
    pub fields: Vec<(String, PgDatalakeColumnStats, Measure)>,
}

impl TableStats {
    /// Project the inventory onto a single schema field, before pruning.
    pub(crate) fn field_projection(&self, idx: usize) -> Option<ScanFacts> {
        let (_, mut facts) = self.scan?;
        facts.projected_bytes = self.fields.get(idx)?.2;
        Some(facts)
    }
}

/// Sum reported sizes only for a top-level leaf with complete coverage.
/// The manifest describes the data columns, not delete or reader work.
fn column_bytes(
    field: &crate::catalog::metadata::Field,
    files: &[&crate::manifest::DataFile],
) -> Measure {
    use crate::catalog::metadata::IcebergType;

    if matches!(
        field.r#type,
        IcebergType::Unknown
            | IcebergType::Variant
            | IcebergType::Struct(_)
            | IcebergType::Map(_)
            | IcebergType::List(_)
    ) {
        return Measure::Absent;
    }
    files
        .iter()
        .try_fold(0_u64, |sum, file| {
            let size = *file.column_sizes.get(&field.id)?;
            sum.checked_add(u64::try_from(size).ok()?)
        })
        .map_or(Measure::Absent, |n| Measure::Exact(n, Origin::Manifest))
}

/// Compose a table's statistics from a planned walk, as the scan session does.
pub(crate) fn compose(
    plan: &ScanPlan,
    schema: &Schema,
    metadata_location: String,
    table_uuid: Uuid,
    manifest_list: String,
) -> TableStats {
    let files: Vec<&crate::manifest::DataFile> =
        plan.tasks.iter().map(|t| &t.entry.data_file).collect();
    let rows = plan.tasks.iter().fold(0i64, |sum, t| {
        sum.saturating_add(t.entry.data_file.record_count)
    });
    let fields = schema
        .fields
        .iter()
        .map(|f| {
            (
                f.name.clone(),
                column_stats_c(f, rows, &files),
                column_bytes(f, &files),
            )
        })
        .collect();
    TableStats {
        metadata_location,
        table_uuid,
        snapshot_id: plan.snapshot_id,
        manifest_list,
        rows,
        scan: inventory_facts(plan, table_uuid),
        fields,
    }
}

/// A saturated legacy count cannot bound physical rows. Check each count
/// before adding, and hash the same ordered inventory as a scan unit.
fn inventory_facts(plan: &ScanPlan, table_uuid: Uuid) -> Option<([u8; 32], ScanFacts)> {
    fn file(task: &crate::scan::ScanTask) -> InventoryFile<'_> {
        InventoryFile {
            path: &task.entry.data_file.file_path,
            size: Some(task.entry.data_file.file_size_in_bytes),
            sequence_number: task.sequence_number,
        }
    }

    if plan.table_uuid != table_uuid {
        return None;
    }
    let rows = plan.tasks.iter().try_fold(0_u64, |sum, task| {
        sum.checked_add(u64::try_from(task.entry.data_file.record_count).ok()?)
    })?;
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    write_inventory(
        table_uuid,
        plan.snapshot_id,
        i32::try_from(plan.schema_id).ok()?,
        plan.tasks.iter().map(file),
        plan.delete_tasks.iter().map(|task| InventoryDelete {
            file: file(task),
            content_offset: task.entry.data_file.content_offset,
            content_length: task.entry.data_file.content_size_in_bytes,
        }),
        |bytes| hash.update(bytes),
    )
    .ok()?;
    let files = u64::try_from(plan.tasks.len()).ok()?;
    Some((
        hash.finish().as_ref().try_into().ok()?,
        ScanFacts::from_inventory(rows, files),
    ))
}

/// One field's metrics in the C representation, composed over `files`: what
/// a scan session returns for the same planned data files. Both format
/// through [`PgDatalakeColumnStats::from_stat`].
pub(crate) fn column_stats_c(
    field: &crate::catalog::metadata::Field,
    record_count: i64,
    files: &[&crate::manifest::DataFile],
) -> PgDatalakeColumnStats {
    PgDatalakeColumnStats::from_stat(
        field,
        compose_column_stat(files.iter().copied(), field.id, &field.r#type),
        record_count,
    )
}

/// The memo key of one table for one principal: the catalog (endpoint,
/// warehouse, token), the storage credentials, the namespace levels, the
/// table and the selector's JSON (empty for the current snapshot). Only the
/// digest is kept.
pub(crate) fn key(
    endpoint: &str,
    warehouse: &str,
    token: &str,
    s3: &S3ClientOptions,
    namespace: &[&str],
    table: &str,
    selector_json: &str,
) -> [u8; 32] {
    scope::fingerprint(&[
        endpoint,
        warehouse,
        token,
        s3.endpoint.as_deref().unwrap_or(""),
        s3.region.as_deref().unwrap_or(""),
        s3.access_key_id.as_deref().unwrap_or(""),
        s3.secret_access_key.as_deref().unwrap_or(""),
        &namespace.join("\x1f"),
        table,
        selector_json,
    ])
}

#[derive(Default)]
struct Memo {
    capacity: usize,
    entries: HashMap<[u8; 32], TableStats>,
    order: VecDeque<[u8; 32]>,
}

/// A lock is never unwrapped with a panic: nothing called across the FFI
/// may unwind into C, and a poisoned lock only means another thread
/// panicked while holding it — the map and its order stay usable.
static MEMO: LazyLock<Mutex<Memo>> = LazyLock::new(|| {
    Mutex::new(Memo {
        capacity: DEFAULT_CAPACITY,
        ..Default::default()
    })
});

/// The statistics remembered for `key`, when they were composed at exactly
/// this `pointer` and for this table. A `table_uuid` the catalog's answer
/// names must be the one the metadata named then; an answer that names none
/// leaves the pointer to decide.
pub(crate) fn lookup(
    key: &[u8; 32],
    pointer: &str,
    table_uuid: Option<Uuid>,
) -> Option<TableStats> {
    MEMO.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entries
        .get(key)
        .filter(|stats| {
            stats.metadata_location == pointer
                && table_uuid.is_none_or(|uuid| uuid == stats.table_uuid)
        })
        .cloned()
}

/// Remember the statistics composed at `stats.metadata_location` for `key`,
/// evicting the oldest entry first when the memo is full. A capacity of
/// zero keeps nothing.
pub(crate) fn remember(key: &[u8; 32], stats: TableStats) {
    let mut memo = MEMO
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if memo.capacity == 0 {
        return;
    }
    if memo.entries.insert(*key, stats).is_none() {
        memo.order.push_back(*key);
    }
    while memo.entries.len() > memo.capacity {
        if let Some(oldest) = memo.order.pop_front() {
            memo.entries.remove(&oldest);
        } else {
            break;
        }
    }
}

/// How many tables one backend keeps. Lowering it evicts the oldest first.
pub(crate) fn set_capacity(capacity: usize) {
    let mut memo = MEMO
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    memo.capacity = capacity;
    while memo.entries.len() > memo.capacity {
        if let Some(oldest) = memo.order.pop_front() {
            memo.entries.remove(&oldest);
        } else {
            break;
        }
    }
}

/// A handle the C side reads a head's answer through; opaque in C, as a
/// scan session is, and only ever held by pointer.
pub struct PgDatalakeStatsHead {
    /// The statistics came from the memo: no object was read.
    pub hit: bool,
    stats: TableStats,
    names: Vec<std::ffi::CString>,
    location: std::ffi::CString,
}

impl PgDatalakeStatsHead {
    pub(crate) fn new(stats: TableStats, hit: bool) -> Self {
        let names = stats
            .fields
            .iter()
            .map(|(name, _, _)| std::ffi::CString::new(name.as_str()).unwrap_or_default())
            .collect();
        let location = std::ffi::CString::new(stats.metadata_location.as_str()).unwrap_or_default();
        Self {
            hit,
            stats,
            names,
            location,
        }
    }

    pub(crate) fn stats(&self) -> &TableStats {
        &self.stats
    }

    pub(crate) fn location(&self) -> &std::ffi::CString {
        &self.location
    }

    pub(crate) fn name(&self, idx: usize) -> Option<&std::ffi::CStr> {
        self.names.get(idx).map(std::ffi::CString::as_c_str)
    }
}

/// How many tables' statistics are kept. The C side never asks: a plan
/// learns a hit from its head.
#[cfg(test)]
pub(crate) fn len() -> usize {
    MEMO.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entries
        .len()
}

/// Forget every table's statistics. No production caller: a backend's memo
/// ends with the backend, and a capacity of zero empties it.
#[cfg(test)]
pub(crate) fn clear() {
    let mut memo = MEMO
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    memo.entries.clear();
    memo.order.clear();
}

/// The memo is process-wide: a test's capacity would race another test's
/// remember, so every test that touches it holds this.
#[cfg(test)]
pub(crate) fn test_serial() -> std::sync::MutexGuard<'static, ()> {
    static SERIAL: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reuse::test_origin::{
        object_path, table_objects, Answer, Origin, DEFAULT_KEY, DEFAULT_ROUTE, DEFAULT_WAREHOUSE,
        LIST, MANIFEST, METADATA, METADATA_V2,
    };

    const UUID: Uuid = Uuid::from_u128(0x9c12_d441_03fe_11ed_8122_d358_e75d_12eb);

    #[test]
    fn manifest_projection_requires_complete_field_sizes() {
        use anvai_io_contracts::scan_evidence::{Measure, Origin};

        crate::read_task_tests::with_retained_locator_plan(|read| {
            let mut plan = read.plan().clone();
            let mut schema = read.schema().clone();
            schema.fields.reverse();
            let idx = schema.fields.iter().position(|f| f.id == 7).unwrap();
            schema.fields[idx].name = "renamed".into();
            let measure = |p: &ScanPlan, s: &Schema| {
                compose(p, s, String::new(), p.table_uuid, String::new())
                    .field_projection(idx)
                    .unwrap()
                    .projected_bytes
            };
            plan.tasks[0].entry.data_file.column_sizes.insert(7, 19);
            plan.tasks[1].entry.data_file.column_sizes.remove(&7);
            assert_eq!(measure(&plan, &schema), Measure::Absent);
            plan.tasks[1].entry.data_file.column_sizes.insert(7, -1);
            assert_eq!(measure(&plan, &schema), Measure::Absent);
            plan.tasks[1].entry.data_file.column_sizes.insert(7, 23);
            plan.delete_tasks[0]
                .entry
                .data_file
                .column_sizes
                .insert(7, 100);
            assert_eq!(
                measure(&plan, &schema),
                Measure::Exact(42, Origin::Manifest)
            );
            for task in &mut plan.tasks {
                task.entry.data_file.column_sizes.insert(7, 0);
            }
            assert_eq!(measure(&plan, &schema), Measure::Exact(0, Origin::Manifest));
            for task in &mut plan.tasks {
                task.entry.data_file.column_sizes.insert(7, i64::MAX);
            }
            plan.tasks.push(plan.tasks[0].clone());
            assert_eq!(measure(&plan, &schema), Measure::Absent);
            plan.tasks.clear();
            plan.delete_tasks.clear();
            assert_eq!(measure(&plan, &schema), Measure::Exact(0, Origin::Manifest));
            schema.fields[idx].r#type = crate::catalog::metadata::IcebergType::Struct(vec![]);
            assert_eq!(measure(&plan, &schema), Measure::Absent);
        });
    }

    #[test]
    fn manifest_facts_bound_rows_with_deletes() {
        use crate::manifest::DataContent;
        crate::read_task_tests::with_retained_locator_plan(|read| {
            let mut plan = read.plan().clone();
            assert_eq!(plan.delete_tasks.len(), 1);
            assert_eq!(
                plan.delete_tasks[0].entry.data_file.content,
                DataContent::EqualityDeletes
            );
            check_scan_facts(&plan, read.schema());
            let delete = &mut plan.delete_tasks[0].entry.data_file;
            delete.content = DataContent::PositionDeletes;
            delete.equality_ids = None;
            check_scan_facts(&plan, read.schema());
        });
    }

    #[test]
    fn inventory_binds_both_puffin_range_fields() {
        use crate::catalog::digest::sha256;
        use crate::manifest::DataContent;

        crate::read_task_tests::with_retained_locator_plan(|read| {
            // Substitute a synthetic position delete in the plan only.
            // No Puffin payload is opened or decoded.
            let mut plan = read.plan().clone();
            let delete = &mut plan.delete_tasks[0].entry.data_file;
            delete.content = DataContent::PositionDeletes;
            delete.equality_ids = None;
            delete.referenced_data_file = Some(plan.tasks[0].entry.data_file.file_path.clone());
            delete.file_format = "PUFFIN".into();
            delete.file_path = "s3://warehouse/ns/events/dv.puffin".into();
            delete.file_size_in_bytes = 100;

            // Give the contract the expected range directly so exchanging
            // offset and length in the host mapping also fails the test.
            let mut bytes = Vec::new();
            write_inventory(
                plan.table_uuid,
                plan.snapshot_id,
                plan.schema_id.try_into().unwrap(),
                plan.tasks.iter().map(|task| InventoryFile {
                    path: &task.entry.data_file.file_path,
                    size: Some(task.entry.data_file.file_size_in_bytes),
                    sequence_number: task.sequence_number,
                }),
                [InventoryDelete {
                    file: InventoryFile {
                        path: &delete.file_path,
                        size: Some(100),
                        sequence_number: 2,
                    },
                    content_offset: Some(4),
                    content_length: Some(32),
                }],
                |part| bytes.extend_from_slice(part),
            )
            .unwrap();
            let mut scan = |offset, length| {
                let file = &mut plan.delete_tasks[0].entry.data_file;
                file.content_offset = Some(offset);
                file.content_size_in_bytes = Some(length);
                compose(
                    &plan,
                    read.schema(),
                    String::new(),
                    plan.table_uuid,
                    String::new(),
                )
                .scan
            };
            let (digest, facts) = scan(4, 32).unwrap();
            assert_eq!(digest, sha256(&bytes));
            assert_eq!(facts, ScanFacts::from_inventory(6, 2));
            for (offset, length) in [(5, 32), (4, 33)] {
                let (changed, unchanged) = scan(offset, length).unwrap();
                assert_ne!(changed, digest);
                assert_eq!(unchanged, facts);
            }
            assert!(scan(-1, 32).is_none());
            assert!(scan(4, -1).is_none());
        });
    }

    fn check_scan_facts(plan: &ScanPlan, schema: &Schema) {
        use anvai_io_contracts::scan_evidence::{Measure, Origin as Source, ScanFacts};

        let read =
            |p: &ScanPlan| compose(p, schema, String::new(), p.table_uuid, String::new()).scan;
        let (digest, facts) = read(plan).unwrap();
        assert_eq!(facts, ScanFacts::from_inventory(6, 2));
        assert_eq!(facts.rows, Measure::Upper(6, Source::Manifest));
        assert_eq!(facts.repeat.requests, Measure::Absent);
        let mut changed = plan.clone();
        assert!(inventory_facts(plan, Uuid::nil()).is_none());
        changed.schema_id = i64::MAX;
        assert!(read(&changed).is_none());
        changed.schema_id = plan.schema_id;
        changed.delete_tasks[0].entry.data_file.content_offset = Some(-1);
        assert!(read(&changed).is_none());
        changed.delete_tasks[0] = plan.delete_tasks[0].clone();
        changed.delete_tasks[0].sequence_number += 1;
        assert_ne!(read(&changed).unwrap().0, digest);
        changed.delete_tasks.clear();
        let (without, no_deletes) = read(&changed).unwrap();
        assert_ne!(without, digest);
        assert_eq!(facts, no_deletes);
        changed.tasks[0].entry.data_file.record_count = -1;
        assert!(read(&changed).is_none());
        changed.tasks[0].entry.data_file.record_count = i64::MAX;
        changed.tasks.truncate(1);
        changed.tasks.resize(3, changed.tasks[0].clone());
        assert!(read(&changed).is_none());
        changed.tasks.clear();
        let empty = read(&changed).unwrap().1;
        assert_eq!(empty.files, Measure::Exact(0, Source::Manifest));
        assert_eq!(empty.rows, Measure::Upper(0, Source::Manifest));
        assert_eq!(empty.first.requests, Measure::Absent);
    }

    fn stats(pointer: &str, snapshot_id: i64) -> TableStats {
        TableStats {
            metadata_location: pointer.into(),
            table_uuid: UUID,
            snapshot_id,
            manifest_list: String::new(),
            rows: snapshot_id,
            scan: None,
            fields: Vec::new(),
        }
    }

    fn memo(res: impl FnOnce(&mut Memo)) {
        let mut guard = MEMO.lock().unwrap();
        res(&mut guard);
    }

    /// Each test starts from a known capacity and nothing in the memo.
    fn reset(capacity: usize) {
        memo(|m| {
            m.entries.clear();
            m.order.clear();
            m.capacity = capacity;
        });
    }

    #[test]
    fn serves_only_the_statistics_of_the_same_pointer() {
        let _serial = test_serial();
        reset(64);
        let key = [1u8; 32];
        remember(&key, stats("s3://b/metadata/v1.json", 42));
        assert_eq!(
            lookup(&key, "s3://b/metadata/v1.json", Some(UUID)),
            Some(stats("s3://b/metadata/v1.json", 42))
        );
        assert_eq!(lookup(&key, "s3://b/metadata/v2.json", Some(UUID)), None);
        assert_eq!(
            lookup(&[2u8; 32], "s3://b/metadata/v1.json", Some(UUID)),
            None
        );
    }

    #[test]
    fn a_table_recreated_at_the_same_pointer_is_another_table() {
        let _serial = test_serial();
        reset(64);
        let key = [12u8; 32];
        let pointer = "s3://b/metadata/00000.metadata.json";
        let (first, again) = (Uuid::from_u128(1), Uuid::from_u128(2));
        remember(
            &key,
            TableStats {
                table_uuid: first,
                ..stats(pointer, 1)
            },
        );
        assert_eq!(
            lookup(&key, pointer, Some(first)).map(|s| s.snapshot_id),
            Some(1)
        );
        assert_eq!(
            lookup(&key, pointer, Some(again)),
            None,
            "the pointer names another table now"
        );
        // An answer that names no table leaves the pointer to decide.
        assert_eq!(lookup(&key, pointer, None).map(|s| s.snapshot_id), Some(1));
    }

    #[test]
    fn evicts_the_oldest_table_first() {
        let _serial = test_serial();
        reset(2);
        let (a, b, c) = ([3u8; 32], [4u8; 32], [5u8; 32]);
        let p = "s3://b/metadata/v1.json";
        remember(&a, stats(p, 1));
        remember(&b, stats(p, 2));
        remember(&c, stats(p, 3));
        assert_eq!(len(), 2);
        assert_eq!(lookup(&a, p, Some(UUID)), None);
        assert_eq!(lookup(&b, p, Some(UUID)).map(|s| s.snapshot_id), Some(2));
        assert_eq!(lookup(&c, p, Some(UUID)).map(|s| s.snapshot_id), Some(3));
    }

    #[test]
    fn replacing_a_tables_statistics_keeps_its_place_in_line() {
        let _serial = test_serial();
        reset(2);
        let (a, b) = ([6u8; 32], [7u8; 32]);
        let (p1, p2) = ("s3://b/metadata/v1.json", "s3://b/metadata/v2.json");
        remember(&a, stats(p1, 1));
        remember(&b, stats(p1, 2));
        // a's pointer moves: a is re-remembered, still the oldest in line
        remember(&a, stats(p2, 3));
        remember(&[8u8; 32], stats(p1, 4));
        assert_eq!(
            lookup(&a, p2, Some(UUID)).map(|s| s.snapshot_id),
            None,
            "a was evicted first"
        );
        assert_eq!(lookup(&b, p1, Some(UUID)).map(|s| s.snapshot_id), Some(2));
    }

    #[test]
    fn a_capacity_of_zero_keeps_nothing() {
        let _serial = test_serial();
        reset(0);
        let key = [9u8; 32];
        remember(&key, stats("s3://b/metadata/v1.json", 1));
        assert_eq!(lookup(&key, "s3://b/metadata/v1.json", Some(UUID)), None);
        assert_eq!(len(), 0);
        set_capacity(DEFAULT_CAPACITY);
    }

    #[test]
    fn lowering_the_capacity_evicts_the_oldest_first() {
        let _serial = test_serial();
        reset(64);
        let p = "s3://b/metadata/v1.json";
        for i in 0..4u8 {
            remember(&[10 + i; 32], stats(p, i64::from(i)));
        }
        set_capacity(2);
        assert_eq!(len(), 2);
        assert_eq!(lookup(&[10u8; 32], p, Some(UUID)), None);
        assert_eq!(lookup(&[11u8; 32], p, Some(UUID)), None);
        assert_eq!(
            lookup(&[12u8; 32], p, Some(UUID)).map(|s| s.snapshot_id),
            Some(2)
        );
        assert_eq!(
            lookup(&[13u8; 32], p, Some(UUID)).map(|s| s.snapshot_id),
            Some(3)
        );
        set_capacity(DEFAULT_CAPACITY);
    }

    #[test]
    fn the_key_separates_principals_credentials_tables_and_selectors() {
        let s3 = S3ClientOptions::default();
        let base = key("http://c", "w", "t", &s3, &["a"], "ev", "");
        assert_ne!(base, key("http://c", "w", "t2", &s3, &["a"], "ev", ""));
        assert_ne!(
            base,
            key(
                "http://c",
                "w",
                "t",
                &s3,
                &["a"],
                "ev",
                "{\"kind\":\"id\",\"value\":1}"
            )
        );
        assert_ne!(base, key("http://c", "w", "t", &s3, &["a"], "ev2", ""));
        assert_ne!(base, key("http://c", "w", "t", &s3, &["b"], "ev", ""));
        let other = S3ClientOptions {
            secret_access_key: Some("s".into()),
            ..S3ClientOptions::default()
        };
        assert_ne!(base, key("http://c", "w", "t", &other, &["a"], "ev", ""));
    }

    /// A table whose unfiltered inventory holds a file the reader cannot
    /// admit, as a mixed-format table's does: the head refuses it as the scan
    /// open does — the inventory is validated before any manifest count is
    /// consumed (module 02f) — and remembers nothing.
    #[test]
    fn an_inventory_the_reader_cannot_admit_leaves_no_statistics() {
        let _serial = test_serial();
        crate::storage::test_allow_local_stores();
        memo(|m| {
            m.entries.clear();
            m.order.clear();
            m.capacity = DEFAULT_CAPACITY;
        });

        // The reader admits Parquet data files: the fixture table's one
        // data file becomes an ORC file, in its manifest and the list.
        let mut objects = table_objects();
        let mut entries =
            crate::manifest::parse_manifest(&objects[&object_path(MANIFEST)]).unwrap();
        entries[0].data_file.file_format = "orc".into();
        let manifest = crate::snapshot_write::build_manifest_bytes_entries(&entries).unwrap();
        let list = crate::manifest::parse_manifest_list(&objects[&object_path(LIST)]).unwrap();
        let list: Vec<_> = list
            .into_iter()
            .map(|mut entry| {
                if entry.manifest_path == MANIFEST {
                    entry.manifest_length = i64::try_from(manifest.len()).unwrap();
                }
                entry
            })
            .collect();
        objects.insert(object_path(MANIFEST), manifest);
        objects.insert(
            object_path(LIST),
            crate::snapshot_write::build_manifest_list_bytes(&list).unwrap(),
        );

        let origin = Origin::start(objects, METADATA);
        let client = origin.host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret");
        let s3 = S3ClientOptions {
            endpoint: Some(origin.endpoint.clone()),
            region: Some("us-east-1".into()),
            access_key_id: Some(DEFAULT_KEY.into()),
            secret_access_key: Some("secret".into()),
            path_style: true,
        };
        let key = key(
            &origin.endpoint,
            DEFAULT_WAREHOUSE,
            "",
            &s3,
            &["analytics"],
            "events",
            "",
        );

        let error = client
            .stats_head(&["analytics"], "events", None, key)
            .expect_err("an inventory the reader cannot admit gave statistics");
        assert_eq!(
            error.0,
            crate::read_binding::PgDatalakeReadStatus::ReadUnsupported,
            "{error:?}"
        );
        assert_eq!(len(), 0, "a refusal remembers nothing");
    }

    /// What a hit may ask of the origin: the configuration and one
    /// load-table, and no object.
    fn assert_a_hit_cost_two_catalog_requests(served: &[crate::reuse::test_origin::Served]) {
        assert_eq!(
            served.len(),
            2,
            "configuration and load-table only: {served:?}"
        );
        assert!(
            served.iter().all(|served| served.path.starts_with("/v1/")),
            "no object read on a hit: {served:?}"
        );
        assert_eq!(
            served
                .iter()
                .filter(|served| served.path.contains("/tables/events"))
                .count(),
            1,
            "one load-table: {served:?}"
        );
        assert_eq!(
            served
                .iter()
                .filter(|served| served.path.contains("/config"))
                .count(),
            1,
            "one configuration: {served:?}"
        );
    }

    /// Against the mock origin: the first head reads metadata and the
    /// manifests, for the table the metadata names; the second costs exactly
    /// the two catalog requests; a moved pointer (another engine's commit) is
    /// a miss that reads again.
    #[test]
    fn head_hits_on_an_unchanged_pointer_and_misses_on_a_commit() {
        let _serial = test_serial();
        crate::storage::test_allow_local_stores();
        memo(|m| {
            m.entries.clear();
            m.order.clear();
            m.capacity = DEFAULT_CAPACITY;
        });
        let origin = Origin::start(table_objects(), METADATA);
        let client = origin.host_client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "secret");
        let s3 = S3ClientOptions {
            endpoint: Some(origin.endpoint.clone()),
            region: Some("us-east-1".into()),
            access_key_id: Some(DEFAULT_KEY.into()),
            secret_access_key: Some("secret".into()),
            path_style: true,
        };
        let key = key(
            &origin.endpoint,
            DEFAULT_WAREHOUSE,
            "",
            &s3,
            &["analytics"],
            "events",
            "",
        );

        let mark = origin.mark();
        let (first, hit) = client
            .stats_head(&["analytics"], "events", None, key)
            .unwrap();
        assert!(!hit);
        assert_eq!(first.snapshot_id, 42);
        assert_eq!(first.rows, 3);
        assert_eq!(first.fields.len(), 1);
        assert_eq!(first.fields[0].0, "id");
        assert_eq!(first.fields[0].1.field_id, 1);
        assert_eq!(first.fields[0].1.type_code, 2, "long");
        // The fixture's manifest carries a record count and no column
        // metrics: the composition leaves the field's counts and bounds
        // empty, as it does for a scan session.
        assert_eq!(first.fields[0].1.record_count, 3);
        assert_eq!(first.fields[0].1.files, 1);
        assert_eq!(first.fields[0].1.files_with_bounds, 0);
        assert_eq!(first.fields[0].1.lower.kind, 0);
        assert_eq!(first.metadata_location, METADATA);
        // The table the metadata at the pointer named.
        assert_eq!(first.table_uuid, UUID);
        let walk = origin.since(mark);
        assert!(
            walk.iter().any(|served| served.path.contains("/metadata/")),
            "the first head reads objects: {walk:?}"
        );
        // Kept for that table only: the same pointer is not another table's.
        assert_eq!(lookup(&key, METADATA, Some(UUID)), Some(first.clone()));
        assert_eq!(lookup(&key, METADATA, Some(Uuid::nil())), None);

        let mark = origin.mark();
        let (second, hit) = client
            .stats_head(&["analytics"], "events", None, key)
            .unwrap();
        assert!(hit, "the pointer did not move");
        assert_eq!(second, first);
        let served = origin.since(mark);
        assert_a_hit_cost_two_catalog_requests(&served);

        // Another engine commits: the catalog answers another pointer.
        origin.point(DEFAULT_ROUTE, METADATA_V2);
        let (after, hit) = client
            .stats_head(&["analytics"], "events", None, key)
            .unwrap();
        assert!(!hit, "a moved pointer is a miss");
        assert_eq!(after.snapshot_id, 43);
        assert_eq!(after.metadata_location, METADATA_V2);
        assert_eq!(after.table_uuid, UUID, "the same table");

        // And the memo now answers for the new pointer.
        let mark = origin.mark();
        let (again, hit) = client
            .stats_head(&["analytics"], "events", None, key)
            .unwrap();
        assert!(hit);
        assert_eq!(again, after);
        assert_eq!(origin.since(mark).len(), 2);

        // A catalog that carries the metadata in its answer names the table
        // there: another table at the same pointer is a miss.
        for (uuid, same) in [(UUID, true), (Uuid::from_u128(7), false)] {
            let stored = origin.object(&object_path(METADATA_V2)).unwrap();
            let mut inline: serde_json::Value = serde_json::from_slice(&stored).unwrap();
            inline["table-uuid"] = uuid.to_string().into();
            let answer = serde_json::json!({
                "metadata-location": METADATA_V2, "config": {}, "metadata": inline,
            });
            origin.script(DEFAULT_ROUTE, Answer::Body(answer.to_string().into_bytes()));
            let (_, hit) = client
                .stats_head(&["analytics"], "events", None, key)
                .unwrap();
            assert_eq!(hit, same, "table {uuid}");
        }
    }
}
