# 14 — Iceberg v3 Conformance & v2→v3 Migration

*(2026-11-20, after M2 slice 28. Written from the v3-alignment pass: this
doc is the single authority for what "Iceberg v3 conformance" means for
this fork — which v3 features are required, which are gated loudly until
implemented, and how managed tables migrate v2→v3. Other docs reference
here instead of re-stating v3 policy.)*

## 1. Conformance target and the governing principle

**Target: the current Iceberg v3 table spec.** v2 remains a supported,
fully-tested read surface; v3 is the required end state. The goal doc
(00-goals #7) already commits to v3 — what was missing is the operational
definition. This doc supplies it.

**Governing principle — never misread.** A construct this fork does not
implement must produce a **loud error at plan/decode time**, never a
plausible-looking result. Pushdown bugs that eliminate files lose rows
silently (13-review #4); the same logic applies to format features: a v3
table whose deletion vectors we do not apply must not scan — it must
error. Every gate below is written against that principle.

## 2. Feature status matrix

Tiers: **R** = required for v1 read correctness · **W** = required for
managed writes · **D** = deferred, gated loudly until landed ·
**X** = explicitly out of scope (recorded so absence is a decision).

| # | v3 feature | Tier | Status |
|---|---|---|---|
| 1 | Metadata model: schemas, snapshots (+`first-row-id`), refs, partition specs, sort orders, summary maps | R/W | **Parsed** — `anvai-io-contracts/src/metadata.rs` decodes `format-version: 3` and the v3 snapshot fields; unit-tested |
| 2 | Scoped published reads | R | The enrolled FDW and native Rust stream admit v2 and the v3 Parquet profile below. The bound TableAM also reads the single enrolled v3 anchor described below. The native append publisher requires v2. |
| 3 | Manifest `content` routing: DATA / POSITION_DELETES / EQUALITY_DELETES applied | R | **Done** — slice 20 + 13-review #5 (v2 delete application, live-verified); **unknown numeric content values fail the manifest decode loudly; a v3 DV uses position-delete content and Puffin format** (`manifest.rs` — no silent fallback) |
| 4 | Manifest-selected Puffin deletion vectors | R | Both ordinary and scoped v3 readers select live blobs by target URI, offset and length and verify cardinality, CRC, applicable sequence and row bounds. A removed sibling in the same object leaves live blobs intact. Only the ordinary reader admits a historical descriptor-free single-vector container, including legacy data content. The hand-built and Trino-produced fixtures provide separate evidence. [Selection rules](modules/02g-predicate-evidence.md#apply-only-the-live-deletion-vector) |
| 5 | Managed DV emission | W | Target default for newly created managed tables is v3. The Rust core prepares one replacement vector against the exact main parent. Managed publication, lineage, conflict detection and the local-to-published handoff must pass the promotion gate below. |
| 6 | Equality deletes | R | Apply supported equality deletes using data-sequence and partition applicability, including supported delete files retained during an upgrade. The proposed managed mutation writer emits position-based DVs. |
| 7 | Row lineage | W | V3 writers must assign lineage to new rows and preserve it across rewrites according to the format rules. The scoped reader projects user columns. Trino 484 verified the fixture's inherited row IDs, last-updated sequences and physical files at three exact pins. Managed writer lineage assignment and preservation remain promotion gates. |
| 8 | Column defaults | R/W | The scoped v3 profile refuses a schema with a non-null initial default at admission. Synthesizing defaults for missing historical columns landed on the unscoped path (2026-12-11, spec 05 §4); the scoped profile's admission and write defaults remain separate work (V5). |
| 9 | `timestamp_ns` / `timestamp_ntz_ns` | D | Mapped with documented truncation policy (doc 05 §2, `lakehouse.nanosecond_mode`); **loud** when ns ≠ 0 and mode = error |
| 10 | `unknown` type | D | Parsed; opaque column; managed-write type gate rejects (loud) |
| 11 | `variant` | D | Parsed; `jsonb` read via the v2 unshredded path (doc 05 §3); write deferred |
| 12 | `geometry` / `geography` | X→D | **Not parsed — schema decode errors loudly** (safe). Telemetry/GIS is not a fork use case today; landed only if a partner workload demands it |
| 13 | Metadata transport details (gzipped metadata.json — Lakekeeper serves `.gz`) | R/W | **Works** (observed live since M1) |
| 14 | v3 snapshot summary keys (DV counts, lineage fields) | R | Parsed as an opaque map — nothing lost, no action |

### Current published-read profile

A caller opens one enrolled, exact snapshot through the existing Rust API. The reader resolves the metadata format from the approved table. Both admitted formats use the same scoped manifest-list planner, serial Parquet task executor and Arrow output. `VisibleBatchStream::format_version()` reports the table metadata version even after EOF. A future layout such as the v4 metadata tree must implement admission and produce a scoped task inventory at the same boundary. An unrecognized version returns unsupported before any manifest or data request.

The first v3 profile covers tagged Boolean, int, long and string user fields and compatible rename/reorder history. It checks required field IDs in the footer, including on empty projections. Each scoped v2/v3 manifest takes inherited entry snapshot IDs from its own manifest-list entry. A manifest carried forward into a child keeps its original adding snapshot. For partitioned v3 manifests, match each Avro partition value to its partition-spec field ID before pruning or comparing delete applicability. Physical names may change or exchange places. A missing or duplicate field ID cannot certify a pruning decision. The selected snapshot determines the applicable delete entries. A Puffin object can carry unused blobs or entries for other data files. The v3 reader binds each live vector to its manifest range, shares the footer within that scan and charges only selected blob reads in addition to structural checks. The 4 MiB footer and 16 MiB per-blob limits are implementation bounds. They do not bound all delete state across a query. COUNT and fully projected scans must agree at the same pin. The enrolled fixture has parent pin `9007199254740993` with [10,20,20,30] and child pin `9007199254740994` with [10,20,20]. Only the vector for the second data file is live at the child. The PostgreSQL, native Rust and Trino fixtures compare the full bag and counts 4 and 3. A second table uses exchanged physical partition names for its identity and bucket fields in the data manifest. The delete manifest uses the partition spec's names. At the two pins, `WHERE score = 20` must retain two equal rows and then one. Both fixtures carry null entry snapshot IDs to exercise manifest-list inheritance. The fixture writer is the repository's Python generator. Trino is the independent reader. The range-level control checks that no unreferenced blob is fetched. A container with only predicate-pruned targets opens zero times. Read-side qualification does not authorize a catalog mutation or an automatic upgrade.

### Managed read at a v3 enrollment anchor

The ordinary bound TableAM admits one v3 pin when the enrolled snapshot, current snapshot and explicit `main` branch head agree. It requires a single enrolled schema and the enrolled default spec in an unpartitioned or identity partition history. Local tombstone capture and replay require a single unpartitioned spec. The statement must prove empty membership and zero visible local segments. It can read Parquet user columns with the shared v3 footer checks and apply manifest-selected Puffin DVs. A changed head, pending publication edge, Parquet delete file or local overlay falls outside this profile. [Managed visibility contract](modules/03-managed-visibility.md#v3-evolved-partition-cut)

A stored schema must declare its `schema-id`, including zero. A stored unpartitioned spec must declare `fields: []`. Bound SELECT and COUNT reject either missing member before opening a manifest. [Iceberg schema serialization](https://iceberg.apache.org/spec/#schemas) · [Iceberg partition-spec serialization](https://iceberg.apache.org/spec/#partition-specs)

In a PostgreSQL 20devel loopback test, two independent enrollments matched the pinned FDW. The parent returned `[10,20,20,30]`, the DV-bearing child returned `[10,20,20]`, and managed COUNT returned 4 and 3. Each COUNT reused its cut, fetched both Parquet files and contacted the catalog once. A missing required file produced `58030`. *(2026-12-25: the same fixture now pins `LD001` for it.)* READ COMMITTED row and COUNT cursors declared before a concurrent local append kept the original results on first fetch. The matched DELETE returned `0A000` at both pins. [Bound TableAM fixture](../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

The Lakekeeper fixture compared the pinned FDW and native Rust reader with Trino 484 at three pins. At the unpartitioned parent, Trino observed row IDs 1 and 2 for the two scores of 20 in `a.parquet` and `b.parquet` respectively. The child hid ID 3. The fixture then committed a Rust-prepared replacement vector that also hid ID 2. The grandchild retained IDs 0 and 1, both with last-updated sequence 1. The `--managed-anchor` run enrolled the same table UUID `ed26c8ba-5767-494e-aac6-d06a615d65b6` at grandchild `9007199254740995`. The bound TableAM, FDW, native Rust and Trino returned `[10,20]` and count 2 at that pin. The Python fixture issued the catalog commit. During managed reads both HTTP observers recorded zero write attempts, and the local ledger held zero segments, claims or attempts. Before the reads, each observer recorded and rejected injected PUT, DELETE, POST, PATCH and COPY requests. [Cross-engine fixture](../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py)

### Managed default and ownership of deletes

The intended default for new Anvai-managed tables is Iceberg v3 **after managed write qualification**. Existing v2 tables retain their declared format until an explicit migration. PostgreSQL heap/WAL, transaction snapshots and the local mutation ledger own pending changes. A published pin supplies immutable files plus the manifest-selected DVs. Each query engine applies those vectors when it reads the pin. A separate Iceberg compute service is optional. The local delta here is PostgreSQL state and requires no Delta Lake transaction log.

Before activating this default, stage a delete of one of two equal-valued rows using its certified file and absolute position. An older PostgreSQL snapshot still sees both. The deleting transaction sees one and rollback restores both. After a local commit, a new session sees one while an external reader pinned to the parent still sees two. Publish the vector and verify that the child has one in PostgreSQL, the native host and an independent reader. Hold old and intermediate PostgreSQL snapshots through publication and reclamation. Repeat with lost catalog reply, restart, compaction moving the target, and a concurrent writer. Recovery must reconcile the original commit or report an explicit conflict. Record the receipt before reclaiming the local tombstone. UPDATE requires the replacement row and the deletion in the same published snapshot.

The writer qualification also covers a row inserted into staging and then deleted before publication. If both changes can be folded before any authorized send, the published child must contain zero occurrences of that row and zero DVs for it. If the earlier insert may already have been accepted, reconcile that intent first. A subsequent delete must identify the published file and row position at the verified pin. Exercise both orders with rollback and restart. This prevents a staging tuple ID from becoming a remote delete target.

## 3. Hardening slices (severity-ranked; entry point = the blockers table in 13)

**Earlier V0–V2 reader evidence.** The initial version gate was lifted for the legacy path after two fixture reads. The historical hand-built fixture exercises positions 2 and 4 in a six-row file. Its custom blob framing and absent selectors make it a legacy compatibility control. The Trino 484 fixture exercises a standard Puffin object and leaves IDs 1, 2 and 4. The scoped profile above uses the standard framing and verifies its manifest selectors. It does not treat the hand-built fixture as proof of external writer compatibility.

**V3 writer preparation.** The Rust core can encode a single-file Puffin object and prepare it from a scoped read of the current main snapshot. The returned material identifies the parent and any old blob the publisher would have to supersede. See the [physical row contract and qualification fixture](modules/05-iceberg-mutations.md#preparing-one-v3-file-deletion). Catalog mutation from this material, managed row capture and receipt reconciliation are still pending.

**V3 — managed DV publication and v3 manifest emission (planned).** `lakehouse.write_mode =
merge_on_read` emits DVs (Puffin blobs + manifest entries); the writer
learns the v3 manifest/list schema additions (`first-row-id` carriers,
DV fields) and honors the `format_version` server/table option (doc 02
§2) at `create_remote`. New managed tables may then be created as v3.

**V4 — row lineage maintenance for format v3 (planned).** Writer propagates `first-row-id` on
appends/rewrites per the v3 lineage rules; summary fields ride along.
This is required before enabling the managed v3 default.

**V5 — schema default values.** Model `initial-default`/`write-default`;
managed INSERT honors them only where PG-side column defaults are absent.
Decision recorded here: **PG defaults remain authoritative** for managed
tables; Iceberg defaults are honored on FDW reads of foreign v3 tables.

## 4. v2→v3 migration plan (tables, not code)

Use a catalog commit carrying an `upgrade-format-version` update with the appropriate identity and concurrency requirements. The operator must opt in for an existing table. Read support alone is insufficient to preserve lineage and correctness of subsequent managed writes.

1. Qualify the scoped v3 read profile against an independent writer and reader. Exercise retained v2 files, both pins, deletion vectors and unsupported features.
2. Qualify v3 append and mutation commits, row lineage assignment and retention on rewrites, and recovery after a lost response. Fence concurrent mutations and validate the original target before publishing a deletion vector.
3. Allow new managed tables to default to v3 once those gates and the visibility test above pass. Require a table-specific grant and recovery receipt before an existing v2 managed table is promoted. Verify that all deployed engines serving that table can read its actual features.

The current release has no automatic upgrade or downgrade. [Iceberg table format](https://iceberg.apache.org/spec/) · [Iceberg REST catalog protocol](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)

## 5. Cross-references

- Doc 00 #7 — goal statement, now points here for the operational definition.
- Doc 02 §2 — `format_version` option: honored at `create_remote` in slice V3.
- Doc 05 §2–3 — v3 types (nanos/unknown/variant) tiers; geometry/geography X→D.
- Doc 06 §3 — delete-mode matrix; DV rows are slices V1/V3; equality-delete
  write mode re-scoped as interop-only.
- Doc 07 §2 — COW/overwrite commit protocol; format-sensitivity of the
  commit path is the reason migration precondition #1 exists.
- Doc 10 — v3 fixture gate (slice V2) joins the M-gate matrices.
- Doc 12 — slices V1–V5 placed on the roadmap.
- Doc 13 — the "identify v3 deletion vectors before returning rows" item:
  addressed by V0 (loud gates) + V1 (application).
