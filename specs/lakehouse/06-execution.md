# 06 — Parquet Execution: Scans, Pushdown, Parallelism

The [native execution decision](21-native-query-execution.md) and
[batch contract](modules/02b-native-batch.md) own current admission,
path selection and visibility. This page records the scan mechanisms
and historical milestones.

## 1. Scan planning pipeline

1. At plan time, PostgreSQL plans a slot-producing path using local
   estimates and a candidate descriptor. See the
   [planner contract](modules/06d-native-planning.md) for the proposed
   local-only boundary and the remaining merged-tree gap.
2. At execution, authorize the scan and resolve one exact published pin
   or a certified managed cut before the first result.
3. Translate supported quals and bind the columns and delete keys to
   the physical schema. Task planning uses safe partition and file
   evidence. Readers may use eligible row-group bounds, apply deletes
   and emit typed batches. Keep unknown data.
4. Adapt the result to slots and run remaining PostgreSQL quals. A
   rescan retains the admitted pin. Managed sources obey the executor's
   PostgreSQL visibility and retain exact payloads for the cut.

**Never trust, always re-check**: any predicate handed to the core (metrics/
row-group pruning) is re-evaluated on returned rows.

*(13-review #4 correction, 2026-11-20.)* The earlier claim — "pushdown bugs
degrade performance, never correctness" — is **wrong** and was demonstrated
live: a pushed predicate that mis-prunes eliminates FILES before any local
recheck can run, and re-checks only see surviving rows. Pushdown bugs can
silently lose rows. The pushdown path therefore admits only operators,
types, and collations whose semantics the byte-order pruner can model:

- **Operator identity, not spelling**: only pg_catalog operators push
  (`OPEROID` → `oprnamespace`); a user operator that shares the name
  `=`/`<` has different semantics and stays local.
- **Type allowlist**: int2/int4/int8 (exact binary), date (+10957 days),
  timestamp/timestamptz (+946684800000000 µs epoch), text/varchar/name.
  PostgreSQL evaluates float4/float8 comparisons. A float4 literal's
  decimal round trip depends on its width, and a finite file or row-group
  upper bound can hide a NaN that PostgreSQL sorts above the literal.
  The [P0 gate](modules/08c-query-qualification.md#milestone-gates)
  requires safe behavior through every filtering stage.
  Everything else stays local — pushdown eligibility must not call
  arbitrary user-defined output functions. bpchar is excluded (its
  trailing-blank-insensitive equality is not byte equality).
- **Collation rules**: ordering (`< <= > >=`) pushes only under
  byte-ordered collations (C); equality (`=`) pushes only under
  deterministic collations. Otherwise the qual stays local — locale
  ordering (ICU en-US) and non-deterministic equality (case-folded)
  match rows byte comparisons reject.
- **Safe encoding**: values and field names are JSON-encoded with a
  growable buffer (quote, backslash, `\b\f\n\r\t`, other control bytes
  as `\u00XX`) — control characters in a constant previously produced
  JSON the Rust decode rejected outright.
- **Live acceptance** (Lakekeeper + S3 fixtures, ground truth via
  identical heap tables, two disjoint-range files with real bounds):
  inverted same-named operator, ICU ordering, non-deterministic eq and
  control-char eq — each previously returned wrong results or failed
  the scan; all now equal ground truth, while deterministic-eq and
  C-ordered pushdowns still prune correctly.

### Strict comparison regression

The strict greater-than row-group test retains the group with a maximum
above the literal and then masks only rows failing that comparison. With
groups 1–50 and 51–100, id > 60 returns exactly 61–100. Floating-point
partition values, manifest bounds, row-group bounds and batch values
retain candidates. PostgreSQL applies the floating predicate to the
decoded values. Missing or incomparable evidence keeps candidates.

The shared FDW fixture tests pruning on and off at one exact Iceberg pin
on both PostgreSQL packages. It includes a duplicate ID, NaN and NULL
and checks strict integer, inclusive integer and float4/float8 results.

## 2. Pushdown and execution status

| Capability | Status and boundary |
|---|---|
| Projected decode and typed output | Implemented on FDW, with shared typed conversion and a managed slot consumer. Projecting and filtering both managed arms is a separate qualification. |
| Identity partition equality and file bounds | Implemented for eligible predicates. Preserve fields and spec identity, and resolve deletes before returning results. |
| Row-group and batch filtering | Implemented with coverage restrictions. PostgreSQL evaluates floating predicates. Re-enabling floating pruning requires the no-false-negative gate. Position deletes restrict group skipping until absolute positions are retained. |
| LIMIT | Executor demand can stop a scan early. There is no general pushed LIMIT or ordering promise. |
| COUNT | Restricted FDW and managed paths. The eligible proof is separate from scanning and applies on the exact same pin or certified cut. |
| NULL metrics, generally pushed aggregates and joins | Candidate work only. Requires the new execution gates and an appropriate path. |

Keep unsupported operators with the ordinary PostgreSQL executor.

## 3. Deletes strategy (UPDATE/DELETE/MERGE)

| Mode | Write | Read | When |
|---|---|---|---|
| `copy_on_write` (default for managed) | rewritten files per affected data file | plain reads, fast | OLTP-ish, few files touched |
| `merge_on_read` | v3 **deletion vectors** (Puffin DV blobs) for position deletes; equality deletes from other engines: read-side apply | reads apply DVs (bitmap build, bloom-filter assisted by file stats) | ETL-heavy, wide rows, many small updates |
| `equality_delete` (write-only) | emitted on UPDATE via `MERGE`-style when `write_mode = mor_eq` | read applies eq-deletes (slowest read) | interop with engines that expect eq-del semantics |

Default by table DDL; overridable per statement via `SET LOCAL
lakehouse.write_mode`. v1 reads must apply **v2 position deletes, v2 equality
deletes, and v3 deletion vectors** from foreign tables (that's what other engines
produce); v1 managed writes produce DVs (v3) or COW only.

*(Slice 20 amendment, 2026-11-19 — read-side v2 delete application implemented
in pgdatalake-core.)* Plan separates delete files (manifest `content` 1/2)
into `delete_tasks` — they are never planned as data scans. Delete files
load at scan planning (eager; small relative to data) into
`LoadedDeletes`, sliced per data file at row-read time:

- **Position deletes**: exact per-file application — absolute row positions
  keyed by the delete file's `file_path` column; file-scoped (no sequence
  rule, per spec).
- **Equality deletes**: applied to data files with a strictly lower
  sequence number than the delete file (Iceberg v2 applicability).
  M1 scope: **unpartitioned data files only** — a partitioned data file
  under an eq-delete snapshot errors loudly (partition-scoped application
  is a later slice; silently applying across partitions could over-delete).
- **v3 deletion vectors**: later slice (Puffin DV blobs; read half of the
  gate matrix) — slices V1/V3 in specs/lakehouse/14-v3-conformance.md.
  *(2026-11-20 v3 pass: until they land, v3 tables are REJECTED loudly at
  scan time — scan_table's format-version gate, doc 14 §3 V0 — and a
  manifest entry with an unknown `content` value (e.g. a DV entry) fails
  the manifest decode loudly. The read-correctness rule "never misread"
  applies: unimplemented delete constructs error, they never approximate.)*

*(13-review #5 amendment, 2026-11-20 — delete-specific pruning and
manifest inheritance.)* Predicate pruning is content-aware:

- **Data files** prune by partition applicability, then column min/max
  bounds.
- **Delete files** prune by **partition applicability only**. A delete
  file's bounds are over its delete keys, not the surviving rows; applying
  the data-bounds rule could eliminate a delete task whose deletions are
  still needed (position deletes carry no key bounds at all). Eliminating
  a delete task requires a proven delete-specific rule; partition
  applicability is that rule (a delete file touches only data files in
  its own partition).

*(13-review #4 planner amendment, 2026-11-20 — loud metadata errors and
field-ID partition matching.)*

- A manifest-list entry naming a partition spec the table no longer lists
  is a **loud decode error**. The old silent fallback to the default spec
  could prune against the wrong spec (evolved partitions), and local
  rechecks cannot recover what the planner already eliminated. Tolerance:
  a table with NO partition specs at all is unpartitioned — its spec-0
  references resolve to the implicit empty spec (provably cannot
  mis-prune).
- With a predicate and no current schema, planning **errors loudly**. The
  old per-file `continue` silently discarded every file, producing a
  plausible empty result.
- Identity-partition matching **proves the spec field's `source-id` equals
  the predicate column's schema field ID** before comparing values. A
  display name reused across schema evolution (drop + re-add with a new
  ID) must not compare the new column's values against the old column's
  partition member. Inconclusive cases keep the file.

Manifest-entry decode inherits a **null `snapshot_id`** from the
enclosing manifest's `added-snapshot-id` Avro container metadata
(older writers omit the entry-level ID). A null with no container
metadata to inherit from is a loud decode error, never a silent 0.
Schema list/map models retain **nested field IDs** (`element-id`,
`key-id`, `value-id`) and requiredness flags — required on the wire;
their absence fails the parse loudly since columns bind by ID through
schema evolution.

Interop note: PyIceberg 0.12 `table.delete()` performs COW rewrites (no
delete files); MoR delete fixtures for live verification come from
Spark/Trino in the M1 conformance gate, or from our own M2 writer.

*(M2 slice 28 amendment, 2026-11-20 — managed UPDATE/DELETE shipped as COW.)*
Managed-table DELETE/UPDATE record tombstones (base file + row index) and
PRE-COMMIT rewrites each affected file into the overwrite snapshot; the
originals become DELETED entries carried via MANIFEST REWRITE (doc 07 §2 —
pyiceberg ≤0.12 does not apply cross-manifest deletions, so a DELETED entry
in the new manifest alone resurrects the file for independent readers).
Live acceptance: mixed INSERT/UPDATE/DELETE transaction with in-transaction
read-your-writes, pyiceberg agreement after commit, subxact-rollback
tombstone pruning, and time-travel snapshots intact.

DV write format: Puffin blob with `deletion-vector-v1` spec (v3), referenced from
snapshot summary → manifest entries. Bloom-filter acceleration (table property
`write.dv.filter.bloom`), default on for tables > 1GB.

## 3a. Typed batch read ABI (M3-R1, DONE 2026-11-20)

*(13-review perf #3 landed: the per-cell hot path — one CString per cell
in Rust, one `InputFunctionCall` per value in C — is gone from both scan
consumers.)*

- `pg_datalake_rows_batch_next` advances one Arrow batch and returns
  typed per-column views (`Bool` u8, `Int64`/`TimestampUs`/`Date32` i64,
  `Float64` f64, zero-copy `Text`/`Bytes` spans, `Rendered` spans for
  date/time/decimal/uuid) plus a live-row list and a byte-per-row null
  map. Deletes (position/equality/DV) stay applied in Rust via the live
  list; the C side never sees dead rows.
- `batch_fill.c` maps each `(kind, atttypid, typmod)` to an exact fast
  Datum constructor; anything not provably identical to the old
  render+parse path (bpchar padding, name truncation, timestamp
  precision < 6 rounding, numeric widths, float4 double-rounding edge)
  falls back to `pg_datalake_rows_batch_cell_text` + `InputFunctionCall`
  — byte-identical text to the old renderer. Never a misread.
- **Row identity law:** `live_idx` is batch-LOCAL (a buffer index); the
  tombstone/TID identity is `start_abs + live_idx[k]` (position deletes
  are file-scoped, doc 07). Conflating the two silently retargeted
  tombstones at wrong rows in every batch after the first — caught by
  live multi-batch DML verification in this slice (see the incident
  note in 13-review §Perf-3); the ABI now carries `start_abs` and the
  consumers split local/absolute by construction.
- Lifetimes: batch pointers are valid until the next batch call or
  close; varlena results are palloc'd per row (same lifetime model as
  the input functions they replaced).
- Measured (500K×4-col managed table, same hardware): aggregate scan
  465 → 145 ms (~3.2×); full row materialization 0.69 → 0.31 s; FDW
  aggregate process-wall 0.51 → 0.18 s (~2.9×). Remaining hot-path cost
  is heap_form_tuple + executor work, not transport.

## 4. Slot & memory model

- Scan fills **virtual TupleTableSlots** from Arrow RecordBatches: per-column
  `Datum` extraction with Arrow→PG conversion kernels (zero-copy for by-reference
  types where layouts match: `int32/64`, `float32/64`, `bool`, `date32`,
  `utf8→text` pointer handoff only when Arrow buffers outlive the slot — they
  don't, so `text` is copied to PG palloc'd memory; acceptable v1, convert to
  batch-scoped detoast-style arena in v2).
- Batch size: `lakehouse.scan_batch_rows` = 16384 default. Each batch is one
  `CHECK_FOR_INTERRUPTS()` window; long row-groups chunk at batch boundary.
- Worker memory bounded by `lakehouse.scan_batch_rows × max_row_width` estimate;
  executor resource queue (`lakehouse.work_mem_reserve`) optionally reserves
  `work_mem` per worker like a sort node (v2).
- Writers accumulate batches in `lakehouse.write_buffer_mb` (default 256MB/backend)
  then spill-free roll files. Large single transactions targeting one file-set are
  streamed: no full-rowset materialization ever (this is the key difference from
  naive FDW INSERT loops).

## 5. Parallelism & EXPLAIN

Stock and fork FDW scans run serially. One backend resolves the snapshot
and reuses its task list for the statement. A ref-movement test appends
after the catalog response has been captured for a table with an existing
snapshot and one awaiting its first snapshot. Each scan keeps the exact
original result with one catalog LOAD, even when the planner is configured
to favor workers.

To restore FDW parallel paths, publish the leader's authorized task list
and an explicit no-snapshot result in per-node DSM state before workers
open data. Qualification requires exact serial/parallel multiplicities
with leader participation both on and off, including ref movement, two
foreign scans in one statement, and rescan. Bound the work description,
worker storage access, and requests per task. See the
[reader contract](modules/02-iceberg-reader.md#fdw-scan-ownership).

- Skew handling: repartition pass re-enqueues tasks when a worker finishes 80% of
  its claimed set (v2).
- EXPLAIN (ANALYZE on scans):
  ```
  Iceberg Scan on analytics.events  (snapshot 8995…317, branch main)
    Files: 412/1500 planned, 38 row-groups pruned by stats
    Partition pruning: 88/120 manifests kept
    Pushdown: cols [at,uid], quals [uid = $1 → partition col: no, metrics: yes]
    Deletes: 3 DVs, bloom-filtered, 12k rows suppressed
    Batches: 2048 × 16384 rows
  ```

## 6. Indexes

There are no B-tree indexes on Iceberg tables. The substitutes exposed as
"indexes" for the planner:
- **partition columns** (planner-aware, auto-detected from spec),
- **Parquet column statistics** (NDV/min/max/null-count),
- **Iceberg SortOrder** (range-scan benefit, merge-friendly compaction),
- v2: secondary index properties via Puffin `bloom` filters per column.

`CREATE INDEX` on a USING lakehouse FORMAT iceberg table → ERROR with hint listing the above.
`ANALYZE` refreshes pg_statistic from Parquet metadata + sample rows (doc 08).

## Superseded

2026-11-29. The early pipeline put snapshot resolution in the planner
and listed general null-count filtering, LIMIT, aggregation and
co-partitioned joins as pushdown. The revised boundary keeps authorization
and source resolution in execution and tracks independent acceptance for
each operation.
